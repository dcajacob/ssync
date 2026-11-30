"""Requests between two nodes: asking the peer, and answering it.

A request is one REQUEST datagram under a random token. Small answers and all
refusals come back as a STATUS keyed by that token; LIST and QUEUE_INFO answers
come back as an ordinary transfer marked with the token (IN_REPLY_TO) and a
content kind, so they get the same repair and verification as any file; a GET
answer is the requested file itself. The requester repeats a request until it
sees an answer, and the responder remembers tokens so a repeat does no new work.

Requests are advisory: if none arrive, a node just runs its own queue.
"""

from __future__ import annotations

import fcntl
import fnmatch
import itertools
import json
import logging
import os
import signal
import stat
import struct
import tempfile
import threading
import time
import uuid
from collections import OrderedDict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any, BinaryIO, cast
from weakref import WeakValueDictionary

from .claim import CLAIM_PREFIX, claim_path
from .frames import Request, TransferStatus, encode_request, encode_request_result, encode_status
from .manifest import fetch_landing
from .sender_session import REPLY_RESERVE, TransferHandle, file_identity, latest, settled
from .storage import payload_parts
from .types import (
    TRANSFER_ID_SIZE,
    ContentKind,
    MetadataType,
    RemoteFileInfo,
    RequestField,
    RequestFlag,
    RequestOp,
    ResultCode,
    StatusKind,
    TransferState,
)

if TYPE_CHECKING:
    from .endpoint import Endpoint

LOGGER = logging.getLogger(__name__)

# Operations answered by the endpoint; FILE_INFO is answered by the receiver.
ENDPOINT_OPERATIONS = frozenset(
    {
        RequestOp.LIST,
        RequestOp.GET,
        RequestOp.CANCEL,
        RequestOp.QUEUE_INFO,
        RequestOp.DELETE,
        RequestOp.TAKE,
        RequestOp.FETCH_STATUS,
    }
)
_REPLY_KINDS = {
    RequestOp.LIST: ContentKind.DIRECTORY_LISTING,
    RequestOp.QUEUE_INFO: ContentKind.QUEUE_LISTING,
}
_LISTING_LIMIT = 200_000
_SERVED_TOKEN_LIMIT = 1024
# A listing goes ahead of any file: it is small, and one left to queue behind
# bulk data is given up on by its requester long before it is sent. One asked
# for "now" (someone is waiting) also goes ahead of a background refresh.
_REPLY_PRIORITY = 1 << 40
_BACKGROUND_REPLY_PRIORITY = _REPLY_PRIORITY - 1


class RequestRefused(Exception):
    def __init__(self, op: RequestOp, result: ResultCode | None) -> None:
        name = result.name if result is not None else "NO_ANSWER"
        super().__init__(f"{op.name} refused: {name}")
        self.op, self.result = op, result


@dataclass
class _Pending:
    op: RequestOp
    token: bytes
    answered: threading.Event = field(default_factory=threading.Event)
    delivered: threading.Event = field(default_factory=threading.Event)
    result: ResultCode | None = None
    related_transfer_id: bytes | None = None
    saw_busy: bool = False
    file_info: RemoteFileInfo | None = None
    content: bytes | None = None


class RequestClient:
    """Asks the configured peer, repeating each request until it is answered."""

    def __init__(self, endpoint: Endpoint) -> None:
        self.endpoint = endpoint
        self._probes: WeakValueDictionary[bytes, _Pending] = WeakValueDictionary()
        self._pending: dict[bytes, _Pending] = {}
        self._lock = threading.Lock()

    # Hooks called by the endpoint and its receiver.

    def expects(self, token: bytes, kind: int) -> bool:
        with self._lock:
            pending = self._pending.get(token)
        return pending is not None and _REPLY_KINDS.get(pending.op) == kind

    def deliver(self, token: bytes, kind: int, content: bytes) -> None:
        with self._lock:
            pending = self._pending.get(token)
        if pending is not None and _REPLY_KINDS.get(pending.op) == kind:
            pending.content = content
            pending.answered.set()
            pending.delivered.set()

    def resolve(self, status: TransferStatus) -> bool:
        """Take a STATUS answering one of our requests; False if it is not ours."""
        with self._lock:
            pending = self._pending.get(status.transfer_id) or self._probes.get(status.transfer_id)
        if pending is None:
            return False
        if status.kind == StatusKind.FILE_INFO_RESPONSE:
            pending.file_info, pending.result = status.file_info, ResultCode.ACCEPTED
        elif status.kind == StatusKind.FETCH_BINDING and pending.op == RequestOp.FETCH_STATUS:
            pending.related_transfer_id = status.related_transfer_id
            pending.result = ResultCode.ACCEPTED
        elif status.kind == StatusKind.REQUEST_RESULT:
            if status.result == ResultCode.BUSY:
                pending.saw_busy = True
                return True  # not yet: keep asking
            pending.result = status.result
        else:
            return False
        pending.answered.set()
        if pending.result != ResultCode.ACCEPTED or pending.op not in _REPLY_KINDS:
            pending.delivered.set()
        return True

    def probe_fetch(self, token: bytes, previous: _Pending | None) -> _Pending:
        # A local poll must return promptly. Reuse the pending token across polls
        # so a reply arriving between them (even after several retries) is kept.
        peer = self.endpoint.peer
        if peer is None:
            raise RuntimeError("no peer configured for requests")
        pending = previous or _Pending(RequestOp.FETCH_STATUS, uuid.uuid4().bytes)
        with self._lock:
            self._probes[pending.token] = pending
        raw = encode_request(
            Request(
                pending.token,
                RequestOp.FETCH_STATUS,
                RequestFlag.WANT_BINDING,
                {int(RequestField.TRANSFER_ID): token},
            )
        )
        self.endpoint.send_control(raw, peer)
        return pending

    def ask(
        self,
        op: RequestOp,
        fields: dict[int, bytes] | None = None,
        *,
        flags: int = 0,
        timeout: float = 10.0,
        token: bytes | None = None,
    ) -> _Pending:
        """Send a request until answered; for LIST/QUEUE_INFO, until delivered."""
        peer = self.endpoint.peer
        if peer is None:
            raise RuntimeError("no peer configured for requests")
        if op in _REPLY_KINDS and self.endpoint.receiver is None:
            raise RuntimeError("receiving a listing needs this node to accept files")
        token = token or uuid.uuid4().bytes
        raw = encode_request(Request(token, int(op), flags, dict(fields or {})))
        pending = _Pending(op, token)
        with self._lock:
            self._pending[token] = pending
        config = self.endpoint.sender.config
        repeat_s = max(0.1, config.feedback_wait_s / max(1, config.manifest_repeats))
        deadline = time.monotonic() + timeout
        try:
            while not pending.answered.is_set():
                now = time.monotonic()
                if now >= deadline:
                    if pending.saw_busy:
                        raise RequestRefused(op, ResultCode.BUSY)
                    raise TimeoutError(f"no answer to {op.name} within {timeout:.1f}s")
                self.endpoint.send_control(raw, peer)
                pending.answered.wait(min(repeat_s, deadline - now))
            if pending.result is not None and pending.result != ResultCode.ACCEPTED:
                raise RequestRefused(op, pending.result)
            if not pending.delivered.wait(max(0.0, deadline - time.monotonic())):
                raise TimeoutError(f"{op.name} was accepted but its answer did not arrive")
            return pending
        finally:
            with self._lock:
                self._pending.pop(token, None)
            receiver = self.endpoint.receiver
            if op in _REPLY_KINDS and not pending.delivered.is_set() and receiver is not None:
                # Given up on: drop whatever of the answer has arrived, and say so,
                # so neither end keeps a listing nobody will read.
                receiver.discard_reply(token)

    def list_files(
        self,
        path: str = "",
        *,
        recursive: bool = True,
        pattern: str | None = None,
        now: bool = False,
        timeout: float = 30.0,
    ) -> list[dict[str, Any]]:
        """The peer's export listing. It is sent ahead of the peer's files;
        ``now`` also puts it ahead of listings asked for without it (as an
        automatic refresh is)."""
        fields = {int(RequestField.RECURSIVE): b"\x01" if recursive else b"\x00"}
        if path:
            fields[int(RequestField.PATH)] = path.encode("utf-8")
        if pattern:
            fields[int(RequestField.PATTERN)] = pattern.encode("utf-8")
        flags = int(RequestFlag.NOW) if now else 0
        pending = self.ask(RequestOp.LIST, fields, flags=flags, timeout=timeout)
        return _parse_lines(pending.content or b"")

    def get(
        self,
        path: str,
        *,
        now: bool = False,
        save_as: str | None = None,
        max_rate_bps: int = 0,
        rate_group: bytes = b"",
        timeout: float = 10.0,
        token: bytes | None = None,
    ) -> bytes:
        """Ask for a file; it arrives later as an ordinary incoming file."""
        return self._ask_for_file(
            RequestOp.GET, path, now, save_as, max_rate_bps, rate_group, timeout, token
        )

    def take(
        self,
        path: str,
        *,
        now: bool = False,
        save_as: str | None = None,
        max_rate_bps: int = 0,
        rate_group: bytes = b"",
        timeout: float = 10.0,
        token: bytes | None = None,
    ) -> bytes:
        """Ask for a file that the peer removes once this node has confirmed it."""
        return self._ask_for_file(
            RequestOp.TAKE, path, now, save_as, max_rate_bps, rate_group, timeout, token
        )

    def _ask_for_file(
        self,
        op: RequestOp,
        path: str,
        now: bool,
        save_as: str | None,
        max_rate_bps: int,
        rate_group: bytes,
        timeout: float,
        token: bytes | None,
    ) -> bytes:
        fields = {int(RequestField.PATH): path.encode("utf-8")}
        if save_as:
            fields[int(RequestField.SAVE_AS)] = save_as.encode("utf-8")
        if max_rate_bps > 0:
            fields[int(RequestField.RATE_LIMIT)] = encode_rate_limit(max_rate_bps, rate_group)
        return self.ask(
            op, fields, flags=int(RequestFlag.NOW) if now else 0, timeout=timeout, token=token
        ).token

    def delete(self, path: str, *, timeout: float = 10.0) -> None:
        """Ask the peer to remove a file from its export."""
        self.ask(RequestOp.DELETE, {int(RequestField.PATH): path.encode("utf-8")}, timeout=timeout)

    def cancel(
        self, *, path: str | None = None, transfer_id: bytes | None = None, timeout: float = 10.0
    ) -> None:
        fields: dict[int, bytes] = {}
        if transfer_id is not None:
            fields[int(RequestField.TRANSFER_ID)] = transfer_id
        if path is not None:
            fields[int(RequestField.PATH)] = path.encode("utf-8")
        self.ask(RequestOp.CANCEL, fields, timeout=timeout)

    def queue_info(self, *, now: bool = True, timeout: float = 30.0) -> list[dict[str, Any]]:
        flags = int(RequestFlag.NOW) if now else 0
        pending = self.ask(RequestOp.QUEUE_INFO, flags=flags, timeout=timeout)
        return _parse_lines(pending.content or b"")


def _parse_lines(content: bytes) -> list[dict[str, Any]]:
    entries: list[dict[str, Any]] = []
    for line in content.splitlines():
        if line.strip():
            entry = json.loads(line)
            if isinstance(entry, dict):
                entries.append(entry)
    return entries


class RequestServer:
    """Answers the peer's LIST, GET, CANCEL and QUEUE_INFO requests."""

    def __init__(
        self,
        endpoint: Endpoint,
        export_dir: Path | None,
        *,
        allow_delete: bool = False,
        allow_anywhere: bool = False,
    ) -> None:
        self.endpoint = endpoint
        self.export_dir = export_dir.resolve() if export_dir is not None else None
        # Whether the peer may remove files from the export (DELETE and TAKE).
        self.allow_delete = allow_delete
        # Whether a path starting with a slash may name any file on this machine.
        self.allow_anywhere = allow_anywhere
        self._served: OrderedDict[bytes, ResultCode] = OrderedDict()
        self._queued_fetches: set[bytes] = set()
        self._fetch_outcomes: OrderedDict[bytes, ResultCode] = OrderedDict()
        self._fetch_handles: dict[bytes, TransferHandle] = {}
        self._fetch_ids: dict[bytes, bytes] = {}
        self._lock = threading.Lock()
        self._now_priority = itertools.count(1)
        self._work = ThreadPoolExecutor(max_workers=1, thread_name_prefix="ssync-requests")
        # Files the peer asks for wait here for room in the session. They have
        # a worker of their own so that listings are never stuck behind them.
        self._files = ThreadPoolExecutor(max_workers=1, thread_name_prefix="ssync-request-files")
        self._urgent_files = ThreadPoolExecutor(
            max_workers=1, thread_name_prefix="ssync-request-now"
        )
        self._spool = Path(tempfile.mkdtemp(prefix="ssync-replies-"))

    def close(self) -> None:
        self._work.shutdown(wait=True, cancel_futures=True)
        self._files.shutdown(wait=True, cancel_futures=True)
        self._urgent_files.shutdown(wait=True, cancel_futures=True)
        for leftover in self._spool.glob("*"):
            leftover.unlink(missing_ok=True)
        self._spool.rmdir()

    def handle(self, request: Request, addr: tuple[str, int]) -> None:
        op = RequestOp(request.op)
        if op == RequestOp.FETCH_STATUS:
            token = request.fields.get(int(RequestField.TRANSFER_ID), b"")
            binding = None
            with self._lock:
                if len(token) != TRANSFER_ID_SIZE:
                    result = ResultCode.BAD_REQUEST
                elif token in self._queued_fetches:
                    result = ResultCode.ACCEPTED
                else:
                    self._update_fetch_locked(token)
                    result = self._fetch_outcomes.get(token, ResultCode.NOT_FOUND)
                    if result == ResultCode.ACCEPTED and request.flags & RequestFlag.WANT_BINDING:
                        binding = self._fetch_ids.get(token)
            if binding is not None:
                status = TransferStatus(
                    request.token,
                    StatusKind.FETCH_BINDING,
                    TransferState.INCOMPLETE,
                    [],
                    related_transfer_id=binding,
                )
                self.endpoint.send_control(encode_status(status), addr)
                return
            self._answer(request.token, result, addr)
            return
        with self._lock:
            served = self._fetch_outcomes.get(request.token, self._served.get(request.token))
            if request.token in self._queued_fetches:
                served = ResultCode.ACCEPTED
        if served is not None:
            self._answer(request.token, served, addr)  # a repeat: same answer, no new work
            return
        sends_a_file = op in {RequestOp.GET, RequestOp.TAKE}
        try:
            result, work = self._admit(op, request, addr)
        except FileNotFoundError:
            result, work = ResultCode.NOT_FOUND, None
        except PermissionError:
            result, work = ResultCode.NOT_PERMITTED, None
        except (ValueError, UnicodeDecodeError):
            result, work = ResultCode.BAD_REQUEST, None
        if result != ResultCode.BUSY:  # "not yet": the requester asks again, and may then succeed
            with self._lock:
                if sends_a_file and work is not None:
                    self._queued_fetches.add(request.token)
                self._served[request.token] = result
                while len(self._served) > _SERVED_TOKEN_LIMIT:
                    self._served.popitem(last=False)
        self._answer(request.token, result, addr)
        if work is not None:
            worker = self._work
            if sends_a_file:
                worker = self._urgent_files if _now(request) else self._files
            worker.submit(self._run, op, request.token, work)

    def _answer(self, token: bytes, result: ResultCode, addr: tuple[str, int]) -> None:
        self.endpoint.send_control(encode_request_result(token, result), addr)

    def _update_fetch_locked(self, token: bytes) -> None:
        handle = self._fetch_handles.get(token)
        if handle is None:
            return
        handle = latest(handle)
        self._fetch_ids[token] = handle.manifest.transfer_id
        if not handle.done.is_set() or (handle.carried and not handle.resumed.is_set()):
            return
        if handle.result is not None:
            reason = ResultCode.__members__.get(handle.result.reason.upper())
            if reason is not None:
                self._fetch_outcomes[token] = reason
            elif handle.result.outcome == "cancelled":
                self._fetch_outcomes[token] = ResultCode.CANCELLED
            elif handle.result.outcome == "source_changed":
                self._fetch_outcomes[token] = ResultCode.SUPERSEDED
            elif handle.result.outcome not in {"verified_complete", "sent_unconfirmed"}:
                # The sender abandoned delivery. Older v2 clients understand
                # CANCELLED and can terminate even if no final DATA arrived.
                self._fetch_outcomes[token] = ResultCode.CANCELLED
        self._fetch_handles.pop(token, None)

    def _run(self, op: RequestOp, token: bytes, work: Callable[[], TransferHandle | None]) -> None:
        result = ResultCode.ACCEPTED
        handle = None
        try:
            handle = work()
        except FileNotFoundError:
            result = ResultCode.NOT_FOUND
            LOGGER.warning("source disappeared while serving %s", op.name)
        except Exception:
            result = ResultCode.NOT_PERMITTED
            LOGGER.exception("serving %s failed", op.name)
        if op in {RequestOp.GET, RequestOp.TAKE}:
            with self._lock:
                self._queued_fetches.discard(token)
                self._fetch_outcomes[token] = result
                if handle is not None:
                    self._fetch_handles[token] = handle
                    self._fetch_ids[token] = handle.manifest.transfer_id
                # Release finished handles, including requests whose client never polls.
                if len(self._fetch_handles) >= 64:
                    for previous in list(self._fetch_handles):
                        self._update_fetch_locked(previous)
                # Evict only terminal fetch history; never drop an active handle.
                if len(self._fetch_outcomes) > 16_384:
                    for candidate in list(self._fetch_outcomes):
                        if candidate not in self._fetch_handles:
                            self._fetch_outcomes.pop(candidate, None)
                            self._fetch_ids.pop(candidate, None)
                            if len(self._fetch_outcomes) <= 16_384:
                                break

    def _admit(
        self, op: RequestOp, request: Request, addr: tuple[str, int]
    ) -> tuple[ResultCode, Callable[[], TransferHandle | None] | None]:
        """Cheap checks on the receive thread; slow work goes to the worker."""
        if op == RequestOp.CANCEL:
            return self._cancel(request, addr), None
        if op == RequestOp.QUEUE_INFO:
            return ResultCode.ACCEPTED, lambda: self._send_queue_info(
                request.token, addr, _now(request)
            )
        absolute = _text(request, RequestField.PATH).startswith("/")
        if absolute and not self.allow_anywhere:
            return ResultCode.NOT_PERMITTED, None
        if self.export_dir is None and not absolute:
            return ResultCode.NOT_SUPPORTED, None
        if op == RequestOp.LIST:
            target = self._export_path(_text(request, RequestField.PATH), directory=True)
            if target is None:
                return ResultCode.NOT_FOUND, None
            recursive = request.fields.get(int(RequestField.RECURSIVE), b"\x01")[:1] != b"\x00"
            pattern = _text(request, RequestField.PATTERN) or None
            return ResultCode.ACCEPTED, lambda: self._send_listing(
                request.token, addr, target, recursive, pattern, _now(request), absolute
            )
        # GET, TAKE and DELETE name one file in the export.
        path = _text(request, RequestField.PATH)
        if not path:
            return ResultCode.BAD_REQUEST, None
        if op in {RequestOp.DELETE, RequestOp.TAKE} and not self.allow_delete:
            return ResultCode.NOT_PERMITTED, None
        source = self._export_path(path, directory=False)
        if source is None:
            return ResultCode.NOT_FOUND, None
        if op == RequestOp.DELETE:
            try:
                if absolute:
                    source.unlink()
                else:
                    self._unlink_export_no_follow(path)
            except FileNotFoundError:
                return ResultCode.NOT_FOUND, None
            except OSError:
                LOGGER.warning("could not delete %s", source, exc_info=True)
                return ResultCode.NOT_PERMITTED, None
            LOGGER.info("deleted %s at the peer's request", source)
            return ResultCode.ACCEPTED, None
        remote = "/".join(
            payload_parts(
                fetch_landing(_text(request, RequestField.SAVE_AS), request.token)
                or (source.name if absolute else path)
            )
        )
        if source.lstat().st_size > self.endpoint.sender.config.max_live_bytes:
            return ResultCode.TOO_LARGE, None
        session = self.endpoint.session_if_open(addr)
        in_flight = session.find_live(remote) if session is not None else None
        if in_flight is not None and not _is_sending(in_flight, source):
            # Another file is going out under that name. Joining it would hand
            # the requester the wrong file, and a take would then remove this
            # one unsent. Not yet: the requester asks again once the name is free.
            return ResultCode.BUSY, None
        now = bool(request.flags & RequestFlag.NOW)
        take = op == RequestOp.TAKE
        try:
            max_rate_bps, rate_group = decode_rate_limit(
                request.fields.get(int(RequestField.RATE_LIMIT), b"")
            )
        except ValueError:
            return ResultCode.BAD_REQUEST, None
        return ResultCode.ACCEPTED, lambda: self._send_file(
            request.token,
            addr,
            source,
            remote,
            now,
            take=take,
            max_rate_bps=max_rate_bps,
            rate_group=rate_group,
            relative_export=None if absolute else path,
        )

    def _export_path(self, relative: str, *, directory: bool) -> Path | None:
        """A path inside the export directory, reached without following links.

        A path starting with a slash is anywhere on this machine instead; the
        caller has checked that this node allows that.
        """
        if relative.startswith("/"):
            anywhere = Path(os.path.normpath(relative))
            if any(part.startswith(CLAIM_PREFIX) for part in anywhere.resolve().parts):
                return None
            try:
                mode = os.lstat(anywhere).st_mode
            except OSError:
                return None
            return anywhere if (stat.S_ISDIR(mode) if directory else stat.S_ISREG(mode)) else None
        assert self.export_dir is not None
        try:
            parts = payload_parts(relative) if relative else ()
        except ValueError:
            return None
        if any(part.startswith(".") for part in parts):
            return None  # dot-names are never sent: a writer stages under one
        current = self.export_dir
        for part in parts:
            current = current / part
            try:
                mode = os.lstat(current).st_mode
            except OSError:
                return None
            if stat.S_ISLNK(mode):
                return None
        try:
            mode = os.lstat(current).st_mode
        except OSError:
            return None
        return current if (stat.S_ISDIR(mode) if directory else stat.S_ISREG(mode)) else None

    def _walk_export_parent_fd(self, relative: str) -> tuple[int, str]:
        """Open the parent directory of ``relative`` under ``export_dir`` without symlinks."""
        assert self.export_dir is not None
        parts = payload_parts(relative)
        if any(part.startswith(".") for part in parts):
            raise FileNotFoundError(relative)
        dir_flags = os.O_RDONLY | os.O_DIRECTORY | os.O_NOFOLLOW
        parent_fd = os.open(self.export_dir, os.O_RDONLY | os.O_DIRECTORY)
        try:
            for component in parts[:-1]:
                next_fd = os.open(component, dir_flags, dir_fd=parent_fd)
                os.close(parent_fd)
                parent_fd = next_fd
            return parent_fd, parts[-1]
        except BaseException:
            os.close(parent_fd)
            raise

    def _open_export_no_follow(self, relative: str) -> BinaryIO:
        parent_fd, leaf = self._walk_export_parent_fd(relative)
        try:
            raw = os.open(leaf, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK, dir_fd=parent_fd)
        finally:
            os.close(parent_fd)
        try:
            if not stat.S_ISREG(os.fstat(raw).st_mode):
                raise FileNotFoundError(relative)
            return cast(BinaryIO, os.fdopen(raw, "rb"))
        except BaseException:
            os.close(raw)
            raise

    def _unlink_export_no_follow(self, relative: str) -> None:
        parent_fd, leaf = self._walk_export_parent_fd(relative)
        try:
            info = os.stat(leaf, dir_fd=parent_fd, follow_symlinks=False)
            if not stat.S_ISREG(info.st_mode):
                raise FileNotFoundError(relative)
            os.unlink(leaf, dir_fd=parent_fd)
        finally:
            os.close(parent_fd)

    def _listing(
        self, target: Path, recursive: bool, pattern: str | None, absolute: bool = False
    ) -> bytes:
        # Paths outside the export are listed in full, with their leading slash.
        inside = self.export_dir is not None and target.resolve().is_relative_to(self.export_dir)
        lines: list[str] = []
        # In what the peer browses, dot-names are a writer's staging area and are
        # never offered. Elsewhere on the machine only ssync's own files are hidden.
        hidden = "." if inside else ".ssync"
        for root, dirs, files in os.walk(target, followlinks=False):
            dirs[:] = sorted(d for d in dirs if not d.startswith(hidden))
            for name in sorted(files):
                if name.startswith(hidden):
                    continue
                full = Path(root) / name
                try:
                    info = os.lstat(full)
                except OSError:
                    continue
                if not stat.S_ISREG(info.st_mode):
                    continue
                relative = (
                    full.relative_to(self.export_dir).as_posix()  # type: ignore[arg-type]
                    if inside and not absolute
                    else full.as_posix()
                )
                if pattern and not fnmatch.fnmatch(relative, pattern):
                    continue
                entry = {"path": relative, "size": info.st_size, "mtime_ns": info.st_mtime_ns}
                lines.append(json.dumps(entry, separators=(",", ":")))
                if len(lines) >= _LISTING_LIMIT:
                    break
            if not recursive or len(lines) >= _LISTING_LIMIT:
                break
        lines.sort(key=lambda line: json.loads(line)["path"])
        return ("\n".join(lines) + "\n").encode() if lines else b""

    def _send_listing(
        self,
        token: bytes,
        addr: tuple[str, int],
        target: Path,
        recursive: bool,
        pattern: str | None,
        now: bool,
        absolute: bool = False,
    ) -> None:
        listing = self._listing(target, recursive, pattern, absolute)
        self._send_reply(token, addr, ContentKind.DIRECTORY_LISTING, listing, now)

    def _send_queue_info(self, token: bytes, addr: tuple[str, int], now: bool) -> None:
        session = self.endpoint.session_if_open(addr)
        lines: list[str] = []
        if session is not None:
            for handle in session.live_handles():
                entry = {
                    "transfer_id": handle.manifest.transfer_id.hex(),
                    "path": handle.manifest.file_name,
                    "size": handle.manifest.file_size,
                    "chunks": handle.manifest.total_chunks,
                    "sent": handle.cursor,
                    "first_pass_done": handle.primary_done.is_set(),
                    "priority": handle.priority,
                }
                lines.append(json.dumps(entry, separators=(",", ":")))
        content = ("\n".join(lines) + "\n").encode() if lines else b""
        self._send_reply(token, addr, ContentKind.QUEUE_LISTING, content, now)

    def _send_reply(
        self,
        token: bytes,
        addr: tuple[str, int],
        kind: ContentKind,
        content: bytes,
        now: bool,
    ) -> None:
        spooled = self._spool / f"{token.hex()}.jsonl"
        spooled.write_bytes(content)
        session = self.endpoint.session_for(addr)
        try:
            handle = session.submit(
                spooled,
                remote_name=f"reply-{token.hex()}.jsonl",
                metadata=_reply_metadata(token, kind),
                priority=_REPLY_PRIORITY if now else _BACKGROUND_REPLY_PRIORITY,
            )
        except BaseException:
            spooled.unlink(missing_ok=True)
            raise

        # The spooled copy is the source until the transfer ends.
        def cleanup() -> None:
            handle.done.wait()
            spooled.unlink(missing_ok=True)

        threading.Thread(target=cleanup, name="ssync-reply-cleanup", daemon=True).start()

    def _send_file(
        self,
        token: bytes,
        addr: tuple[str, int],
        source: Path,
        remote: str,
        now: bool,
        *,
        take: bool = False,
        max_rate_bps: int = 0,
        rate_group: bytes = b"",
        relative_export: str | None = None,
    ) -> TransferHandle:
        session = self.endpoint.session_for(addr)
        priority = next(self._now_priority) if now else 0
        live = session.find_live(remote)
        if live is not None and not _is_sending(live, source):
            live = None  # another file took the name meanwhile: this one waits its turn
        if live is not None:
            if now:
                session.prioritize(live, priority)  # already going: just move it up
        else:
            open_source: Callable[[], BinaryIO] | None = None
            if relative_export is not None:
                rel = relative_export

                def _open_rel() -> BinaryIO:
                    return self._open_export_no_follow(rel)

                open_source = _open_rel
            live = session.submit(
                source,
                remote_name=remote,
                metadata={int(MetadataType.IN_REPLY_TO): token},
                priority=priority,
                max_rate_bps=max_rate_bps,
                rate_group=rate_group,
                reserve=0 if now else REPLY_RESERVE,  # an urgent file takes any place
                open_source=open_source,
            )
        if take:
            threading.Thread(
                target=self._remove_once_confirmed,
                args=(live, source),
                name="ssync-take",
                daemon=True,
            ).start()
        return live

    @staticmethod
    def _remove_once_confirmed(handle: TransferHandle, source: Path) -> None:
        """Remove only the version actually verified on the final sending attempt."""
        final = settled(handle)
        if not final.wait().completed:
            LOGGER.info("take of %s not confirmed; the file stays", source)
            return
        try:
            fd = os.open(source, os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK)
            try:
                expected = os.fstat(fd)
                if file_identity(expected) != final.identity:
                    LOGGER.info("%s changed while it was taken; the file stays", source)
                    return
                # A lease excludes in-place writers, including a same-size rewrite
                # that resets mtime while rename is changing the inode's ctime.
                _read_lease(fd)
                with claim_path(source, expected) as remove:
                    if remove is not None and fcntl.fcntl(fd, fcntl.F_GETLEASE) == fcntl.F_RDLCK:
                        remove()
                        LOGGER.info("removed %s after the peer took it", source)
            finally:
                os.close(fd)  # also releases the lease
        except FileNotFoundError:
            return
        except OSError:
            LOGGER.warning("could not remove taken file %s", source, exc_info=True)

    def _cancel(self, request: Request, addr: tuple[str, int]) -> ResultCode:
        session = self.endpoint.session_if_open(addr)
        if session is None:
            return ResultCode.NOT_FOUND
        transfer_id = request.fields.get(int(RequestField.TRANSFER_ID))
        path = _text(request, RequestField.PATH)
        if transfer_id is not None and len(transfer_id) != TRANSFER_ID_SIZE:
            return ResultCode.BAD_REQUEST
        if transfer_id is None and not path:
            return ResultCode.BAD_REQUEST
        normalized = "/".join(payload_parts(path)) if path else ""
        for handle in session.live_handles():
            if handle.manifest.transfer_id == transfer_id or (
                normalized
                and normalized in {handle.manifest.file_name, handle.manifest.published_name}
            ):
                session.cancel_transfer(handle)
                return ResultCode.ACCEPTED
        return ResultCode.NOT_FOUND


_F_OWNER_TID = getattr(fcntl, "F_OWNER_TID", 0)
_F_SETOWN_EX = getattr(fcntl, "F_SETOWN_EX", 15)


def _read_lease(fd: int) -> None:
    """Acquire a Linux read lease without changing process-wide signal handling."""
    # Linux sets the lease owner on acquisition. Direct its initial SIGIO to
    # this thread alone and block it until notifications have been disabled.
    previous = signal.pthread_sigmask(signal.SIG_BLOCK, {signal.SIGIO})
    try:
        owner = struct.pack("ii", _F_OWNER_TID, threading.get_native_id())
        fcntl.fcntl(fd, _F_SETOWN_EX, owner)
        fcntl.fcntl(fd, fcntl.F_SETLEASE, fcntl.F_RDLCK)
        fcntl.fcntl(fd, fcntl.F_SETOWN, 0)  # F_GETLEASE reports any later break
    finally:
        if signal.SIGIO not in previous:
            signal.sigtimedwait({signal.SIGIO}, 0)
            signal.pthread_sigmask(signal.SIG_UNBLOCK, {signal.SIGIO})


def _now(request: Request) -> bool:
    return bool(request.flags & RequestFlag.NOW)


def _is_sending(handle: Any, source: Path) -> bool:
    """Whether a transfer in flight is this very file, as it is now."""
    try:
        return bool(
            handle.source == source.resolve() and handle.identity == file_identity(source.stat())
        )
    except OSError:
        return False


_RATE_GROUP_MAX = 16
# The slowest a transfer can be told to go: below this a limit is a stall.
MIN_RATE_LIMIT_BPS = 1000
MAX_RATE_LIMIT_BPS = (1 << 64) - 1


def encode_rate_limit(max_rate_bps: int, group: bytes = b"") -> bytes:
    """A RATE_LIMIT field: bits per second, then the label of those sharing it."""
    if not 0 < max_rate_bps <= MAX_RATE_LIMIT_BPS or len(group) > _RATE_GROUP_MAX:
        raise ValueError(
            "rate must fit a positive unsigned 64-bit integer and label must fit 16 bytes"
        )
    return max_rate_bps.to_bytes(8, "big") + group


def decode_rate_limit(value: bytes) -> tuple[int, bytes]:
    """(bits per second, label) from a RATE_LIMIT field; (0, b"") when absent."""
    if not value:
        return 0, b""
    if len(value) < 8 or len(value) > 8 + _RATE_GROUP_MAX or not any(value[:8]):
        raise ValueError("malformed rate limit")
    # A limit too low to be meant is held to the floor, not obeyed to the bit.
    return max(MIN_RATE_LIMIT_BPS, int.from_bytes(value[:8], "big")), value[8:]


def _text(request: Request, field_tag: RequestField) -> str:
    return request.fields.get(int(field_tag), b"").decode("utf-8")


def _reply_metadata(token: bytes, kind: ContentKind) -> dict[int, bytes]:
    return {int(MetadataType.IN_REPLY_TO): token, int(MetadataType.CONTENT_KIND): bytes([kind])}
