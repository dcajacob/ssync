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

import fnmatch
import itertools
import json
import logging
import os
import stat
import tempfile
import threading
import time
import uuid
from collections import OrderedDict
from collections.abc import Callable
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .frames import Request, TransferStatus, encode_request, encode_request_result
from .sender_session import REPLY_RESERVE, file_identity, settled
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
    answered: threading.Event = field(default_factory=threading.Event)
    delivered: threading.Event = field(default_factory=threading.Event)
    result: ResultCode | None = None
    file_info: RemoteFileInfo | None = None
    content: bytes | None = None


class RequestClient:
    """Asks the configured peer, repeating each request until it is answered."""

    def __init__(self, endpoint: Endpoint) -> None:
        self.endpoint = endpoint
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
            pending = self._pending.get(status.transfer_id)
        if pending is None:
            return False
        if status.kind == StatusKind.FILE_INFO_RESPONSE:
            pending.file_info, pending.result = status.file_info, ResultCode.ACCEPTED
        elif status.kind == StatusKind.REQUEST_RESULT:
            if status.result == ResultCode.BUSY:
                return True  # not yet: keep asking
            pending.result = status.result
        else:
            return False
        pending.answered.set()
        if pending.result != ResultCode.ACCEPTED or pending.op not in _REPLY_KINDS:
            pending.delivered.set()
        return True

    def ask(
        self,
        op: RequestOp,
        fields: dict[int, bytes] | None = None,
        *,
        flags: int = 0,
        timeout: float = 10.0,
    ) -> _Pending:
        """Send a request until answered; for LIST/QUEUE_INFO, until delivered."""
        peer = self.endpoint.peer
        if peer is None:
            raise RuntimeError("no peer configured for requests")
        if op in _REPLY_KINDS and self.endpoint.receiver is None:
            raise RuntimeError("receiving a listing needs this node to accept files")
        token = uuid.uuid4().bytes
        raw = encode_request(Request(token, int(op), flags, dict(fields or {})))
        pending = _Pending(op)
        with self._lock:
            self._pending[token] = pending
        config = self.endpoint.sender.config
        repeat_s = max(0.1, config.feedback_wait_s / max(1, config.manifest_repeats))
        deadline = time.monotonic() + timeout
        try:
            while not pending.answered.is_set():
                now = time.monotonic()
                if now >= deadline:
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
    ) -> None:
        """Ask for a file; it arrives later as an ordinary incoming file."""
        self._ask_for_file(RequestOp.GET, path, now, save_as, max_rate_bps, rate_group, timeout)

    def take(
        self,
        path: str,
        *,
        now: bool = False,
        save_as: str | None = None,
        max_rate_bps: int = 0,
        rate_group: bytes = b"",
        timeout: float = 10.0,
    ) -> None:
        """Ask for a file that the peer removes once this node has confirmed it."""
        self._ask_for_file(RequestOp.TAKE, path, now, save_as, max_rate_bps, rate_group, timeout)

    def _ask_for_file(
        self,
        op: RequestOp,
        path: str,
        now: bool,
        save_as: str | None,
        max_rate_bps: int,
        rate_group: bytes,
        timeout: float,
    ) -> None:
        fields = {int(RequestField.PATH): path.encode("utf-8")}
        if save_as:
            fields[int(RequestField.SAVE_AS)] = save_as.encode("utf-8")
        if max_rate_bps > 0:
            fields[int(RequestField.RATE_LIMIT)] = encode_rate_limit(max_rate_bps, rate_group)
        self.ask(op, fields, flags=int(RequestFlag.NOW) if now else 0, timeout=timeout)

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
        self._lock = threading.Lock()
        self._now_priority = itertools.count(1)
        self._work = ThreadPoolExecutor(max_workers=1, thread_name_prefix="ssync-requests")
        # Files the peer asks for wait here for room in the session. They have
        # a worker of their own so that listings are never stuck behind them.
        self._files = ThreadPoolExecutor(max_workers=1, thread_name_prefix="ssync-request-files")
        self._spool = Path(tempfile.mkdtemp(prefix="ssync-replies-"))

    def close(self) -> None:
        self._work.shutdown(wait=True, cancel_futures=True)
        self._files.shutdown(wait=True, cancel_futures=True)
        for leftover in self._spool.glob("*"):
            leftover.unlink(missing_ok=True)
        self._spool.rmdir()

    def handle(self, request: Request, addr: tuple[str, int]) -> None:
        with self._lock:
            served = self._served.get(request.token)
        if served is not None:
            self._answer(request.token, served, addr)  # a repeat: same answer, no new work
            return
        op = RequestOp(request.op)
        try:
            result, work = self._admit(op, request, addr)
        except (ValueError, UnicodeDecodeError):
            result, work = ResultCode.BAD_REQUEST, None
        if result != ResultCode.BUSY:  # "not yet": the requester asks again, and may then succeed
            with self._lock:
                self._served[request.token] = result
                while len(self._served) > _SERVED_TOKEN_LIMIT:
                    self._served.popitem(last=False)
        self._answer(request.token, result, addr)
        if work is not None:
            sends_a_file = op in {RequestOp.GET, RequestOp.TAKE}
            (self._files if sends_a_file else self._work).submit(self._run, op, work)

    def _answer(self, token: bytes, result: ResultCode, addr: tuple[str, int]) -> None:
        self.endpoint.send_control(encode_request_result(token, result), addr)

    @staticmethod
    def _run(op: RequestOp, work: Callable[[], None]) -> None:
        try:
            work()
        except Exception:  # The answer was ACCEPTED; failures can only be logged.
            LOGGER.exception("serving %s failed", op.name)

    def _admit(
        self, op: RequestOp, request: Request, addr: tuple[str, int]
    ) -> tuple[ResultCode, Callable[[], None] | None]:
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
                request.token, addr, target, recursive, pattern, _now(request)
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
                source.unlink()
            except FileNotFoundError:
                return ResultCode.NOT_FOUND, None
            except OSError:
                LOGGER.warning("could not delete %s", source, exc_info=True)
                return ResultCode.NOT_PERMITTED, None
            LOGGER.info("deleted %s at the peer's request", source)
            return ResultCode.ACCEPTED, None
        remote = "/".join(
            payload_parts(
                _text(request, RequestField.SAVE_AS) or (source.name if absolute else path)
            )
        )
        if source.stat().st_size > self.endpoint.sender.config.max_live_bytes:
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
        )

    def _export_path(self, relative: str, *, directory: bool) -> Path | None:
        """A path inside the export directory, reached without following links.

        A path starting with a slash is anywhere on this machine instead; the
        caller has checked that this node allows that.
        """
        if relative.startswith("/"):
            anywhere = Path(os.path.normpath(relative))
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

    def _listing(self, target: Path, recursive: bool, pattern: str | None) -> bytes:
        # Paths outside the export are listed in full, with their leading slash.
        inside = self.export_dir is not None and target.is_relative_to(self.export_dir)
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
                    if inside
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
    ) -> None:
        listing = self._listing(target, recursive, pattern)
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
    ) -> None:
        session = self.endpoint.session_for(addr)
        priority = next(self._now_priority) if now else 0
        version = os.lstat(source)
        live = session.find_live(remote)
        if live is not None and not _is_sending(live, source):
            live = None  # another file took the name meanwhile: this one waits its turn
        if live is not None:
            if now:
                session.prioritize(live, priority)  # already going: just move it up
        else:
            live = session.submit(
                source,
                remote_name=remote,
                metadata={int(MetadataType.IN_REPLY_TO): token},
                priority=priority,
                max_rate_bps=max_rate_bps,
                rate_group=rate_group,
                reserve=0 if now else REPLY_RESERVE,  # an urgent file takes any place
            )
        if take:
            threading.Thread(
                target=self._remove_once_confirmed,
                args=(live, source, version),
                name="ssync-take",
                daemon=True,
            ).start()

    @staticmethod
    def _remove_once_confirmed(handle: Any, source: Path, version: os.stat_result) -> None:
        """A taken file goes only after the requester has verified its copy."""
        if not settled(handle).wait().completed:
            LOGGER.info("take of %s not confirmed; the file stays", source)
            return
        try:
            current = os.lstat(source)
            same = (current.st_ino, current.st_size, current.st_mtime_ns) == (
                version.st_ino,
                version.st_size,
                version.st_mtime_ns,
            )
            if same:
                source.unlink()
                LOGGER.info("removed %s after the peer took it", source)
            else:
                LOGGER.info("%s changed while it was taken; the file stays", source)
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
        for handle in session.live_handles():
            if handle.manifest.transfer_id == transfer_id or (
                path and handle.manifest.file_name == "/".join(payload_parts(path))
            ):
                session.cancel_transfer(handle)
                return ResultCode.ACCEPTED
        return ResultCode.NOT_FOUND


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


def encode_rate_limit(max_rate_bps: int, group: bytes = b"") -> bytes:
    """A RATE_LIMIT field: bits per second, then the label of those sharing it."""
    if max_rate_bps <= 0 or len(group) > _RATE_GROUP_MAX:
        raise ValueError("a rate limit is positive and its label at most 16 bytes")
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
