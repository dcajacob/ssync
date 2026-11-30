"""Local control of a running node: a private Unix socket, one JSON line each way.

Clients (the ``ssync`` command and the monitor) send ``{"op": ..., ...}`` and get
``{"ok": true, ...}`` or ``{"ok": false, "error": ...}``. The socket lives in a
directory only the node's user can enter, so only that user can drive the node.
"""

from __future__ import annotations

import json
import logging
import os
import queue
import socket
import socketserver
import stat
import threading
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .claim import bind_unix_socket, claim_path
from .compat import SOCKET_TIMEOUT
from .manifest import fetch_prefix
from .node_requests import MAX_RATE_LIMIT_BPS, MIN_RATE_LIMIT_BPS, RequestRefused
from .output_dir import write_clear_request
from .sender_session import REPLY_RESERVE, latest
from .storage import payload_parts, unix_socket_path_problem
from .types import MetadataType, RequestOp, ResultCode

if TYPE_CHECKING:
    from .node import Node
    from .node_requests import _Pending
    from .receiver import Arrival

LOGGER = logging.getLogger(__name__)
_MAX_REQUEST_BYTES = 64 * 1024


# A system service's sockets (systemd RuntimeDirectory=ssync).
SERVICE_SOCKET_DIR = Path("/run/ssync")


def default_control_socket(bind_port: int) -> Path:
    """Where a node puts its control socket when not told otherwise.

    Under systemd with ``RuntimeDirectory=`` that is $RUNTIME_DIRECTORY; for a
    user's own node, $XDG_RUNTIME_DIR/ssync; otherwise a per-user /tmp dir.
    """
    service = os.environ.get("RUNTIME_DIRECTORY")
    if service:
        return Path(service.split(":")[0]) / f"node-{bind_port}.sock"
    runtime = os.environ.get("XDG_RUNTIME_DIR")
    base = Path(runtime) / "ssync" if runtime else Path(f"/tmp/ssync-{os.getuid()}")
    return base / f"node-{bind_port}.sock"


def find_control_socket(bind_port: int) -> Path:
    """For a client: this user's own node first, then a system service's."""
    own = default_control_socket(bind_port)
    service = SERVICE_SOCKET_DIR / f"node-{bind_port}.sock"
    return own if own.exists() or not service.exists() else service


class ControlError(Exception):
    def __init__(self, message: str, *, result: str | None = None) -> None:
        super().__init__(message)
        self.result = result


def _check_private(path: Path) -> None:
    """Refuse a control socket in a world-writable or another user's /tmp directory.

    Without a runtime directory the socket lives under /tmp, where another
    local user could have created the directory first and be answering.
    """
    directory = path.parent
    try:
        info = os.lstat(directory)
    except OSError:
        return  # nothing there: connecting will say so
    if info.st_mode & 0o002:
        raise ControlError(
            f"{directory} is world-writable and not a private directory; "
            "refusing to use the socket in it"
        )
    if directory.resolve() != Path(f"/tmp/ssync-{os.getuid()}"):
        return
    private = (
        stat.S_ISDIR(info.st_mode)
        and info.st_uid == os.getuid()
        and not info.st_mode & 0o027  # A control group may read/traverse, never write.
    )
    if not private:
        raise ControlError(
            f"{directory} is not a private directory of yours; refusing to use the socket in it"
        )


def _group_id(name: str) -> int:
    import grp

    try:
        return grp.getgrnam(name).gr_gid
    except KeyError:
        raise ValueError(f"no group named {name!r}") from None


# How many files sent by clients the node goes on answering questions about.
_PUSHES_REMEMBERED = 16_384

# Operations that need to send something to the peer.
_TRANSMITS = frozenset({"ls", "get", "take", "rm", "cancel", "queue", "push"})


def _rate_limit(request: dict[str, Any]) -> tuple[int, bytes]:
    """A client's limit on its own transfers: (bits per second, shared label)."""
    rate = int(request.get("max_rate_bps") or 0)
    group = bytes.fromhex(str(request.get("rate_group") or ""))
    if rate > MAX_RATE_LIMIT_BPS:
        raise ValueError("rate exceeds the 64-bit wire limit")
    if rate < 0 or len(group) > 16:
        raise ValueError("a rate limit cannot be negative, and its label is at most 16 bytes")
    if 0 < rate < MIN_RATE_LIMIT_BPS:
        raise ValueError(f"a rate limit is at least {MIN_RATE_LIMIT_BPS} bit/s; 0 is no limit")
    return rate, group


def call(path: Path, request: dict[str, Any], timeout: float = 60.0) -> dict[str, Any]:
    """Send one request to a node and return its answer; raise ControlError on failure."""
    _check_private(path)
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as sock:
            sock.settimeout(timeout)
            sock.connect(str(path))
            sock.sendall(json.dumps(request).encode() + b"\n")
            with sock.makefile("rb") as stream:
                line = stream.readline()
    except FileNotFoundError:
        raise ControlError(f"no node is running at {path}") from None
    except ConnectionRefusedError:
        raise ControlError(f"the node at {path} is not accepting requests") from None
    except SOCKET_TIMEOUT:
        raise ControlError("the node did not answer in time") from None
    except PermissionError:
        raise ControlError(
            f"not allowed to use the node at {path}; "
            "run as the node's user or join its control group"
        ) from None
    except OSError as exc:
        raise ControlError(f"cannot reach the node at {path}: {exc}") from None
    if not line:
        raise ControlError("the node closed the connection without answering")
    try:
        answer: dict[str, Any] = json.loads(line)
    except ValueError:
        raise ControlError("the node sent an answer that could not be read") from None
    if not answer.get("ok"):
        raise ControlError(str(answer.get("error", "request failed")), result=answer.get("result"))
    return answer


class _Handler(socketserver.StreamRequestHandler):
    server: ControlServer
    timeout = 30.0

    def handle(self) -> None:
        try:
            line = self.rfile.readline(_MAX_REQUEST_BYTES)
        except OSError:
            return
        if not line:
            return
        try:
            request = json.loads(line)
            if not isinstance(request, dict):
                raise ValueError("request must be a JSON object")
            answer = {"ok": True, **self.server.dispatch(request)}
        except RequestRefused as exc:
            name = exc.result.name if exc.result is not None else "NO_ANSWER"
            answer = {"ok": False, "error": str(exc), "result": name.lower()}
        except SOCKET_TIMEOUT as exc:
            answer = {"ok": False, "error": f"no answer from the peer: {exc}"}
        except (ValueError, KeyError, TypeError, OverflowError, OSError, RuntimeError) as exc:
            answer = {"ok": False, "error": str(exc)}
        try:
            self.wfile.write(json.dumps(answer, default=str).encode() + b"\n")
        except OSError:
            pass


@dataclass
class _Fetch:
    arrival: Arrival
    token: bytes
    landing: str
    wire_name: str
    next_probe_s: float
    last_progress: tuple[int, int] | None = None
    failure: ResultCode | None = None
    probe: _Pending | None = None
    transfer_id: bytes | None = None

    @property
    def is_terminal(self) -> bool:
        return (
            self.arrival.verified is not None
            or self.arrival.withdrawn
            or self.failure is not None
        )


_MAX_CONTROL_CONNECTIONS = 64


class ControlServer(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True

    def __init__(self, node: Node, path: Path, group: str | None = None) -> None:
        """``group``: members of this group may also drive the node (socket 0660,
        directory 0750); otherwise only the node's own user can (0600, 0700)."""
        self.node = node
        self.path = path
        self._instance_id = uuid.uuid4().hex
        self._conn_slots = threading.BoundedSemaphore(_MAX_CONTROL_CONNECTIONS)
        problem = unix_socket_path_problem(path)
        if problem is not None:
            raise ValueError(
                f"control {problem}: {path}; choose a shorter one with --control-socket"
            )
        # Keyed by token hex so concurrent GETs to the same landing never collide.
        self._fetches: dict[str, _Fetch] = {}
        self._latest_fetch_by_landing: dict[str, str] = {}
        self._marks_lock = threading.Lock()
        # Files pushed through this socket, so a client can follow them to the end.
        self._pushed: dict[str, Any] = {}
        self._poll_deadlines: dict[str, float] = {}
        self._push_errors: dict[str, dict[str, Any]] = {}
        # Files a client sent that are waiting for room in the session. They
        # are handed over by a worker, so the client is answered at once
        # however many it sends; _queued says what each is until then.
        self._push_queues: dict[bool, queue.SimpleQueue[tuple[str, Callable[[], Any]] | None]] = {
            False: queue.SimpleQueue(),
            True: queue.SimpleQueue(),
        }
        self._queued: dict[str, dict[str, Any]] = {}
        self._push_workers: dict[bool, threading.Thread] = {}
        self._push_stopping = False
        gid = _group_id(group) if group else None
        try:
            path.parent.mkdir(parents=True, mode=0o700)
            created_directory = True
        except FileExistsError:
            created_directory = False
        directory = path.parent.stat()
        owner = directory.st_uid
        if owner not in {os.getuid(), 0}:
            # Whoever owns the directory could swap the socket for their own.
            raise ValueError(
                f"control socket directory {path.parent} belongs to another user (uid {owner}); "
                "remove it or choose another with --control-socket"
            )
        if not created_directory:
            try:
                _check_private(path)
            except ControlError as exc:
                raise ValueError(str(exc)) from exc
        # Remember exactly which directory we created. An existing project
        # or systemd directory retains its administrator's ownership and mode.
        marker = path.parent / ".ssync-control-directory"
        identity = f"{directory.st_dev}:{directory.st_ino}\n".encode()
        if created_directory:
            marker.write_bytes(identity)
        if gid is not None:
            traverse = stat.S_IXGRP if gid == directory.st_gid else stat.S_IXOTH
            if created_directory or not directory.st_mode & traverse:
                managed = created_directory
                if not managed and owner == os.getuid():
                    try:
                        if stat.S_ISREG(marker.lstat().st_mode):
                            with marker.open("rb") as record:
                                managed = record.read(len(identity) + 1) == identity
                    except FileNotFoundError:
                        pass
                if not managed:
                    raise ValueError(
                        f"control group {group} cannot traverse {path.parent}; "
                        "grant it directory access or choose a dedicated socket directory"
                    )
                os.chown(path.parent, -1, gid)
                os.chmod(path.parent, 0o750)
        try:
            previous = path.lstat()
        except FileNotFoundError:
            previous = None
        if previous is not None:
            if not stat.S_ISSOCK(previous.st_mode):
                raise ValueError(f"control socket path already exists and is not a socket: {path}")
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as probe:
                probe.settimeout(1)
                try:
                    probe.connect(str(path))
                except ConnectionRefusedError:
                    with claim_path(path, previous) as remove:
                        if remove is None:
                            raise OSError(
                                f"control socket changed during startup: {path}"
                            ) from None
                        remove()
                else:
                    raise OSError(f"another node is already running at {path}")
        self._socket_gid = gid
        self._socket_mode = 0o660 if gid is not None else 0o600
        super().__init__(str(path), _Handler)
        self._thread: threading.Thread | None = None

    def server_bind(self) -> None:
        self._socket_stat = bind_unix_socket(
            self.socket,
            self.path,
            mode=self._socket_mode,
            gid=self._socket_gid,
            backlog=self.request_queue_size,
        )

    def server_activate(self) -> None:
        pass  # bind_unix_socket already listened before publishing the path

    def process_request(self, request: Any, client_address: Any) -> None:
        if not self._conn_slots.acquire(blocking=False):
            self.shutdown_request(request)
            return
        try:
            super().process_request(request, client_address)
        except BaseException:
            self._conn_slots.release()
            raise

    def process_request_thread(self, request: Any, client_address: Any) -> None:
        try:
            super().process_request_thread(request, client_address)
        finally:
            self._conn_slots.release()

    def start(self) -> None:
        self._thread = threading.Thread(
            target=self.serve_forever, name="ssync-control", daemon=True
        )
        self._thread.start()

    def stop(self) -> None:
        if self._thread is not None:  # shutdown() waits for a loop that must be running
            self.shutdown()
            self._thread.join()
            self._thread = None
        with self._marks_lock:
            self._push_stopping = True
            workers = list(self._push_workers.items())
            for urgent, _ in workers:
                self._push_queues[urgent].put(None)
        for _, worker in workers:
            worker.join(timeout=5)  # a hand-over waiting for room ends with the node
        self.server_close()
        try:
            with claim_path(self.path, self._socket_stat) as remove:
                if remove is not None:
                    remove()
        except FileNotFoundError:
            pass

    def _trim_fetches_locked(self) -> None:
        """Bound terminal fetch history without ever evicting a live GET/TAKE."""
        terminal = [key for key, fetch in self._fetches.items() if fetch.is_terminal]
        excess = len(terminal) - _PUSHES_REMEMBERED
        for key in terminal[: max(0, excess)]:
            fetch = self._fetches.pop(key, None)
            if fetch is not None and self._latest_fetch_by_landing.get(fetch.landing) == key:
                self._latest_fetch_by_landing.pop(fetch.landing, None)

    def _trim_pushes_locked(self) -> None:
        # Only terminal receipts are history. A recent poll also reserves its
        # receipt through the interval between completion and the next poll.
        now = time.monotonic()
        for receipts in (self._push_errors, self._pushed):
            excess = len(receipts) - _PUSHES_REMEMBERED
            if excess <= 0:
                continue
            expired = []
            for key in receipts:
                if self._poll_deadlines.get(key, 0) > now:
                    continue
                if receipts is self._pushed:
                    handle = latest(self._pushed[key])
                    if not handle.done.is_set() or (handle.carried and not handle.resumed.is_set()):
                        continue
                expired.append(key)
                if len(expired) == excess:
                    break
            for key in expired:
                del receipts[key]
                self._poll_deadlines.pop(key, None)

    def _hand_over_pushes(self, urgent: bool) -> None:
        while (item := self._push_queues[urgent].get()) is not None:
            transfer_id, hand_over = item
            try:
                handle = hand_over()
            except InterruptedError:  # an OSError too, so it must come first
                error = "the node stopped before it was sent"
            except (OSError, ValueError) as exc:
                error = str(exc)
            else:
                with self._marks_lock:
                    self._queued.pop(transfer_id, None)
                    self._pushed[transfer_id] = handle
                    self._trim_pushes_locked()
                continue
            LOGGER.warning("a file a client sent was not handed over: %s", error)
            with self._marks_lock:
                receipt = self._queued.pop(transfer_id)
                self._push_errors[transfer_id] = {**receipt, "error": error}
                self._trim_pushes_locked()

    def _check_anywhere(self, path: str) -> bool:
        """Whether ``path`` is absolute on the peer; refused unless allowed here too."""
        if not path.startswith("/"):
            return False
        if not self.node.config.allow_anywhere:
            raise ValueError(
                "absolute paths on the peer need --allow-anywhere on this node and on the peer"
            )
        return True

    def dispatch(self, request: dict[str, Any]) -> dict[str, Any]:
        node = self.node
        requests = node.endpoint.requests
        op = request.get("op")
        # A confirmation belongs to the daemon and peer that supplied the listing.
        # Older daemons reject these new operations instead of ignoring a guard.
        peer = node.endpoint.peer
        context = (
            f"{self._instance_id}/{peer[0]}:{peer[1]}/{node.endpoint.peer_context_tag()}"
            if peer
            else None
        )
        if op in {"confirmed_take", "confirmed_rm"} or "expected_peer_context" in request:
            if context is None or request.get("expected_peer_context") != context:
                raise ValueError("the selected peer changed; choose the files again")
            if op in {"confirmed_take", "confirmed_rm"}:
                op = op.removeprefix("confirmed_")
        if op == "pass":
            action = str(request.get("action") or "")
            if action == "start":
                seconds = request.get("seconds")
                node.start_pass(float(seconds) if seconds is not None else None)
            elif action in {"stop", "end"}:
                node.end_pass()
            elif action:
                raise ValueError("pass takes start or stop")
            return {"status": {**node.status(), "peer_context": context}}
        needs_peer = (
            op in _TRANSMITS
            and not request.get("local")
            and not (op == "ls" and request.get("cached"))
        )
        if needs_peer and node.endpoint.quiet:
            raise ValueError(
                "this node is silent: open a pass (ssync pass start) or wait for the peer to call"
            )
        if op == "status":
            if request.get("with_listing"):
                listing, _ = node.endpoint.peer_listing_snapshot()
                return {
                    "status": {**node.status(), "peer_context": context},
                    "files": listing or [],
                }
            return {"status": {**node.status(), "peer_context": context}}
        if op == "ls":
            if request.get("cached"):
                listing, _ = node.endpoint.peer_listing_snapshot()
                return {"files": listing or []}
            self._check_anywhere(str(request.get("path", "")))
            path = str(request.get("path", ""))
            recursive = bool(request.get("recursive", True))
            pattern = request.get("pattern") or None
            # Someone is waiting at a prompt, so it goes ahead of other listings.
            files = requests.list_files(path, recursive=recursive, pattern=pattern, now=True)
            if path == "" and recursive and pattern is None:
                # The whole listing: what `ls --cached` and the monitor show from now on.
                node.endpoint.update_peer_listing(files)
            return {"files": files}
        if op in {"get", "take"}:
            path = str(request["path"])
            save_as = request.get("save_as") or None
            if self._check_anywhere(path) and not save_as:
                save_as = path.rstrip("/").rpartition("/")[2]  # lands in the inbox by name
            landing = "/".join(payload_parts(save_as or path))
            receiver = node.endpoint.receiver
            if receiver is None:
                raise ValueError("this node has no inbox, so it cannot receive files")
            max_rate_bps, rate_group = _rate_limit(request)
            token = uuid.uuid4().bytes
            wire_name = fetch_prefix(token) + landing
            watch = receiver.watch_arrival(landing, token)
            ask = requests.take if op == "take" else requests.get
            try:
                ask(
                    path,
                    token=token,
                    now=bool(request.get("now", False)),
                    # Older v2 peers cannot identify an already-running transfer they
                    # join. A unique wire name makes them send a token-tagged copy.
                    save_as=wire_name,
                    max_rate_bps=max_rate_bps,
                    rate_group=rate_group,
                )
            except BaseException:
                receiver.unwatch_arrival(landing, token, watch)
                raise
            token_hex = token.hex()
            with self._marks_lock:
                # Clear finished records for this landing, while keeping any
                # concurrent still-active fetches for it intact.
                for old_key in [
                    k
                    for k, f in self._fetches.items()
                    if f.landing == landing and f.is_terminal
                ]:
                    self._fetches.pop(old_key, None)
                self._fetches[token_hex] = _Fetch(
                    watch, token, landing, wire_name, time.monotonic() + 2
                )
                self._latest_fetch_by_landing[landing] = token_hex
                self._trim_fetches_locked()
            return {"landing": landing, "request_id": token_hex}
        if op == "clear_inbox":
            receiver = node.endpoint.receiver
            if receiver is None or str(receiver.config.output_dir.resolve()) != request.get(
                "expected"
            ):
                raise ValueError("the selected inbox changed; confirm the new directory")
            write_clear_request(receiver.config.output_dir)
            return {}
        if op == "arrived":
            landing = "/".join(payload_parts(str(request["path"])))
            receiver = node.endpoint.receiver
            req_id = request.get("request_id")
            with self._marks_lock:
                key = (
                    str(req_id)
                    if req_id is not None
                    else self._latest_fetch_by_landing.get(landing)
                )
                fetch = self._fetches.get(key) if key is not None else None
                if fetch is None or fetch.landing != landing:
                    raise ValueError(f"no current fetch record for {landing}")
                fetch_token = fetch.token
                fetch_tid = fetch.transfer_id
            progress: tuple[int, int] | None = None
            if receiver is not None:
                try:
                    progress = receiver.transfer_progress(
                        landing, token=fetch_token, transfer_id=fetch_tid
                    )
                except TypeError:
                    # Test doubles may monkeypatch transfer_progress(landing).
                    progress = receiver.transfer_progress(landing)
            probe_token: bytes | None = None
            previous_probe: _Pending | None = None
            with self._marks_lock:
                if fetch.probe is not None and fetch.probe.answered.is_set():
                    reply = fetch.probe
                    fetch.probe = None
                    if reply.related_transfer_id is not None and receiver is not None:
                        fetch.transfer_id = reply.related_transfer_id
                        fetch.failure = receiver.bind_arrival(
                            landing, reply.related_transfer_id, fetch.arrival
                        )
                    if reply.result == ResultCode.NOT_SUPPORTED:
                        fetch.next_probe_s = float("inf")
                    elif reply.result != ResultCode.ACCEPTED:
                        fetch.failure = reply.result
                verified = fetch.arrival.verified
                if verified is not None:
                    self._trim_fetches_locked()
                    answer = {"arrived": True, "verified": verified, "size": fetch.arrival.size}
                    if request.get("include_identity") and verified:
                        digest = fetch.arrival.digest
                        if fetch.arrival.identity is None or digest is None:
                            raise ValueError(f"{landing} is no longer available")
                        algorithm, checksum = digest
                        return {
                            **answer,
                            "identity": fetch.arrival.identity,
                            "checksum_type": int(algorithm),
                            "digest": checksum.hex(),
                        }
                    return answer
                if fetch.arrival.withdrawn:
                    self._trim_fetches_locked()
                    return {"arrived": False, "withdrawn": True}
                if fetch.failure is not None:
                    self._trim_fetches_locked()
                    raise RequestRefused(RequestOp.FETCH_STATUS, fetch.failure)
                now = time.monotonic()
                if progress != fetch.last_progress:
                    fetch.last_progress = progress
                    fetch.next_probe_s = max(fetch.next_probe_s, now + 2)
                if now >= fetch.next_probe_s and not node.endpoint.quiet:
                    fetch.next_probe_s = now + 5
                    probe_token = fetch.token
                    previous_probe = fetch.probe
            if probe_token is not None:
                started_probe = requests.probe_fetch(probe_token, previous_probe)
                with self._marks_lock:
                    if fetch.probe is previous_probe:
                        fetch.probe = started_probe
            if progress is None:
                return {"arrived": False}
            return {"arrived": False, "bytes": progress[0], "size": progress[1]}
        if op == "progress":
            with self._marks_lock:
                transfer_id = str(request["transfer_id"])
                handle = self._pushed.get(transfer_id)
                queued = self._queued.get(transfer_id) or self._push_errors.get(transfer_id)
                if handle is not None:
                    handle = latest(handle)
                    active = not handle.done.is_set() or (
                        handle.carried and not handle.resumed.is_set()
                    )
                else:
                    active = queued is not None and queued["error"] is None
                if active:
                    self._poll_deadlines[transfer_id] = time.monotonic() + 60
                else:
                    self._poll_deadlines.pop(transfer_id, None)
            if handle is None:
                if queued:
                    error = queued.get("error")
                    return {
                        "size": queued["size"],
                        "bytes": 0,
                        "first_pass_done": False,
                        "repaired_chunks": 0,
                        "waiting": False,
                        "queued": error is None,
                        "done": error is not None,
                        "outcome": None if error is None else "refused",
                        "reason": error or "",
                    }
            if handle is None:
                raise ValueError("no such transfer was sent through this node's control socket")
            handle = latest(handle)
            manifest = handle.manifest
            result = handle.result if handle.done.is_set() else None
            # Cut short by silence and due to go again: not over, only waiting.
            waiting = handle.carried and not handle.resumed.is_set()
            if waiting:
                result = None
            return {
                "size": manifest.file_size,
                "bytes": min(handle.cursor * manifest.chunk_size, manifest.file_size),
                "first_pass_done": handle.primary_done.is_set(),
                "repaired_chunks": handle.repaired_chunks,
                "waiting": waiting,
                "done": result is not None,
                "outcome": result.outcome if result is not None else None,
                "reason": result.reason if result is not None else "",
            }
        if op == "rm":
            self._check_anywhere(str(request["path"]))
            requests.delete(str(request["path"]))
            return {}
        if op == "cancel":
            raw_tid = request.get("transfer_id")
            cancel_tid: bytes | None = bytes.fromhex(str(raw_tid)) if raw_tid else None
            raw_path = request.get("path")
            cancel_path: str | None = (
                "/".join(payload_parts(str(raw_path))) if raw_path else None
            )
            if cancel_tid is None and cancel_path is None:
                raise ValueError("cancel needs a path or transfer_id")
            if request.get("local"):
                session = node.endpoint.session_if_open(peer) if peer is not None else None
                handle = None
                if session is not None:
                    if cancel_tid is not None:
                        handle = next(
                            (
                                h
                                for h in session.live_handles()
                                if h.manifest.transfer_id == cancel_tid
                            ),
                            None,
                        )
                    elif cancel_path is not None:
                        handle = session.find_live(cancel_path)
                if session is None or handle is None:
                    raise ValueError(f"not sending {cancel_path or raw_tid}")
                session.cancel_transfer(handle)
            else:
                if cancel_tid is not None:
                    requests.cancel(transfer_id=cancel_tid)
                else:
                    assert cancel_path is not None
                    # Older v2 responders keep our token-prefixed wire name on
                    # GET/TAKE. Cancel using the active fetch's transfer ID or
                    # wire name first, falling back to the visible path.
                    candidates: list[tuple[bytes | None, str]] = []
                    with self._marks_lock:
                        for fetch in reversed(list(self._fetches.values())):
                            if fetch.landing == cancel_path and not fetch.is_terminal:
                                candidates.append((fetch.transfer_id, fetch.wire_name))
                    cancelled_remote = False
                    for bound_tid, wire_name in candidates:
                        try:
                            if bound_tid is not None:
                                requests.cancel(transfer_id=bound_tid)
                            else:
                                requests.cancel(path=wire_name)
                            cancelled_remote = True
                            break
                        except RequestRefused as exc:
                            if exc.result != ResultCode.NOT_FOUND:
                                raise
                    if not cancelled_remote:
                        requests.cancel(path=cancel_path)
            return {}
        if op == "queue":
            if request.get("local"):
                return {"files": node.status()["sending"]}
            return {"files": requests.queue_info()}
        if op == "push":
            source = Path(str(request["source"]))
            if not source.is_absolute():
                raise ValueError("push needs an absolute source path")
            destination = str(request.get("destination") or "")
            remote = request.get("remote_name") or (
                destination if destination and not destination.startswith("/") else source.name
            )
            priority = 1 << 20 if request.get("now") else 0
            metadata: dict[int, bytes] = {}
            if self._check_anywhere(destination):
                # It arrives in a holding directory and the peer moves it into place.
                metadata[int(MetadataType.DESTINATION)] = destination.encode("utf-8")
                safe_leaf = source.name
                if safe_leaf.startswith(".ssync"):
                    safe_leaf = f"file-{safe_leaf.lstrip('.')}"
                remote = f".anywhere-{uuid.uuid4().hex[:12]}/{safe_leaf}"
            max_rate_bps, rate_group = _rate_limit(request)
            # What can be refused now is; the rest is found out at hand-over.
            size = source.stat().st_size
            if not source.is_file():
                raise ValueError(f"{source} is not a file")
            if size > node.config.sender.max_live_bytes:
                raise ValueError("file exceeds sender session allocation limit")
            identity = uuid.uuid4().bytes
            transfer_id = identity.hex()
            session = node.session()

            def hand_over() -> Any:
                return session.submit(
                    source,
                    remote_name=remote,
                    transfer_id=identity,
                    priority=priority,
                    metadata=metadata or None,
                    max_rate_bps=max_rate_bps,
                    rate_group=rate_group,
                    reserve=0 if priority else REPLY_RESERVE,  # an urgent file takes any place
                )

            with self._marks_lock:
                if self._push_stopping:
                    raise ValueError("the node is stopping")
                self._queued[transfer_id] = {"size": size, "error": None}
                urgent = bool(priority)
                if urgent not in self._push_workers:
                    worker = threading.Thread(
                        target=self._hand_over_pushes,
                        args=(urgent,),
                        name="ssync-push",
                        daemon=True,
                    )
                    self._push_workers[urgent] = worker
                    worker.start()
                self._push_queues[urgent].put((transfer_id, hand_over))
            return {"transfer_id": transfer_id}
        raise ValueError(f"unknown operation {op!r}")
