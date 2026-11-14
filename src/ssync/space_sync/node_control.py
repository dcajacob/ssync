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
from pathlib import Path
from typing import TYPE_CHECKING, Any

from .node_requests import MIN_RATE_LIMIT_BPS, RequestRefused
from .sender_session import REPLY_RESERVE, latest
from .storage import payload_parts, unix_socket_path_problem
from .types import MetadataType

if TYPE_CHECKING:
    from .node import Node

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
    pass


def _check_private(path: Path) -> None:
    """Refuse a control socket in a /tmp directory that is not this user's own.

    Without a runtime directory the socket lives under /tmp, where another
    local user could have created the directory first and be answering.
    """
    directory = path.parent
    if directory != Path(f"/tmp/ssync-{os.getuid()}"):
        return
    try:
        info = os.lstat(directory)
    except OSError:
        return  # nothing there: connecting will say so
    private = stat.S_ISDIR(info.st_mode) and info.st_uid == os.getuid() and not info.st_mode & 0o077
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
    except TimeoutError:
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
        raise ControlError(str(answer.get("error", "request failed")))
    return answer


class _Handler(socketserver.StreamRequestHandler):
    server: ControlServer

    def handle(self) -> None:
        line = self.rfile.readline(_MAX_REQUEST_BYTES)
        try:
            request = json.loads(line)
            if not isinstance(request, dict):
                raise ValueError("request must be a JSON object")
            answer = {"ok": True, **self.server.dispatch(request)}
        except RequestRefused as exc:
            name = exc.result.name if exc.result is not None else "NO_ANSWER"
            answer = {"ok": False, "error": str(exc), "result": name.lower()}
        except TimeoutError as exc:
            answer = {"ok": False, "error": f"no answer from the peer: {exc}"}
        except (ValueError, KeyError, TypeError, OSError, RuntimeError) as exc:
            answer = {"ok": False, "error": str(exc)}
        self.wfile.write(json.dumps(answer, default=str).encode() + b"\n")


class ControlServer(socketserver.ThreadingUnixStreamServer):
    daemon_threads = True

    def __init__(self, node: Node, path: Path, group: str | None = None) -> None:
        """``group``: members of this group may also drive the node (socket 0660,
        directory 0750); otherwise only the node's own user can (0600, 0700)."""
        self.node = node
        self.path = path
        problem = unix_socket_path_problem(path)
        if problem is not None:
            raise ValueError(
                f"control {problem}: {path}; choose a shorter one with --control-socket"
            )
        # Per landing path: transfers already complete when it was asked for.
        self._marks: dict[str, set[str]] = {}
        self._asked_s: dict[str, float] = {}
        self._marks_lock = threading.Lock()
        # Files pushed through this socket, so a client can follow them to the end.
        self._pushed: dict[str, Any] = {}
        # Files a client sent that are waiting for room in the session. They
        # are handed over by a worker, so the client is answered at once
        # however many it sends; _queued says what each is until then.
        self._push_queue: queue.SimpleQueue[tuple[str, Callable[[], Any]] | None] = (
            queue.SimpleQueue()
        )
        self._queued: dict[str, dict[str, Any]] = {}
        self._push_worker: threading.Thread | None = None
        gid = _group_id(group) if group else None
        path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        owner = path.parent.stat().st_uid
        if owner not in {os.getuid(), 0}:
            # Whoever owns the directory could swap the socket for their own.
            raise ValueError(
                f"control socket directory {path.parent} belongs to another user (uid {owner}); "
                "remove it or choose another with --control-socket"
            )
        if owner == os.getuid():
            os.chmod(path.parent, 0o750 if gid is not None else 0o700)
            if gid is not None:
                os.chown(path.parent, -1, gid)
        if path.exists():
            try:
                call(path, {"op": "status"}, timeout=1)
            except ControlError:
                path.unlink()  # left behind by a node that stopped
            else:
                raise OSError(f"another node is already running at {path}")
        super().__init__(str(path), _Handler)
        os.chmod(path, 0o660 if gid is not None else 0o600)
        if gid is not None:
            os.chown(path, -1, gid)
        self._thread: threading.Thread | None = None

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
        if self._push_worker is not None:
            self._push_queue.put(None)
            self._push_worker.join(timeout=5)  # a hand-over waiting for room ends with the node
            self._push_worker = None
        self.server_close()
        self.path.unlink(missing_ok=True)

    def _hand_over_pushes(self) -> None:
        while (item := self._push_queue.get()) is not None:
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
                    while len(self._pushed) > _PUSHES_REMEMBERED:
                        self._pushed.pop(next(iter(self._pushed)))
                continue
            LOGGER.warning("a file a client sent was not handed over: %s", error)
            with self._marks_lock:
                if transfer_id in self._queued:
                    self._queued[transfer_id]["error"] = error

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
        if op == "pass":
            action = str(request.get("action") or "")
            if action == "start":
                seconds = request.get("seconds")
                node.start_pass(float(seconds) if seconds is not None else None)
            elif action in {"stop", "end"}:
                node.end_pass()
            elif action:
                raise ValueError("pass takes start or stop")
            return {"status": node.status()}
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
            return {"status": node.status()}
        if op == "ls":
            if request.get("cached"):
                return {"files": node.endpoint.peer_listing or []}
            self._check_anywhere(str(request.get("path", "")))
            files = requests.list_files(
                str(request.get("path", "")),
                recursive=bool(request.get("recursive", True)),
                pattern=request.get("pattern") or None,
                now=True,  # someone is waiting at a prompt
            )
            return {"files": files}
        if op in {"get", "take"}:
            path = str(request["path"])
            save_as = request.get("save_as") or None
            if self._check_anywhere(path) and not save_as:
                save_as = path.rstrip("/").rpartition("/")[2]  # lands in the inbox by name
            landing = "/".join(payload_parts(save_as or path))
            # What had already arrived, so `arrived` reports only this request's file.
            receiver = node.endpoint.receiver
            before = (
                {info.transfer_id_hex for info in receiver.completed_transfers}
                if receiver is not None
                else set()
            )
            ask = requests.take if op == "take" else requests.get
            asked_s = time.monotonic()
            max_rate_bps, rate_group = _rate_limit(request)
            ask(
                path,
                now=bool(request.get("now", False)),
                save_as=save_as,
                max_rate_bps=max_rate_bps,
                rate_group=rate_group,
            )
            with self._marks_lock:
                self._marks[landing] = before
                self._asked_s[landing] = asked_s
                while len(self._marks) > 256:
                    gone = next(iter(self._marks))
                    self._marks.pop(gone)
                    self._asked_s.pop(gone, None)
            return {"landing": landing}
        if op == "arrived":
            landing = "/".join(payload_parts(str(request["path"])))
            with self._marks_lock:
                before = self._marks.get(landing, set())
                asked_s = self._asked_s.get(landing, float("inf"))
            receiver = node.endpoint.receiver
            for info in receiver.completed_transfers if receiver is not None else []:
                if info.file_name == landing and info.transfer_id_hex not in before:
                    answer: dict[str, Any] = {"arrived": True, "verified": info.completed}
                    try:
                        assert receiver is not None
                        answer["size"] = (receiver.config.output_dir / landing).stat().st_size
                    except OSError:
                        pass
                    return answer
            if receiver is not None and receiver.withdrawn_since(landing, asked_s):
                # The peer cancelled it: say so, or the client would wait for ever.
                return {"arrived": False, "withdrawn": True}
            progress = receiver.transfer_progress(landing) if receiver is not None else None
            if progress is None:
                return {"arrived": False}
            return {"arrived": False, "bytes": progress[0], "size": progress[1]}
        if op == "progress":
            with self._marks_lock:
                handle = self._pushed.get(str(request["transfer_id"]))
                queued = dict(self._queued.get(str(request["transfer_id"])) or {})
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
            path = "/".join(payload_parts(str(request["path"])))
            if request.get("local"):
                session = node.session()
                handle = session.find_live(path)
                if handle is None:
                    raise ValueError(f"not sending {path}")
                session.cancel_transfer(handle)
            else:
                requests.cancel(path=path)
            return {}
        if op == "queue":
            if request.get("local"):
                return {"files": node.status()["sending"]}
            return {"files": requests.queue_info()}
        if op == "push":
            source = Path(str(request["source"]))
            if not source.is_absolute():
                raise ValueError("push needs an absolute source path")
            remote = request.get("remote_name") or source.name
            priority = 1 << 20 if request.get("now") else 0
            metadata: dict[int, bytes] = {}
            destination = str(request.get("destination") or "")
            if self._check_anywhere(destination):
                # It arrives in a holding directory and the peer moves it into place.
                metadata[int(MetadataType.DESTINATION)] = destination.encode("utf-8")
                remote = f".anywhere-{uuid.uuid4().hex[:12]}/{source.name}"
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
                self._queued[transfer_id] = {"size": size, "error": None}
                while len(self._queued) > _PUSHES_REMEMBERED:
                    self._queued.pop(next(iter(self._queued)))
                if self._push_worker is None:
                    self._push_worker = threading.Thread(
                        target=self._hand_over_pushes, name="ssync-push", daemon=True
                    )
                    self._push_worker.start()
            self._push_queue.put((transfer_id, hand_over))
            return {"transfer_id": transfer_id}
        raise ValueError(f"unknown operation {op!r}")
