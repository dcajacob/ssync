"""One UDP port per node, carrying files in both directions.

An endpoint owns a single bound socket. It reads every datagram and routes it:
STATUS frames, which concern files this node is sending, go to the sender
session for that peer; METADATA, DATA and REQUESTs go to the node's receiver;
a peer's BEACON goes to both. Both sides transmit from the same socket, and
share one node ID, so a peer sees one node whichever way a file is moving.
"""

from __future__ import annotations

import errno
import hashlib
import json
import logging
import os
import socket
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .compat import SOCKET_TIMEOUT
from .frames import (
    DATA_FIXED_STRUCT,
    FEC_FIXED_STRUCT,
    HEADER_STRUCT,
    NodeBeacon,
    decode_beacon,
    decode_frame,
    decode_request,
    encode_beacon,
    encode_request_result,
    peer_age_ms,
    try_decode_manifest,
    try_decode_status,
)
from .node_requests import ENDPOINT_OPERATIONS, RequestClient, RequestServer
from .pacing import mark_packets, set_send_buffer
from .receiver import SpaceSyncReceiver
from .repair_window import RepairLink
from .sender import SpaceSyncSender
from .sender_session import SenderSession, TransferHandle
from .storage import copy_file_atomic
from .types import (
    FrameType,
    MetadataType,
    NodeCapability,
    ReceiverConfig,
    ResultCode,
    StatusKind,
)

LOGGER = logging.getLogger(__name__)
_IDLE_TICK_S = 0.05
# Distinct other addresses whose packets are worth a log line each.
_FOREIGN_LOGGED = 8
# Hearing each other within this window means the link works both ways.
_TWO_WAY_WINDOW_S = 5.0


def _is_calling(frame: Any) -> bool:
    """Whether a frame is the beacon of a node transmitting on its own account."""
    if frame.frame_type != FrameType.BEACON:
        return False
    try:
        return bool(decode_beacon(frame.payload).capabilities & NodeCapability.CALLING)
    except ValueError:
        return False


class _GatedSocket(socket.socket):
    """The node's one socket, which sends nothing while the node is silent.

    Every transmit path shares this socket (file data, beacons, feedback,
    answers), so silence is enforced here and does not rely on each of them
    remembering to check.
    """

    silent: Callable[[], bool]

    def __init__(self, family: int, kind: int) -> None:
        super().__init__(family, kind)
        self.silent = lambda: False
        self.sent_data_bytes = 0
        self._counter_lock = threading.Lock()

    def sendto(self, data: Any, *args: Any) -> int:
        if self.silent():
            return len(data)
        sent = super().sendto(data, *args)
        if len(data) >= 4:
            frame_kind = data[3]
            if frame_kind == FrameType.DATA:
                overhead = HEADER_STRUCT.size + DATA_FIXED_STRUCT.size
                if sent >= overhead:
                    with self._counter_lock:
                        self.sent_data_bytes += sent - overhead
            elif frame_kind == FrameType.FEC:
                overhead = HEADER_STRUCT.size + FEC_FIXED_STRUCT.size
                if sent >= overhead:
                    with self._counter_lock:
                        self.sent_data_bytes += sent - overhead
        return sent


class Endpoint:
    def __init__(
        self,
        bind_host: str,
        bind_port: int,
        *,
        sender: SpaceSyncSender,
        receiver_config: ReceiverConfig | None = None,
        peer: tuple[str, int] | None = None,
        peer_lock: bool = True,
        export_dir: Path | None = None,
        allow_delete: bool = False,
        allow_anywhere: bool = False,
        auto_list: bool = False,
        auto_list_interval_s: float = 60.0,
        on_peer_listing: Callable[[list[dict[str, Any]]], None] | None = None,
        idle_beacon_interval_s: float = 2.0,
        repair_link: Callable[[], RepairLink] | None = None,
    ) -> None:
        """One node of a direct link.

        ``receiver_config`` makes this node accept incoming files; without it the
        node only sends. ``peer`` is the node at the other end: requests go to it,
        and with ``peer_lock`` datagrams from anywhere else are dropped.
        ``export_dir`` is what the peer may LIST and GET; without it those are
        refused. ``auto_list`` asks the peer for its listing once the link is
        two-way, and again every ``auto_list_interval_s``. With a peer, the node
        beacons it every ``idle_beacon_interval_s`` (0 disables) whether or not
        files are moving, so either end can tell an idle link is up.
        """
        self.bind_host = bind_host
        self.bind_port = bind_port
        self._repair_link = repair_link
        self.sender = sender
        self.receiver_config = receiver_config
        self.receiver: SpaceSyncReceiver | None = None
        self.sock: _GatedSocket | None = None
        self.failure: BaseException | None = None
        self.control_bytes_charged = 0
        self.peer: tuple[str, int] | None = None
        self.peer_lock = peer_lock
        # Holding: transmit nothing unprompted. The node still listens and
        # receives files, and it answers the peer for as long as it hears it.
        self.hold = False
        self.contact_linger_s = 30.0
        self._contact_s = float("-inf")  # when the peer was last heard at all
        self._quiet = False
        self._quiet_lock = threading.Lock()
        # How often finished transfers are let go of. A long-running node sets
        # it; otherwise every file ever sent would stay in memory.
        self.reap_interval_s = 0.0
        self._next_reap_s = 0.0
        # Files cut short by silence that this node sends again when it wakes.
        # A transfer some other part resumes for itself (the node's outbox) is
        # left to it: ``owns_transfer`` says which those are.
        self._carried: list[tuple[tuple[str, int], TransferHandle]] = []
        self.owns_transfer: Callable[[TransferHandle], bool] | None = None
        self.foreign_datagrams = 0
        self.foreign_last: tuple[str, int] | None = None
        self._foreign_seen: set[tuple[str, int]] = set()
        self.rejected_datagrams = 0
        self._lock = threading.Lock()
        self._peer_listing_digest = "none"
        self._remote_node_id: bytes | None = None
        if peer is not None:
            self.set_peer(*peer)
        self.export_dir = export_dir
        self.allow_delete = allow_delete
        # Absolute paths: the peer may read any file this node can, and have
        # files it sends moved to any path this node can write.
        self.allow_anywhere = allow_anywhere
        self.requests = RequestClient(self)
        self._server: RequestServer | None = None
        self.auto_list = auto_list
        self.auto_list_interval_s = auto_list_interval_s
        self.on_peer_listing = on_peer_listing
        self.peer_listing: list[dict[str, Any]] | None = None
        self.peer_listing_at_s = 0.0
        self._next_auto_list_s = 0.0
        self._auto_listing = False
        self._peer_heard_s: dict[tuple[str, int], float] = {}
        self._peer_hears_us_s = 0.0
        if idle_beacon_interval_s < 0:
            raise ValueError("idle_beacon_interval_s must be >= 0")
        if 0 < idle_beacon_interval_s >= _TWO_WAY_WINDOW_S:
            raise ValueError(f"idle_beacon_interval_s must be below {_TWO_WAY_WINDOW_S:g} s")
        self.idle_beacon_interval_s = idle_beacon_interval_s
        self._next_idle_beacon_s = 0.0
        self._beacon_answered_s: dict[tuple[str, int], float] = {}
        self._sessions: dict[tuple[str, int], SenderSession] = {}
        self._withdrawn_by_peer: dict[tuple[str, int], dict[bytes, str]] = {}
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def __enter__(self) -> Endpoint:
        self.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()

    def start(self) -> None:
        sock = _GatedSocket(socket.AF_INET, socket.SOCK_DGRAM)
        sock.silent = lambda: self._quiet
        try:
            rcvbuf = self.receiver_config.socket_rcvbuf_bytes if self.receiver_config else 0
            if rcvbuf > 0:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
            config = self.sender.config
            set_send_buffer(sock, config.socket_sndbuf_bytes, config.max_data_rate_bps)
            mark_packets(sock, config.dscp)
            sock.bind((self.bind_host, self.bind_port))
            # The sessions' send path uses the same short timeout on this socket.
            sock.settimeout(_IDLE_TICK_S)
            self.bind_port = sock.getsockname()[1]
            if self.receiver_config is not None:
                self.receiver = SpaceSyncReceiver(
                    self.bind_host,
                    self.bind_port,
                    self.receiver_config,
                    shared_socket=sock,
                    repair_link=self._repair_link,
                )
                self.receiver.placed = self._place
                self.receiver.start()
                # One node, one identity: both sides advertise the same ID and abilities.
                self.sender.node_id = self.receiver.node_id
                self.sender.extra_capabilities = NodeCapability.RECEIVES
                if self.receiver_config.enable_feedback:
                    self.sender.extra_capabilities |= NodeCapability.FEEDBACK
                self.receiver.extra_capabilities = NodeCapability.SENDS
                self.receiver.sending_transfers = self.sending_transfers
                self.receiver.control_sent = self._control_sent
                self.receiver.reply_expected = self.requests.expects
                self.receiver.reply_received = self.requests.deliver
            if self.export_dir is not None:
                self.sender.extra_capabilities |= NodeCapability.SERVES_REQUESTS
                if self.receiver is not None:
                    self.receiver.extra_capabilities |= NodeCapability.SERVES_REQUESTS
            self._server = RequestServer(
                self,
                self.export_dir,
                allow_delete=self.allow_delete,
                allow_anywhere=self.allow_anywhere,
            )
        except BaseException:
            sock.close()
            raise
        self._advertise_calling()
        self.sock = sock
        self._stop.clear()
        self._thread = threading.Thread(target=self._run, name="ssync-endpoint", daemon=True)
        self._thread.start()
        LOGGER.info(
            "endpoint start bind=%s:%d receives=%s",
            self.bind_host,
            self.bind_port,
            self.receiver is not None,
        )

    @property
    def quiet(self) -> bool:
        """Whether the node is silent: it sends nothing at all."""
        return self._quiet

    def _should_be_quiet(self) -> bool:
        """Holding, and no calling peer heard lately."""
        return self.hold and time.monotonic() - self._contact_s > self.contact_linger_s

    def set_hold(self, hold: bool) -> None:
        """Stop transmitting unprompted, or start again."""
        self.hold = hold
        self._advertise_calling()
        self._update_quiet()

    def _advertise_calling(self) -> None:
        """Say in every beacon whether this node transmits on its own account."""
        for side in (self.sender, self.receiver):
            if side is None:
                continue
            if self.hold:
                side.extra_capabilities &= ~NodeCapability.CALLING
            else:
                side.extra_capabilities |= NodeCapability.CALLING

    def _update_quiet(self) -> None:
        """Fall silent or wake, as the hold and the peer's calls now say.

        Falling silent interrupts every file being sent. That is not a cancel:
        the receiver is told nothing and keeps what it holds, and the file goes
        again when the node next transmits, from where it stopped. Changes are
        made one at a time, so a stop and a call arriving together cannot leave
        the node awake with its sends ended.
        """
        with self._quiet_lock:
            quiet = self._should_be_quiet()
            if quiet and self._quiet:
                # Handed over after the node went silent: none of it left.
                self._interrupt_sends(resumable=False)
                return
            if quiet == self._quiet:
                return
            LOGGER.info("node is %s", "silent" if quiet else "transmitting")
            if quiet:
                self._interrupt_sends(resumable=True)
                self._quiet = True  # the socket closes once the sends are told
                return
            self._quiet = False
            self._next_idle_beacon_s = 0.0  # announce ourselves at once
            carried, self._carried = self._carried, []
        if carried:
            # Not on this thread: a resumed file is read and hashed up to where
            # it stopped, and datagrams must go on being handled meanwhile.
            threading.Thread(
                target=self._resume, args=(carried,), name="ssync-resume", daemon=True
            ).start()

    def _maybe_reap(self) -> None:
        now = time.monotonic()
        if self.reap_interval_s <= 0 or now < self._next_reap_s:
            return
        self._next_reap_s = now + self.reap_interval_s
        with self._lock:
            sessions = list(self._sessions.values())
        for session in sessions:
            session.reap()

    def _interrupt_sends(self, *, resumable: bool) -> None:
        with self._lock:
            sessions = list(self._sessions.items())
        for destination, session in sessions:
            for handle in session.live_handles():
                if handle.interrupted:
                    continue
                session.interrupt_transfer(handle, resumable=resumable)
                reply = int(MetadataType.CONTENT_KIND) in handle.manifest.metadata
                owned = self.owns_transfer is not None and self.owns_transfer(handle)
                if not reply and not owned:  # a reply is asked for again; its copy is gone
                    handle.carried = True
                    self._carried.append((destination, handle))

    def _resume(self, carried: list[tuple[tuple[str, int], TransferHandle]]) -> None:
        for destination, old in carried:
            if not self._stop.is_set():
                try:
                    old.successor = self.session_for(destination).resume(old)
                except (OSError, ValueError) as exc:  # InterruptedError: the node is stopping
                    LOGGER.warning("%s not sent again: %s", old.manifest.file_name, exc)
            old.resumed.set()

    def set_peer(self, host: str, port: int) -> None:
        addr = (socket.gethostbyname(host), port)
        with self._lock:
            if self.peer != addr:
                self._remote_node_id = None
                self._peer_listing_digest = "none"
            self.peer = addr

    def update_peer_listing(self, files: list[dict[str, Any]]) -> None:
        """Store a fresh full peer listing and update its content fingerprint."""
        encoded = json.dumps(files, sort_keys=True, separators=(",", ":")).encode("utf-8")
        digest = hashlib.sha256(encoded).hexdigest()[:16]
        now = time.time()
        with self._lock:
            self.peer_listing_at_s = now
            self.peer_listing = files
            self._peer_listing_digest = digest

    def peer_listing_snapshot(self) -> tuple[list[dict[str, Any]] | None, float]:
        with self._lock:
            return self.peer_listing, self.peer_listing_at_s

    def peer_context_tag(self) -> str:
        """Identity tag for the configured peer: remote node ID and listing digest."""
        with self._lock:
            remote = self._remote_node_id.hex() if self._remote_node_id is not None else "unknown"
            return f"{remote}/{self._peer_listing_digest}"

    def send_control(self, raw: bytes, destination: tuple[str, int]) -> None:
        """Send a small control frame now; it is charged to the DATA budget."""
        sock = self.sock
        if sock is None or self.quiet:
            return
        try:
            sock.sendto(raw, destination)
        except OSError:
            LOGGER.debug("control frame to %s:%d not sent", *destination, exc_info=True)
            return
        self._control_sent(destination, len(raw))

    def session_if_open(self, addr: tuple[str, int]) -> SenderSession | None:
        with self._lock:
            return self._sessions.get(addr)

    def _remember_withdrawn_locked(
        self, addr: tuple[str, int], withdrawn: dict[bytes, str]
    ) -> None:
        if not withdrawn:
            return
        stored = self._withdrawn_by_peer.setdefault(addr, {})
        stored.update(withdrawn)
        while len(stored) > 1024:
            stored.pop(next(iter(stored)))

    def session_for(self, addr: tuple[str, int]) -> SenderSession:
        """The session to a peer, opened on first use (e.g. to answer a request)."""
        while True:
            session = self.session_if_open(addr)
            if session is not None and session.failed:
                # Its writer died of something unexpected. Left in place it would
                # refuse every file from now on; a new one takes over.
                LOGGER.error("replacing the failed session to %s:%d", *addr)
                with self._lock:
                    self._remember_withdrawn_locked(addr, session.withdrawn_ids())
                session.close()
                session = None
            if session is not None:
                return session
            try:
                return self.open_session(*addr)
            except ValueError:  # opened concurrently; loop to pick it up or retry
                continue

    def open_session(
        self,
        host: str,
        port: int,
        stop_requested: Callable[[], bool] | None = None,
    ) -> SenderSession:
        """A sender session to one peer endpoint, sharing this node's socket."""
        if self.sock is None or self._stop.is_set():
            raise InterruptedError("endpoint is not running")
        destination = (socket.gethostbyname(host), port)
        with self._lock:
            if self.sock is None or self._stop.is_set():
                raise InterruptedError("endpoint is not running")
            if destination in self._sessions:
                raise ValueError(f"a session to {host}:{port} is already open")
            carried_withdrawn = dict(self._withdrawn_by_peer.get(destination, ()))
            def _heard_for(dest: tuple[str, int] = destination) -> float:
                return self._peer_heard_s.get(dest, 0.0)

            session = SenderSession(
                self.sender,
                host,
                port,
                stop_requested,
                shared_socket=self.sock,
                on_close=self._forget,
                withdrawn=carried_withdrawn or None,
                peer_heard=_heard_for,
            )
            self._sessions[destination] = session
        return session

    def _control_sent(self, destination: tuple[str, int], frame_bytes: int) -> None:
        """Feedback for files coming in shares the link with files going out.

        It is sent at once and charged to the outgoing DATA budget for that peer,
        so DATA yields: uplinking a file never delays the downlink's repairs.
        """
        config = self.sender.config
        if self._quiet:
            return  # the socket swallowed it: nothing was sent, so nothing is owed
        if self.sender._data_pacer is not None or config.max_data_rate_bps <= 0:
            return
        self.sender._pacing.charge(
            destination, frame_bytes, config.max_data_rate_bps, config.chunk_size
        )
        self.control_bytes_charged += frame_bytes

    def sending_transfers(self) -> int:
        with self._lock:
            sessions = list(self._sessions.values())
        return sum(len(session.live) for session in sessions)

    def _forget(self, session: SenderSession) -> None:
        with self._lock:
            if session.failed:
                self._remember_withdrawn_locked(session.destination, session.withdrawn_ids())
            if self._sessions.get(session.destination) is session:
                del self._sessions[session.destination]

    def stop(self) -> None:
        self._stop.set()
        with self._quiet_lock:
            carried, self._carried = self._carried, []
        for _, handle in carried:
            handle.resumed.set()  # nobody will send it again: release those waiting
        # Close sessions first: a request being served may be waiting in a
        # session for room, and only closing the session releases it.
        with self._lock:
            sessions = list(self._sessions.values())
        for session in sessions:
            session.close(cancel=True)
        if self._server is not None:
            self._server.close()
            self._server = None
        if self._thread is not None:
            self._thread.join()
            self._thread = None
        if self.receiver is not None:
            self.receiver.stop()
        if self.sock is not None:
            self.sock.close()
            self.sock = None

    def _run(self) -> None:
        assert self.sock is not None
        sock = self.sock
        last_idle_s = time.monotonic()
        try:
            while not self._stop.is_set():
                self._update_quiet()
                self._maybe_idle_beacon()
                self._maybe_reap()
                now = time.monotonic()
                if self.receiver is not None and now - last_idle_s >= 0.25:
                    self.receiver.idle()
                    last_idle_s = now
                try:
                    raw, addr = sock.recvfrom(65535)
                except SOCKET_TIMEOUT:
                    if self.receiver is not None:
                        self.receiver.idle()
                        last_idle_s = time.monotonic()
                    continue
                except OSError:
                    if self._stop.is_set():
                        return
                    raise
                try:
                    self._dispatch(raw, addr)
                except Exception:  # One datagram must never stop the node.
                    self.rejected_datagrams += 1
                    LOGGER.warning("datagram from %s:%d dropped", *addr, exc_info=True)
        except Exception as exc:  # A dead loop must be visible, not silent.
            self.failure = exc
            LOGGER.exception("endpoint receive loop failed")

    def _dispatch(self, raw: bytes, addr: tuple[str, int]) -> None:
        if self.peer_lock and self.peer is not None and addr != self.peer:
            self.foreign_datagrams += 1
            self.foreign_last = addr
            if addr not in self._foreign_seen and len(self._foreign_seen) < _FOREIGN_LOGGED:
                self._foreign_seen.add(addr)
                LOGGER.warning(
                    "ignoring packets from %s:%d: the peer is %s:%d. A peer behind address "
                    "translation arrives from another address or port than its own",
                    *addr,
                    *self.peer,
                )
            return
        try:
            frame = decode_frame(raw)
        except ValueError:
            return
        if addr == self.peer and _is_calling(frame):
            # A peer that calls wakes a holding node. One that is only answering
            # does not, or two holding nodes would keep each other awake.
            self._contact_s = time.monotonic()
            self._update_quiet()
        if frame.frame_type == FrameType.STATUS:
            status = try_decode_status(frame.payload)
            if status is not None and self.requests.resolve(status):
                return
            if (
                status is not None
                and status.kind == StatusKind.REQUEST_RESULT
                and status.result == ResultCode.CANCELLED
            ):
                if self.receiver is not None:
                    self.receiver.withdraw_transfer(status.transfer_id, addr[0])
                return
            session = self.session_if_open(addr)
            if session is not None:
                session.handle_datagram(raw, addr)
            return
        if frame.frame_type == FrameType.REQUEST:
            self._handle_request(frame.payload, raw, addr)
            return
        if frame.frame_type == FrameType.BEACON:
            session = self.session_if_open(addr)
            if session is not None:
                session.handle_datagram(raw, addr)
            self._heard_beacon(frame.payload, addr)
        if frame.frame_type == FrameType.METADATA and self.receiver is not None:
            # A file bound for an absolute path here needs this node's permission
            # and a valid absolute UTF-8 destination path before downloading data.
            bound = try_decode_manifest(frame.payload)
            if bound is not None and int(MetadataType.DESTINATION) in bound.metadata:
                dest_raw = bound.metadata[int(MetadataType.DESTINATION)]
                allowed = self.allow_anywhere
                if allowed:
                    try:
                        dest_path = Path(dest_raw.decode("utf-8"))
                        allowed = dest_path.is_absolute()
                    except UnicodeDecodeError:
                        allowed = False
                if not allowed:
                    self.send_control(
                        encode_request_result(bound.transfer_id, ResultCode.NOT_PERMITTED), addr
                    )
                    return
        if self.receiver is not None:
            self.receiver.handle_datagram(raw, addr)
        elif frame.frame_type == FrameType.METADATA:
            # A send-only node: tell the sender at once rather than let it wait.
            manifest = try_decode_manifest(frame.payload)
            if manifest is not None:
                self.send_control(
                    encode_request_result(manifest.transfer_id, ResultCode.NOT_PERMITTED), addr
                )

    def _place(self, manifest: Any, arrived: Path) -> None:
        """Move a finished file to the absolute path its sender asked for."""
        raw = manifest.metadata.get(int(MetadataType.DESTINATION))
        if raw is None:
            return
        if not self.allow_anywhere:
            raise PermissionError("absolute destinations are disabled on this node")
        destination = Path(raw.decode("utf-8"))
        if not destination.is_absolute():
            raise ValueError(f"destination {destination} is not absolute")
        if raw.endswith(b"/") or destination.is_dir():
            destination = destination / arrived.name
        destination.parent.mkdir(parents=True, exist_ok=True)
        try:
            os.replace(arrived, destination)  # on the same filesystem: at once
        except OSError as exc:
            if exc.errno != errno.EXDEV:
                raise
            # Another filesystem: copy beside the destination first, so the
            # file appears there complete.
            copy_file_atomic(arrived, destination)
            arrived.unlink()
        try:
            arrived.parent.rmdir()  # its one-file holding directory
        except OSError:
            pass
        LOGGER.info("placed %s at the peer's request", destination)

    def _handle_request(self, payload: bytes, raw: bytes, addr: tuple[str, int]) -> None:
        try:
            request = decode_request(payload)
        except ValueError:
            return
        if request.op in {int(op) for op in ENDPOINT_OPERATIONS} and self._server is not None:
            self._server.handle(request, addr)
        elif self.receiver is not None:
            self.receiver.handle_datagram(raw, addr)  # FILE_INFO, and refusals of the rest
        else:
            self.send_control(encode_request_result(request.token, ResultCode.NOT_SUPPORTED), addr)

    def node_beacon(self, addr: tuple[str, int]) -> bytes:
        """This node's beacon to one peer, covering both of its sides."""
        capabilities = NodeCapability.SENDS | self.sender.extra_capabilities
        heard = self._peer_heard_s.get(addr, 0.0)
        return encode_beacon(
            NodeBeacon(
                self.sender.node_id,
                int(capabilities),
                peer_age_ms(heard, time.monotonic()),
                self.sending_transfers(),
            )
        )

    def peer_heard_s(self) -> float | None:
        """When the configured peer's beacon was last heard (monotonic), if ever."""
        return self._peer_heard_s.get(self.peer) if self.peer is not None else None

    def link_state(self) -> str:
        """two-way, receiving only (the peer cannot hear us), or silent."""
        heard = self.peer_heard_s()
        now = time.monotonic()
        if heard is None or now - heard >= _TWO_WAY_WINDOW_S:
            return "silent"
        if now - self._peer_hears_us_s < _TWO_WAY_WINDOW_S:
            return "two-way"
        return "receiving only"

    def _maybe_idle_beacon(self) -> None:
        peer = self.peer
        if peer is None or self.idle_beacon_interval_s <= 0 or self.quiet:
            return
        now = time.monotonic()
        if now < self._next_idle_beacon_s:
            return
        self._next_idle_beacon_s = now + self.idle_beacon_interval_s
        self.send_control(self.node_beacon(peer), peer)
        if self.receiver is not None:
            self.receiver.note_beacon("tx", now)

    def _heard_beacon(self, payload: bytes, addr: tuple[str, int]) -> None:
        """Answer a beacon at once while the link is coming up, then maybe list.

        A node replies when it had not heard this peer for a while, or when the
        peer says it has not heard us. Both sides then learn within one round
        trip that the link is two-way, even if no transfer is running.
        """
        try:
            beacon = decode_beacon(payload)
        except ValueError:
            return
        if beacon.node_id == self.sender.node_id:
            return
        now = time.monotonic()
        if addr == self.peer:
            with self._lock:
                if self._remote_node_id != beacon.node_id:
                    self._remote_node_id = beacon.node_id
        link_was_quiet = now - self._peer_heard_s.get(addr, 0.0) >= _TWO_WAY_WINDOW_S
        self._peer_heard_s[addr] = now
        if len(self._peer_heard_s) > 1024:
            self._peer_heard_s.pop(next(iter(self._peer_heard_s)))
        peer_cannot_hear_us = beacon.peer_age_ms >= _TWO_WAY_WINDOW_S * 1000
        if (link_was_quiet or peer_cannot_hear_us) and (
            now - self._beacon_answered_s.get(addr, 0.0) >= 1.0
        ):
            self._beacon_answered_s[addr] = now
            if len(self._beacon_answered_s) > 1024:
                self._beacon_answered_s.pop(next(iter(self._beacon_answered_s)))
            self.send_control(self.node_beacon(addr), addr)
        if not peer_cannot_hear_us:
            if addr == self.peer:
                self._peer_hears_us_s = now
            self._maybe_auto_list(beacon.capabilities, addr)

    def _maybe_auto_list(self, capabilities: int, addr: tuple[str, int]) -> None:
        """Fetch the peer's listing once the link is clearly two-way."""
        if not self.auto_list or self.receiver is None or addr != self.peer:
            return
        if not capabilities & NodeCapability.SERVES_REQUESTS:
            return
        if self._auto_listing or time.monotonic() < self._next_auto_list_s:
            return
        self._auto_listing = True
        threading.Thread(target=self._auto_list_once, name="ssync-auto-list", daemon=True).start()

    def _auto_list_once(self) -> None:
        try:
            listing = self.requests.list_files(timeout=self.auto_list_interval_s)
        except Exception as exc:  # e.g. refused or timed out: try again later
            LOGGER.info("automatic listing of the peer failed: %s", exc)
            self._next_auto_list_s = time.monotonic() + min(10.0, self.auto_list_interval_s)
        else:
            self.update_peer_listing(listing)
            self._next_auto_list_s = time.monotonic() + self.auto_list_interval_s
            if self.on_peer_listing is not None:
                self.on_peer_listing(listing)
        finally:
            self._auto_listing = False
