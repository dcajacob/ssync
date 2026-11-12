"""One UDP port per node, carrying files in both directions.

An endpoint owns a single bound socket. It reads every datagram and routes it:
STATUS frames, which concern files this node is sending, go to the sender
session for that peer; METADATA, DATA and REQUESTs go to the node's receiver;
a peer's BEACON goes to both. Both sides transmit from the same socket, and
share one node ID, so a peer sees one node whichever way a file is moving.
"""

from __future__ import annotations

import logging
import socket
import threading
from collections.abc import Callable

from .frames import decode_frame
from .receiver import SpaceSyncReceiver
from .sender import SpaceSyncSender
from .sender_session import SenderSession
from .types import FrameType, NodeCapability, ReceiverConfig

LOGGER = logging.getLogger(__name__)
_IDLE_TICK_S = 0.05


class Endpoint:
    def __init__(
        self,
        bind_host: str,
        bind_port: int,
        *,
        sender: SpaceSyncSender,
        receiver_config: ReceiverConfig | None = None,
    ) -> None:
        """``receiver_config`` makes this node accept incoming files; without it
        the node only sends, and incoming METADATA, DATA and REQUESTs are dropped."""
        self.bind_host = bind_host
        self.bind_port = bind_port
        self.sender = sender
        self.receiver_config = receiver_config
        self.receiver: SpaceSyncReceiver | None = None
        self.sock: socket.socket | None = None
        self.failure: BaseException | None = None
        self.control_bytes_charged = 0
        self._sessions: dict[tuple[str, int], SenderSession] = {}
        self._lock = threading.Lock()
        self._stop = threading.Event()
        self._thread: threading.Thread | None = None

    def __enter__(self) -> Endpoint:
        self.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()

    def start(self) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        try:
            rcvbuf = self.receiver_config.socket_rcvbuf_bytes if self.receiver_config else 0
            if rcvbuf > 0:
                sock.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, rcvbuf)
            sock.bind((self.bind_host, self.bind_port))
            # The sessions' send path uses the same short timeout on this socket.
            sock.settimeout(_IDLE_TICK_S)
            self.bind_port = sock.getsockname()[1]
            if self.receiver_config is not None:
                self.receiver = SpaceSyncReceiver(
                    self.bind_host, self.bind_port, self.receiver_config, shared_socket=sock
                )
                self.receiver.start()
                # One node, one identity: both sides advertise the same ID and abilities.
                self.sender.node_id = self.receiver.node_id
                self.sender.extra_capabilities = NodeCapability.RECEIVES
                if self.receiver_config.enable_feedback:
                    self.sender.extra_capabilities |= NodeCapability.FEEDBACK
                self.receiver.extra_capabilities = NodeCapability.SENDS
                self.receiver.sending_transfers = self.sending_transfers
                self.receiver.control_sent = self._control_sent
        except BaseException:
            sock.close()
            raise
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

    def open_session(
        self,
        host: str,
        port: int,
        stop_requested: Callable[[], bool] | None = None,
    ) -> SenderSession:
        """A sender session to one peer endpoint, sharing this node's socket."""
        if self.sock is None:
            raise RuntimeError("endpoint is not started")
        destination = (socket.gethostbyname(host), port)
        with self._lock:
            if destination in self._sessions:
                raise ValueError(f"a session to {host}:{port} is already open")
            session = SenderSession(
                self.sender,
                host,
                port,
                stop_requested,
                shared_socket=self.sock,
                on_close=self._forget,
            )
            self._sessions[destination] = session
        return session

    def _control_sent(self, destination: tuple[str, int], frame_bytes: int) -> None:
        """Feedback for files coming in shares the link with files going out.

        It is sent at once and charged to the outgoing DATA budget for that peer,
        so DATA yields: uplinking a file never delays the downlink's repairs.
        """
        config = self.sender.config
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
            if self._sessions.get(session.destination) is session:
                del self._sessions[session.destination]

    def stop(self) -> None:
        self._stop.set()
        with self._lock:
            sessions = list(self._sessions.values())
        for session in sessions:
            session.close(cancel=True)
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
        try:
            while not self._stop.is_set():
                try:
                    raw, addr = sock.recvfrom(65535)
                except TimeoutError:
                    if self.receiver is not None:
                        self.receiver.idle()
                    continue
                except OSError:
                    if self._stop.is_set():
                        return
                    raise
                self._dispatch(raw, addr)
        except Exception as exc:  # A dead loop must be visible, not silent.
            self.failure = exc
            LOGGER.exception("endpoint receive loop failed")

    def _dispatch(self, raw: bytes, addr: tuple[str, int]) -> None:
        try:
            frame = decode_frame(raw)
        except ValueError:
            return
        to_sender = frame.frame_type in {FrameType.STATUS, FrameType.BEACON}
        to_receiver = frame.frame_type != FrameType.STATUS
        if to_sender:
            with self._lock:
                session = self._sessions.get(addr)
            if session is not None:
                session.handle_datagram(raw, addr)
        if to_receiver and self.receiver is not None:
            self.receiver.handle_datagram(raw, addr)
