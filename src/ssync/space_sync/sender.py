from __future__ import annotations

import logging
import math
import queue
import random
import select
import socket
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable
from dataclasses import field
from hashlib import sha256
from itertools import islice
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO

if TYPE_CHECKING:
    from .sender_session import SenderSession

from .checksums import file_digest
from .compat import SOCKET_NONBLOCKING, SOCKET_TIMEOUT, slotted_dataclass
from .fec import encode_fec_metadata, encode_parity, parse_fec_spec
from .frames import (
    BEACON_PEER_AGE_NEVER,
    NodeBeacon,
    Request,
    decode_beacon,
    decode_frame,
    encode_beacon,
    encode_data_chunk,
    encode_fec_parity,
    encode_metadata,
    encode_request,
    try_decode_status,
)
from .manifest import TransferManifest
from .pacing import DataPacing, mark_packets, set_send_buffer
from .ranges import iter_range_chunks, limit_ranges_to_chunk_budget, merge_ranges, summarize_ranges
from .repair_dedup import RepairRequestDeduplicator
from .types import (
    ChecksumType,
    FrameType,
    MetadataType,
    NodeCapability,
    RemoteFileInfo,
    RequestField,
    RequestOp,
    ResultCode,
    SenderConfig,
    SendResult,
    StatusKind,
    TransferState,
)

LOGGER = logging.getLogger(__name__)
_REAL_SOCKET_TYPE = socket.socket


class _PacingInterrupt(threading.Event):
    """Expose callback cancellation and deadlines through the pacer's event."""

    def __init__(self, cancelled: Callable[[], bool], deadline: float | None) -> None:
        super().__init__()
        self.cancelled = cancelled
        self.deadline = deadline if deadline is not None else math.inf

    def is_set(self) -> bool:
        return super().is_set() or self.cancelled() or time.monotonic() >= self.deadline

    def wait(self, timeout: float | None = None) -> bool:
        end = self.deadline
        if timeout is not None:
            end = min(end, time.monotonic() + max(0.0, timeout))
        while not self.is_set():
            remaining = end - time.monotonic()
            if remaining <= 0:
                return self.is_set()
            super().wait(min(0.05, remaining))
        return True


@slotted_dataclass
class _QueuedRepairRequest:
    missing_ranges: list[tuple[int, int]]


@slotted_dataclass
class _ParallelRepairRuntime:
    queue: queue.Queue[_QueuedRepairRequest]
    stop_event: threading.Event
    state_lock: threading.Lock = field(default_factory=threading.Lock)
    completed: bool = False
    hash_mismatch: bool = False
    saw_uplink: bool = False
    repaired_chunks: int = 0
    repair_rounds: int = 0


class SpaceSyncSender:
    def __init__(
        self,
        config: SenderConfig | None = None,
        *,
        data_pacer: Callable[[int, threading.Event | None], None] | None = None,
        feedback_provider: Callable[[], bool] | None = None,
    ) -> None:
        self.config = config or SenderConfig()
        self._data_pacer = data_pacer
        self._feedback_provider = feedback_provider
        self._pacing = DataPacing()
        self._auto_feedback_active = False
        self._last_auto_uplink_activity_s: float | None = None
        self._feedback_peers: dict[tuple[str, int], float] = {}
        self._feedback_lock = threading.Lock()
        # A node endpoint shares its persisted identity and capabilities here.
        self.node_id = uuid.uuid4().bytes
        self.extra_capabilities = NodeCapability.NONE

    def _known_feedback(self, destination: tuple[str, int]) -> bool:
        with self._feedback_lock:
            last = self._feedback_peers.get(destination)
            timeout = self.config.auto_feedback_idle_timeout_s
            return last is not None and (timeout <= 0 or time.monotonic() - last < timeout)

    def _remember_feedback(
        self, destination: tuple[str, int], active: bool, last_activity_s: float | None
    ) -> None:
        with self._feedback_lock:
            if active and last_activity_s is not None:
                self._feedback_peers[destination] = last_activity_s
            else:
                self._feedback_peers.pop(destination, None)
            self._auto_feedback_active = bool(self._feedback_peers)
            self._last_auto_uplink_activity_s = max(self._feedback_peers.values(), default=None)

    def open_session(
        self,
        destination_host: str,
        destination_port: int,
        stop_requested: Callable[[], bool] | None = None,
    ) -> SenderSession:
        from .sender_session import SenderSession

        return SenderSession(self, destination_host, destination_port, stop_requested)

    def send_file(
        self,
        file_path: Path,
        destination_host: str,
        destination_port: int,
        remote_name: str | None = None,
        stop_requested: Callable[[], bool] | None = None,
        transfer_id: bytes | None = None,
        send_initial_data: bool = True,
        max_repair_rounds_override: int | None = None,
        max_feedback_seconds_override: float | None = None,
        max_feedback_total_rounds_override: int | None = None,
        local_sha256_override: bytes | None = None,
        fec_parity_pass: int = 0,
    ) -> SendResult:
        if self.config.streaming_repairs:
            with self.open_session(destination_host, destination_port, stop_requested) as session:
                handle = session.submit(
                    file_path,
                    remote_name=remote_name,
                    transfer_id=transfer_id,
                    send_initial_data=send_initial_data,
                    max_repair_rounds_override=max_repair_rounds_override,
                    max_feedback_seconds_override=max_feedback_seconds_override,
                    max_feedback_total_rounds_override=max_feedback_total_rounds_override,
                    local_sha256_override=local_sha256_override,
                    fec_parity_pass=fec_parity_pass,
                )
                session.finish_fallbacks(
                    self.config.revisit_incomplete_passes, self.config.revisit_max_rounds_per_pass
                )
                return handle.wait()
        if not 1 <= self.config.chunk_size <= 65475:
            raise ValueError("chunk_size must be between 1 and 65475")
        if self.config.manifest_repeats < 1 or self.config.feedback_wait_s <= 0:
            raise ValueError("metadata repeats and feedback wait must be positive")
        source_name = file_path.name
        file_path = file_path.resolve()
        file_stat = file_path.stat()
        file_size = file_stat.st_size
        total_chunks = math.ceil(file_size / self.config.chunk_size) if file_size else 0
        checksum_type = self.config.checksum_type
        file_checksum = local_sha256_override if checksum_type == ChecksumType.SHA256 else None
        if file_checksum is None or len(file_checksum) != 32:
            file_checksum = file_digest(file_path, checksum_type)
        fec_spec = parse_fec_spec(self.config.fec)
        metadata: dict[int, bytes] = {}
        if 0 <= file_stat.st_mtime_ns < 2**64:
            metadata[int(MetadataType.SOURCE_MTIME_NS)] = int(file_stat.st_mtime_ns).to_bytes(
                8, "big"
            )
        if fec_spec.enabled:
            metadata[int(MetadataType.FEC_SCHEME)] = encode_fec_metadata(fec_spec)
        tid = transfer_id if transfer_id is not None else uuid.uuid4().bytes
        manifest = TransferManifest(
            transfer_id=tid,
            file_name=remote_name or source_name,
            file_size=file_size,
            chunk_size=self.config.chunk_size,
            total_chunks=total_chunks,
            sha256=file_checksum,
            metadata=metadata,
            checksum_type=checksum_type,
        )
        destination = (socket.gethostbyname(destination_host), destination_port)
        repaired_chunks = 0
        repair_rounds = 0
        fec_packets_sent = 0
        feedback_budget_rounds = 0
        completed = False
        hash_mismatch = False
        effective_max_repair_rounds = (
            self.config.max_repair_rounds
            if max_repair_rounds_override is None
            else max_repair_rounds_override
        )
        effective_max_feedback_seconds = (
            self.config.primary_feedback_max_seconds
            if max_feedback_seconds_override is None
            else max(0.0, max_feedback_seconds_override)
        )
        effective_max_feedback_total_rounds = (
            self.config.primary_feedback_max_rounds
            if max_feedback_total_rounds_override is None
            else max(0, max_feedback_total_rounds_override)
        )
        if self._feedback_provider is not None:
            self.config.enable_feedback = self._feedback_provider()
        auto_feedback_enabled = (
            self.config.auto_feedback_discovery and self._feedback_provider is None
        )
        auto_feedback_timeout_s = max(0.0, self.config.auto_feedback_idle_timeout_s)
        feedback_active = self.config.enable_feedback
        if auto_feedback_enabled and not self.config.enable_feedback:
            feedback_active = self._known_feedback(destination)
        last_uplink_activity_s: float | None = time.monotonic() if feedback_active else None
        paced_start_s = time.monotonic()
        paced_data_bytes = 0
        transfer_id_hex = manifest.transfer_id.hex()
        feedback_deadline_s = (
            (paced_start_s + effective_max_feedback_seconds)
            if (feedback_active and effective_max_feedback_seconds > 0)
            else None
        )
        budget_stop_reason: str | None = None
        prioritize_forward_data = (
            feedback_active
            and send_initial_data
            and (effective_max_feedback_seconds > 0 or effective_max_feedback_total_rounds > 0)
        )
        initial_data_phase_complete = not send_initial_data
        repair_dedup = RepairRequestDeduplicator(self.config.repair_duplicate_suppression_s)

        def _feedback_budget_exhausted() -> bool:
            nonlocal budget_stop_reason
            if not feedback_active:
                return False
            if not initial_data_phase_complete:
                return False
            if (
                effective_max_feedback_total_rounds > 0
                and feedback_budget_rounds >= effective_max_feedback_total_rounds
            ):
                budget_stop_reason = (
                    f"max_feedback_total_rounds={effective_max_feedback_total_rounds}"
                )
                return True
            if feedback_deadline_s is not None and time.monotonic() >= feedback_deadline_s:
                budget_stop_reason = f"max_feedback_seconds={effective_max_feedback_seconds:.3f}"
                return True
            return False

        LOGGER.info(
            "send start transfer_id=%s file=%s remote=%s chunks=%d feedback=%s auto=%s",
            transfer_id_hex,
            file_path,
            manifest.file_name,
            total_chunks,
            feedback_active,
            auto_feedback_enabled,
        )
        if feedback_active and self.config.inter_packet_delay_s <= 0 and total_chunks > 32768:
            LOGGER.warning(
                "transfer_id=%s zero inter-packet delay on large transfer may cause heavy loss",
                transfer_id_hex,
            )

        with file_path.open("rb") as file_stream, socket.socket(
            socket.AF_INET, socket.SOCK_DGRAM
        ) as tx_sock, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as rx_sock:
            set_send_buffer(tx_sock, self.config.socket_sndbuf_bytes, self.config.max_data_rate_bps)
            mark_packets(tx_sock, self.config.dscp)
            rx_sock.bind(("", 0))
            rx_port = rx_sock.getsockname()[1]
            manifest.metadata[int(MetadataType.REPLY_PORT)] = rx_port.to_bytes(2, "big")
            last_peer_beacon_rx_s: float = 0.0

            chunk_reader_lock = threading.Lock()

            def chunk_reader(index: int) -> bytes:
                with chunk_reader_lock:
                    return self._read_chunk(
                        file_stream=file_stream,
                        chunk_size=self.config.chunk_size,
                        chunk_index=index,
                    )

            def _peer_beacon_age_ms() -> int:
                if last_peer_beacon_rx_s <= 0:
                    return BEACON_PEER_AGE_NEVER
                age = time.monotonic() - last_peer_beacon_rx_s
                return min(int(age * 1000), BEACON_PEER_AGE_NEVER - 1)

            if feedback_active:
                rx_sock.settimeout(self.config.feedback_wait_s)
                rx_sock.setblocking(False)
            else:
                rx_sock.setblocking(True)
                rx_sock.settimeout(0.5)
            tx_sock.setblocking(True)
            tx_sock.settimeout(0.5)

            def _set_feedback_mode(active: bool, reason: str) -> None:
                nonlocal feedback_active, feedback_deadline_s, prioritize_forward_data
                nonlocal last_uplink_activity_s
                if active == feedback_active:
                    return
                feedback_active = active
                if auto_feedback_enabled:
                    self._remember_feedback(destination, active, time.monotonic())
                if feedback_active:
                    rx_sock.settimeout(self.config.feedback_wait_s)
                    rx_sock.setblocking(False)
                    last_uplink_activity_s = time.monotonic()
                    if effective_max_feedback_seconds > 0:
                        feedback_deadline_s = time.monotonic() + effective_max_feedback_seconds
                    prioritize_forward_data = send_initial_data and (
                        effective_max_feedback_seconds > 0
                        or effective_max_feedback_total_rounds > 0
                    )
                else:
                    rx_sock.setblocking(True)
                    rx_sock.settimeout(0.5)
                    feedback_deadline_s = None
                    prioritize_forward_data = False
                LOGGER.info(
                    "transfer_id=%s feedback_mode=%s reason=%s",
                    transfer_id_hex,
                    "enabled" if feedback_active else "disabled",
                    reason,
                )

            pending_responses: deque[tuple[bytes, tuple[str, int]]] = deque()

            def _recv_response() -> tuple[bytes, tuple[str, int]]:
                if pending_responses:
                    return pending_responses.popleft()
                return rx_sock.recvfrom(65535)

            def _record_terminal(state: TransferState) -> None:
                nonlocal completed, hash_mismatch
                if state == TransferState.COMPLETE:
                    completed = True
                elif state == TransferState.HASH_MISMATCH:
                    hash_mismatch = True

            def _probe_uplink_packets(
                max_packets: int = 8, *, record_terminal: bool = False
            ) -> bool:
                rx_sock.setblocking(False)
                found = False
                for _ in range(max(1, max_packets)):
                    try:
                        response_raw, addr = rx_sock.recvfrom(65535)
                    except SOCKET_NONBLOCKING:
                        break
                    if addr[0] != destination[0]:
                        continue
                    try:
                        parsed = decode_frame(response_raw)
                    except ValueError:
                        continue
                    if parsed.frame_type != FrameType.STATUS:
                        continue
                    status = try_decode_status(parsed.payload)
                    if (
                        status is None
                        or status.kind != StatusKind.TRANSFER
                        or status.transfer_id != manifest.transfer_id
                    ):
                        continue
                    if record_terminal and status.state in {
                        TransferState.COMPLETE,
                        TransferState.HASH_MISMATCH,
                    }:
                        _record_terminal(status.state)
                    else:
                        pending_responses.append((response_raw, addr))
                    found = True
                if feedback_active:
                    rx_sock.setblocking(False)
                else:
                    rx_sock.setblocking(True)
                    rx_sock.settimeout(0.5)
                return found

            parallel_runtime: _ParallelRepairRuntime | None = None
            parallel_threads: list[threading.Thread] = []

            def _start_parallel_repairs() -> None:
                nonlocal parallel_runtime, last_uplink_activity_s, completed
                if parallel_runtime is not None or not feedback_active or total_chunks == 0:
                    return
                parallel_runtime = _ParallelRepairRuntime(
                    queue=queue.Queue(
                        maxsize=max(1, self.config.repair_queue_max_pending_requests)
                    ),
                    stop_event=threading.Event(),
                )

                def _recv_pump() -> None:
                    nonlocal last_uplink_activity_s, last_peer_beacon_rx_s
                    assert parallel_runtime is not None
                    while not parallel_runtime.stop_event.is_set():
                        try:
                            response_raw, _response_addr = _recv_response()
                        except SOCKET_NONBLOCKING:
                            time.sleep(self.config.repair_worker_poll_interval_s)
                            continue
                        if _response_addr[0] != destination[0]:
                            continue
                        try:
                            parsed = decode_frame(response_raw)
                        except ValueError:
                            continue
                        if parsed.frame_type is None:
                            continue
                        with parallel_runtime.state_lock:
                            parallel_runtime.saw_uplink = True
                        last_uplink_activity_s = time.monotonic()
                        if parsed.frame_type == FrameType.BEACON:
                            try:
                                beacon = decode_beacon(parsed.payload)
                            except ValueError:
                                pass
                            else:
                                if beacon.node_id != self.node_id:
                                    last_peer_beacon_rx_s = time.monotonic()
                            continue
                        if parsed.frame_type != FrameType.STATUS:
                            continue
                        status = try_decode_status(parsed.payload)
                        if status is None or status.kind != StatusKind.TRANSFER:
                            continue
                        if status.transfer_id != manifest.transfer_id:
                            continue
                        if status.state == TransferState.COMPLETE:
                            with parallel_runtime.state_lock:
                                parallel_runtime.completed = True
                            parallel_runtime.stop_event.set()
                            return
                        if status.state == TransferState.HASH_MISMATCH:
                            with parallel_runtime.state_lock:
                                parallel_runtime.hash_mismatch = True
                            parallel_runtime.stop_event.set()
                            return
                        if status.state != TransferState.INCOMPLETE or not status.missing_ranges:
                            continue
                        if not repair_dedup.admit(status.missing_ranges, time.monotonic()):
                            continue
                        request = _QueuedRepairRequest(missing_ranges=status.missing_ranges)
                        try:
                            parallel_runtime.queue.put_nowait(request)
                        except queue.Full:
                            repair_dedup.release(request.missing_ranges)
                            continue

                def _repair_worker() -> None:
                    nonlocal paced_data_bytes
                    assert parallel_runtime is not None
                    while not parallel_runtime.stop_event.is_set():
                        try:
                            request = parallel_runtime.queue.get(
                                timeout=self.config.repair_worker_poll_interval_s
                            )
                        except queue.Empty:
                            continue
                        if (
                            send_initial_data
                            and not initial_data_phase_complete
                            and prioritize_forward_data
                        ):
                            # During the first-pass forward stream, defer all
                            # repairs to avoid adding bandwidth on top of the
                            # rate-limited forward data and causing receiver
                            # buffer overflows.
                            time.sleep(self.config.repair_worker_poll_interval_s)
                            repair_dedup.release(request.missing_ranges)
                            continue
                        repaired_now, _, paced_data_bytes = self._send_requested_repairs(
                            sock=tx_sock,
                            manifest=manifest,
                            total_chunks=total_chunks,
                            chunk_reader=chunk_reader,
                            destination=destination,
                            missing_ranges=request.missing_ranges,
                            paced_start_s=paced_start_s,
                            paced_data_bytes=paced_data_bytes,
                            stop_event=parallel_runtime.stop_event,
                            stop_requested=stop_requested,
                            repair_dedup=repair_dedup,
                            reserved=True,
                        )
                        with parallel_runtime.state_lock:
                            if repaired_now > 0:
                                parallel_runtime.repaired_chunks += repaired_now
                                parallel_runtime.repair_rounds += 1

                parallel_threads.extend(
                    [
                        threading.Thread(target=_recv_pump, name="ssync-recv-pump", daemon=True),
                        threading.Thread(
                            target=_repair_worker,
                            name="ssync-repair-worker",
                            daemon=True,
                        ),
                    ]
                )
                for thread in parallel_threads:
                    thread.start()

            def _stop_parallel_repairs() -> None:
                nonlocal parallel_runtime, completed, repair_rounds, repaired_chunks
                nonlocal last_uplink_activity_s, hash_mismatch
                if parallel_runtime is None:
                    return
                parallel_runtime.stop_event.set()
                for thread in parallel_threads:
                    thread.join()
                while True:
                    try:
                        request = parallel_runtime.queue.get_nowait()
                    except queue.Empty:
                        break
                    repair_dedup.release(request.missing_ranges)
                with parallel_runtime.state_lock:
                    repaired_chunks += parallel_runtime.repaired_chunks
                    # Keep total observability, but do not charge worker rounds
                    # against feedback-budget termination logic.
                    repair_rounds += parallel_runtime.repair_rounds
                    completed = parallel_runtime.completed
                    if parallel_runtime.hash_mismatch:
                        hash_mismatch = True
                        completed = False
                    if parallel_runtime.saw_uplink:
                        last_uplink_activity_s = time.monotonic()
                parallel_threads.clear()
                parallel_runtime = None

            def _refresh_profile_feedback() -> None:
                if self._feedback_provider is None:
                    return
                active = self._feedback_provider()
                self.config.enable_feedback = active
                if active == feedback_active:
                    return
                if not active:
                    _stop_parallel_repairs()
                _set_feedback_mode(active, "profile_changed")
                if active and send_initial_data and not initial_data_phase_complete:
                    _start_parallel_repairs()

            initial_metadata_sent = False

            def _metadata_interrupted() -> bool:
                nonlocal last_uplink_activity_s
                if self._should_stop(stop_requested):
                    return True
                if (
                    initial_metadata_sent
                    and (feedback_active or auto_feedback_enabled)
                    and _probe_uplink_packets(record_terminal=True)
                ):
                    last_uplink_activity_s = time.monotonic()
                    if auto_feedback_enabled:
                        _set_feedback_mode(True, "auto_uplink_packet_detected")
                return completed or hash_mismatch

            last_beacon_s = 0.0
            last_metadata_s = time.monotonic()
            chunks_since_metadata = 0
            for _ in range(self.config.manifest_repeats):
                if _metadata_interrupted():
                    break
                if not self._sendto_with_interrupt(
                    sock=tx_sock,
                    payload=encode_metadata(manifest),
                    destination=destination,
                    stop_requested=stop_requested,
                ):
                    break
                initial_metadata_sent = True
                last_beacon_s = self._maybe_send_beacon(
                    sock=tx_sock,
                    destination=destination,
                    transfer_id=manifest.transfer_id,
                    last_beacon_s=last_beacon_s,
                    peer_beacon_age_ms=_peer_beacon_age_ms(),
                )
                if self.config.inter_packet_delay_s > 0:
                    if not self._wait_inter_packet(_metadata_interrupted):
                        break
            if self._should_stop(stop_requested):
                return self._aborted_result(manifest.transfer_id.hex(), total_chunks)
            if completed or hash_mismatch:
                if auto_feedback_enabled:
                    self._remember_feedback(destination, feedback_active, last_uplink_activity_s)
                return SendResult(
                    manifest.transfer_id.hex(),
                    total_chunks,
                    completed=completed and not hash_mismatch,
                    outcome="hash_mismatch" if hash_mismatch else "verified_complete",
                )
            last_metadata_s = time.monotonic()
            chunks_since_metadata = 0
            dropped = 0
            dropped_chunk_indexes: set[int] = set()
            completed_by_receiver_signal = False
            if send_initial_data:
                if feedback_active:
                    _start_parallel_repairs()
                try:
                    next_probe_s = time.monotonic()
                    for chunk_index in range(total_chunks):
                        _refresh_profile_feedback()
                        if parallel_runtime is not None:
                            with parallel_runtime.state_lock:
                                if parallel_runtime.completed or parallel_runtime.hash_mismatch:
                                    break
                        if completed or hash_mismatch:
                            break
                        if (
                            auto_feedback_enabled
                            and feedback_active
                            and auto_feedback_timeout_s > 0
                            and last_uplink_activity_s is not None
                            and (time.monotonic() - last_uplink_activity_s)
                            >= auto_feedback_timeout_s
                        ):
                            _set_feedback_mode(False, "auto_uplink_idle_timeout")
                        if self._should_stop(stop_requested):
                            return self._aborted_result(manifest.transfer_id.hex(), total_chunks)
                        chunk_payload = chunk_reader(chunk_index)
                        if not chunk_payload:
                            continue
                        last_beacon_s = self._maybe_send_beacon(
                            sock=tx_sock,
                            destination=destination,
                            transfer_id=manifest.transfer_id,
                            last_beacon_s=last_beacon_s,
                            peer_beacon_age_ms=_peer_beacon_age_ms(),
                        )
                        if feedback_active and not prioritize_forward_data:
                            if parallel_runtime is None:
                                (
                                    repaired_now,
                                    rounds_now,
                                    paced_data_bytes,
                                    completed_now,
                                    saw_uplink_now,
                                ) = self._drain_repair_requests(
                                    rx_sock=rx_sock,
                                    on_terminal=_record_terminal,
                                    tx_sock=tx_sock,
                                    manifest=manifest,
                                    total_chunks=total_chunks,
                                    chunk_reader=chunk_reader,
                                    destination=destination,
                                    paced_start_s=paced_start_s,
                                    paced_data_bytes=paced_data_bytes,
                                    max_rounds=self.config.midstream_repair_max_rounds_per_poll,
                                    max_chunks=self.config.midstream_repair_max_chunks_per_poll,
                                    stop_requested=stop_requested,
                                    repair_dedup=repair_dedup,
                                )
                                if saw_uplink_now:
                                    last_uplink_activity_s = time.monotonic()
                                repaired_chunks += repaired_now
                                repair_rounds += rounds_now
                                feedback_budget_rounds += rounds_now
                                if completed_now:
                                    completed = True
                                    completed_by_receiver_signal = True
                                    LOGGER.debug(
                                        "transfer_id=%s midstream_transfer_complete_short_circuit",
                                        transfer_id_hex,
                                    )
                                    break
                                if rounds_now:
                                    LOGGER.debug(
                                        (
                                            "transfer_id=%s serviced_midstream_repairs "
                                            "rounds=%d chunks=%d"
                                        ),
                                        transfer_id_hex,
                                        rounds_now,
                                        repaired_now,
                                    )
                                if _feedback_budget_exhausted():
                                    LOGGER.debug(
                                        (
                                            "transfer_id=%s "
                                            "reached_feedback_budget_after_midstream_repairs %s"
                                        ),
                                        transfer_id_hex,
                                        budget_stop_reason,
                                    )
                                    break
                        elif (
                            auto_feedback_enabled
                            and not feedback_active
                            and (
                                (
                                    self.config.auto_feedback_probe_interval_chunks > 0
                                    and (chunk_index + 1)
                                    % self.config.auto_feedback_probe_interval_chunks
                                    == 0
                                )
                                or time.monotonic() >= next_probe_s
                            )
                        ):
                            next_probe_s = time.monotonic() + 0.25
                            if _probe_uplink_packets():
                                _set_feedback_mode(True, "auto_uplink_packet_detected")
                                if send_initial_data and feedback_active:
                                    _start_parallel_repairs()
                        should_drop = (
                            self.config.drop_every_nth_data > 0
                            and (chunk_index + 1) % self.config.drop_every_nth_data == 0
                        ) or (self.config.drop_rate > 0 and random.random() < self.config.drop_rate)
                        if should_drop:
                            dropped += 1
                            dropped_chunk_indexes.add(chunk_index)
                        else:
                            if not self._sendto_with_interrupt(
                                sock=tx_sock,
                                payload=encode_data_chunk(
                                    manifest.transfer_id, chunk_index, chunk_payload
                                ),
                                destination=destination,
                                stop_requested=stop_requested,
                                data_bytes=len(chunk_payload),
                                stop_event=parallel_runtime.stop_event
                                if parallel_runtime is not None
                                else None,
                            ):
                                if parallel_runtime is not None:
                                    with parallel_runtime.state_lock:
                                        if (
                                            parallel_runtime.completed
                                            or parallel_runtime.hash_mismatch
                                        ):
                                            break
                                return self._aborted_result(
                                    manifest.transfer_id.hex(), total_chunks
                                )
                            paced_data_bytes += len(chunk_payload)
                            chunks_since_metadata += 1
                            (
                                last_metadata_s,
                                chunks_since_metadata,
                            ) = self._maybe_send_periodic_metadata(
                                sock=tx_sock,
                                destination=destination,
                                manifest=manifest,
                                last_metadata_s=last_metadata_s,
                                chunks_since_metadata=chunks_since_metadata,
                            )
                            if self.config.inter_packet_delay_s > 0:
                                if not self._wait_inter_packet(
                                    stop_requested,
                                    parallel_runtime.stop_event
                                    if parallel_runtime is not None
                                    else None,
                                ):
                                    if self._should_stop(stop_requested):
                                        return self._aborted_result(
                                            manifest.transfer_id.hex(), total_chunks
                                        )
                                    break
                        if fec_spec.enabled:
                            k = fec_spec.data_shards
                            block_start = (chunk_index // k) * k
                            block_k = min(k, total_chunks - block_start)
                            if chunk_index == block_start + block_k - 1:
                                block_chunks = [
                                    chunk_reader(block_start + off) for off in range(block_k)
                                ]
                                aborted_fec = False
                                for parity_index in fec_spec.parity_indices_for_pass(
                                    block_k, fec_parity_pass
                                ):
                                    parity_bytes = encode_parity(
                                        fec_spec.scheme,
                                        block_chunks,
                                        parity_index,
                                        manifest.chunk_size,
                                    )
                                    if not self._sendto_with_interrupt(
                                        sock=tx_sock,
                                        payload=encode_fec_parity(
                                            manifest.transfer_id,
                                            block_start,
                                            fec_spec.scheme,
                                            block_k,
                                            parity_index,
                                            parity_bytes,
                                        ),
                                        destination=destination,
                                        stop_requested=stop_requested,
                                        data_bytes=len(parity_bytes),
                                        stop_event=parallel_runtime.stop_event
                                        if parallel_runtime is not None
                                        else None,
                                    ):
                                        if parallel_runtime is not None:
                                            with parallel_runtime.state_lock:
                                                if (
                                                    parallel_runtime.completed
                                                    or parallel_runtime.hash_mismatch
                                                ):
                                                    aborted_fec = True
                                                    break
                                        return self._aborted_result(
                                            manifest.transfer_id.hex(), total_chunks
                                        )
                                    fec_packets_sent += 1
                                    paced_data_bytes += len(parity_bytes)
                                    if self.config.inter_packet_delay_s > 0:
                                        if not self._wait_inter_packet(
                                            stop_requested,
                                            parallel_runtime.stop_event
                                            if parallel_runtime is not None
                                            else None,
                                        ):
                                            if self._should_stop(stop_requested):
                                                return self._aborted_result(
                                                    manifest.transfer_id.hex(), total_chunks
                                                )
                                            aborted_fec = True
                                            break
                                if aborted_fec:
                                    break
                        if chunk_index > 0 and chunk_index % 4096 == 0:
                            LOGGER.debug(
                                "transfer_id=%s sent_chunk_progress=%d/%d",
                                transfer_id_hex,
                                chunk_index + 1,
                                total_chunks,
                            )
                finally:
                    initial_data_phase_complete = True
                    _stop_parallel_repairs()
                    if completed:
                        completed_by_receiver_signal = True

            if hash_mismatch:
                return SendResult(
                    manifest.transfer_id.hex(),
                    total_chunks,
                    completed=False,
                    outcome="hash_mismatch",
                )
            _refresh_profile_feedback()
            if send_initial_data and not feedback_active and total_chunks > 0:
                (
                    tail_redundancy_sent,
                    paced_data_bytes,
                    tail_aborted,
                ) = self._send_tail_redundancy(
                    sock=tx_sock,
                    manifest=manifest,
                    total_chunks=total_chunks,
                    chunk_reader=chunk_reader,
                    destination=destination,
                    paced_start_s=paced_start_s,
                    paced_data_bytes=paced_data_bytes,
                    stop_requested=stop_requested,
                )
                if tail_aborted:
                    return self._aborted_result(manifest.transfer_id.hex(), total_chunks)
                if tail_redundancy_sent:
                    tail_start = max(0, total_chunks - self.config.tail_redundancy_chunks)
                    dropped_chunk_indexes.difference_update(range(tail_start, total_chunks))
                    LOGGER.debug(
                        "transfer_id=%s resent_tail_chunks=%d start_chunk=%d",
                        transfer_id_hex,
                        tail_redundancy_sent,
                        tail_start,
                    )

            if (
                feedback_active
                and not completed_by_receiver_signal
                and not _feedback_budget_exhausted()
            ):
                last_beacon_s = self._maybe_send_beacon(
                    sock=tx_sock,
                    destination=destination,
                    transfer_id=manifest.transfer_id,
                    last_beacon_s=last_beacon_s,
                    peer_beacon_age_ms=_peer_beacon_age_ms(),
                )
                (
                    repaired_now,
                    rounds_now,
                    paced_data_bytes,
                    completed_now,
                    saw_uplink_now,
                ) = self._drain_repair_requests(
                    rx_sock=rx_sock,
                    on_terminal=_record_terminal,
                    tx_sock=tx_sock,
                    manifest=manifest,
                    total_chunks=total_chunks,
                    chunk_reader=chunk_reader,
                    destination=destination,
                    paced_start_s=paced_start_s,
                    paced_data_bytes=paced_data_bytes,
                    max_rounds=self.config.midstream_repair_max_rounds_per_poll,
                    max_chunks=self.config.midstream_repair_max_chunks_per_poll,
                    stop_requested=stop_requested,
                    deadline=feedback_deadline_s,
                    repair_dedup=repair_dedup,
                )
                if saw_uplink_now:
                    last_uplink_activity_s = time.monotonic()
                repaired_chunks += repaired_now
                repair_rounds += rounds_now
                feedback_budget_rounds += rounds_now
                if completed_now:
                    completed = True
                    completed_by_receiver_signal = True
                if rounds_now:
                    LOGGER.debug(
                        "transfer_id=%s serviced_pre_fin_repairs rounds=%d chunks=%d",
                        transfer_id_hex,
                        rounds_now,
                        repaired_now,
                    )
            elif feedback_active and _feedback_budget_exhausted():
                LOGGER.debug(
                    "transfer_id=%s skipping_pre_fin_feedback_due_to_budget %s",
                    transfer_id_hex,
                    budget_stop_reason,
                )
            if completed_by_receiver_signal:
                LOGGER.debug(
                    "transfer_id=%s transfer_completed_before_feedback_wait",
                    transfer_id_hex,
                )

            if auto_feedback_enabled and not feedback_active and _probe_uplink_packets():
                _set_feedback_mode(True, "auto_uplink_packet_detected")

            if not feedback_active:
                if auto_feedback_enabled:
                    self._remember_feedback(destination, False, last_uplink_activity_s)
                open_loop_completed = not dropped_chunk_indexes
                LOGGER.info(
                    "send done transfer_id=%s completed=%s dropped_initial=%d",
                    transfer_id_hex,
                    open_loop_completed,
                    dropped,
                )
                return SendResult(
                    transfer_id_hex=manifest.transfer_id.hex(),
                    total_chunks=total_chunks,
                    repaired_chunks=0,
                    repair_rounds=0,
                    completed=False,
                    outcome="sent_unconfirmed" if open_loop_completed else "incomplete",
                    fec_packets_sent=fec_packets_sent,
                )

            if hash_mismatch:
                return SendResult(
                    manifest.transfer_id.hex(),
                    total_chunks,
                    completed=False,
                    outcome="hash_mismatch",
                    fec_packets_sent=fec_packets_sent,
                )
            post_fin_repair_rounds = 0
            if not completed_by_receiver_signal:
                completed = False
            idle_timeouts = 0
            last_post_fin_activity_s = time.monotonic()
            if completed_by_receiver_signal:
                return SendResult(
                    transfer_id_hex=manifest.transfer_id.hex(),
                    total_chunks=total_chunks,
                    repaired_chunks=repaired_chunks,
                    repair_rounds=repair_rounds,
                    completed=True,
                    fec_packets_sent=fec_packets_sent,
                )
            rx_sock.setblocking(True)
            confirmation_deadline_s: float | None = None
            while True:
                _refresh_profile_feedback()
                if self._feedback_provider is not None and not feedback_active:
                    break
                if (
                    auto_feedback_enabled
                    and feedback_active
                    and auto_feedback_timeout_s > 0
                    and last_uplink_activity_s is not None
                    and (time.monotonic() - last_uplink_activity_s) >= auto_feedback_timeout_s
                ):
                    _set_feedback_mode(False, "auto_uplink_idle_timeout")
                    break
                now = time.monotonic()
                if feedback_deadline_s is not None and now >= feedback_deadline_s:
                    break
                rounds_exhausted = (
                    effective_max_repair_rounds > 0
                    and post_fin_repair_rounds >= effective_max_repair_rounds
                ) or (
                    effective_max_feedback_total_rounds > 0
                    and feedback_budget_rounds >= effective_max_feedback_total_rounds
                )
                if rounds_exhausted and confirmation_deadline_s is None:
                    confirmation_deadline_s = now + self.config.feedback_wait_s * max(
                        1, self.config.max_feedback_idle_timeouts
                    )
                if confirmation_deadline_s is not None and now >= confirmation_deadline_s:
                    LOGGER.warning(
                        "transfer_id=%s terminal confirmation timed out",
                        transfer_id_hex,
                    )
                    break
                if self._should_stop(stop_requested):
                    return self._aborted_result(manifest.transfer_id.hex(), total_chunks)
                deadlines = [now + self.config.feedback_wait_s]
                if feedback_deadline_s is not None:
                    deadlines.append(feedback_deadline_s)
                if confirmation_deadline_s is not None:
                    deadlines.append(confirmation_deadline_s)
                rx_sock.settimeout(max(0.0001, min(deadlines) - now))
                if now - last_post_fin_activity_s >= self.config.feedback_wait_s:
                    idle_timeouts += 1
                    LOGGER.debug(
                        "transfer_id=%s post_fin_timeout idle=%d/%d",
                        transfer_id_hex,
                        idle_timeouts,
                        self.config.max_feedback_idle_timeouts,
                    )
                    active_deadlines = [
                        limit
                        for limit in (feedback_deadline_s, confirmation_deadline_s)
                        if limit is not None
                    ]
                    if self._sendto_with_interrupt(
                        sock=tx_sock,
                        payload=encode_metadata(manifest),
                        destination=destination,
                        stop_requested=stop_requested,
                        deadline=min(active_deadlines) if active_deadlines else None,
                    ):
                        LOGGER.debug(
                            "transfer_id=%s resent_metadata_after_feedback_timeout",
                            transfer_id_hex,
                        )
                    else:
                        if self._should_stop(stop_requested):
                            return self._aborted_result(manifest.transfer_id.hex(), total_chunks)
                        break  # Deadline expiry is incomplete, not user cancellation.
                    last_post_fin_activity_s = now
                    if idle_timeouts >= self.config.max_feedback_idle_timeouts:
                        LOGGER.warning(
                            "transfer_id=%s stopping_after_idle_timeouts",
                            transfer_id_hex,
                        )
                        break
                last_beacon_s = self._maybe_send_beacon(
                    sock=tx_sock,
                    destination=destination,
                    transfer_id=manifest.transfer_id,
                    last_beacon_s=last_beacon_s,
                    peer_beacon_age_ms=_peer_beacon_age_ms(),
                )
                try:
                    response_raw, _response_addr = _recv_response()
                except SOCKET_NONBLOCKING:
                    continue
                if _response_addr[0] != destination[0]:
                    continue
                try:
                    parsed = decode_frame(response_raw)
                except ValueError:
                    continue
                if parsed.frame_type is None:
                    continue
                last_uplink_activity_s = time.monotonic()
                if parsed.frame_type == FrameType.BEACON:
                    try:
                        beacon = decode_beacon(parsed.payload)
                    except ValueError:
                        pass
                    else:
                        if beacon.node_id != self.node_id:
                            last_peer_beacon_rx_s = time.monotonic()
                    continue
                if parsed.frame_type == FrameType.STATUS:
                    status = try_decode_status(parsed.payload)
                    if status is None or status.kind != StatusKind.TRANSFER:
                        continue
                    if status.transfer_id != manifest.transfer_id:
                        continue
                    idle_timeouts = 0
                    last_post_fin_activity_s = time.monotonic()
                    LOGGER.debug(
                        "transfer_id=%s status=%s missing=%s",
                        transfer_id_hex,
                        status.state.name,
                        summarize_ranges(status.missing_ranges),
                    )
                    if status.state == TransferState.COMPLETE:
                        completed = True
                        break
                    if status.state == TransferState.HASH_MISMATCH:
                        hash_mismatch = True
                        completed = False
                        break
                    if confirmation_deadline_s is not None:
                        continue
                    if status.state != TransferState.INCOMPLETE:
                        continue
                    if not status.missing_ranges:
                        continue
                    repaired_now, _, paced_data_bytes = self._send_requested_repairs(
                        sock=tx_sock,
                        manifest=manifest,
                        total_chunks=total_chunks,
                        chunk_reader=chunk_reader,
                        destination=destination,
                        missing_ranges=status.missing_ranges,
                        paced_start_s=paced_start_s,
                        paced_data_bytes=paced_data_bytes,
                        stop_requested=stop_requested,
                        deadline=feedback_deadline_s,
                        repair_dedup=repair_dedup,
                    )
                    repaired_chunks += repaired_now
                    if repaired_now > 0:
                        repair_rounds += 1
                        feedback_budget_rounds += 1
                        post_fin_repair_rounds += 1
                    continue
            if (
                effective_max_repair_rounds > 0
                and post_fin_repair_rounds >= effective_max_repair_rounds
                and not completed
            ):
                LOGGER.warning(
                    "transfer_id=%s reached_max_repair_rounds=%d without completion",
                    transfer_id_hex,
                    effective_max_repair_rounds,
                )

        LOGGER.info(
            (
                "send done transfer_id=%s completed=%s repaired_chunks=%d "
                "repair_rounds=%d suppressed_duplicate_requests=%d"
            ),
            transfer_id_hex,
            completed,
            repaired_chunks,
            repair_rounds,
            repair_dedup.suppressed_requests,
        )
        if auto_feedback_enabled:
            self._remember_feedback(destination, feedback_active, last_uplink_activity_s)
        return SendResult(
            transfer_id_hex=manifest.transfer_id.hex(),
            total_chunks=total_chunks,
            repaired_chunks=repaired_chunks,
            repair_rounds=repair_rounds,
            completed=completed,
            outcome="hash_mismatch"
            if hash_mismatch
            else "verified_complete"
            if completed
            else "sent_unconfirmed"
            if not feedback_active
            else "incomplete",
            fec_packets_sent=fec_packets_sent,
        )

    @staticmethod
    def _should_stop(stop_requested: Callable[[], bool] | None) -> bool:
        return bool(stop_requested is not None and stop_requested())

    def _aborted_result(self, transfer_id_hex: str, total_chunks: int) -> SendResult:
        LOGGER.warning("send aborted transfer_id=%s", transfer_id_hex)
        return SendResult(
            transfer_id_hex=transfer_id_hex,
            total_chunks=total_chunks,
            repaired_chunks=0,
            repair_rounds=0,
            completed=False,
            outcome="cancelled",
        )

    def _wait_inter_packet(
        self,
        stop_requested: Callable[[], bool] | None,
        stop_event: threading.Event | None = None,
        deadline: float | None = None,
    ) -> bool:
        end = time.monotonic() + self.config.inter_packet_delay_s
        while True:
            now = time.monotonic()
            if (
                self._should_stop(stop_requested)
                or (stop_event is not None and stop_event.is_set())
                or (deadline is not None and now >= deadline)
            ):
                return False
            remaining = min(end, deadline) - now if deadline is not None else end - now
            if remaining <= 0:
                return True
            wait = min(0.05, remaining)
            if stop_event is None:
                time.sleep(wait)
            else:
                stop_event.wait(wait)

    def _sendto_with_interrupt(
        self,
        *,
        sock: socket.socket,
        payload: bytes,
        destination: tuple[str, int],
        stop_requested: Callable[[], bool] | None,
        data_bytes: int = 0,
        stop_event: threading.Event | None = None,
        deadline: float | None = None,
    ) -> bool:
        if data_bytes and not self._pace_data(
            destination, data_bytes, stop_requested, stop_event, deadline
        ):
            return False

        def cancelled() -> bool:
            return self._should_stop(stop_requested) or (
                stop_event is not None and stop_event.is_set()
            )

        # Real sockets can be shared across threads (e.g., Endpoint.sock).
        # Use MSG_DONTWAIT + select rather than mutating sock.settimeout(),
        # which would race with concurrent recvfrom() and sendto() callers.
        use_nonblocking_flags = (
            deadline is not None
            and isinstance(sock, _REAL_SOCKET_TYPE)
            and hasattr(socket, "MSG_DONTWAIT")
        )
        get_timeout = getattr(sock, "gettimeout", None)
        original_timeout = (
            get_timeout()
            if deadline is not None and not use_nonblocking_flags and callable(get_timeout)
            else None
        )
        can_bound_timeout = (
            deadline is not None
            and not use_nonblocking_flags
            and callable(get_timeout)
            and (original_timeout is None or isinstance(original_timeout, (int, float)))
        )
        try:
            while True:
                now = time.monotonic()
                if cancelled() or (deadline is not None and now >= deadline):
                    return False
                if can_bound_timeout and original_timeout != 0:
                    assert deadline is not None
                    timeout = min(0.05, deadline - now)
                    if original_timeout is not None:
                        timeout = min(timeout, original_timeout)
                    sock.settimeout(timeout)
                try:
                    if use_nonblocking_flags:
                        try:
                            sock.sendto(payload, socket.MSG_DONTWAIT, destination)
                        except TypeError:
                            # Test doubles sometimes monkeypatch sock.sendto(data, addr).
                            sock.sendto(payload, destination)
                    else:
                        sock.sendto(payload, destination)
                    return True
                except BlockingIOError:
                    if cancelled():
                        return False
                    if use_nonblocking_flags and deadline is not None:
                        wait = min(0.05, max(0.0, deadline - time.monotonic()))
                        if wait <= 0:
                            return False
                        try:
                            select.select([], [sock], [], wait)
                        except (OSError, ValueError):
                            return False
                    else:
                        time.sleep(0.001)
                except SOCKET_TIMEOUT:
                    if cancelled():
                        return False
                    if stop_requested is None and stop_event is None and deadline is None:
                        raise
                    time.sleep(0.001)
        finally:
            if can_bound_timeout:
                sock.settimeout(original_timeout)

    def _maybe_send_beacon(
        self,
        *,
        sock: socket.socket,
        destination: tuple[str, int],
        transfer_id: bytes,
        last_beacon_s: float,
        peer_beacon_age_ms: int = BEACON_PEER_AGE_NEVER,
    ) -> float:
        if self.config.beacon_interval_s <= 0:
            return last_beacon_s
        now = time.monotonic()
        if last_beacon_s > 0 and now - last_beacon_s < self.config.beacon_interval_s:
            return last_beacon_s
        try:
            sock.sendto(
                encode_beacon(
                    NodeBeacon(
                        self.node_id,
                        int(NodeCapability.SENDS | self.extra_capabilities),
                        peer_beacon_age_ms,
                        1,
                    )
                ),
                destination,
            )
        except SOCKET_NONBLOCKING:
            return last_beacon_s
        return now

    def _maybe_send_periodic_metadata(
        self,
        *,
        sock: socket.socket,
        destination: tuple[str, int],
        manifest: TransferManifest,
        last_metadata_s: float,
        chunks_since_metadata: int,
    ) -> tuple[float, int]:
        interval_due = (
            self.config.periodic_metadata_interval_s > 0
            and (time.monotonic() - last_metadata_s) >= self.config.periodic_metadata_interval_s
        )
        chunk_due = (
            self.config.periodic_metadata_every_n_chunks > 0
            and chunks_since_metadata >= self.config.periodic_metadata_every_n_chunks
        )
        if not interval_due and not chunk_due:
            return last_metadata_s, chunks_since_metadata
        try:
            sock.sendto(encode_metadata(manifest), destination)
        except SOCKET_NONBLOCKING:
            return last_metadata_s, chunks_since_metadata
        return time.monotonic(), 0

    def query_remote_file(
        self,
        *,
        destination_host: str,
        destination_port: int,
        remote_name: str,
        include_checksum: bool,
    ) -> RemoteFileInfo:
        """Ask the peer about one path with a FILE_INFO request.

        The request is repeated within the wait, since either datagram can be
        lost. A BUSY answer keeps waiting; any other refusal raises ValueError.
        """
        destination = (destination_host, destination_port)
        token = uuid.uuid4().bytes
        request = encode_request(
            Request(
                token,
                int(RequestOp.FILE_INFO),
                fields={
                    int(RequestField.PATH): remote_name.encode("utf-8"),
                    int(RequestField.INCLUDE_CHECKSUM): b"\x01" if include_checksum else b"\x00",
                },
            )
        )
        repeat_s = self.config.feedback_wait_s / max(1, self.config.manifest_repeats)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            deadline = time.monotonic() + self.config.feedback_wait_s
            next_send = time.monotonic()
            while True:
                now = time.monotonic()
                if now >= deadline:
                    raise TimeoutError("Timed out waiting for the FILE_INFO answer")
                if now >= next_send:
                    sock.sendto(request, destination)
                    next_send = now + repeat_s
                sock.settimeout(max(0.001, min(deadline, next_send) - now))
                try:
                    response_raw, _ = sock.recvfrom(65535)
                except SOCKET_TIMEOUT:
                    continue
                try:
                    parsed = decode_frame(response_raw)
                except ValueError:
                    continue
                if parsed.frame_type != FrameType.STATUS:
                    continue
                status = try_decode_status(parsed.payload)
                if status is None or status.transfer_id != token:
                    continue
                if status.kind == StatusKind.REQUEST_RESULT:
                    if status.result == ResultCode.BUSY:
                        continue
                    name = status.result.name if status.result is not None else "unknown"
                    raise ValueError(f"FILE_INFO for {remote_name!r} refused: {name}")
                if status.kind != StatusKind.FILE_INFO_RESPONSE or status.file_info is None:
                    continue
                if status.file_info.path != remote_name:
                    continue
                return status.file_info

    @staticmethod
    def local_file_checksum(file_path: Path) -> bytes:
        digest = sha256()
        with file_path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                digest.update(chunk)
        return digest.digest()

    @staticmethod
    def _read_chunk(*, file_stream: BinaryIO, chunk_size: int, chunk_index: int) -> bytes:
        offset = chunk_index * chunk_size
        file_stream.seek(offset)
        return file_stream.read(chunk_size)

    def _send_tail_redundancy(
        self,
        *,
        sock: socket.socket,
        manifest: TransferManifest,
        total_chunks: int,
        chunk_reader: Callable[[int], bytes],
        destination: tuple[str, int],
        paced_start_s: float,
        paced_data_bytes: int,
        stop_requested: Callable[[], bool] | None,
    ) -> tuple[int, int, bool]:
        tail_chunks = max(0, self.config.tail_redundancy_chunks)
        if tail_chunks <= 0 or total_chunks <= 0:
            return 0, paced_data_bytes, False
        start_index = max(0, total_chunks - tail_chunks)
        resent = 0
        for chunk_index in range(start_index, total_chunks):
            chunk_payload = chunk_reader(chunk_index)
            if not chunk_payload:
                continue
            if not self._sendto_with_interrupt(
                sock=sock,
                payload=encode_data_chunk(manifest.transfer_id, chunk_index, chunk_payload),
                destination=destination,
                stop_requested=stop_requested,
                data_bytes=len(chunk_payload),
            ):
                return resent, paced_data_bytes, True
            paced_data_bytes += len(chunk_payload)
            resent += 1
            if self.config.inter_packet_delay_s > 0:
                if not self._wait_inter_packet(stop_requested):
                    return resent, paced_data_bytes, True
        return resent, paced_data_bytes, False

    def _send_requested_repairs(
        self,
        *,
        sock: socket.socket,
        manifest: TransferManifest,
        total_chunks: int,
        chunk_reader: Callable[[int], bytes],
        destination: tuple[str, int],
        missing_ranges: list[tuple[int, int]],
        paced_start_s: float,
        paced_data_bytes: int,
        stop_event: threading.Event | None = None,
        stop_requested: Callable[[], bool] | None = None,
        deadline: float | None = None,
        repair_dedup: RepairRequestDeduplicator | None = None,
        reserved: bool = False,
    ) -> tuple[int, bool, int]:
        def cancelled() -> bool:
            return self._should_stop(stop_requested) or (
                stop_event is not None and stop_event.is_set()
            )

        budget = max(1, self.config.repair_worker_max_chunks_per_burst)
        if (
            repair_dedup is not None
            and not reserved
            and not repair_dedup.admit(missing_ranges, time.monotonic())
        ):
            return 0, False, paced_data_bytes
        indexes = islice(iter_range_chunks(missing_ranges, total_chunks), budget)
        repaired = 0
        try:
            for chunk_index in indexes:
                if cancelled():
                    break
                chunk_payload = chunk_reader(chunk_index)
                if not chunk_payload:
                    continue
                if not self._sendto_with_interrupt(
                    sock=sock,
                    payload=encode_data_chunk(manifest.transfer_id, chunk_index, chunk_payload),
                    destination=destination,
                    stop_requested=cancelled
                    if stop_requested is not None or stop_event is not None
                    else None,
                    data_bytes=len(chunk_payload),
                    stop_event=stop_event,
                    deadline=deadline,
                ):
                    return repaired, False, paced_data_bytes
                paced_data_bytes += len(chunk_payload)
                repaired += 1
                if self.config.inter_packet_delay_s > 0:
                    if not self._wait_inter_packet(stop_requested, stop_event, deadline):
                        return repaired, False, paced_data_bytes
            return repaired, False, paced_data_bytes
        finally:
            if repair_dedup is not None:
                expected = sum(
                    max(0, min(stop, total_chunks) - max(0, start))
                    for start, stop in merge_ranges(missing_ranges)
                )
                repair_dedup.complete(
                    missing_ranges, time.monotonic(), serviced=expected > 0 and repaired == expected
                )

    def _drain_repair_requests(
        self,
        *,
        rx_sock: socket.socket,
        tx_sock: socket.socket,
        manifest: TransferManifest,
        total_chunks: int,
        chunk_reader: Callable[[int], bytes],
        destination: tuple[str, int],
        paced_start_s: float,
        paced_data_bytes: int,
        max_rounds: int,
        max_chunks: int,
        on_terminal: Callable[[TransferState], None] | None = None,
        stop_requested: Callable[[], bool] | None = None,
        deadline: float | None = None,
        repair_dedup: RepairRequestDeduplicator | None = None,
    ) -> tuple[int, int, int, bool, bool]:
        repaired_chunks = 0
        repair_rounds = 0
        completed = False
        saw_uplink = False
        while True:
            if max_rounds > 0 and repair_rounds >= max_rounds:
                break
            if max_chunks > 0 and repaired_chunks >= max_chunks:
                break
            try:
                response_raw, _response_addr = rx_sock.recvfrom(65535)
            except SOCKET_NONBLOCKING:
                break
            if _response_addr[0] != destination[0]:
                continue
            saw_uplink = True
            try:
                parsed = decode_frame(response_raw)
            except ValueError:
                continue
            if parsed.frame_type == FrameType.STATUS:
                status = try_decode_status(parsed.payload)
                if status is None or status.kind != StatusKind.TRANSFER:
                    continue
                if status.transfer_id != manifest.transfer_id:
                    continue
                if status.state in {TransferState.COMPLETE, TransferState.HASH_MISMATCH}:
                    completed = status.state == TransferState.COMPLETE
                    if on_terminal is not None:
                        on_terminal(status.state)
                    break
                if status.state != TransferState.INCOMPLETE or not status.missing_ranges:
                    continue
                remaining_chunks = 0 if max_chunks <= 0 else max_chunks - repaired_chunks
                if max_chunks > 0 and remaining_chunks <= 0:
                    break
                repair_ranges = (
                    status.missing_ranges
                    if max_chunks <= 0
                    else limit_ranges_to_chunk_budget(
                        status.missing_ranges,
                        remaining_chunks,
                    )
                )
                repaired_now, _, paced_data_bytes = self._send_requested_repairs(
                    sock=tx_sock,
                    manifest=manifest,
                    total_chunks=total_chunks,
                    chunk_reader=chunk_reader,
                    destination=destination,
                    missing_ranges=repair_ranges,
                    paced_start_s=paced_start_s,
                    paced_data_bytes=paced_data_bytes,
                    stop_requested=stop_requested,
                    deadline=deadline,
                    repair_dedup=repair_dedup,
                )
                repaired_chunks += repaired_now
                if repaired_now > 0:
                    repair_rounds += 1
                continue
        return repaired_chunks, repair_rounds, paced_data_bytes, completed, saw_uplink

    def _pace_data(
        self,
        destination: tuple[str, int],
        payload_bytes: int,
        stop_requested: Callable[[], bool] | None = None,
        stop_event: threading.Event | None = None,
        deadline: float | None = None,
    ) -> bool:
        def cancelled() -> bool:
            return self._should_stop(stop_requested) or (
                stop_event is not None and stop_event.is_set()
            )

        if cancelled() or (deadline is not None and time.monotonic() >= deadline):
            return False
        if self._data_pacer is not None:
            interrupt = (
                _PacingInterrupt(cancelled, deadline)
                if deadline is not None or stop_requested is not None
                else stop_event
            )
            self._data_pacer(payload_bytes, interrupt)
            return not cancelled() and (interrupt is None or not interrupt.is_set())
        return self._pacing.wait(
            destination,
            payload_bytes,
            self.config.max_data_rate_bps,
            self.config.chunk_size,
            stop_requested=cancelled,
            deadline=deadline,
        )
