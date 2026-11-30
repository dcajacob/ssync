from __future__ import annotations

import errno
import fcntl
import json
import logging
import math
import mmap
import os
import queue as queue_mod
import re
import socket
import stat
import threading
import time
import uuid
import zlib
from collections.abc import Callable
from dataclasses import dataclass, field
from pathlib import Path
from typing import BinaryIO
from weakref import WeakValueDictionary

from .checksums import stream_digest
from .compat import SOCKET_TIMEOUT, slotted_dataclass
from .fec import FecScheme, decode_block
from .frames import (
    BEACON_PEER_AGE_NEVER,
    FecParity,
    NodeBeacon,
    Request,
    TransferStatus,
    decode_beacon,
    decode_data_chunk,
    decode_fec_parity,
    decode_frame,
    decode_manifest,
    decode_request,
    encode_beacon,
    encode_request_result,
    encode_status,
    peer_age_ms,
)
from .manifest import TransferManifest
from .output_dir import (
    acknowledge_clear_request,
    clear_acknowledgment,
    clear_output_dir,
    clear_record_is_current_boot,
    current_boot_id,
    finish_clear_request,
    read_clear_request,
)
from .pacing import mark_packets
from .ranges import ChunkTracker, limit_ranges_to_chunk_budget, summarize_ranges
from .repair_pipeline import MAX_BATCH_CHUNKS, MAX_REPAIR_STATUS_BYTES, RepairPipeline
from .repair_window import RepairLink
from .storage import (
    STATE_DIR,
    ReceiptDigest,
    ReceiverStorage,
    payload_parts,
    unix_socket_path_problem,
)
from .streaming_frontier import PrimaryFrontier
from .types import (
    CHECKSUM_DIGEST_SIZES,
    DEFAULT_SOCKET_TIMEOUT,
    TRANSFER_ID_SIZE,
    ChecksumType,
    ContentKind,
    FrameType,
    MetadataType,
    NodeCapability,
    ReceivedTransferInfo,
    ReceiverConfig,
    RemoteFileInfo,
    RequestField,
    RequestOp,
    ResultCode,
    StatusKind,
    TransferState,
)

LOGGER = logging.getLogger(__name__)
_COMPLETED_HASH_CACHE_MAX_ENTRIES = 4096
_REPAIR_PROGRESS_EARLY_RELEASE_RATIO = 0.75
_MONITOR_IPC_MIN_UPDATE_INTERVAL_S = 0.05
_TERMINAL_TRANSFER_LIMIT = 1024
_ARRIVAL_CANDIDATE_LIMIT = 16
_CANCELLATION_TOMBSTONE_LIMIT = 4096
_JOURNAL_SAVE_COST_MULTIPLE = 20
_BLOCK_REPAIR_LIMIT = 3


@slotted_dataclass
class _TransferStateData:
    manifest: TransferManifest
    part_path: Path
    final_path: Path
    tracker: ChunkTracker
    source_addr: tuple[str, int]
    reply_addr: tuple[str, int] | None = None
    done: bool = False
    finalized: bool = False
    hash_mismatch: bool = False
    highest_chunk_seen: int = -1
    last_chunk_seen: int = -1
    last_arrival_s: float = 0.0
    last_periodic_repair_request_s: float = 0.0
    last_repair_done_s: float = 0.0
    repair_request_in_flight: bool = False
    received_count_at_last_request: int = 0
    requested_chunks_at_last_request: int = 0
    repair_pipeline: RepairPipeline = field(default_factory=RepairPipeline)
    last_activity_s: float = 0.0
    last_peer_activity_s: float = 0.0
    last_activity_wall_s: float = 0.0
    last_data_s: float = 0.0
    mapped_stream: BinaryIO | None = None
    mapped_file: mmap.mmap | None = None
    mmap_dirty: bool = False
    last_mmap_flush_s: float = 0.0
    last_beacon_s: float = 0.0
    last_beacon_rx_s: float = 0.0
    last_sender_peer_age_ms: int = BEACON_PEER_AGE_NEVER
    backfill_chunks: int = 0
    last_monitor_publish_s: float = 0.0
    primary_frontier: PrimaryFrontier | None = None
    repair_suspended: bool = False
    last_matching_control_s: float = 0
    existing_check_pending: bool = False
    # Per-block CRC-32s from the sender's METADATA pages, used only to find the
    # damaged blocks when the whole-file check fails.
    block_chunks: int = 0
    block_crcs: dict[int, bytes] = field(default_factory=dict)
    block_repairs: int = 0
    finalization_retry_after_s: float = 0.0
    cancelled: bool = False
    cancellation_retry_after_s: float = 0.0
    # When this process took the transfer up, and how many chunks it already
    # held then (a transfer restored after a restart), for the monitor's
    # duration and average rate of a finished file.
    started_s: float = 0.0
    received_at_start: int = 0
    # Bounded FEC parity buffer: (block_start, block_k, scheme) -> {parity_index: bytes}.
    fec_blocks: dict[tuple[int, int, int], dict[int, bytes]] = field(default_factory=dict)
    fec_buffered_bytes: int = 0
    fec_recovered_chunks: int = 0


@dataclass
class Arrival:
    """Outcome of the next incoming transfer of a requested path."""

    verified: bool | None = None
    size: int = 0
    withdrawn: bool = False
    identity: tuple[int, ...] | None = None
    digest: ReceiptDigest | None = None
    # A late FETCH_BINDING may identify any publication since this GET began.
    candidates: dict[bytes, _TerminalTransfer] = field(default_factory=dict)
    candidates_lost: bool = False


@slotted_dataclass
class _TerminalTransfer:
    info: ReceivedTransferInfo
    source_host: str
    file_size: int
    chunk_size: int
    total_chunks: int
    last_monitor_publish_s: float = float("-inf")
    # The file arrived and verified but could not be put where its sender asked:
    # the sender is told this, not that all is well.
    refusal: ResultCode | None = None
    identity: tuple[int, ...] | None = None
    digest: ReceiptDigest | None = None


@slotted_dataclass
class _PendingPreMetadata:
    chunks: dict[int, bytes]
    fec: list[FecParity] = field(default_factory=list)
    buffered_bytes: int = 0
    last_update_s: float = 0.0


@slotted_dataclass
class _ChecksumQuery:
    sock: socket.socket
    request: Request
    source_addr: tuple[str, int]


class SpaceSyncReceiver:
    def __init__(
        self,
        bind_host: str,
        bind_port: int,
        config: ReceiverConfig,
        *,
        repair_link: Callable[[], RepairLink] | None = None,
        shared_socket: socket.socket | None = None,
    ) -> None:
        """With ``shared_socket``, a node endpoint owns the bound socket, reads it,
        and passes this receiver its frames through ``handle_datagram``; replies
        leave from that same socket, so the peer sees one port for both ways."""
        self.bind_host = bind_host
        self.bind_port = bind_port
        self.config = config
        self._shared_socket = shared_socket
        self._repair_link_provider = repair_link
        self._repair_link: RepairLink | None = repair_link() if repair_link else None
        self._last_repair_link_poll_s = float("-inf")
        self._storage = ReceiverStorage(config.output_dir)
        self._root_lock: BinaryIO | None = None
        self._rx_sock: socket.socket | None = None
        self.failure: BaseException | None = None
        self.rejected_packets = 0
        self._stop_event = threading.Event()
        self._lock = threading.RLock()
        self._transfers: dict[bytes, _TransferStateData] = {}
        self._repair_peers: dict[str, RepairPipeline] = {}
        self._peer_emission: dict[str, tuple[int, int]] = {}
        self._repair_rotation = 0
        self._return_muted = False
        self._feedback_beacon_interval_s = config.beacon_interval_s
        self._peer_beacon_ready: dict[str, float] = {}
        self._peer_heard_s: dict[str, float] = {}
        # Replaced by the persisted identity when the receiver starts.
        self.node_id = uuid.uuid4().bytes
        # Set by a node endpoint that also sends: what else this node can do,
        # and how many files it is sending, for the beacon.
        self.extra_capabilities = NodeCapability.NONE
        self.sending_transfers: Callable[[], int] = lambda: 0
        # Set by a node endpoint: told of every control frame this receiver sends,
        # so the node's DATA to that peer can yield link capacity to it.
        self.control_sent: Callable[[tuple[str, int], int], None] | None = None
        # Set by a node endpoint that makes requests: whether a listing reply is
        # awaited for a request token, and where to hand it once verified.
        self.reply_expected: Callable[[bytes, int], bool] | None = None
        self.reply_received: Callable[[bytes, int, bytes], None] | None = None
        # Called with each verified file once it is in place in the output directory.
        self.placed: Callable[[TransferManifest, Path], None] | None = None
        self._transfer_ids_by_signature: dict[tuple[int, int, int, bytes, str], bytes] = {}
        self._completed: dict[bytes, _TerminalTransfer] = {}
        # File name -> when its sender last cancelled a transfer of it.
        self._withdrawn_files: dict[str, float] = {}
        self._pending_landings: dict[str, WeakValueDictionary[int, Arrival]] = {}
        self._arrival_watches: WeakValueDictionary[tuple[str, bytes], Arrival] = (
            WeakValueDictionary()
        )
        self._thread: threading.Thread | None = None
        self._maintenance_thread: threading.Thread | None = None
        self._finalize_thread: threading.Thread | None = None
        self._existing_thread: threading.Thread | None = None
        self._existing_queue: queue_mod.Queue[
            tuple[socket.socket, _TransferStateData] | _ChecksumQuery
        ] = queue_mod.Queue(maxsize=128)
        self._finalize_queue: queue_mod.Queue[
            tuple[socket.socket, _TransferStateData, list[tuple[int, int]]]
        ] = queue_mod.Queue()
        self._send_queue: queue_mod.Queue[tuple[bytes, tuple[str, int]]] = queue_mod.Queue(
            maxsize=4096
        )
        self._send_thread: threading.Thread | None = None
        self._started_shared = False
        self._repair_timer_thread: threading.Thread | None = None
        self._tx_sock: socket.socket | None = None
        self._journal_dirty = False
        self._last_journal_flush_s = 0.0
        self._last_journal_save_cost_s = 0.0
        self._completed_hash_cache: dict[Path, tuple[tuple[int, ...], bytes]] = {}
        self._cancelled_prefixes: dict[str, None] = {}
        self._cancelled_ids: dict[bytes, None] = {}
        self._superseded_ids: dict[bytes, None] = {}
        self._pending_pre_metadata: dict[bytes, _PendingPreMetadata] = {}
        self._pending_pre_metadata_total_bytes = 0
        self._fec_total_buffered_bytes = 0
        self.fec_recovered_chunks = 0
        self._monitor_ipc_send_sock: socket.socket | None = None
        self._monitor_ipc_unusable = False
        self._clear_pending = False
        self._clear_generation: str | None = None
        self._clear_physically_completed = False
        self._clear_completed_at_s: float | None = None
        self._clear_boot_id: str | None = None
        self._clear_retry_after_s = 0.0

    @property
    def completed_transfers(self) -> list[ReceivedTransferInfo]:
        with self._lock:
            return [entry.info for entry in self._completed.values()]

    def watch_arrival(self, path: str, token: bytes) -> Arrival:
        watch = Arrival()
        with self._lock:
            self._arrival_watches[path, token] = watch
            watches = self._pending_landings.get(path)
            if watches is None:
                watches = self._pending_landings[path] = WeakValueDictionary()
            watches[id(watch)] = watch
        return watch

    def unwatch_arrival(self, path: str, token: bytes, watch: Arrival) -> None:
        with self._lock:
            if self._arrival_watches.get((path, token)) is watch:
                self._arrival_watches.pop((path, token), None)
            watches = self._pending_landings.get(path)
            if watches is not None:
                watches.pop(id(watch), None)
                if not watches:
                    self._pending_landings.pop(path, None)

    def bind_arrival(self, path: str, transfer_id: bytes, watch: Arrival) -> ResultCode | None:
        """A peer may join a file already in flight under another request token."""
        with self._lock:
            if watch.verified is not None:
                return None
            entry = self._completed.get(transfer_id) or watch.candidates.get(transfer_id)
            if entry is not None and entry.info.file_name == path:
                watch.size = entry.file_size
                watch.identity = entry.identity
                watch.digest = entry.digest
                watch.verified = entry.info.completed
                watch.candidates.clear()
            elif watch.candidates_lost and transfer_id not in self._transfers:
                # More versions crossed this path than the unbound watch could
                # retain. There is no remaining proof of this transfer or an
                # active receiver to finish it. Let the requester retry.
                return ResultCode.SUPERSEDED
            else:
                self._arrival_watches[path, transfer_id] = watch
            return None

    def _matching_watches_locked(self, manifest: TransferManifest) -> list[Arrival]:
        watches = []
        for key in (manifest.transfer_id, manifest.metadata.get(int(MetadataType.IN_REPLY_TO))):
            if key is not None:
                watch = self._arrival_watches.pop((manifest.published_name, key), None)
                if watch is not None:
                    watches.append(watch)
        return watches

    def _remember_terminal_locked(
        self,
        manifest: TransferManifest,
        source_host: str,
        info: ReceivedTransferInfo,
        identity: tuple[int, ...] | None = None,
        digest: ReceiptDigest | None = None,
    ) -> None:
        entry = _TerminalTransfer(
            info,
            source_host,
            manifest.file_size,
            manifest.chunk_size,
            manifest.total_chunks,
            identity=identity,
            digest=digest
            or ((manifest.checksum_type, manifest.sha256) if manifest.sha256 else None),
        )
        self._completed[manifest.transfer_id] = entry
        pending_watches = self._pending_landings.get(info.file_name)
        if pending_watches is not None:
            for pending in list(pending_watches.values()):
                if pending.verified is None:
                    pending.candidates[manifest.transfer_id] = entry
                    if len(pending.candidates) > _ARRIVAL_CANDIDATE_LIMIT:
                        pending.candidates.pop(next(iter(pending.candidates)))
                        pending.candidates_lost = True
            if not pending_watches:
                self._pending_landings.pop(info.file_name, None)
        for watch in self._matching_watches_locked(manifest):
            watch.identity = entry.identity
            watch.digest = entry.digest
            watch.size = manifest.file_size
            watch.verified = info.completed
            watch.candidates.clear()
        if len(self._completed) > _TERMINAL_TRANSFER_LIMIT:
            self._completed.pop(next(iter(self._completed)))

    def set_feedback_enabled(self, enabled: bool) -> None:
        """Apply a local protocol-mode change without reopening the receiver."""
        with self._lock:
            if self.config.enable_feedback == enabled and self._return_muted == (not enabled):
                return
            self.config.enable_feedback = enabled
            self._return_muted = not enabled
            self.config.beacon_interval_s = self._feedback_beacon_interval_s if enabled else 0
            if not enabled:
                for transfer in self._transfers.values():
                    transfer.repair_pipeline.batches.clear()
                    transfer.repair_request_in_flight = False
                while True:
                    try:
                        self._send_queue.get_nowait()
                    except queue_mod.Empty:
                        break
            elif (
                self.running
                and self.config.periodic_repair_request_s > 0
                and (self._repair_timer_thread is None or not self._repair_timer_thread.is_alive())
            ):
                self._repair_timer_thread = threading.Thread(
                    target=lambda: self._supervise(self._run_repair_timer),
                    name="ssync-repair-timer",
                    daemon=True,
                )
                self._repair_timer_thread.start()

    def cancel_transfers(self, file_prefix: str) -> int:
        """Cancel local lab work under a directory, retaining published files.

        Tombstones also reject delayed metadata/DATA so cancellation cannot
        recreate a transfer or consume the peer's repair credit again.
        """
        prefix = "/".join(payload_parts(file_prefix)) + "/"
        with self._lock:
            self._cancelled_prefixes[prefix] = None
            while len(self._cancelled_prefixes) > _CANCELLATION_TOMBSTONE_LIMIT:
                self._cancelled_prefixes.pop(next(iter(self._cancelled_prefixes)))
            cancelled = 0
            for tid, transfer in list(self._transfers.items()):
                if not "/".join(payload_parts(transfer.manifest.file_name)).startswith(prefix):
                    continue
                cancelled += int(not transfer.cancelled)
                self._tombstone_locked(tid, transfer)
            self._mark_journal_dirty_locked()
            self._retry_cancelled_transfers_locked()
            try:
                self._flush_journal_locked(force=True)
            except OSError:
                LOGGER.warning("cancellation journal update will retry", exc_info=True)
            return cancelled

    def withdraw_transfer(self, transfer_id: bytes, source_host: str) -> bool:
        """The sender cancelled this transfer: stop asking for it and drop it."""
        with self._lock:
            transfer = self._transfers.get(transfer_id)
            if transfer is None or transfer.cancelled or transfer.source_addr[0] != source_host:
                return False
            if transfer.finalized and not transfer.repair_suspended:
                return False  # already being verified: let it finish
            for watch in self._matching_watches_locked(transfer.manifest):
                watch.withdrawn = True
            self._tombstone_locked(transfer_id, transfer)
            self._mark_journal_dirty_locked()
            self._retry_cancelled_transfers_locked()
            try:
                self._flush_journal_locked(force=True)
            except OSError:
                LOGGER.warning("cancellation journal update will retry", exc_info=True)
        LOGGER.info(
            "transfer_id=%s file=%s cancelled by the sender",
            transfer_id.hex(),
            transfer.manifest.file_name,
        )
        with self._lock:
            self._withdrawn_files[transfer.manifest.file_name] = time.monotonic()
            while len(self._withdrawn_files) > 256:
                self._withdrawn_files.pop(next(iter(self._withdrawn_files)))
        return True

    def withdrawn_since(self, file_name: str, since_s: float) -> bool:
        """Whether the sender has cancelled a transfer of this file since then,
        so whoever is waiting for it can be told it is not coming."""
        with self._lock:
            return self._withdrawn_files.get(file_name, float("-inf")) >= since_s

    def discard_reply(self, token: bytes) -> int:
        """The request this listing answers is no longer waiting: drop it."""
        key = int(MetadataType.IN_REPLY_TO)
        with self._lock:
            if self._stop_event.is_set():
                return 0  # stopped: what was journalled is dropped at the next start
            abandoned = [
                (tid, transfer)
                for tid, transfer in self._transfers.items()
                if self._reply_destination(transfer.manifest) is not None
                and transfer.manifest.metadata.get(key) == token
            ]
            return sum(self._drop_reply_locked(tid, transfer) for tid, transfer in abandoned)

    def _drop_reply_locked(self, transfer_id: bytes, transfer: _TransferStateData) -> bool:
        """Stop collecting a listing nobody is waiting for, and tell its sender."""
        if transfer.cancelled or (transfer.finalized and not transfer.repair_suspended):
            return False  # already going, or being verified: let that finish
        self._tombstone_locked(transfer_id, transfer)
        self._mark_journal_dirty_locked()
        self._retry_cancelled_transfers_locked()
        sock = self._rx_sock
        if sock is not None and self.config.enable_feedback:
            self._sendto_best_effort(
                sock,
                encode_request_result(transfer_id, ResultCode.NOT_PERMITTED),
                self._effective_reply_addr(transfer),
                reason="reply_abandoned",
            )
        LOGGER.debug("transfer_id=%s listing reply abandoned", transfer_id.hex())
        return True

    def _retry_cancelled_transfers_locked(self) -> None:
        now = time.monotonic()
        pending = [
            (tid, transfer)
            for tid, transfer in self._transfers.items()
            if transfer.cancelled and now >= transfer.cancellation_retry_after_s
        ]
        if not pending:
            return
        try:
            # Commit cancellation before unlinking its only staging copy. A
            # failed cleanup commit can then restart from the pending record.
            self._flush_journal_locked(force=True)
        except OSError:
            for _, transfer in pending:
                transfer.cancellation_retry_after_s = now + 0.5
            LOGGER.warning("cancellation commit will retry before cleanup", exc_info=True)
            return
        for tid, transfer in pending:
            try:
                self._close_transfer_mmap(transfer, flush=False)
                self._storage.unlink(str(transfer.part_path.relative_to(self.config.output_dir)))
            except OSError:
                transfer.cancellation_retry_after_s = now + 0.5
                LOGGER.warning("cancelled transfer cleanup will retry", exc_info=True)
                continue
            self._remove_transfer_locked(tid)
            self._mark_journal_dirty_locked()
            self._publish_transfer_terminal_event(
                transfer_id_hex=tid.hex(),
                state="CANCELLED",
                missing_ranges=[],
                backfill_chunks=transfer.backfill_chunks,
                transfer=transfer,
            )

    def _supersedes_locked(self, holder: _TransferStateData, manifest: TransferManifest) -> bool:
        """Decide whether different content may take a path from a partial transfer."""
        if (
            holder.cancelled
            or holder.finalized
            or holder.done
            or (holder.tracker.is_complete() and not holder.manifest.digest_pending)
        ):
            return False
        key = int(MetadataType.SOURCE_MTIME_NS)
        held, offered = holder.manifest.metadata.get(key), manifest.metadata.get(key)
        if (
            held
            and offered
            and len(held) == 8
            and len(offered) == 8
            and int.from_bytes(offered, "big") > int.from_bytes(held, "big")
        ):
            return True
        if holder.manifest.digest_pending and holder.tracker.is_complete() and offered == held:
            # The previous sender left all chunks but no proof of their
            # contents. A new offer starts with clean coverage.
            return True
        # Without a newer source time, a live transfer keeps its path.
        # Measure inactivity against real peer frames, not internal stale ticks.
        last_seen = (
            min(holder.last_peer_activity_s, holder.last_activity_s)
            if holder.last_peer_activity_s
            else holder.last_activity_s
        )
        idle_s = time.monotonic() - last_seen
        return idle_s >= self.config.transfer_inactivity_timeout_s

    def _refuse_transfer_locked(
        self,
        sock: socket.socket,
        transfer_id: bytes,
        result: ResultCode,
        destination: tuple[str, int],
    ) -> None:
        """Tell a sender why its transfer is not being accepted."""
        self.rejected_packets += int(result != ResultCode.SUPERSEDED)
        LOGGER.debug("transfer_id=%s refused result=%s", transfer_id.hex(), result.name)
        if self.config.enable_feedback:
            self._sendto_best_effort(
                sock,
                encode_request_result(transfer_id, result),
                destination,
                reason="transfer_refused",
            )

    def _supersede_transfer_locked(
        self, sock: socket.socket, tid: bytes, transfer: _TransferStateData
    ) -> None:
        # The tombstone keeps late packets from reviving the replaced version.
        LOGGER.info(
            "transfer_id=%s superseded file=%s received=%d/%d",
            tid.hex(),
            transfer.manifest.file_name,
            transfer.tracker.received_count(),
            transfer.manifest.total_chunks,
        )
        self._tombstone_locked(tid, transfer)
        self._superseded_ids[tid] = None
        while len(self._superseded_ids) > _CANCELLATION_TOMBSTONE_LIMIT:
            self._superseded_ids.pop(next(iter(self._superseded_ids)))
        self._mark_journal_dirty_locked()
        self._retry_cancelled_transfers_locked()
        self._refuse_transfer_locked(
            sock, tid, ResultCode.SUPERSEDED, self._effective_reply_addr(transfer)
        )

    def _tombstone_locked(self, tid: bytes, transfer: _TransferStateData) -> None:
        """Drop a transfer for good: it is finished with, asks for nothing more,
        and late packets under its ID cannot bring it back."""
        transfer.cancelled = True
        self._remember_cancelled_id(tid)
        transfer.finalized = True
        transfer.repair_suspended = True
        transfer.repair_pipeline.batches.clear()

    def _remember_cancelled_id(self, tid: bytes) -> None:
        self._cancelled_ids[tid] = None
        while len(self._cancelled_ids) > _CANCELLATION_TOMBSTONE_LIMIT:
            self._cancelled_ids.pop(next(iter(self._cancelled_ids)))
        self._pop_pre_metadata_buffer_locked(tid)
        self._mark_journal_dirty_locked()

    def start(self) -> None:
        self.config.output_dir.mkdir(parents=True, exist_ok=True)
        if self.running:
            return
        self._stop_event.clear()
        self.failure = None
        try:
            try:
                self._root_lock = self._storage.open(
                    f"{STATE_DIR}/receiver.lock", "xb", internal=True
                )
            except FileExistsError:
                self._root_lock = self._storage.open(
                    f"{STATE_DIR}/receiver.lock", "r+b", internal=True
                )
            fcntl.flock(self._root_lock.fileno(), fcntl.LOCK_EX | fcntl.LOCK_NB)
            if self._shared_socket is not None:
                self._rx_sock = self._shared_socket
            else:
                self._rx_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
                self._rx_sock.bind((self.bind_host, self.bind_port))
            self.bind_port = self._rx_sock.getsockname()[1]
            self.node_id = self._load_node_id()
            self._load_journal()
            ipc_path = self._monitor_ipc_socket_path()
            problem = unix_socket_path_problem(ipc_path) if ipc_path is not None else None
            self._monitor_ipc_unusable = problem is not None
            if problem is not None:
                LOGGER.warning(
                    "a monitor will get no live updates: its %s (%s); use a shorter directory",
                    problem,
                    ipc_path,
                )
        except BaseException:
            if self._rx_sock is not None and self._shared_socket is None:
                self._rx_sock.close()
            self._rx_sock = None
            if self._root_lock is not None:
                self._root_lock.close()
                self._root_lock = None
            raise
        LOGGER.info(
            (
                "receiver start bind=%s:%d feedback=%s periodic=%.3fs "
                "max_repair_chunks=%d cooldown=%.3fs inflight_timeout=%.3fs "
                "inactivity=%.2fs rcvbuf=%d journal_flush=%.3fs "
                "leading_hole(boost=%s threshold=%d span=%d mult=%d cap=%d) "
                "pre_metadata(global=%d per_transfer=%d transfers=%d ttl=%.1fs)"
            ),
            self.bind_host,
            self.bind_port,
            self.config.enable_feedback,
            self.config.periodic_repair_request_s,
            self.config.max_repair_chunks_per_request,
            self.config.repair_request_cooldown_s,
            self.config.repair_request_inflight_timeout_s,
            self.config.transfer_inactivity_timeout_s,
            self.config.socket_rcvbuf_bytes,
            self.config.journal_flush_interval_s,
            self.config.adaptive_leading_hole_boost,
            self.config.leading_hole_start_threshold_chunks,
            self.config.leading_hole_min_span_chunks,
            self.config.leading_hole_boost_multiplier,
            self.config.leading_hole_max_repair_chunks_per_request,
            self.config.pre_metadata_max_pending_bytes,
            self.config.pre_metadata_max_pending_bytes_per_transfer,
            self.config.pre_metadata_max_pending_transfers,
            self.config.pre_metadata_ttl_s,
        )
        if self._shared_socket is None:
            self._thread = threading.Thread(target=lambda: self._supervise(self.run), daemon=True)
        self._existing_thread = threading.Thread(
            target=lambda: self._supervise(self._run_existing_file_worker),
            name="ssync-existing-file-worker",
            daemon=True,
        )
        self._existing_thread.start()
        if self._thread is not None:
            self._thread.start()
        else:
            self._started_shared = True
        self._maintenance_thread = threading.Thread(
            target=lambda: self._supervise(self._run_maintenance_loop),
            daemon=True,
        )
        self._maintenance_thread.start()
        self._finalize_thread = threading.Thread(
            target=lambda: self._supervise(self._run_finalize_worker),
            name="ssync-finalize-worker",
            daemon=True,
        )
        self._finalize_thread.start()
        if self._shared_socket is not None:
            self._tx_sock = self._shared_socket
        else:
            self._tx_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self._tx_sock.setblocking(False)
            mark_packets(self._tx_sock, self.config.dscp)
        self._send_thread = threading.Thread(
            target=lambda: self._supervise(self._run_send_worker),
            name="ssync-send-worker",
            daemon=True,
        )
        self._send_thread.start()
        if self.config.enable_feedback and self.config.periodic_repair_request_s > 0:
            self._repair_timer_thread = threading.Thread(
                target=lambda: self._supervise(self._run_repair_timer),
                name="ssync-repair-timer",
                daemon=True,
            )
            self._repair_timer_thread.start()

    def _load_node_id(self) -> bytes:
        """A node keeps its identity across restarts, in its private state."""
        relative = f"{STATE_DIR}/node-id"
        try:
            with self._storage.open(relative, internal=True) as stream:
                stored = stream.read(TRANSFER_ID_SIZE + 1)
            if len(stored) == TRANSFER_ID_SIZE:
                return stored
        except FileNotFoundError:
            pass
        node_id = uuid.uuid4().bytes
        with self._storage.open(relative, "wb", internal=True) as stream:
            stream.write(node_id)
        return node_id

    def transfer_progress(
        self,
        file_name: str,
        *,
        token: bytes | None = None,
        transfer_id: bytes | None = None,
    ) -> tuple[int, int] | None:
        """Bytes held and file size for a file still arriving, if there is one."""
        with self._lock:
            if transfer_id is not None:
                transfer = self._transfers.get(transfer_id)
                if transfer is not None and transfer.manifest.published_name == file_name:
                    held = transfer.tracker.received_count() * transfer.manifest.chunk_size
                    return min(held, transfer.manifest.file_size), transfer.manifest.file_size
                return None
            if token is not None:
                prefix = f"ssync-fetch-{token.hex()}/"
                for transfer in self._transfers.values():
                    manifest = transfer.manifest
                    if manifest.published_name == file_name and (
                        manifest.metadata.get(int(MetadataType.IN_REPLY_TO)) == token
                        or manifest.file_name.startswith(prefix)
                    ):
                        held = transfer.tracker.received_count() * manifest.chunk_size
                        return min(held, manifest.file_size), manifest.file_size
                return None
            for transfer in self._transfers.values():
                manifest = transfer.manifest
                if manifest.published_name == file_name:
                    held = transfer.tracker.received_count() * manifest.chunk_size
                    return min(held, manifest.file_size), manifest.file_size
        return None

    def active_transfer_count(self) -> int:
        with self._lock:
            return sum(not t.finalized for t in self._transfers.values())

    @property
    def running(self) -> bool:
        if self._shared_socket is not None:
            return self._started_shared and not self._stop_event.is_set()
        return self._thread is not None and self._thread.is_alive()

    def handle_datagram(self, raw: bytes, source_addr: tuple[str, int]) -> None:
        """Apply one datagram read by the node endpoint that owns the socket."""
        sock = self._rx_sock
        if sock is None or self._stop_event.is_set():
            return
        try:
            frame = decode_frame(raw)
        except ValueError:
            return
        if frame.frame_type is None:
            return
        try:
            self._handle_frame(sock, frame.frame_type, frame.payload, source_addr)
        except (ValueError, OSError, OverflowError):
            self.rejected_packets += 1
            LOGGER.debug("datagram rejected", exc_info=True)

    def idle(self) -> None:
        """Called by the endpoint when no datagram arrived for a short while."""
        sock = self._rx_sock
        if sock is None or self._stop_event.is_set():
            return
        try:
            self._tick_periodic_repairs(sock)
        except OSError:
            LOGGER.warning("receiver I/O maintenance will retry", exc_info=True)

    def _supervise(self, worker: Callable[[], None]) -> None:
        try:
            worker()
        except Exception as exc:
            self.failure = exc
            LOGGER.exception("receiver worker failed")
            self._stop_event.set()

    def stop(self) -> None:
        self._stop_event.set()
        if self._thread:
            self._thread.join()
        if self._maintenance_thread:
            self._maintenance_thread.join()
        if self._existing_thread:
            self._existing_thread.join()
        if self._finalize_thread:
            self._finalize_thread.join()
        if self._repair_timer_thread:
            self._repair_timer_thread.join(timeout=2.0)
        if self._send_thread:
            self._send_thread.join(timeout=2.0)
        if self._tx_sock is not None and self._shared_socket is None:
            try:
                self._tx_sock.close()
            except OSError:
                pass
        self._tx_sock = None
        try:
            with self._lock:
                for transfer in self._transfers.values():
                    self._close_transfer_mmap(transfer, flush=not transfer.cancelled)
                self._flush_journal_locked(force=True)
        finally:
            if self._root_lock is not None:
                self._root_lock.close()
                self._root_lock = None
        if self._monitor_ipc_send_sock is not None:
            try:
                self._monitor_ipc_send_sock.close()
            except OSError:
                pass
            self._monitor_ipc_send_sock = None
        if self._rx_sock is not None and self._shared_socket is None:
            self._rx_sock.close()
        self._rx_sock = None
        if self._root_lock is not None:
            self._root_lock.close()
            self._root_lock = None
        self._started_shared = False
        LOGGER.info("receiver stopped bind=%s:%d", self.bind_host, self.bind_port)

    def run(self) -> None:
        self.config.output_dir.mkdir(parents=True, exist_ok=True)
        assert self._rx_sock is not None
        with self._rx_sock as sock:
            if self.config.socket_rcvbuf_bytes > 0:
                sock.setsockopt(
                    socket.SOL_SOCKET,
                    socket.SO_RCVBUF,
                    self.config.socket_rcvbuf_bytes,
                )
            sock.settimeout(DEFAULT_SOCKET_TIMEOUT)
            if self.config.socket_rcvbuf_bytes > 0:
                effective = int(sock.getsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF))
                LOGGER.info("receiver effective SO_RCVBUF=%d", effective)
                if effective < self.config.socket_rcvbuf_bytes:
                    LOGGER.warning(
                        "requested SO_RCVBUF=%d but effective=%d (kernel cap); "
                        "increase net.core.rmem_max/rmem_default",
                        self.config.socket_rcvbuf_bytes,
                        effective,
                    )
            while not self._stop_event.is_set():
                try:
                    raw, source_addr = sock.recvfrom(65535)
                except SOCKET_TIMEOUT:
                    try:
                        self._tick_periodic_repairs(sock)
                    except OSError:
                        LOGGER.warning("receiver I/O maintenance will retry", exc_info=True)
                    continue
                try:
                    frame = decode_frame(raw)
                except ValueError:
                    continue
                if frame.frame_type is None:
                    continue
                try:
                    self._handle_frame(sock, frame.frame_type, frame.payload, source_addr)
                except (ValueError, OSError, OverflowError):
                    self.rejected_packets += 1
                    LOGGER.debug("rejected packet or per-transfer I/O failure", exc_info=True)

    def _run_maintenance_loop(self) -> None:
        io_retry_after_s = 0.0
        while not self._stop_event.is_set():
            time.sleep(0.05)
            self._maybe_handle_clear_request()
            with self._lock:
                self._retry_cancelled_transfers_locked()
                active_transfers = list(self._transfers.values())
                self._evict_expired_pre_metadata_locked()
                self._expire_incomplete_locked()
                if time.monotonic() >= io_retry_after_s:
                    try:
                        self._flush_journal_locked(force=False)
                        for transfer in active_transfers:
                            self._flush_transfer_mmap(transfer, force=False)
                    except OSError:
                        io_retry_after_s = time.monotonic() + 0.5
                        LOGGER.warning("receiver journal/flush will retry", exc_info=True)
            # A full transfer must retry publication even when continuous DATA
            # traffic prevents recvfrom() from timing out.
            if self._rx_sock is not None:
                for transfer in active_transfers:
                    if (
                        not transfer.finalized
                        and transfer.tracker.is_complete()
                        and time.monotonic() >= transfer.finalization_retry_after_s
                    ):
                        self._queue_finalization(self._rx_sock, transfer, [])

    def _expire_incomplete_locked(self) -> None:
        for transfer_id, transfer in list(self._transfers.items()):
            if (
                not transfer.finalized
                and time.time() - transfer.last_activity_wall_s > self.config.incomplete_retention_s
                and (not transfer.tracker.is_complete() or transfer.manifest.digest_pending)
            ):
                self._close_transfer_mmap(transfer)
                self._storage.unlink(str(transfer.part_path.relative_to(self.config.output_dir)))
                self._remove_transfer_locked(transfer_id)
                self._mark_journal_dirty_locked()

    def _handle_frame(
        self,
        sock: socket.socket,
        frame_type: FrameType,
        payload: bytes,
        source_addr: tuple[str, int],
    ) -> None:
        if frame_type == FrameType.REQUEST:
            self._handle_request(sock, payload, source_addr)
            return
        if frame_type == FrameType.METADATA:
            try:
                manifest = decode_manifest(payload)
            except ValueError:
                return
            try:
                self._prepare_transfer(sock, manifest, source_addr)
            except (OSError, ValueError, OverflowError):
                self.rejected_packets += 1
                LOGGER.debug("metadata rejected", exc_info=True)
            return
        if frame_type == FrameType.DATA:
            try:
                chunk = decode_data_chunk(payload)
            except ValueError:
                return
            self._accept_data(
                sock,
                chunk.transfer_id,
                chunk.chunk_index,
                chunk.payload,
                source_addr=source_addr,
            )
            return
        if frame_type == FrameType.FEC:
            try:
                parity = decode_fec_parity(payload)
            except ValueError:
                self.rejected_packets += 1
                return
            self._accept_fec(sock, parity, source_addr=source_addr)
            return
        if frame_type == FrameType.BEACON:
            try:
                beacon = decode_beacon(payload)
            except ValueError:
                return
            if beacon.node_id == self.node_id:
                return  # our own beacon reflected back
            self._heard_peer(source_addr, beacon)
            return

    def _heard_peer(self, source_addr: tuple[str, int], beacon: NodeBeacon) -> None:
        """A node beacon keeps every unfinished transfer from that host alive."""
        now = time.monotonic()
        with self._lock:
            self.note_beacon("rx", now)
            self._peer_heard_s[source_addr[0]] = now
            for transfer in self._transfers.values():
                if transfer.finalized or transfer.source_addr[0] != source_addr[0]:
                    continue
                transfer.repair_suspended = False
                transfer.last_activity_s = now
                transfer.last_activity_wall_s = time.time()
                transfer.last_beacon_rx_s = now
                transfer.last_sender_peer_age_ms = beacon.peer_age_ms
                self._mark_journal_dirty_locked()
                self._publish_beacon_event_locked(transfer, direction="rx", timestamp_s=now)

    def node_beacon(self, peer_host: str, now: float) -> bytes:
        """This node's beacon as addressed to one peer host."""
        capabilities = NodeCapability.RECEIVES | self.extra_capabilities
        if self.config.enable_feedback:
            capabilities |= NodeCapability.FEEDBACK
        return encode_beacon(
            NodeBeacon(
                self.node_id,
                int(capabilities),
                peer_age_ms(self._peer_heard_s.get(peer_host, 0.0), now),
                self.sending_transfers(),
            )
        )

    def _handle_request(
        self, sock: socket.socket, payload: bytes, source_addr: tuple[str, int]
    ) -> None:
        try:
            request = decode_request(payload)
        except ValueError:
            self.rejected_packets += 1
            return
        if request.op == RequestOp.FILE_INFO:
            self._answer_file_info(sock, request, source_addr)
            return
        # Every request gets a definite answer, including ones not served here.
        self._send_request_result(sock, request, ResultCode.NOT_SUPPORTED, source_addr)

    def _send_request_result(
        self,
        sock: socket.socket,
        request: Request,
        result: ResultCode,
        destination: tuple[str, int],
    ) -> None:
        self._sendto_best_effort(
            sock,
            encode_request_result(request.token, result),
            destination,
            reason="request_result",
        )

    def _prepare_transfer(
        self, sock: socket.socket, manifest: TransferManifest, source_addr: tuple[str, int]
    ) -> None:
        with self._lock:
            if manifest.transfer_id in self._cancelled_ids:
                if manifest.transfer_id in self._superseded_ids:
                    # A late repeat from the replaced sender, which may have missed the notice.
                    self._refuse_transfer_locked(
                        sock,
                        manifest.transfer_id,
                        ResultCode.SUPERSEDED,
                        self._reply_addr_for(manifest, source_addr),
                    )
                elif self._reply_destination(manifest) is not None:
                    # A listing given up on here. Its sender may have missed the
                    # notice and still be offering it: say again that it can stop.
                    self._refuse_transfer_locked(
                        sock,
                        manifest.transfer_id,
                        ResultCode.NOT_PERMITTED,
                        self._reply_addr_for(manifest, source_addr),
                    )
                else:
                    # A file dropped here for good. A sender still offering it
                    # under this ID is told so, and ends; ignored in silence it
                    # would go on sending into nothing.
                    self._refuse_transfer_locked(
                        sock,
                        manifest.transfer_id,
                        ResultCode.NOT_PERMITTED,
                        self._reply_addr_for(manifest, source_addr),
                    )
                return
            existing = self._transfers.get(manifest.transfer_id)
            if existing is not None and self._manifest_signature(
                existing.manifest
            ) != self._manifest_signature(manifest):
                if not self._fill_digest_locked(existing, manifest):
                    return
            self._prepare_transfer_locked(sock, manifest, source_addr)
            current = self._transfers.get(manifest.transfer_id)
            if current is not None:
                self._merge_block_crcs_locked(current, manifest)

    @staticmethod
    def _merge_block_crcs_locked(transfer: _TransferStateData, manifest: TransferManifest) -> None:
        raw_chunks = manifest.metadata.get(int(MetadataType.BLOCK_CHUNKS), b"")
        page = manifest.metadata.get(int(MetadataType.BLOCK_CRCS), b"")
        if len(raw_chunks) != 4 or len(page) < 8 or (len(page) - 4) % 4:
            return
        block_chunks = int.from_bytes(raw_chunks, "big")
        total = transfer.manifest.total_chunks
        if not 0 < block_chunks < total:
            return
        blocks = -(-total // block_chunks)
        if blocks > 65536:
            return
        if block_chunks != transfer.block_chunks:
            transfer.block_chunks, transfer.block_crcs = block_chunks, {}
        first = int.from_bytes(page[:4], "big")
        crcs = [page[i : i + 4] for i in range(4, len(page), 4)]
        if first + len(crcs) > blocks:
            return
        for offset, crc in enumerate(crcs):
            transfer.block_crcs[first + offset] = crc

    def _fill_digest_locked(self, transfer: _TransferStateData, manifest: TransferManifest) -> bool:
        """Take the digest a sender has finished computing; nothing else may change."""
        held = transfer.manifest
        if not held.digest_pending or manifest.digest_pending:
            return False
        if (
            held.file_name,
            held.file_size,
            held.chunk_size,
            held.checksum_type,
        ) != (manifest.file_name, manifest.file_size, manifest.chunk_size, manifest.checksum_type):
            return False
        old_signature = self._manifest_signature(held)
        if self._transfer_ids_by_signature.get(old_signature) == held.transfer_id:
            del self._transfer_ids_by_signature[old_signature]
        held.sha256 = manifest.sha256
        self._transfer_ids_by_signature[self._manifest_signature(held)] = held.transfer_id
        self._mark_journal_dirty_locked()
        LOGGER.debug("transfer_id=%s digest received", held.transfer_id.hex())
        return True

    @staticmethod
    def _content_kind(manifest: TransferManifest) -> int:
        raw = manifest.metadata.get(int(MetadataType.CONTENT_KIND), b"")
        return raw[0] if raw else int(ContentKind.FILE)

    @staticmethod
    def _reply_destination(manifest: TransferManifest) -> str | None:
        """Listings answer a request and are kept privately, never published."""
        if SpaceSyncReceiver._content_kind(manifest) == ContentKind.FILE:
            return None
        return f"{STATE_DIR}/replies/{manifest.transfer_id.hex()}"

    def _prepare_transfer_locked(
        self,
        sock: socket.socket,
        manifest: TransferManifest,
        source_addr: tuple[str, int],
    ) -> None:
        reply_addr = self._reply_addr_for(manifest, source_addr)
        final_path = self._safe_destination_path(manifest.file_name)
        if final_path is None or (
            manifest.published_name != manifest.file_name
            and self._safe_destination_path(manifest.published_name) is None
        ):
            self._refuse_transfer_locked(
                sock, manifest.transfer_id, ResultCode.NOT_PERMITTED, reply_addr
            )
            return
        if not self._admit_manifest(manifest):
            self._refuse_transfer_locked(
                sock, manifest.transfer_id, ResultCode.TOO_LARGE, reply_addr
            )
            return
        reply_destination = self._reply_destination(manifest)
        if reply_destination is not None:
            token = manifest.metadata.get(int(MetadataType.IN_REPLY_TO), b"")
            # One already delivered is answered below like any finished transfer.
            if manifest.transfer_id not in self._completed and not (
                self.reply_expected is not None
                and len(token) == TRANSFER_ID_SIZE
                and self.reply_expected(token, self._content_kind(manifest))
            ):
                # Nobody here asked for this listing, or whoever did has given up.
                held = self._transfers.get(manifest.transfer_id)
                if held is not None:
                    self._drop_reply_locked(manifest.transfer_id, held)
                self._refuse_transfer_locked(
                    sock, manifest.transfer_id, ResultCode.NOT_PERMITTED, reply_addr
                )
                return
            final_path = self.config.output_dir / reply_destination
        if self._cancelled_prefixes and any(
            ("/".join(payload_parts(manifest.file_name))).startswith(prefix)
            for prefix in self._cancelled_prefixes
        ):
            self._remember_cancelled_id(manifest.transfer_id)
            return
        # Terminal IDs are tombstones: delayed EOF metadata or DATA for an
        # older file must not recreate it after a newer same-path publication.
        completed = self._completed.get(manifest.transfer_id)
        if completed is not None:
            terminal = completed.info
            if completed.refusal is not None:
                if self.config.enable_feedback:
                    self._sendto_best_effort(
                        sock,
                        encode_request_result(manifest.transfer_id, completed.refusal),
                        self._reply_addr_for(manifest, source_addr),
                        reason="terminal_metadata_retry",
                    )
            elif self.config.enable_feedback and terminal.file_name == manifest.published_name:
                self._sendto_best_effort(
                    sock,
                    encode_status(
                        TransferStatus(
                            transfer_id=manifest.transfer_id,
                            kind=StatusKind.TRANSFER,
                            state=TransferState.COMPLETE
                            if terminal.completed
                            else TransferState.HASH_MISMATCH,
                            missing_ranges=[],
                        )
                    ),
                    self._reply_addr_for(manifest, source_addr),
                    reason="terminal_metadata_retry",
                )
            return
        if (
            reply_destination is None
            and manifest.file_name == manifest.published_name
            and int(MetadataType.DESTINATION) not in manifest.metadata
            and manifest.transfer_id not in self._transfers
            and self._is_matching_completed_file(
                final_path, manifest, allow_hash=self._existing_thread is None
            )
        ):
            # This acknowledgement is terminal even when no DATA was needed.
            with self._lock:
                self._remember_terminal_locked(
                    manifest,
                    source_addr[0],
                    ReceivedTransferInfo(
                        transfer_id_hex=manifest.transfer_id.hex(),
                        file_name=manifest.file_name,
                        completed=True,
                    ),
                    self._completed_hash_cache[final_path][0][1:],
                )
            if self.config.enable_feedback:
                self._sendto_best_effort(
                    sock,
                    encode_status(
                        TransferStatus(
                            transfer_id=manifest.transfer_id,
                            kind=StatusKind.TRANSFER,
                            state=TransferState.COMPLETE,
                            missing_ranges=[],
                        )
                    ),
                    self._reply_addr_for(manifest, source_addr),
                    reason="short_circuit_status_complete",
                )
            LOGGER.debug(
                "transfer_id=%s short_circuit_existing_complete_file=%s",
                manifest.transfer_id.hex(),
                final_path,
            )
            return
        part_path = self.config.output_dir / STATE_DIR / f".{manifest.transfer_id.hex()}.part"
        buffered_chunks: list[tuple[int, bytes]] = []
        transfer_to_finalize: _TransferStateData | None = None
        with self._lock:
            existing = self._transfers.get(manifest.transfer_id)
            if existing is not None:
                if self._manifest_signature(existing.manifest) != self._manifest_signature(
                    manifest
                ):
                    # Collision policy: ignore conflicting manifest for same transfer ID.
                    return
                existing.source_addr = source_addr
                self._update_primary_frontier(existing, manifest)
                existing.last_peer_activity_s = time.monotonic()
                existing.reply_addr = self._reply_addr_for(manifest, source_addr)
                self._maybe_advertise_receiver_state(sock, existing)
                self._publish_transfer_update_locked(existing, force=True)
                self._queue_existing_file_check(sock, existing)
                return
            resumed = self._find_transfer_by_manifest_locked(manifest)
            if resumed is not None:
                previous_transfer_id, transfer = resumed
                if transfer.finalized:
                    return
                if previous_transfer_id != manifest.transfer_id:
                    self._remove_transfer_locked(previous_transfer_id)
                    self._superseded_ids[previous_transfer_id] = None
                    if len(self._superseded_ids) > _TERMINAL_TRANSFER_LIMIT:
                        self._superseded_ids.pop(next(iter(self._superseded_ids)))
                    transfer.manifest = manifest
                    transfer.repair_pipeline = RepairPipeline()
                    transfer.primary_frontier = None
                    self._transfers[manifest.transfer_id] = transfer
                    self._transfer_ids_by_signature[self._manifest_signature(transfer.manifest)] = (
                        manifest.transfer_id
                    )
                    self._mark_journal_dirty_locked()
                    LOGGER.debug(
                        ("transfer_id=%s resumed_from_transfer_id=%s file=%s received=%d/%d"),
                        manifest.transfer_id.hex(),
                        previous_transfer_id.hex(),
                        manifest.file_name,
                        transfer.tracker.received_count(),
                        manifest.total_chunks,
                    )
                transfer.source_addr = source_addr
                transfer.last_peer_activity_s = time.monotonic()
                self._update_primary_frontier(transfer, manifest)
                transfer.reply_addr = self._reply_addr_for(manifest, source_addr)
                self._maybe_advertise_receiver_state(sock, transfer)
                self._publish_transfer_update_locked(transfer, force=True)
                self._queue_existing_file_check(sock, transfer)
                buffered_chunks, buffered_fec = self._pop_pre_metadata_buffer_locked(
                    manifest.transfer_id
                )
                for index, data in buffered_chunks:
                    self._accept_data(sock, manifest.transfer_id, index, data, source_addr)
                for parity in buffered_fec:
                    self._accept_fec(sock, parity, source_addr)
                return
            holder = next(
                ((tid, t) for tid, t in self._transfers.items() if t.final_path == final_path),
                None,
            )
            if holder is not None:
                if not self._supersedes_locked(holder[1], manifest):
                    # Another transfer owns the path for now; the sender may keep trying.
                    self._refuse_transfer_locked(
                        sock, manifest.transfer_id, ResultCode.BUSY, reply_addr
                    )
                    return
                self._supersede_transfer_locked(sock, *holder)
                if any(t.final_path == final_path for t in self._transfers.values()):
                    # Staging cleanup is still pending; a metadata retry is admitted later.
                    return
            if (
                len(self._transfers) >= self.config.max_active_transfers
                or sum(t.manifest.file_size for t in self._transfers.values()) + manifest.file_size
                > self.config.max_active_allocation_bytes
            ):
                self._refuse_transfer_locked(
                    sock, manifest.transfer_id, ResultCode.BUSY, reply_addr
                )
                return
            relative_part = str(part_path.relative_to(self.config.output_dir))
            # Orphaned staging files are never trusted as received data.
            try:
                stream = self._storage.open(relative_part, "xb", internal=True)
            except FileExistsError:
                stream = self._storage.open(relative_part, "r+b", internal=True)
            with stream:
                stream.truncate(manifest.file_size)
            reply = self._reply_addr_for(manifest, source_addr)
            now_created = time.monotonic()
            self._transfers[manifest.transfer_id] = _TransferStateData(
                manifest=manifest,
                part_path=part_path,
                final_path=final_path,
                tracker=ChunkTracker(total_chunks=manifest.total_chunks),
                source_addr=source_addr,
                reply_addr=reply,
                last_activity_s=now_created,
                last_peer_activity_s=now_created,
                last_activity_wall_s=time.time(),
                started_s=now_created,
            )
            self._transfer_ids_by_signature[self._manifest_signature(manifest)] = (
                manifest.transfer_id
            )
            self._update_primary_frontier(self._transfers[manifest.transfer_id], manifest)
            self._ensure_mapped_file_locked(self._transfers[manifest.transfer_id])
            buffered_chunks, buffered_fec = self._pop_pre_metadata_buffer_locked(
                manifest.transfer_id
            )
            if manifest.total_chunks == 0:
                transfer_to_finalize = self._transfers[manifest.transfer_id]
            self._mark_journal_dirty_locked()
            self._publish_transfer_update_locked(
                self._transfers[manifest.transfer_id],
                force=True,
            )
            self._queue_existing_file_check(sock, self._transfers[manifest.transfer_id])
        LOGGER.debug(
            "transfer prepared transfer_id=%s file=%s chunks=%d source=%s:%d",
            manifest.transfer_id.hex(),
            manifest.file_name,
            manifest.total_chunks,
            source_addr[0],
            source_addr[1],
        )
        if transfer_to_finalize is not None:
            # Empty files have no DATA frames and should complete as soon as
            # metadata is accepted instead of waiting for inactivity timeout.
            self._queue_finalization(sock, transfer_to_finalize, [])
            return
        if buffered_chunks or buffered_fec:
            LOGGER.debug(
                "transfer_id=%s replaying_pre_metadata chunks=%d fec=%d",
                manifest.transfer_id.hex(),
                len(buffered_chunks),
                len(buffered_fec),
            )
            for chunk_index, payload in buffered_chunks:
                self._accept_data(
                    sock,
                    manifest.transfer_id,
                    chunk_index,
                    payload,
                    source_addr=source_addr,
                )
            for parity in buffered_fec:
                self._accept_fec(sock, parity, source_addr=source_addr)
            with self._lock:
                current = self._transfers.get(manifest.transfer_id)
                if current is not None:
                    self._maybe_advertise_receiver_state(sock, current)

    def _answer_file_info(
        self,
        sock: socket.socket,
        request: Request,
        source_addr: tuple[str, int],
        *,
        defer_checksum: bool = True,
    ) -> None:
        path_raw = request.fields.get(int(RequestField.PATH))
        try:
            remote_path = path_raw.decode("utf-8") if path_raw else ""
        except UnicodeDecodeError:
            remote_path = ""
        if not remote_path:
            self._send_request_result(sock, request, ResultCode.BAD_REQUEST, source_addr)
            return
        flag = request.fields.get(int(RequestField.INCLUDE_CHECKSUM), b"")
        include_checksum = bool(flag and flag[0])
        if include_checksum and defer_checksum and self._existing_thread is not None:
            # Hashing is slow; it runs on the worker so DATA keeps flowing.
            try:
                self._existing_queue.put_nowait(_ChecksumQuery(sock, request, source_addr))
            except queue_mod.Full:
                self.rejected_packets += 1
                self._send_request_result(sock, request, ResultCode.BUSY, source_addr)
            return
        info = self._query_local_file(remote_path=remote_path, include_checksum=include_checksum)
        self._sendto_best_effort(
            sock,
            encode_status(
                TransferStatus(
                    transfer_id=request.token,
                    kind=StatusKind.FILE_INFO_RESPONSE,
                    state=TransferState.COMPLETE if info.exists else TransferState.INCOMPLETE,
                    missing_ranges=[],
                    file_info=info,
                )
            ),
            source_addr,
            reason="status_file_info_response",
        )

    def _maybe_advertise_receiver_state(
        self,
        sock: socket.socket,
        transfer: _TransferStateData,
    ) -> None:
        if not self.config.enable_feedback:
            return
        if transfer.primary_frontier is None and transfer.tracker.received_count() <= 0:
            return
        now = time.monotonic()
        if (
            self.config.repair_pipeline_batches > 1 or transfer.primary_frontier is not None
        ) and not transfer.tracker.is_complete():
            # Metadata retries share the same window; an untracked status here
            # would re-request batches already in flight and bypass packet bounds.
            self._send_pipelined_repairs(sock, transfer, now)
            return
        if (
            transfer.last_data_s > 0
            and now - transfer.last_data_s < self.config.forward_stream_quiet_s
            and transfer.tracker.received_count() < transfer.manifest.total_chunks
        ):
            return
        missing_ranges = transfer.tracker.missing_ranges()
        requestable_ranges = self._limit_missing_ranges(missing_ranges)
        state = (
            TransferState.COMPLETE
            if transfer.done and not missing_ranges
            else TransferState.INCOMPLETE
        )
        self._sendto_best_effort(
            sock,
            encode_status(
                TransferStatus(
                    transfer_id=transfer.manifest.transfer_id,
                    kind=StatusKind.TRANSFER,
                    state=state,
                    missing_ranges=requestable_ranges,
                )
            ),
            self._effective_reply_addr(transfer),
            reason="advertise_receiver_state",
        )
        LOGGER.debug(
            "transfer_id=%s advertised_receiver_state missing=%s",
            transfer.manifest.transfer_id.hex(),
            summarize_ranges(requestable_ranges),
        )

    def _find_transfer_by_manifest_locked(
        self,
        manifest: TransferManifest,
    ) -> tuple[bytes, _TransferStateData] | None:
        signature = self._manifest_signature(manifest)
        transfer_id = self._transfer_ids_by_signature.get(signature)
        if transfer_id is None:
            return None
        transfer = self._transfers.get(transfer_id)
        if transfer is None:
            self._transfer_ids_by_signature.pop(signature, None)
            return None
        return transfer_id, transfer

    @staticmethod
    def _file_identity(info: os.stat_result) -> tuple[int, ...]:
        return (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)

    def _is_matching_completed_file(
        self, final_path: Path, manifest: TransferManifest, *, allow_hash: bool = True
    ) -> bool:
        try:
            relative = str(final_path.relative_to(self.config.output_dir))
            with self._storage.open(relative) as stream:
                before = os.fstat(stream.fileno())
                if before.st_size != manifest.file_size:
                    return False
                identity = (int(manifest.checksum_type), *self._file_identity(before))
                if manifest.checksum_type == ChecksumType.NONE or manifest.digest_pending:
                    return False  # nothing (yet) to compare the existing bytes with
                with self._lock:
                    cached = self._completed_hash_cache.get(final_path)
                    if cached is not None and cached[0] == identity:
                        return cached[1] == manifest.sha256
                if not allow_hash:
                    return False
                digest = self._hash_stream(stream, manifest.checksum_type)
                if identity[1:] != self._file_identity(os.fstat(stream.fileno())):
                    return False
                # The opened descriptor may outlive a clear or replacement.
                with self._lock, self._storage.open(relative) as current:
                    if identity[1:] != self._file_identity(os.fstat(current.fileno())):
                        return False
                    self._completed_hash_cache[final_path] = (identity, digest)
                    self._trim_completed_hash_cache()
                return digest == manifest.sha256
        except (OSError, ValueError):
            with self._lock:
                self._completed_hash_cache.pop(final_path, None)
            return False

    def _queue_existing_file_check(self, sock: socket.socket, transfer: _TransferStateData) -> None:
        if (
            self._existing_thread is None
            or transfer.existing_check_pending
            or transfer.manifest.file_name != transfer.manifest.published_name
            or transfer.finalized
            or int(MetadataType.DESTINATION) in transfer.manifest.metadata
        ):
            return
        try:
            relative = str(transfer.final_path.relative_to(self.config.output_dir))
            with self._storage.open(relative) as stream:
                info = os.fstat(stream.fileno())
            if info.st_size != transfer.manifest.file_size:
                return
            cached = self._completed_hash_cache.get(transfer.final_path)
            if cached is not None and cached[0] == (
                int(transfer.manifest.checksum_type),
                *self._file_identity(info),
            ):
                return
            self._existing_queue.put_nowait((sock, transfer))
            transfer.existing_check_pending = True
        except (OSError, ValueError, queue_mod.Full):
            return

    def _run_existing_file_worker(self) -> None:
        while not self._stop_event.is_set():
            try:
                job = self._existing_queue.get(timeout=0.1)
            except queue_mod.Empty:
                continue
            if isinstance(job, _ChecksumQuery):
                try:
                    self._answer_file_info(
                        job.sock, job.request, job.source_addr, defer_checksum=False
                    )
                except (OSError, ValueError, OverflowError):
                    self.rejected_packets += 1
                    LOGGER.debug("file-info query failed", exc_info=True)
                continue
            sock, transfer = job
            try:
                with self._lock:
                    if self._transfers.get(transfer.manifest.transfer_id) is not transfer:
                        continue
                matches = self._is_matching_completed_file(transfer.final_path, transfer.manifest)
                with self._lock:
                    if (
                        not matches
                        or self._transfers.get(transfer.manifest.transfer_id) is not transfer
                        or transfer.finalized
                        or not self._is_matching_completed_file(
                            transfer.final_path, transfer.manifest, allow_hash=False
                        )
                    ):
                        continue
                    transfer.finalized = True
                    try:
                        self._close_transfer_mmap(transfer)
                        self._finalize_transfer_impl(sock, transfer, [], verified_existing=True)
                    except (OSError, ValueError):
                        transfer.finalized = False
                        transfer.done = False
                        self._mark_journal_dirty_locked()
                        LOGGER.warning(
                            "existing-file completion failed; retaining transfer", exc_info=True
                        )
            finally:
                with self._lock:
                    transfer.existing_check_pending = False

    def _safe_destination_path(self, file_name: str) -> Path | None:
        try:
            parts = payload_parts(file_name)
            # Validate existing parents; all actual operations repeat no-follow traversal.
            try:
                with self._storage.parent(file_name):
                    pass
            except FileNotFoundError:
                pass
            return self.config.output_dir.joinpath(*parts)
        except (OSError, ValueError):
            return None

    def _admit_manifest(self, manifest: TransferManifest) -> bool:
        return (
            0 <= manifest.file_size <= self.config.max_file_size_bytes
            and 1 <= manifest.chunk_size <= 65475
            and len(manifest.sha256) in {0, CHECKSUM_DIGEST_SIZES[manifest.checksum_type]}
            and len(manifest.transfer_id) == TRANSFER_ID_SIZE
            and manifest.total_chunks
            == (manifest.file_size + manifest.chunk_size - 1) // manifest.chunk_size
        )

    @staticmethod
    def _reply_addr_for(
        manifest: TransferManifest,
        source_addr: tuple[str, int],
    ) -> tuple[str, int]:
        raw = manifest.metadata.get(int(MetadataType.REPLY_PORT))
        if raw is not None and len(raw) == 2:
            port = int.from_bytes(raw, "big")
            if port > 0:
                return (source_addr[0], port)
        return source_addr

    @staticmethod
    def _effective_reply_addr(transfer: _TransferStateData) -> tuple[str, int]:
        return transfer.reply_addr or transfer.source_addr

    def _accept_data(
        self,
        sock: socket.socket,
        transfer_id: bytes,
        chunk_index: int,
        payload: bytes,
        source_addr: tuple[str, int] | None = None,
    ) -> None:
        finalize_transfer: _TransferStateData | None = None
        finalize_missing_ranges: list[tuple[int, int]] | None = None
        with self._lock:
            if transfer_id in self._cancelled_ids:
                return
            transfer = self._transfers.get(transfer_id)
            if transfer is None:
                completed = self._completed.get(transfer_id)
                if completed is not None:
                    self._publish_completed_arrival(
                        completed, chunk_index, len(payload), source_addr
                    )
                    return
                self._buffer_pre_metadata_chunk_locked(transfer_id, chunk_index, payload)
                return
            if transfer.done or transfer.finalized:
                return
            if source_addr is not None and source_addr[0] != transfer.source_addr[0]:
                return
            if not 0 <= chunk_index < transfer.manifest.total_chunks:
                return
            chunk_start = chunk_index * transfer.manifest.chunk_size
            expected = min(transfer.manifest.chunk_size, transfer.manifest.file_size - chunk_start)
            if len(payload) != expected:
                self.rejected_packets += 1
                return
            now_data = time.monotonic()
            transfer.last_chunk_seen = chunk_index
            transfer.last_arrival_s = now_data
            if transfer.tracker.contains(chunk_index):
                self._mark_journal_dirty_locked()
                self._publish_transfer_update_locked(transfer, force=False)
                return  # first valid chunk wins; duplicate bytes cannot overwrite it
            self._write_chunk_locked(transfer, chunk_index, payload)
            changed = transfer.tracker.add(chunk_index)
            if changed and chunk_index < transfer.highest_chunk_seen:
                transfer.backfill_chunks += 1
            if changed and chunk_index > transfer.highest_chunk_seen:
                transfer.repair_pipeline.window.forward_data(len(payload), now_data)
            if (
                changed
                and (
                    self.config.repair_pipeline_batches > 1 or transfer.primary_frontier is not None
                )
                and transfer.repair_pipeline.batches
            ):
                transfer.repair_pipeline.received(
                    chunk_index, now_data, self._repair_response_timeout(transfer)
                )
            transfer.repair_suspended = False
            transfer.last_activity_s = now_data
            transfer.last_peer_activity_s = now_data
            transfer.last_activity_wall_s = time.time()
            transfer.last_data_s = now_data
            if chunk_index > transfer.highest_chunk_seen:
                transfer.highest_chunk_seen = chunk_index
            if changed and transfer.fec_blocks:
                for block_key in list(transfer.fec_blocks):
                    bstart, bk, _ = block_key
                    if bstart <= chunk_index < bstart + bk:
                        self._try_decode_fec_block_locked(transfer, block_key, now_data)
            # Keep receiver->sender beacons alive even under sustained inbound
            # traffic; relying only on timeout ticks can starve beacon sends.
            self._maybe_send_beacon(sock, transfer)
            if chunk_index > 0 and chunk_index % 4096 == 0:
                LOGGER.debug(
                    "transfer_id=%s receiver_chunk_progress=%d/%d",
                    transfer_id.hex(),
                    chunk_index + 1,
                    transfer.manifest.total_chunks,
                )
            if transfer.manifest.total_chunks > 0 and (
                transfer.tracker.received_count() >= transfer.manifest.total_chunks
            ):
                self._clear_transfer_fec_locked(transfer)
                finalize_transfer = transfer
                finalize_missing_ranges = []
            if changed:
                self._mark_journal_dirty_locked()
                self._publish_transfer_update_locked(transfer, force=False)
        if finalize_transfer is not None and finalize_missing_ranges is not None:
            self._queue_finalization(sock, finalize_transfer, finalize_missing_ranges)

    def _write_chunk_locked(
        self,
        transfer: _TransferStateData,
        chunk_index: int,
        payload: bytes,
    ) -> None:
        chunk_start = chunk_index * transfer.manifest.chunk_size
        if transfer.mapped_file is not None:
            transfer.mapped_file[chunk_start : chunk_start + len(payload)] = payload
            transfer.mmap_dirty = True
            return
        with self._storage.open(
            str(transfer.part_path.relative_to(self.config.output_dir)),
            "r+b",
            internal=True,
        ) as stream:
            stream.seek(chunk_start)
            stream.write(payload)

    def _read_chunk_locked(self, transfer: _TransferStateData, chunk_index: int) -> bytes:
        chunk_start = chunk_index * transfer.manifest.chunk_size
        expected = min(transfer.manifest.chunk_size, transfer.manifest.file_size - chunk_start)
        if transfer.mapped_file is not None:
            return bytes(transfer.mapped_file[chunk_start : chunk_start + expected])
        with self._storage.open(
            str(transfer.part_path.relative_to(self.config.output_dir)),
            "rb",
            internal=True,
        ) as stream:
            stream.seek(chunk_start)
            return stream.read(expected)

    def _drop_fec_block_locked(
        self, transfer: _TransferStateData, block_key: tuple[int, int, int]
    ) -> None:
        removed = transfer.fec_blocks.pop(block_key, None)
        if not removed:
            return
        freed = sum(len(data) for data in removed.values())
        transfer.fec_buffered_bytes = max(0, transfer.fec_buffered_bytes - freed)
        self._fec_total_buffered_bytes = max(0, self._fec_total_buffered_bytes - freed)

    def _clear_transfer_fec_locked(self, transfer: _TransferStateData) -> None:
        if transfer.fec_buffered_bytes > 0:
            self._fec_total_buffered_bytes = max(
                0, self._fec_total_buffered_bytes - transfer.fec_buffered_bytes
            )
            transfer.fec_buffered_bytes = 0
        transfer.fec_blocks.clear()

    def _try_decode_fec_block_locked(
        self,
        transfer: _TransferStateData,
        block_key: tuple[int, int, int],
        now_s: float,
    ) -> int:
        parities = transfer.fec_blocks.get(block_key)
        if not parities:
            return 0
        block_start, block_k, scheme_raw = block_key
        missing_offsets = [
            off for off in range(block_k) if not transfer.tracker.contains(block_start + off)
        ]
        if not missing_offsets:
            self._drop_fec_block_locked(transfer, block_key)
            return 0
        if len(parities) < len(missing_offsets):
            return 0
        chunk_size = transfer.manifest.chunk_size
        received_data = {
            off: self._read_chunk_locked(transfer, block_start + off)
            for off in range(block_k)
            if transfer.tracker.contains(block_start + off)
        }
        try:
            recovered = decode_block(
                FecScheme(scheme_raw), block_k, chunk_size, received_data, parities
            )
        except ValueError:
            self._drop_fec_block_locked(transfer, block_key)
            return 0
        if not recovered:
            return 0
        recovered_count = 0
        for off, padded in recovered.items():
            idx = block_start + off
            chunk_start = idx * chunk_size
            expected = min(chunk_size, transfer.manifest.file_size - chunk_start)
            chunk_bytes = padded[:expected]
            self._write_chunk_locked(transfer, idx, chunk_bytes)
            if transfer.tracker.add(idx):
                recovered_count += 1
                transfer.fec_recovered_chunks += 1
                self.fec_recovered_chunks += 1
                if idx < transfer.highest_chunk_seen:
                    transfer.backfill_chunks += 1
                if (
                    self.config.repair_pipeline_batches > 1
                    or transfer.primary_frontier is not None
                ) and transfer.repair_pipeline.batches:
                    transfer.repair_pipeline.received(
                        idx, now_s, self._repair_response_timeout(transfer)
                    )
                if idx > transfer.highest_chunk_seen:
                    transfer.highest_chunk_seen = idx
        self._drop_fec_block_locked(transfer, block_key)
        return recovered_count

    def _accept_fec(
        self,
        sock: socket.socket,
        parity: FecParity,
        source_addr: tuple[str, int] | None = None,
    ) -> None:
        finalize_transfer: _TransferStateData | None = None
        finalize_missing_ranges: list[tuple[int, int]] | None = None
        with self._lock:
            transfer_id = parity.transfer_id
            if transfer_id in self._cancelled_ids:
                return
            transfer = self._transfers.get(transfer_id)
            if transfer is None:
                if transfer_id in self._completed:
                    return
                self._buffer_pre_metadata_fec_locked(parity)
                return
            if transfer.done or transfer.finalized:
                return
            if source_addr is not None and source_addr[0] != transfer.source_addr[0]:
                return
            total_chunks = transfer.manifest.total_chunks
            if (
                parity.block_start_chunk < 0
                or parity.block_start_chunk + parity.block_k > total_chunks
                or len(parity.payload) != transfer.manifest.chunk_size
            ):
                self.rejected_packets += 1
                return
            now_fec = time.monotonic()
            transfer.repair_suspended = False
            transfer.last_activity_s = now_fec
            transfer.last_peer_activity_s = now_fec
            transfer.last_activity_wall_s = time.time()
            transfer.last_data_s = now_fec
            transfer.last_arrival_s = now_fec
            self._maybe_send_beacon(sock, transfer)

            block_key = (parity.block_start_chunk, parity.block_k, int(parity.scheme))
            has_missing = any(
                not transfer.tracker.contains(parity.block_start_chunk + off)
                for off in range(parity.block_k)
            )
            if not has_missing:
                self._drop_fec_block_locked(transfer, block_key)
                return

            per_transfer_cap = self.config.fec_max_pending_bytes_per_transfer
            global_cap = self.config.fec_max_pending_bytes
            if per_transfer_cap <= 0 or global_cap <= 0 or len(parity.payload) > per_transfer_cap:
                return
            block_map = transfer.fec_blocks.get(block_key)
            if block_map is not None and parity.parity_index in block_map:
                return
            # Evict oldest buffered blocks in this transfer if over per-transfer cap.
            while (
                transfer.fec_buffered_bytes + len(parity.payload) > per_transfer_cap
                and transfer.fec_blocks
            ):
                oldest_key = next(iter(transfer.fec_blocks))
                if oldest_key == block_key and len(transfer.fec_blocks) == 1:
                    return
                if oldest_key == block_key:
                    oldest_key = next(k for k in transfer.fec_blocks if k != block_key)
                self._drop_fec_block_locked(transfer, oldest_key)
            if transfer.fec_buffered_bytes + len(parity.payload) > per_transfer_cap:
                return
            # Evict oldest buffered block across transfers if over global cap.
            while (
                self._fec_total_buffered_bytes + len(parity.payload) > global_cap
            ):
                evicted = False
                for other in self._transfers.values():
                    for candidate_key in list(other.fec_blocks):
                        if other is transfer and candidate_key == block_key:
                            continue
                        self._drop_fec_block_locked(other, candidate_key)
                        evicted = True
                        break
                    if evicted:
                        break
                if not evicted:
                    return
            if block_map is None:
                block_map = {}
                transfer.fec_blocks[block_key] = block_map
            block_map[parity.parity_index] = parity.payload
            transfer.fec_buffered_bytes += len(parity.payload)
            self._fec_total_buffered_bytes += len(parity.payload)

            recovered = self._try_decode_fec_block_locked(transfer, block_key, now_fec)
            if recovered:
                if transfer.manifest.total_chunks > 0 and (
                    transfer.tracker.received_count() >= transfer.manifest.total_chunks
                ):
                    self._clear_transfer_fec_locked(transfer)
                    finalize_transfer = transfer
                    finalize_missing_ranges = []
                self._mark_journal_dirty_locked()
                self._publish_transfer_update_locked(transfer, force=False)
        if finalize_transfer is not None and finalize_missing_ranges is not None:
            self._queue_finalization(sock, finalize_transfer, finalize_missing_ranges)

    def _send_repair_request(
        self,
        sock: socket.socket | None,
        transfer: _TransferStateData,
        missing_ranges: list[tuple[int, int]],
        *,
        periodic: bool,
    ) -> None:
        if not self.config.enable_feedback:
            return
        now = time.monotonic()
        limited_missing_ranges = self._limit_missing_ranges_for_transfer(
            transfer,
            missing_ranges,
        )
        requested_chunks = sum(end - start for start, end in limited_missing_ranges)
        if requested_chunks <= 0:
            return
        self._sendto_best_effort(
            sock,
            encode_status(
                TransferStatus(
                    transfer_id=transfer.manifest.transfer_id,
                    kind=StatusKind.TRANSFER,
                    state=TransferState.INCOMPLETE,
                    missing_ranges=limited_missing_ranges,
                )
            ),
            self._effective_reply_addr(transfer),
            reason="repair_status_incomplete",
        )
        transfer_id_hex = transfer.manifest.transfer_id.hex()
        transfer.repair_request_in_flight = True
        transfer.received_count_at_last_request = transfer.tracker.received_count()
        transfer.requested_chunks_at_last_request = requested_chunks
        LOGGER.debug(
            ("transfer_id=%s sent_%s_repair_request missing=%s requested_received=%d/%d"),
            transfer_id_hex,
            "periodic" if periodic else "on_demand",
            summarize_ranges(missing_ranges),
            transfer.received_count_at_last_request,
            transfer.manifest.total_chunks,
        )
        transfer.last_periodic_repair_request_s = now

    def _can_send_repair_request(
        self,
        transfer: _TransferStateData,
        now: float,
    ) -> bool:
        if transfer.repair_request_in_flight:
            received_since_request = (
                transfer.tracker.received_count() - transfer.received_count_at_last_request
            )
            if (
                transfer.requested_chunks_at_last_request > 0
                and received_since_request >= transfer.requested_chunks_at_last_request
            ):
                transfer.repair_request_in_flight = False
                # Allow immediate follow-on request after an in-flight batch is fulfilled.
                transfer.last_periodic_repair_request_s = 0.0
                LOGGER.debug(
                    "transfer_id=%s repair_request_inflight_satisfied received=%d requested=%d",
                    transfer.manifest.transfer_id.hex(),
                    received_since_request,
                    transfer.requested_chunks_at_last_request,
                )
                return True
            elapsed_s = now - transfer.last_periodic_repair_request_s
            if (
                transfer.requested_chunks_at_last_request > 0
                and received_since_request > 0
                and elapsed_s >= self.config.periodic_repair_request_s
                and (
                    received_since_request / float(transfer.requested_chunks_at_last_request)
                    >= _REPAIR_PROGRESS_EARLY_RELEASE_RATIO
                )
            ):
                transfer.repair_request_in_flight = False
                transfer.last_periodic_repair_request_s = 0.0
                LOGGER.debug(
                    (
                        "transfer_id=%s repair_request_inflight_progress_release "
                        "received=%d requested=%d elapsed=%.3fs"
                    ),
                    transfer.manifest.transfer_id.hex(),
                    received_since_request,
                    transfer.requested_chunks_at_last_request,
                    elapsed_s,
                )
                return True
            if (
                now - transfer.last_periodic_repair_request_s
                < self.config.repair_request_inflight_timeout_s
            ):
                return False
            transfer.repair_request_in_flight = False
            LOGGER.debug(
                "transfer_id=%s repair_request_inflight_timeout resending",
                transfer.manifest.transfer_id.hex(),
            )
            return True
        return True

    def _maybe_send_periodic_repair_request(
        self,
        sock: socket.socket | None,
        transfer: _TransferStateData,
    ) -> None:
        if not self.config.enable_feedback:
            return
        if self.config.periodic_repair_request_s <= 0:
            return
        now = time.monotonic()
        if (
            transfer.primary_frontier is None
            and transfer.highest_chunk_seen + 1 < self.config.periodic_repair_min_seen_chunks
        ):
            activity = transfer.last_data_s or transfer.last_activity_s
            if (
                self.config.repair_pipeline_batches == 1
                or now - activity < self.config.forward_stream_quiet_s
            ):
                return
        if self.config.repair_pipeline_batches > 1 or transfer.primary_frontier is not None:
            self._send_pipelined_repairs(sock, transfer, now)
            return
        if not self._can_send_repair_request(transfer, now):
            return
        if (
            transfer.last_periodic_repair_request_s > 0
            and now - transfer.last_periodic_repair_request_s
            < self.config.periodic_repair_request_s
        ):
            return
        missing_ranges = transfer.tracker.missing_ranges()
        if not missing_ranges:
            return
        self._send_repair_request(sock, transfer, missing_ranges, periodic=True)

    def _update_primary_frontier(
        self, transfer: _TransferStateData, manifest: TransferManifest
    ) -> None:
        raw = manifest.metadata.get(int(MetadataType.PRIMARY_FRONTIER))
        if not self.config.streaming_repairs or raw is None or len(raw) != 4:
            return
        cursor = int.from_bytes(raw, "big")
        if cursor > manifest.total_chunks:
            return
        if transfer.primary_frontier is None:
            transfer.primary_frontier = PrimaryFrontier()
        transfer.repair_suspended = False
        now = time.monotonic()
        transfer.last_activity_s = now
        transfer.last_activity_wall_s = time.time()
        transfer.primary_frontier.advertised = max(transfer.primary_frontier.advertised, cursor)
        transfer.primary_frontier.sample(transfer.highest_chunk_seen + 1, now)
        peer = self._repair_peers.setdefault(transfer.source_addr[0], RepairPipeline())
        transfer.repair_pipeline.window = peer.window
        transfer.repair_pipeline.feedback_queue = peer

    def _send_pipelined_repairs(
        self, sock: socket.socket | None, transfer: _TransferStateData, now: float
    ) -> None:
        if transfer.repair_suspended:
            return
        batches = self._select_repair_window(transfer)
        activity = transfer.last_data_s or transfer.last_activity_s
        resumed = transfer.last_data_s <= 0 and transfer.tracker.received_count() > 0
        quiet = resumed or now - activity >= self.config.forward_stream_quiet_s
        forward_end_seen = transfer.highest_chunk_seen + 1 >= transfer.manifest.total_chunks
        streaming = transfer.primary_frontier is not None
        if (
            not streaming
            and not quiet
            and not forward_end_seen
            and not transfer.repair_pipeline.batches
        ):
            return
        # During an active forward stream, only ask for holes behind its
        # frontier. After a quiet period, include a lost final DATA chunk too.
        frontier = (
            transfer.manifest.total_chunks
            if quiet or forward_end_seen
            else transfer.highest_chunk_seen + 1
        )
        credit = None
        budget = self.config.repair_pipeline_batches
        if transfer.primary_frontier is not None:
            frontier = transfer.primary_frontier.sample(transfer.highest_chunk_seen + 1, now)
            peers = [
                t
                for t in self._transfers.values()
                if not t.done and not t.finalized and t.source_addr[0] == transfer.source_addr[0]
            ]
            credit = max(
                0,
                batches
                * min(
                    MAX_BATCH_CHUNKS, self.config.max_repair_chunks_per_request or MAX_BATCH_CHUNKS
                )
                - sum(t.repair_pipeline.pending_count for t in peers),
            )
            tick = int(now / 0.05)
            prior_tick, used = self._peer_emission.get(transfer.source_addr[0], (tick, 0))
            budget = max(0, 8 - (used if tick == prior_tick else 0))
        batch_chunks = self.config.max_repair_chunks_per_request or MAX_BATCH_CHUNKS
        # One window of new requests can only use the lowest holes: enough to
        # fill every batch, skip chunks already requested, and size one more.
        window_chunks = (batches + 1) * max(1, min(batch_chunks, MAX_BATCH_CHUNKS))
        requests = transfer.repair_pipeline.requests(
            transfer.tracker.missing_prefix(
                frontier, window_chunks + transfer.repair_pipeline.pending_count
            ),
            frontier,
            now=now,
            max_batches=batches,
            batch_chunks=batch_chunks,
            retry_timeout=self._repair_response_timeout(transfer),
            request_budget=budget,
            new_credit=credit,
            return_bps=self._repair_link.return_bps if self._repair_link else 0,
            feedback_delay_s=self._repair_link.round_trip_s if self._repair_link else 0,
        )
        for ranges in requests:
            self._sendto_best_effort(
                sock,
                encode_status(
                    TransferStatus(
                        transfer_id=transfer.manifest.transfer_id,
                        kind=StatusKind.TRANSFER,
                        state=TransferState.INCOMPLETE,
                        missing_ranges=ranges,
                    )
                ),
                self._effective_reply_addr(transfer),
                reason="repair_status_incomplete",
            )
        if requests:
            if streaming:
                tick = int(now / 0.05)
                prior_tick, used = self._peer_emission.get(transfer.source_addr[0], (tick, 0))
                self._peer_emission[transfer.source_addr[0]] = (
                    tick,
                    (used if tick == prior_tick else 0) + len(requests),
                )
                transfer.last_matching_control_s = now
            transfer.last_periodic_repair_request_s = now
            LOGGER.debug(
                "transfer_id=%s repair_pipeline requests=%d batches=%d pending=%d max_bytes=%d",
                transfer.manifest.transfer_id.hex(),
                len(requests),
                len(transfer.repair_pipeline.batches),
                transfer.repair_pipeline.pending_count,
                MAX_REPAIR_STATUS_BYTES,
            )

    def _select_repair_window(self, transfer: _TransferStateData) -> int:
        batch_chunks = min(
            MAX_BATCH_CHUNKS,
            self.config.max_repair_chunks_per_request or MAX_BATCH_CHUNKS,
        )
        window = transfer.repair_pipeline.window
        previous = (window.selected_batches, window.selected_chunks, window.selected_rtt_s)
        batches = window.select(
            chunk_size=transfer.manifest.chunk_size,
            batch_chunks=batch_chunks,
            fallback_batches=self.config.repair_pipeline_batches,
            max_batches=self.config.repair_pipeline_max_batches,
            adaptive=self.config.adaptive_repair_window,
            link=self._repair_link,
        )
        if previous != (window.selected_batches, window.selected_chunks, window.selected_rtt_s):
            LOGGER.info(
                "transfer_id=%s repair_window mode=%s batches=%d chunks=%d "
                "rate_bps=%.0f rtt_s=%.3f",
                transfer.manifest.transfer_id.hex(),
                "auto" if self.config.adaptive_repair_window else "fixed",
                batches,
                window.selected_chunks,
                window.selected_rate_bps,
                window.selected_rtt_s,
            )
            self._publish_transfer_update_locked(transfer, force=True)
        return batches

    def _repair_response_timeout(self, transfer: _TransferStateData) -> float:
        return transfer.repair_pipeline.window.retry_timeout(
            fallback_s=self.config.repair_request_inflight_timeout_s,
            chunk_size=transfer.manifest.chunk_size,
            adaptive=self.config.adaptive_repair_timeout,
        )

    def _refresh_repair_link(self, now: float) -> None:
        if self._repair_link_provider is not None and now - self._last_repair_link_poll_s >= 0.1:
            self._last_repair_link_poll_s = now
            try:
                self._repair_link = self._repair_link_provider()
            except (OSError, ValueError):
                pass  # Preserve the last acknowledged link settings during updates.

    def _tick_periodic_repairs(self, sock: socket.socket) -> None:
        with self._lock:
            active_transfers = list(self._transfers.values())
        for transfer in active_transfers:
            with self._lock:
                if transfer.done or transfer.finalized:
                    continue
                self._maybe_send_beacon(sock, transfer)
                if self.config.enable_feedback and self.config.periodic_repair_request_s > 0:
                    self._maybe_send_periodic_repair_request(sock, transfer)
                self._flush_transfer_mmap(transfer, force=False)
            self._maybe_finalize_stale_transfer(sock, transfer)

    def _maybe_send_beacon(self, sock: socket.socket | None, transfer: _TransferStateData) -> None:
        if self.config.beacon_interval_s <= 0:
            return
        now = time.monotonic()
        beacon_interval = self.config.beacon_interval_s
        if transfer.primary_frontier is not None:
            active_stream = (
                transfer.primary_frontier.advertised < transfer.manifest.total_chunks
                or (transfer.last_data_s > 0 and now - transfer.last_data_s < 1)
            )
            beacon_interval = max(beacon_interval, 2.0 if active_stream else 20.0)
        if now - max(transfer.last_beacon_s, transfer.last_matching_control_s) < beacon_interval:
            return
        if transfer.last_beacon_s > 0 and now - transfer.last_beacon_s < beacon_interval:
            return
        if transfer.primary_frontier is not None:
            peer = transfer.source_addr[0]
            if now < self._peer_beacon_ready.get(peer, 0):
                return
            self._peer_beacon_ready[peer] = now + 0.25
        sent = self._sendto_best_effort(
            sock,
            self.node_beacon(transfer.source_addr[0], now),
            self._effective_reply_addr(transfer),
            reason="receiver_beacon",
        )
        if sent:
            transfer.last_beacon_s = now
            self._mark_journal_dirty_locked()
            self._publish_beacon_event_locked(
                transfer,
                direction="tx",
                timestamp_s=now,
            )

    def _ensure_mapped_file_locked(self, transfer: _TransferStateData) -> None:
        if transfer.mapped_file is not None:
            return
        if transfer.manifest.file_size <= 0:
            return
        stream: BinaryIO | None = None
        try:
            stream = self._storage.open(
                str(transfer.part_path.relative_to(self.config.output_dir)), "r+b", internal=True
            )
            transfer.mapped_file = mmap.mmap(stream.fileno(), transfer.manifest.file_size)
            transfer.mapped_stream = stream
            transfer.last_mmap_flush_s = time.monotonic()
            LOGGER.debug(
                "transfer_id=%s mmap_enabled size=%d",
                transfer.manifest.transfer_id.hex(),
                transfer.manifest.file_size,
            )
        except OSError:
            LOGGER.warning(
                "transfer_id=%s failed to create mmap; falling back to direct writes",
                transfer.manifest.transfer_id.hex(),
            )
            if stream is not None:
                stream.close()

    def _flush_transfer_mmap(self, transfer: _TransferStateData, *, force: bool) -> None:
        if transfer.mapped_file is None or not transfer.mmap_dirty:
            return
        now = time.monotonic()
        if (
            not force
            and self.config.journal_flush_interval_s > 0
            and now - transfer.last_mmap_flush_s < self.config.journal_flush_interval_s
        ):
            return
        transfer.mapped_file.flush()
        transfer.mmap_dirty = False
        transfer.last_mmap_flush_s = now

    def _close_transfer_mmap(self, transfer: _TransferStateData, *, flush: bool = True) -> None:
        if flush:
            self._flush_transfer_mmap(transfer, force=True)
        if transfer.mapped_file is not None:
            transfer.mapped_file.close()
            transfer.mapped_file = None
        if transfer.mapped_stream is not None:
            transfer.mapped_stream.close()
            transfer.mapped_stream = None

    def _limit_missing_ranges(self, missing_ranges: list[tuple[int, int]]) -> list[tuple[int, int]]:
        limit = self.config.max_repair_chunks_per_request
        if limit <= 0:
            return missing_ranges
        return limit_ranges_to_chunk_budget(missing_ranges, limit)

    def _effective_repair_chunk_budget(
        self,
        transfer: _TransferStateData,
        missing_ranges: list[tuple[int, int]],
    ) -> int:
        base_budget = self.config.max_repair_chunks_per_request
        if base_budget <= 0:
            return 0
        if not self.config.adaptive_leading_hole_boost:
            return base_budget
        if not self._is_leading_hole_heavy(transfer, missing_ranges):
            return base_budget
        multiplier = max(1, self.config.leading_hole_boost_multiplier)
        boosted_budget = base_budget * multiplier
        if self.config.leading_hole_max_repair_chunks_per_request > 0:
            boosted_budget = min(
                boosted_budget,
                self.config.leading_hole_max_repair_chunks_per_request,
            )
        return max(base_budget, boosted_budget)

    def _is_leading_hole_heavy(
        self,
        transfer: _TransferStateData,
        missing_ranges: list[tuple[int, int]],
    ) -> bool:
        if not missing_ranges:
            return False
        first_start, first_end = missing_ranges[0]
        if first_start > self.config.leading_hole_start_threshold_chunks:
            return False
        span = max(0, first_end - first_start)
        if span < self.config.leading_hole_min_span_chunks:
            return False
        if transfer.highest_chunk_seen + 1 <= first_start:
            return False
        return True

    def _limit_missing_ranges_for_transfer(
        self,
        transfer: _TransferStateData,
        missing_ranges: list[tuple[int, int]],
    ) -> list[tuple[int, int]]:
        if not missing_ranges:
            return []
        budget = self._effective_repair_chunk_budget(transfer, missing_ranges)
        if budget <= 0:
            return missing_ranges
        if self._is_leading_hole_heavy(transfer, missing_ranges):
            start, end = missing_ranges[0]
            return [(start, min(end, start + budget))]
        return limit_ranges_to_chunk_budget(missing_ranges, budget)

    def _maybe_finalize_stale_transfer(
        self,
        sock: socket.socket,
        transfer: _TransferStateData,
    ) -> None:
        with self._lock:
            if transfer.finalized:
                return
            incomplete = not transfer.tracker.is_complete()
            if self.config.transfer_inactivity_timeout_s <= 0 and incomplete:
                return
            inactivity_s = time.monotonic() - transfer.last_activity_s
            if inactivity_s < self.config.transfer_inactivity_timeout_s and incomplete:
                return
            missing_ranges = transfer.tracker.missing_ranges()
            transfer_id_hex = transfer.manifest.transfer_id.hex()
            if incomplete:
                if transfer.primary_frontier is not None:
                    transfer.repair_pipeline.batches.clear()
                    transfer.repair_suspended = True
                # Keep stale incomplete transfers resumable and visible in the
                # active journal instead of finalizing/removing them.
                transfer.last_activity_s = time.monotonic()
                transfer.repair_request_in_flight = False
                transfer.requested_chunks_at_last_request = 0
                self._mark_journal_dirty_locked()
                LOGGER.warning(
                    (
                        "transfer stale transfer_id=%s inactivity=%.2fs "
                        "retaining incomplete transfer for resume missing=%s"
                    ),
                    transfer_id_hex,
                    inactivity_s,
                    summarize_ranges(missing_ranges),
                )
                return
        LOGGER.warning(
            "transfer stale transfer_id=%s inactivity=%.2fs finalizing missing=%s",
            transfer_id_hex,
            inactivity_s,
            summarize_ranges(missing_ranges),
        )
        self._queue_finalization(sock, transfer, missing_ranges)

    def _run_finalize_worker(self) -> None:
        while not self._stop_event.is_set():
            try:
                sock, transfer, missing_ranges = self._finalize_queue.get(timeout=0.5)
            except queue_mod.Empty:
                continue
            self._finish_safely(sock, transfer, missing_ranges)

    def _queue_finalization(
        self,
        sock: socket.socket,
        transfer: _TransferStateData,
        missing_ranges: list[tuple[int, int]],
    ) -> None:
        with self._lock:
            if (
                self._transfers.get(transfer.manifest.transfer_id) is not transfer
                or transfer.finalized
                or transfer.cancelled
            ):
                return
            if transfer.manifest.digest_pending and not missing_ranges:
                # Every chunk is here but the sender is still hashing; its final
                # METADATA brings the digest and maintenance finalizes then.
                return
            transfer.finalized = True
            try:
                self._close_transfer_mmap(transfer)
                self._mark_journal_dirty_locked()
                self._flush_journal_locked(force=True)
            except (OSError, ValueError):
                transfer.finalized = False
                transfer.finalization_retry_after_s = time.monotonic() + 0.5
                self._mark_journal_dirty_locked()
                LOGGER.warning("finalization preparation failed; retaining transfer", exc_info=True)
                return
        if self._finalize_thread is not None and self._finalize_thread.is_alive():
            self._finalize_queue.put((sock, transfer, missing_ranges))
        else:
            self._finish_safely(sock, transfer, missing_ranges)

    def _finish_safely(
        self,
        sock: socket.socket,
        transfer: _TransferStateData,
        missing_ranges: list[tuple[int, int]],
    ) -> None:
        try:
            self._finalize_transfer_impl(sock, transfer, missing_ranges)
        except (OSError, ValueError):
            with self._lock:
                if self._transfers.get(transfer.manifest.transfer_id) is not transfer:
                    return
                if transfer.cancelled:
                    return
                # Preserve the full journal record for a subsequent retry/restart.
                transfer.finalized = False
                transfer.done = False
                transfer.last_activity_s = time.monotonic()
                transfer.finalization_retry_after_s = time.monotonic() + 0.5
                self._mark_journal_dirty_locked()
                LOGGER.warning("publication failed; retaining resumable transfer", exc_info=True)

    def _finalize_transfer_impl(
        self,
        sock: socket.socket,
        transfer: _TransferStateData,
        missing_ranges: list[tuple[int, int]],
        *,
        verified_existing: bool = False,
    ) -> None:
        with self._lock:
            if (
                self._transfers.get(transfer.manifest.transfer_id) is not transfer
                or not transfer.finalized
                or transfer.cancelled
            ):
                return
            manifest = transfer.manifest
            transfer_id = manifest.transfer_id
            part_path = transfer.part_path
            expected_sha256 = manifest.sha256
            needs_local_digest = manifest.checksum_type == ChecksumType.NONE and (
                int(MetadataType.IN_REPLY_TO) in manifest.metadata
                or bool(self._pending_landings.get(manifest.published_name))
            )
        # A clear can unlink staging while hashing its open descriptor. Recheck
        # ownership below before any publication, journal commit or terminal event.
        actual_hash = (
            expected_sha256
            if verified_existing or missing_ranges
            else self._stream_file_digest(part_path, manifest.checksum_type)
        )
        receipt_digest = None
        if needs_local_digest and not missing_ranges:
            # The peer requested checksum-free transport. Keep a local proof of
            # the staged bytes for GET before they become publicly writable.
            receipt_digest = (
                ChecksumType.SHA256,
                self._stream_file_digest(part_path, ChecksumType.SHA256),
            )
        if (
            not missing_ranges
            and not verified_existing
            and actual_hash != expected_sha256
            and self._reopen_damaged_blocks(transfer, part_path)
        ):
            return
        with self._lock:
            if (
                self._transfers.get(transfer_id) is not transfer
                or not transfer.finalized
                or transfer.cancelled
            ):
                return
            state = self._publish_verified_file(
                transfer, missing_ranges, actual_hash, verified_existing=verified_existing
            )
            identity = None
            if (
                state == TransferState.COMPLETE
                and self._reply_destination(manifest) is None
                and int(MetadataType.DESTINATION) not in manifest.metadata
            ):
                if verified_existing:
                    identity = self._completed_hash_cache[transfer.final_path][0][1:]
                else:
                    # The private staging link still names the inode we verified,
                    # even if another publisher has already replaced the inbox path.
                    rel = str(transfer.part_path.relative_to(self.config.output_dir))
                    with self._storage.open(rel, internal=True) as published:
                        identity = self._file_identity(os.fstat(published.fileno()))
        refusal = None
        if (
            state == TransferState.COMPLETE
            and int(MetadataType.DESTINATION) in manifest.metadata
            and self.placed is None
        ):
            refusal = ResultCode.NOT_PERMITTED
        elif state == TransferState.COMPLETE and self.placed is not None:
            try:
                self.placed(
                    manifest,
                    self.config.output_dir / manifest.published_name
                    if manifest.file_name != manifest.published_name
                    else transfer.final_path,
                )
            except Exception:
                LOGGER.exception("could not place %s", transfer.final_path)
                refusal = ResultCode.NOT_PERMITTED
        with self._lock:
            if self._transfers.get(transfer_id) is not transfer or transfer.cancelled:
                return
            self._record_outcome(
                transfer,
                state,
                missing_ranges,
                verified_existing,
                refusal,
                identity,
                receipt_digest,
            )
            source_addr = self._effective_reply_addr(transfer)
        if self.config.enable_feedback:
            answer = (
                encode_request_result(transfer_id, refusal)
                if refusal is not None
                else encode_status(
                    TransferStatus(
                        transfer_id=transfer_id,
                        kind=StatusKind.TRANSFER,
                        state=state,
                        missing_ranges=missing_ranges,
                    )
                )
            )
            for _ in range(self.config.status_repeat):
                self._sendto_best_effort(sock, answer, source_addr, reason="final_status")

    def _publish_verified_file(
        self,
        transfer: _TransferStateData,
        missing_ranges: list[tuple[int, int]],
        actual_hash: bytes,
        *,
        verified_existing: bool,
    ) -> TransferState:
        manifest = transfer.manifest
        transfer_id_hex = manifest.transfer_id.hex()
        part_path = transfer.part_path
        source_mtime = manifest.metadata.get(int(MetadataType.SOURCE_MTIME_NS))
        state = TransferState.INCOMPLETE
        if not missing_ranges:
            if actual_hash == manifest.sha256:
                state = TransferState.COMPLETE
            if state == TransferState.COMPLETE and not verified_existing:
                relative_part = str(part_path.relative_to(self.config.output_dir))
                if source_mtime is not None and len(source_mtime) == 8:
                    with self._storage.open(relative_part, "r+b", internal=True) as stream:
                        mtime_ns = int.from_bytes(source_mtime, "big")
                        os.utime(stream.fileno(), ns=(mtime_ns, mtime_ns))
                # Private hard link preserves staging through publication/journal commit.
                temporary = f"{STATE_DIR}/.{transfer_id_hex}.tmp"
                with self._storage.parent(relative_part, internal=True) as (fd, name):
                    try:
                        os.unlink(f".{transfer_id_hex}.tmp", dir_fd=fd)
                    except FileNotFoundError:
                        pass
                    os.link(
                        name,
                        f".{transfer_id_hex}.tmp",
                        src_dir_fd=fd,
                        dst_dir_fd=fd,
                        follow_symlinks=False,
                    )
                reply_destination = self._reply_destination(manifest)
                if reply_destination is None:
                    self._storage.replace(temporary, manifest.published_name)
                else:
                    self._storage.replace(temporary, reply_destination, destination_internal=True)
            elif state != TransferState.COMPLETE:
                state = TransferState.HASH_MISMATCH
        return state

    def _record_outcome(
        self,
        transfer: _TransferStateData,
        state: TransferState,
        missing_ranges: list[tuple[int, int]],
        verified_existing: bool,
        refusal: ResultCode | None,
        identity: tuple[int, ...] | None,
        digest: ReceiptDigest | None,
    ) -> None:
        manifest = transfer.manifest
        transfer_id = manifest.transfer_id
        transfer_id_hex = transfer_id.hex()
        file_name = manifest.published_name
        part_path, final_path = transfer.part_path, transfer.final_path
        hash_mismatch = state == TransferState.HASH_MISMATCH
        previous = transfer.done, transfer.hash_mismatch
        transfer.done = state == TransferState.COMPLETE
        transfer.hash_mismatch = hash_mismatch
        self._completed_hash_cache.pop(final_path, None)
        self._completed_hash_cache.pop(self.config.output_dir / file_name, None)
        info = ReceivedTransferInfo(
            transfer_id_hex=transfer_id_hex,
            file_name=file_name,
            completed=state == TransferState.COMPLETE and refusal is None,
            missing_ranges=missing_ranges,
            hash_mismatch=hash_mismatch,
        )
        self._mark_journal_dirty_locked()
        try:
            self._flush_journal_locked(force=True)
        except (OSError, ValueError):
            # Keep staging and coverage journalable until the terminal
            # transition commits, including integrity failures.
            transfer.done, transfer.hash_mismatch = previous
            raise
        self._remove_transfer_locked(transfer_id)
        if state == TransferState.HASH_MISMATCH or (
            state == TransferState.COMPLETE
            and (verified_existing or not self.config.keep_part_files_on_complete)
        ):
            try:
                relative = str(part_path.relative_to(self.config.output_dir))
                if identity is not None and not verified_existing:
                    # Removing our staging link changes ctime. Read the new
                    # identity through the same inode, and discard the receipt
                    # if that inode changed before the journal committed.
                    with self._storage.open(relative, internal=True) as published:
                        unchanged = self._file_identity(os.fstat(published.fileno())) == identity
                        self._storage.unlink(relative)
                        identity = (
                            self._file_identity(os.fstat(published.fileno())) if unchanged else None
                        )
                else:
                    self._storage.unlink(relative)
            except OSError:
                LOGGER.warning("committed transfer retained staging link", exc_info=True)
        self._remember_terminal_locked(
            transfer.manifest, transfer.source_addr[0], info, identity, digest
        )
        self._completed[transfer_id].refusal = refusal
        if state == TransferState.COMPLETE and refusal is None and not verified_existing:
            self._deliver_reply(manifest)
        LOGGER.info(
            "transfer finalize transfer_id=%s state=%s missing=%s hash_mismatch=%s",
            transfer_id_hex,
            "REFUSED" if refusal else state.name,
            summarize_ranges(missing_ranges),
            hash_mismatch,
        )
        self._publish_transfer_terminal_event(
            transfer_id_hex=transfer_id_hex,
            state="REFUSED" if refusal else state.name,
            missing_ranges=missing_ranges,
            backfill_chunks=transfer.backfill_chunks,
            transfer=transfer,
        )

    def _reopen_damaged_blocks(self, transfer: _TransferStateData, part_path: Path) -> bool:
        """After a whole-file mismatch, re-request only the blocks whose CRC is wrong.

        Needs every block's CRC from the sender. Gives up (so the transfer ends as a
        hash mismatch) when they are incomplete, when every block checks out, or
        after three rounds.
        """
        with self._lock:
            block_chunks, crcs = transfer.block_chunks, dict(transfer.block_crcs)
            total, chunk_size = transfer.manifest.total_chunks, transfer.manifest.chunk_size
            attempts = transfer.block_repairs
        blocks = -(-total // block_chunks) if block_chunks else 0
        if not blocks or len(crcs) != blocks or attempts >= _BLOCK_REPAIR_LIMIT:
            return False
        relative = str(part_path.relative_to(self.config.output_dir))
        damaged: list[int] = []
        block_bytes = block_chunks * chunk_size
        with self._storage.open(relative, internal=True) as stream:
            for block in range(blocks):
                remaining = block_bytes
                running_crc = 0
                while remaining > 0:
                    piece = stream.read(min(65536, remaining))
                    if not piece:
                        break
                    running_crc = zlib.crc32(piece, running_crc)
                    remaining -= len(piece)
                crc = (running_crc & 0xFFFFFFFF).to_bytes(4, "big")
                if crc != crcs[block]:
                    damaged.append(block)
        if not damaged:
            return False
        with self._lock:
            if (
                self._transfers.get(transfer.manifest.transfer_id) is not transfer
                or not transfer.finalized
                or transfer.cancelled
            ):
                return True
            for block in damaged:
                transfer.tracker.discard_range(block * block_chunks, (block + 1) * block_chunks)
            transfer.block_repairs += 1
            transfer.finalized = False
            transfer.done = False
            transfer.repair_suspended = False
            transfer.last_activity_s = time.monotonic()
            transfer.last_activity_wall_s = time.time()
            self._ensure_mapped_file_locked(transfer)
            self._mark_journal_dirty_locked()
        LOGGER.warning(
            "transfer_id=%s whole-file check failed; re-requesting %d of %d blocks: %s",
            transfer.manifest.transfer_id.hex(),
            len(damaged),
            blocks,
            damaged[:16],
        )
        return True

    def _deliver_reply(self, manifest: TransferManifest) -> None:
        reply_destination = self._reply_destination(manifest)
        if reply_destination is None:
            return
        try:
            with self._storage.open(reply_destination, internal=True) as stream:
                content = stream.read()
        finally:
            self._storage.unlink(reply_destination)
        token = manifest.metadata.get(int(MetadataType.IN_REPLY_TO), b"")
        if self.reply_received is not None:
            self.reply_received(token, self._content_kind(manifest), content)

    def _buffer_pre_metadata_chunk_locked(
        self,
        transfer_id: bytes,
        chunk_index: int,
        payload: bytes,
    ) -> None:
        if self.config.pre_metadata_max_pending_bytes <= 0:
            return
        if self.config.pre_metadata_max_pending_bytes_per_transfer <= 0:
            return
        if chunk_index < 0 or not payload or len(payload) > 65475:
            return
        if len(payload) > self.config.pre_metadata_max_pending_bytes_per_transfer:
            return
        pending = self._pending_pre_metadata.get(transfer_id)
        now = time.monotonic()
        if pending is None:
            self._evict_expired_pre_metadata_locked()
            while (
                len(self._pending_pre_metadata) >= self.config.pre_metadata_max_pending_transfers
                and self._pending_pre_metadata
            ):
                self._evict_oldest_pre_metadata_locked()
            pending = _PendingPreMetadata(chunks={}, last_update_s=now)
            self._pending_pre_metadata[transfer_id] = pending
        previous = pending.chunks.get(chunk_index)
        if previous is None and (
            len(pending.chunks) >= 4096
            or sum(len(item.chunks) for item in self._pending_pre_metadata.values()) >= 65536
        ):
            return
        projected_transfer_bytes = (
            pending.buffered_bytes + len(payload) - (len(previous) if previous is not None else 0)
        )
        if projected_transfer_bytes > self.config.pre_metadata_max_pending_bytes_per_transfer:
            return
        projected_total = (
            self._pending_pre_metadata_total_bytes
            + len(payload)
            - (len(previous) if previous is not None else 0)
        )
        while (
            projected_total > self.config.pre_metadata_max_pending_bytes
            and self._pending_pre_metadata
        ):
            if not self._evict_oldest_pre_metadata_locked(exclude=transfer_id):
                return
            projected_total = (
                self._pending_pre_metadata_total_bytes
                + len(payload)
                - (len(previous) if previous is not None else 0)
            )
        pending.chunks[chunk_index] = payload
        pending.buffered_bytes = projected_transfer_bytes
        pending.last_update_s = now
        self._pending_pre_metadata_total_bytes = projected_total

    def _buffer_pre_metadata_fec_locked(self, parity: FecParity) -> None:
        if self.config.pre_metadata_max_pending_bytes <= 0:
            return
        if self.config.pre_metadata_max_pending_bytes_per_transfer <= 0:
            return
        if not parity.payload or len(parity.payload) > 65475:
            return
        if len(parity.payload) > self.config.pre_metadata_max_pending_bytes_per_transfer:
            return
        transfer_id = parity.transfer_id
        pending = self._pending_pre_metadata.get(transfer_id)
        now = time.monotonic()
        if pending is None:
            self._evict_expired_pre_metadata_locked()
            while (
                len(self._pending_pre_metadata) >= self.config.pre_metadata_max_pending_transfers
                and self._pending_pre_metadata
            ):
                self._evict_oldest_pre_metadata_locked()
            pending = _PendingPreMetadata(chunks={}, last_update_s=now)
            self._pending_pre_metadata[transfer_id] = pending
        if len(pending.fec) >= 1024:
            return
        projected_transfer_bytes = pending.buffered_bytes + len(parity.payload)
        if projected_transfer_bytes > self.config.pre_metadata_max_pending_bytes_per_transfer:
            return
        projected_total = self._pending_pre_metadata_total_bytes + len(parity.payload)
        while (
            projected_total > self.config.pre_metadata_max_pending_bytes
            and self._pending_pre_metadata
        ):
            if not self._evict_oldest_pre_metadata_locked(exclude=transfer_id):
                return
            projected_total = self._pending_pre_metadata_total_bytes + len(parity.payload)
        pending.fec.append(parity)
        pending.buffered_bytes = projected_transfer_bytes
        pending.last_update_s = now
        self._pending_pre_metadata_total_bytes = projected_total

    def _pop_pre_metadata_buffer_locked(
        self,
        transfer_id: bytes,
    ) -> tuple[list[tuple[int, bytes]], list[FecParity]]:
        pending = self._pending_pre_metadata.pop(transfer_id, None)
        if pending is None:
            return [], []
        self._pending_pre_metadata_total_bytes = max(
            0,
            self._pending_pre_metadata_total_bytes - pending.buffered_bytes,
        )
        chunks = sorted(pending.chunks.items(), key=lambda item: item[0])
        return chunks, pending.fec

    def _evict_oldest_pre_metadata_locked(self, *, exclude: bytes | None = None) -> bool:
        candidates = [
            item for item in self._pending_pre_metadata.items() if item[0] != exclude
        ]
        if not candidates:
            return False
        oldest_transfer_id = min(candidates, key=lambda item: item[1].last_update_s)[0]
        evicted = self._pending_pre_metadata.pop(oldest_transfer_id)
        self._pending_pre_metadata_total_bytes = max(
            0,
            self._pending_pre_metadata_total_bytes - evicted.buffered_bytes,
        )
        return True

    def _evict_expired_pre_metadata_locked(self) -> None:
        if self.config.pre_metadata_ttl_s <= 0:
            return
        now = time.monotonic()
        expired = [
            transfer_id
            for transfer_id, pending in self._pending_pre_metadata.items()
            if now - pending.last_update_s >= self.config.pre_metadata_ttl_s
        ]
        for transfer_id in expired:
            evicted = self._pending_pre_metadata.pop(transfer_id, None)
            if evicted is None:
                continue
            self._pending_pre_metadata_total_bytes = max(
                0,
                self._pending_pre_metadata_total_bytes - evicted.buffered_bytes,
            )

    def _journal_path(self) -> Path:
        return self.config.output_dir / STATE_DIR / "journal.json"

    def _monitor_ipc_socket_path(self) -> Path | None:
        return self.config.monitor_ipc_socket

    def _cleanup_stale_monitor_ipc_socket_path(self, ipc_path: Path) -> None:
        try:
            stat_result = ipc_path.lstat()
        except OSError:
            return
        if not stat.S_ISSOCK(stat_result.st_mode):
            return
        try:
            ipc_path.unlink()
        except OSError:
            return
        LOGGER.debug("removed_stale_monitor_ipc_socket path=%s", ipc_path)

    def _ensure_monitor_ipc_sender(self) -> socket.socket | None:
        if self._monitor_ipc_send_sock is not None:
            return self._monitor_ipc_send_sock
        ipc_path = self._monitor_ipc_socket_path()
        if ipc_path is None:
            return None
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        sock.setblocking(False)
        self._monitor_ipc_send_sock = sock
        return sock

    def _publish_monitor_event(self, payload: dict[str, object]) -> None:
        ipc_path = self._monitor_ipc_socket_path()
        if ipc_path is None or self._monitor_ipc_unusable:
            return
        sock = self._ensure_monitor_ipc_sender()
        if sock is None:
            return
        try:
            sock.sendto(json.dumps(payload, separators=(",", ":")).encode("utf-8"), str(ipc_path))
        except BlockingIOError:
            return
        except FileNotFoundError:
            return
        except OSError as exc:
            # If monitor crashed and left a stale datagram socket path behind,
            # remove it so a restarted monitor can bind cleanly.
            if exc.errno in {errno.ECONNREFUSED, errno.ENOTCONN}:
                self._cleanup_stale_monitor_ipc_socket_path(ipc_path)
            if self._monitor_ipc_send_sock is not None:
                try:
                    self._monitor_ipc_send_sock.close()
                except OSError:
                    pass
                self._monitor_ipc_send_sock = None
            return

    def _streaming_telemetry(self, transfer: _TransferStateData) -> dict[str, object]:
        if transfer.primary_frontier is None:
            return {}
        return {
            "eligible_frontier": transfer.primary_frontier.eligible,
            "shared_repair_pending": sum(
                t.repair_pipeline.pending_count
                for t in self._transfers.values()
                if not t.done and not t.finalized and t.source_addr[0] == transfer.source_addr[0]
            ),
        }

    def _publish_transfer_update_locked(self, transfer: _TransferStateData, *, force: bool) -> None:
        now = time.monotonic()
        if (
            not force
            and transfer.last_monitor_publish_s > 0
            and now - transfer.last_monitor_publish_s < _MONITOR_IPC_MIN_UPDATE_INTERVAL_S
        ):
            return
        transfer.last_monitor_publish_s = now
        self._publish_monitor_event(
            {
                "type": "transfer_update",
                "transfer_id_hex": transfer.manifest.transfer_id.hex(),
                "file_name": transfer.manifest.file_name,
                "file_size": transfer.manifest.file_size,
                "chunk_size": transfer.manifest.chunk_size,
                "total_chunks": transfer.manifest.total_chunks,
                "received_chunks": transfer.tracker.received_count(),
                "range_count": transfer.tracker.range_count(),
                "stream_cursor_chunk": transfer.highest_chunk_seen,
                "arrival_cursor_chunk": transfer.last_chunk_seen,
                "last_arrival_s": transfer.last_arrival_s,
                "last_beacon_tx_s": transfer.last_beacon_s,
                "last_beacon_rx_s": transfer.last_beacon_rx_s,
                "last_sender_peer_age_ms": transfer.last_sender_peer_age_ms,
                "backfill_chunks": transfer.backfill_chunks,
                "fec_recovered_chunks": transfer.fec_recovered_chunks,
                **self._streaming_telemetry(transfer),
                "repair_window_batches": transfer.repair_pipeline.window.selected_batches,
                "repair_window_chunks": transfer.repair_pipeline.window.selected_chunks,
                "repair_window_rtt_s": transfer.repair_pipeline.window.selected_rtt_s,
                "adaptive_repair_window": self.config.adaptive_repair_window,
                "repair_retry_timeout_s": self._repair_response_timeout(transfer),
                "adaptive_repair_timeout": self.config.adaptive_repair_timeout,
                # A listing answers a request; the monitor shows delivered files.
                "reply": self._reply_destination(transfer.manifest) is not None,
                "ts_s": now,
            }
        )

    def _publish_completed_arrival(
        self,
        transfer: _TerminalTransfer,
        chunk_index: int,
        payload_size: int,
        source_addr: tuple[str, int] | None,
    ) -> None:
        if (
            self.config.monitor_ipc_socket is None
            or not transfer.info.completed
            or (source_addr is not None and source_addr[0] != transfer.source_host)
            or not 0 <= chunk_index < transfer.total_chunks
            or payload_size
            != min(transfer.chunk_size, transfer.file_size - chunk_index * transfer.chunk_size)
        ):
            return
        now = time.monotonic()
        if now - transfer.last_monitor_publish_s < _MONITOR_IPC_MIN_UPDATE_INTERVAL_S:
            return
        transfer.last_monitor_publish_s = now
        self._publish_monitor_event(
            {
                "type": "completed_arrival",
                "transfer_id_hex": transfer.info.transfer_id_hex,
                "file_name": transfer.info.file_name,
                "file_size": transfer.file_size,
                "chunk_size": transfer.chunk_size,
                "total_chunks": transfer.total_chunks,
                "arrival_cursor_chunk": chunk_index,
                "ts_s": now,
            }
        )

    def note_beacon(self, direction: str, timestamp_s: float | None = None) -> None:
        """Tell a monitor the link carried a beacon, whether or not a file is moving."""
        if direction not in {"tx", "rx"}:
            return
        now = time.monotonic() if timestamp_s is None else timestamp_s
        with self._lock:
            self._publish_monitor_event({"type": f"beacon_{direction}", "ts_s": now})

    def _publish_beacon_event_locked(
        self,
        transfer: _TransferStateData,
        *,
        direction: str,
        timestamp_s: float | None = None,
    ) -> None:
        now = time.monotonic() if timestamp_s is None else timestamp_s
        if direction == "tx":
            transfer.last_beacon_s = now
        elif direction == "rx":
            transfer.last_beacon_rx_s = now
        else:
            return
        self._publish_monitor_event(
            {
                "type": f"beacon_{direction}",
                "transfer_id_hex": transfer.manifest.transfer_id.hex(),
                "ts_s": now,
            }
        )

    def _publish_transfer_terminal_event(
        self,
        *,
        transfer_id_hex: str,
        state: str,
        missing_ranges: list[tuple[int, int]],
        backfill_chunks: int,
        transfer: _TransferStateData | None = None,
    ) -> None:
        now = time.monotonic()
        payload: dict[str, object] = {
            "type": "transfer_terminal",
            "transfer_id_hex": transfer_id_hex,
            "state": state,
            "missing_ranges": [list(item) for item in missing_ranges],
            "backfill_chunks": backfill_chunks,
            "ts_s": now,
        }
        if transfer is not None:
            manifest = transfer.manifest
            received = transfer.tracker.received_count()
            payload.update(
                file_name=manifest.file_name,
                file_size=manifest.file_size,
                chunk_size=manifest.chunk_size,
                total_chunks=manifest.total_chunks,
                received_chunks=received,
                new_chunks=max(0, received - transfer.received_at_start),
                # A listing answers a request and is not a delivered file.
                reply=self._reply_destination(manifest) is not None,
            )
            if transfer.started_s > 0:
                payload["elapsed_s"] = max(0.0, now - transfer.started_s)
        self._publish_monitor_event(payload)

    def _maybe_handle_clear_request(self) -> None:
        with self._lock:
            now = time.monotonic()
            if now < self._clear_retry_after_s:
                return
            try:
                generation = read_clear_request(self.config.output_dir)
                if generation is None:
                    self._clear_pending = False
                    self._clear_generation = None
                    self._clear_physically_completed = False
                    self._clear_completed_at_s = None
                    self._clear_boot_id = None
                    return
                if generation != self._clear_generation:
                    self._clear_pending = True
                    self._clear_generation = generation
                    self._clear_physically_completed = False
                    self._clear_completed_at_s = None
                    self._clear_boot_id = None
                acknowledgment = clear_acknowledgment(self.config.output_dir)
                if acknowledgment is not None and acknowledgment[0] == generation:
                    finish_clear_request(self.config.output_dir, generation)
                    self._clear_pending = False
                    self._clear_generation = None
                    self._clear_physically_completed = False
                    self._clear_completed_at_s = None
                    self._clear_boot_id = None
                    self._mark_journal_dirty_locked()
                    return
                if not self._clear_physically_completed:
                    for tid, transfer in self._transfers.items():
                        transfer.cancelled = transfer.finalized = True
                        transfer.repair_suspended = True
                        transfer.repair_pipeline.batches.clear()
                        self._remember_cancelled_id(tid)
                    self._mark_journal_dirty_locked()
                    for transfer in self._transfers.values():
                        self._clear_transfer_fec_locked(transfer)
                        self._close_transfer_mmap(transfer, flush=False)
                        self._storage.unlink(
                            str(transfer.part_path.relative_to(self.config.output_dir))
                        )
                    self._transfers.clear()
                    self._transfer_ids_by_signature.clear()
                    self._completed.clear()
                    self._cancelled_prefixes.clear()
                    self._cancelled_ids.clear()
                    self._completed_hash_cache.clear()
                    self._pending_pre_metadata.clear()
                    self._pending_pre_metadata_total_bytes = 0
                    self._fec_total_buffered_bytes = 0
                    self.fec_recovered_chunks = 0
                    clear_output_dir(
                        self.config.output_dir,
                        preserve_paths=(self.config.monitor_ipc_socket,)
                        if self.config.monitor_ipc_socket is not None
                        else (),
                    )
                    self._clear_completed_at_s = time.monotonic()
                    self._clear_boot_id = current_boot_id()
                    self._clear_physically_completed = True
                    self._mark_journal_dirty_locked()
                self._flush_journal_locked(force=True)
                acknowledge_clear_request(
                    self.config.output_dir,
                    generation=generation,
                    cleared_at_s=self._clear_completed_at_s,
                    boot_id=self._clear_boot_id,
                )
                finish_clear_request(self.config.output_dir, generation)
            except OSError:
                self._clear_retry_after_s = now + 0.5
                LOGGER.warning("receiver clear will retry", exc_info=True)
                return
            self._clear_pending = False
            self._clear_generation = None
            self._clear_physically_completed = False
            self._clear_completed_at_s = None
            self._clear_boot_id = None
            self._mark_journal_dirty_locked()

    def _manifest_signature(self, manifest: TransferManifest) -> tuple[int, int, int, bytes, str]:
        content = manifest.sha256
        if manifest.checksum_type == ChecksumType.NONE:
            content = manifest.transfer_id
        elif manifest.digest_pending:
            # Different files can share a name, size and timestamp. Only an
            # actual digest permits carrying coverage across transfer IDs.
            content = b"pending:" + manifest.transfer_id
        return (
            manifest.file_size,
            manifest.chunk_size,
            int(manifest.checksum_type),
            content,
            manifest.file_name,
        )

    def _save_journal_locked(self) -> None:
        records: list[dict[str, object]] = []
        for transfer_id, transfer in self._transfers.items():
            if transfer.done or transfer.hash_mismatch:
                continue
            if not transfer.cancelled:
                self._flush_transfer_mmap(transfer, force=True)
            records.append(
                {
                    "transfer_id_hex": transfer_id.hex(),
                    "finalizing": transfer.finalized,
                    "cancelled": transfer.cancelled,
                    "last_activity_wall_s": transfer.last_activity_wall_s,
                    "manifest": {
                        "file_name": transfer.manifest.file_name,
                        "file_size": transfer.manifest.file_size,
                        "chunk_size": transfer.manifest.chunk_size,
                        "total_chunks": transfer.manifest.total_chunks,
                        "sha256_hex": transfer.manifest.sha256.hex(),
                        "checksum_type": int(transfer.manifest.checksum_type),
                        "metadata": {
                            str(key): value.hex()
                            for key, value in transfer.manifest.metadata.items()
                        },
                    },
                    "part_path": str(transfer.part_path.relative_to(self.config.output_dir)),
                    "final_path": str(transfer.final_path.relative_to(self.config.output_dir)),
                    "received_ranges": transfer.tracker.received_ranges(),
                    "highest_chunk_seen": transfer.highest_chunk_seen,
                    "last_chunk_seen": transfer.last_chunk_seen,
                    "last_arrival_s": transfer.last_arrival_s,
                    **self._streaming_telemetry(transfer),
                    "repair_window_batches": transfer.repair_pipeline.window.selected_batches,
                    "repair_window_chunks": transfer.repair_pipeline.window.selected_chunks,
                    "repair_window_rtt_s": transfer.repair_pipeline.window.selected_rtt_s,
                    "adaptive_repair_window": self.config.adaptive_repair_window,
                    "repair_retry_timeout_s": self._repair_response_timeout(transfer),
                    "adaptive_repair_timeout": self.config.adaptive_repair_timeout,
                    "source_addr": [transfer.source_addr[0], transfer.source_addr[1]],
                    "reply_addr": list(self._effective_reply_addr(transfer)),
                    "last_beacon_tx_s": transfer.last_beacon_s,
                    "last_beacon_rx_s": transfer.last_beacon_rx_s,
                    "last_sender_peer_age_ms": transfer.last_sender_peer_age_ms,
                    "backfill_chunks": transfer.backfill_chunks,
                }
            )
        journal: dict[str, object] = {
            "transfers": records,
            "cancelled_ids": [tid.hex() for tid in self._cancelled_ids],
            "cancelled_prefixes": list(self._cancelled_prefixes),
        }
        if self._clear_pending:
            journal["pending_clear"] = {
                "generation": self._clear_generation,
                "physically_completed": self._clear_physically_completed,
                "cleared_at_s": self._clear_completed_at_s,
                "boot_id": self._clear_boot_id,
            }
        self._storage.write_journal(json.dumps(journal).encode())

    def _mark_journal_dirty_locked(self) -> None:
        self._journal_dirty = True

    def _flush_journal_locked(self, *, force: bool) -> None:
        if not self._journal_dirty:
            return
        now = time.monotonic()
        if (
            not force
            and self.config.journal_flush_interval_s > 0
            and now - self._last_journal_flush_s
            < max(
                self.config.journal_flush_interval_s,
                # A large journal is written less often, so that saving it
                # keeps the receive path locked for a few percent of the time.
                _JOURNAL_SAVE_COST_MULTIPLE * self._last_journal_save_cost_s,
            )
        ):
            return
        self._save_journal_locked()
        self._journal_dirty = False
        self._last_journal_flush_s = now
        self._last_journal_save_cost_s = time.monotonic() - now

    def _load_journal(self) -> None:
        journal_path = self._journal_path()
        relative_journal = f"{STATE_DIR}/journal.json"
        if not journal_path.exists():
            relative_journal = ".ssync-journal.json"
        try:
            with self._storage.open(relative_journal, internal=True) as stream:
                raw = json.load(stream)
                journal_modified_at_s = os.fstat(stream.fileno()).st_mtime
        except (OSError, json.JSONDecodeError):
            return
        if not isinstance(raw, dict):
            return
        transfers_raw = raw.get("transfers", [])
        if not isinstance(transfers_raw, list):
            return
        with self._lock:
            cancelled_ids = raw.get("cancelled_ids", [])
            if isinstance(cancelled_ids, list):
                for value in cancelled_ids[-_CANCELLATION_TOMBSTONE_LIMIT:]:
                    if not isinstance(value, str):
                        continue
                    try:
                        tid = bytes.fromhex(value)
                    except ValueError:
                        continue
                    if len(tid) == TRANSFER_ID_SIZE:
                        self._remember_cancelled_id(tid)
            cancelled_prefixes = raw.get("cancelled_prefixes", [])
            if isinstance(cancelled_prefixes, list):
                for value in cancelled_prefixes[-_CANCELLATION_TOMBSTONE_LIMIT:]:
                    if not isinstance(value, str):
                        continue
                    try:
                        prefix = "/".join(payload_parts(value.rstrip("/"))) + "/"
                    except ValueError:
                        continue
                    if prefix == value:
                        self._cancelled_prefixes[prefix] = None
            pending_clear = raw.get("pending_clear")
            if isinstance(pending_clear, dict):
                generation = pending_clear.get("generation")
                cutoff = pending_clear.get("cleared_at_s")
                if isinstance(generation, str) and generation == read_clear_request(
                    self.config.output_dir
                ):
                    self._clear_pending = True
                    self._clear_generation = generation
                    try:
                        cutoff_s = (
                            float(cutoff)
                            if isinstance(cutoff, (int, float)) and not isinstance(cutoff, bool)
                            else 0.0
                        )
                    except OverflowError:
                        cutoff_s = 0.0
                    has_cutoff = math.isfinite(cutoff_s) and cutoff_s > 0
                    # Physical completion survives reboot even though its IPC
                    # timestamp belongs to a different monotonic clock.
                    self._clear_physically_completed = (
                        pending_clear.get("physically_completed") is True or has_cutoff
                    )
                    if has_cutoff:
                        self._clear_completed_at_s = cutoff_s
                    boot_id = pending_clear.get("boot_id")
                    if isinstance(boot_id, str):
                        self._clear_boot_id = boot_id
                    elif clear_record_is_current_boot(boot_id, journal_modified_at_s):
                        self._clear_boot_id = current_boot_id()
                    else:
                        # Explicitly mark an unknown legacy clock so writing
                        # its acknowledgment cannot relabel it as this boot.
                        self._clear_boot_id = "legacy-unknown-boot"
            for item in transfers_raw:
                if not isinstance(item, dict):
                    continue
                transfer = self._restore_transfer(item)
                if transfer is None:
                    continue
                if (
                    len(self._transfers) >= self.config.max_active_transfers
                    or any(t.final_path == transfer.final_path for t in self._transfers.values())
                    or sum(t.manifest.file_size for t in self._transfers.values())
                    + transfer.manifest.file_size
                    > self.config.max_active_allocation_bytes
                ):
                    self._close_transfer_mmap(transfer)
                    continue
                self._transfers[transfer.manifest.transfer_id] = transfer
                self._transfer_ids_by_signature[self._manifest_signature(transfer.manifest)] = (
                    transfer.manifest.transfer_id
                )
            self._mark_journal_dirty_locked()
            self._flush_journal_locked(force=True)

    def _trim_completed_hash_cache(self) -> None:
        while len(self._completed_hash_cache) > _COMPLETED_HASH_CACHE_MAX_ENTRIES:
            oldest = next(iter(self._completed_hash_cache), None)
            if oldest is None:
                break
            self._completed_hash_cache.pop(oldest, None)

    def _remove_transfer_locked(self, transfer_id: bytes) -> _TransferStateData | None:
        transfer = self._transfers.pop(transfer_id, None)
        if transfer is None:
            return None
        self._clear_transfer_fec_locked(transfer)
        peer = transfer.source_addr[0]
        if not any(t.source_addr[0] == peer for t in self._transfers.values()):
            self._repair_peers.pop(peer, None)
            self._peer_emission.pop(peer, None)
            self._peer_beacon_ready.pop(peer, None)
        signature = self._manifest_signature(transfer.manifest)
        indexed_transfer_id = self._transfer_ids_by_signature.get(signature)
        if indexed_transfer_id == transfer_id:
            self._transfer_ids_by_signature.pop(signature, None)
        return transfer

    def _restore_transfer(self, raw: dict[str, object]) -> _TransferStateData | None:
        try:
            transfer_id = bytes.fromhex(str(raw["transfer_id_hex"]))
            manifest_raw = raw["manifest"]
            if not isinstance(manifest_raw, dict):
                return None
            metadata_raw = manifest_raw.get("metadata", {})
            if not isinstance(metadata_raw, dict):
                return None
            metadata = {int(key): bytes.fromhex(str(value)) for key, value in metadata_raw.items()}
            manifest = TransferManifest(
                transfer_id=transfer_id,
                file_name=str(manifest_raw["file_name"]),
                file_size=int(manifest_raw["file_size"]),
                chunk_size=int(manifest_raw["chunk_size"]),
                total_chunks=int(manifest_raw["total_chunks"]),
                sha256=bytes.fromhex(str(manifest_raw["sha256_hex"])),
                metadata=metadata,
                checksum_type=ChecksumType(
                    int(str(manifest_raw.get("checksum_type", int(ChecksumType.SHA256))))
                ),
            )
            part_relative = Path(str(raw["part_path"]))
            final_relative = Path(str(raw["final_path"]))
            source_addr_raw = raw["source_addr"]
            if not isinstance(source_addr_raw, list) or len(source_addr_raw) != 2:
                return None
            source_addr = (str(source_addr_raw[0]), int(source_addr_raw[1]))
            highest_chunk_seen = self._coerce_optional_int(raw.get("highest_chunk_seen", -1), -1)
            last_chunk_seen = self._coerce_optional_int(
                raw.get("last_chunk_seen", highest_chunk_seen),
                highest_chunk_seen,
            )
            received_ranges_raw = raw.get("received_ranges", [])
            if not isinstance(received_ranges_raw, list):
                return None
            received_ranges: list[tuple[int, int]] = []
            for value in received_ranges_raw:
                if not isinstance(value, list) or len(value) != 2:
                    return None
                received_ranges.append((int(value[0]), int(value[1])))
        except (KeyError, TypeError, ValueError):
            return None

        if not self._admit_manifest(manifest):
            return None
        if part_relative.is_absolute() or final_relative.is_absolute():
            return None
        if ".." in part_relative.parts or ".." in final_relative.parts:
            return None
        if not re.fullmatch(r"\.[0-9a-f]{32}\.part", part_relative.name):
            return None
        if part_relative.parent == Path("."):
            # One-time legacy import. Keep the old hard link until the new journal exists;
            # this is restart-safe even if migration is interrupted halfway through.
            migrated = f"{STATE_DIR}/{part_relative.name}"
            try:
                with self._storage.open(str(part_relative), internal=True):
                    pass
                with self._storage.parent(str(part_relative), internal=True) as (src, name):
                    with self._storage.parent(migrated, internal=True, create=True) as (dst, new):
                        try:
                            os.link(
                                name, new, src_dir_fd=src, dst_dir_fd=dst, follow_symlinks=False
                            )
                        except FileExistsError:
                            pass
            except (OSError, ValueError):
                return None
            part_relative = Path(migrated)
        elif part_relative.parent != Path(STATE_DIR):
            return None
        if self._reply_destination(manifest) is not None:
            # A listing answers a request made by a process that has since
            # stopped, so nobody is waiting for it: its partial copy goes too.
            try:
                self._storage.unlink(str(part_relative))
            except (OSError, ValueError):
                LOGGER.debug("stale listing reply not removed", exc_info=True)
            return None
        part_path = self.config.output_dir / part_relative
        final_path = self._safe_destination_path(manifest.file_name)
        if final_path is None:
            return None
        cancelled = raw.get("cancelled") is True
        if cancelled:
            self._remember_cancelled_id(manifest.transfer_id)
        try:
            with self._storage.open(str(part_relative), internal=True) as stream:
                if os.fstat(stream.fileno()).st_size != manifest.file_size:
                    return None
        except (OSError, ValueError):
            return None
        tracker = ChunkTracker.from_received_ranges(manifest.total_chunks, received_ranges)
        transfer = _TransferStateData(
            manifest=manifest,
            part_path=part_path,
            final_path=final_path,
            tracker=tracker,
            source_addr=source_addr,
            cancelled=cancelled,
            finalized=cancelled,
            repair_suspended=cancelled,
            started_s=time.monotonic(),
            received_at_start=tracker.received_count(),
            last_activity_s=time.monotonic(),
            last_peer_activity_s=time.monotonic(),
            last_activity_wall_s=self._coerce_optional_float(
                raw.get("last_activity_wall_s"), time.time()
            ),
            highest_chunk_seen=max(-1, highest_chunk_seen),
            last_chunk_seen=max(-1, last_chunk_seen),
            last_beacon_s=self._coerce_optional_float(raw.get("last_beacon_tx_s", 0.0), 0.0),
            last_beacon_rx_s=self._coerce_optional_float(raw.get("last_beacon_rx_s", 0.0), 0.0),
        )
        reply = raw.get("reply_addr")
        if isinstance(reply, list) and len(reply) == 2:
            try:
                transfer.reply_addr = (str(reply[0]), int(reply[1]))
            except (TypeError, ValueError):
                return None
        if not cancelled:
            self._update_primary_frontier(transfer, manifest)
            self._ensure_mapped_file_locked(transfer)
        return transfer

    def _query_local_file(self, *, remote_path: str, include_checksum: bool) -> RemoteFileInfo:
        try:
            with self._storage.open(remote_path) as stream:
                info = os.fstat(stream.fileno())
                digest = self._hash_stream(stream) if include_checksum else None
                if self._file_identity(info) != self._file_identity(os.fstat(stream.fileno())):
                    return RemoteFileInfo(path=remote_path, exists=False)
                with self._lock, self._storage.open(remote_path) as current:
                    if self._file_identity(info) != self._file_identity(os.fstat(current.fileno())):
                        return RemoteFileInfo(path=remote_path, exists=False)
                return RemoteFileInfo(
                    path=remote_path,
                    exists=True,
                    size=info.st_size,
                    mtime_ns=info.st_mtime_ns,
                    sha256=digest,
                )
        except (OSError, ValueError):
            return RemoteFileInfo(path=remote_path, exists=False)

    @staticmethod
    def _hash_stream(stream: BinaryIO, checksum_type: ChecksumType = ChecksumType.SHA256) -> bytes:
        """Every whole-file digest the receiver computes goes through here."""
        return stream_digest(stream, checksum_type)

    def _stream_file_digest(self, path: Path, checksum_type: ChecksumType) -> bytes:
        relative = str(path.relative_to(self.config.output_dir))
        with self._storage.open(relative, internal=relative.startswith(STATE_DIR + "/")) as stream:
            return self._hash_stream(stream, checksum_type)

    @staticmethod
    def _coerce_optional_int(value: object, default: int) -> int:
        if isinstance(value, bool):
            return default
        if isinstance(value, int):
            return value
        if isinstance(value, float):
            return int(value)
        if isinstance(value, str):
            return int(value)
        return default

    @staticmethod
    def _coerce_optional_float(value: object, default: float) -> float:
        if isinstance(value, bool):
            return default
        if isinstance(value, (int, float)):
            return float(value)
        if isinstance(value, str):
            return float(value)
        return default

    def _run_repair_timer(self) -> None:
        """Fire periodic repair requests on a wall-clock timer, independent of
        whether the main ``recvfrom()`` loop is busy with sustained inbound
        DATA traffic.  Skips transfers whose forward stream is still active
        to avoid lock contention with the hot ``_accept_data`` path."""
        interval = self.config.periodic_repair_request_s
        if self.config.repair_pipeline_batches > 1 or self.config.streaming_repairs:
            interval = min(interval, 0.05)
        quiet = self.config.forward_stream_quiet_s
        while not self._stop_event.is_set():
            self._stop_event.wait(timeout=interval)
            if self._stop_event.is_set():
                break
            now = time.monotonic()
            self._refresh_repair_link(now)
            with self._lock:
                active_transfers = list(self._transfers.values())
            if active_transfers:
                self._repair_rotation = (self._repair_rotation + 1) % len(active_transfers)
                active_transfers = (
                    active_transfers[self._repair_rotation :]
                    + active_transfers[: self._repair_rotation]
                )
            for transfer in active_transfers:
                with self._lock:
                    if transfer.done or transfer.finalized:
                        continue
                    if (
                        self.config.repair_pipeline_batches > 1
                        or transfer.primary_frontier is not None
                    ):
                        self._select_repair_window(transfer)
                    if transfer.primary_frontier is not None:
                        self._maybe_send_beacon(None, transfer)
                        transfer.primary_frontier.sample(transfer.highest_chunk_seen + 1, now)
                    if (
                        transfer.primary_frontier is None
                        and transfer.last_data_s > 0
                        and now - transfer.last_data_s < quiet
                        and transfer.tracker.received_count() < transfer.manifest.total_chunks
                        and (
                            self.config.repair_pipeline_batches == 1
                            or (
                                transfer.highest_chunk_seen + 1 < transfer.manifest.total_chunks
                                and not transfer.repair_pipeline.batches
                            )
                        )
                    ):
                        continue
                    self._maybe_send_periodic_repair_request(None, transfer)

    def _run_send_worker(self) -> None:
        while not self._stop_event.is_set():
            try:
                payload, destination = self._send_queue.get(timeout=0.1)
            except queue_mod.Empty:
                continue
            with self._lock:
                if self._return_muted:
                    continue
                tx = self._tx_sock
            if tx is None:
                continue
            try:
                tx.sendto(payload, destination)
            except OSError:
                continue
            if self.control_sent is not None:
                self.control_sent(destination, len(payload))

    def _sendto_best_effort(
        self,
        sock: socket.socket | None,
        payload: bytes,
        destination: tuple[str, int],
        *,
        reason: str,
    ) -> bool:
        if self._return_muted:
            return False
        peer = self._repair_peers.get(destination[0])
        if peer is not None and reason != "repair_status_incomplete":
            peer.reserve_bytes(
                len(payload),
                time.monotonic(),
                self._repair_link.return_bps if self._repair_link else 0,
            )
        if self._send_thread is not None and self._send_thread.is_alive():
            try:
                self._send_queue.put_nowait((payload, destination))
            except queue_mod.Full:
                LOGGER.debug(
                    "send_queue_full reason=%s dest=%s:%d",
                    reason,
                    destination[0],
                    destination[1],
                )
                return False
            return True
        if sock is None:
            return False
        try:
            sock.sendto(payload, destination)
        except OSError as exc:
            LOGGER.debug(
                "sendto_failed reason=%s dest=%s:%d error=%s",
                reason,
                destination[0],
                destination[1],
                exc,
            )
            return False
        return True
