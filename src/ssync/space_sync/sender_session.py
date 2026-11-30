"""One paced DATA writer and continuous feedback pump per destination.

A primary-pass event is deliberately separate from a terminal result. Files and
whole-request deduplication claims remain live across scheduling quanta.
"""

from __future__ import annotations

import dataclasses
import logging
import math
import os
import random
import socket
import threading
import time
import uuid
from collections import deque
from collections.abc import Callable, Hashable, Iterator
from dataclasses import field
from pathlib import Path
from typing import TYPE_CHECKING, BinaryIO

from .checksums import Hasher, file_digest, new_hasher
from .compat import SOCKET_TIMEOUT, slotted_dataclass
from .fec import (
    FEC_NONE,
    FecSpec,
    encode_fec_metadata,
    encode_parity,
    parse_fec_spec,
)
from .frames import (
    NodeBeacon,
    decode_beacon,
    decode_frame,
    encode_beacon,
    encode_data_chunk,
    encode_fec_parity,
    encode_metadata,
    encode_request_result,
    peer_age_ms,
    try_decode_status,
)
from .manifest import TransferManifest
from .pacing import mark_packets, set_send_buffer
from .ranges import iter_range_chunks, merge_ranges
from .repair_dedup import RepairRequestDeduplicator
from .storage import file_identity as file_identity
from .storage import payload_parts
from .types import (
    CHECKSUM_DIGEST_SIZES,
    ChecksumType,
    FrameType,
    MetadataType,
    NodeCapability,
    Range,
    ResultCode,
    SendResult,
    StatusKind,
    TransferState,
)
from .uplink import UplinkHealth

if TYPE_CHECKING:
    from .sender import SpaceSyncSender

LOGGER = logging.getLogger(__name__)

# Metadata that submit works out for itself, so a resumed file does not carry
# the earlier attempt's values.
_SET_BY_SUBMIT = frozenset({int(MetadataType.REPLY_PORT), int(MetadataType.SOURCE_MTIME_NS)})
# Places a bulk sender leaves free in a session, for listings and urgent files.
REPLY_RESERVE = 8
# After a socket error, how long the writer waits before it carries on.
_SEND_ERROR_PAUSE_S = 1.0
# A limited transfer passed over for up to this long still averages its limit.
_LIMIT_CATCH_UP_S = 0.01
WIRE_OVERHEAD = 74


class DataScheduler:
    """Bounded priority or deterministic byte-weighted service; unused share expires."""

    def __init__(self, policy: str, share: float) -> None:
        if policy not in {"priority", "weighted"} or not 0 < share < 1:
            raise ValueError("repair policy must be priority/weighted and share between 0 and 1")
        self.policy, self.share = policy, share
        self.repairs = 0
        self.credit = 0.0

    def choose(self, primary_bytes: int, repair_bytes: int) -> bool:
        """Return True for repair. Arguments include framing and link overhead."""
        if not primary_bytes or not repair_bytes:
            self.credit = 0
            self.repairs = 0
            return bool(repair_bytes)
        if self.policy == "priority":
            if self.repairs < 16:
                self.repairs += 1
                return True
            self.repairs = 0
            return False
        if self.credit >= repair_bytes * (1 - self.share):
            self.credit -= repair_bytes * (1 - self.share)
            return True
        self.credit += primary_bytes * self.share
        return False


@slotted_dataclass
class _Request:
    ranges: list[Range]
    indexes: Iterator[int]
    next_chunk: int
    queued_s: float
    started: bool = False
    during_primary: bool = False


@slotted_dataclass
class TransferHandle:
    manifest: TransferManifest
    source: Path
    stream: BinaryIO
    identity: tuple[int, int, int, int, int]
    dedup: RepairRequestDeduplicator
    # Higher goes first; a file asked for "now" pre-empts the current one, which
    # keeps its cursor and resumes after.
    priority: int = 0
    # A cap on this transfer's file data, in bits per second (0: none), below
    # the node's own. Transfers with the same group label share one budget, so
    # a command that moves several files is held to its limit as a whole.
    max_rate_bps: int = 0
    rate_group: bytes = b""
    # Ended for now because the node fell silent. Not a cancel: the receiver is
    # told nothing and keeps what it holds, and the file goes again later under
    # the same identity, its first pass from ``resume_from``. ``first_chunk`` is
    # where this attempt's first pass began. A handle the node will send again
    # by itself is ``carried``; ``successor`` is the handle that does so, and
    # ``resumed`` is set once that is settled either way.
    interrupted: bool = False
    first_chunk: int = 0
    resume_from: int = 0
    carried: bool = False
    successor: TransferHandle | None = None
    resumed: threading.Event = field(default_factory=threading.Event)
    # Hashing while sending: the first pass feeds every chunk in order, and the
    # digest goes out with the EOF METADATA.
    hasher: Hasher | None = None
    hashed_chunks: int = 0
    # Per-block CRC-32s, also built during the first pass (block_chunks 0: none).
    block_chunks: int = 0
    block_hasher: Hasher | None = None
    block_crcs: list[bytes] = field(default_factory=list)
    block_fed_chunks: int = 0
    block_page_next: int = 0
    block_pages_burst: bool = False
    primary_done: threading.Event = field(default_factory=threading.Event)
    done: threading.Event = field(default_factory=threading.Event)
    result: SendResult | None = None
    cursor: int = 0
    repair_frontier: int = 0
    requests: deque[_Request] = field(default_factory=deque)
    started_s: float = 0
    last_activity_s: float = 0
    last_metadata_s: float = float("-inf")
    metadata_sent: bool = False
    primary_finished_s: float = 0
    last_metadata_cursor: int = 0
    last_feedback_s: float = 0
    last_beacon_s: float = float("-inf")
    repair_rounds: int = 0
    repaired_chunks: int = 0
    primary_chunks: int = 0
    tail_rounds: int = 0
    max_tail_rounds: int = 64
    max_rounds: int = 0
    max_seconds: float = 0
    confirmation_until_s: float = 0
    feedback_active: bool = False
    automatic_open_loop: bool = False
    repeat_cursor: int = 0
    repeated_chunks: int = 0
    repeat_passes: int = 0
    outage_repeat_passes: int = 0
    next_repeat_s: float = 0
    fec_spec: FecSpec = FEC_NONE
    fec_parity_pass: int = 0
    fec_pending_parities: deque[tuple[int, int, int]] = field(default_factory=deque)
    fec_block_start: int = -1
    fec_block_chunks: list[bytes] = field(default_factory=list)
    fec_packets_sent: int = 0
    dropped_chunks: set[int] = field(default_factory=set)
    # Set by release_unconfirmed: end now rather than wait for a replay.
    released: bool = False
    repair_cancel_event: threading.Event = field(default_factory=threading.Event)
    repeat_cancel_event: threading.Event = field(default_factory=threading.Event)
    stop_repairs: bool = False
    cancelled: bool = False
    cancel_event: threading.Event = field(default_factory=threading.Event)

    def wait(self, timeout: float | None = None) -> SendResult:
        if not self.done.wait(timeout):
            raise TimeoutError("transfer has not reached a terminal outcome")
        assert self.result is not None
        return self.result

    def wait_primary(self, timeout: float | None = None) -> bool:
        end = time.monotonic() + timeout if timeout is not None else None
        while not self.primary_done.is_set() and not self.done.is_set():
            if end is not None and time.monotonic() >= end:
                return False
            self.primary_done.wait(0.01)
        return self.primary_done.is_set()


def latest(handle: TransferHandle) -> TransferHandle:
    """The handle now sending this file: the one given, or its successors."""
    while handle.successor is not None:
        handle = handle.successor
    return handle


def settled(handle: TransferHandle) -> TransferHandle:
    """Wait until a file is over for good, and return the handle it ended on.

    A file cut short by silence is not over: the attempt that carries it on is
    waited for in its turn.
    """
    while True:
        handle.done.wait()
        if not handle.carried:
            return handle
        handle.resumed.wait()
        if handle.successor is None:
            return handle
        handle = handle.successor


class SenderSession:
    def __init__(
        self,
        sender: SpaceSyncSender,
        host: str,
        port: int,
        stop_requested: Callable[[], bool] | None = None,
        *,
        shared_socket: socket.socket | None = None,
        on_close: Callable[[SenderSession], None] | None = None,
        withdrawn: dict[bytes, str] | None = None,
        peer_heard: Callable[[], float] | None = None,
    ) -> None:
        """With ``shared_socket``, a node endpoint owns the socket and feeds this
        session its peer's frames through ``handle_datagram``; feedback then
        returns to the endpoint's own port and no reply port is advertised."""
        self.sender, self.config = sender, sender.config
        if not 1 <= self.config.chunk_size <= 65475:
            raise ValueError("chunk_size must be between 1 and 65475")
        if self.config.feedback_wait_s <= 0 or self.config.manifest_repeats < 1:
            raise ValueError("metadata repeats and feedback wait must be positive")
        if self.config.uplink_max_repeat_passes < 0:
            raise ValueError("uplink_max_repeat_passes must be >= 0")
        if self.config.open_loop_passes < 0 or not (
            0 <= self.config.open_loop_pass_interval_s < float("inf")
        ):
            raise ValueError("open_loop_passes and open_loop_pass_interval_s must be >= 0")
        self.destination = socket.gethostbyname(host), port
        self.stop_requested = stop_requested
        if sender._feedback_provider is not None:
            self.config.enable_feedback = sender._feedback_provider()
            self.config.auto_feedback_discovery = False
        self.uplink = UplinkHealth(
            self.config.uplink_loss_timeout_s,
            self.config.uplink_repeat_after_s,
            self.config.uplink_recovery_hold_s,
        )
        self._recent_ids: dict[bytes, None] = {}
        # Transfers cancelled on purpose, and when the receiver was last told so.
        self._withdrawn_names: dict[bytes, str] = dict(withdrawn or {})
        self._withdrawn: dict[bytes, float] = {tid: 0.0 for tid in self._withdrawn_names}
        self._peer_heard_provider = peer_heard
        self._peer_heard_s = 0.0
        self._auto_feedback_active = False
        self._repeat_rotation = 0
        self._repeat_context: TransferHandle | None = None
        self._repeat_quantum = 0
        self._repeated_total = 0
        self._repeat_passes_total = 0
        self.cancelled = threading.Event()
        self.cv = threading.Condition(threading.RLock())
        self.handles: list[TransferHandle] = []
        self.live: dict[bytes, TransferHandle] = {}
        self.paths: set[str] = set()
        self._path_versions: dict[str, bytes] = {}
        self._shared = shared_socket is not None
        self._on_close = on_close
        self._finished = False
        self.rx: socket.socket | None = None
        if shared_socket is not None:
            self.tx = shared_socket
        else:
            self.tx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            set_send_buffer(self.tx, self.config.socket_sndbuf_bytes, self.config.max_data_rate_bps)
            mark_packets(self.tx, self.config.dscp)
            self.tx.settimeout(0.05)
            self.rx = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
            self.rx.bind(("", 0))
            self.rx.settimeout(0.05)
        if self.config.max_live_files <= 0 or self.config.max_live_bytes <= 0:
            raise ValueError("sender session resource limits must be positive")
        self.scheduler = DataScheduler(self.config.repair_policy, self.config.repair_share)
        self._primary_total = 0
        self._repair_total = 0
        self._fec_total = 0
        self._beacon_ready_s = 0.0
        self._rotation = 0
        self._repair_context: TransferHandle | None = None
        self._quantum = 0
        self._closed = False
        self.failed = False
        self._threads = [threading.Thread(target=self._write, name="ssync-data", daemon=True)]
        if self.rx is not None:
            self._threads.append(
                threading.Thread(target=self._receive, name="ssync-feedback", daemon=True)
            )
        for thread in self._threads:
            thread.start()

    def __enter__(self) -> SenderSession:
        return self

    def __exit__(self, *exc: object) -> None:
        self.close(cancel=exc[0] is not None)

    def _stopping(self) -> bool:
        return self.cancelled.is_set() or bool(self.stop_requested and self.stop_requested())

    def submit(
        self,
        file_path: Path,
        *,
        remote_name: str | None = None,
        transfer_id: bytes | None = None,
        send_initial_data: bool = True,
        max_repair_rounds_override: int | None = None,
        max_feedback_seconds_override: float | None = None,
        max_feedback_total_rounds_override: int | None = None,
        local_sha256_override: bytes | None = None,
        expected_path_version: bytes | None = None,
        budget_started_s_override: float | None = None,
        previously_sent_chunks: int = 0,
        expected_source_identity: tuple[int, int, int, int, int] | None = None,
        metadata: dict[int, bytes] | None = None,
        priority: int = 0,
        max_rate_bps: int = 0,
        rate_group: bytes = b"",
        start_chunk: int = 0,
        reserve: int = 0,
        open_source: Callable[[], BinaryIO] | None = None,
        fec_parity_pass: int = 0,
    ) -> TransferHandle:
        """Hand a file over for sending; waits while the session is full.

        ``reserve`` leaves that many of the session's places (a quarter of
        them at most), and an eighth of its bytes, for others. Files a client
        or the peer asks for in bulk use it, so that a listing or a "get this
        now" always finds room.
        """
        if max_rate_bps < 0:
            raise ValueError("a transfer's rate limit cannot be negative")
        if start_chunk < 0:
            raise ValueError("a first pass cannot start before the file does")
        if open_source is not None:
            stream = open_source()
            try:
                source = file_path
                stat = os.fstat(stream.fileno())
            except BaseException:
                stream.close()
                raise
        else:
            source = file_path.resolve()
            stat = source.stat()
            stream = source.open("rb")
        try:
            if expected_source_identity is not None and (
                file_identity(stat) != expected_source_identity
            ):
                raise OSError("source changed since payload preparation")
            if stat.st_size > self.config.max_live_bytes:
                raise ValueError("file exceeds sender session allocation limit")
            if open_source is None and file_identity(stat) != file_identity(
                os.fstat(stream.fileno())
            ):
                raise OSError("source changed while preparing transfer")
            checksum_type = self.config.checksum_type
            # A digest the caller already has is used when it is of this file's type.
            checksum = (
                local_sha256_override
                if checksum_type != ChecksumType.NONE
                and local_sha256_override is not None
                and len(local_sha256_override) == CHECKSUM_DIGEST_SIZES[checksum_type]
                else None
            )
            total_chunks = math.ceil(stat.st_size / self.config.chunk_size)
            if start_chunk > total_chunks:
                raise ValueError("start_chunk must be within the file")
            # A file sent from its start is hashed as it goes, so its first byte
            # leaves at once; a revisit (no first pass) needs the digest up front.
            hash_while_sending = (
                self.config.hash_while_sending
                and checksum is None
                and send_initial_data
                and total_chunks > 0
                and checksum_type != ChecksumType.NONE
            )
            if hash_while_sending:
                checksum = b""
            elif checksum is None:
                if open_source is not None:
                    if checksum_type == ChecksumType.NONE:
                        checksum = b""
                    else:
                        hasher = new_hasher(checksum_type)
                        offset = 0
                        fd = stream.fileno()
                        while True:
                            chunk = os.pread(fd, 65536, offset)
                            if not chunk:
                                break
                            hasher.update(chunk)
                            offset += len(chunk)
                        checksum = hasher.digest()
                else:
                    checksum = file_digest(source, checksum_type)
            total = total_chunks
            if not 0 <= previously_sent_chunks <= total:
                raise ValueError("previously sent frontier must be within the file")
            if total > 0xFFFFFFFF:
                raise ValueError("file has too many chunks for the wire format")
            fec_spec = parse_fec_spec(self.config.fec)
            metadata = dict(metadata or {})
            if self.rx is not None:
                metadata[int(MetadataType.REPLY_PORT)] = self.rx.getsockname()[1].to_bytes(2, "big")
            if 0 <= stat.st_mtime_ns < 2**64:
                metadata[int(MetadataType.SOURCE_MTIME_NS)] = stat.st_mtime_ns.to_bytes(8, "big")
            if fec_spec.enabled:
                metadata[int(MetadataType.FEC_SCHEME)] = encode_fec_metadata(fec_spec)
            manifest = TransferManifest(
                transfer_id or uuid.uuid4().bytes,
                "/".join(payload_parts(remote_name or file_path.name)),
                stat.st_size,
                self.config.chunk_size,
                total,
                checksum,
                metadata,
                checksum_type,
            )
            handle = TransferHandle(
                manifest,
                source,
                stream,
                file_identity(stat),
                RepairRequestDeduplicator(self.config.repair_duplicate_suppression_s),
                priority=priority,
                max_rate_bps=max_rate_bps,
                rate_group=rate_group,
                hasher=new_hasher(checksum_type) if hash_while_sending else None,
                block_chunks=self._block_chunks(total_chunks, checksum_type)
                if send_initial_data
                else 0,
                cursor=0 if send_initial_data else total,
                repair_frontier=previously_sent_chunks,
                started_s=budget_started_s_override if budget_started_s_override is not None else 0,
                max_tail_rounds=self.config.max_repair_rounds
                if max_repair_rounds_override is None
                else max_repair_rounds_override,
                max_rounds=self.config.primary_feedback_max_rounds
                if max_feedback_total_rounds_override is None
                else max_feedback_total_rounds_override,
                max_seconds=self.config.primary_feedback_max_seconds
                if max_feedback_seconds_override is None
                else max_feedback_seconds_override,
                feedback_active=self.config.enable_feedback or self._auto_feedback_active,
                fec_spec=fec_spec,
                fec_parity_pass=max(0, fec_parity_pass),
            )
            if send_initial_data and 0 < start_chunk < total:
                self._skip_ahead(handle, start_chunk)
            # At most a quarter of the places are held back, so a small session
            # is not left with none for the files that asked to leave room.
            held_back = min(max(0, reserve), self.config.max_live_files // 4)
            places = self.config.max_live_files - held_back
            room = self.config.max_live_bytes
            if reserve > 0:
                room -= room // 8
            with self.cv:
                while (
                    len(self.live) >= places
                    # A file larger than the reduced allowance still goes, alone.
                    or (
                        self.live
                        and sum(h.manifest.file_size for h in self.live.values()) + stat.st_size
                        > room
                    )
                    or manifest.file_name in self.paths
                ):
                    if self._stopping() or self._closed:
                        raise InterruptedError("sender session stopped during admission")
                    self.cv.wait(0.05)
                if self._stopping() or self._closed:
                    raise InterruptedError("sender session is closed")
                if (
                    expected_path_version is not None
                    and self._path_versions.get(manifest.file_name) != expected_path_version
                ):
                    raise ValueError("destination has a newer source owner")
                if manifest.transfer_id in self.live:
                    raise ValueError("transfer ID already active")
                self._withdrawn.pop(manifest.transfer_id, None)  # sent again after all
                self._withdrawn_names.pop(manifest.transfer_id, None)
                if not self.live:
                    self.uplink.begin(time.monotonic())
                self.paths.add(manifest.file_name)
                self._path_versions[manifest.file_name] = manifest.transfer_id
                self.handles.append(handle)
                self.live[manifest.transfer_id] = handle
                self.cv.notify_all()
            return handle
        except BaseException:
            stream.close()
            raise

    def _skip_ahead(self, h: TransferHandle, start: int) -> None:
        """Begin the first pass at ``start``: the chunks before it went out in an
        earlier attempt, so they are read and hashed here but not sent again."""
        size = h.manifest.chunk_size
        for index in range(start):
            payload = os.pread(h.stream.fileno(), size, index * size)
            if h.hasher is not None:
                h.hasher.update(payload)
                h.hashed_chunks += 1
            self._feed_block(h, index, payload)
        h.cursor = h.first_chunk = start

    def resume(self, old: TransferHandle) -> TransferHandle:
        """Send an interrupted file again from where it stopped, under the same
        identity, so the receiver adds to what it already holds."""
        first_pass_done = (
            old.manifest.checksum_type == ChecksumType.NONE or bool(old.manifest.sha256)
        ) and (old.resume_from >= old.manifest.total_chunks)
        keep = {k: v for k, v in old.manifest.metadata.items() if k not in _SET_BY_SUBMIT}
        return self.submit(
            old.source,
            remote_name=old.manifest.file_name,
            transfer_id=old.manifest.transfer_id,
            # Its first pass is over: offer it by its digest and send what is asked for.
            local_sha256_override=bytes(old.manifest.sha256) if first_pass_done else None,
            send_initial_data=not first_pass_done,
            expected_source_identity=old.identity,
            metadata=keep or None,
            priority=old.priority,
            max_rate_bps=old.max_rate_bps,
            rate_group=old.rate_group,
            start_chunk=0 if first_pass_done else old.resume_from,
        )

    def can_submit(self, file_size: int, remote_name: str) -> bool:
        with self.cv:
            return (
                not self._closed
                and not self._stopping()
                and len(self.live) < self.config.max_live_files
                and sum(h.manifest.file_size for h in self.live.values()) + file_size
                <= self.config.max_live_bytes
                and "/".join(payload_parts(remote_name)) not in self.paths
            )

    def retire_path(self, remote_name: str) -> bool:
        """Wait for the prior writer before querying a path for a newer item."""
        remote_name = "/".join(payload_parts(remote_name))
        with self.cv:
            while remote_name in self.paths and not self._stopping() and not self._closed:
                self.cv.wait(0.05)
            if self._stopping() or self._closed:
                return False
            self._path_versions.pop(remote_name, None)
            return True

    def finish_fallbacks(self, passes: int, rounds: int) -> None:
        """Explicit bounded recovery only, after every live context has drained."""
        self.drain()
        if rounds <= 0:
            return
        originals = list(self.handles)
        for original in originals:
            for _ in range(max(0, passes)):
                previous = original.wait()
                if not self.can_revisit(original) or self._stopping():
                    break
                try:
                    unchanged = file_identity(original.source.stat()) == original.identity
                except OSError:
                    unchanged = False
                if not unchanged:
                    previous.outcome = "source_changed"
                    break
                seconds = (
                    original.started_s + original.max_seconds - time.monotonic()
                    if original.max_seconds > 0
                    else 0
                )
                remaining_rounds = original.max_rounds - previous.repair_rounds
                if (original.max_seconds > 0 and seconds <= 0) or (
                    original.max_rounds > 0 and remaining_rounds <= 0
                ):
                    break
                try:
                    keep = {
                        k: v
                        for k, v in original.manifest.metadata.items()
                        if k not in _SET_BY_SUBMIT
                    }
                    handle = self.submit(
                        original.source,
                        remote_name=original.manifest.file_name,
                        transfer_id=original.manifest.transfer_id,
                        send_initial_data=False,
                        local_sha256_override=original.manifest.sha256,
                        max_repair_rounds_override=rounds,
                        max_feedback_seconds_override=original.max_seconds,
                        budget_started_s_override=original.started_s,
                        max_feedback_total_rounds_override=max(0, remaining_rounds),
                        expected_path_version=original.manifest.transfer_id,
                        metadata=keep or None,
                        priority=original.priority,
                        max_rate_bps=original.max_rate_bps,
                        rate_group=original.rate_group,
                    )
                except (OSError, ValueError, InterruptedError):
                    break
                result = handle.wait()
                result.repaired_chunks += previous.repaired_chunks
                result.repair_rounds += previous.repair_rounds
                original.result = result

    def _apply_feedback_state(self, active: bool, automatic: bool) -> None:
        for h in self.live.values():
            if h.result is not None:
                continue
            if h.feedback_active == active and h.automatic_open_loop == automatic:
                continue
            if not active:
                h.repair_cancel_event.set()
                for request in h.requests:
                    h.dedup.release(request.ranges)
                h.requests.clear()
                h.last_feedback_s = 0
                h.confirmation_until_s = 0
            else:
                h.repair_cancel_event = threading.Event()
            if automatic and not h.automatic_open_loop:
                h.repeat_cancel_event = threading.Event()
                h.outage_repeat_passes, h.next_repeat_s = 0, 0
            if not automatic:
                h.repeat_cancel_event.set()
            h.feedback_active, h.automatic_open_loop = active, automatic

    def set_feedback_enabled(self, enabled: bool) -> None:
        """Explicit profile selection, distinct from a temporary uplink outage."""
        with self.cv:
            if self.config.enable_feedback == enabled and not self.config.auto_feedback_discovery:
                return
            self.config.enable_feedback = enabled
            self.config.auto_feedback_discovery = False
            self.sender._remember_feedback(self.destination, False, None)
            self._auto_feedback_active = False
            self.uplink.reset(time.monotonic())
            self._apply_feedback_state(enabled, False)
            self.cv.notify_all()

    def prioritize(self, handle: TransferHandle, priority: int) -> None:
        """Move a live file ahead of (or behind) others still on their first pass."""
        with self.cv:
            handle.priority = priority
            self.cv.notify_all()

    def _rate_limit(self, h: TransferHandle) -> tuple[Hashable, int] | None:
        """The budget a rate-limited transfer draws on, and its rate."""
        if h.max_rate_bps <= 0:
            return None
        if h.rate_group:
            # Multiple live transfers sharing a group label must agree on one
            # effective cap (the tightest) so they do not oscillate the bucket.
            effective = min(
                (
                    o.max_rate_bps
                    for o in self.live.values()
                    if o.max_rate_bps > 0 and o.rate_group == h.rate_group
                ),
                default=h.max_rate_bps,
            )
            return (self.destination, h.rate_group), min(effective, h.max_rate_bps)
        return (self.destination, h.manifest.transfer_id), h.max_rate_bps

    @staticmethod
    def _limit_burst(h: TransferHandle) -> int:
        """Credit a limited transfer may save while it waits its turn: enough
        that a late turn is made up, so its average still meets the limit."""
        return max(h.manifest.chunk_size, int(h.max_rate_bps / 8 * _LIMIT_CATCH_UP_S))

    def _held(self, h: TransferHandle) -> bool:
        """Whether a transfer's own rate limit makes it wait for its next chunk.

        A held transfer is passed over, for first-pass data, repairs and
        repeats alike: the one writer serves every file, so it never waits on
        one file's limit while another has something to send.
        """
        limit = self._rate_limit(h)
        return limit is not None and not self.sender._pacing.ready(
            limit[0], h.manifest.chunk_size, limit[1], self._limit_burst(h)
        )

    def _idle_wait(self) -> float:
        """How long the writer may sleep with nothing to send: until a held
        transfer's limit lets it go again, and never long."""
        wait = 0.01
        for h in self.live.values():
            limit = self._rate_limit(h)
            if limit is not None:
                due = self.sender._pacing.delay(
                    limit[0], h.manifest.chunk_size, limit[1], self._limit_burst(h)
                )
                wait = min(wait, due)
        return max(wait, 0.0002)

    def _block_chunks(self, total_chunks: int, checksum_type: ChecksumType) -> int:
        """Chunks per CRC block, or 0 when the file is one block or unchecked."""
        if checksum_type == ChecksumType.NONE or self.config.block_digest_bytes <= 0:
            return 0
        per_block = max(1, self.config.block_digest_bytes // self.config.chunk_size)
        return per_block if total_chunks > per_block else 0

    def _feed_block(self, h: TransferHandle, index: int, payload: bytes) -> None:
        if not h.block_chunks or index != h.block_fed_chunks:
            return
        if h.block_hasher is None:
            h.block_hasher = new_hasher(ChecksumType.CRC32)
        h.block_hasher.update(payload)
        h.block_fed_chunks += 1
        if h.block_fed_chunks % h.block_chunks == 0 or (
            h.block_fed_chunks == h.manifest.total_chunks
        ):
            h.block_crcs.append(h.block_hasher.digest())
            h.block_hasher = None

    def _block_pages(self, h: TransferHandle) -> list[dict[int, bytes]]:
        """Block CRCs split into METADATA-sized pages, once the first pass is done."""
        blocks = -(-h.manifest.total_chunks // h.block_chunks) if h.block_chunks else 0
        if not blocks or len(h.block_crcs) != blocks:
            return []
        base = len(encode_metadata(h.manifest))
        room = max(64, self.config.chunk_size - base - 16)
        per_page = max(1, (room - 4) // 4)
        header = h.block_chunks.to_bytes(4, "big")
        return [
            {
                int(MetadataType.BLOCK_CHUNKS): header,
                int(MetadataType.BLOCK_CRCS): first.to_bytes(4, "big")
                + b"".join(h.block_crcs[first : first + per_page]),
            }
            for first in range(0, blocks, per_page)
        ]

    def _metadata_frames(self, h: TransferHandle, repeats: int) -> list[bytes]:
        """METADATA to send now: after the first pass, block CRC pages ride along,
        all of them once, then one page per later METADATA in rotation."""
        pages = self._block_pages(h) if h.primary_done.is_set() else []
        if not pages:
            return [encode_metadata(h.manifest)] * repeats

        def with_page(page: dict[int, bytes]) -> bytes:
            return encode_metadata(
                dataclasses.replace(h.manifest, metadata={**h.manifest.metadata, **page})
            )

        if not h.block_pages_burst:
            h.block_pages_burst = True
            return [encode_metadata(h.manifest)] * repeats + [with_page(p) for p in pages]
        page = pages[h.block_page_next % len(pages)]
        h.block_page_next += 1
        return [with_page(page)] * repeats

    def live_handles(self) -> list[TransferHandle]:
        with self.cv:
            return list(self.live.values())

    def find_live(self, remote_name: str) -> TransferHandle | None:
        with self.cv:
            return next(
                (h for h in self.live.values() if h.manifest.file_name == remote_name), None
            )

    def interrupt_transfer(self, handle: TransferHandle, *, resumable: bool = True) -> None:
        """Stop sending a file for now, saying nothing to the receiver.

        Unlike a cancel, the receiver keeps what it holds and later feedback
        for the file is not answered with a refusal. ``resumable`` False means
        what this attempt handed over may not have gone out at all, so the next
        one starts where this one did.
        """
        with self.cv:
            if handle.done.is_set() or handle.interrupted:
                return
            handle.interrupted = True
            if handle.primary_done.is_set():
                handle.resume_from = handle.manifest.total_chunks
            elif resumable:
                # The chunk in hand may not have left: send it again.
                handle.resume_from = max(handle.first_chunk, handle.cursor - 1)
            else:
                handle.resume_from = handle.first_chunk
            handle.cancel_event.set()
            handle.repair_cancel_event.set()
            handle.repeat_cancel_event.set()
            self.cv.notify_all()

    def withdrawn_ids(self) -> dict[bytes, str]:
        """Withdrawn transfer IDs and their remote file names, for handoff across replacement."""
        with self.cv:
            return dict(self._withdrawn_names)

    def cancel_transfer(self, handle: TransferHandle) -> None:
        """Stop sending a file on purpose: the receiver is told to drop it."""
        with self.cv:
            tid = handle.manifest.transfer_id
            self._withdrawn[tid] = 0.0
            self._withdrawn_names[tid] = handle.manifest.file_name
            while len(self._withdrawn) > 1024:
                evicted = next(iter(self._withdrawn))
                self._withdrawn.pop(evicted, None)
                self._withdrawn_names.pop(evicted, None)
            handle.cancelled = True
            handle.cancel_event.set()
            handle.repair_cancel_event.set()
            handle.repeat_cancel_event.set()
            self.cv.notify_all()
            announce = handle.metadata_sent
        if announce:
            # Tell the receiver now: if none of the file went out it has nothing
            # to ask for, so it would never hear the answer to a repair request.
            notice = encode_request_result(handle.manifest.transfer_id, ResultCode.CANCELLED)
            for _ in range(3):
                try:
                    self.tx.sendto(notice, self.destination)
                except OSError:
                    LOGGER.debug("cancellation notice not sent", exc_info=True)
                    break

    def release_unconfirmed(self, handle: TransferHandle) -> bool:
        """End a file that is only being repeated with nobody confirming it.

        It finishes as sent-unconfirmed. That frees the place of a file waiting
        to be replayed into a silent uplink (the caller may send it again later
        under the same ID), and ends repeated open-loop passes at once.
        """
        with self.cv:
            if handle.done.is_set() or not handle.primary_done.is_set() or handle.feedback_active:
                return False
            if handle.automatic_open_loop and handle.repeat_cursor > 0:
                return False  # let a replay pass that has started finish
            handle.released = True
            handle.repeat_cancel_event.set()
            self.cv.notify_all()
            return True

    def drain(self) -> list[SendResult]:
        return [h.wait() for h in list(self.handles)]

    def close(self, *, cancel: bool = False) -> None:
        if self._finished:
            return
        if cancel:
            with self.cv:
                for handle in self.live.values():
                    handle.cancel_event.set()
                    handle.repair_cancel_event.set()
                    handle.repeat_cancel_event.set()
            self.cancelled.set()
        self.drain()
        self._closed = True
        self.cancelled.set()
        for thread in self._threads:
            thread.join()
        self._finished = True
        if self.rx is not None:
            self.rx.close()
        if not self._shared:
            self.tx.close()
        if self._on_close is not None:
            self._on_close(self)

    @property
    def feedback_port(self) -> int:
        """The local port the peer's feedback should be sent to."""
        return int((self.rx or self.tx).getsockname()[1])

    @property
    def feedback_expected(self) -> bool:
        with self.cv:
            return self.config.enable_feedback or self._auto_feedback_active

    def can_revisit(self, handle: TransferHandle) -> bool:
        """Whether an incomplete result retains its destination and feedback policy."""
        with self.cv:
            return (
                handle.done.is_set()
                and handle.result is not None
                and handle.result.outcome == "incomplete"
                and self._path_versions.get(handle.manifest.file_name)
                == handle.manifest.transfer_id
                and (self.config.enable_feedback or self._auto_feedback_active)
            )

    def reap(self, *, retain_incomplete: bool = False) -> None:
        with self.cv:
            retired = [
                h
                for h in self.handles
                if h.done.is_set() and not (retain_incomplete and self.can_revisit(h))
            ]
            self._primary_total += sum(h.primary_chunks for h in retired)
            self._repair_total += sum(h.repaired_chunks for h in retired)
            self._fec_total += sum(h.fec_packets_sent for h in retired)
            self._repeated_total += sum(h.repeated_chunks for h in retired)
            self._repeat_passes_total += sum(h.repeat_passes for h in retired)
            retired_ids = {id(h) for h in retired}
            self.handles[:] = [h for h in self.handles if id(h) not in retired_ids]
            retained_names = {h.manifest.file_name for h in self.handles}
            self._path_versions = {
                name: tid for name, tid in self._path_versions.items() if name in retained_names
            }

    def reset_counters(self) -> None:
        """Zero cumulative session counters (for clean back-to-back lab runs)."""
        with self.cv:
            self._primary_total = 0
            self._repair_total = 0
            self._fec_total = 0
            self._repeated_total = 0
            self._repeat_passes_total = 0
            self.handles[:] = [h for h in self.handles if not h.done.is_set()]
            for h in self.handles:
                h.primary_chunks = 0
                h.repaired_chunks = 0
                h.fec_packets_sent = 0
                h.repeated_chunks = 0
                h.repeat_passes = 0

    def snapshot(self) -> dict[str, object]:
        with self.cv:
            current = max(
                (h for h in self.live.values() if not h.primary_done.is_set()),
                key=lambda h: h.priority,
                default=None,
            )
            primary = current.manifest.file_name if current is not None else None
            return {
                "primary": primary,
                "live_files": len(self.live),
                "live_bytes": sum(h.manifest.file_size for h in self.live.values()),
                "admission_available": len(self.live) < self.config.max_live_files
                and sum(h.manifest.file_size for h in self.live.values())
                < self.config.max_live_bytes,
                "repairing_files": sum(h.primary_done.is_set() for h in self.live.values()),
                "feedback": self.config.enable_feedback,
                "uplink_mode": (
                    "open_loop"
                    if not self.config.enable_feedback and not self._auto_feedback_active
                    else "uplink_lost"
                    if self.live and self.uplink.outage_since_s is not None
                    else "feedback"
                    if self.live
                    else "idle"
                ),
                "uplink_silence_s": max(
                    0.0,
                    time.monotonic() - max(self.uplink.last_rx_s, self.uplink.monitoring_since_s),
                ),
                "repeat_due_in_s": max(
                    0.0,
                    self.uplink.repeat_after_s - (time.monotonic() - self.uplink.outage_since_s),
                )
                if self.uplink.outage_since_s is not None
                else None,
                "repeated_chunks": self._repeated_total
                + sum(h.repeated_chunks for h in self.handles),
                "repeat_passes": self._repeat_passes_total
                + sum(h.repeat_passes for h in self.handles),
                "repair_policy": self.config.repair_policy,
                "repair_share": self.config.repair_share,
                "queued_requests": sum(len(h.requests) for h in self.live.values()),
                "oldest_request_s": max(
                    (time.monotonic() - r.queued_s for h in self.live.values() for r in h.requests),
                    default=0,
                ),
                "primary_chunks": self._primary_total + sum(h.primary_chunks for h in self.handles),
                "repair_chunks": self._repair_total + sum(h.repaired_chunks for h in self.handles),
                "fec_packets_sent": self._fec_total + sum(h.fec_packets_sent for h in self.handles),
                "fec": parse_fec_spec(self.config.fec).name,
            }

    def _finish(self, h: TransferHandle, outcome: str, reason: str = "") -> None:
        # Writer owns readers and terminal publication; called under cv.
        if h.done.is_set():
            return
        for request in h.requests:
            h.dedup.release(request.ranges)
        h.requests.clear()
        h.fec_pending_parities.clear()
        h.fec_block_chunks.clear()
        h.fec_block_start = -1
        h.stream.close()
        h.result = SendResult(
            h.manifest.transfer_id.hex(),
            h.manifest.total_chunks,
            h.repaired_chunks,
            h.repair_rounds,
            outcome == "verified_complete",
            outcome,
            repeated_chunks=h.repeated_chunks,
            fec_packets_sent=h.fec_packets_sent,
            reason=reason,
        )
        h.done.set()
        self.live.pop(h.manifest.transfer_id, None)
        limit = self._rate_limit(h)
        if limit is not None and all(
            (other := self._rate_limit(o)) is None or other[0] != limit[0]
            for o in self.live.values()
        ):
            self.sender._pacing.forget(limit[0])
        if outcome in {"verified_complete", "hash_mismatch"}:
            # Receiver has accepted and completed a newer transfer for this path;
            # older abandoned IDs for it no longer hold the path.
            stale = [
                tid
                for tid, name in self._withdrawn_names.items()
                if name == h.manifest.file_name
            ]
            for tid in stale:
                self._withdrawn_names.pop(tid, None)
                self._withdrawn.pop(tid, None)
        self._recent_ids[h.manifest.transfer_id] = None
        while len(self._recent_ids) > 1024:
            self._recent_ids.pop(next(iter(self._recent_ids)))
        self.paths.discard(h.manifest.file_name)
        LOGGER.info(
            "send done transfer_id=%s outcome=%s primary=%d repaired=%d rounds=%d",
            h.manifest.transfer_id.hex(),
            outcome,
            h.primary_chunks,
            h.repaired_chunks,
            h.repair_rounds,
        )
        self.cv.notify_all()

    def _receive(self) -> None:
        assert self.rx is not None
        while not self.cancelled.is_set():
            with self.cv:
                self._tick_uplink(time.monotonic())
            try:
                raw, addr = self.rx.recvfrom(65535)
            except SOCKET_TIMEOUT:
                continue
            except OSError:
                return
            self.handle_datagram(raw, addr)

    def handle_datagram(self, raw: bytes, addr: tuple[str, int]) -> None:
        """Apply one datagram from the peer: feedback, a refusal, or a beacon."""
        if addr[0] != self.destination[0]:
            return
        try:
            frame = decode_frame(raw)
            if frame.frame_type == FrameType.BEACON:
                self._heard_beacon(decode_beacon(frame.payload))
                return
            status = (
                try_decode_status(frame.payload) if frame.frame_type == FrameType.STATUS else None
            )
            tid = status.transfer_id if status else None
        except ValueError:
            return
        with self.cv:
            h = self.live.get(tid) if tid is not None else None
            if (
                h is None
                and tid is not None
                and status is not None
                and status.kind == StatusKind.TRANSFER
                and tid in self._withdrawn
            ):
                self._tell_withdrawn(tid, addr)
                return
            if not (self.config.enable_feedback or self.config.auto_feedback_discovery) or (
                status is not None
                and status.kind not in {StatusKind.TRANSFER, StatusKind.REQUEST_RESULT}
            ):
                return
            if h is None and tid not in self._recent_ids:
                return
            now = time.monotonic()
            self.uplink.received(now)
            if h is None or h.result is not None:
                return
            h.last_activity_s = h.last_feedback_s = now
            if self.config.auto_feedback_discovery and status is not None:
                h.feedback_active = True
                self._auto_feedback_active = True
                self.sender._remember_feedback(self.destination, True, h.last_activity_s)
            if status is None:
                return
            if status.kind == StatusKind.REQUEST_RESULT:
                self._refused(h, status.result)
                return
            # Defer cleanup to writer, which may currently be pacing/reading this file.
            if status.state in {TransferState.COMPLETE, TransferState.HASH_MISMATCH}:
                h.result = SendResult(
                    h.manifest.transfer_id.hex(),
                    h.manifest.total_chunks,
                    completed=status.state == TransferState.COMPLETE,
                    outcome="verified_complete"
                    if status.state == TransferState.COMPLETE
                    else "hash_mismatch",
                )
                h.cancel_event.set()
                h.repair_cancel_event.set()
                h.repeat_cancel_event.set()
            elif (
                status.state == TransferState.INCOMPLETE
                and status.missing_ranges
                and not h.stop_repairs
                and self.uplink.outage_since_s is None
            ):
                # Clamp now, before claiming: a request never gains speculative future work.
                frontier = max(h.cursor, h.repair_frontier)
                ranges = [
                    (max(0, a), min(b, frontier))
                    for a, b in merge_ranges(status.missing_ranges)
                    if min(b, frontier) > max(0, a)
                ]
                if (
                    ranges
                    and sum(len(x.requests) for x in self.live.values())
                    < self.config.repair_queue_max_pending_requests
                    and h.dedup.admit(ranges, h.last_activity_s)
                ):
                    indexes = iter(iter_range_chunks(ranges, frontier))
                    h.requests.append(_Request(ranges, indexes, next(indexes), h.last_activity_s))
            self.cv.notify_all()

    def _tell_withdrawn(
        self, tid: bytes, addr: tuple[str, int], *, min_interval: float = 1.0
    ) -> None:
        """Answer feedback for a cancelled transfer, at most once per interval."""
        now = time.monotonic()
        if now - self._withdrawn[tid] < min_interval:
            return
        self._withdrawn[tid] = now
        try:
            self.tx.sendto(encode_request_result(tid, ResultCode.CANCELLED), addr)
        except OSError:
            LOGGER.debug("cancellation notice for %s not sent", tid.hex(), exc_info=True)

    def _tell_withdrawn_for_path(
        self, file_name: str, addr: tuple[str, int], *, min_interval: float = 0.25
    ) -> None:
        """Re-send cancellation for any abandoned IDs that may still hold ``file_name``."""
        matching = [
            tid for tid, name in self._withdrawn_names.items() if name == file_name
        ]
        for tid in matching:
            if tid in self._withdrawn:
                self._tell_withdrawn(tid, addr, min_interval=min_interval)

    def _heard_beacon(self, beacon: NodeBeacon) -> None:
        """A peer beacon is evidence the return path works, not about one transfer."""
        if beacon.node_id == self.sender.node_id:
            return  # our own beacon reflected back
        with self.cv:
            if not (self.config.enable_feedback or self.config.auto_feedback_discovery):
                return
            if not self.live and not self._recent_ids:
                return
            now = time.monotonic()
            self._peer_heard_s = now
            self.uplink.received(now)
            self.cv.notify_all()

    def _node_beacon(self, now: float) -> bytes:
        heard = self._peer_heard_s
        if self._peer_heard_provider is not None:
            heard = max(heard, self._peer_heard_provider())
        return encode_beacon(
            NodeBeacon(
                self.sender.node_id,
                int(NodeCapability.SENDS | self.sender.extra_capabilities),
                peer_age_ms(heard, now),
                len(self.live),
            )
        )

    def _refused(self, h: TransferHandle, result: ResultCode | None) -> None:
        """End a transfer the receiver will not take; BUSY only means not yet."""
        if result == ResultCode.BUSY:
            self._tell_withdrawn_for_path(
                h.manifest.file_name, self.destination, min_interval=0.2
            )
            return
        if result in {None, ResultCode.ACCEPTED}:
            return
        assert result is not None
        LOGGER.warning(
            "transfer_id=%s file=%s refused by receiver: %s",
            h.manifest.transfer_id.hex(),
            h.manifest.file_name,
            result.name,
        )
        h.result = SendResult(
            h.manifest.transfer_id.hex(),
            h.manifest.total_chunks,
            completed=False,
            outcome="superseded" if result == ResultCode.SUPERSEDED else "refused",
            reason=result.name.lower(),
        )
        h.cancel_event.set()
        h.repair_cancel_event.set()
        h.repeat_cancel_event.set()
        self.cv.notify_all()

    def _control_deadline(self, h: TransferHandle, now: float) -> float:
        deadline = now + self.config.feedback_wait_s
        if h.primary_done.is_set() and (h.feedback_active or h.automatic_open_loop):
            if h.max_seconds > 0:
                deadline = min(deadline, h.started_s + h.max_seconds)
            if h.confirmation_until_s:
                deadline = min(deadline, h.confirmation_until_s)
            if not h.automatic_open_loop:
                deadline = min(deadline, h.last_activity_s + self.config.transfer_silence_timeout_s)
        return deadline

    def _metadata(self, h: TransferHandle, now: float) -> None:
        # Retire any abandoned transfer of the same path before offering the new one
        # (e.g. after a crashed writer whose withdrawal notices were lost in an outage).
        self._tell_withdrawn_for_path(h.manifest.file_name, self.destination, min_interval=0.5)
        h.manifest.metadata[int(MetadataType.PRIMARY_FRONTIER)] = max(
            h.cursor, h.repair_frontier
        ).to_bytes(4, "big")
        repeats = self.config.manifest_repeats if h.last_metadata_s == float("-inf") else 1
        frames = self._metadata_frames(h, repeats)
        deadline = self._control_deadline(h, now)
        self.cv.release()
        try:
            for repeat, raw in enumerate(frames):
                if not self.sender._sendto_with_interrupt(
                    sock=self.tx,
                    payload=raw,
                    destination=self.destination,
                    stop_requested=self._stopping,
                    stop_event=h.cancel_event,
                    deadline=deadline,
                ):
                    break
                h.metadata_sent = True
                now = time.monotonic()
                if (
                    repeat == 0
                    and self.config.beacon_interval_s > 0
                    and now >= self._beacon_ready_s
                    and now - h.last_beacon_s >= 2
                ):
                    self.sender._sendto_with_interrupt(
                        sock=self.tx,
                        payload=self._node_beacon(now),
                        destination=self.destination,
                        stop_requested=self._stopping,
                        stop_event=h.cancel_event,
                        deadline=deadline,
                    )
                    h.last_beacon_s = time.monotonic()
                    self._beacon_ready_s = h.last_beacon_s + 0.25
        finally:
            self.cv.acquire()
        h.last_metadata_s = time.monotonic()
        h.last_metadata_cursor = h.cursor

    def _open_loop_tail(self, h: TransferHandle) -> None:
        # Preserve the existing bounded open-loop redundancy pass. Primary EOF
        # remains a separate event; all DATA still uses this one paced writer.
        count = max(0, min(self.config.tail_redundancy_chunks, h.manifest.total_chunks))
        self.cv.release()
        try:
            for index in range(h.manifest.total_chunks - count, h.manifest.total_chunks):
                if self._stopping() or h.cancelled or h.interrupted:
                    break
                if not self._source_valid(h):
                    with self.cv:
                        self._finish(h, "source_changed")
                    break
                payload = os.pread(
                    h.stream.fileno(), h.manifest.chunk_size, index * h.manifest.chunk_size
                )
                limit = self._rate_limit(h)
                if limit is not None:
                    # Counted against its limit, but not waited for: the one
                    # writer serves every file and must not sleep for this one.
                    self.sender._pacing.charge(
                        limit[0], len(payload), limit[1], self._limit_burst(h)
                    )
                if not self.sender._sendto_with_interrupt(
                    sock=self.tx,
                    payload=encode_data_chunk(h.manifest.transfer_id, index, payload),
                    destination=self.destination,
                    stop_requested=self._stopping,
                    data_bytes=len(payload),
                    stop_event=h.cancel_event,
                ):
                    break
                h.dropped_chunks.discard(index)
        finally:
            self.cv.acquire()

    def _beacon(self, h: TransferHandle, now: float) -> None:
        interval = max(self.config.beacon_interval_s, 20 if h.primary_done.is_set() else 2)
        if (
            self.config.beacon_interval_s <= 0
            or now < self._beacon_ready_s
            or now - h.last_beacon_s < interval
        ):
            return
        raw = self._node_beacon(now)
        deadline = self._control_deadline(h, now)
        self.cv.release()
        try:
            self.sender._sendto_with_interrupt(
                sock=self.tx,
                payload=raw,
                destination=self.destination,
                stop_requested=self._stopping,
                stop_event=h.cancel_event,
                deadline=deadline,
            )
        finally:
            self.cv.acquire()
        h.last_beacon_s = time.monotonic()
        self._beacon_ready_s = h.last_beacon_s + 0.25

    @staticmethod
    def _source_valid(h: TransferHandle) -> bool:
        try:
            return (
                file_identity(h.source.stat()) == h.identity
                and file_identity(os.fstat(h.stream.fileno())) == h.identity
            )
        except OSError:
            return False

    def _limits(self, h: TransferHandle, now: float) -> bool:
        if not h.feedback_active and not h.automatic_open_loop:
            return False
        hard = h.started_s > 0 and h.max_seconds > 0 and now - h.started_s >= h.max_seconds
        total = h.max_rounds > 0 and h.repair_rounds >= h.max_rounds
        tail = h.max_tail_rounds > 0 and h.tail_rounds >= h.max_tail_rounds
        # Logical round caps allow a request already started to finish.
        active = bool(h.requests and h.requests[0].started)
        return hard or ((total or tail) and not active)

    def _replay_ready(self, h: TransferHandle, now: float) -> bool:
        # A started pass finishes; new passes of one file are spaced and bounded.
        limit = self.config.uplink_max_repeat_passes
        return h.repeat_cursor > 0 or (
            now >= h.next_repeat_s and (limit <= 0 or h.outage_repeat_passes < limit)
        )

    def _open_loop_repeats(self, h: TransferHandle) -> bool:
        """Whether a file sent with feedback off has another pass to come."""
        limit = self.config.open_loop_passes
        return (
            not h.feedback_active
            and not h.automatic_open_loop
            and h.manifest.total_chunks > 0
            and (h.repeat_cursor > 0 or limit == 0 or 1 + h.repeat_passes < limit)
        )

    def _replay_exhausted(self, h: TransferHandle, now: float) -> bool:
        # A prolonged outage would otherwise retain and replay a file forever.
        limit = self.config.uplink_max_repeat_passes
        return (
            limit > 0
            and h.automatic_open_loop
            and self.uplink.repeat_due(now)
            and h.repeat_cursor == 0
            and now >= h.next_repeat_s
            and (h.manifest.total_chunks == 0 or h.outage_repeat_passes >= limit)
        )

    def _write(self) -> None:
        while True:
            try:
                self._write_loop()
                return
            except OSError as exc:
                # Source reads are checked where they happen; this is the socket.
                # A route or an interface can go away and come back: the files
                # in flight end (their owners try again), and the session goes
                # on, or one bad moment would stop this node sending for good.
                LOGGER.error("send to %s:%d failed: %s", *self.destination, exc)
                with self.cv:
                    for h in list(self.live.values()):
                        self._finish(h, "cancelled" if self._stopping() else "network_error")
                if self.cancelled.wait(_SEND_ERROR_PAUSE_S):
                    return
            except BaseException:
                LOGGER.exception("sender session failed")
                self._abort("failed")
                return

    def _abort(self, outcome: str) -> None:
        with self.cv:
            self._closed = True
            self.failed = True  # the endpoint replaces a session that ended this way
            for h in list(self.live.values()):
                # A replacement session allocates new IDs. Retire the abandoned
                # receiver state before exposing this handle's terminal result.
                self.cancel_transfer(h)
                self._finish(h, "cancelled" if self._stopping() else outcome)

    def _tick_uplink(self, now: float) -> None:
        feedback_expected = self.config.enable_feedback or self._auto_feedback_active
        if self.live and feedback_expected and self.config.adaptive_feedback:
            available = self.uplink.tick(now)
            self._apply_feedback_state(available, not available)

    def _write_loop(self) -> None:
        while not self.cancelled.is_set():
            now = time.monotonic()
            if self.sender._feedback_provider is not None:
                self.set_feedback_enabled(self.sender._feedback_provider())
            with self.cv:
                self._tick_uplink(now)
                for h in list(self.live.values()):
                    if h.interrupted and not self._stopping():
                        self._finish(h, "interrupted")
                        continue
                    if self._stopping() or h.cancelled:
                        self._finish(h, "cancelled")
                        continue
                    if h.result is not None:
                        self._finish(h, h.result.outcome, h.result.reason)
                        continue
                    if h.released:
                        transmitted = h.metadata_sent and not h.dropped_chunks
                        self._finish(h, "sent_unconfirmed" if transmitted else "incomplete")
                        continue
                    if h.last_metadata_s == float("-inf") and not self._source_valid(h):
                        self._finish(h, "source_changed")
                        continue
                    if h.last_activity_s == 0:
                        h.last_activity_s = now
                    if self._limits(h, now):
                        h.stop_repairs = True
                        if h.primary_done.is_set() and h.confirmation_until_s == 0:
                            h.confirmation_until_s = (
                                now
                                + self.config.feedback_wait_s
                                * self.config.max_feedback_idle_timeouts
                            )
                            if h.max_seconds > 0:
                                h.confirmation_until_s = min(
                                    h.confirmation_until_s, h.started_s + h.max_seconds
                                )
                    if h.primary_done.is_set():
                        open_loop = not h.feedback_active and not h.automatic_open_loop
                        if self._replay_exhausted(h, now) or (
                            open_loop
                            and not self._open_loop_repeats(h)
                            and (
                                not self.config.auto_feedback_discovery
                                or now - h.primary_finished_s >= self.config.feedback_wait_s
                            )
                        ):
                            transmitted = h.metadata_sent and not h.dropped_chunks
                            self._finish(h, "sent_unconfirmed" if transmitted else "incomplete")
                            continue
                        if (h.confirmation_until_s and now >= h.confirmation_until_s) or (
                            not h.automatic_open_loop
                            and not self._open_loop_repeats(h)
                            and now - h.last_activity_s >= self.config.transfer_silence_timeout_s
                        ):
                            self._finish(h, "incomplete")
                            continue
                    period = (
                        self.config.feedback_wait_s
                        if h.primary_done.is_set()
                        else self.config.periodic_metadata_interval_s
                    )
                    if (
                        h.last_metadata_s == float("-inf")
                        or (period > 0 and now - h.last_metadata_s >= period)
                        or (
                            self.config.periodic_metadata_every_n_chunks > 0
                            and h.cursor - h.last_metadata_cursor
                            >= self.config.periodic_metadata_every_n_chunks
                        )
                    ):
                        self._metadata(h, now)
                    self._beacon(h, time.monotonic())
                pending = [h for h in self.live.values() if not h.primary_done.is_set()]
                # A file with nothing left to send (e.g. empty) finishes its first
                # pass at once, so priority can never hold it back.
                # Otherwise highest priority first; equal priorities keep submission order.
                # A file waiting on its own rate limit is passed over meanwhile, so
                # a slow transfer does not leave the link idle with others queued.
                primary = next(
                    (
                        h
                        for h in pending
                        if h.cursor >= h.manifest.total_chunks and not h.fec_pending_parities
                    ),
                    None,
                ) or max(
                    [h for h in pending if not self._held(h)],
                    key=lambda h: h.priority,
                    default=None,
                )
                repeating = False
                if primary is None:
                    outage = self.uplink.repeat_due(now)
                    replay = [
                        h
                        for h in self.live.values()
                        if h.manifest.total_chunks > 0
                        and not self._held(h)
                        and (
                            (
                                outage
                                and h.automatic_open_loop
                                and not h.stop_repairs
                                and self._replay_ready(h, now)
                            )
                            or (
                                self._open_loop_repeats(h)
                                and (h.repeat_cursor > 0 or now >= h.next_repeat_s)
                            )
                        )
                    ]
                    primary = (
                        self._repeat_context
                        if self._repeat_context in replay and self._repeat_quantum < 16
                        else None
                    )
                    if primary is None and replay:
                        self._repeat_rotation %= len(replay)
                        primary = replay[self._repeat_rotation]
                        self._repeat_rotation += 1
                        self._repeat_context, self._repeat_quantum = primary, 0
                    repeating = primary is not None
                if (
                    primary is not None
                    and not repeating
                    and primary.cursor >= primary.manifest.total_chunks
                    and not primary.fec_pending_parities
                ):
                    if not self._source_valid(primary):
                        self._finish(primary, "source_changed")
                        continue
                    if primary.started_s == 0:
                        primary.started_s = now
                    if primary.hasher is not None:
                        if primary.hashed_chunks != primary.manifest.total_chunks:
                            raise AssertionError("first pass skipped a chunk while hashing")
                        primary.manifest.sha256 = primary.hasher.digest()
                        primary.hasher = None
                    primary.primary_finished_s = time.monotonic()
                    primary.primary_done.set()
                    primary.last_metadata_s = float("-inf")
                    self._metadata(primary, now)
                    if not primary.feedback_active and not primary.automatic_open_loop:
                        if not primary.fec_spec.enabled:
                            self._open_loop_tail(primary)
                        primary.next_repeat_s = (
                            time.monotonic() + self.config.open_loop_pass_interval_s
                        )
                    self.cv.notify_all()
                    continue
                ready = [
                    h
                    for h in self.live.values()
                    if h.requests and h.feedback_active and not h.stop_repairs and not self._held(h)
                ]
                repair = (
                    self._repair_context
                    if self._repair_context in ready and self._quantum < 16
                    else None
                )
                if repair is None and ready:
                    self._rotation %= len(ready)
                    repair = ready[self._rotation]
                    self._rotation += 1
                    self._repair_context, self._quantum = repair, 0
                pbytes = (
                    (primary.manifest.chunk_size + WIRE_OVERHEAD)
                    if (primary is not None and primary.fec_pending_parities)
                    else self._chunk_bytes(
                        primary, primary.repeat_cursor if repeating else primary.cursor
                    )
                    if primary
                    else 0
                )
                rbytes = self._chunk_bytes(repair, repair.requests[0].next_chunk) if repair else 0
                use_repair = self.scheduler.choose(pbytes, rbytes)
                selected = repair if use_repair else primary
                if selected is None:
                    self.cv.wait(self._idle_wait())
                    continue
                h = selected
                if h.started_s == 0:
                    h.started_s = time.monotonic()
                request = h.requests[0] if use_repair else None
                fec_item = (
                    h.fec_pending_parities[0]
                    if (not use_repair and h.fec_pending_parities)
                    else None
                )
                cached_fec_block = (
                    list(h.fec_block_chunks)
                    if fec_item is not None
                    and h.fec_block_start == fec_item[0]
                    and len(h.fec_block_chunks) == fec_item[1]
                    else None
                )
                index = (
                    request.next_chunk
                    if request
                    else fec_item[0]
                    if fec_item is not None
                    else h.repeat_cursor
                    if repeating
                    else h.cursor
                )
                if request and not request.started:
                    request.started = True
                    request.during_primary = not h.primary_done.is_set()
                stop_event = (
                    h.repair_cancel_event
                    if use_repair
                    else h.repeat_cancel_event
                    if repeating
                    else h.cancel_event
                )
            # Never hold the feedback lock during pacing, source I/O, or socket backpressure.
            if not self._source_valid(h):
                with self.cv:
                    self._finish(h, "source_changed")
                continue
            if fec_item is not None:
                block_start, block_k, parity_index = fec_item
                chunk_size = h.manifest.chunk_size
                if cached_fec_block is not None:
                    block_chunks = cached_fec_block
                else:
                    try:
                        block_raw = os.pread(
                            h.stream.fileno(),
                            block_k * chunk_size,
                            block_start * chunk_size,
                        )
                    except OSError:
                        with self.cv:
                            self._finish(h, "source_changed")
                        continue
                    expected_total = min(
                        block_k * chunk_size,
                        h.manifest.file_size - block_start * chunk_size,
                    )
                    if len(block_raw) != expected_total:
                        with self.cv:
                            self._finish(h, "source_changed")
                        continue
                    block_chunks = [
                        block_raw[i * chunk_size : (i + 1) * chunk_size]
                        for i in range(block_k)
                    ]
                parity_bytes = encode_parity(
                    h.fec_spec.scheme, block_chunks, parity_index, chunk_size
                )
                limit = self._rate_limit(h)
                if limit is not None and not self.sender._pacing.take(
                    limit[0], len(parity_bytes), limit[1], self._limit_burst(h)
                ):
                    continue
                sent = self.sender._sendto_with_interrupt(
                    sock=self.tx,
                    payload=encode_fec_parity(
                        h.manifest.transfer_id,
                        block_start,
                        h.fec_spec.scheme,
                        block_k,
                        parity_index,
                        parity_bytes,
                    ),
                    destination=self.destination,
                    stop_requested=self._stopping,
                    data_bytes=len(parity_bytes),
                    stop_event=stop_event,
                    deadline=h.started_s + h.max_seconds
                    if repeating and h.max_seconds > 0
                    else None,
                )
                with self.cv:
                    if not sent:
                        if h.interrupted and not self._stopping():
                            self._finish(h, "interrupted")
                        elif self._stopping() or h.cancelled:
                            self._finish(h, "cancelled")
                        continue
                    h.last_activity_s = time.monotonic()
                    if h.fec_pending_parities and h.fec_pending_parities[0] == fec_item:
                        h.fec_pending_parities.popleft()
                    h.fec_packets_sent += 1
                    if not h.fec_pending_parities:
                        h.fec_block_chunks.clear()
                        h.fec_block_start = -1
                    if repeating:
                        self._repeat_quantum += 1
                        if (
                            h.repeat_cursor >= h.manifest.total_chunks
                            and not h.fec_pending_parities
                        ):
                            h.repeat_cursor = 0
                            h.repeat_passes += 1
                            if h.automatic_open_loop:
                                h.outage_repeat_passes += 1
                            else:
                                h.next_repeat_s = (
                                    h.last_activity_s + self.config.open_loop_pass_interval_s
                                )
                    self.cv.notify_all()
                if self.config.inter_packet_delay_s > 0:
                    end = time.monotonic() + self.config.inter_packet_delay_s
                    if repeating and h.max_seconds > 0:
                        end = min(end, h.started_s + h.max_seconds)
                    with self.cv:
                        while not self._stopping() and not stop_event.is_set():
                            remaining = end - time.monotonic()
                            if remaining <= 0:
                                break
                            self.cv.wait(min(0.05, remaining))
                continue
            try:
                payload = os.pread(
                    h.stream.fileno(), h.manifest.chunk_size, index * h.manifest.chunk_size
                )
            except OSError:
                with self.cv:
                    self._finish(h, "source_changed")
                continue
            expected = min(
                h.manifest.chunk_size, h.manifest.file_size - index * h.manifest.chunk_size
            )
            if len(payload) != expected:
                with self.cv:
                    self._finish(h, "source_changed")
                continue
            limit = self._rate_limit(h)
            if limit is not None and not self.sender._pacing.take(
                limit[0], len(payload), limit[1], self._limit_burst(h)
            ):
                continue  # its limit after all: the next turn goes to another file
            if (
                h.hasher is not None
                and not use_repair
                and not repeating
                and index == h.hashed_chunks
            ):
                h.hasher.update(payload)
                h.hashed_chunks += 1
            if not use_repair and not repeating:
                self._feed_block(h, index, payload)
            dropped = (
                not use_repair
                and not repeating
                and (
                    (
                        self.config.drop_every_nth_data > 0
                        and (index + 1) % self.config.drop_every_nth_data == 0
                    )
                    or random.random() < self.config.drop_rate
                )
            )
            sent = dropped or self.sender._sendto_with_interrupt(
                sock=self.tx,
                payload=encode_data_chunk(h.manifest.transfer_id, index, payload),
                destination=self.destination,
                stop_requested=self._stopping,
                data_bytes=len(payload),
                stop_event=stop_event,
                deadline=h.started_s + h.max_seconds
                if (use_repair or repeating) and h.max_seconds > 0
                else None,
            )
            with self.cv:
                if not sent:
                    if h.interrupted and not self._stopping():
                        self._finish(h, "interrupted")
                    elif self._stopping() or h.cancelled:
                        self._finish(h, "cancelled")
                    continue
                h.last_activity_s = time.monotonic()
                if dropped:
                    h.dropped_chunks.add(index)
                else:
                    h.dropped_chunks.discard(index)
                if request:
                    if not h.requests or h.requests[0] is not request:
                        h.repaired_chunks += 1
                        continue
                    if request.next_chunk == index:
                        if not getattr(request, "started", False):
                            raise AssertionError("unclaimed repair")
                        # Count once at first successful DATA, independent of quantum slicing.
                        if request.next_chunk == request.ranges[0][0]:
                            h.repair_rounds += 1
                            h.tail_rounds += int(not request.during_primary)
                        h.repaired_chunks += 1
                        self._quantum += 1
                        following = next(request.indexes, None)
                        if following is None:
                            h.dedup.complete(request.ranges, time.monotonic(), serviced=True)
                            h.requests.popleft()
                        else:
                            request.next_chunk = following
                elif repeating:
                    if h.repeat_cursor == 0 and h.automatic_open_loop:
                        h.next_repeat_s = h.last_activity_s + self.config.uplink_repeat_after_s
                    h.repeated_chunks += 1
                    h.repeat_cursor += 1
                    self._repeat_quantum += 1
                    if h.fec_spec.enabled:
                        self._queue_fec_if_block_end(h, index, payload, repeating=True)
                    if (
                        h.repeat_cursor >= h.manifest.total_chunks
                        and not h.fec_pending_parities
                    ):
                        h.repeat_cursor = 0
                        h.repeat_passes += 1
                        if h.automatic_open_loop:
                            h.outage_repeat_passes += 1
                        else:
                            h.next_repeat_s = (
                                h.last_activity_s + self.config.open_loop_pass_interval_s
                            )
                else:
                    h.cursor += 1
                    h.primary_chunks += int(not dropped)
                    if h.fec_spec.enabled:
                        self._queue_fec_if_block_end(h, index, payload, repeating=False)
                self.cv.notify_all()
            if self.config.inter_packet_delay_s > 0:
                end = time.monotonic() + self.config.inter_packet_delay_s
                if (use_repair or repeating) and h.max_seconds > 0:
                    end = min(end, h.started_s + h.max_seconds)
                with self.cv:
                    while not self._stopping() and not stop_event.is_set():
                        remaining = end - time.monotonic()
                        if remaining <= 0:
                            break
                        self.cv.wait(min(0.05, remaining))
        with self.cv:
            for h in list(self.live.values()):
                self._finish(h, "cancelled")

    @staticmethod
    def _queue_fec_if_block_end(
        h: TransferHandle,
        index: int,
        payload: bytes,
        *,
        repeating: bool,
    ) -> None:
        k = h.fec_spec.data_shards
        block_start = (index // k) * k
        block_k = min(k, h.manifest.total_chunks - block_start)
        if h.fec_block_start != block_start:
            if index == block_start:
                h.fec_block_start = block_start
                h.fec_block_chunks = [payload]
            else:
                h.fec_block_start = -1
                h.fec_block_chunks.clear()
        elif len(h.fec_block_chunks) == index - block_start:
            h.fec_block_chunks.append(payload)
        if index == block_start + block_k - 1:
            pass_index = h.fec_parity_pass + h.repeat_passes + (1 if repeating else 0)
            for parity_index in h.fec_spec.parity_indices_for_pass(block_k, pass_index):
                h.fec_pending_parities.append((block_start, block_k, parity_index))

    @staticmethod
    def _chunk_bytes(h: TransferHandle | None, index: int) -> int:
        if h is None:
            return 0
        return (
            min(h.manifest.chunk_size, h.manifest.file_size - index * h.manifest.chunk_size)
            + WIRE_OVERHEAD
        )
