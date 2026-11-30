"""Bounded, non-overlapping repair requests using the existing STATUS format."""

from __future__ import annotations

from dataclasses import field

from .compat import slotted_dataclass
from .frames import HEADER_STRUCT, STATUS_FIXED_STRUCT
from .ranges import RANGE_STRUCT, iter_range_chunks, merge_ranges, ranges_from_indexes
from .repair_window import RepairWindow
from .types import Range

MAX_REPAIR_STATUS_BYTES = 1200
# Even a retry containing only isolated holes must fit in one small datagram.
MAX_BATCH_CHUNKS = (
    MAX_REPAIR_STATUS_BYTES - HEADER_STRUCT.size - STATUS_FIXED_STRUCT.size
) // RANGE_STRUCT.size


@slotted_dataclass
class _Batch:
    pending: set[int]
    retry_at: float
    retries: int = 0
    sent_at: float = 0
    sampled: bool = False
    timer_started_s: float = 0
    not_before_s: float = 0
    queued_s: float = 0


@slotted_dataclass
class RepairPipeline:
    """The receiver owns synchronization; request state is deliberately ephemeral."""

    batches: list[_Batch] = field(default_factory=list)
    window: RepairWindow = field(default_factory=RepairWindow)
    feedback_queue: RepairPipeline | None = None
    _feedback_ready_s: float = 0
    _feedback_rate_bps: float = 0

    @property
    def pending_count(self) -> int:
        return sum(len(batch.pending) for batch in self.batches)

    def received(self, chunk: int, now: float, retry_timeout: float) -> None:
        for batch in self.batches:
            if chunk in batch.pending:
                if not batch.sampled:
                    self.window.response(now - batch.sent_at, queued_s=batch.queued_s)
                    batch.sampled = True
                batch.pending.remove(chunk)
                # Allow a slow, progressing response to drain before retrying.
                batch.retry_at = now + max(0.05, retry_timeout)
                batch.timer_started_s = now
                batch.not_before_s = 0
                batch.retries = 0
                break

    def requests(
        self,
        missing_ranges: list[Range],
        total_chunks: int,
        *,
        now: float,
        max_batches: int,
        batch_chunks: int,
        retry_timeout: float,
        request_budget: int | None = None,
        return_bps: float = 0,
        feedback_delay_s: float = 0,
        new_credit: int | None = None,
    ) -> list[list[Range]]:
        if request_budget is not None and request_budget <= 0:
            return []
        self.batches[:] = [batch for batch in self.batches if batch.pending]
        timeout = max(0.05, retry_timeout)
        emission_limit = max_batches if request_budget is None else max(1, request_budget)
        outgoing: list[list[Range]] = []
        for batch in self.batches:
            # Re-evaluate outstanding timers as measurements improve. Keep
            # the original timer origin and return-queue allowance;
            # resetting the origin each tick would postpone retries forever.
            batch.retry_at = max(
                batch.not_before_s,
                batch.timer_started_s + timeout,
            )
            if now >= batch.retry_at:
                ranges = ranges_from_indexes(list(batch.pending))
                outgoing.append(ranges)
                _, batch.not_before_s = self._reserve_feedback(
                    ranges, now, return_bps, feedback_delay_s
                )
                batch.retries += 1
                batch.retry_at = max(now + timeout, batch.not_before_s)
                batch.timer_started_s = now
                batch.sampled = True  # A retry makes response timing ambiguous.
                if len(outgoing) == emission_limit:
                    return outgoing

        outstanding = {chunk for batch in self.batches for chunk in batch.pending}
        limit = max(1, min(batch_chunks, MAX_BATCH_CHUNKS))
        capacity = max_batches * limit
        available = capacity - len(outstanding)
        if new_credit is not None:
            available = min(available, new_credit)
        missing = [
            (max(0, start), min(total_chunks, stop))
            for start, stop in merge_ranges(missing_ranges)
            if min(total_chunks, stop) > max(0, start)
        ]
        unrequested = sum(stop - start for start, stop in missing) - sum(
            0 <= chunk < total_chunks for chunk in outstanding
        )
        required = (
            min(limit, unrequested, max(0, available))
            if new_credit is not None
            else min(limit, unrequested)
        )
        if required <= 0 or available < required:
            return outgoing
        pending: set[int] = set()

        def enqueue() -> None:
            nonlocal pending, available, unrequested
            # Later packets share the constrained return queue. Stagger their
            # first retry deadlines instead of immediately repeating the window.
            ranges = ranges_from_indexes(list(pending))
            queued_s, not_before = self._reserve_feedback(ranges, now, return_bps, feedback_delay_s)
            self.batches.append(
                _Batch(
                    pending,
                    max(now + timeout, not_before),
                    sent_at=now,
                    timer_started_s=now,
                    not_before_s=not_before,
                    queued_s=queued_s,
                )
            )
            self.window.feedback(
                HEADER_STRUCT.size + STATUS_FIXED_STRUCT.size + len(ranges) * RANGE_STRUCT.size,
                len(pending),
            )
            outgoing.append(ranges)
            available -= len(pending)
            unrequested -= len(pending)
            pending = set()

        for chunk in iter_range_chunks(missing, total_chunks):
            if chunk in outstanding:
                continue
            pending.add(chunk)
            if len(pending) == required:
                enqueue()
                required = (
                    min(limit, unrequested, max(0, available))
                    if new_credit is not None
                    else min(limit, unrequested)
                )
                if len(outgoing) == emission_limit or required <= 0 or available < required:
                    break
        return outgoing

    def _reserve_feedback(
        self, ranges: list[Range], now: float, return_bps: float, feedback_delay_s: float
    ) -> tuple[float, float]:
        frame_bytes = (
            HEADER_STRUCT.size + STATUS_FIXED_STRUCT.size + len(ranges) * RANGE_STRUCT.size
        )
        return self.reserve_bytes(frame_bytes, now, return_bps, feedback_delay_s)

    def reserve_bytes(
        self, frame_bytes: int, now: float, return_bps: float, feedback_delay_s: float = 0
    ) -> tuple[float, float]:
        if self.feedback_queue is not None:
            return self.feedback_queue.reserve_bytes(frame_bytes, now, return_bps, feedback_delay_s)
        if return_bps <= 0:
            self._feedback_ready_s = now
            self._feedback_rate_bps = 0
            return 0, 0
        # A virtual serialization queue drains with time, independently of ACKs
        # and loss. Retain remaining bytes when the live return rate changes.
        queued_s = max(0, self._feedback_ready_s - now)
        if self._feedback_rate_bps > 0:
            queued_s *= self._feedback_rate_bps / return_bps
        self._feedback_ready_s = now + queued_s + frame_bytes * 8 / return_bps
        self._feedback_rate_bps = return_bps
        return queued_s, self._feedback_ready_s + feedback_delay_s + 0.25
