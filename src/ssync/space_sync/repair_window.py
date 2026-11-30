"""Estimate repair capacity and retry timing from bandwidth and feedback delay."""

from __future__ import annotations

import math
from collections import deque
from dataclasses import field

from .compat import slotted_dataclass
from .frames import HEADER_STRUCT, STATUS_FIXED_STRUCT
from .ranges import RANGE_STRUCT


@slotted_dataclass(frozen=True)
class RepairLink:
    payload_bps: float = 0
    round_trip_s: float = 0
    return_bps: float = 0

    def __post_init__(self) -> None:
        if any(
            not math.isfinite(value) or value < 0
            for value in (self.payload_bps, self.round_trip_s, self.return_bps)
        ):
            raise ValueError("repair link rates and delay must be finite and nonnegative")


@slotted_dataclass
class RepairWindow:
    rate_bps: float = 0
    selected_batches: int = 8
    selected_chunks: int = 0
    selected_rate_bps: float = 0
    selected_rtt_s: float = 0
    feedback_bytes_per_chunk: float = 8.25
    smoothed_rtt_s: float = 0
    rtt_variation_s: float = 0
    _sample_start: float | None = None
    _last_data: float | None = None
    _sample_bytes: int = 0
    _rates: deque[tuple[float, float]] = field(default_factory=deque)
    _delays: deque[float] = field(default_factory=lambda: deque(maxlen=32))

    def forward_data(self, payload_bytes: int, now: float) -> None:
        # A paused stream or the repair tail must not dilute the link estimate.
        if self._last_data is None or now - self._last_data > 0.5:
            self._sample_start = now
            self._sample_bytes = 0
        else:
            self._sample_bytes += payload_bytes
        self._last_data = now
        assert self._sample_start is not None
        elapsed = now - self._sample_start
        if elapsed >= 0.25:
            sample = self._sample_bytes * 8 / elapsed
            self._rates.append((now, sample))
            while self._rates and self._rates[0][0] < now - 2:
                self._rates.popleft()
            self.rate_bps = max(rate for _, rate in self._rates)
            self._sample_start = now
            self._sample_bytes = 0

    def response(self, delay_s: float, *, queued_s: float = 0) -> None:
        if math.isfinite(delay_s) and delay_s > 0:
            self._delays.append(delay_s)
            # The known return queue is protected by a separate batch deadline.
            # Do not carry that initial bulk-queue wait into the sparse tail's
            # retry estimate. Keep raw samples for unknown-link window sizing.
            delay_s = max(0.001, delay_s - queued_s)
            # SRTT/RTTVAR follow RFC 6298; retransmitted batches are excluded
            # by the pipeline because their response timing is ambiguous.
            if self.smoothed_rtt_s == 0:
                self.smoothed_rtt_s = delay_s
                self.rtt_variation_s = delay_s / 2
            else:
                self.rtt_variation_s = 0.75 * self.rtt_variation_s + 0.25 * abs(
                    self.smoothed_rtt_s - delay_s
                )
                self.smoothed_rtt_s += (delay_s - self.smoothed_rtt_s) / 8

    def retry_timeout(self, *, fallback_s: float, chunk_size: int, adaptive: bool) -> float:
        chunk_time = chunk_size * 8 / self.selected_rate_bps if self.selected_rate_bps > 0 else 0
        if not adaptive or self.smoothed_rtt_s == 0:
            return max(0.05, fallback_s, 2 * self.selected_rtt_s, 4 * chunk_time)
        # This is a UDP repair timer, not TCP's RTO: use a 100 ms floor,
        # including a 50 ms scheduling margin, rather than TCP's one second.
        # Live lab hints raise the floor immediately if propagation increases.
        return max(
            0.1,
            self.smoothed_rtt_s + max(0.05, 4 * self.rtt_variation_s),
            self.selected_rtt_s + 0.05,
            4 * chunk_time,
        )

    def feedback(self, frame_bytes: int, chunks: int) -> None:
        if chunks >= 32:
            sample = frame_bytes / chunks
            self.feedback_bytes_per_chunk = 0.75 * self.feedback_bytes_per_chunk + 0.25 * sample

    def select(
        self,
        *,
        chunk_size: int,
        batch_chunks: int,
        fallback_batches: int,
        max_batches: int,
        adaptive: bool,
        link: RepairLink | None = None,
    ) -> int:
        rate = link.payload_bps if link and link.payload_bps > 0 else self.rate_bps
        delay = link.round_trip_s if link else min(self._delays, default=0)
        return_bps = link.return_bps if link else 0
        if return_bps > 0:
            # Sparse holes need more feedback than contiguous missing ranges.
            rate = min(rate, return_bps * chunk_size / self.feedback_bytes_per_chunk)
            if link:
                frame_bytes = (
                    HEADER_STRUCT.size + STATUS_FIXED_STRUCT.size + RANGE_STRUCT.size * batch_chunks
                )
                delay += frame_bytes * 8 / return_bps
        batches = fallback_batches
        if adaptive and rate > 0 and (link is not None or delay > 0):
            demand = rate / (8 * max(1, chunk_size)) * (delay + 0.05) * 1.5 / batch_chunks
            batches = max_batches if demand >= max_batches else max(1, math.ceil(demand))
        batches = min(max_batches, max(1, batches))
        self.selected_batches = batches
        self.selected_chunks = batches * batch_chunks
        self.selected_rate_bps = max(0, rate)
        self.selected_rtt_s = max(0, delay)
        return batches
