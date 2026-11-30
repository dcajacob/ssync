"""Peer-wide uplink loss, recovery hysteresis and delayed replay eligibility."""

from __future__ import annotations

import math

from .compat import slotted_dataclass


@slotted_dataclass
class UplinkHealth:
    loss_after_s: float = 5
    repeat_after_s: float = 30
    recovery_hold_s: float = 2
    last_rx_s: float = 0
    monitoring_since_s: float = 0
    outage_since_s: float | None = None
    recovering_since_s: float | None = None

    def __post_init__(self) -> None:
        if (
            not all(
                math.isfinite(x)
                for x in (self.loss_after_s, self.repeat_after_s, self.recovery_hold_s)
            )
            or self.loss_after_s <= 0
            or self.repeat_after_s < self.loss_after_s
            or self.recovery_hold_s < 0
        ):
            raise ValueError(
                "uplink timers must be finite: loss > 0, repeat >= loss, recovery >= 0"
            )

    def begin(self, now: float) -> None:
        if self.outage_since_s is None:
            self.monitoring_since_s = now

    def received(self, now: float) -> None:
        if self.outage_since_s is not None:
            if self.recovering_since_s is None or now - self.last_rx_s >= self.loss_after_s:
                self.recovering_since_s = now
            if now - self.recovering_since_s >= self.recovery_hold_s:
                self.outage_since_s = None
                self.recovering_since_s = None
        self.last_rx_s = now

    def tick(self, now: float) -> bool:
        origin = max(self.monitoring_since_s, self.last_rx_s)
        if now - origin >= self.loss_after_s:
            if self.outage_since_s is None:
                self.outage_since_s = origin
            self.recovering_since_s = None
        return self.outage_since_s is None

    def repeat_due(self, now: float) -> bool:
        return self.outage_since_s is not None and now - self.outage_since_s >= self.repeat_after_s

    def reset(self, now: float) -> None:
        self.last_rx_s = self.monitoring_since_s = now
        self.outage_since_s = self.recovering_since_s = None
