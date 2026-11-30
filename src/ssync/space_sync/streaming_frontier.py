"""Mature primary progress without mistaking a paused stream for its EOF."""

from __future__ import annotations

from collections import deque
from dataclasses import field

from .compat import slotted_dataclass


@slotted_dataclass
class PrimaryFrontier:
    advertised: int = 0
    observed: int = 0
    eligible: int = 0
    checkpoints: deque[tuple[float, int]] = field(default_factory=deque)

    def sample(self, observed: int, now: float) -> int:
        value = max(self.advertised, observed)
        if value > self.observed:
            self.observed = value
            # Called on the 50 ms timer, so at most eleven checkpoints survive.
            self.checkpoints.append((now, value))
        while self.checkpoints and now - self.checkpoints[0][0] >= 0.5:
            _, self.eligible = self.checkpoints.popleft()
        return self.eligible
