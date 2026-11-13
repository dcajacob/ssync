"""Shared, cancellable payload budgets for concurrent DATA producers."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass

# A sleep ends a little late every time, and now and then much later. Time a
# sender spent held back here is owed to it, so the average meets the rate; a
# stall longer than this is forgiven rather than made up in one burst.
_CATCH_UP_S = 0.01


@dataclass
class _Budget:
    rate: int
    updated: float
    tokens: float = 0.0
    waiters: int = 0


class DataPacing:
    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._budgets: dict[tuple[str, int], _Budget] = {}

    def _budget(self, destination: tuple[str, int], rate_bps: int, now: float) -> _Budget:
        budget = self._budgets.get(destination)
        if budget is None or budget.rate != rate_bps:
            budget = self._budgets[destination] = _Budget(rate_bps, now)
        return budget

    @staticmethod
    def _accrue(budget: _Budget, now: float, capacity: float) -> None:
        """Credit the time since the last update.

        Idle time saves up at most ``capacity`` (one chunk). Time during which a
        sender was waiting is credited in full, up to the catch-up allowance,
        because that sender would have sent on time had it been woken on time.
        Credit owed that way lapses if it is not used within the allowance.
        """
        elapsed = max(0.0, now - budget.updated)
        earned = elapsed * budget.rate / 8
        budget.updated = now
        if budget.waiters:
            owed = capacity + _CATCH_UP_S * budget.rate / 8
            budget.tokens = min(owed, budget.tokens + earned)
        elif elapsed > _CATCH_UP_S:
            budget.tokens = min(capacity, budget.tokens + earned)
        else:
            budget.tokens = max(budget.tokens, min(capacity, budget.tokens + earned))

    def wait(
        self,
        destination: tuple[str, int],
        payload_bytes: int,
        rate_bps: int,
        burst_bytes: int,
        *,
        stop_requested: Callable[[], bool],
        deadline: float | None = None,
    ) -> bool:
        """Charge before sending, allowing at most one chunk of saved credit."""
        with self._condition:
            while True:
                now = time.monotonic()
                if stop_requested() or (deadline is not None and now >= deadline):
                    return False
                if rate_bps <= 0:
                    return True
                budget = self._budget(destination, rate_bps, now)
                capacity = max(payload_bytes, burst_bytes)
                self._accrue(budget, now, capacity)
                if budget.tokens + 1e-6 >= payload_bytes:
                    budget.tokens = max(0.0, budget.tokens - payload_bytes)
                    return True
                delay = min(0.05, (payload_bytes - budget.tokens) * 8 / rate_bps)
                if deadline is not None:
                    delay = min(delay, max(0.0, deadline - now))
                budget.waiters += 1
                try:
                    self._condition.wait(delay)
                    # However late the wake-up, the time held back here counts.
                    self._accrue(budget, time.monotonic(), capacity)
                finally:
                    budget.waiters -= 1

    def charge(
        self, destination: tuple[str, int], frame_bytes: int, rate_bps: int, burst_bytes: int
    ) -> None:
        """Account for bytes already sent to a destination outside this pacer.

        Control frames go out at once; charging them here makes later DATA to
        the same destination wait instead, so the link stays within its rate
        and control is never queued behind DATA. Credit may go negative.
        """
        if rate_bps <= 0 or frame_bytes <= 0:
            return
        with self._condition:
            now = time.monotonic()
            budget = self._budget(destination, rate_bps, now)
            self._accrue(budget, now, max(frame_bytes, burst_bytes))
            budget.tokens -= frame_bytes
