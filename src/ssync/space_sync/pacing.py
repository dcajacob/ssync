"""Shared, cancellable payload budgets for concurrent DATA producers."""

from __future__ import annotations

import threading
import time
from collections.abc import Callable
from dataclasses import dataclass


@dataclass
class _Budget:
    rate: int
    updated: float
    tokens: float = 0.0


class DataPacing:
    def __init__(self) -> None:
        self._condition = threading.Condition()
        self._budgets: dict[tuple[str, int], _Budget] = {}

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
                budget = self._budgets.get(destination)
                if budget is None or budget.rate != rate_bps:
                    budget = self._budgets[destination] = _Budget(rate_bps, now)
                capacity = max(payload_bytes, burst_bytes)
                budget.tokens = min(
                    capacity, budget.tokens + max(0.0, now - budget.updated) * rate_bps / 8
                )
                budget.updated = now
                if budget.tokens + 1e-6 >= payload_bytes:
                    budget.tokens = max(0.0, budget.tokens - payload_bytes)
                    return True
                delay = min(0.05, (payload_bytes - budget.tokens) * 8 / rate_bps)
                if deadline is not None:
                    delay = min(delay, max(0.0, deadline - now))
                self._condition.wait(delay)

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
            budget = self._budgets.get(destination)
            if budget is None or budget.rate != rate_bps:
                budget = self._budgets[destination] = _Budget(rate_bps, now)
            budget.tokens = min(
                max(frame_bytes, burst_bytes),
                budget.tokens + max(0.0, now - budget.updated) * rate_bps / 8,
            )
            budget.updated = now
            budget.tokens -= frame_bytes
