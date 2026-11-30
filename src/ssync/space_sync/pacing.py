"""Shared, cancellable payload budgets for concurrent DATA producers."""

from __future__ import annotations

import logging
import socket
import threading
import time
from collections.abc import Callable, Hashable
from dataclasses import dataclass

LOGGER = logging.getLogger(__name__)

# A sleep ends a little late every time, and now and then much later. Time a
# sender spent held back here is owed to it, so the average meets the rate; a
# stall longer than this is forgiven rather than made up in one burst.
_CATCH_UP_S = 0.01
# The most link time a budget can owe for frames sent outside it.
_MAX_DEBT_S = 1.0


# A sender put to sleep on a full send buffer is woken once half of it has
# drained, and must be sending again before the rest does. Measured over Wi-Fi
# carrying about 850 Mbit/s: a buffer worth 1 ms of data reached 45 % of that
# rate, 5 ms 82 %, 10 ms 95 %, and 20 ms or more all of it.
_SEND_QUEUE_S = 0.02
MAX_SEND_BUFFER_BYTES = 4 * 1024 * 1024


def send_buffer_for_rate(rate_bps: int) -> int:
    """The send buffer that lets a sender keep up with ``rate_bps`` (0: no cap)."""
    if rate_bps <= 0:
        return MAX_SEND_BUFFER_BYTES
    return min(MAX_SEND_BUFFER_BYTES, int(rate_bps / 8 * _SEND_QUEUE_S))


def set_send_buffer(sock: socket.socket, requested_bytes: int | None, rate_bps: int) -> None:
    """Give this socket a send buffer deep enough for the rate it will send at.

    UDP gets none of TCP's automatic buffer sizing, and the kernel default
    (about 90 packets on Linux) holds a fast link to half its rate. A slow link
    wants the opposite: everything queued here is ahead of the next control
    frame, so the buffer grows only as far as the rate cap calls for.

    ``requested_bytes`` of None sizes it from ``rate_bps``; 0 leaves the kernel
    default. The default is never made smaller, and the kernel may grant less
    than was asked for (``net.core.wmem_max``).
    """
    wanted = send_buffer_for_rate(rate_bps) if requested_bytes is None else requested_bytes
    try:
        if wanted <= int(sock.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF)):
            return
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, wanted)
        effective = int(sock.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF))
    except OSError:
        LOGGER.debug("could not set SO_SNDBUF=%d", wanted, exc_info=True)
        return
    if effective < wanted:
        LOGGER.info(
            "requested SO_SNDBUF=%d but effective=%d (kernel cap); "
            "increase net.core.wmem_max to send faster on a fast link",
            wanted,
            effective,
        )
    else:
        LOGGER.info("send buffer SO_SNDBUF=%d for rate_bps=%d", effective, rate_bps)


def mark_packets(sock: socket.socket, dscp: int) -> None:
    """Put a DiffServ code point on everything this socket sends (0: none)."""
    if dscp <= 0:
        return
    try:
        sock.setsockopt(socket.IPPROTO_IP, socket.IP_TOS, dscp << 2)
    except OSError:
        LOGGER.debug("could not set DSCP %d", dscp, exc_info=True)


@dataclass
class _Budget:
    rate: int
    updated: float
    tokens: float = 0.0
    waiters: int = 0


class DataPacing:
    def __init__(self) -> None:
        self._condition = threading.Condition()
        # Keyed by destination for a node's cap, and by anything else that
        # names a budget of its own: a rate limit on one command's transfers.
        self._budgets: dict[Hashable, _Budget] = {}

    def _budget(self, destination: Hashable, rate_bps: int, now: float) -> _Budget:
        budget = self._budgets.get(destination)
        if budget is None:
            budget = self._budgets[destination] = _Budget(rate_bps, now)
        elif budget.rate != rate_bps:
            # Preserve accrued credit across rate updates rather than wiping to
            # zero, which would livelock concurrent handles sharing a group.
            budget.rate = rate_bps
            budget.updated = now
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
        destination: Hashable,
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

    def ready(self, key: Hashable, payload_bytes: int, rate_bps: int, burst_bytes: int) -> bool:
        """Whether ``wait`` would return at once. Takes nothing from the budget."""
        if rate_bps <= 0:
            return True
        with self._condition:
            now = time.monotonic()
            budget = self._budget(key, rate_bps, now)
            self._accrue(budget, now, max(payload_bytes, burst_bytes))
            return budget.tokens + 1e-6 >= payload_bytes

    def take(self, key: Hashable, payload_bytes: int, rate_bps: int, burst_bytes: int) -> bool:
        """Draw on a budget if it has enough, without waiting; False if it has not."""
        if rate_bps <= 0:
            return True
        with self._condition:
            now = time.monotonic()
            budget = self._budget(key, rate_bps, now)
            self._accrue(budget, now, max(payload_bytes, burst_bytes))
            if budget.tokens + 1e-6 < payload_bytes:
                return False
            budget.tokens = max(0.0, budget.tokens - payload_bytes)
            return True

    def delay(self, key: Hashable, payload_bytes: int, rate_bps: int, burst_bytes: int) -> float:
        """Seconds until ``take`` would succeed; 0 when it would now."""
        if rate_bps <= 0:
            return 0.0
        with self._condition:
            now = time.monotonic()
            budget = self._budget(key, rate_bps, now)
            self._accrue(budget, now, max(payload_bytes, burst_bytes))
            return max(0.0, (payload_bytes - budget.tokens) * 8 / rate_bps)

    def forget(self, key: Hashable) -> None:
        """Drop a budget nothing will draw on again."""
        with self._condition:
            self._budgets.pop(key, None)

    def charge(
        self, destination: Hashable, frame_bytes: int, rate_bps: int, burst_bytes: int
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
            # Owed, but never more than a second of the link: a long spell of
            # feedback must not hold back the first file sent after it.
            budget.tokens = max(budget.tokens - frame_bytes, -rate_bps / 8 * _MAX_DEBT_S)
