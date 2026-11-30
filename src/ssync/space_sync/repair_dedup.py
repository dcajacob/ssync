"""Coalesce identical repair requests while queued, active, or recently serviced."""

from __future__ import annotations

import threading
from collections import OrderedDict
from dataclasses import field

from .compat import slotted_dataclass
from .ranges import merge_ranges
from .types import Range

MAX_RECENT_REPAIR_REQUESTS = 1024
Signature = tuple[Range, ...]


@slotted_dataclass
class RepairRequestDeduplicator:
    """One instance per transfer; different missing-range requests remain distinct."""

    cooldown_s: float
    suppressed_requests: int = 0
    _pending: set[Signature] = field(default_factory=set)
    _recent: OrderedDict[Signature, float] = field(default_factory=OrderedDict)
    _lock: threading.Lock = field(default_factory=threading.Lock)

    def admit(self, ranges: list[Range], now: float) -> bool:
        signature = tuple(merge_ranges(ranges))
        with self._lock:
            while self._recent:
                _, sent_s = next(iter(self._recent.items()))
                if now - sent_s < self.cooldown_s:
                    break
                self._recent.popitem(last=False)
            if signature in self._pending or signature in self._recent:
                self.suppressed_requests += 1
                return False
            self._pending.add(signature)
            return True

    def complete(self, ranges: list[Range], now: float, *, serviced: bool) -> None:
        signature = tuple(merge_ranges(ranges))
        with self._lock:
            self._pending.discard(signature)
            # Failed or partial bursts remain retryable. Start the cooldown at
            # completion, so copies queued during a slow send cannot replay it.
            if serviced and self.cooldown_s > 0:
                self._recent[signature] = now
                self._recent.move_to_end(signature)
                while len(self._recent) > MAX_RECENT_REPAIR_REQUESTS:
                    self._recent.popitem(last=False)

    def release(self, ranges: list[Range]) -> None:
        self.complete(ranges, 0, serviced=False)
