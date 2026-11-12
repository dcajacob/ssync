"""Keep lab traffic paced to the live forward link without a fixed default cap."""

from __future__ import annotations

import json
import re
import threading
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .frames import DATA_FIXED_STRUCT, HEADER_STRUCT
from .repair_window import RepairLink

# DATA framing plus Ethernet, IPv4 and UDP, as seen by the lab's veth qdisc.
WIRE_OVERHEAD_BYTES = HEADER_STRUCT.size + DATA_FIXED_STRUCT.size + 14 + 20 + 8


def link_rate_bps(options: list[str]) -> int:
    if "rate" not in options:
        return 0
    index = options.index("rate") + 1
    if index >= len(options):
        return 0
    match = re.fullmatch(r"([\d.]+)([kmgt]?bit)", options[index], re.IGNORECASE)
    if match is None:
        return 0
    return int(
        float(match[1])
        * {"bit": 1, "kbit": 1e3, "mbit": 1e6, "gbit": 1e9, "tbit": 1e12}[match[2].lower()]
    )


def _link_delay_s(options: list[str], offset: int = 1) -> float:
    if "delay" not in options:
        return 0
    index = options.index("delay") + offset
    match = re.fullmatch(r"([\d.]+)(ns|us|ms|s)?", options[index]) if index < len(options) else None
    if match is None:
        return 0
    return float(match[1]) * {"ns": 1e-9, "us": 1e-6, "ms": 1e-3, "s": 1, None: 1}[match[2]]


class LabRepairLink:
    """Read the same acknowledged live settings used by the sender's pacer."""

    def __init__(
        self, root: Path, down: list[str], up: list[str], chunk_size: int, cap_bps: int = 0
    ):
        self.root, self.down, self.up = root, down, up
        self.chunk_size, self.cap_bps = chunk_size, cap_bps

    def __call__(self) -> RepairLink:
        try:
            state = json.loads((self.root / "link.json").read_text())
            self.down = state.get("down_netem", self.down)
            self.up = state.get("up_netem", self.up)
        except (OSError, ValueError):
            pass
        rate = link_rate_bps(self.down) * self.chunk_size / (self.chunk_size + WIRE_OVERHEAD_BYTES)
        if self.cap_bps > 0:
            rate = min(rate, self.cap_bps) if rate else self.cap_bps
        # Include a jitter allowance in the propagation budget; queued feedback
        # serialization is accounted for separately by the window controller.
        delay = sum(
            _link_delay_s(options, offset) for options in (self.down, self.up) for offset in (1, 2)
        )
        return RepairLink(rate, delay, link_rate_bps(self.up))


class LabPacer:
    def __init__(
        self,
        root: Path,
        down: list[str],
        cap_bps: int = 0,
        stop_requested: Callable[[], bool] | None = None,
    ) -> None:
        self.root = root
        self.cap_bps = cap_bps
        self.stop_requested = stop_requested or (lambda: False)
        self.changes: list[dict[str, Any]] = []
        self._rate = link_rate_bps(down)
        self._last_poll = float("-inf")
        self._deadline = 0.0
        self._last_used_rate: int | None = None
        self._lock = threading.Lock()

    def _refresh_rate(self, now: float) -> int:
        if now - self._last_poll >= 0.05:
            self._last_poll = now
            try:
                link = json.loads((self.root / "link.json").read_text())
                self._rate = link_rate_bps(link["down_netem"])
            except (OSError, ValueError, KeyError, TypeError):
                pass  # Keep the last acknowledged rate during a file update.
        return self._rate

    def __call__(self, payload_bytes: int, stop_event: threading.Event | None = None) -> None:
        # Forward DATA and repair workers share one pacing budget.
        with self._lock:
            now = time.monotonic()
            rate = self._refresh_rate(now)
            if rate != self._last_used_rate:
                self._deadline = now
                self._last_used_rate = rate
                self.changes.append({"time": time.time(), "link_bps": rate})
            duration = (payload_bytes + WIRE_OVERHEAD_BYTES) * 8 / rate if rate > 0 else 0.0
            if self.cap_bps > 0:
                duration = max(duration, payload_bytes * 8 / self.cap_bps)
            # Allow a small scheduling catch-up, never a whole transfer's saved credit.
            self._deadline = max(self._deadline, now - 0.01) + duration
            while self._deadline > now:
                if self.stop_requested() or (stop_event is not None and stop_event.is_set()):
                    return
                wait = min(0.05, self._deadline - now)
                if stop_event is None:
                    time.sleep(wait)
                else:
                    stop_event.wait(wait)
                now = time.monotonic()
                if self._refresh_rate(now) != rate:
                    # A low-to-high edit must interrupt an old, potentially long wait;
                    # a high-to-low edit must start a new budget rather than stall
                    # according to all bytes sent before the change.
                    self._deadline = now
                    return
