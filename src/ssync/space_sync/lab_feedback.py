"""Read the protocol mode acknowledged by the lab's profile controller."""

from __future__ import annotations

import json
import time
from pathlib import Path


class LabFeedback:
    def __init__(self, root: Path, fallback: bool) -> None:
        self.root = root
        self.enabled = fallback
        self.last_poll_s = float("-inf")

    def __call__(self) -> bool:
        now = time.monotonic()
        if now - self.last_poll_s >= 0.02:
            self.last_poll_s = now
            try:
                value = json.loads((self.root / "link.json").read_text()).get("feedback")
                if isinstance(value, bool):
                    self.enabled = value
            except (OSError, ValueError):
                pass
        return self.enabled
