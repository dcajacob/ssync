"""Sequence and progress for repeat-until-stopped lab trials."""

from __future__ import annotations

from dataclasses import dataclass
from typing import Any

from .lab_payloads import PAYLOADS

CYCLE_PAYLOADS = (*PAYLOADS, "nested")


@dataclass
class LabCycle:
    enabled: bool = False
    run: int = 0
    index: int = 0
    round: int = 1
    completed: int = 0
    passed: int = 0
    failed: int = 0
    cancelled: int = 0
    already_received: int = 0
    error: str = ""
    next_at: float = 0.0

    def start(self, now: float) -> None:
        if self.enabled:
            return
        self.enabled = True
        self.run += 1
        self.index = 0
        self.round = 1
        self.completed = self.passed = self.failed = self.cancelled = 0
        self.already_received = 0
        self.error = ""
        self.next_at = now

    def stop(self, error: str = "") -> None:
        self.enabled = False
        self.error = error

    def upcoming(self) -> tuple[str, dict[str, int]]:
        return CYCLE_PAYLOADS[self.index], {
            "run": self.run,
            "pass": self.round,
            "step": self.index + 1,
            "steps": len(CYCLE_PAYLOADS),
        }

    def started(self) -> None:
        self.index = (self.index + 1) % len(CYCLE_PAYLOADS)
        if self.index == 0:
            self.round += 1

    def finished(
        self,
        info: dict[str, int] | None,
        success: bool,
        now: float,
        *,
        cancelled: bool = False,
        already_received: bool = False,
    ) -> None:
        if info is None or info["run"] != self.run:
            return
        self.completed += 1
        self.cancelled += int(cancelled)
        self.already_received += int(already_received and not cancelled)
        if not cancelled and not already_received:
            self.passed += int(success)
            self.failed += int(not success)

    def status(self, active: dict[str, int] | None) -> dict[str, Any]:
        return {
            "enabled": self.enabled,
            "run": self.run,
            "active": active,
            "next_payload": CYCLE_PAYLOADS[self.index],
            "next_pass": self.round,
            "next_step": self.index + 1,
            "steps": len(CYCLE_PAYLOADS),
            "completed": self.completed,
            "passed": self.passed,
            "failed": self.failed,
            "cancelled": self.cancelled,
            "already_received": self.already_received,
            "error": self.error,
        }
