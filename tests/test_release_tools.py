from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[1]


@pytest.mark.parametrize(
    ("profile", "rate", "loss"),
    [
        ("leo_nominal", "50mbit", "0.2%"),
        ("leo_manual", "50mbit", "0.01%"),
        ("leo_stressed", "20mbit", "1.5%"),
        ("open_loop_harsh", "8mbit", "4.0%"),
    ],
)
def test_profile_selects_effective_values(profile: str, rate: str, loss: str) -> None:
    result = subprocess.run(
        ["bash", str(ROOT / "scripts/apply_tc_profile.sh"), "--profile", profile, "--show"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert f"down_rate={rate}" in result.stdout
    assert f"down_loss={loss}" in result.stdout


def test_profile_overrides_win_and_blackout_is_effective() -> None:
    result = subprocess.run(
        [
            "bash",
            str(ROOT / "scripts/apply_tc_profile.sh"),
            "--down-rate",
            "1mbit",
            "--profile",
            "leo_stressed",
            "--down-loss",
            "100%",
            "--up-loss",
            "100%",
            "--show",
        ],
        env={**os.environ, "PROFILE": "leo_manual"},
        capture_output=True,
        text=True,
        check=True,
    )
    assert "down_rate=1mbit" in result.stdout
    assert "down_loss=100%" in result.stdout and "up_loss=100%" in result.stdout
    assert "up_rate=128kbit" in result.stdout
