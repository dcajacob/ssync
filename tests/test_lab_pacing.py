from __future__ import annotations

import json
import socket
import threading
import time
from pathlib import Path

import pytest

from ssync.space_sync import lab_pacing
from ssync.space_sync.lab_pacing import WIRE_OVERHEAD_BYTES, LabPacer, LabRepairLink, link_rate_bps
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.types import SenderConfig


def test_link_rate_units() -> None:
    assert link_rate_bps(["rate", "500kbit"]) == 500_000
    assert link_rate_bps(["delay", "120ms", "rate", "50Mbit"]) == 50_000_000
    assert link_rate_bps(["rate", "1gbit"]) == 1_000_000_000
    assert link_rate_bps(["loss", "1%"]) == 0


def test_lab_pacer_interrupts_a_packet_wait_at_the_send_deadline(tmp_path: Path) -> None:
    pacer = LabPacer(tmp_path, ["rate", "1kbit"])
    sender = SpaceSyncSender(data_pacer=pacer)
    started = time.monotonic()
    assert not sender._pace_data(("127.0.0.1", 9000), 1200, deadline=started + 0.05)
    assert time.monotonic() - started < 0.4
    assert pacer.changes[-1]["link_bps"] == 1000


@pytest.mark.parametrize("streaming", [False, True])
def test_send_file_callback_interrupts_lab_pacing_without_a_deadline(
    tmp_path: Path, streaming: bool
) -> None:
    source = tmp_path / "source"
    source.write_bytes(b"x" * 100)
    cancelled, pacing = threading.Event(), threading.Event()
    pacer = LabPacer(tmp_path, [], cap_bps=800)

    def pace(size: int, stop_event: threading.Event | None) -> None:
        pacing.set()
        pacer(size, stop_event)

    sender = SpaceSyncSender(
        SenderConfig(
            streaming_repairs=streaming,
            enable_feedback=False,
            auto_feedback_discovery=False,
            chunk_size=100,
            manifest_repeats=1,
            tail_redundancy_chunks=0,
            beacon_interval_s=0,
        ),
        data_pacer=pace,
    )
    results = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as ground:
        ground.bind(("127.0.0.1", 0))
        thread = threading.Thread(
            target=lambda: results.append(
                sender.send_file(
                    source,
                    "127.0.0.1",
                    ground.getsockname()[1],
                    stop_requested=cancelled.is_set,
                )
            )
        )
        thread.start()
        try:
            assert pacing.wait(1)
            started = time.monotonic()
            cancelled.set()
            thread.join(0.5)
            assert not thread.is_alive()
            assert results[0].outcome == "cancelled"
            assert time.monotonic() - started < 0.4
        finally:
            cancelled.set()
            thread.join(2)


def test_repair_link_tracks_rate_delay_jitter_and_explicit_sender_cap(tmp_path: Path) -> None:
    link = LabRepairLink(
        tmp_path,
        ["rate", "20mbit", "delay", "180ms", "30ms"],
        ["rate", "128kbit", "delay", "320ms", "60ms"],
        1200,
        cap_bps=4_000_000,
    )
    initial = link()
    assert initial.payload_bps == 4_000_000
    assert initial.round_trip_s == pytest.approx(0.59)
    assert initial.return_bps == 128_000
    (tmp_path / "link.json").write_text(
        json.dumps(
            {
                "down_netem": ["rate", "2mbit", "delay", "0.5s"],
                "up_netem": ["rate", "64kbit", "delay", "200000us"],
            }
        )
    )
    changed = link()
    assert changed.payload_bps == pytest.approx(2_000_000 * 1200 / (1200 + WIRE_OVERHEAD_BYTES))
    assert changed.round_trip_s == pytest.approx(0.7)
    assert changed.return_bps == 64_000
    (tmp_path / "link.json").write_text("{")
    assert link() == changed


def test_lab_pacing_accounts_for_headers_and_explicit_payload_cap(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [10.0]
    monkeypatch.setattr(lab_pacing.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(
        lab_pacing.time, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay)
    )
    pacer = LabPacer(tmp_path, ["rate", "1mbit"])
    for _ in range(100):
        pacer(1200)
    assert clock[0] - 10 == pytest.approx(100 * (1200 + WIRE_OVERHEAD_BYTES) * 8 / 1e6)
    capped = LabPacer(tmp_path, ["rate", "50mbit"], cap_bps=1_000_000)
    before = clock[0]
    capped(1200)
    assert clock[0] - before == pytest.approx(1200 * 8 / 1e6)


def test_live_rate_changes_start_a_new_budget_and_interrupt_a_slow_wait(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    clock = [10.0]
    monkeypatch.setattr(lab_pacing.time, "monotonic", lambda: clock[0])

    def speed_up(delay: float) -> None:
        clock[0] += delay
        (tmp_path / "link.json").write_text(json.dumps({"down_netem": ["rate", "20mbit"]}))

    monkeypatch.setattr(lab_pacing.time, "sleep", speed_up)
    pacer = LabPacer(tmp_path, ["rate", "1kbit"])
    pacer(1200)
    assert clock[0] - 10 == pytest.approx(0.05)  # Not the old ten-second packet wait.
    pacer(1200)
    assert pacer.changes[-1]["link_bps"] == 20_000_000

    monkeypatch.setattr(
        lab_pacing.time, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay)
    )
    clock[0] += 0.1
    (tmp_path / "link.json").write_text(json.dumps({"down_netem": ["rate", "2mbit"]}))
    before = clock[0]
    pacer(1200)
    assert clock[0] - before == pytest.approx((1200 + WIRE_OVERHEAD_BYTES) * 8 / 2e6)
    assert [c["link_bps"] for c in pacer.changes] == [1000, 20_000_000, 2_000_000]
