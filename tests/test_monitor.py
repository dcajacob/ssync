from __future__ import annotations

import asyncio
import json
import os
import socket
import time
from collections import deque
from pathlib import Path
from typing import Any

import pytest
from textual.widgets import Button, DataTable, Static

from ssync.space_sync.monitor import (
    _FILE_COLUMN_WIDTH,
    ConfirmDialog,
    FinishedTransfer,
    MonitorApp,
    TransferSnapshot,
    _autoselect_active_transfer_index,
    _autoselect_new_transfer_index,
    _estimate_overall_mode,
    _estimate_transfer_mode,
    _finished_transfer_from_event,
    _finished_transfers_text,
    _format_transfer_file_name,
    _merge_monitor_ipc_events,
    _outgoing_rate_bps,
    _position_meter,
    _read_transfer_snapshots,
    _record_finished_transfer,
    _repair_window_label,
    _stabilize_overall_mode,
)


def test_read_transfer_snapshots_parses_ranges(tmp_path: Path) -> None:
    output_dir = tmp_path / "rx"
    output_dir.mkdir(parents=True, exist_ok=True)
    journal_path = output_dir / ".ssync-journal.json"
    journal_path.write_text(
        json.dumps(
            {
                "transfers": [
                    {
                        "transfer_id_hex": "abc123",
                        "manifest": {
                            "file_name": "demo.bin",
                            "file_size": 1024,
                            "chunk_size": 128,
                            "total_chunks": 8,
                        },
                        "received_ranges": [[0, 2], [4, 6]],
                        "highest_chunk_seen": 3,
                        "last_chunk_seen": 1,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    snapshots = _read_transfer_snapshots(output_dir)
    assert len(snapshots) == 1
    snapshot = snapshots[0]
    assert snapshot.transfer_id_hex == "abc123"
    assert snapshot.received_chunks == 4
    assert snapshot.range_count == 2
    assert snapshot.received_ranges == [(0, 2), (4, 6)]
    assert snapshot.stream_cursor_chunk == 3
    assert snapshot.arrival_cursor_chunk == 1
    assert snapshot.last_beacon_tx_s == 0.0
    assert snapshot.last_beacon_rx_s == 0.0


def test_read_transfer_snapshots_parses_beacon_timestamps(tmp_path: Path) -> None:
    output_dir = tmp_path / "rx"
    output_dir.mkdir(parents=True, exist_ok=True)
    journal_path = output_dir / ".ssync-journal.json"
    journal_path.write_text(
        json.dumps(
            {
                "transfers": [
                    {
                        "transfer_id_hex": "beacon123",
                        "manifest": {
                            "file_name": "beacon.bin",
                            "file_size": 1024,
                            "chunk_size": 128,
                            "total_chunks": 8,
                        },
                        "received_ranges": [[0, 2]],
                        "highest_chunk_seen": 1,
                        "last_chunk_seen": 1,
                        "last_beacon_tx_s": 12.5,
                        "last_beacon_rx_s": 13.25,
                    }
                ]
            }
        ),
        encoding="utf-8",
    )
    snapshots = _read_transfer_snapshots(output_dir)
    assert len(snapshots) == 1
    snapshot = snapshots[0]
    assert snapshot.transfer_id_hex == "beacon123"
    assert snapshot.last_beacon_tx_s == 12.5
    assert snapshot.last_beacon_rx_s == 13.25


def test_estimate_transfer_mode_detects_feedback_backfill() -> None:
    snapshot = TransferSnapshot(
        transfer_id_hex="id",
        file_name="f.bin",
        file_size=2048,
        total_chunks=100,
        chunk_size=64,
        received_chunks=40,
        range_count=3,
        received_ranges=[(0, 10), (15, 30), (35, 50)],
        stream_cursor_chunk=20,
    )
    label, _style = _estimate_transfer_mode(snapshot)
    assert label == "FEEDBACK"


def test_estimate_overall_mode_promotes_if_any_transfer_has_backfill() -> None:
    backfill_snapshot = TransferSnapshot(
        transfer_id_hex="id-feedback",
        file_name="f.bin",
        file_size=2048,
        total_chunks=100,
        chunk_size=64,
        received_chunks=40,
        range_count=3,
        received_ranges=[(0, 10), (15, 30), (35, 50)],
        stream_cursor_chunk=20,
    )
    forward_only_snapshot = TransferSnapshot(
        transfer_id_hex="id-open",
        file_name="g.bin",
        file_size=1024,
        total_chunks=32,
        chunk_size=32,
        received_chunks=8,
        range_count=1,
        received_ranges=[(0, 8)],
        stream_cursor_chunk=7,
    )
    label, _style = _estimate_overall_mode([forward_only_snapshot, backfill_snapshot])
    assert label == "FEEDBACK"


def test_estimate_overall_mode_detects_feedback_from_backfill() -> None:
    snapshot = TransferSnapshot(
        transfer_id_hex="id-feedback",
        file_name="f.bin",
        file_size=2048,
        total_chunks=100,
        chunk_size=64,
        received_chunks=40,
        range_count=3,
        received_ranges=[(0, 10), (15, 30), (35, 50)],
        stream_cursor_chunk=20,
    )
    label, _style = _estimate_overall_mode([snapshot])
    assert label == "FEEDBACK"


def test_estimate_overall_mode_no_feedback_without_backfill() -> None:
    snapshot = TransferSnapshot(
        transfer_id_hex="id-no-feedback",
        file_name="f.bin",
        file_size=2048,
        total_chunks=100,
        chunk_size=64,
        received_chunks=20,
        range_count=1,
        received_ranges=[(0, 20)],
        stream_cursor_chunk=20,
    )
    label, _style = _estimate_overall_mode([snapshot])
    assert label == "NO-FEEDBACK"


def test_stabilize_overall_mode_holds_feedback_briefly_after_loss() -> None:
    displayed, since_s, last_feedback_s = _stabilize_overall_mode(
        displayed_mode=("NO-FEEDBACK", "yellow"),
        candidate_mode=("FEEDBACK", "magenta"),
        now_s=100.0,
        displayed_since_s=95.0,
        last_feedback_seen_s=float("-inf"),
    )
    assert displayed[0] == "FEEDBACK"


def test_autoselect_active_transfer_prefers_recent_activity() -> None:
    snapshots = [
        TransferSnapshot(
            transfer_id_hex="idle",
            file_name="idle.bin",
            file_size=1024,
            total_chunks=16,
            chunk_size=64,
            received_chunks=8,
            range_count=1,
            received_ranges=[(0, 8)],
            stream_cursor_chunk=7,
        ),
        TransferSnapshot(
            transfer_id_hex="active",
            file_name="active.bin",
            file_size=1024,
            total_chunks=16,
            chunk_size=64,
            received_chunks=10,
            range_count=2,
            received_ranges=[(0, 8), (9, 11)],
            stream_cursor_chunk=10,
        ),
    ]
    selected = _autoselect_active_transfer_index(
        snapshots,
        selected_index=0,
        activity_bytes={"active": 256},
        throughput_bps={"idle": 1000.0, "active": 500.0},
    )
    assert selected == 1


def test_autoselect_active_transfer_falls_back_to_throughput() -> None:
    snapshots = [
        TransferSnapshot(
            transfer_id_hex="slow",
            file_name="slow.bin",
            file_size=1024,
            total_chunks=16,
            chunk_size=64,
            received_chunks=12,
            range_count=1,
            received_ranges=[(0, 12)],
            stream_cursor_chunk=11,
        ),
        TransferSnapshot(
            transfer_id_hex="fast",
            file_name="fast.bin",
            file_size=1024,
            total_chunks=16,
            chunk_size=64,
            received_chunks=9,
            range_count=1,
            received_ranges=[(0, 9)],
            stream_cursor_chunk=8,
        ),
    ]
    selected = _autoselect_active_transfer_index(
        snapshots,
        selected_index=0,
        activity_bytes={},
        throughput_bps={"slow": 1000.0, "fast": 2000.0},
    )
    assert selected == 1


def test_autoselect_new_transfer_only_considers_new_ids() -> None:
    snapshots = [
        TransferSnapshot(
            transfer_id_hex="existing",
            file_name="existing.bin",
            file_size=1024,
            total_chunks=16,
            chunk_size=64,
            received_chunks=15,
            range_count=1,
            received_ranges=[(0, 15)],
            stream_cursor_chunk=14,
        ),
        TransferSnapshot(
            transfer_id_hex="new",
            file_name="new.bin",
            file_size=1024,
            total_chunks=16,
            chunk_size=64,
            received_chunks=1,
            range_count=1,
            received_ranges=[(0, 1)],
            stream_cursor_chunk=0,
        ),
    ]
    selected = _autoselect_new_transfer_index(
        snapshots,
        selected_index=0,
        new_transfer_ids={"new"},
        activity_bytes={"existing": 1024, "new": 64},
        throughput_bps={"existing": 1_000_000.0, "new": 10_000.0},
    )
    assert selected == 1


def test_autoselect_new_transfer_keeps_manual_selection_without_new_ids() -> None:
    snapshots = [
        TransferSnapshot(
            transfer_id_hex="a",
            file_name="a.bin",
            file_size=1024,
            total_chunks=16,
            chunk_size=64,
            received_chunks=8,
            range_count=1,
            received_ranges=[(0, 8)],
            stream_cursor_chunk=7,
        ),
        TransferSnapshot(
            transfer_id_hex="b",
            file_name="b.bin",
            file_size=1024,
            total_chunks=16,
            chunk_size=64,
            received_chunks=9,
            range_count=1,
            received_ranges=[(0, 9)],
            stream_cursor_chunk=8,
        ),
    ]
    selected = _autoselect_new_transfer_index(
        snapshots,
        selected_index=1,
        new_transfer_ids=set(),
        activity_bytes={"a": 1000, "b": 0},
        throughput_bps={"a": 2000.0, "b": 1000.0},
    )
    assert selected == 1


def test_merge_monitor_ipc_beacon_event_updates_snapshot() -> None:
    snapshot = TransferSnapshot(
        transfer_id_hex="abc123",
        file_name="demo.bin",
        file_size=1024,
        total_chunks=8,
        chunk_size=128,
        received_chunks=2,
        range_count=1,
        received_ranges=[(0, 2)],
        stream_cursor_chunk=1,
        last_beacon_tx_s=0.0,
        last_beacon_rx_s=0.0,
    )
    merged = _merge_monitor_ipc_events(
        [snapshot],
        [{"type": "beacon_rx", "transfer_id_hex": "abc123", "ts_s": 42.0}],
    )
    assert len(merged) == 1
    assert merged[0].last_beacon_rx_s == 42.0


def test_monitor_merges_live_adaptive_window_updates() -> None:
    snapshots = _merge_monitor_ipc_events(
        [],
        [
            {
                "type": "transfer_update",
                "transfer_id_hex": "window",
                "repair_window_batches": 15,
                "repair_window_chunks": 2190,
                "repair_window_rtt_s": 0.665,
                "adaptive_repair_window": True,
                "repair_retry_timeout_s": 0.75,
                "adaptive_repair_timeout": True,
            }
        ],
    )
    assert snapshots[0].repair_window_batches == 15
    assert snapshots[0].repair_window_chunks == 2190
    assert snapshots[0].adaptive_repair_window
    assert snapshots[0].repair_retry_timeout_s == 0.75
    assert "retry auto 750ms" in _repair_window_label(snapshots[0])
    _merge_monitor_ipc_events(
        snapshots,
        [
            {
                "type": "transfer_update",
                "transfer_id_hex": "window",
                "repair_window_batches": 2,
                "repair_window_chunks": 292,
                "repair_window_rtt_s": 0.1,
                "repair_retry_timeout_s": 0.2,
            }
        ],
    )
    assert snapshots[0].repair_window_batches == 2
    assert snapshots[0].repair_window_chunks == 292
    assert snapshots[0].repair_window_rtt_s == 0.1
    assert "retry auto 200ms" in _repair_window_label(snapshots[0])


def test_reset_baseline_prevents_pre_reset_repairs_from_resurrecting() -> None:
    """After pressing 'r', pre-reset repairs should not reappear when an
    active transfer completes and retires into cumulative_repairs."""
    transfer_a = TransferSnapshot(
        transfer_id_hex="aaa",
        file_name="a.bin",
        file_size=1024,
        total_chunks=16,
        chunk_size=64,
        received_chunks=12,
        range_count=1,
        received_ranges=[(0, 12)],
        stream_cursor_chunk=11,
        backfill_chunks=5,
    )
    transfer_b = TransferSnapshot(
        transfer_id_hex="bbb",
        file_name="b.bin",
        file_size=2048,
        total_chunks=32,
        chunk_size=64,
        received_chunks=20,
        range_count=1,
        received_ranges=[(0, 20)],
        stream_cursor_chunk=19,
        backfill_chunks=3,
    )
    snapshots = [transfer_a, transfer_b]

    last_backfill_by_id: dict[str, int] = {
        "aaa": 5,
        "bbb": 3,
    }
    cumulative_repairs = 0

    backfill_baseline_by_id = {s.transfer_id_hex: s.backfill_chunks for s in snapshots}
    last_backfill_by_id = dict(backfill_baseline_by_id)

    assert last_backfill_by_id == {"aaa": 5, "bbb": 3}
    assert backfill_baseline_by_id == {"aaa": 5, "bbb": 3}

    last_backfill_by_id["aaa"] = 7

    stale_ids = {"aaa"}
    for stale_id in stale_ids:
        raw = last_backfill_by_id.pop(stale_id, 0)
        baseline = backfill_baseline_by_id.pop(stale_id, 0)
        cumulative_repairs += max(0, raw - baseline)

    assert cumulative_repairs == 2
    assert "aaa" not in last_backfill_by_id
    assert "aaa" not in backfill_baseline_by_id

    active_backfill = sum(
        max(0, s.backfill_chunks - backfill_baseline_by_id.get(s.transfer_id_hex, 0))
        for s in [transfer_b]
    )
    assert active_backfill == 0


def test_reset_preserves_last_backfill_for_immediate_retirement() -> None:
    """If a transfer disappears right after reset, its post-reset repairs
    should still be tracked correctly (raw - baseline = 0, not negative)."""
    backfill_baseline_by_id = {"x": 10}
    last_backfill_by_id = dict(backfill_baseline_by_id)
    cumulative_repairs = 0

    raw = last_backfill_by_id.pop("x", 0)
    baseline = backfill_baseline_by_id.pop("x", 0)
    cumulative_repairs += max(0, raw - baseline)

    assert cumulative_repairs == 0


def test_format_transfer_file_name_scrolls_only_when_highlighted() -> None:
    long_name = "abcdefghijklmnopqrstuvwxyz0123456789-extra-long.bin"

    plain = _format_transfer_file_name(
        long_name,
        highlighted=False,
        now_s=0.0,
    )
    assert plain.plain == long_name

    scrolled_a = _format_transfer_file_name(
        long_name,
        highlighted=True,
        now_s=0.0,
    )
    scrolled_b = _format_transfer_file_name(
        long_name,
        highlighted=True,
        now_s=1.0,
    )

    assert len(scrolled_a.plain) == _FILE_COLUMN_WIDTH
    assert len(scrolled_b.plain) == _FILE_COLUMN_WIDTH
    assert scrolled_a.plain != scrolled_b.plain
    assert "\n" not in scrolled_a.plain
    assert "\n" not in scrolled_b.plain


def test_merge_monitor_ipc_terminal_event_removes_snapshot() -> None:
    snapshot = TransferSnapshot(
        transfer_id_hex="abc123",
        file_name="demo.bin",
        file_size=1024,
        total_chunks=8,
        chunk_size=128,
        received_chunks=2,
        range_count=1,
        received_ranges=[(0, 2)],
        stream_cursor_chunk=1,
    )
    merged = _merge_monitor_ipc_events(
        [snapshot],
        [{"type": "transfer_terminal", "transfer_id_hex": "abc123"}],
    )
    assert merged == []


def _write_monitor_journal(output_dir: Path, counts: list[int], total_chunks: int = 16) -> None:
    output_dir.mkdir(exist_ok=True)
    (output_dir / ".ssync-journal.json").write_text(
        json.dumps(
            {
                "transfers": [
                    {
                        "transfer_id_hex": f"id{i}",
                        "manifest": {
                            "file_name": f"file-{i}.bin",
                            "file_size": total_chunks * 64,
                            "chunk_size": 64,
                            "total_chunks": total_chunks,
                        },
                        "received_ranges": [[0, count]],
                        "last_chunk_seen": count - 1,
                        "backfill_chunks": count,
                    }
                    for i, count in enumerate(counts)
                ]
            }
        )
    )


def test_textual_monitor_refresh_navigation_and_resize(tmp_path: Path) -> None:
    async def scenario() -> None:
        _write_monitor_journal(tmp_path, [1] * 7)
        app = MonitorApp(tmp_path, refresh_interval_s=0.1)
        async with app.run_test(size=(140, 45)) as pilot:
            table = app.query_one(DataTable)
            assert table.row_count == 7
            assert app.selected_index == 6  # New transfers select the latest candidate.
            await pilot.press(*(["k"] * 6))
            assert app.selected_index == 0
            await pilot.press(*(["j"] * 6))
            assert app.selected_index == 6
            assert table.cursor_row == 6
            assert table.scroll_y > 0
            assert "file-6.bin" in str(app.query_one("#detail", Static).render())
            await pilot.press("up", "k")
            assert app.selected_index == 4
            _write_monitor_journal(tmp_path, [2] * 7)
            await pilot.pause(0.2)
            assert app.selected_index == 4
            assert "2/16" in str(table.get_cell("id4", "Chunks"))
            assert app.throughput_bps["id4"] > 0
            app.transfer_history["id4"] = deque([(time.monotonic() - 5, 128)])
            app.refresh_transfers()
            assert app.throughput_bps["id4"] == 0
            _write_monitor_journal(tmp_path, [2] * 8)
            app.refresh_transfers()
            assert app.selected_index == 7
            await pilot.press("k")
            journal = tmp_path / ".ssync-journal.json"
            raw = json.loads(journal.read_text())
            raw["transfers"].pop(0)
            journal.write_text(json.dumps(raw))
            app.refresh_transfers()
            assert app.snapshots[app.selected_index].transfer_id_hex == "id6"
            await pilot.resize_terminal(60, 24)
            await pilot.pause()
            assert app.query_one("#detail", Static).size.width <= 60
            # Mouse/native table selection updates the selected detail too.
            table.move_cursor(row=1)
            await pilot.pause()
            assert app.selected_index == 1
            await pilot.press("q")
        assert not app.is_running

    asyncio.run(scenario())


def test_textual_monitor_reset_and_retirement(tmp_path: Path) -> None:
    async def scenario() -> None:
        _write_monitor_journal(tmp_path, [5, 3])
        app = MonitorApp(tmp_path, refresh_interval_s=60)
        async with app.run_test() as pilot:
            await pilot.press("r")
            assert app.backfill_baseline_by_id == {"id0": 5, "id1": 3}
            assert "Counters reset" in str(app.query_one("#status", Static).render())
            _write_monitor_journal(tmp_path, [7, 3])
            app.refresh_transfers()
            _write_monitor_journal(tmp_path, [])
            app.refresh_transfers()
            assert app.cumulative_repairs == 2
            assert app.query_one(DataTable).row_count == 0
            assert "No active transfer" in str(app.query_one("#detail", Static).render())
            await pilot.press("r")
            assert app.cumulative_repairs == 0

    asyncio.run(scenario())


def test_chunk_bitmap_paging_follow_resize_and_transfer_selection(tmp_path: Path) -> None:
    async def scenario() -> None:
        _write_monitor_journal(tmp_path, [10000], total_chunks=223697)
        app = MonitorApp(tmp_path, refresh_interval_s=60)
        async with app.run_test(size=(140, 45)) as pilot:
            await pilot.pause(0.2)

            async def click(selector: str) -> None:
                app.query_one(selector, Button).scroll_visible(animate=False, immediate=True)
                await pilot.pause(0.25)  # Buttons ignore clicks during their active animation.
                assert await pilot.click(selector)

            page = app.chunk_map_page
            assert page is not None and page.start <= 9999 < page.stop
            assert app.chunk_map_follow
            assert "One pixel = one chunk" in str(app.query_one("#detail", Static).render())
            # Fast IPC counters can be ahead of the exact journal ranges.
            app.snapshots[0].arrival_cursor_chunk = page.stop + 10
            app.update_detail()
            assert app.chunk_map_page is not None
            assert app.chunk_map_page.start <= 9999 < app.chunk_map_page.stop
            app.snapshots[0].arrival_cursor_chunk = 9999
            await click("#chunks-prev")
            earlier = app.chunk_map_page
            assert earlier is not None and earlier.number == page.number - 1
            assert not app.chunk_map_follow
            _write_monitor_journal(tmp_path, [20000], total_chunks=223697)
            app.refresh_transfers()
            assert app.chunk_map_page == earlier  # Live progress doesn't move a held page.
            await click("#chunks-next")
            assert app.chunk_map_page is not None
            assert app.chunk_map_page.number == earlier.number + 1
            await click("#chunks-follow")
            assert app.chunk_map_follow
            assert app.chunk_map_page.start <= 19999 < app.chunk_map_page.stop
            followed_page = app.chunk_map_page
            await click("#chunks-follow")
            assert app.chunk_map_page == followed_page
            anchor = app.chunk_map_anchor
            await pilot.resize_terminal(100, 32)
            await pilot.pause()
            assert not app.chunk_map_follow
            assert app.chunk_map_page.start <= anchor < app.chunk_map_page.stop
            _write_monitor_journal(tmp_path, [20000, 15000], total_chunks=223697)
            app.refresh_transfers()
            assert app.snapshots[app.selected_index].transfer_id_hex == "id1"
            assert app.chunk_map_follow
            assert app.chunk_map_page.start <= 14999 < app.chunk_map_page.stop
            _write_monitor_journal(tmp_path, [0], total_chunks=0)
            app.refresh_transfers()
            assert "No DATA chunks" in str(app.query_one("#detail", Static).render())
            for selector in ("#chunks-prev", "#chunks-next", "#chunks-follow"):
                assert app.query_one(selector, Button).disabled

    asyncio.run(scenario())


@pytest.mark.parametrize("late_terminal", [False, True])
@pytest.mark.parametrize("reset", [False, True])
def test_textual_monitor_keeps_final_backfills(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    late_terminal: bool,
    reset: bool,
) -> None:
    events: list[dict[str, object]] = []

    def drain(_sock: socket.socket | None) -> list[dict[str, object]]:
        batch = list(events)
        events.clear()
        return batch

    monkeypatch.setattr("ssync.space_sync.monitor._drain_monitor_ipc_events", drain)

    async def scenario() -> None:
        _write_monitor_journal(tmp_path, [5])
        app = MonitorApp(tmp_path, refresh_interval_s=60)
        async with app.run_test():
            if reset:
                app.action_reset_counters()
            _write_monitor_journal(tmp_path, [7])
            app.refresh_transfers()
            _write_monitor_journal(tmp_path, [])
            if late_terminal:
                # Finalizing transfers disappear from the journal before hashing
                # finishes, so the terminal event can arrive a later refresh.
                app.refresh_transfers()
                assert app.cumulative_repairs == (2 if reset else 7)
            terminal = {
                "type": "transfer_terminal",
                "transfer_id_hex": "id0",
                "backfill_chunks": 9,
            }
            events.append(terminal)
            app.refresh_transfers()
            assert app.snapshots == []
            assert app.cumulative_repairs == (4 if reset else 9)
            # Repeated terminal notifications must not add the total twice,
            # including after a counter reset.
            events.append(terminal)
            app.refresh_transfers()
            assert app.cumulative_repairs == (4 if reset else 9)
            app.action_reset_counters()
            events.append(terminal)
            app.refresh_transfers()
            assert app.cumulative_repairs == 0

    asyncio.run(scenario())


def test_textual_monitor_counts_backfills_for_transfer_between_refreshes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[dict[str, object]] = []

    def drain(_sock: socket.socket | None) -> list[dict[str, object]]:
        batch = list(events)
        events.clear()
        return batch

    monkeypatch.setattr("ssync.space_sync.monitor._drain_monitor_ipc_events", drain)

    async def scenario() -> None:
        app = MonitorApp(tmp_path, refresh_interval_s=60)
        async with app.run_test():
            events.extend(
                [
                    {"type": "transfer_update", "transfer_id_hex": "short", "backfill_chunks": 1},
                    {"type": "transfer_terminal", "transfer_id_hex": "short", "backfill_chunks": 3},
                ]
            )
            app.refresh_transfers()
            assert app.snapshots == []
            assert app.cumulative_repairs == 3

    asyncio.run(scenario())


def test_textual_monitor_clear_requires_confirmation(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    requests: list[Path] = []
    monkeypatch.setattr("ssync.space_sync.monitor.write_clear_request", requests.append)

    async def scenario() -> None:
        app = MonitorApp(tmp_path, refresh_interval_s=60)
        async with app.run_test(size=(120, 40)) as pilot:
            await pilot.press("x")
            assert isinstance(app.screen, ConfirmDialog) and requests == []
            # The safe answer has the focus, and Escape or a click outside also keeps.
            await pilot.press("enter")
            assert not isinstance(app.screen, ConfirmDialog) and requests == []
            await pilot.press("x", "escape")
            assert not isinstance(app.screen, ConfirmDialog) and requests == []
            await pilot.press("x", "x", "r", "q")  # keys do not reach the monitor behind it
            assert isinstance(app.screen, ConfirmDialog) and app.is_running
            await pilot.click(offset=(1, 1))
            assert not isinstance(app.screen, ConfirmDialog) and requests == []
            await pilot.press("x")
            await pilot.click("#yes")
            assert requests == [tmp_path]
            assert "Clear requested" in str(app.query_one("#status", Static).render())
            app.status_message_until_s = 0
            app.refresh_transfers()
            assert app.status_message is None

    asyncio.run(scenario())


def test_textual_monitor_clear_failure(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    def fail_clear(_path: Path) -> None:
        raise OSError("read-only output")

    monkeypatch.setattr("ssync.space_sync.monitor.write_clear_request", fail_clear)

    async def scenario() -> None:
        _write_monitor_journal(tmp_path, [3])
        app = MonitorApp(tmp_path, refresh_interval_s=60)
        async with app.run_test() as pilot:
            await pilot.press("x")
            await pilot.click("#yes")
            assert app.query_one(DataTable).row_count == 1
            assert "Clear failed" in str(app.query_one("#status", Static).render())

    asyncio.run(scenario())


def test_clear_waits_for_ack_and_counts_reused_transfer_from_zero(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync.output_dir import acknowledge_clear_request, consume_clear_request

    events: list[dict[str, object]] = []

    def drain(_sock: socket.socket | None) -> list[dict[str, object]]:
        batch = list(events)
        events.clear()
        return batch

    monkeypatch.setattr("ssync.space_sync.monitor._drain_monitor_ipc_events", drain)

    async def scenario() -> None:
        _write_monitor_journal(tmp_path, [])
        app = MonitorApp(tmp_path, refresh_interval_s=60)
        async with app.run_test():
            app.retired_backfill_by_id["id0"] = 10
            app.clear_received()
            _write_monitor_journal(tmp_path, [10])
            events.append(
                {
                    "type": "transfer_terminal",
                    "transfer_id_hex": "id0",
                    "backfill_chunks": 10,
                    "ts_s": time.monotonic(),
                }
            )
            app.refresh_transfers()
            assert not app.snapshots and app.cumulative_repairs == 0
            assert not app.retired_backfill_by_id
            assert consume_clear_request(tmp_path)
            _write_monitor_journal(tmp_path, [])
            cutoff = time.monotonic()
            _write_monitor_journal(tmp_path, [1])
            events.extend(
                [
                    {
                        "type": "transfer_terminal",
                        "transfer_id_hex": "id0",
                        "backfill_chunks": 10,
                        "ts_s": cutoff - 0.01,
                    },
                    {
                        "type": "transfer_update",
                        "transfer_id_hex": "id0",
                        "backfill_chunks": 1,
                        "ts_s": cutoff + 0.01,
                    },
                ]
            )
            acknowledge_clear_request(tmp_path, cleared_at_s=cutoff)
            app.refresh_transfers()
            assert app.active_count == 1
            assert not app.backfill_baseline_by_id
            _write_monitor_journal(tmp_path, [])
            app.refresh_transfers()
            assert app.cumulative_repairs == 1

    asyncio.run(scenario())


@pytest.mark.parametrize("fault", ["journal", "acknowledgment", "finish"])
@pytest.mark.parametrize("origin", ["local", "external"])
def test_clear_retry_preserves_post_cutoff_terminal_repairs(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str, origin: str
) -> None:
    from unittest.mock import Mock

    from ssync.space_sync import receiver as receiver_module
    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.output_dir import write_clear_request
    from ssync.space_sync.receiver import SpaceSyncReceiver
    from ssync.space_sync.types import ReceiverConfig

    events: list[dict[str, object]] = []

    def drain(_sock: socket.socket | None) -> list[dict[str, object]]:
        batch = list(events)
        events.clear()
        return batch

    monkeypatch.setattr("ssync.space_sync.monitor._drain_monitor_ipc_events", drain)
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path, enable_feedback=False))
    monkeypatch.setattr(receiver, "_publish_monitor_event", events.append)
    receiver._mark_journal_dirty_locked()
    receiver._flush_journal_locked(force=True)
    owner = receiver._storage if fault == "journal" else receiver_module
    operation = {
        "journal": "write_journal",
        "acknowledgment": "acknowledge_clear_request",
        "finish": "finish_clear_request",
    }[fault]
    original = getattr(owner, operation)
    attempts = 0

    def fail_once(*args: object, **kwargs: object) -> object:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise OSError("one-shot clear commit error")
        return original(*args, **kwargs)

    monkeypatch.setattr(owner, operation, fail_once)

    async def scenario() -> None:
        app = MonitorApp(tmp_path, refresh_interval_s=60)
        async with app.run_test():
            if origin == "local":
                app.clear_received()
            else:
                write_clear_request(tmp_path)
            events.append(
                {
                    "type": "transfer_terminal",
                    "transfer_id_hex": "old",
                    "backfill_chunks": 99,
                    "ts_s": time.monotonic(),
                }
            )
            receiver._maybe_handle_clear_request()
            cutoff = receiver._clear_completed_at_s
            assert receiver._clear_pending and cutoff is not None
            payload = b"abcdefghijkl"
            manifest = TransferManifest.from_bytes(
                raw=payload, file_name="after/file.bin", chunk_size=4
            )
            receiver._prepare_transfer(Mock(), manifest, ("127.0.0.1", 12345))
            for index in (2, 0, 1):
                receiver._accept_data(
                    Mock(), manifest.transfer_id, index, payload[index * 4 : index * 4 + 4]
                )
            terminal = events[-1]
            assert terminal["type"] == "transfer_terminal"
            assert terminal["backfill_chunks"] == 2
            assert float(terminal["ts_s"]) > cutoff  # type: ignore[arg-type]
            app.refresh_transfers()
            assert app.cumulative_repairs == 0
            assert app._pending_clear_terminal_events
            receiver._clear_retry_after_s = 0
            receiver._maybe_handle_clear_request()
            app.refresh_transfers()
            assert app.completed_count == 1 and app.cumulative_repairs == 2
            assert not app._pending_clear_terminal_events
            app.refresh_transfers()
            assert app.cumulative_repairs == 2

    try:
        asyncio.run(scenario())
    finally:
        receiver.stop()


def test_clear_retry_filters_buffered_totals_against_the_newest_generation(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync.output_dir import (
        acknowledge_clear_request,
        finish_clear_request,
        read_clear_request,
        write_clear_request,
    )

    events: list[dict[str, object]] = []

    def drain(_sock: socket.socket | None) -> list[dict[str, object]]:
        batch = list(events)
        events.clear()
        return batch

    monkeypatch.setattr("ssync.space_sync.monitor._drain_monitor_ipc_events", drain)

    async def scenario() -> None:
        _write_monitor_journal(tmp_path, [])
        app = MonitorApp(tmp_path, refresh_interval_s=60)
        async with app.run_test():
            app.clear_received()
            first = read_clear_request(tmp_path)
            assert first is not None
            acknowledge_clear_request(tmp_path, generation=first)
            events.append(
                {
                    "type": "transfer_terminal",
                    "transfer_id_hex": "reused",
                    "backfill_chunks": 10,
                    "ts_s": time.monotonic(),
                }
            )
            app.refresh_transfers()  # Finish is retrying for the first clear.
            write_clear_request(tmp_path)
            second = read_clear_request(tmp_path)
            assert second is not None and second != first
            assert not finish_clear_request(tmp_path, first)
            acknowledge_clear_request(tmp_path, generation=second)
            events.append(
                {
                    "type": "transfer_terminal",
                    "transfer_id_hex": "reused",
                    "backfill_chunks": 2,
                    "ts_s": time.monotonic(),
                }
            )
            app.refresh_transfers()  # The second ack must preserve buffered events.
            assert app.cumulative_repairs == 0
            assert finish_clear_request(tmp_path, second)
            app.refresh_transfers()
            assert app.cumulative_repairs == 2
            assert app.retired_backfill_by_id == {"reused": 2}

    asyncio.run(scenario())


def test_pending_clear_terminal_buffer_is_bounded_and_ignores_progress_floods(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync.output_dir import (
        acknowledge_clear_request,
        finish_clear_request,
        read_clear_request,
    )

    monkeypatch.setattr("ssync.space_sync.monitor._PENDING_CLEAR_TERMINAL_LIMIT", 2)
    events: list[dict[str, object]] = []

    def drain(_sock: socket.socket | None) -> list[dict[str, object]]:
        batch = list(events)
        events.clear()
        return batch

    monkeypatch.setattr("ssync.space_sync.monitor._drain_monitor_ipc_events", drain)

    async def scenario() -> None:
        _write_monitor_journal(tmp_path, [])
        app = MonitorApp(tmp_path, refresh_interval_s=60)
        async with app.run_test():
            app.clear_received()
            generation = read_clear_request(tmp_path)
            assert generation is not None
            cutoff = time.monotonic()
            for index in range(2):
                events.append(
                    {
                        "type": "transfer_terminal",
                        "transfer_id_hex": f"after-{index}",
                        "backfill_chunks": index + 2,
                        "ts_s": time.monotonic(),
                    }
                )
                events.extend({"type": "transfer_update"} for _ in range(2048))
                app.refresh_transfers()
            assert len(app._pending_clear_terminal_events) == 2
            assert app._pending_clear_terminal_events.maxlen == 2
            acknowledge_clear_request(tmp_path, generation=generation, cleared_at_s=cutoff)
            assert finish_clear_request(tmp_path, generation)
            app.refresh_transfers()
            assert app.cumulative_repairs == 5

    asyncio.run(scenario())


def test_monitor_ignores_clear_ack_from_a_future_monotonic_clock(tmp_path: Path) -> None:
    from ssync.space_sync.output_dir import acknowledge_clear_request, clear_acknowledged_at

    acknowledge_clear_request(tmp_path, cleared_at_s=time.monotonic() + 3600)
    assert clear_acknowledged_at(tmp_path) == 0
    assert MonitorApp(tmp_path)._last_clear_ack_s == 0


@pytest.mark.parametrize("initial_uptime", [100.0, 900.0])
@pytest.mark.parametrize("wall_time", [-1000.0, 1e12])
def test_old_boot_ack_never_resets_new_boot_monitor_counters(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    initial_uptime: float,
    wall_time: float,
) -> None:
    from types import SimpleNamespace

    from ssync.space_sync import monitor as monitor_module
    from ssync.space_sync import output_dir as output_module

    uptime = 500.0
    clock = SimpleNamespace(monotonic=lambda: uptime, time=lambda: wall_time)
    monkeypatch.setattr(output_module, "time", clock)
    monkeypatch.setattr(monitor_module, "time", clock)
    monkeypatch.setattr(output_module, "_BOOT_ID", "old-boot")
    output_module.acknowledge_clear_request(tmp_path, generation="old")
    monkeypatch.setattr(output_module, "_BOOT_ID", "new-boot")
    uptime = initial_uptime
    app = MonitorApp(tmp_path)
    monkeypatch.setattr(MonitorApp, "is_running", property(lambda _self: True))
    monkeypatch.setattr(app, "update_dashboard", lambda: None)
    events: list[dict[str, object]] = []

    def drain(_sock: socket.socket | None) -> list[dict[str, object]]:
        batch = list(events)
        events.clear()
        return batch

    monkeypatch.setattr(monitor_module, "_drain_monitor_ipc_events", drain)
    for transfer_id, repairs in (("first", 7), ("second", 2)):
        events.append(
            {
                "type": "transfer_terminal",
                "transfer_id_hex": transfer_id,
                "backfill_chunks": repairs,
                "ts_s": uptime,
            }
        )
        app.refresh_transfers()
        uptime += 501
    assert app.cumulative_repairs == 9
    assert app._last_clear_ack_s == 0
    assert output_module.clear_acknowledged_at(tmp_path) == 0
    output_module.acknowledge_clear_request(tmp_path, generation="fresh")
    app.refresh_transfers()
    assert app.cumulative_repairs == 0
    assert app._last_clear_ack_s == uptime


@pytest.mark.parametrize("legacy_format", ["float", "generation"])
@pytest.mark.parametrize("initial_uptime", [100.0, 900.0])
@pytest.mark.parametrize("modified_at_s", [1000.0, 4000.0])
def test_legacy_ack_cannot_resurface_after_uptime_or_wall_clock_catches_up(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    legacy_format: str,
    initial_uptime: float,
    modified_at_s: float,
) -> None:
    from types import SimpleNamespace

    from ssync.space_sync import monitor as monitor_module
    from ssync.space_sync import output_dir as output_module

    uptime, wall_time = initial_uptime, 3000.0
    clock = SimpleNamespace(monotonic=lambda: uptime, time=lambda: wall_time)
    monkeypatch.setattr(output_module, "time", clock)
    monkeypatch.setattr(monitor_module, "time", clock)
    monkeypatch.setattr(output_module, "_BOOT_ID", "new-boot")
    monkeypatch.setattr(output_module, "_BOOT_STARTED_AT_S", 2000.0)
    state_dir = tmp_path / ".ssync-state"
    state_dir.mkdir()
    acknowledgment = state_dir / "clear-complete"
    acknowledgment.write_text(
        "500" if legacy_format == "float" else '{"generation":"old","cleared_at_s":500}'
    )
    os.utime(acknowledgment, (modified_at_s, modified_at_s))
    app = MonitorApp(tmp_path)
    monkeypatch.setattr(MonitorApp, "is_running", property(lambda _self: True))
    monkeypatch.setattr(app, "update_dashboard", lambda: None)
    app.cumulative_repairs = 7
    app.refresh_transfers()
    assert app.cumulative_repairs == 7
    uptime, wall_time = max(600.0, initial_uptime + 1), 5000.0
    app.refresh_transfers()
    assert app.cumulative_repairs == 7
    assert app._last_clear_ack_s == 0
    output_module.acknowledge_clear_request(tmp_path, generation="fresh")
    app.refresh_transfers()
    assert app.cumulative_repairs == 0
    assert app._last_clear_ack_s == uptime


def test_clear_completion_preserves_a_newer_request_generation(tmp_path: Path) -> None:
    from ssync.space_sync.output_dir import (
        acknowledge_clear_request,
        clear_acknowledgment,
        finish_clear_request,
        read_clear_request,
        write_clear_request,
    )

    write_clear_request(tmp_path)
    first = read_clear_request(tmp_path)
    assert first is not None
    cutoff = acknowledge_clear_request(tmp_path, generation=first)
    write_clear_request(tmp_path)
    second = read_clear_request(tmp_path)
    assert second is not None and second != first
    assert not finish_clear_request(tmp_path, first)
    assert read_clear_request(tmp_path) == second
    assert clear_acknowledgment(tmp_path) == (first, cutoff)
    assert finish_clear_request(tmp_path, second)
    assert read_clear_request(tmp_path) is None


def test_legacy_empty_clear_request_and_float_ack_are_readable(tmp_path: Path) -> None:
    from ssync.space_sync.output_dir import (
        clear_acknowledged_at,
        clear_request_path,
        finish_clear_request,
        read_clear_request,
    )

    request = clear_request_path(tmp_path)
    request.parent.mkdir()
    request.touch()
    generation = read_clear_request(tmp_path)
    assert generation is not None and read_clear_request(tmp_path) == generation
    cutoff = time.monotonic()
    (request.parent / "clear-complete").write_text(str(cutoff))
    assert clear_acknowledged_at(tmp_path) == cutoff
    assert finish_clear_request(tmp_path, generation)


def test_textual_monitor_ipc_lifecycle(tmp_path: Path) -> None:
    async def scenario() -> None:
        _write_monitor_journal(tmp_path, [1])
        path = tmp_path / "monitor.sock"
        app = MonitorApp(tmp_path, refresh_interval_s=0.1, monitor_ipc_socket=path)
        async with app.run_test() as pilot:
            assert path.exists()
            assert app.ipc_sock is not None
            with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sender:
                sender.sendto(
                    json.dumps(
                        {"type": "beacon_rx", "transfer_id_hex": "id0", "ts_s": 42.0}
                    ).encode(),
                    str(path),
                )
            # Read the event synchronously so a subsequent journal refresh cannot replace it.
            app.refresh_transfers()
            assert app.snapshots[0].last_beacon_rx_s == 42.0
            await pilot.press("q")
        assert not path.exists()
        assert app.ipc_sock is None
        # An existing monitor's socket belongs to that monitor and must survive shutdown.
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as owner:
            owner.bind(str(path))
            second = MonitorApp(tmp_path, monitor_ipc_socket=path)
            async with second.run_test():
                assert second.ipc_sock is None
            assert path.exists()

    asyncio.run(scenario())


def test_streaming_shared_credit_and_frontier_are_in_monitor_legend() -> None:
    from ssync.space_sync.monitor import TransferSnapshot

    snapshot = TransferSnapshot(
        "id",
        "a.bin",
        120000,
        100,
        1200,
        50,
        2,
        [(0, 50)],
        49,
        repair_window_chunks=146,
        eligible_frontier=70,
        shared_repair_pending=100,
    )
    label = _repair_window_label(snapshot)
    assert "shared 100/146" in label
    assert "eligible < 70" in label


def test_follow_cursor_tracks_duplicate_arrivals_before_and_after_verification(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync import monitor as monitor_module
    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.receiver import SpaceSyncReceiver
    from ssync.space_sync.types import ReceiverConfig

    output = tmp_path / "received"
    ipc = tmp_path / "monitor.sock"
    app = MonitorApp(output, refresh_interval_s=60, monitor_ipc_socket=ipc)
    receiver = SpaceSyncReceiver(
        "127.0.0.1", 0, ReceiverConfig(output, enable_feedback=False, monitor_ipc_socket=ipc)
    )
    chunk = b"original"
    total = 6000
    payload = chunk * total
    manifest = TransferManifest.from_bytes(
        raw=payload, file_name="repeat.bin", chunk_size=len(chunk)
    )
    peer = ("127.0.0.1", 9001)

    async def scenario() -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            async with app.run_test(size=(100, 42)) as pilot:
                await pilot.pause()
                receiver._prepare_transfer(sock, manifest, peer)
                receiver._accept_data(sock, manifest.transfer_id, 0, chunk, peer)
                receiver._accept_data(sock, manifest.transfer_id, total - 1, chunk, peer)
                with receiver._lock:
                    receiver._flush_journal_locked(force=True)
                app.refresh_transfers()
                assert app.chunk_map_page is not None
                assert app.chunk_map_page.start > 0

                # This duplicate moves the cursor back to page one without
                # growing coverage. The journal still has the old cursor.
                await asyncio.sleep(0.06)
                receiver._accept_data(sock, manifest.transfer_id, 0, b"changed!", peer)
                app.refresh_transfers()
                assert app.chunk_map_page is not None
                assert app.chunk_map_page.start == 0
                assert app.snapshots[0].received_chunks == 2
                assert app.snapshots[0].stream_cursor_chunk == total - 1
                app.refresh_transfers()
                assert app.chunk_map_page is not None
                assert app.chunk_map_page.start == 0
                assert app.throughput_bps[manifest.transfer_id.hex()] == 0

                for index in range(1, total - 1):
                    receiver._accept_data(sock, manifest.transfer_id, index, chunk, peer)
                app.refresh_transfers()
                assert not app.snapshots
                assert app.completed_count == 1
                backfills = app.cumulative_repairs
                assert backfills == total - 2

                ongoing = TransferManifest.from_bytes(
                    raw=b"abcd", file_name="active.bin", chunk_size=2
                )
                receiver._prepare_transfer(sock, ongoing, peer)
                receiver._accept_data(sock, ongoing.transfer_id, 0, b"ab", peer)
                with receiver._lock:
                    receiver._flush_journal_locked(force=True)
                app.refresh_transfers()
                assert app.snapshots[app.selected_index].file_name == "active.bin"
                receiver._accept_data(sock, manifest.transfer_id, total - 1, chunk, peer)
                app.refresh_transfers()
                assert app.snapshots[app.selected_index].file_name == "active.bin"
                assert app.active_count == 1
                app.action_select_transfer(1)
                assert app.snapshots[app.selected_index].completed_replay
                assert app.chunk_map_page is not None
                assert app.chunk_map_page.start > 0
                await asyncio.sleep(0.06)
                receiver._accept_data(sock, manifest.transfer_id, 0, chunk, peer)
                app.refresh_transfers()
                assert app.chunk_map_page is not None
                assert app.chunk_map_page.start == 0
                assert "verified repeat" in str(app.query_one("#detail", Static).render())
                assert manifest.transfer_id.hex() not in app.throughput_bps
                assert app.cumulative_repairs == backfills
                assert (output / "repeat.bin").read_bytes() == payload
                assert len(receiver.completed_transfers) == 1

                monkeypatch.setattr(monitor_module, "_REPLAY_CURSOR_IDLE_S", 0)
                app.refresh_transfers()
                assert [snapshot.file_name for snapshot in app.snapshots] == ["active.bin"]
                assert app.cumulative_repairs == backfills

    try:
        asyncio.run(scenario())
    finally:
        receiver.stop()


def test_selection_follows_a_repeat_pass_onto_an_idle_transfer(tmp_path: Path) -> None:
    from ssync.space_sync import monitor as monitor_module
    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.receiver import SpaceSyncReceiver
    from ssync.space_sync.types import ReceiverConfig

    output = tmp_path / "received"
    ipc = tmp_path / "monitor.sock"
    app = MonitorApp(output, refresh_interval_s=60, monitor_ipc_socket=ipc)
    receiver = SpaceSyncReceiver(
        "127.0.0.1", 0, ReceiverConfig(output, enable_feedback=False, monitor_ipc_socket=ipc)
    )
    peer = ("127.0.0.1", 9001)
    first = TransferManifest.from_bytes(raw=b"ab" * 8, file_name="a.bin", chunk_size=2)
    second = TransferManifest.from_bytes(raw=b"cd" * 8, file_name="b.bin", chunk_size=2)
    idle = monitor_module._REPLAY_CURSOR_IDLE_S

    def selected() -> str:
        return app.snapshots[app.selected_index].file_name

    async def scenario() -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            async with app.run_test(size=(100, 42)) as pilot:
                await pilot.pause()
                # First pass: both files arrive with holes, so both stay active.
                for manifest in (first, second):
                    receiver._prepare_transfer(sock, manifest, peer)
                    receiver._accept_data(sock, manifest.transfer_id, 0, manifest_chunk, peer)
                    with receiver._lock:
                        receiver._flush_journal_locked(force=True)
                    app.refresh_transfers()
                assert selected() == "b.bin"

                # The repeat starts on the first file while the shown one is still
                # arriving: the selection does not flicker between them.
                receiver._accept_data(sock, first.transfer_id, 1, manifest_chunk, peer)
                app.refresh_transfers()
                assert selected() == "b.bin"

                # Once the shown file is idle, a repeat on the other one takes over.
                app._arrival_seen_s[second.transfer_id.hex()] -= idle + 0.1
                await asyncio.sleep(0.06)
                receiver._accept_data(sock, first.transfer_id, 2, manifest_chunk, peer)
                app.refresh_transfers()
                assert selected() == "a.bin"
                assert app.chunk_map_transfer_id == first.transfer_id.hex()

                # A row the operator picked is held for a while.
                app.action_select_transfer(1)
                assert selected() == "b.bin"
                app._arrival_seen_s[second.transfer_id.hex()] -= idle + 0.1
                await asyncio.sleep(0.06)
                receiver._accept_data(sock, first.transfer_id, 3, manifest_chunk, peer)
                app.refresh_transfers()
                assert selected() == "b.bin"
                app._manual_selection_until_s = 0.0
                await asyncio.sleep(0.06)
                receiver._accept_data(sock, first.transfer_id, 3, manifest_chunk, peer)
                app.refresh_transfers()
                assert selected() == "a.bin"  # a duplicate chunk still moves the cursor

    manifest_chunk = b"zz"
    try:
        asyncio.run(scenario())
    finally:
        receiver.stop()
        app.close_ipc()


def test_selection_follows_a_repeat_of_an_already_verified_file(tmp_path: Path) -> None:
    from ssync.space_sync import monitor as monitor_module
    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.receiver import SpaceSyncReceiver
    from ssync.space_sync.types import ReceiverConfig

    output = tmp_path / "received"
    ipc = tmp_path / "monitor.sock"
    app = MonitorApp(output, refresh_interval_s=60, monitor_ipc_socket=ipc)
    receiver = SpaceSyncReceiver(
        "127.0.0.1", 0, ReceiverConfig(output, enable_feedback=False, monitor_ipc_socket=ipc)
    )
    peer = ("127.0.0.1", 9001)
    done = TransferManifest.from_bytes(raw=b"abcd", file_name="done.bin", chunk_size=2)
    partial = TransferManifest.from_bytes(raw=b"efgh", file_name="partial.bin", chunk_size=2)

    async def scenario() -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            async with app.run_test(size=(100, 42)) as pilot:
                await pilot.pause()
                receiver._prepare_transfer(sock, done, peer)
                receiver._accept_data(sock, done.transfer_id, 0, b"ab", peer)
                receiver._accept_data(sock, done.transfer_id, 1, b"cd", peer)
                receiver._prepare_transfer(sock, partial, peer)
                receiver._accept_data(sock, partial.transfer_id, 0, b"ef", peer)
                with receiver._lock:
                    receiver._flush_journal_locked(force=True)
                app.refresh_transfers()
                assert [s.file_name for s in app.snapshots] == ["partial.bin"]
                assert (output / "done.bin").read_bytes() == b"abcd"

                # The sender loops back to the verified file after a quiet spell.
                app._arrival_seen_s[partial.transfer_id.hex()] -= (
                    monitor_module._REPLAY_CURSOR_IDLE_S + 0.1
                )
                receiver._accept_data(sock, done.transfer_id, 0, b"ab", peer)
                app.refresh_transfers()
                shown = app.snapshots[app.selected_index]
                assert shown.file_name == "done.bin" and shown.completed_replay
                assert shown.arrival_cursor_chunk == 0

    try:
        asyncio.run(scenario())
    finally:
        receiver.stop()
        app.close_ipc()


def test_position_meter_marks_the_visible_slice_of_the_file() -> None:
    assert _position_meter(0, 100, 1000, width=10).plain == "[█─────────]  10% of file"
    assert _position_meter(450, 550, 1000, width=10).plain == "[────██────]  55% of file"
    assert _position_meter(900, 1000, 1000, width=10).plain == "[─────────█] 100% of file"
    # A page much smaller than one cell still shows, and the whole file fills the bar.
    assert _position_meter(999_990, 1_000_000, 1_000_000, width=10).plain.count("█") == 1
    assert _position_meter(0, 5, 5, width=10).plain == "[██████████] 100% of file"


def _terminal_event(transfer_id: str = "id0", **fields: object) -> dict[str, object]:
    return {
        "type": "transfer_terminal",
        "transfer_id_hex": transfer_id,
        "state": "COMPLETE",
        "missing_ranges": [],
        "backfill_chunks": 0,
        "ts_s": 100.0,
        "file_name": "pass.bin",
        "file_size": 1_000_000,
        "chunk_size": 1000,
        "total_chunks": 1000,
        "received_chunks": 1000,
        "new_chunks": 1000,
        "reply": False,
        "elapsed_s": 4.0,
        **fields,
    }


def test_finished_transfer_reads_name_duration_and_average_rate() -> None:
    done = _finished_transfer_from_event(_terminal_event())
    assert done is not None
    assert (done.file_name, done.file_size, done.state) == ("pass.bin", 1_000_000, "COMPLETE")
    assert done.elapsed_s == 4.0 and done.average_bps == 2_000_000

    # Resumed after a restart: only the chunks received since then are timed.
    resumed = _finished_transfer_from_event(_terminal_event(new_chunks=250, elapsed_s=1.0))
    assert resumed is not None and resumed.average_bps == 2_000_000

    partial = _finished_transfer_from_event(
        _terminal_event(state="INCOMPLETE", missing_ranges=[[10, 14], [20, 21]])
    )
    assert partial is not None and partial.missing_chunks == 5

    # Already on disk: nothing new arrived, so there is no rate to show.
    existing = _finished_transfer_from_event(_terminal_event(new_chunks=0))
    assert existing is not None and existing.average_bps is None


def test_finished_transfer_skips_listings_and_events_without_a_file_name() -> None:
    assert _finished_transfer_from_event(_terminal_event(reply=True)) is None
    old_receiver = {"type": "transfer_terminal", "transfer_id_hex": "id0", "backfill_chunks": 9}
    assert _finished_transfer_from_event(old_receiver) is None
    assert _finished_transfer_from_event({**_terminal_event(), "type": "transfer_update"}) is None


def test_finished_list_keeps_one_row_per_transfer_newest_first() -> None:
    finished: deque[FinishedTransfer] = deque(maxlen=2)

    def record(**fields: object) -> None:
        entry = _finished_transfer_from_event(_terminal_event(**fields))  # type: ignore[arg-type]
        assert entry is not None
        _record_finished_transfer(finished, entry)

    record(transfer_id="a", state="INCOMPLETE", ts_s=10.0)
    record(transfer_id="b", ts_s=20.0)
    record(transfer_id="a", state="INCOMPLETE", ts_s=10.0)  # the same notice again
    assert [(f.transfer_id_hex, f.state) for f in finished] == [
        ("b", "COMPLETE"),
        ("a", "INCOMPLETE"),
    ]
    record(transfer_id="a", ts_s=30.0)  # the retry finished under the same ID
    assert [(f.transfer_id_hex, f.state) for f in finished] == [
        ("a", "COMPLETE"),
        ("b", "COMPLETE"),
    ]
    record(transfer_id="c", ts_s=40.0)
    assert [f.transfer_id_hex for f in finished] == ["c", "a"]


def test_finished_text_shows_result_duration_rate_and_age() -> None:
    finished: deque[FinishedTransfer] = deque()
    assert "Nothing has finished" in _finished_transfers_text(finished, now_s=0).plain
    for event in (
        _terminal_event(transfer_id="a", ts_s=10.0),
        _terminal_event(
            transfer_id="b",
            ts_s=95.0,
            state="INCOMPLETE",
            missing_ranges=[[0, 3]],
            file_name="logs/" + "x" * 60 + "-tail.bin",
            elapsed_s=125.0,
        ),
    ):
        entry = _finished_transfer_from_event(event)
        assert entry is not None
        _record_finished_transfer(finished, entry)
    header, newest, oldest = _finished_transfers_text(finished, now_s=100.0).plain.split("\n")
    assert header.split() == ["File", "Size", "Result", "Took", "Avg", "rate", "Finished"]
    assert "…" in newest and "-tail.bin" in newest and "logs/" not in newest
    assert "incomplete, 3 missing" in newest and "2m 05s" in newest and "5 s ago" in newest
    assert "pass.bin" in oldest and "verified" in oldest
    assert "4.0 s" in oldest and "2.00 Mbps" in oldest and "2 min ago" in oldest
    assert len(_finished_transfers_text(finished, now_s=100.0, rows=1).plain.split("\n")) == 2


def test_outgoing_rate_compares_two_polls_of_the_nodes_byte_counters() -> None:
    assert _outgoing_rate_bps(None, (10.0, {"a": 500})) is None
    assert _outgoing_rate_bps((10.0, {"a": 500}), (10.0, {"a": 900})) is None
    # A file that started since the last poll counts in full; a finished one drops out.
    assert _outgoing_rate_bps((10.0, {"a": 500, "b": 100}), (12.0, {"a": 1500, "c": 1000})) == 8000
    # A counter that went backwards (the node restarted) is not a negative rate.
    assert _outgoing_rate_bps((10.0, {"a": 500}), (12.0, {"a": 100})) == 0


def test_textual_monitor_shows_rates_and_recently_finished(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events: list[dict[str, object]] = []

    def drain(_sock: socket.socket | None) -> list[dict[str, object]]:
        batch = list(events)
        events.clear()
        return batch

    monkeypatch.setattr("ssync.space_sync.monitor._drain_monitor_ipc_events", drain)

    def shown(app: MonitorApp, selector: str) -> str:
        return str(app.query_one(selector, Static).render())

    async def scenario() -> None:
        _write_monitor_journal(tmp_path, [1, 1])
        app = MonitorApp(tmp_path, refresh_interval_s=60)
        async with app.run_test(size=(140, 50)):
            assert "in 0 bps" in shown(app, "#linkbar")
            assert " out " not in shown(app, "#linkbar")
            assert "Nothing has finished" in shown(app, "#finished")

            await asyncio.sleep(0.02)
            _write_monitor_journal(tmp_path, [3, 5])
            app.refresh_transfers()
            assert app.incoming_bps == sum(app.throughput_bps.values()) > 0
            assert "in 0 bps" not in shown(app, "#linkbar")

            # The file finishes: its row leaves the table and stays on record.
            _write_monitor_journal(tmp_path, [3])
            now = time.monotonic()
            events.append(_terminal_event(transfer_id="id1", file_name="file-1.bin", ts_s=now))
            app.refresh_transfers()
            assert [s.transfer_id_hex for s in app.snapshots] == ["id0"]
            assert [f.file_name for f in app.finished] == ["file-1.bin"]
            panel = app.query_one("#finished", Static)
            assert "file-1.bin" in shown(app, "#finished") and "verified" in shown(app, "#finished")
            assert panel.border_subtitle == "1 since monitor start"

            # A node reports what it is sending; two polls give a rate.
            app._update_outgoing_rate({"sending": [{"path": "a", "sent_chunks": 3}]})
            assert app.outgoing_bps is None  # a node without byte counters
            app._update_outgoing_rate({"sending": [{"transfer_id": "t", "sent_data_bytes": 0}]})
            assert app.outgoing_bps is None
            await asyncio.sleep(0.02)
            app._update_outgoing_rate({"sending": [{"transfer_id": "t", "sent_data_bytes": 4000}]})
            assert app.outgoing_bps is not None and app.outgoing_bps > 0
            app.update_dashboard()
            assert " · out " in shown(app, "#linkbar")
            app._update_outgoing_rate(None)  # the node went away
            assert app.outgoing_bps is None

            # Clearing the received directory starts the record over.
            app._reset_transfer_metrics()
            app.update_dashboard()
            assert not app.finished and "Nothing has finished" in shown(app, "#finished")

    asyncio.run(scenario())


def test_receiver_reports_finished_files_to_the_monitor(tmp_path: Path) -> None:
    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.receiver import SpaceSyncReceiver
    from ssync.space_sync.types import ReceiverConfig

    output = tmp_path / "received"
    ipc = tmp_path / "monitor.sock"
    app = MonitorApp(output, refresh_interval_s=60, monitor_ipc_socket=ipc)
    receiver = SpaceSyncReceiver(
        "127.0.0.1", 0, ReceiverConfig(output, enable_feedback=False, monitor_ipc_socket=ipc)
    )
    payload = os.urandom(4000)
    manifest = TransferManifest.from_bytes(raw=payload, file_name="logs/pass.bin", chunk_size=1000)
    peer = ("127.0.0.1", 9001)

    async def scenario() -> None:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            async with app.run_test(size=(120, 50)):
                receiver._prepare_transfer(sock, manifest, peer)
                await asyncio.sleep(0.02)
                for index in range(4):
                    chunk = payload[index * 1000 : (index + 1) * 1000]
                    receiver._accept_data(sock, manifest.transfer_id, index, chunk, peer)
                # Finished between two refreshes: the monitor never saw it active.
                app.refresh_transfers()
                assert not app.snapshots
                [done] = app.finished
                assert (done.file_name, done.file_size, done.state) == (
                    "logs/pass.bin",
                    4000,
                    "COMPLETE",
                )
                assert done.transfer_id_hex == manifest.transfer_id.hex()
                assert done.elapsed_s is not None and done.elapsed_s >= 0.02
                assert done.new_bytes == 4000 and done.average_bps is not None
                assert "logs/pass.bin" in str(app.query_one("#finished", Static).render())
                assert (output / "logs" / "pass.bin").read_bytes() == payload

    try:
        asyncio.run(scenario())
    finally:
        receiver.stop()
        app.close_ipc()


def test_monitor_hides_listing_replies(tmp_path: Path) -> None:
    """A listing that answers this node's request is not a file being delivered."""
    _write_monitor_journal(tmp_path, [1, 0])
    journal = tmp_path / ".ssync-journal.json"
    raw = json.loads(journal.read_text())
    # METADATA type 7 is the content kind: 0 a file, 1 a directory listing.
    raw["transfers"][0]["manifest"]["metadata"] = {"7": "00", "3": "18e78912d664b708"}
    raw["transfers"][1]["manifest"]["metadata"] = {"7": "01", "6": "09f55c09"}
    journal.write_text(json.dumps(raw))
    snapshots = _read_transfer_snapshots(tmp_path)
    assert [s.transfer_id_hex for s in snapshots] == ["id0"]

    update = {"type": "transfer_update", "transfer_id_hex": "id9", "file_name": "reply-9.jsonl"}
    assert len(_merge_monitor_ipc_events(snapshots, [{**update, "reply": True}])) == 1
    assert len(_merge_monitor_ipc_events(snapshots, [{**update, "reply": False}])) == 2


def test_monitor_says_why_live_updates_are_off(tmp_path: Path) -> None:
    from ssync.space_sync.storage import UNIX_SOCKET_PATH_MAX

    deep = tmp_path / ("d" * (UNIX_SOCKET_PATH_MAX + 1))

    async def scenario() -> None:
        app = MonitorApp(deep, refresh_interval_s=60, monitor_ipc_socket=deep / "m.sock")
        async with app.run_test(size=(140, 50)):
            assert app.ipc_sock is None
            shown = str(app.query_one("#summary", Static).render())
            assert "live updates off" in shown
            assert f"over the {UNIX_SOCKET_PATH_MAX}-byte limit" in shown
            assert "use a shorter directory" in shown
        # With a usable path there is nothing to say.
        fine = MonitorApp(tmp_path, refresh_interval_s=60, monitor_ipc_socket=tmp_path / "m.sock")
        async with fine.run_test(size=(140, 50)):
            assert fine.ipc_sock is not None and fine.ipc_problem is None
            assert "live updates off" not in str(fine.query_one("#summary", Static).render())

    asyncio.run(scenario())


def test_monitor_gets_live_updates_once_the_socket_is_free(tmp_path: Path) -> None:
    path = tmp_path / "monitor.sock"

    async def scenario() -> None:
        # A monitor that died left its socket file behind: the next one takes it.
        leftover = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        leftover.bind(str(path))
        leftover.close()
        first = MonitorApp(tmp_path, refresh_interval_s=60, monitor_ipc_socket=path)
        async with first.run_test():
            assert first.ipc_sock is not None and first.ipc_problem is None
            # A second monitor is told why it has none, and gets them when the first closes.
            second = MonitorApp(tmp_path, refresh_interval_s=60, monitor_ipc_socket=path)
            async with second.run_test():
                assert second.ipc_sock is None
                assert "another monitor is open" in (second.ipc_problem or "")
                first.close_ipc()
                second._ipc_retry_s = 0.0
                second.refresh_transfers()
                assert second.ipc_sock is not None and second.ipc_problem is None

    asyncio.run(scenario())


def test_beacon_lights_follow_the_link_with_no_file_moving(tmp_path: Path) -> None:
    path = tmp_path / "monitor.sock"

    def lights(app: MonitorApp) -> dict[str, bool]:
        text: Any = app.query_one("#summary", Static).render()
        lit = {}
        for label in ("S->R ", "R->S "):
            dot = text.plain.index(label) + len(label)
            styles = [span.style for span in text.spans if span.start <= dot < span.end]
            lit[label.strip()] = any(getattr(style, "bold", False) for style in styles)
        return lit

    async def scenario() -> None:
        app = MonitorApp(tmp_path, refresh_interval_s=60, monitor_ipc_socket=path)
        async with app.run_test(size=(140, 50)):
            assert lights(app) == {"S->R": False, "R->S": False}
            with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as node:
                event = {"type": "beacon_rx", "ts_s": time.monotonic()}
                node.sendto(json.dumps(event).encode(), str(path))
            app.refresh_transfers()
            assert not app.snapshots
            assert lights(app) == {"S->R": True, "R->S": False}
            with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as node:
                event = {"type": "beacon_tx", "ts_s": time.monotonic()}
                node.sendto(json.dumps(event).encode(), str(path))
            app.refresh_transfers()
            assert lights(app) == {"S->R": True, "R->S": True}
            # A light goes out again shortly after its beacon.
            app.link_beacon_rx_s -= 5
            app.link_beacon_tx_s -= 5
            app.update_dashboard()
            assert lights(app) == {"S->R": False, "R->S": False}

    asyncio.run(scenario())
