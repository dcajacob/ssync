from __future__ import annotations

import asyncio
import json
from pathlib import Path

import pytest
from textual.widgets import Button, DataTable, Input, RichLog, Select, Static

from ssync.space_sync import lab
from ssync.space_sync.lab_app import LabApp
from ssync.space_sync.lab_link import merge_options


def _config(root: Path) -> lab.LabConfig:
    (root / "received").mkdir()
    (root / "requests").mkdir()
    (root / "control-responses").mkdir()
    down, up = (lab.shlex.split(value) for value in lab.PROFILES["leo_nominal"])
    config = lab.LabConfig(
        str(root),
        str(root / "source.bin"),
        str(root / "monitor.sock"),
        "leo_nominal",
        down,
        up,
        42,
        4_000_000,
        1200,
        True,
        30,
        False,
    )
    (root / "sender.log").write_text("Sender ready\n")
    (root / "receiver.log").write_text("Receiver listening\n")
    _link(root, down, up)
    lab._write_json(root / "lab-status.json", {"sender_running": False, "trial": 0})
    return config


def _link(root: Path, down: list[str], up: list[str], mode: str = "restore") -> None:
    lab._write_json(root / "link.json", {"down_netem": down, "up_netem": up, "mode": mode})


def _take(root: Path, action: str) -> tuple[Path, dict]:
    for path in (root / "requests").glob("*.json"):
        data = json.loads(path.read_text())
        if data["action"] == action:
            path.unlink()
            return path, data
    raise AssertionError(f"No {action} request")


def test_dashboard_chunk_bitmap_paging_does_not_change_the_lab(tmp_path: Path) -> None:
    config = _config(tmp_path)
    (tmp_path / "received" / ".ssync-journal.json").write_text(
        json.dumps(
            {
                "transfers": [
                    {
                        "transfer_id_hex": "bitmap",
                        "manifest": {
                            "file_name": "large.bin",
                            "file_size": 268435456,
                            "total_chunks": 223697,
                            "chunk_size": 1200,
                        },
                        "received_ranges": [[0, 10000]],
                        "last_chunk_seen": 9999,
                    }
                ],
            }
        )
    )
    app = LabApp(config)

    async def exercise() -> None:
        async with app.run_test(size=(160, 52)) as pilot:
            await pilot.pause()
            page = app.chunk_map_page
            assert page is not None and page.start <= 9999 < page.stop
            app.query_one("#chunks-prev", Button).scroll_visible(animate=False, immediate=True)
            await pilot.pause()
            assert await pilot.click("#chunks-prev")
            assert not app.chunk_map_follow
            assert app.chunk_map_page is not None
            assert app.chunk_map_page.number == page.number - 1
            await pilot.pause(0.25)
            assert "Follow cursor" in app.query_one("#chunks-follow", Button).render_line(0).text
            assert await pilot.click("#chunks-follow")
            assert app.chunk_map_follow
            assert app.chunk_map_page.start <= 9999 < app.chunk_map_page.stop
            assert not list((tmp_path / "requests").glob("*.json"))
            text = str(app.query_one("#detail", Static).render())
            assert "One pixel = one chunk" in text
            assert "partial" not in text.lower()
            lab._write_json(tmp_path / "stopped.json", {})
            await pilot.pause(0.3)

    asyncio.run(exercise())


def test_dashboard_clickable_controls_and_validation(tmp_path: Path) -> None:
    config = _config(tmp_path)
    app = LabApp(config)

    async def exercise() -> None:
        async with app.run_test(size=(160, 52)) as pilot:
            await pilot.pause(0.3)
            assert app.ipc_sock is not None
            assert app.query_one("#sender-output", RichLog).lines
            assert app.query_one("#receiver-output", RichLog).lines
            assert len(app.query_one("#transfers", DataTable).columns) == 6
            assert app.query_one("#down-jitter", Input).value == "10"
            assert app.query_one("#down-corrupt", Input).value == "0.01"
            assert app.query_one("#up-jitter", Input).value == "25"
            assert app.query_one("#up-corrupt", Input).value == "0.03"
            live = str(app.query_one("#down-effective", Static).render())
            assert "10ms distribution normal" in live and "corrupt 0.01%" in live
            assert "Explicit sender cap: 4.00 Mbps" in live
            assert "backfills (session)" in str(app.query_one("#summary", Static).render())
            app.query_one("#down-loss", Input).value = "101"
            await pilot.click("#apply-down")
            assert "0% to 100%" in str(app.query_one("#control-feedback", Static).render())
            assert not list((tmp_path / "requests").glob("*.json"))
            app.query_one("#down-loss", Input).value = "2"
            app.query_one("#down-corrupt", Input).value = "101"
            await pilot.pause(0.3)
            await pilot.click("#apply-down")
            assert "Corruption" in str(app.query_one("#control-feedback", Static).render())
            app.query_one("#down-jitter", Input).value = "0"
            app.query_one("#down-corrupt", Input).value = "0"
            await pilot.click("#down-rate")
            await pilot.press("ctrl+a", "ctrl+k", "5", "0", "0", "q")
            await pilot.pause(0.3)
            assert app.query_one("#down-rate", Input).value == "500"
            await pilot.click("#down-unit")
            await pilot.press("home", "down", "enter")
            assert app.query_one("#down-unit", Select).value == "kbit"
            await pilot.click("#apply-down")
            path, message = _take(tmp_path, "configure")
            assert message["direction"] == "down"
            assert message["changes"] == {
                "rate": "500kbit",
                "loss": "2%",
                "jitter": "0ms",
                "corrupt": "0%",
            }
            assert app.query_one("#apply-down", Button).disabled
            down = merge_options(config.down, message["changes"])
            _link(tmp_path, down, config.up, "custom")
            lab._write_json(
                tmp_path / "control-responses" / path.name,
                {"success": True, "message": "Forward link updated", "down": down, "up": config.up},
            )
            await pilot.pause(0.3)
            assert not app.query_one("#apply-down", Button).disabled
            assert "500kbit" in str(app.query_one("#down-effective", Static).render())
            assert "delay 120ms" in str(app.query_one("#down-effective", Static).render())
            assert "distribution" not in str(app.query_one("#down-effective", Static).render())
            assert app.query_one("#profile-select", Select).value == "custom"
            assert app.query_one("#apply-profile", Button).disabled
            app.query_one("#down-rate", Input).value = "999"
            app.query_one("#reset-link", Button).scroll_visible(animate=False, immediate=True)
            await pilot.pause()
            assert await pilot.click("#reset-link")
            path, _ = _take(tmp_path, "reset")
            _link(tmp_path, config.down, config.up)
            lab._write_json(
                tmp_path / "control-responses" / path.name,
                {
                    "success": True,
                    "message": "Startup settings restored",
                    "down": config.down,
                    "up": config.up,
                },
            )
            await pilot.pause(0.3)
            assert app.query_one("#down-rate", Input).value == "50"
            assert app.query_one("#down-unit", Select).value == "mbit"
            assert app.query_one("#down-jitter", Input).value == "10"
            assert app.query_one("#down-corrupt", Input).value == "0.01"
            await pilot.click("#send-trial")
            path, _ = _take(tmp_path, "send")
            lab._write_json(tmp_path / "lab-status.json", {"sender_running": True, "trial": 1})
            lab._write_json(
                tmp_path / "control-responses" / path.name,
                {"success": True, "message": "Started trial 1"},
            )
            await pilot.pause(0.3)
            assert app.query_one("#send-trial", Button).disabled
            assert "Sending trial 1" in str(app.query_one("#trial-state", Static).render())
            await pilot.click("#stop-lab")
            _take(tmp_path, "stop")
            lab._write_json(tmp_path / "stopped.json", {})
            await pilot.pause(0.3)
        assert app.return_value == 0
        assert not Path(config.ipc_socket).exists()

    asyncio.run(exercise())


def test_profile_selection_waits_for_ack_and_handles_failure(tmp_path: Path) -> None:
    config = _config(tmp_path)
    config.rate_bps = 0
    app = LabApp(config)

    async def exercise() -> None:
        async with app.run_test(size=(160, 52)) as pilot:
            await pilot.pause(0.3)
            assert "sender follows downlink" in app.sub_title
            selector = app.query_one("#profile-select", Select)
            assert selector.value == "leo_nominal"
            await pilot.click("#profile-select")
            await pilot.press("home", "enter")
            await pilot.pause(0.3)
            assert selector.value == "clean"
            assert not list((tmp_path / "requests").glob("*.json"))
            assert app.query_one("#down-jitter", Input).value == "10"
            app.query_one("#down-loss", Input).value = "7"  # Unsaved edits are replaced on Apply.
            assert await pilot.click("#apply-profile")
            path, request = _take(tmp_path, "profile")
            assert request["profile"] == "clean"
            assert selector.disabled
            assert app.query_one("#down-loss", Input).disabled
            assert app.query_one("#apply-up", Button).disabled
            assert app.query_one("#down-loss", Input).value == "7"
            down, up = (lab.shlex.split(value) for value in lab.PROFILES["clean"])
            _link(tmp_path, down, up)
            lab._write_json(
                tmp_path / "control-responses" / path.name,
                {"success": True, "message": "Applied profile: clean", "down": down, "up": up},
            )
            await pilot.pause(0.3)
            assert not selector.disabled and selector.value == "clean"
            for side in ("down", "up"):
                assert app.query_one(f"#{side}-rate", Input).value == "50"
                for field in ("delay", "loss", "jitter", "corrupt"):
                    assert app.query_one(f"#{side}-{field}", Input).value == "0"
            assert "profile: Clean" in str(app.query_one("#link-mode", Static).render())
            selector.value = "leo_stressed"
            await pilot.pause(0.4)  # Polling must retain an unapplied selection.
            assert selector.value == "leo_stressed"
            assert await pilot.click("#apply-profile")
            path, _ = _take(tmp_path, "profile")
            lab._write_json(
                tmp_path / "control-responses" / path.name,
                {"success": False, "message": "Profile rejected"},
            )
            await pilot.pause(0.3)
            assert not selector.disabled
            assert app.query_one("#down-corrupt", Input).value == "0"
            assert "profile: Clean" in str(app.query_one("#link-mode", Static).render())
            assert "Profile rejected" in str(app.query_one("#control-feedback", Static).render())
            lab._write_json(tmp_path / "stopped.json", {})
            await pilot.pause(0.3)

    asyncio.run(exercise())


def test_dashboard_resizes_without_losing_controls(tmp_path: Path) -> None:
    app = LabApp(_config(tmp_path))

    async def exercise() -> None:
        async with app.run_test(size=(160, 52)) as pilot:
            for width, height in ((100, 32), (80, 24), (180, 55)):
                await pilot.resize_terminal(width, height)
                await pilot.press("f4")
                await pilot.pause()
                rate = app.query_one("#down-rate", Input)
                assert app.focused is rate
                assert rate.region.right <= width
                assert app.query_one("#apply-up", Button).is_mounted
                assert app.query_one("#profile-select", Select).region.right <= width
                assert all(button.region.height == 1 for button in app.query(Button))
                assert all(
                    button.content_size.width >= len(str(button.label)) + 2
                    for button in app.query(Button)
                )
                assert app.query_one("#down-rate", Input).region.height == 1
                await pilot.press("f6")
                assert app.focused is app.query_one("#payload-select", Select)
            lab._write_json(tmp_path / "stopped.json", {})
            await pilot.pause(0.3)

    asyncio.run(exercise())


def test_payload_selection_chooses_next_trial_without_changing_active_file(tmp_path: Path) -> None:
    app = LabApp(_config(tmp_path))

    async def exercise() -> None:
        async with app.run_test(size=(160, 52)) as pilot:
            await pilot.press("f6")
            await pilot.click("#payload-select")
            await pilot.press("home", "down", "down", "enter")
            selector = app.query_one("#payload-select", Select)
            assert selector.value == "64kib"
            assert not list((tmp_path / "requests").glob("*.json"))
            await pilot.press("f5")
            request_path, request = _take(tmp_path, "send")
            assert request["payload"] == "64kib" and selector.disabled
            source = {"path": str(tmp_path / "random-64kib.bin"), "size": 64 * 1024}
            lab._write_json(
                tmp_path / "control-responses" / request_path.name,
                {"success": True, "message": "Started trial 1", "source": source},
            )
            lab._write_json(
                tmp_path / "lab-status.json",
                {
                    "trial": 1,
                    "sender_running": True,
                    "source": source,
                },
            )
            await pilot.pause(0.3)
            assert "random-64kib.bin" in app.sub_title and not selector.disabled
            selector.value = "nested"
            await pilot.pause(0.3)
            assert "random-64kib.bin" in app.sub_title
            assert app.query_one("#send-trial", Button).disabled
            lab._write_json(
                tmp_path / "lab-status.json",
                {
                    "trial": 1,
                    "sender_running": False,
                    "last_success": True,
                    "source": source,
                },
            )
            await pilot.pause(0.3)
            await pilot.press("f5")
            _, request = _take(tmp_path, "send")
            assert request["payload"] == "nested"
            lab._write_json(tmp_path / "stopped.json", {})
            await pilot.pause(0.3)

    asyncio.run(exercise())


def test_cycle_toggle_cancels_transfers_and_leaves_link_controls_live(
    tmp_path: Path,
) -> None:
    from ssync.space_sync.lab_cycle import LabCycle

    app = LabApp(_config(tmp_path))

    async def exercise() -> None:
        async with app.run_test(size=(160, 52)) as pilot:
            await pilot.press("f7")
            path, _ = _take(tmp_path, "cycle-start")
            cycle = LabCycle()
            cycle.start(0)
            _, active = cycle.upcoming()
            cycle.started()
            lab._write_json(
                tmp_path / "control-responses" / path.name,
                {
                    "success": True,
                    "message": "Cycle started",
                },
            )
            lab._write_json(
                tmp_path / "lab-status.json",
                {
                    "trial": 1,
                    "sender_running": True,
                    "source": {"payload": "1kib"},
                    "cycle": cycle.status(active),
                },
            )
            await pilot.pause(0.3)
            assert str(app.query_one("#cycle-toggle", Button).label) == "Stop cycle"
            assert "Pass 1" in str(app.query_one("#cycle-status", Static).render())
            assert app.query_one("#payload-select", Select).disabled
            assert app.query_one("#send-trial", Button).disabled
            assert not app.query_one("#apply-down", Button).disabled
            assert not app.query_one("#apply-profile", Button).disabled
            await pilot.press("f5")
            assert not list((tmp_path / "requests").glob("*.json"))
            await pilot.press("f7")
            path, _ = _take(tmp_path, "cycle-stop")
            cycle.stop()
            lab._write_json(
                tmp_path / "control-responses" / path.name,
                {
                    "success": True,
                    "message": "Cycle stopped; cancelling 1 active trial(s)",
                },
            )
            lab._write_json(
                tmp_path / "lab-status.json",
                {
                    "trial": 1,
                    "sender_running": True,
                    "cancelling": True,
                    "cycle": cycle.status(active),
                },
            )
            await pilot.pause(0.3)
            assert "Cancelling" in str(app.query_one("#cycle-status", Static).render())
            assert not app.query_one("#payload-select", Select).disabled
            assert app.query_one("#send-trial", Button).disabled
            lab._write_json(
                tmp_path / "lab-status.json",
                {
                    "trial": 1,
                    "sender_running": False,
                    "last_success": True,
                    "cycle": cycle.status(None),
                },
            )
            await pilot.pause(0.3)
            assert not app.query_one("#send-trial", Button).disabled
            lab._write_json(tmp_path / "stopped.json", {})
            await pilot.pause(0.3)

    asyncio.run(exercise())


def test_dashboard_allows_new_primary_while_old_trials_repair(tmp_path: Path) -> None:
    config = _config(tmp_path)
    config.streaming_repairs = True
    lab._write_json(
        tmp_path / "lab-status.json",
        {
            "sender_running": True,
            "primary_running": False,
            "trial": 2,
            "inflight_trials": 2,
            "session": {
                "repairing_files": 3,
                "repair_policy": "weighted",
                "repair_share": 0.05,
                "oldest_request_s": 0.8,
                "primary_chunks": 100,
                "repair_chunks": 10,
            },
            "cycle": {"enabled": False},
        },
    )
    app = LabApp(config)

    async def exercise() -> None:
        async with app.run_test(size=(180, 52)) as pilot:
            await pilot.pause()
            app.poll_lab()
            assert not app.query_one("#send-trial", Button).disabled
            text = str(app.query_one("#trial-state", Static).render())
            assert "primary ready" in text and "weighted 5%" in text
            assert "3 repairing" in text and "100/10 new/repair" in text
            lab._write_json(tmp_path / "stopped.json", {})
            await pilot.pause(0.3)

    asyncio.run(exercise())


def test_stop_transfer_button_and_f8_cancel_manual_work(tmp_path: Path) -> None:
    app = LabApp(_config(tmp_path))

    async def exercise() -> None:
        async with app.run_test(size=(180, 52)) as pilot:
            await pilot.pause()
            assert app.query_one("#stop-transfer", Button).disabled
            lab._write_json(
                tmp_path / "lab-status.json",
                {
                    "trial": 1,
                    "sender_running": True,
                    "primary_running": False,
                    "inflight_trials": 1,
                    "cycle": {"enabled": False},
                },
            )
            await pilot.pause(0.3)
            # Repairs alone still count as active work that can be stopped.
            assert not app.query_one("#stop-transfer", Button).disabled
            assert await pilot.click("#stop-transfer")
            path, _ = _take(tmp_path, "cancel-transfers")
            lab._write_json(
                tmp_path / "control-responses" / path.name,
                {"success": True, "message": "Cancelling 1 active trial(s)"},
            )
            lab._write_json(
                tmp_path / "lab-status.json",
                {
                    "trial": 1,
                    "sender_running": True,
                    "primary_running": False,
                    "cancelling": True,
                    "cycle": {"enabled": False},
                },
            )
            await pilot.pause(0.3)
            assert app.query_one("#stop-transfer", Button).disabled
            assert app.query_one("#send-trial", Button).disabled
            lab._write_json(
                tmp_path / "lab-status.json",
                {
                    "trial": 1,
                    "sender_running": False,
                    "last_cancelled": True,
                    "last_success": False,
                    "cycle": {"enabled": False},
                },
            )
            await pilot.pause(0.3)
            assert "Cancelled" in str(app.query_one("#trial-state", Static).render())
            assert not app.query_one("#send-trial", Button).disabled
            lab._write_json(
                tmp_path / "lab-status.json",
                {
                    "trial": 2,
                    "sender_running": True,
                    "primary_running": True,
                    "cycle": {"enabled": False},
                },
            )
            await pilot.pause(0.3)
            await pilot.press("f8")
            _take(tmp_path, "cancel-transfers")
            lab._write_json(tmp_path / "stopped.json", {})
            await pilot.pause(0.3)

    asyncio.run(exercise())


@pytest.mark.parametrize("control", ["button", "f8"])
def test_manual_preparation_can_be_cancelled_while_send_response_is_pending(
    tmp_path: Path, control: str
) -> None:
    app = LabApp(_config(tmp_path))

    async def exercise() -> None:
        async with app.run_test(size=(180, 52)) as pilot:
            await pilot.pause()
            assert await pilot.click("#send-trial")
            send_path, _ = _take(tmp_path, "send")
            lab._write_json(
                tmp_path / "lab-status.json",
                {
                    "trial": 0,
                    "sender_running": False,
                    "manual_preparing": True,
                    "preparing_payload": "startup",
                    "cycle": {"enabled": False},
                },
            )
            # A large preparation still owns its response after the ordinary
            # control timeout; cancellation and link controls stay available.
            side, started = app._pending[send_path.stem]
            app._pending[send_path.stem] = (side, started - 11)
            await pilot.pause(0.3)
            assert send_path.stem in app._pending
            assert app.query_one("#send-trial", Button).disabled
            assert not app.query_one("#stop-transfer", Button).disabled
            assert not app.query_one("#apply-profile", Button).disabled
            assert not app.query_one("#apply-down", Button).disabled
            assert "Preparing startup file" in str(app.query_one("#trial-state", Static).render())
            if control == "button":
                assert await pilot.click("#stop-transfer")
            else:
                await pilot.press("f8")
            cancel_path, _ = _take(tmp_path, "cancel-transfers")
            await pilot.pause(0.3)
            assert app.query_one("#stop-transfer", Button).disabled
            lab._write_json(
                tmp_path / "control-responses" / send_path.name,
                {"success": False, "cancelled": True, "message": "Test file preparation cancelled"},
            )
            lab._write_json(
                tmp_path / "control-responses" / cancel_path.name,
                {"success": True, "message": "Cancelling 1 active trial(s)"},
            )
            lab._write_json(tmp_path / "lab-status.json", {"manual_preparing": False})
            await pilot.pause(0.3)
            assert not app._pending and not app._send_pending
            assert not app.query_one("#send-trial", Button).disabled
            assert app.query_one("#stop-transfer", Button).disabled
            lab._write_json(tmp_path / "stopped.json", {})
            await pilot.pause(0.3)

    asyncio.run(exercise())


@pytest.mark.parametrize("control", ["button", "f8"])
def test_manual_verification_can_be_cancelled_without_blocking_next_primary(
    tmp_path: Path, control: str
) -> None:
    app = LabApp(_config(tmp_path))

    async def exercise() -> None:
        async with app.run_test(size=(180, 52)) as pilot:
            lab._write_json(
                tmp_path / "lab-status.json",
                {
                    "trial": 1,
                    "sender_running": False,
                    "primary_running": False,
                    "verifying_trials": 1,
                    "last_success": None,
                    "cycle": {"enabled": False},
                },
            )
            await pilot.pause(0.3)
            assert "Verifying 1 trial" in str(app.query_one("#trial-state", Static).render())
            assert not app.query_one("#stop-transfer", Button).disabled
            assert not app.query_one("#send-trial", Button).disabled
            if control == "button":
                assert await pilot.click("#stop-transfer")
            else:
                await pilot.press("f8")
            path, _ = _take(tmp_path, "cancel-transfers")
            lab._write_json(
                tmp_path / "control-responses" / path.name,
                {"success": True, "message": "Cancelling 1 active trial(s)"},
            )
            lab._write_json(
                tmp_path / "lab-status.json",
                {
                    "trial": 1,
                    "sender_running": False,
                    "verifying_trials": 1,
                    "cancelling": True,
                    "cycle": {"enabled": False},
                },
            )
            await pilot.pause(0.3)
            assert app.query_one("#stop-transfer", Button).disabled
            assert app.query_one("#send-trial", Button).disabled
            lab._write_json(
                tmp_path / "lab-status.json",
                {
                    "trial": 1,
                    "sender_running": False,
                    "verifying_trials": 1,
                    "cycle": {"enabled": True},
                },
            )
            await pilot.pause(0.3)
            assert app.query_one("#stop-transfer", Button).disabled
            assert app.query_one("#send-trial", Button).disabled
            await pilot.press("f8")
            assert not list((tmp_path / "requests").glob("*.json"))
            lab._write_json(tmp_path / "stopped.json", {})
            await pilot.pause(0.3)

    asyncio.run(exercise())


def test_explicit_open_loop_overrides_sticky_feedback_label(tmp_path: Path) -> None:
    config = _config(tmp_path)
    app = LabApp(config)
    lab._write_json(
        tmp_path / "link.json",
        {
            "down_netem": lab.shlex.split(lab.PROFILES["open_loop_harsh"][0]),
            "up_netem": lab.shlex.split(lab.PROFILES["open_loop_harsh"][1]),
            "profile": "open_loop_harsh",
            "feedback": False,
        },
    )

    async def exercise() -> None:
        async with app.run_test(size=(160, 52)) as pilot:
            app.displayed_mode = ("FEEDBACK", "magenta")
            app.update_dashboard()
            await pilot.pause(0.1)
            assert "Mode: OPEN LOOP" in str(app.query_one("#summary", Static).render())
            assert app.query_one("#profile-select", Select).value == "open_loop_harsh"
            lab._write_json(
                tmp_path / "link.json",
                {
                    "down_netem": lab.shlex.split(lab.PROFILES["leo_harsh"][0]),
                    "up_netem": lab.shlex.split(lab.PROFILES["leo_harsh"][1]),
                    "profile": "leo_harsh",
                    "feedback": True,
                },
            )
            await pilot.pause(0.3)
            assert app.query_one("#profile-select", Select).value == "leo_harsh"

    asyncio.run(exercise())


def test_profile_matching_keeps_open_loop_policy_distinct(tmp_path: Path) -> None:
    config = _config(tmp_path)
    down, up = (lab.shlex.split(value) for value in lab.PROFILES["open_loop_harsh"])
    assert lab._profile_name(down, up, "clean") == "leo_harsh"
    assert lab._profile_name(down, up, "open_loop_harsh") == "open_loop_harsh"
    assert lab._profile_name(config.down, config.up, "open_loop_harsh") == "custom"
    config.feedback = False
    for profile in lab.PROFILES:
        config.profile = profile
        assert not config.effective_feedback


def test_dashboard_counts_downlink_traffic_when_repeats_add_no_new_data(tmp_path: Path) -> None:
    config = _config(tmp_path)
    app = LabApp(config)

    def sample(timestamp: float, sent_bytes: int, handle: str = "83c7:") -> None:
        lab._write_json(
            tmp_path / "link.json",
            {
                "time": timestamp,
                "feedback": False,
                "forward": (
                    f"qdisc netem {handle} root limit 10000 rate 100Mbit\n"
                    f" Sent {sent_bytes} bytes 100 pkt (dropped 4, overlimits 0 requeues 0)\n"
                ),
            },
        )

    async def exercise() -> None:
        sample(10, 1_000_000)
        async with app.run_test(size=(160, 52)) as pilot:
            await pilot.pause()
            summary = app.query_one("#summary", Static)
            assert not app.snapshots
            sample(11, 13_000_000)
            app.update_dashboard()
            assert "Downlink traffic 96.00 Mbps · New data 0 bps" in str(summary.render())
            app.update_dashboard()  # The UI refreshes faster than the link sampler.
            assert "Downlink traffic 96.00 Mbps" in str(summary.render())
            sample(12, 13_000_000)
            app.update_dashboard()
            assert "Downlink traffic 0 bps" in str(summary.render())
            sample(13, 14_000_000, handle="83c8:")
            app.update_dashboard()
            assert "Downlink traffic —" in str(summary.render())

    asyncio.run(exercise())


def test_lab_app_hides_transient_verified_repeat_rows(tmp_path: Path) -> None:
    app = LabApp(_config(tmp_path))

    async def exercise() -> None:
        async with app.run_test(size=(120, 40)) as pilot:
            await pilot.pause()
            app._update_completed_replays(
                [
                    {
                        "type": "completed_arrival",
                        "transfer_id_hex": "aa" * 16,
                        "file_name": "done.bin",
                        "file_size": 1200,
                        "chunk_size": 1200,
                        "total_chunks": 1,
                        "arrival_cursor_chunk": 0,
                        "ts_s": 100.0,
                    }
                ],
                100.0,
            )
            assert not app.snapshots
            assert not app._completed_replays

    asyncio.run(exercise())
