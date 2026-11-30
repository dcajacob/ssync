"""The monitor's screens and what its buttons ask of the node.

A stand-in answers in place of a running node, so each test checks the requests
the monitor makes and what it then shows.
"""

from __future__ import annotations

import asyncio
import json
from pathlib import Path
from typing import Any

from textual.pilot import Pilot
from textual.widgets import Button, ContentSwitcher, Static, Tabs

from ssync.space_sync.monitor import (
    ConfirmDialog,
    FileTable,
    MenuDialog,
    MonitorApp,
    RateDialog,
    _parse_rate_mbps,
    _pass_state,
    _selection_label,
)
from ssync.space_sync.node_control import ControlError

# A row's place inside the file table: below its border and its header.
_FIRST_ROW_Y = 2
_BOX_X = 2
_NAME_X = 10
# A button takes no second press until its pressed look has worn off.
_BUTTON_REST_S = 0.3


class FakeNode:
    """Answers the monitor's control requests and keeps the ones that act."""

    def __init__(self, inbox: Path) -> None:
        self.requests: list[dict[str, Any]] = []
        self.fail: dict[str, str] = {}
        self.files = [
            {"path": "a.bin", "size": 1000},
            {"path": "b.bin", "size": 2000},
            {"path": "c.bin", "size": 3000},
            {"path": "logs/d.txt", "size": 40},
        ]
        self.status: dict[str, Any] = {
            "peer": "10.0.0.2:9000",
            "peer_context": "instance-A/10.0.0.2:9000",
            "peer_heard_s_ago": 0.5,
            "link": "two-way",
            "silent": True,
            "holding": True,
            "pass_ends_in_s": None,
            "sending": [],
            "inbox_dir": str(inbox),
            "outbox_dir": None,
            "peer_listing_age_s": 3.0,
            "max_data_rate_bps": 1_000_000_000,
            "chunk_size": 1200,
            "dscp": 1,
            "wait_for_pass": True,
        }

    def __call__(self, request: dict[str, Any], timeout: float = 30.0) -> dict[str, Any]:
        op = request["op"]
        if op == "status":
            if "status" in self.fail:
                raise ControlError(self.fail["status"])
            return {"status": dict(self.status), "files": list(self.files)}
        if op == "ls" and request.get("cached"):
            return {"files": list(self.files)}
        self.requests.append(dict(request))
        if op.startswith("confirmed_"):
            if request.get("expected_peer_context") != self.status["peer_context"]:
                raise ControlError("the selected peer changed")
            op = op.removeprefix("confirmed_")
        if op in self.fail:
            raise ControlError(self.fail[op])
        if op == "ls":
            return {"files": list(self.files)}
        if op == "rm":
            self.files = [entry for entry in self.files if entry["path"] != request["path"]]
        if op == "pass":
            started = request["action"] == "start"
            self.status |= {
                "holding": not started,
                "silent": not started,
                "pass_ends_in_s": request.get("seconds") if started else None,
            }
            return {"status": dict(self.status)}
        return {}


def _monitor(tmp_path: Path) -> tuple[MonitorApp, FakeNode]:
    inbox = tmp_path / "in"
    node = FakeNode(inbox)
    app = MonitorApp(inbox, refresh_interval_s=60, control_socket=tmp_path / "node.sock")
    app._call = node  # type: ignore[method-assign]
    return app, node


async def _settle(app: MonitorApp, pilot: Pilot[int]) -> None:
    await app.workers.wait_for_complete()
    await pilot.pause()


def _shown(app: MonitorApp, selector: str) -> str:
    return str(app.query_one(selector, Static).render())


async def _click_row(pilot: Pilot[int], row: int, *, box: bool = False, **how: Any) -> None:
    offset = (_BOX_X if box else _NAME_X, _FIRST_ROW_Y + row)
    assert await pilot.click("#peer-files", offset=offset, **how)


def test_pass_state_words() -> None:
    assert _pass_state({"holding": True, "silent": True}) == ("silent, no pass", "yellow", False)
    words, _style, is_open = _pass_state({"holding": True, "silent": False})
    assert words == "answering the peer, no pass" and not is_open
    status: dict[str, object] = {"holding": False, "silent": False, "pass_ends_in_s": 552.0}
    assert _pass_state(status)[0] == "pass open, 9:12 left"
    # The node is asked every two seconds; the clock runs down in between.
    assert _pass_state(status, elapsed_s=2.0)[0] == "pass open, 9:10 left"
    assert _pass_state(status, elapsed_s=900.0)[0] == "pass open, 0:00 left"
    assert _pass_state({"holding": False, "pass_ends_in_s": 7300})[0] == "pass open, 2:01:40 left"
    assert _pass_state({"holding": False, "pass_ends_in_s": None}) == (
        "pass open until stopped",
        "bold green",
        True,
    )


def test_selection_label_and_typed_rates() -> None:
    assert _selection_label([]) == "No file chosen"
    assert _selection_label([{"path": "logs/a.bin", "size": 5}]) == "logs/a.bin"
    two = [{"path": "a", "size": 1024}, {"path": "b", "size": 1024}]
    assert _selection_label(two) == "2 files, 2.00 KiB"
    assert _parse_rate_mbps("2.5") == 2_500_000
    assert _parse_rate_mbps(" 0.001 ") == 1000
    for unusable in ("", "abc", "0", "-3", "0.0001", "nan", "inf"):
        assert _parse_rate_mbps(unusable) is None


def test_screens_switch_by_tab_and_by_key(tmp_path: Path) -> None:
    async def scenario() -> None:
        app, _node = _monitor(tmp_path)
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            switcher = app.query_one("#screens", ContentSwitcher)
            assert switcher.current == "screen-transfers"
            await pilot.press("2")
            assert switcher.current == "screen-files" and app.focused is app.query_one(
                "#peer-files"
            )
            await pilot.press("3")
            assert switcher.current == "screen-link"
            await pilot.click("#tab-transfers")
            assert switcher.current == "screen-transfers"
            assert app.focused is app.query_one("#transfers")

    asyncio.run(scenario())


def test_without_a_node_there_is_one_screen(tmp_path: Path) -> None:
    async def scenario() -> None:
        app = MonitorApp(tmp_path, refresh_interval_s=60)
        async with app.run_test(size=(120, 40)) as pilot:
            assert app.query_one("#tabs", Tabs).tab_count == 1
            assert not app.query("#pass-toggle") and not app.query("#peer-files")
            assert "no node attached" in _shown(app, "#linkbar")
            await pilot.press("2", "3")
            assert app.query_one("#screens", ContentSwitcher).current == "screen-transfers"
            await pilot.press("g")
            assert "needs a running node" in _shown(app, "#status")

    asyncio.run(scenario())


def test_link_line_reports_an_unreachable_node(tmp_path: Path) -> None:
    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        node.fail["status"] = "no node is running at /run/ssync.sock"
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            assert "node unreachable: no node is running" in _shown(app, "#linkbar")
            del node.fail["status"]
            app.poll_node()
            await _settle(app, pilot)
            line = _shown(app, "#linkbar")
            assert "two-way" in line and "peer 10.0.0.2:9000" in line and "cap 1.00 Gbps" in line

    asyncio.run(scenario())


def test_ticked_files_are_fetched_together(tmp_path: Path) -> None:
    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        (tmp_path / "in").mkdir(exist_ok=True)
        (tmp_path / "in" / "c.bin").write_bytes(b"x" * 3000)  # already here, same size
        (tmp_path / "in" / "b.bin").write_bytes(b"x" * 5)  # an older, shorter copy
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            await pilot.press("2")
            table = app.query_one("#peer-files", FileTable)
            assert table.row_count == 4
            assert [table.get_cell(name, "Here").plain for name in ("b.bin", "c.bin")] == [
                "",
                "in inbox",
            ]
            # With nothing ticked, the buttons act on the row under the cursor.
            assert _shown(app, "#peer-target") == "a.bin:"
            await pilot.press("down")
            assert _shown(app, "#peer-target") == "b.bin:"

            await _click_row(pilot, 1, box=True)
            await _click_row(pilot, 2, box=True)
            assert app.peer_selected == {"b.bin", "c.bin"}
            assert table.get_cell("b.bin", "Box").plain == "☑"
            assert _shown(app, "#peer-target") == "2 files, 4.88 KiB:"
            await _click_row(pilot, 2, box=True)  # a second click takes it out again
            await pilot.press("up", "up", "space")  # and the keyboard ticks the row it is on
            assert app.peer_selected == {"a.bin", "b.bin"}

            await pilot.click("#peer-get")
            await _settle(app, pilot)
            assert node.requests == [
                {"op": "get", "path": "a.bin", "now": False},
                {"op": "get", "path": "b.bin", "now": False},
            ]
            assert "Asked the peer for 2 files" in _shown(app, "#status")
            assert not app.peer_selected and table.get_cell("a.bin", "Box").plain == "☐"

            node.requests.clear()
            await _click_row(pilot, 3)
            await pilot.click("#peer-get-now")
            await _settle(app, pilot)
            assert node.requests == [{"op": "get", "path": "logs/d.txt", "now": True}]
            assert "logs/d.txt, ahead of everything else" in _shown(app, "#status")

    asyncio.run(scenario())


def test_clicks_choose_one_file_a_range_or_the_default_action(tmp_path: Path) -> None:
    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            await pilot.press("2")
            await _click_row(pilot, 0, box=True)
            await _click_row(pilot, 2)  # a click on a name chooses that file alone
            assert not app.peer_selected and _shown(app, "#peer-target") == "c.bin:"
            await _click_row(pilot, 0)
            await _click_row(pilot, 2, shift=True)
            assert app.peer_selected == {"a.bin", "b.bin", "c.bin"}

            # A double click gets the file; so does Enter, for the row under the cursor.
            await _click_row(pilot, 3, times=2)
            await _settle(app, pilot)
            assert node.requests == [{"op": "get", "path": "logs/d.txt", "now": False}]
            await pilot.press("up", "enter")
            await _settle(app, pilot)
            assert node.requests[1:] == [{"op": "get", "path": "c.bin", "now": False}]
            # The shortcut from before the buttons still asks for it now.
            await pilot.press("g")
            await _settle(app, pilot)
            assert node.requests[2:] == [{"op": "get", "path": "c.bin", "now": True}]

    asyncio.run(scenario())


def test_take_and_delete_ask_first(tmp_path: Path) -> None:
    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            await pilot.press("2")
            await _click_row(pilot, 0, box=True)
            await _click_row(pilot, 1, box=True)

            await pilot.click("#peer-take")
            assert isinstance(app.screen, ConfirmDialog)
            assert "Take 2 files" in app.screen.heading and "a.bin" in app.screen.lines
            await pilot.click("#no")
            await _settle(app, pilot)
            assert node.requests == [] and app.peer_selected == {"a.bin", "b.bin"}
            await pilot.click("#peer-take")
            await pilot.click("#yes")
            await _settle(app, pilot)
            assert [(r["op"], r["path"]) for r in node.requests] == [
                ("confirmed_take", "a.bin"),
                ("confirmed_take", "b.bin"),
            ]
            assert "Taking 2 files from the peer" in _shown(app, "#status")

            node.requests.clear()
            await _click_row(pilot, 2)
            await pilot.click("#peer-delete")
            assert isinstance(app.screen, ConfirmDialog)
            assert app.screen.heading == "Delete c.bin on the peer?"
            assert app.focused is app.screen.query_one("#no")  # Enter keeps the file
            await pilot.press("enter")
            await _settle(app, pilot)
            assert node.requests == []
            await pilot.click("#peer-delete")
            await pilot.click("#yes")
            await _settle(app, pilot)
            # The list is asked for again, so the deleted file leaves the screen.
            assert node.requests == [
                {
                    "op": "confirmed_rm",
                    "path": "c.bin",
                    "expected_peer_context": node.status["peer_context"],
                },
                {
                    "op": "ls",
                    "path": "",
                    "recursive": True,
                    "expected_peer_context": node.status["peer_context"],
                },
            ]
            table = app.query_one("#peer-files", FileTable)
            assert [key.value for key in table.rows] == ["a.bin", "b.bin", "logs/d.txt"]
            assert "Deleted c.bin on the peer" in _shown(app, "#status")

    asyncio.run(scenario())


def test_rate_limit_is_shared_by_the_chosen_files(tmp_path: Path) -> None:
    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            await pilot.press("2")
            await _click_row(pilot, 0, box=True)
            await _click_row(pilot, 1, box=True)
            await pilot.click("#peer-limit")
            assert isinstance(app.screen, RateDialog)
            await pilot.click("#rate-10000000")
            await _settle(app, pilot)
            first, second = node.requests
            assert first["max_rate_bps"] == second["max_rate_bps"] == 10_000_000
            assert first["rate_group"] == second["rate_group"] and len(first["rate_group"]) == 16
            assert "at up to 10.00 Mbps" in _shown(app, "#status")

            # A typed rate is checked before anything is asked for.
            node.requests.clear()
            await pilot.click("#peer-limit")
            dialog = app.screen
            await pilot.click("#rate-other")
            await pilot.press("0")
            await pilot.click("#rate-go")
            assert app.screen is dialog and "Enter a rate" in str(
                dialog.query_one("#rate-error", Static).render()
            )
            await pilot.click("#rate-other")
            await pilot.press("q")  # typing: it must not quit the monitor behind
            assert app.is_running and "Enter a rate" not in str(
                dialog.query_one("#rate-error", Static).render()
            )
            await pilot.press("backspace", "backspace", "2", ".", "5", "enter")
            await _settle(app, pilot)
            assert [r["max_rate_bps"] for r in node.requests] == [2_500_000]
            # Nothing is ticked any more, so it is the row the cursor was left on.
            assert node.requests[0]["path"] == "b.bin"

            node.requests.clear()
            await pilot.click("#peer-limit")
            await pilot.press("escape")
            await _settle(app, pilot)
            assert node.requests == []

    asyncio.run(scenario())


def test_a_refused_request_is_reported_and_the_rest_are_not_tried(tmp_path: Path) -> None:
    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        node.fail["get"] = "this node is silent: open a pass"
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            await pilot.press("2")
            for row in range(3):
                await _click_row(pilot, row, box=True)
            await pilot.click("#peer-get")
            await _settle(app, pilot)
            assert len(node.requests) == 1
            assert "Get failed: this node is silent: open a pass" in _shown(app, "#status")

            node.fail = {"ls": "the peer did not answer"}
            await pilot.click("#peer-refresh")
            await _settle(app, pilot)
            assert "List not refreshed: the peer did not answer" in _shown(app, "#status")
            node.fail = {}
            node.files.append({"path": "new.bin", "size": 7})
            await pilot.pause(_BUTTON_REST_S)
            await pilot.click("#peer-refresh")
            await _settle(app, pilot)
            assert app.query_one("#peer-files", FileTable).row_count == 5
            assert "The peer has 5 files" in _shown(app, "#status")

    asyncio.run(scenario())


def test_pass_is_opened_and_stopped_from_the_link_line_and_the_link_screen(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            toggle = app.query_one("#pass-toggle", Button)
            assert (
                "silent, no pass" in _shown(app, "#linkbar") and str(toggle.label) == "Start pass"
            )
            await pilot.click("#pass-toggle")
            await _settle(app, pilot)
            assert node.requests == [{"op": "pass", "action": "start", "seconds": 600.0}]
            assert "pass open, 10:00 left" in _shown(app, "#linkbar")
            assert str(toggle.label) == "Stop pass"
            assert "Pass open for 10:00" in _shown(app, "#status")
            await pilot.pause(_BUTTON_REST_S)
            await pilot.click("#pass-toggle")
            await _settle(app, pilot)
            assert node.requests[1] == {"op": "pass", "action": "stop"}
            assert "silent, no pass" in _shown(app, "#linkbar")
            # The label changes length; the button must still show all of it.
            assert str(toggle.label) == "Start pass" and toggle.size.width >= len("Start pass") + 2

            node.requests.clear()
            await pilot.press("3")
            assert "Silent, no pass" in _shown(app, "#pass-state")
            details = _shown(app, "#link-info")
            assert (
                "Data rate cap   1.00 Gbps" in details and "Chunk size      1,200 bytes" in details
            )
            assert "waits for a pass" in details
            for button in ("#pass-300", "#pass-open", "#pass-stop"):
                await pilot.click(button)
                await _settle(app, pilot)
            assert node.requests == [
                {"op": "pass", "action": "start", "seconds": 300.0},
                {"op": "pass", "action": "start"},
                {"op": "pass", "action": "stop"},
            ]
            node.fail["pass"] = "a pass lasts at most a day"
            await pilot.click("#pass-600")
            await _settle(app, pilot)
            assert "Pass not changed: a pass lasts at most a day" in _shown(app, "#status")

    asyncio.run(scenario())


def test_keys_move_in_the_list_that_is_on_screen(tmp_path: Path) -> None:
    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        (tmp_path / "in").mkdir(exist_ok=True)
        (tmp_path / "in" / ".ssync-journal.json").write_text(
            json.dumps(
                {
                    "transfers": [
                        {
                            "transfer_id_hex": f"id{i}",
                            "manifest": {
                                "file_name": f"file-{i}.bin",
                                "file_size": 640,
                                "chunk_size": 64,
                                "total_chunks": 10,
                            },
                            "received_ranges": [[0, 3]],
                        }
                        for i in range(3)
                    ]
                }
            )
        )
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            await pilot.press("k", "k", "j")
            assert app.selected_index == 1 and _shown(app, "#transfer-target") == "file-1.bin:"
            await pilot.press("2", "j", "down")
            assert app.selected_index == 1  # the transfers list is not on screen
            assert app.query_one("#peer-files", FileTable).cursor_row == 1
            await pilot.press("1")
            await pilot.click("#cancel-incoming")
            await _settle(app, pilot)
            assert node.requests == [{"op": "cancel", "path": "file-1.bin"}]
            assert "Cancelled file-1.bin on the peer" in _shown(app, "#status")

    asyncio.run(scenario())


def test_more_menu(tmp_path: Path) -> None:
    async def scenario() -> None:
        app, _node = _monitor(tmp_path)
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            await pilot.click("#more")
            assert isinstance(app.screen, MenuDialog)
            await pilot.click("#menu-reset")
            await pilot.pause()
            assert "Counters reset" in _shown(app, "#status")
            await pilot.click("#more")
            await pilot.click("#menu-keys")
            await pilot.pause()
            assert isinstance(app.screen, ConfirmDialog) and "Tick or untick" in app.screen.lines[0]
            await pilot.press("escape")
            await pilot.click("#more")
            await pilot.click("#menu-clear")
            await pilot.pause()
            assert (
                isinstance(app.screen, ConfirmDialog) and "Clear everything" in app.screen.heading
            )
            await pilot.press("escape")
            await pilot.click("#more")
            await pilot.press("escape")
            assert not isinstance(app.screen, MenuDialog) and app.is_running
            await pilot.click("#more")
            await pilot.click("#menu-quit")
            await pilot.pause()
        assert app.return_code == 0

    asyncio.run(scenario())


def test_missing_first_selection_does_not_skip_the_next_file(tmp_path: Path) -> None:
    from unittest.mock import Mock

    app, _ = _monitor(tmp_path)
    for op, reason in (
        ("get", "busy"),
        ("get", "not_found"),
        ("take", "not_found"),
        ("rm", "not_found"),
    ):
        call_node = Mock(
            side_effect=[
                ControlError("file unavailable", result=reason),
                {},
                {"files": []},
            ]
        )
        report = Mock()
        app._call = call_node  # type: ignore[method-assign]
        app.call_from_thread = report  # type: ignore[method-assign]
        app._send_peer_requests(op, ["gone", "available"], {}, "2 files")
        assert [call.args[0]["path"] for call in call_node.call_args_list[:2]] == [
            "gone",
            "available",
        ]
        assert "1 of 2 files" in report.call_args.args[1]
        assert "gone: file unavailable" in report.call_args.args[1]


def test_monitor_preserves_cursor_and_new_ticks_at_worker_completion(tmp_path: Path) -> None:
    from unittest.mock import Mock

    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            await pilot.press("2")
            table = app.query_one("#peer-files", FileTable)
            table.move_cursor(row=1)
            node.files.insert(0, {"path": "0.bin", "size": 1})
            app._show_listing(node.files.copy())
            assert app.peer_files[table.cursor_row]["path"] == "b.bin"
            app.peer_selected.add("b.bin")
            app.run_worker = Mock()  # type: ignore[method-assign]
            app._peer_request("get", [app.peer_files[table.cursor_row]])
            app.peer_selected.update(("b.bin", "c.bin"))
            app._peer_requests_done("done", "green", None)
            assert app.peer_selected == {"b.bin", "c.bin"}

    asyncio.run(scenario())


def test_monitor_reselects_node_paths_and_resets_link_details(tmp_path: Path) -> None:
    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        app.follow_node_inbox = app.follow_node_ipc = True
        node.status.update(holding=False, silent=False, pass_ends_in_s=300)
        old = tmp_path / "old.sock"
        node.status["monitor_ipc_socket"] = str(old)
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            assert old.is_socket()
            await pilot.press("3")
            assert "open" in _shown(app, "#pass-state").lower()
            app._show_node(None, [], "offline")
            assert "open" not in _shown(app, "#pass-state").lower()
            assert "offline" in _shown(app, "#link-info")
            previous = app.output_dir
            inbox, ipc = tmp_path / "second", tmp_path / "new.sock"
            node.status.update(inbox_dir=str(inbox), monitor_ipc_socket=str(ipc))
            app._show_node(node.status, node.files, None)
            assert app.output_dir == inbox and ipc.is_socket() and not old.exists()
            app.clear_received(previous)
            assert not node.requests
            app.clear_received()
            assert node.requests[-1] == {"op": "clear_inbox", "expected": str(inbox)}
            app.follow_node_ipc = False
            node.status.update(inbox_dir=str(tmp_path / "third"), monitor_ipc_socket=str(old))
            app._show_node(node.status, node.files, None)
            assert app.monitor_ipc_socket == ipc

    asyncio.run(scenario())


def test_rates_fit_unsigned_wire_field() -> None:
    import argparse

    import pytest

    from ssync.space_sync.client_cli import rate_limit_bps
    from ssync.space_sync.node_requests import MAX_RATE_LIMIT_BPS, encode_rate_limit

    assert _parse_rate_mbps("18446744073709.551615") == MAX_RATE_LIMIT_BPS
    assert _parse_rate_mbps("18446744073709.551616") is None
    assert _parse_rate_mbps("1e308") is None
    assert encode_rate_limit(MAX_RATE_LIMIT_BPS) == bytes([255]) * 8
    with pytest.raises(ValueError):
        encode_rate_limit(MAX_RATE_LIMIT_BPS + 1)
    with pytest.raises(argparse.ArgumentTypeError):
        rate_limit_bps("1e308")
