"""Monitor actions remain attached to the peer and file that the operator chose."""

from __future__ import annotations

import asyncio
import threading
from contextlib import ExitStack
from pathlib import Path
from typing import Any

import pytest
from test_monitor_actions import _monitor, _settle, _shown
from test_node import free_port, make_node

from ssync.space_sync.monitor import ConfirmDialog, FileTable, MonitorApp
from ssync.space_sync.node_control import ControlError, ControlServer, call


def test_confirmation_cannot_delete_or_take_from_a_replacement_peer(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr("ssync.space_sync.monitor._NODE_POLL_INTERVAL_S", 120)

    async def scenario() -> None:
        ports: set[int] = set()
        while len(ports) < 3:
            ports.add(free_port())
        ground_port, first_port, second_port = ports
        sock = tmp_path / "control"
        first, second = tmp_path / "first", tmp_path / "second"

        def connect(stack: ExitStack, port: int, root: Path) -> None:
            ground = stack.enter_context(make_node(ground_port, port, root, auto_list=False))
            server = ControlServer(ground, sock)
            server.start()
            stack.callback(server.stop)
            call(sock, {"op": "ls"})

        with ExitStack() as peers, ExitStack() as original, ExitStack() as replacement:
            for port, folder in ((first_port, first), (second_port, second)):
                export = folder / "export"
                export.mkdir(parents=True)
                (export / "report").write_text(folder.name)
                peers.enter_context(
                    make_node(
                        port,
                        ground_port,
                        folder,
                        export_dir=export,
                        allow_delete=True,
                        auto_list=False,
                    )
                )
            connect(original, first_port, tmp_path / "one")
            app = MonitorApp(tmp_path / "in", refresh_interval_s=60, control_socket=sock)
            async with app.run_test(size=(120, 40)) as pilot:
                await _settle(app, pilot)
                await pilot.press("2")
                await pilot.click("#peer-delete")
                assert isinstance(app.screen, ConfirmDialog)
                confirmed = app._listing_context
                assert confirmed
                original.close()
                connect(replacement, second_port, tmp_path / "two")
                # Confirm before the next poll. Only the daemon knows it restarted.
                await pilot.click("#yes")
                await _settle(app, pilot)
                assert "selected peer changed" in _shown(app, "#status")
                for op in ("confirmed_rm", "confirmed_take"):
                    with pytest.raises(ControlError, match="selected peer changed"):
                        call(sock, {"op": op, "path": "report", "expected_peer_context": confirmed})
                assert (first / "export/report").read_text() == "first"
                assert (second / "export/report").read_text() == "second"

    asyncio.run(scenario())


def test_queued_file_actions_follow_the_path_at_keypress(tmp_path: Path) -> None:
    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            await pilot.press("2")
            table = app.query_one("#peer-files", FileTable)
            table.move_cursor(row=1)
            table.action_choose()
            node.files.insert(0, {"path": "0.bin", "size": 1})
            app._show_listing(node.files.copy())
            await pilot.pause()
            await _settle(app, pilot)
            assert [request["path"] for request in node.requests] == ["b.bin"]
            table.action_choose()
            node.files = [entry for entry in node.files if entry["path"] != "b.bin"]
            app._show_listing(node.files.copy())
            await pilot.pause()
            await _settle(app, pilot)
            assert len(node.requests) == 1

    asyncio.run(scenario())


def test_confirming_after_monitor_has_switched_peers_keeps_the_new_selection(
    tmp_path: Path,
) -> None:
    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            await pilot.press("2")
            await pilot.click("#peer-take")
            assert isinstance(app.screen, ConfirmDialog)
            node.status.update(peer="new-peer", peer_context="instance-B/new-peer")
            app.poll_node()
            await _settle(app, pilot)
            assert app.node_status and app.node_status["peer"] == "new-peer"
            app.peer_selected.add("a.bin")
            await pilot.click("#yes")
            await _settle(app, pilot)
            assert not node.requests and app.peer_selected == {"a.bin"}
            assert "selected peer changed" in _shown(app, "#status")

    asyncio.run(scenario())


def test_live_ipc_rebind_preserves_replacement_and_detaches_disabled_inbox(tmp_path: Path) -> None:
    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        app.follow_node_inbox = app.follow_node_ipc = True
        directory = tmp_path / "real"
        directory.mkdir()
        link = tmp_path / "alias"
        link.symlink_to(directory, target_is_directory=True)
        ipc = link / "events"
        node.status["monitor_ipc_socket"] = str(ipc)
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            assert ipc.is_socket()
            ipc.rename(tmp_path / "moved")
            ipc.write_text("independent")
            inbox, new_ipc = tmp_path / "next", link / "new.sock"
            inbox.mkdir()
            (inbox / "old-report").write_bytes(b"old")
            node.status.update(inbox_dir=str(inbox), monitor_ipc_socket=str(new_ipc))
            app.poll_node()
            await _settle(app, pilot)
            assert ipc.read_text() == "independent" and new_ipc.is_socket()
            app.refresh_transfers()
            assert app.completed_count == 1
            node.status.update(inbox_dir=None, monitor_ipc_socket=None)
            app.poll_node()
            await _settle(app, pilot)
            app.refresh_transfers()
            assert app.output_dir is None and app.ipc_sock is None and not new_ipc.exists()
            assert app.completed_count == app.completed_size == 0
            assert "No inbox configured" in _shown(app, "#summary")
            app.action_clear_received()
            assert not isinstance(app.screen, ConfirmDialog)

    asyncio.run(scenario())


def test_delayed_poll_cannot_restore_old_inbox_or_ipc(tmp_path: Path) -> None:
    async def scenario() -> None:
        app, node = _monitor(tmp_path)
        app.follow_node_inbox = app.follow_node_ipc = True
        async with app.run_test(size=(120, 40)) as pilot:
            await _settle(app, pilot)
            captured, release, delivered = threading.Event(), threading.Event(), threading.Event()

            def delayed(request: dict[str, Any], timeout: float = 30) -> dict[str, Any]:
                result = node(request, timeout)
                if request["op"] == "status" and not captured.is_set():
                    captured.set()
                    assert release.wait(5)
                    delivered.set()
                return result

            app._call = delayed  # type: ignore[method-assign]
            app.poll_node()
            try:
                assert await asyncio.to_thread(captured.wait, 2)
                inbox, ipc = tmp_path / "new", tmp_path / "new.sock"
                node.status.update(
                    inbox_dir=str(inbox), peer="new-peer", monitor_ipc_socket=str(ipc)
                )
                app.poll_node()
                async with asyncio.timeout(3):
                    while app.output_dir != inbox:
                        await asyncio.sleep(0.01)
            finally:
                release.set()
            assert await asyncio.to_thread(delivered.wait, 2)
            await _settle(app, pilot)
            assert app.node_status and app.node_status["peer"] == "new-peer"
            assert app.output_dir == inbox and app.monitor_ipc_socket == ipc and ipc.is_socket()

    asyncio.run(scenario())
