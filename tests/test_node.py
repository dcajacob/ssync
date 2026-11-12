from __future__ import annotations

import os
import socket
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from ssync.space_sync import cli
from ssync.space_sync.node import Node, NodeConfig
from ssync.space_sync.node_control import ControlError, ControlServer, call
from ssync.space_sync.types import SenderConfig


def wait_for(predicate: Callable[[], bool], timeout: float = 15) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline
        time.sleep(0.05)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def make_node(port: int, peer_port: int, root: Path, **extra: object) -> Node:
    settings: dict[str, object] = {
        "peer": ("127.0.0.1", peer_port),
        "bind_host": "127.0.0.1",
        "bind_port": port,
        "incoming_dir": root / "in",
        "outbox_scan_interval_s": 0.2,
        "sender": SenderConfig(chunk_size=1000, feedback_wait_s=0.3),
    }
    return Node(NodeConfig(**{**settings, **extra}))  # type: ignore[arg-type]


@pytest.fixture
def ports() -> tuple[int, int]:
    return free_port(), free_port()


@pytest.fixture
def craft_root(tmp_path: Path) -> Path:
    root = tmp_path / "craft"
    (root / "outbox" / "pass").mkdir(parents=True)
    (root / "outbox" / "pass" / "a.bin").write_bytes(os.urandom(30_000))
    (root / "outbox" / "b.bin").write_bytes(os.urandom(5_000))
    (root / "export").mkdir()
    (root / "export" / "log.txt").write_bytes(b"log")
    return root


def craft_node(ports: tuple[int, int], craft_root: Path) -> Node:
    return make_node(
        ports[0],
        ports[1],
        craft_root,
        outbox_dir=craft_root / "outbox",
        outbox_remote_prefix="down",
        export_dir=craft_root / "export",
    )


def outbox_states(node: Node) -> dict[str, str]:
    return {row["path"]: row["state"] for row in node.outbox_status()}


def test_outbox_is_sent_once_and_again_only_when_a_file_changes(
    ports: tuple[int, int], craft_root: Path, tmp_path: Path
) -> None:
    ground_in = tmp_path / "ground" / "in"
    with make_node(ports[1], ports[0], tmp_path / "ground"):
        with craft_node(ports, craft_root) as craft:
            wait_for(lambda: set(outbox_states(craft).values()) == {"verified_complete"})
            assert outbox_states(craft).keys() == {"pass/a.bin", "b.bin"}
        assert (ground_in / "down" / "pass" / "a.bin").read_bytes() == (
            craft_root / "outbox" / "pass" / "a.bin"
        ).read_bytes()
        # A restarted node remembers what it already delivered.
        with craft_node(ports, craft_root) as craft:
            time.sleep(0.8)
            assert not craft.session().handles
            changed = craft_root / "outbox" / "b.bin"
            changed.write_bytes(b"new content")
            os.utime(changed, ns=(time.time_ns(), time.time_ns()))
            wait_for(lambda: len(craft.session().handles) == 1)
            wait_for(lambda: outbox_states(craft)["b.bin"] == "verified_complete")
        assert (ground_in / "down" / "b.bin").read_bytes() == b"new content"


def test_outbox_goes_out_once_open_loop_when_the_peer_is_silent(
    ports: tuple[int, int], craft_root: Path
) -> None:
    with craft_node(ports, craft_root) as craft:  # nothing listens on the peer port
        wait_for(lambda: set(outbox_states(craft).values()) == {"sent_unconfirmed"}, timeout=20)
        sent = len(craft.session().handles)
        time.sleep(0.8)
        assert len(craft.session().handles) == sent == 2
        assert craft.endpoint.link_state() == "silent"


@pytest.fixture
def linked(
    ports: tuple[int, int], craft_root: Path, tmp_path: Path
) -> Iterator[tuple[Node, Node, Path]]:
    with (
        craft_node(ports, craft_root) as craft,
        make_node(ports[1], ports[0], tmp_path / "ground") as ground,
    ):
        control = ControlServer(ground, tmp_path / "ground.sock")
        control.start()
        try:
            yield craft, ground, tmp_path / "ground.sock"
        finally:
            control.stop()


def test_control_channel_drives_the_node(linked: tuple[Node, Node, Path], tmp_path: Path) -> None:
    craft, ground, sock = linked
    wait_for(lambda: ground.endpoint.link_state() == "two-way")
    status = call(sock, {"op": "status"})["status"]
    assert status["link"] == "two-way" and status["peer"].endswith(f":{craft.endpoint.bind_port}")
    assert [f["path"] for f in call(sock, {"op": "ls"})["files"]] == ["log.txt"]
    wait_for(lambda: bool(call(sock, {"op": "ls", "cached": True})["files"]))
    call(sock, {"op": "get", "path": "log.txt", "now": True})
    wait_for(lambda: (tmp_path / "ground" / "in" / "log.txt").exists())
    upload = tmp_path / "command.bin"
    upload.write_bytes(b"uplink")
    pushed = call(sock, {"op": "push", "source": str(upload), "remote_name": "cmd/x.bin"})
    assert len(pushed["transfer_id"]) == 32
    wait_for(lambda: (craft.config.incoming_dir / "cmd" / "x.bin").exists())  # type: ignore[operator]
    with pytest.raises(ControlError, match="NOT_FOUND"):
        call(sock, {"op": "get", "path": "missing.bin"})
    with pytest.raises(ControlError, match="unknown operation"):
        call(sock, {"op": "explode"})
    with pytest.raises(ControlError, match="absolute"):
        call(sock, {"op": "push", "source": "relative.bin"})


def test_a_second_node_cannot_take_a_live_control_socket(
    linked: tuple[Node, Node, Path],
) -> None:
    _, ground, sock = linked
    with pytest.raises(OSError, match="already running"):
        ControlServer(ground, sock)
    assert oct(sock.stat().st_mode & 0o777) == "0o600"


def test_stale_control_socket_is_replaced(tmp_path: Path, ports: tuple[int, int]) -> None:
    stale = tmp_path / "stale.sock"
    leftover = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
    leftover.bind(str(stale))
    leftover.close()  # the file stays, nothing listens
    with make_node(ports[0], ports[1], tmp_path / "n") as node:
        control = ControlServer(node, stale)
        control.start()
        try:
            assert call(stale, {"op": "status"})["status"]["link"] == "silent"
        finally:
            control.stop()
    assert not stale.exists()


def test_client_reports_a_missing_node(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main(["node", "status", "--control-socket", str(tmp_path / "none.sock")]) == 1
    assert "no node is running" in capsys.readouterr().err


def test_node_run_needs_a_peer_unless_configured(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from ssync.space_sync.node_cli import build_parser

    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.chdir(tmp_path)
    with pytest.raises(SystemExit):
        cli.main(["node", "run"])
    assert "--peer" in capsys.readouterr().err
    (tmp_path / ".ssync.toml").write_text(
        '[node]\npeer = "10.0.0.2:9000"\nincoming = "in"\nchecksum_type = "crc32"\n'
    )
    from ssync.space_sync.config_file import load_cli_config_defaults

    args = build_parser(load_cli_config_defaults("node")).parse_args(["run"])
    assert args.peer == ("10.0.0.2", 9000) and args.incoming == Path("in")
    assert args.checksum_type == "crc32"


def test_monitor_shows_peer_files_and_gets_one_now(
    linked: tuple[Node, Node, Path], tmp_path: Path
) -> None:
    import asyncio

    from textual.widgets import DataTable

    from ssync.space_sync.monitor import MonitorApp

    craft, ground, sock = linked
    wait_for(lambda: ground.endpoint.peer_listing is not None)
    incoming = tmp_path / "ground" / "in"
    app = MonitorApp(incoming, refresh_interval_s=0.2, control_socket=sock)

    async def scenario() -> None:
        async with app.run_test(size=(120, 60)) as pilot:
            for _ in range(100):
                await pilot.pause(0.05)
                if app.peer_files:
                    break
            table = app.query_one("#peer-files", DataTable)
            assert [entry["path"] for entry in app.peer_files] == ["log.txt"]
            assert "two-way" in str(table.border_subtitle)
            await pilot.press("g")
            for _ in range(100):
                await pilot.pause(0.05)
                if (incoming / "log.txt").exists():
                    break
            assert (incoming / "log.txt").read_bytes() == b"log"

    asyncio.run(scenario())


def test_monitor_reports_an_unreachable_node(tmp_path: Path) -> None:
    import asyncio

    from textual.widgets import DataTable

    from ssync.space_sync.monitor import MonitorApp

    app = MonitorApp(tmp_path / "in", control_socket=tmp_path / "missing.sock")

    async def scenario() -> None:
        async with app.run_test(size=(120, 60)) as pilot:
            await pilot.pause(0.3)
            subtitle = str(app.query_one("#peer-files", DataTable).border_subtitle)
            assert "node unreachable" in subtitle
            await pilot.press("g")
            await pilot.pause(0.1)
            assert app.status_message is not None and "No peer file" in app.status_message[0]

    asyncio.run(scenario())
