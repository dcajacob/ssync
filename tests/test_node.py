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
        "inbox_dir": root / "in",
        "outbox_scan_interval_s": 0.2,
        "outbox_settle_s": 0.0,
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
    wait_for(lambda: (craft.config.inbox_dir / "cmd" / "x.bin").exists())  # type: ignore[operator]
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


def test_a_control_socket_path_too_long_is_explained(
    tmp_path: Path, ports: tuple[int, int]
) -> None:
    deep = tmp_path / ("d" * 110) / "node.sock"
    with make_node(ports[0], ports[1], tmp_path / "n") as node:
        with pytest.raises(ValueError, match="--control-socket") as refused:
            ControlServer(node, deep)
    assert "limit for Unix sockets" in str(refused.value)
    assert not deep.parent.exists()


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
    assert cli.main(["-c", "status", "--control-socket", str(tmp_path / "none.sock")]) == 1
    assert "no node is running" in capsys.readouterr().err


def test_node_run_needs_a_peer_unless_configured(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from ssync.space_sync import daemon_cli

    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.chdir(tmp_path)
    assert cli.ssyncd_main([]) == 2
    assert "--peer" in capsys.readouterr().err
    (tmp_path / ".ssync.toml").write_text(
        '[node]\npeer = "10.0.0.2"\ninbox = "in"\nchecksum_type = "crc32"\n'
    )
    args = daemon_cli.parse_args([])
    assert args.peer == ("10.0.0.2", 9000)  # the port defaults
    assert args.checksum_type == "crc32"
    # A directory is where it was put, under the root by default, or off.
    args.root = tmp_path / "root"
    assert daemon_cli.resolve_directories(args) == {
        "inbox": Path("in"),
        "outbox": tmp_path / "root" / "outbox",
    }
    assert (tmp_path / "root" / "outbox").is_dir() and Path("in").is_dir()
    assert daemon_cli.parse_args(["--no-outbox"]).outbox is False
    (tmp_path / ".ssync.toml").write_text('[node]\npeer = "10.0.0.2"\noutbox = false\n')
    assert daemon_cli.resolve_directories(daemon_cli.parse_args(["--root", "r"])) == {
        "inbox": Path("r/inbox"),
        "outbox": None,
    }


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


def test_explicit_config_file_is_the_only_one_read(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from ssync.space_sync.config_file import load_cli_config_defaults

    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.chdir(tmp_path)
    (tmp_path / ".ssync.toml").write_text('[node]\npeer = "10.0.0.9:1"\nbind_port = 1\n')
    service = tmp_path / "node.toml"
    service.write_text('[node]\npeer = "10.0.0.2:9000"\n[global]\nlog_level = "DEBUG"\n')
    loaded = load_cli_config_defaults("node", explicit=service)
    assert loaded == {"peer": "10.0.0.2:9000", "log_level": "DEBUG"}
    assert cli.ssyncd_main(["--config", str(tmp_path / "missing.toml")]) == 2
    assert "does not exist" in capsys.readouterr().err


def test_control_group_opens_the_socket_to_that_group(
    tmp_path: Path, ports: tuple[int, int]
) -> None:
    import grp

    group = grp.getgrgid(os.getgid()).gr_name
    path = tmp_path / "run" / "node.sock"
    with make_node(ports[0], ports[1], tmp_path / "n") as node:
        control = ControlServer(node, path, group=group)
        try:
            assert path.stat().st_mode & 0o777 == 0o660
            assert path.parent.stat().st_mode & 0o777 == 0o750
            assert path.stat().st_gid == os.getgid()
        finally:
            control.stop()
        with pytest.raises(ValueError, match="no group"):
            ControlServer(node, tmp_path / "other.sock", group="no-such-group-ssync")


def test_clients_find_a_service_socket_when_they_have_none(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync import node_control

    monkeypatch.delenv("RUNTIME_DIRECTORY", raising=False)
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path / "user"))
    service_dir = tmp_path / "service"
    monkeypatch.setattr(node_control, "SERVICE_SOCKET_DIR", service_dir)
    own = tmp_path / "user" / "ssync" / "node-9000.sock"
    assert node_control.find_control_socket(9000) == own
    service_dir.mkdir()
    (service_dir / "node-9000.sock").touch()
    assert node_control.find_control_socket(9000) == service_dir / "node-9000.sock"
    own.parent.mkdir(parents=True)
    own.touch()
    assert node_control.find_control_socket(9000) == own  # the user's own node wins
    monkeypatch.setenv("RUNTIME_DIRECTORY", "/run/ssync")
    assert node_control.default_control_socket(9001) == Path("/run/ssync/node-9001.sock")


def test_service_lifecycle_notifies_and_exits_by_cause(tmp_path: Path) -> None:
    """READY after start, STOPPING on SIGTERM, then 0; bad config 2; a taken port 1."""
    import signal
    import subprocess
    import sys

    sock_path = Path(f"/tmp/ssync-notify-{os.getpid()}.sock")
    notify = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
    notify.bind(str(sock_path))
    notify.settimeout(20)
    port = free_port()
    command = [
        sys.executable,
        "-c",
        "import sys; from ssync.space_sync.cli import ssyncd_main as main; "
        "raise SystemExit(main(sys.argv[1:]))",
        "--root",
        str(tmp_path / "root"),
        "--peer",
        f"127.0.0.1:{free_port()}",
        "--bind-host",
        "127.0.0.1",
        "--log-level",
        "WARNING",
    ]
    environment = {**os.environ, "NOTIFY_SOCKET": str(sock_path)}
    try:
        node = subprocess.Popen(
            [*command, "--bind-port", str(port), "--control-socket", str(tmp_path / "c.sock")],
            env=environment,
        )
        try:
            assert notify.recv(4096).startswith(b"READY=1")
            busy = subprocess.run(
                [*command, "--bind-port", str(port), "--control-socket", str(tmp_path / "d.sock")],
                env=environment,
                capture_output=True,
                timeout=30,
            )
            assert busy.returncode == 1, busy.stderr  # worth retrying
            node.send_signal(signal.SIGTERM)
            assert notify.recv(4096) == b"STOPPING=1"
            assert node.wait(20) == 0
        finally:
            node.kill()
        misconfigured = subprocess.run(
            [*command, "--bind-port", str(free_port()), "--control-group", "no-such-group-ssync"],
            env=environment,
            capture_output=True,
            timeout=30,
        )
        assert misconfigured.returncode == 2  # restarting will not help
    finally:
        notify.close()
        sock_path.unlink(missing_ok=True)


@pytest.mark.parametrize("unit", ["ssync-node.service", "ssync-node@.service"])
def test_packaged_commands_parse(unit: str) -> None:
    import configparser
    import shlex

    from ssync.space_sync.daemon_cli import build_parser

    root = Path(__file__).resolve().parents[1] / "packaging"
    text = (root / "systemd" / unit).read_text()
    exec_start = next(line for line in text.splitlines() if line.startswith("ExecStart="))
    supervisor = configparser.ConfigParser()
    supervisor.read(root / "supervisor" / "ssync-node.conf")
    for command in (exec_start.split("=", 1)[1], supervisor["program:ssync-node"]["command"]):
        argv = shlex.split(command)[1:]
        assert shlex.split(command)[0].endswith("/ssyncd") and argv[0] == "--config"
        build_parser({"peer": "10.0.0.2:9000"}).parse_args(argv)
    assert "RestartPreventExitStatus=2" in text
    assert supervisor["program:ssync-node"]["exitcodes"] == "0,2"


def test_outbox_completes_a_file_over_a_lossy_one_way_link_by_repeated_passes(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    """No return path and 30% DATA loss: each pass fills holes the last one left."""
    import random

    from ssync.space_sync.frames import decode_frame
    from ssync.space_sync.types import FrameType

    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    payload = outbox / "pass.bin"
    payload.write_bytes(os.urandom(60_000))
    received = tmp_path / "ground" / "in" / "pass.bin"
    loss = random.Random(7)
    lost: list[int] = []
    with make_node(ports[1], ports[0], tmp_path / "ground") as ground:
        deliver = ground.endpoint._dispatch

        def lossy(raw: bytes, addr: tuple[str, int]) -> None:
            if decode_frame(raw).frame_type == FrameType.DATA and loss.random() < 0.3:
                lost.append(1)
                return
            deliver(raw, addr)

        ground.endpoint._dispatch = lossy  # type: ignore[method-assign]
        craft = make_node(
            ports[0],
            ports[1],
            tmp_path / "craft",
            outbox_dir=outbox,
            outbox_open_loop_passes=12,
            outbox_pass_interval_s=0.2,
        )
        with craft:
            craft.endpoint._dispatch = lambda raw, addr: None  # type: ignore[method-assign]
            wait_for(lambda: received.exists(), timeout=60)
            assert received.read_bytes() == payload.read_bytes()
            [row] = craft.outbox_status()
            assert row["passes"] >= 1 and lost  # it took more than one pass
            # Unconfirmed, it keeps going up to its pass limit, then stops.
            wait_for(lambda: craft.outbox_status()[0]["finished"], timeout=60)
            assert craft.outbox_status()[0]["passes"] == 12
            # Every pass reused one identity, so the receiver kept its chunks.
            ids = {h.manifest.transfer_id for h in craft.session().handles}
            assert len(ids) == 1


def test_unconfirmed_passes_resume_after_a_restart(ports: tuple[int, int], tmp_path: Path) -> None:
    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    (outbox / "a.bin").write_bytes(os.urandom(3000))
    config: dict[str, object] = {
        "outbox_dir": outbox,
        "outbox_open_loop_passes": 4,
        "outbox_pass_interval_s": 0.2,
    }
    with make_node(ports[0], ports[1], tmp_path / "craft", **config) as craft:
        wait_for(lambda: any(row["passes"] >= 2 for row in craft.outbox_status()), timeout=30)
        first_id = craft.session().handles[0].manifest.transfer_id
    with make_node(ports[0], ports[1], tmp_path / "craft", **config) as craft:
        wait_for(lambda: any(row["finished"] for row in craft.outbox_status()), timeout=30)
        assert craft.outbox_status()[0]["passes"] == 4
        assert {h.manifest.transfer_id for h in craft.session().handles} == {first_id}


def test_outbox_waits_for_files_to_settle_and_skips_dot_files(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    (outbox / ".partial.tmp").write_bytes(b"being written")
    fresh = outbox / "fresh.bin"
    fresh.write_bytes(b"just written")
    with make_node(
        ports[0], ports[1], tmp_path / "craft", outbox_dir=outbox, outbox_settle_s=1.0
    ) as craft:
        time.sleep(0.5)
        assert not craft.session().handles  # too new to send yet
        wait_for(lambda: len(craft.session().handles) == 1, timeout=10)
        time.sleep(0.5)
        assert [h.manifest.file_name for h in craft.session().handles] == ["fresh.bin"]
        fresh.unlink()
        wait_for(lambda: not craft.outbox_status(), timeout=10)  # forgotten once gone


def test_outbox_does_not_retry_a_file_too_large_to_send(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    (outbox / "huge.bin").write_bytes(b"x" * 5000)
    with make_node(
        ports[0],
        ports[1],
        tmp_path / "craft",
        outbox_dir=outbox,
        sender=SenderConfig(chunk_size=1000, max_live_bytes=1000),
    ) as craft:
        wait_for(lambda: bool(craft.outbox_status()), timeout=10)
        [row] = craft.outbox_status()
        assert row["state"] == "refused" and row["finished"]


def test_unconfirmed_files_are_offered_again_when_the_link_comes_up(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    payload = os.urandom(20_000)
    (outbox / "a.bin").write_bytes(payload)
    craft = make_node(
        ports[0],
        ports[1],
        tmp_path / "craft",
        outbox_dir=outbox,
        outbox_open_loop_passes=2,
        outbox_pass_interval_s=0.2,
    )
    with craft:
        # Nobody is listening: the passes run out.
        wait_for(lambda: any(row["finished"] for row in craft.outbox_status()), 20)
        with make_node(ports[1], ports[0], tmp_path / "ground"):
            received = tmp_path / "ground" / "in" / "a.bin"
            wait_for(received.exists, 20)
            assert received.read_bytes() == payload
            wait_for(lambda: outbox_states(craft) == {"a.bin": "verified_complete"})


def test_outbox_leaves_the_session_room_for_requests(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    craft_root = tmp_path / "craft"
    (craft_root / "outbox").mkdir(parents=True)
    (craft_root / "export").mkdir()
    for index in range(5):
        (craft_root / "outbox" / f"f{index}.bin").write_bytes(os.urandom(120_000))
    (craft_root / "export" / "urgent.txt").write_bytes(b"urgent")
    craft = make_node(
        ports[0],
        ports[1],
        craft_root,
        outbox_dir=craft_root / "outbox",
        export_dir=craft_root / "export",
        outbox_max_in_flight=2,
        # Each outbox file takes about two seconds; the session holds three at most.
        sender=SenderConfig(
            chunk_size=1000, feedback_wait_s=0.3, max_data_rate_bps=480_000, max_live_files=3
        ),
    )
    incoming = tmp_path / "ground" / "in"
    with make_node(ports[1], ports[0], tmp_path / "ground") as ground, craft:
        wait_for(lambda: len(craft.session().live_handles()) == 2)
        started = time.monotonic()
        ground.endpoint.requests.get("urgent.txt", now=True)
        wait_for((incoming / "urgent.txt").exists, 5)
        # It went ahead of the queue rather than waiting for a file to finish.
        assert time.monotonic() - started < 1.0
        # The rest follow on without waiting for the next directory scan.
        wait_for(lambda: len(list(incoming.glob("f*.bin"))) == 5, 40)
        assert len(craft.session().live_handles()) <= 2


def test_outbox_sends_a_file_dated_ahead_of_the_clock(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    (outbox / "future.bin").write_bytes(os.urandom(3_000))
    ahead = time.time() + 3600
    os.utime(outbox / "future.bin", (ahead, ahead))
    craft = make_node(
        ports[0], ports[1], tmp_path / "craft", outbox_dir=outbox, outbox_settle_s=0.5
    )
    with make_node(ports[1], ports[0], tmp_path / "ground"), craft:
        wait_for((tmp_path / "ground" / "in" / "future.bin").exists, 10)


@pytest.mark.skipif(os.geteuid() == 0, reason="root may open any socket")
def test_client_reports_a_socket_it_may_not_use(ports: tuple[int, int], tmp_path: Path) -> None:
    with make_node(ports[0], ports[1], tmp_path / "node") as node:
        control = ControlServer(node, tmp_path / "ctl" / "n.sock")
        control.start()
        try:
            os.chmod(control.path, 0o000)
            with pytest.raises(ControlError, match="not allowed"):
                call(control.path, {"op": "status"}, timeout=2)
        finally:
            control.stop()


@pytest.mark.parametrize(
    "state", ['{"a.bin": {"outcome": "verified_complete"}}', "[1]", '{"a": 3}']
)
def test_a_damaged_outbox_record_does_not_stop_the_node(
    ports: tuple[int, int], tmp_path: Path, state: str
) -> None:
    root = tmp_path / "craft"
    (root / "outbox").mkdir(parents=True)
    (root / "outbox" / "a.bin").write_bytes(b"a" * 2000)
    (root / "in" / ".ssync-state").mkdir(parents=True)
    (root / "in" / ".ssync-state" / "outbox.json").write_text(state)
    with make_node(ports[0], ports[1], root, outbox_dir=root / "outbox") as craft:
        wait_for(lambda: outbox_states(craft).get("a.bin") not in (None, "queued", "sending"))


def test_control_socket_directory_owned_by_someone_else_is_refused(
    tmp_path: Path, ports: tuple[int, int], monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync import node_control

    with make_node(ports[0], ports[1], tmp_path / "n") as node:
        squatted = tmp_path / "squatted"
        squatted.mkdir()
        # As if another (non-root) user had made the directory first.
        someone_else = os.getuid() + 4321
        monkeypatch.setattr(node_control.os, "getuid", lambda: someone_else)
        with pytest.raises(ValueError, match="belongs to another user"):
            ControlServer(node, squatted / "node.sock")
        assert not (squatted / "node.sock").exists()


def test_node_run_reports_a_peer_name_that_does_not_resolve(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    def unresolvable(host: str) -> str:
        raise socket.gaierror(socket.EAI_NONAME, "Name or service not known")

    monkeypatch.setattr(socket, "gethostbyname", unresolvable)
    monkeypatch.setattr("signal.signal", lambda *args: None)
    command = ["--peer", "ground.invalid", "--bind-port", str(free_port())]
    # Worth a retry: the name may resolve later.
    assert cli.ssyncd_main([*command, "--root", str(tmp_path)]) == 1
    assert "cannot resolve the peer ground.invalid" in capsys.readouterr().err


def test_outbox_retries_resume_under_the_same_identity(
    ports: tuple[int, int], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """A file that ended incomplete is retried as the same transfer; when the
    peer is answering, only what it asks for is sent, not the whole file."""
    from ssync.space_sync.node import _OutboxEntry
    from ssync.space_sync.sender_session import SenderSession

    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    source = outbox / "a.bin"
    source.write_bytes(os.urandom(5_000))
    info = source.stat()
    craft = make_node(ports[0], ports[1], tmp_path / "craft", outbox_dir=outbox)
    submitted: list[dict[str, object]] = []
    original = SenderSession.submit

    def recording(self: SenderSession, path: Path, **kwargs: object) -> object:
        submitted.append(kwargs)
        return original(self, path, **kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(SenderSession, "submit", recording)
    craft.endpoint.start()  # the endpoint only: scans are driven by hand
    try:
        transfer_id, digest = os.urandom(16), os.urandom(32)
        craft._outbox["a.bin"] = _OutboxEntry(
            (info.st_size, info.st_mtime_ns), "incomplete", transfer_id=transfer_id, digest=digest
        )
        monkeypatch.setattr(craft.endpoint, "link_state", lambda: "two-way")
        craft._scan_outbox()
        assert submitted[-1]["transfer_id"] == transfer_id
        assert submitted[-1]["local_sha256_override"] == digest
        assert submitted[-1]["send_initial_data"] is False

        # With nobody answering, the retry sends the whole file, still resuming.
        craft._outbox["a.bin"] = _OutboxEntry(
            (info.st_size, info.st_mtime_ns), "incomplete", transfer_id=transfer_id, digest=digest
        )
        craft.session().cancel_transfer(craft.session().live_handles()[0])
        wait_for(lambda: not craft.session().live_handles())
        monkeypatch.setattr(craft.endpoint, "link_state", lambda: "silent")
        craft._scan_outbox()
        assert submitted[-1]["transfer_id"] == transfer_id
        assert submitted[-1]["send_initial_data"] is True
    finally:
        craft._stop.set()
        craft.endpoint.stop()


def test_stopping_the_node_does_not_mark_its_outbox_cancelled(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    import json

    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    (outbox / "slow.bin").write_bytes(os.urandom(400_000))
    slow = SenderConfig(chunk_size=1000, feedback_wait_s=0.3, max_data_rate_bps=200_000)
    craft = make_node(ports[0], ports[1], tmp_path / "craft", outbox_dir=outbox, sender=slow)
    with craft:
        wait_for(lambda: outbox_states(craft).get("slow.bin") == "sending")
        transfer_id = craft.session().live_handles()[0].manifest.transfer_id
        # The monitor's outgoing rate comes from this per-file byte counter.
        wait_for(lambda: craft.status()["sending"][0]["sent_data_bytes"] >= 2000)
        row = craft.status()["sending"][0]
        assert row["transfer_id"] == transfer_id.hex() and row["sent_data_bytes"] % 1000 == 0
    state = json.loads((tmp_path / "craft" / "in" / ".ssync-state" / "outbox.json").read_text())
    assert state["slow.bin"]["outcome"] == "interrupted"
    assert state["slow.bin"]["transfer_id"] == transfer_id.hex()
    # After a restart it carries on under the same identity.
    with make_node(ports[0], ports[1], tmp_path / "craft", outbox_dir=outbox, sender=slow) as again:
        wait_for(lambda: bool(again.session().live_handles()))
        assert again.session().live_handles()[0].manifest.transfer_id == transfer_id


def test_a_precomputed_digest_of_any_type_is_used(tmp_path: Path) -> None:
    import zlib

    from ssync.space_sync.checksums import checksum_type_named
    from ssync.space_sync.endpoint import Endpoint
    from ssync.space_sync.sender import SpaceSyncSender

    source = tmp_path / "f.bin"
    source.write_bytes(os.urandom(3_000))
    crc = zlib.crc32(source.read_bytes()).to_bytes(4, "big")
    config = SenderConfig(chunk_size=1000, checksum_type=checksum_type_named("crc32"))
    with Endpoint("127.0.0.1", 0, sender=SpaceSyncSender(config)) as endpoint:
        session = endpoint.open_session("127.0.0.1", free_port())
        try:
            handle = session.submit(source, local_sha256_override=crc, send_initial_data=False)
            assert handle.manifest.sha256 == crc
            # A digest of the wrong size is not trusted.
            other = tmp_path / "g.bin"
            other.write_bytes(source.read_bytes())
            wrong = session.submit(other, local_sha256_override=b"\0" * 32, send_initial_data=False)
            assert wrong.manifest.sha256 == crc
        finally:
            session.close(cancel=True)


def test_node_run_rejects_a_negative_repair_round_limit(
    capsys: pytest.CaptureFixture[str],
) -> None:
    command = ["--peer", "127.0.0.1:9", "--max-repair-rounds", "-1"]
    assert cli.ssyncd_main(command) == 2
    assert "--max-repair-rounds" in capsys.readouterr().err


def test_repeat_passes_do_not_hold_back_files_never_sent(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    for index in range(6):
        (outbox / f"f{index}.bin").write_bytes(os.urandom(20_000))
    craft = make_node(
        ports[0],
        ports[1],
        tmp_path / "craft",
        outbox_dir=outbox,
        outbox_max_in_flight=2,
        outbox_pass_interval_s=0.5,
        # Each pass takes about a second, so repeats come due faster than slots free.
        sender=SenderConfig(chunk_size=1000, feedback_wait_s=0.3, max_data_rate_bps=160_000),
    )
    with craft:
        wait_for(lambda: len(craft.outbox_status()) == 6, 15)
        # Every file had its first pass before any had a third.
        assert max(row["passes"] for row in craft.outbox_status()) <= 2


def test_outbox_keeps_moving_when_the_peer_goes_quiet(
    ports: tuple[int, int], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    (outbox / "first.bin").write_bytes(os.urandom(5_000))
    craft = make_node(
        ports[0],
        ports[1],
        tmp_path / "craft",
        outbox_dir=outbox,
        outbox_max_in_flight=2,
        sender=SenderConfig(chunk_size=1000, feedback_wait_s=0.3, uplink_loss_timeout_s=0.5),
    )
    incoming = tmp_path / "ground" / "in"
    with make_node(ports[1], ports[0], tmp_path / "ground"), craft:
        wait_for(lambda: outbox_states(craft) == {"first.bin": "verified_complete"})
        # The peer is still there but can no longer be heard.
        monkeypatch.setattr(craft.endpoint, "_dispatch", lambda *args, **kwargs: None)
        for index in range(6):
            (outbox / f"f{index}.bin").write_bytes(os.urandom(20_000))
        # Files held for a later replay must not keep the rest from going out.
        wait_for(lambda: len(list(incoming.glob("f?.bin"))) == 6, 12)


def test_the_peer_browses_the_outbox_unless_told_otherwise(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    (outbox / "queued.bin").write_bytes(b"queued")
    craft = make_node(ports[0], ports[1], tmp_path / "craft", outbox_dir=outbox)
    closed = make_node(
        free_port(), ports[1], tmp_path / "closed", outbox_dir=outbox, allow_browse=False
    )
    assert craft.config.export_dir == outbox and closed.config.export_dir is None
    with craft, make_node(ports[1], ports[0], tmp_path / "ground") as ground:
        wait_for(lambda: (tmp_path / "ground" / "in" / "queued.bin").exists())
        listed = ground.endpoint.requests.list_files()
        assert [item["path"] for item in listed] == ["queued.bin"]
        # Deleting it there also takes it out of the queue.
        ground.endpoint.requests.delete("queued.bin")
        assert not (outbox / "queued.bin").exists()
        wait_for(lambda: craft.outbox_status() == [], 10)
