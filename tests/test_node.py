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
        # Most tests want a node that just transmits; the ones about passes say so.
        "wait_for_pass": False,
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


def test_status_names_directories_so_another_process_can_find_them(
    ports: tuple[int, int], tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # A node started with a relative root, as in `ssyncd --root .`: the client
    # reads the inbox from status and runs in some other directory.
    (tmp_path / "craft" / "outbox").mkdir(parents=True)
    monkeypatch.chdir(tmp_path / "craft")
    with make_node(ports[0], ports[1], Path("."), outbox_dir=Path("outbox")) as craft:
        status = craft.status()
    assert status["inbox_dir"] == str(tmp_path / "craft" / "in")
    assert status["outbox_dir"] == str(tmp_path / "craft" / "outbox")


def test_the_packet_class_is_a_node_option(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    from ssync.space_sync import daemon_cli

    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.chdir(tmp_path)
    peer = ["--peer", "10.0.0.2"]
    assert daemon_cli.parse_args(peer).dscp == 1  # bulk unless told otherwise
    assert daemon_cli.parse_args([*peer, "--dscp", "none"]).dscp == 0
    assert daemon_cli.parse_args([*peer, "--dscp", "cs1"]).dscp == 8
    (tmp_path / ".ssync.toml").write_text('[node]\npeer = "10.0.0.2"\ndscp = "cs1"\n')
    assert daemon_cli.parse_args([]).dscp == 8
    assert daemon_cli.parse_args(["--dscp", "46"]).dscp == 46  # the command line wins
    (tmp_path / ".ssync.toml").write_text('[node]\npeer = "10.0.0.2"\ndscp = 10\n')
    assert daemon_cli.parse_args([]).dscp == 10  # a number works in the file too
    (tmp_path / ".ssync.toml").write_text('[node]\npeer = "10.0.0.2"\ndscp = "bulk"\n')
    assert cli.ssyncd_main([]) == 2
    assert "dscp" in capsys.readouterr().err


def _heard(sock: socket.socket, seconds: float) -> int:
    """Datagrams arriving on ``sock`` within ``seconds``."""
    count, end = 0, time.monotonic() + seconds
    while (left := end - time.monotonic()) > 0:
        sock.settimeout(left)
        try:
            sock.recvfrom(65535)
        except TimeoutError:
            break
        count += 1
    return count


def test_a_node_waiting_for_a_pass_sends_nothing_until_one_opens(
    ports: tuple[int, int], craft_root: Path
) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as ground:
        ground.bind(("127.0.0.1", ports[1]))  # listens, and never says a word
        waiting = make_node(
            ports[0], ports[1], craft_root, outbox_dir=craft_root / "outbox", wait_for_pass=True
        )
        with waiting as craft:
            # Files are waiting in the outbox, yet no beacon and no data go out.
            assert _heard(ground, 1.0) == 0
            status = craft.status()
            assert status["silent"] and status["holding"] and status["pass_ends_in_s"] is None
            assert not craft.session().live_handles()
            craft.start_pass()
            assert not craft.status()["silent"]
            assert _heard(ground, 1.0) > 10  # beacons, and the outbox whether or not heard
            craft.end_pass()
            _heard(ground, 0.3)  # what was already on its way
            assert _heard(ground, 1.0) == 0
            assert craft.status()["silent"]


def test_a_pass_given_a_length_ends_by_itself(ports: tuple[int, int], tmp_path: Path) -> None:
    with make_node(ports[0], ports[1], tmp_path / "craft", wait_for_pass=True) as craft:
        craft.start_pass(0.4)
        status = craft.status()
        assert not status["silent"] and 0 < status["pass_ends_in_s"] <= 0.4
        wait_for(lambda: craft.status()["silent"], timeout=3)
        assert craft.status()["pass_ends_in_s"] is None
        with pytest.raises(ValueError):
            craft.start_pass(0)


def test_a_node_waiting_for_a_pass_answers_the_peer_it_hears(
    ports: tuple[int, int], craft_root: Path, tmp_path: Path
) -> None:
    waiting = make_node(
        ports[0],
        ports[1],
        craft_root,
        outbox_dir=craft_root / "outbox",
        wait_for_pass=True,
        contact_linger_s=1.0,
        idle_beacon_interval_s=0.2,
    )
    with waiting as craft:
        time.sleep(0.5)
        assert craft.status()["silent"]
        # The ground station comes up and beacons: no pass was opened on the craft.
        with make_node(ports[1], ports[0], tmp_path / "ground", idle_beacon_interval_s=0.2):
            wait_for(lambda: set(outbox_states(craft).values()) == {"verified_complete"})
            status = craft.status()
            assert status["holding"] and not status["silent"] and status["link"] == "two-way"
        # The ground station has gone: the craft falls silent again shortly after.
        wait_for(lambda: craft.status()["silent"], timeout=5)
    assert (tmp_path / "ground" / "in" / "b.bin").read_bytes() == (
        craft_root / "outbox" / "b.bin"
    ).read_bytes()


def test_a_file_cut_short_by_the_end_of_a_pass_carries_on_in_the_next(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    (outbox / "slow.bin").write_bytes(os.urandom(300_000))
    slow = SenderConfig(chunk_size=1000, feedback_wait_s=0.3, max_data_rate_bps=400_000)
    waiting = make_node(
        ports[0], ports[1], tmp_path / "craft", outbox_dir=outbox, sender=slow, wait_for_pass=True
    )
    with waiting as craft:  # nobody at the other end yet
        craft.start_pass()
        wait_for(lambda: outbox_states(craft).get("slow.bin") == "sending")
        transfer_id = craft.session().live_handles()[0].manifest.transfer_id
        wait_for(lambda: craft.status()["sending"][0]["sent_data_bytes"] >= 20_000)
        craft.end_pass()
        # Not a cancel: it is due again as soon as the node may transmit.
        wait_for(lambda: outbox_states(craft).get("slow.bin") == "interrupted")
        time.sleep(0.5)
        assert not craft.session().live_handles()
        with make_node(ports[1], ports[0], tmp_path / "ground"):
            wait_for(lambda: craft.session().find_live("slow.bin") is not None)
            # The same identity, so the receiver adds to what it already holds.
            again = craft.session().find_live("slow.bin")
            assert again is not None and again.manifest.transfer_id == transfer_id
            wait_for(lambda: outbox_states(craft).get("slow.bin") == "verified_complete", 30)
    received = tmp_path / "ground" / "in" / "slow.bin"
    assert received.read_bytes() == (outbox / "slow.bin").read_bytes()


def test_a_silent_node_refuses_what_it_could_not_send(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    source = tmp_path / "up.bin"
    source.write_bytes(b"x" * 100)
    with make_node(ports[0], ports[1], tmp_path / "craft", wait_for_pass=True) as craft:
        control = ControlServer(craft, tmp_path / "craft.sock")
        control.start()
        try:
            sock = tmp_path / "craft.sock"
            with pytest.raises(ControlError, match="silent"):
                call(sock, {"op": "push", "source": str(source)})
            with pytest.raises(ControlError, match="silent"):
                call(sock, {"op": "get", "path": "a.bin"})
            assert call(sock, {"op": "ls", "cached": True})["files"] == []  # needs no peer
            opened = call(sock, {"op": "pass", "action": "start", "seconds": 30})["status"]
            assert not opened["silent"] and 0 < opened["pass_ends_in_s"] <= 30
            assert "transfer_id" in call(sock, {"op": "push", "source": str(source)})
            # Stopped early: the thirty seconds are not waited out.
            stopped = call(sock, {"op": "pass", "action": "stop"})["status"]
            assert stopped["silent"] and stopped["pass_ends_in_s"] is None
            time.sleep(0.3)
            assert not craft.session().live_handles()
            with pytest.raises(ControlError, match="start or stop"):
                call(sock, {"op": "pass", "action": "pause"})
        finally:
            control.stop()


def test_waiting_for_a_pass_is_a_node_option(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync import daemon_cli

    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.chdir(tmp_path)
    peer = ["--peer", "10.0.0.2"]
    assert NodeConfig(peer=("10.0.0.2", 9000)).wait_for_pass is True
    assert daemon_cli.parse_args(peer).wait_for_pass is True  # silent until a pass, by default
    assert daemon_cli.parse_args([*peer, "--no-wait-for-pass"]).wait_for_pass is False
    (tmp_path / ".ssync.toml").write_text('[node]\npeer = "10.0.0.2"\nwait_for_pass = false\n')
    assert daemon_cli.parse_args([]).wait_for_pass is False
    assert daemon_cli.parse_args(["--wait-for-pass"]).wait_for_pass is True  # the command line wins


def test_two_waiting_nodes_fall_silent_when_the_pass_stops(
    ports: tuple[int, int], craft_root: Path, tmp_path: Path
) -> None:
    def waiting(port: int, peer: int, root: Path, **extra: object) -> Node:
        settings = {"wait_for_pass": True, "contact_linger_s": 1.0, "idle_beacon_interval_s": 0.2}
        return make_node(port, peer, root, **{**settings, **extra})

    with (
        waiting(ports[0], ports[1], craft_root, outbox_dir=craft_root / "outbox") as craft,
        waiting(ports[1], ports[0], tmp_path / "ground") as ground,
    ):
        time.sleep(1.0)
        assert craft.status()["silent"] and ground.status()["silent"]  # neither starts it
        ground.start_pass()
        # The craft answers the call, with no pass of its own.
        wait_for(lambda: set(outbox_states(craft).values()) == {"verified_complete"})
        assert craft.status()["holding"] and not craft.status()["silent"]
        ground.end_pass()
        # The ground node stops at once; the craft was only answering, so it
        # follows, instead of each keeping the other awake.
        assert ground.status()["silent"]
        wait_for(lambda: craft.status()["silent"], timeout=5)
        time.sleep(1.5)
        assert craft.status()["silent"] and ground.status()["silent"]


def _waiting(port: int, peer: int, root: Path, **extra: object) -> Node:
    """A node that waits for a pass, with beacons and their linger sped up."""
    settings = {"wait_for_pass": True, "contact_linger_s": 0.5, "idle_beacon_interval_s": 0.1}
    return make_node(port, peer, root, **{**settings, **extra})


def _slow(drop_every: int = 0) -> SenderConfig:
    """Fifty 1000-byte chunks a second, optionally losing every nth."""
    return SenderConfig(
        chunk_size=1000,
        feedback_wait_s=0.3,
        max_data_rate_bps=400_000,
        drop_every_nth_data=drop_every,
    )


def test_a_lossy_file_cut_short_by_silence_is_finished_in_the_next_contact(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    # The receiver holds part of the file, with holes, when the craft falls
    # silent. On waking it asks about that file before the craft has queued it
    # again; the answer must not be "cancelled", or it would drop the file and
    # refuse it for good.
    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    (outbox / "long.bin").write_bytes(os.urandom(300_000))
    with (
        _waiting(
            ports[0], ports[1], tmp_path / "craft", outbox_dir=outbox, sender=_slow(5)
        ) as craft,
        _waiting(ports[1], ports[0], tmp_path / "ground") as ground,
    ):
        ground.start_pass()  # the craft answers the call
        wait_for(lambda: craft.session().find_live("long.bin") is not None)
        first = craft.session().find_live("long.bin")
        assert first is not None
        wait_for(lambda: first.cursor >= 80)
        ground.end_pass()
        wait_for(lambda: outbox_states(craft).get("long.bin") == "interrupted")
        assert first.result is not None and first.result.outcome == "interrupted"
        assert craft.status()["silent"]
        ground.start_pass()
        wait_for(lambda: craft.session().find_live("long.bin") is not None)
        again = craft.session().find_live("long.bin")
        assert again is not None and again.manifest.transfer_id == first.manifest.transfer_id
        # It carries on where it stopped, not from the beginning.
        assert again.first_chunk >= 70
        wait_for(lambda: outbox_states(craft).get("long.bin") == "verified_complete", 40)
    assert (tmp_path / "ground" / "in" / "long.bin").read_bytes() == (
        outbox / "long.bin"
    ).read_bytes()


def test_a_file_longer_than_one_pass_gets_through_over_several(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    # Sent blind: the ground node only listens, and never says a word.
    outbox = tmp_path / "craft" / "outbox"
    outbox.mkdir(parents=True)
    (outbox / "long.bin").write_bytes(os.urandom(300_000))  # six seconds at this rate
    received = tmp_path / "ground" / "in" / "long.bin"
    with (
        _waiting(
            ports[0], ports[1], tmp_path / "craft", outbox_dir=outbox, sender=_slow()
        ) as craft,
        _waiting(ports[1], ports[0], tmp_path / "ground") as ground,
    ):
        # A ground station with no transmitter: it hears the call and cannot answer.
        ground.endpoint._should_be_quiet = lambda: True  # type: ignore[method-assign]
        starts = []
        for _ in range(6):  # passes of about two seconds each
            craft.start_pass()
            wait_for(lambda: craft.session().find_live("long.bin") is not None or received.exists())
            sending = craft.session().find_live("long.bin")
            if sending is not None:
                starts.append(sending.first_chunk)
            time.sleep(2.0)
            craft.end_pass()
            wait_for(lambda: craft.status()["silent"] and not craft.session().live_handles())
            if received.exists():
                break
        assert ground.status()["silent"]  # it was never called, and never answered
        # Each pass took up where the last one stopped.
        assert starts[0] == 0 and starts == sorted(starts) and starts[-1] > 150
    assert received.read_bytes() == (outbox / "long.bin").read_bytes()


def test_a_pushed_file_cut_short_by_silence_is_carried_into_the_next_pass(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    from ssync.space_sync.sender_session import latest

    source = tmp_path / "up.bin"
    source.write_bytes(os.urandom(200_000))
    with (
        _waiting(ports[0], ports[1], tmp_path / "craft", sender=_slow()) as craft,
        _waiting(ports[1], ports[0], tmp_path / "ground"),
    ):
        control = ControlServer(craft, tmp_path / "craft.sock")
        control.start()
        try:
            sock = tmp_path / "craft.sock"
            call(sock, {"op": "pass", "action": "start"})
            pushed = call(sock, {"op": "push", "source": str(source)})["transfer_id"]
            wait_for(
                lambda: call(sock, {"op": "progress", "transfer_id": pushed})["bytes"] > 40_000
            )
            call(sock, {"op": "pass", "action": "stop"})
            time.sleep(0.5)
            # Not over, and not failed: waiting for the node to transmit again.
            held = call(sock, {"op": "progress", "transfer_id": pushed})
            assert held["waiting"] and not held["done"]
            assert not craft.session().live_handles()
            call(sock, {"op": "pass", "action": "start"})
            wait_for(lambda: call(sock, {"op": "progress", "transfer_id": pushed})["done"], 30)
            done = call(sock, {"op": "progress", "transfer_id": pushed})
            assert done["outcome"] == "verified_complete" and not done["waiting"]
            original = control._pushed[pushed]
            assert original.result is not None and original.result.outcome == "interrupted"
            assert latest(original).first_chunk >= 30  # carried on, not started over
        finally:
            control.stop()
    assert (tmp_path / "ground" / "in" / "up.bin").read_bytes() == source.read_bytes()


def test_a_silent_node_is_not_charged_for_what_it_did_not_send(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    with _waiting(ports[0], ports[1], tmp_path / "craft", sender=_slow()) as craft:
        peer = ("127.0.0.1", ports[1])
        craft.endpoint._control_sent(peer, 500)  # feedback the closed socket swallowed
        assert craft.endpoint.control_bytes_charged == 0
        craft.start_pass()
        craft.endpoint._control_sent(peer, 500)
        assert craft.endpoint.control_bytes_charged == 500


def test_a_pass_with_a_length_must_be_sure_to_end(ports: tuple[int, int], tmp_path: Path) -> None:
    with _waiting(ports[0], ports[1], tmp_path / "craft") as craft:
        for never in (float("inf"), float("nan"), 1e12, 0, -5):
            with pytest.raises(ValueError):
                craft.start_pass(never)
        assert craft.status()["silent"] and craft.status()["pass_ends_in_s"] is None
        craft.start_pass(86_400)  # a day is the longest
        assert craft.status()["pass_ends_in_s"] > 86_000


def test_only_a_calling_peer_wakes_a_waiting_node(ports: tuple[int, int], tmp_path: Path) -> None:
    from ssync.space_sync.frames import NodeBeacon, encode_beacon
    from ssync.space_sync.types import NodeCapability

    def beacon(capabilities: NodeCapability) -> bytes:
        return encode_beacon(NodeBeacon(b"p" * 16, int(capabilities)))

    answering = NodeCapability.SENDS | NodeCapability.RECEIVES | NodeCapability.FEEDBACK
    with (
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer,
        _waiting(ports[0], ports[1], tmp_path / "craft") as craft,
    ):
        peer.bind(("127.0.0.1", ports[1]))
        craft_addr = ("127.0.0.1", ports[0])
        # A peer that only answers, or one from before nodes said which they are.
        for _ in range(5):
            peer.sendto(beacon(answering), craft_addr)
            time.sleep(0.1)
        assert craft.status()["silent"] and _heard(peer, 0.5) == 0
        peer.sendto(beacon(answering | NodeCapability.CALLING), craft_addr)
        wait_for(lambda: not craft.status()["silent"], timeout=3)
        assert _heard(peer, 1.0) > 0  # it answers
        wait_for(lambda: craft.status()["silent"], timeout=5)  # and stops when the calls do


def test_many_files_sent_at_once_are_queued_and_the_client_answered_at_once(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    # More files than the session holds, on a link where each takes a while:
    # the client must not be kept waiting for room, or it gives up and the rest
    # are never sent.
    sources = []
    for index in range(12):
        sources.append(tmp_path / f"up-{index:02}.bin")
        sources[-1].write_bytes(os.urandom(20_000))
    slow = SenderConfig(
        chunk_size=1000, feedback_wait_s=0.3, max_data_rate_bps=800_000, max_live_files=4
    )
    with (
        make_node(ports[0], ports[1], tmp_path / "craft", sender=slow) as craft,
        make_node(ports[1], ports[0], tmp_path / "ground"),
    ):
        control = ControlServer(craft, tmp_path / "craft.sock")
        control.start()
        try:
            sock = tmp_path / "craft.sock"
            started = time.monotonic()
            pushed = [call(sock, {"op": "push", "source": str(s)})["transfer_id"] for s in sources]
            assert time.monotonic() - started < 2.0  # twelve files take over two seconds to send
            waiting = call(sock, {"op": "progress", "transfer_id": pushed[-1]})
            assert waiting["queued"] and not waiting["done"] and waiting["size"] == 20_000
            assert len(craft.session().live_handles()) <= 4
            for transfer_id in pushed:
                wait_for(
                    lambda t=transfer_id: call(sock, {"op": "progress", "transfer_id": t})["done"],
                    40,
                )
                done = call(sock, {"op": "progress", "transfer_id": transfer_id})
                assert done["outcome"] == "verified_complete" and not done.get("queued")
            # What cannot be sent at all is still refused on the spot.
            with pytest.raises(ControlError, match="No such file"):
                call(sock, {"op": "push", "source": str(tmp_path / "missing.bin")})
        finally:
            control.stop()
    received = tmp_path / "ground" / "in"
    assert all((received / s.name).read_bytes() == s.read_bytes() for s in sources)


def test_a_node_lets_go_of_the_transfers_it_has_finished(
    ports: tuple[int, int], craft_root: Path, tmp_path: Path
) -> None:
    with make_node(ports[1], ports[0], tmp_path / "ground"):
        craft = craft_node(ports, craft_root)
        assert craft.endpoint.reap_interval_s == 60.0  # a node always does, in time
        craft.endpoint.reap_interval_s = 0.2
        with craft:
            wait_for(lambda: set(outbox_states(craft).values()) == {"verified_complete"})
            # Or every file a long-running node ever sent would stay in memory.
            wait_for(lambda: not craft.session().handles, timeout=5)
            assert not craft.session()._path_versions
            assert outbox_states(craft).keys() == {"pass/a.bin", "b.bin"}  # still remembered


def test_a_client_waiting_for_a_file_is_told_when_it_will_not_come(
    ports: tuple[int, int], tmp_path: Path
) -> None:
    from ssync.space_sync.client_cli import Client

    export = tmp_path / "craft" / "outbox"
    export.mkdir(parents=True)
    (export / "slow.bin").write_bytes(os.urandom(60_000))
    one_chunk_a_second = SenderConfig(chunk_size=1000, feedback_wait_s=0.3, max_data_rate_bps=8000)
    with (
        make_node(
            ports[0], ports[1], tmp_path / "craft", export_dir=export, sender=one_chunk_a_second
        ) as craft,
        make_node(ports[1], ports[0], tmp_path / "ground") as ground,
    ):
        control = ControlServer(ground, tmp_path / "ground.sock")
        control.start()
        try:
            client = Client(tmp_path / "ground.sock")
            # No progress within the time allowed: the wait ends, the transfer does not.
            client.stall_timeout_s = 0.5
            landing = client.fetch("slow.bin")
            with pytest.raises(ControlError, match="nothing more of :slow.bin arrived in 0.5 s"):
                client.wait_arrival(landing)
            assert craft.session().find_live("slow.bin") is not None
            # The peer cancels it: a client waiting without a limit is told so.
            client.stall_timeout_s = 0.0
            sending = craft.session().find_live("slow.bin")
            assert sending is not None
            craft.session().cancel_transfer(sending)
            with pytest.raises(ControlError, match="will not arrive"):
                client.wait_arrival(landing)
        finally:
            control.stop()


def test_a_client_refuses_a_fallback_socket_directory_that_is_not_its_own(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync import node_control

    # With no runtime directory the socket is under /tmp, where another local
    # user could have made the directory first and be answering in the node's place.
    directory = tmp_path / "fallback"
    directory.mkdir(mode=0o777)
    directory.chmod(0o777)
    monkeypatch.setattr(node_control.os, "getuid", lambda: 4242)
    monkeypatch.setattr(
        node_control, "Path", lambda text: directory if "4242" in str(text) else Path(text)
    )
    with pytest.raises(ControlError, match="not a private directory"):
        node_control._check_private(directory / "node-9000.sock")
    monkeypatch.undo()
    node_control._check_private(tmp_path / "anywhere-else" / "node-9000.sock")  # not the fallback


def test_packets_from_elsewhere_are_reported_not_dropped_in_silence(
    ports: tuple[int, int],
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from ssync.space_sync.client_cli import print_status
    from ssync.space_sync.frames import NodeBeacon, encode_beacon

    with (
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as stranger,
        make_node(ports[0], ports[1], tmp_path / "craft") as craft,
        caplog.at_level("WARNING", logger="ssync.space_sync.endpoint"),
    ):
        stranger.bind(("127.0.0.1", 0))
        came_from = f"127.0.0.1:{stranger.getsockname()[1]}"
        for _ in range(3):
            stranger.sendto(encode_beacon(NodeBeacon(b"s" * 16, 0)), ("127.0.0.1", ports[0]))
        wait_for(lambda: craft.status()["ignored_datagrams"] == 3)
        status = craft.status()
    assert status["ignored_from"] == came_from
    assert caplog.text.count("ignoring packets from") == 1  # once for that address
    assert "address translation" in caplog.text
    print_status(status)
    assert (
        f"ignored 3 packets from other addresses (last from {came_from})" in capsys.readouterr().out
    )
