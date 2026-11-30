from __future__ import annotations

import asyncio
import json
import os
import re
import shlex
import shutil
import signal
import subprocess
import sys
import time
from pathlib import Path
from typing import Any

import pytest

from ssync.space_sync import lab
from ssync.space_sync.cli import _main


@pytest.fixture
def rootless_networks() -> None:
    if sys.platform != "linux" or any(
        shutil.which(tool) is None for tool in ("unshare", "nsenter", "ip", "tc")
    ):
        pytest.skip("Linux namespace and traffic-control tools are required")
    probe = subprocess.run(
        [*lab._namespace_prefix(), "true"],
        capture_output=True,
        text=True,
        timeout=5,
    )
    if probe.returncode:
        pytest.skip(f"Rootless networks unavailable here: {probe.stderr.strip()}")


def _command(root: Path, *args: str) -> list[str]:
    return [
        sys.executable,
        "-m",
        lab.MODULE,
        "--headless",
        "--size-mib",
        "1",
        "--output-dir",
        str(root),
        "--timeout",
        "30",
        *args,
    ]


def _assert_cleaned(root: Path) -> None:
    assert (root / "stopped.json").is_file()
    network = json.loads((root / "network.json").read_text())
    for key in ("supervisor_pid", "receiver_namespace_pid", "receiver_pid", "sender_pid"):
        if key not in network:
            continue
        assert not Path(f"/proc/{network[key]}").exists()


def test_lab_is_a_cli_command_and_validates_before_creating_output(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    root = tmp_path / "unused"
    assert _main(["lab", "--headless", "--timeout", "nan", "--output-dir", str(root)]) == 2
    assert "finite" in capsys.readouterr().err
    assert not root.exists()
    with pytest.raises(SystemExit) as exited:
        _main(["lab", "--help"])
    assert exited.value.code == 0
    assert "--down-netem" in capsys.readouterr().out


def test_lab_refuses_existing_output(tmp_path: Path) -> None:
    sentinel = tmp_path / "important.txt"
    sentinel.write_text("keep me")
    assert lab.main(["--headless", "--output-dir", str(tmp_path)]) == 2
    assert sentinel.read_text() == "keep me"


def test_automatic_timeout_covers_large_slow_payload_and_preserves_explicit_limit(
    tmp_path: Path,
) -> None:
    config = lab.LabConfig(
        str(tmp_path),
        str(tmp_path / "source.bin"),
        str(tmp_path / "monitor.sock"),
        "clean",
        [],
        [],
        42,
        0,
        1200,
        True,
        0,
        False,
    )
    source = {"size": 256 * 1024**2}
    assert lab._trial_timeout(config, source, ["rate", "50mbit"]) == 180
    assert 600 < lab._trial_timeout(config, source, ["rate", "8mbit"]) < 660
    config.rate_bps = 4_000_000
    assert lab._trial_timeout(config, source, ["rate", "50mbit"]) > 1100
    config.timeout = 17
    assert lab._trial_timeout(config, source, ["rate", "8mbit"]) == 17


def test_namespace_denial_reports_setup_before_creating_artifacts(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    def denied(command: list[str], **kwargs: object) -> subprocess.CompletedProcess[str]:
        assert command == [*lab._namespace_prefix(), "true"]
        return subprocess.CompletedProcess(command, 1, "", "uid_map: Operation not permitted")

    monkeypatch.setattr(subprocess, "run", denied)
    root = tmp_path / "unused"
    assert lab.main(["--headless", "--output-dir", str(root)]) == 2
    error = capsys.readouterr().err
    assert "uid_map: Operation not permitted" in error
    if Path("/proc/sys/kernel/apparmor_restrict_unprivileged_userns").is_file():
        if (
            Path("/proc/sys/kernel/apparmor_restrict_unprivileged_userns").read_text().strip()
            == "1"
        ):
            assert "sudo python3 scripts/install_lab_apparmor.py" in error
    assert not root.exists()


def test_lab_monitor_initializes_and_stops_with_lab(tmp_path: Path) -> None:
    (tmp_path / "received").mkdir()
    config = lab.LabConfig(
        str(tmp_path),
        str(tmp_path / "source.bin"),
        str(tmp_path / "monitor.sock"),
        "clean",
        [],
        [],
        42,
        4_000_000,
        1200,
        True,
        30,
        False,
    )
    app = lab._make_monitor(config)

    async def exercise() -> None:
        async with app.run_test(size=(100, 35)) as pilot:
            await pilot.pause(0.6)
            assert (tmp_path / "panel-monitor.ready").exists()
            assert json.loads((tmp_path / "monitor.json").read_text())["ipc_bound"]
            (tmp_path / "stopped.json").write_text("{}")
            await pilot.pause(0.6)
        assert app.return_value == 0
        assert not (tmp_path / "monitor.sock").exists()

    asyncio.run(exercise())


def test_real_netem_loss_repairs_and_verifies_bytes(
    rootless_networks: None,
    tmp_path: Path,
) -> None:
    root = tmp_path / "loss"
    result = subprocess.run(
        _command(
            root,
            "--down-netem",
            "delay 10ms loss 5% rate 10mbit",
            "--up-netem",
            "delay 20ms loss 1% rate 256kbit",
        ),
        capture_output=True,
        text=True,
        timeout=45,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    report = json.loads((root / "result-001.json").read_text())
    assert json.loads((root / "stopped.json").read_text())["interrupted_trial"] is None
    assert report["success"] and report["source_sha256"] == report["received_sha256"]
    assert report["sender"]["completed"]
    assert report["sender"]["repaired_chunks"] > 0
    networks = json.loads((root / "network.json").read_text())
    assert report["sender"]["network_namespace"] == networks["tx_namespace"]
    assert (
        json.loads((root / "receiver-ready.json").read_text())["network_namespace"]
        == networks["rx_namespace"]
    )
    assert (
        len({networks["tx_namespace"], networks["rx_namespace"], os.readlink("/proc/self/ns/net")})
        == 3
    )
    stats = json.loads((root / "link.json").read_text())
    assert re.search(r"dropped [1-9]\d*", stats["forward"])
    assert re.search(r"[1-9]\d* pkt", stats["return"])
    _assert_cleaned(root)


def test_open_loop_trial_repeats_until_the_receiver_has_the_file(
    rootless_networks: None, tmp_path: Path
) -> None:
    root = tmp_path / "open-loop-repeat"
    process = subprocess.run(
        _command(root, "--profile", "open_loop_harsh", "--timeout", "0"),
        capture_output=True,
        text=True,
        timeout=120,
    )
    result = json.loads((root / "result-001.json").read_text())
    assert process.returncode == 0 and result["success"] and not result["timed_out"]
    assert result["source_sha256"] == result["received_sha256"]
    # Nothing came back over the link: the file was completed by repeated passes.
    assert result["sender"]["outcome"] == "sent_unconfirmed"
    assert result["sender"]["repaired_chunks"] == 0
    assert result["sender"]["repeated_chunks"] > 0
    assert not json.loads((root / "receiver-mode.json").read_text())["feedback"]
    _assert_cleaned(root)


@pytest.mark.parametrize("streaming", [True, False])
@pytest.mark.parametrize("feedback", [True, False])
def test_harsh_profile_handles_send_queue_pressure(
    rootless_networks: None,
    tmp_path: Path,
    feedback: bool,
    streaming: bool,
) -> None:
    root = tmp_path / ("harsh-feedback" if feedback else "harsh-open-loop")
    args = ["--profile", "leo_harsh" if feedback else "open_loop_harsh", "--timeout", "0"]
    if not streaming:
        args.append("--no-streaming-repairs")
    if not feedback:
        args.append("--no-open-loop-repeat")  # one pass, which this link defeats
    process = subprocess.run(_command(root, *args), capture_output=True, text=True, timeout=45)
    result = json.loads((root / "result-001.json").read_text())
    assert not result["timed_out"]
    assert result["sender"]["completed"] is feedback
    assert "Traceback" not in (root / "sender.log").read_text()
    if feedback:
        assert process.returncode == 0 and result["success"]
        assert result["source_sha256"] == result["received_sha256"]
    else:
        assert process.returncode == 1 and not result["success"]
        assert result["sender"]["outcome"] == "sent_unconfirmed"
        assert result["sender"]["repaired_chunks"] == 0
        assert result["sender"]["repair_rounds"] == 0
        assert not result["sender"]["settings"]["enable_feedback"]
        assert not json.loads((root / "receiver-mode.json").read_text())["feedback"]
        assert result["sender"]["elapsed_s"] < 10
    _assert_cleaned(root)


def test_timeout_is_failure_and_cleans_networks(rootless_networks: None, tmp_path: Path) -> None:
    root = tmp_path / "timeout"
    result = subprocess.run(
        _command(root, "--profile", "clean", "--timeout", "0.15", "--rate-bps", "100000"),
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == 1, result.stdout + result.stderr
    report = json.loads((root / "result-001.json").read_text())
    assert not report["success"] and report["timed_out"]
    _assert_cleaned(root)


def test_failed_tc_setup_leaves_no_workers(rootless_networks: None, tmp_path: Path) -> None:
    root = tmp_path / "bad-profile"
    result = subprocess.run(
        _command(root, "--down-netem", "not-a-netem-option"),
        capture_output=True,
        text=True,
        timeout=15,
    )
    assert result.returncode == 2
    assert "Lab startup failed" in result.stderr
    assert (root / "stopped.json").exists()
    assert not (root / "ready").exists()


def test_launcher_death_stops_supervisor_and_networks(
    rootless_networks: None,
    tmp_path: Path,
) -> None:
    root = tmp_path / "interrupted"
    process = subprocess.Popen(
        _command(root, "--profile", "clean", "--rate-bps", "100000"),
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )
    try:
        deadline = time.monotonic() + 15
        while not (root / "ready").exists():
            assert process.poll() is None
            assert time.monotonic() < deadline
            time.sleep(0.05)
        process.send_signal(signal.SIGTERM)
        process.wait(timeout=15)
        deadline = time.monotonic() + 10
        while not (root / "stopped.json").exists():
            assert time.monotonic() < deadline
            time.sleep(0.05)
        _assert_cleaned(root)
    finally:
        if process.poll() is None:
            process.kill()
            process.wait(timeout=5)


def test_live_link_changes_during_transfer(rootless_networks: None, tmp_path: Path) -> None:
    root = tmp_path / "live"
    root.mkdir()
    (root / "requests").mkdir()
    source = root / "source.bin"
    source.write_bytes(bytes(range(256)) * 4096)
    config = lab.LabConfig(
        str(root),
        str(source),
        str(tmp_path / "monitor.sock"),
        "clean",
        ["rate", "8mbit", "delay", "10ms", "loss", "1%"],
        ["rate", "256kbit", "delay", "20ms", "loss", "1%"],
        42,
        1_000_000,
        1200,
        True,
        30,
        False,
    )
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(root / "source.json", {"sha256": lab._hash(source)})
    process = lab._spawn(
        [*lab._namespace_prefix(), *lab._python("_supervise", str(root))],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    def wait_path(path: Path) -> None:
        deadline = time.monotonic() + 20
        while not path.exists():
            assert process.poll() is None
            assert time.monotonic() < deadline, str(path)
            time.sleep(0.05)

    def control(action: str, **options: object) -> dict[str, Any]:
        request_id = lab._request(root, action, **options)
        path = root / "control-responses" / f"{request_id}.json"
        wait_path(path)
        data: dict[str, Any] = json.loads(path.read_text())
        return data

    try:
        wait_path(root / "ready")
        before = json.loads((root / "link.json").read_text())
        control("send")
        network = json.loads((root / "network.json").read_text())
        sender_pid = network["sender_pid"]
        response = control(
            "configure", direction="down", changes={"rate": "2mbit", "delay": "120ms", "loss": "5%"}
        )
        assert response["success"]
        after = json.loads((root / "link.json").read_text())
        assert "rate 2Mbit" in after["forward"] and "delay 120ms" in after["forward"]
        assert "loss 5%" in after["forward"]
        before_handle = re.search(r"qdisc netem (\S+)", before["forward"])
        after_handle = re.search(r"qdisc netem (\S+)", after["forward"])
        assert before_handle is not None and after_handle is not None
        assert before_handle[1] == after_handle[1]
        assert control(
            "configure", direction="up", changes={"rate": "128kbit", "delay": "250ms", "loss": "3%"}
        )["success"]
        assert not control("configure", direction="down", changes={"loss": "150%"})["success"]
        assert control("blackout")["success"]
        restored = control("restore")
        assert restored["success"] and "120ms" in restored["down"]
        reset = control("reset")
        assert reset["success"] and reset["down"] == config.down
        assert not control("profile", profile="unknown")["success"]
        assert control("uplink-off")["success"]
        selected = control("profile", profile="leo_stressed")
        assert selected["success"] and selected["mode"] == "uplink-off"
        assert selected["profile"] == "leo_stressed"
        stats = json.loads((root / "link.json").read_text())
        assert "loss 100%" in stats["return"] and "rate 20Mbit" in stats["forward"]
        assert control("restore")["success"]
        assert control("profile", profile="clean")["success"]
        stats = json.loads((root / "link.json").read_text())
        assert stats["profile"] == "clean"
        for side in ("forward", "return"):
            assert "rate 50Mbit" in stats[side]
            assert "corrupt" not in stats[side] and "delay" not in stats[side]
        assert Path(f"/proc/{sender_pid}").exists()
        assert not (root / "result-001.json").exists()
        wait_path(root / "result-001.json")
        assert json.loads((root / "result-001.json").read_text())["success"]
        events = [json.loads(line) for line in (root / "events.jsonl").read_text().splitlines()]
        assert len([event for event in events if event["action"] == "configure"]) == 3
    finally:
        lab._stop(process)


def test_dashboard_sends_selected_sizes_and_nested_tree(
    rootless_networks: None, tmp_path: Path
) -> None:
    from textual.widgets import Button, Select

    from ssync.space_sync.lab_app import LabApp
    from ssync.space_sync.lab_payloads import NESTED_FILES

    root = tmp_path / "payload-lab"
    root.mkdir()
    (root / "requests").mkdir()
    startup = root / "custom.bin"
    startup.write_bytes(b"original user file")
    config = lab.LabConfig(
        str(root),
        str(startup),
        str(tmp_path / "payload-monitor.sock"),
        "clean",
        ["rate", "50mbit"],
        ["rate", "50mbit"],
        42,
        0,
        1200,
        True,
        30,
        False,
    )
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(
        root / "source.json",
        {
            "path": str(startup),
            "size": startup.stat().st_size,
            "sha256": lab._hash(startup),
        },
    )
    log = (tmp_path / "payload-supervisor.log").open("w")
    process = lab._spawn(
        [*lab._namespace_prefix(), *lab._python("_supervise", str(root))],
        stdout=log,
        stderr=subprocess.STDOUT,
    )

    async def exercise() -> None:
        from collections.abc import Callable

        async def wait_for(predicate: Callable[[], bool]) -> None:
            deadline = time.monotonic() + 20
            while not predicate():
                assert process.poll() is None, (tmp_path / "payload-supervisor.log").read_text()
                assert time.monotonic() < deadline
                await asyncio.sleep(0.05)

        await wait_for(lambda: (root / "ready").exists())
        receiver_pid = json.loads((root / "network.json").read_text())["receiver_pid"]
        invalid = lab._request(root, "send", payload="../outside")
        response = root / "control-responses" / f"{invalid}.json"
        await wait_for(response.exists)
        assert not json.loads(response.read_text())["success"]
        assert json.loads((root / "lab-status.json").read_text())["trial"] == 0
        app = LabApp(config)
        async with app.run_test(size=(180, 55)) as pilot:
            expected_count = 0
            for trial, payload in enumerate(("1kib", "64kib", "1mib", "nested", "startup"), 1):
                app.query_one("#payload-select", Select).value = payload
                await pilot.pause()
                assert await pilot.click("#send-trial")
                result_path = root / f"result-{trial:03d}.json"
                await wait_for(result_path.exists)
                result = json.loads(result_path.read_text())
                assert result["success"] and result["source"]["payload"] == payload
                assert result["source_sha256"] == result["received_sha256"]
                assert (
                    json.loads((root / "network.json").read_text())["receiver_pid"] == receiver_pid
                )
                if payload == "nested":
                    target = root / "received" / f"trial-{trial:03d}" / "nested-folders"
                    paths = {
                        p.relative_to(target).as_posix() for p in target.rglob("*") if p.is_file()
                    }
                    assert paths == set(NESTED_FILES)
                    assert len(result["files"]) == 5 and all(f["success"] for f in result["files"])
                    await pilot.pause(0.3)
                    (tmp_path / "payload-selector.svg").write_text(app.export_screenshot())
                await wait_for(lambda: not app.query_one("#send-trial", Button).disabled)
                expected_count += 5 if payload == "nested" else 1

                def displayed_count_matches(count: int = expected_count) -> bool:
                    return app.completed_count == count

                await wait_for(displayed_count_matches)
            assert startup.read_bytes() == b"original user file"
            assert not (root / "payloads/random-256mib.bin").exists()
            assert await pilot.click("#stop-lab")
            await wait_for(lambda: (root / "stopped.json").exists())
            await pilot.pause(0.3)

    try:
        asyncio.run(exercise())
    finally:
        lab._stop(process)
        log.close()
    _assert_cleaned(root)


def test_repeat_cycle_wraps_and_stops_without_another_trial(
    rootless_networks: None,
    tmp_path: Path,
) -> None:
    from textual.widgets import Button, Select

    from ssync.space_sync.lab_app import LabApp
    from ssync.space_sync.lab_cycle import CYCLE_PAYLOADS
    from ssync.space_sync.lab_payloads import PAYLOADS

    root = tmp_path / "cycle-lab"
    root.mkdir()
    (root / "requests").mkdir()
    source = root / "source.bin"
    source.write_bytes(b"startup payload")
    config = lab.LabConfig(
        str(root),
        str(source),
        str(tmp_path / "cycle-monitor.sock"),
        "clean",
        # Exercise cycle transitions without overwhelming a Python UDP
        # receiver during the 256 MiB leg on a shared test runner.
        ["rate", "80mbit"],
        ["rate", "50mbit"],
        42,
        0,
        1200,
        True,
        60,
        False,
    )
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(
        root / "source.json",
        {
            "path": str(source),
            "size": source.stat().st_size,
            "sha256": lab._hash(source),
        },
    )
    log = (tmp_path / "cycle-supervisor.log").open("w")
    process = lab._spawn(
        [*lab._namespace_prefix(), *lab._python("_supervise", str(root))],
        stdout=log,
        stderr=subprocess.STDOUT,
    )

    def status() -> dict[str, Any]:
        data: dict[str, Any] = json.loads((root / "lab-status.json").read_text())
        return data

    async def exercise() -> None:
        from collections.abc import Callable

        async def wait_for(predicate: Callable[[], bool], timeout: float = 120) -> None:
            deadline = time.monotonic() + timeout
            while not predicate():
                assert process.poll() is None, (tmp_path / "cycle-supervisor.log").read_text()
                assert time.monotonic() < deadline, (
                    status() if (root / "lab-status.json").exists() else ""
                )
                await asyncio.sleep(0.03)

        await wait_for(lambda: (root / "ready").exists())
        receiver_pid = json.loads((root / "network.json").read_text())["receiver_pid"]
        app = LabApp(config)
        async with app.run_test(size=(180, 55)) as pilot:
            await pilot.press("f7")
            await wait_for(lambda: app._cycle_enabled)
            assert app.query_one("#send-trial", Button).disabled
            assert app.query_one("#payload-select", Select).disabled
            # Manual sends cannot insert work into the automatic sequence.
            request_id = lab._request(root, "send", payload="startup")
            response = root / "control-responses" / f"{request_id}.json"
            await wait_for(response.exists)
            assert not json.loads(response.read_text())["success"]
            # Link changes remain available while cycling.
            request_id = lab._request(
                root, "configure", direction="down", changes={"rate": "500mbit"}
            )
            response = root / "control-responses" / f"{request_id}.json"
            await wait_for(response.exists)
            assert json.loads(response.read_text())["success"]
            # Bidirectional cycles send one pass and stop automatically once
            # every payload in that pass is confirmed down.
            first_results = [
                root / f"result-{number:03d}.json" for number in range(1, len(CYCLE_PAYLOADS) + 1)
            ]
            await wait_for(
                lambda: (
                    all(path.exists() for path in first_results)
                    and not status()["cycle"]["enabled"]
                    and not status()["sender_running"]
                )
            )
            assert status()["cycle"]["finished"] is True
            stopped_at = status()["trial"]
            assert stopped_at == len(CYCLE_PAYLOADS)
            await pilot.pause(1.1)
            assert status()["trial"] == stopped_at
            for trial, payload in enumerate(CYCLE_PAYLOADS, 1):
                result = json.loads((root / f"result-{trial:03d}.json").read_text())
                assert result["success"] and result["source"]["payload"] == payload
                assert result["cycle"]["pass"] == 1
                assert result["cycle"]["step"] == trial
                if payload in PAYLOADS:
                    assert result["source"]["size"] == PAYLOADS[payload][1]
                else:
                    assert len(result["files"]) == 5 and all(f["success"] for f in result["files"])
            assert status()["cycle"]["passed"] == len(CYCLE_PAYLOADS)
            assert status()["cycle"]["failed"] == 0
            assert json.loads((root / "network.json").read_text())["receiver_pid"] == receiver_pid
            assert not app.query_one("#send-trial", Button).disabled
            (tmp_path / "cycle-dashboard.svg").write_text(app.export_screenshot())
            # A bad cached file stops the scheduler rather than retrying forever.
            (root / "payloads/random-1kib.bin").write_bytes(b"bad size")
            await pilot.press("f7")
            await wait_for(lambda: bool(status()["cycle"]["error"]))
            assert not status()["cycle"]["enabled"]
            await pilot.pause(0.7)
            assert status()["trial"] == stopped_at
            assert await pilot.click("#stop-lab")
            await wait_for(lambda: (root / "stopped.json").exists())
            await pilot.pause(0.3)

    try:
        asyncio.run(exercise())
    finally:
        lab._stop(process)
        log.close()
    _assert_cleaned(root)


def test_default_sender_tracks_live_downlink_bandwidth(
    rootless_networks: None,
    tmp_path: Path,
) -> None:
    root = tmp_path / "auto-paced"
    log = (tmp_path / "pacing.log").open("w")
    process = subprocess.Popen(
        _command(root, "--size-mib", "16", "--down-netem", "rate 2mbit", "--timeout", "0"),
        stdout=log,
        stderr=subprocess.STDOUT,
    )

    def wait_path(path: Path) -> None:
        deadline = time.monotonic() + 15
        while not path.exists():
            assert process.poll() is None, (tmp_path / "pacing.log").read_text()
            assert time.monotonic() < deadline, str(path)
            time.sleep(0.02)

    def sample_after(timestamp: float) -> dict[str, Any]:
        deadline = time.monotonic() + 5
        while True:
            stats: dict[str, Any] = json.loads((root / "link.json").read_text())
            if stats["time"] >= timestamp:
                return stats
            assert process.poll() is None
            assert time.monotonic() < deadline
            time.sleep(0.02)

    measured = []
    try:
        wait_path(root / "ready")
        assert json.loads((root / "config.json").read_text())["rate_bps"] == 0
        sender_pid = None
        for rate in (2, 12, 2):
            request_id = lab._request(
                root,
                "configure",
                direction="down",
                changes={"rate": f"{rate}mbit"},
            )
            response = root / "control-responses" / f"{request_id}.json"
            wait_path(response)
            assert json.loads(response.read_text())["success"]
            start = sample_after(json.loads((root / "link.json").read_text())["time"] + 0.2)
            end = sample_after(start["time"] + 0.8)
            start_bytes = re.search(r"Sent (\d+) bytes", start["forward"])
            end_bytes = re.search(r"Sent (\d+) bytes", end["forward"])
            assert start_bytes is not None and end_bytes is not None
            actual_bps = (
                (int(end_bytes[1]) - int(start_bytes[1])) * 8 / (end["time"] - start["time"])
            )
            measured.append({"selected_bps": rate * 1_000_000, "wire_bps": actual_bps})
            assert rate * 1_000_000 * 0.6 < actual_bps < rate * 1_000_000 * 1.3
            status = json.loads((root / "lab-status.json").read_text())
            assert status["timeout_auto"] and status["timeout_s"] > 200
            current_pid = json.loads((root / "network.json").read_text())["sender_pid"]
            if sender_pid is not None:
                assert current_pid == sender_pid
            sender_pid = current_pid
        lab._request(root, "configure", direction="down", changes={"rate": "50mbit"})
        process.wait(timeout=20)
        assert process.returncode == 0, (tmp_path / "pacing.log").read_text()
        result = json.loads((root / "result-001.json").read_text())
        assert result["success"]
        assert result["sender"]["repaired_chunks"] == 0
        assert result["sender"]["pacing"]["payload_cap_bps"] == 0
        lab._write_json(tmp_path / "measured-rates.json", {"rates": measured})
        _assert_cleaned(root)
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=10)
        log.close()


def test_textual_dashboard_controls_real_transfer(rootless_networks: None, tmp_path: Path) -> None:
    from textual.widgets import Button, Input, Select, Static

    from ssync.space_sync.lab_app import LabApp

    root = tmp_path / "dashboard"
    root.mkdir()
    (root / "requests").mkdir()
    source = root / "payload.bin"
    source.write_bytes(bytes(range(256)) * 4096)
    config = lab.LabConfig(
        str(root),
        str(source),
        str(tmp_path / "monitor.sock"),
        "leo_nominal",
        shlex.split(lab.PROFILES["leo_nominal"][0]),
        shlex.split(lab.PROFILES["leo_nominal"][1]),
        42,
        1_000_000,
        1200,
        True,
        30,
        False,
    )
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(root / "source.json", {"sha256": lab._hash(source)})
    process = lab._spawn(
        [*lab._namespace_prefix(), *lab._python("_supervise", str(root))],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    async def exercise() -> None:
        from collections.abc import Callable

        deadline = time.monotonic() + 15
        while not (root / "ready").exists():
            assert process.poll() is None
            assert time.monotonic() < deadline
            await asyncio.sleep(0.05)
        app = LabApp(config)
        async with app.run_test(size=(180, 55)) as pilot:

            async def wait_for(predicate: Callable[[], bool]) -> None:
                deadline = time.monotonic() + 20
                while not predicate():
                    assert process.poll() is None
                    assert time.monotonic() < deadline
                    await pilot.pause(0.05)

            # Reproduce the zero-loss UI trap starting from the LEO profile.
            # All three impairments must be visible, editable and actually disabled.
            for side in ("down", "up"):
                for field in ("loss", "jitter", "corrupt"):
                    app.query_one(f"#{side}-{field}", Input).value = "0"
                app.query_one(f"#apply-{side}", Button).scroll_visible(
                    animate=False, immediate=True
                )
                await pilot.pause()
                assert await pilot.click(f"#apply-{side}")
                await wait_for(lambda: not app._pending)
                live = json.loads((root / "link.json").read_text())
                stats = live["forward" if side == "down" else "return"]
                assert "corrupt" not in stats and "loss" not in stats
                assert "distribution" not in live[f"{side}_netem"]
                expected_delay = "120ms" if side == "down" else "220ms"
                assert f"delay {expected_delay}" in stats

            def dropped() -> dict[str, int]:
                stats = json.loads((root / "link.json").read_text())
                return {
                    key: int(re.search(r"dropped (\d+),", stats[key]).group(1))  # type: ignore[union-attr]
                    for key in ("forward", "return")
                }

            # Node beacons cross the link from the start, so some may have been
            # lost under the starting LEO profile; none may be lost from here on.
            before_clean = dropped()
            await pilot.click("#send-trial")
            await wait_for(lambda: (root / "result-001.json").exists())
            clean_result = json.loads((root / "result-001.json").read_text())
            assert clean_result["success"]
            assert clean_result["sender"]["repaired_chunks"] == 0
            assert dropped() == before_clean
            await wait_for(lambda: not app.query_one("#send-trial", Button).disabled)

            await pilot.click("#send-trial")
            await wait_for(
                lambda: json.loads((root / "lab-status.json").read_text())["sender_running"]
            )
            sender_pid = json.loads((root / "network.json").read_text())["sender_pid"]
            app.query_one("#down-rate", Input).value = "2"
            app.query_one("#down-delay", Input).value = "120"
            app.query_one("#down-loss", Input).value = "5"
            app.query_one("#apply-down", Button).scroll_visible(animate=False, immediate=True)
            await pilot.pause()
            await pilot.click("#apply-down")
            await wait_for(
                lambda: "rate 2Mbit" in json.loads((root / "link.json").read_text())["forward"]
            )
            app.query_one("#up-rate", Input).value = "128"
            app.query_one("#up-delay", Input).value = "200"
            app.query_one("#up-loss", Input).value = "2"
            app.query_one("#apply-up", Button).scroll_visible(animate=False, immediate=True)
            await pilot.pause()
            await pilot.click("#apply-up")
            await wait_for(
                lambda: "rate 128Kbit" in json.loads((root / "link.json").read_text())["return"]
            )
            assert Path(f"/proc/{sender_pid}").exists()
            assert app.query_one("#send-trial", Button).disabled
            before = json.loads((root / "link.json").read_text())
            handles = {key: before[key].split()[2] for key in ("forward", "return")}
            for profile in ("leo_stressed", "leo_nominal", "leo_harsh", "clean"):
                selector = app.query_one("#profile-select", Select)
                selector.value = profile
                app.query_one("#apply-profile", Button).scroll_visible(
                    animate=False, immediate=True
                )
                await pilot.pause()
                assert await pilot.click("#apply-profile")
                await wait_for(lambda: not app._pending)
                current = json.loads((root / "link.json").read_text())
                assert current["profile"] == profile
                assert current["down_netem"] == shlex.split(lab.PROFILES[profile][0])
                assert current["up_netem"] == shlex.split(lab.PROFILES[profile][1])
                assert Path(f"/proc/{sender_pid}").exists()
                for key in ("forward", "return"):
                    assert current[key].split()[2] == handles[key]
                expected_delay = {
                    "clean": "0",
                    "leo_nominal": "220",
                    "leo_stressed": "320",
                    "leo_harsh": "500",
                }[profile]
                assert app.query_one("#up-delay", Input).value == expected_delay
            for key in ("forward", "return"):
                assert "corrupt" not in current[key]
                assert "loss" not in current[key] and "delay" not in current[key]
            await pilot.pause(0.3)
            (tmp_path / "dashboard-active.svg").write_text(app.export_screenshot())
            await wait_for(lambda: (root / "result-002.json").exists())
            result = json.loads((root / "result-002.json").read_text())
            assert result["success"]
            assert result["sender"]["repaired_chunks"] > 0
            await wait_for(
                lambda: "Verified" in str(app.query_one("#trial-state", Static).render())
            )
            assert not app.query_one("#send-trial", Button).disabled
            await pilot.click("#stop-lab")
            deadline = time.monotonic() + 10
            while process.poll() is None:
                assert time.monotonic() < deadline
                await asyncio.sleep(0.05)
            await pilot.pause(0.3)
        assert app.return_value == 0

    try:
        asyncio.run(exercise())
    finally:
        lab._stop(process)
    _assert_cleaned(root)


def test_nested_timeout_cancels_remaining_files_and_releases_primary_slot(
    rootless_networks: None, tmp_path: Path
) -> None:
    root = tmp_path / "cancel-nested"
    root.mkdir()
    (root / "requests").mkdir()
    source = root / "empty"
    source.touch()
    config = lab.LabConfig(
        str(root),
        str(source),
        str(tmp_path / "monitor.sock"),
        "clean",
        ["rate", "50mbit"],
        ["rate", "50mbit"],
        42,
        1,
        1200,
        True,
        0.3,
        False,
        streaming_repairs=True,
        # The 1 bit/s cap that forces the timeout leaves no room for a node's
        # background traffic (its automatic listing); test the workers alone.
        nodes=False,
    )
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(
        root / "source.json", {"path": str(source), "size": 0, "sha256": lab._hash(source)}
    )
    log = (root / "supervisor.log").open("w")
    process = lab._spawn(
        [*lab._namespace_prefix(), *lab._python("_supervise", str(root))],
        stdout=log,
        stderr=subprocess.STDOUT,
    )

    def wait_for(path: Path) -> None:
        deadline = time.monotonic() + 8
        while not path.exists():
            assert process.poll() is None, (root / "supervisor.log").read_text()
            assert time.monotonic() < deadline, str(path)
            time.sleep(0.02)

    try:
        wait_for(root / "ready")
        lab._request(root, "send", payload="nested")
        wait_for(root / "result-001.json")
        result = json.loads((root / "result-001.json").read_text())
        assert result["timed_out"] and not result["success"]
        assert len(result["sender"]["files"]) < 5
        assert not (root / "primary-001.json").exists()
        # A following empty manual trial must be admitted after the abort.
        lab._request(root, "send", payload="startup")
        wait_for(root / "result-002.json")
        assert json.loads((root / "result-002.json").read_text())["success"]
        lab._request(root, "stop")
        process.wait(timeout=8)
    finally:
        lab._stop(process)
        log.close()
    _assert_cleaned(root)


def test_cancel_before_sender_admission_never_starts_trial_files(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync import lab_sender

    source = tmp_path / "source"
    source.write_bytes(b"payload")
    config = lab.LabConfig(
        str(tmp_path),
        str(source),
        str(tmp_path / "monitor"),
        "clean",
        [],
        [],
        42,
        0,
        1200,
        True,
        1,
        False,
        # Drives the sender worker on this host or with its own receiver.
        nodes=False,
    )
    lab._write_json(
        tmp_path / "source.json",
        {"path": str(source), "size": source.stat().st_size, "sha256": lab._hash(source)},
    )
    commands = tmp_path / "sender-requests"
    commands.mkdir()
    lab._write_json(commands / "cancel-000001.json", {"action": "cancel", "trial": 1})
    lab._write_json(commands / "send-000001.json", {"action": "send", "trial": 1})
    handlers: dict[int, Any] = {}
    monkeypatch.setattr(lab, "_die_with_parent", lambda: None)
    monkeypatch.setattr(
        lab_sender.signal, "signal", lambda signum, handler: handlers.__setitem__(signum, handler)
    )

    class Session:
        def __enter__(self) -> Session:
            return self

        def __exit__(self, *args: Any) -> None:
            pass

        def submit(self, *args: Any, **kwargs: Any) -> None:
            raise AssertionError("cancelled work was admitted")

        def reap(self) -> None:
            pass

        def snapshot(self) -> dict[str, Any]:
            return {}

        def set_feedback_enabled(self, enabled: bool) -> None:
            pass

    class Sender:
        def __init__(self, *args: Any, **kwargs: Any) -> None:
            pass

        def open_session(self, *args: Any, **kwargs: Any) -> Session:
            return Session()

    monkeypatch.setattr(lab_sender, "SpaceSyncSender", Sender)
    write = lab._write_json

    def output(path: Path, data: Any) -> None:
        write(path, data)
        if path.name == "sender-001.json":
            handlers[signal.SIGTERM](signal.SIGTERM, None)

    monkeypatch.setattr(lab, "_write_json", output)
    assert lab_sender.run(config) == 0
    data = json.loads((tmp_path / "sender-001.json").read_text())
    assert not data["completed"] and data["files"] == []
    assert not (tmp_path / "primary-001.json").exists()


@pytest.mark.parametrize("streaming", [True, False])
@pytest.mark.parametrize("action", ["cycle-stop", "cancel-transfers"])
def test_stop_controls_cancel_active_trials_and_keep_lab_ready(
    rootless_networks: None,
    tmp_path: Path,
    streaming: bool,
    action: str,
) -> None:
    root = tmp_path / "stop-controls"
    root.mkdir()
    (root / "requests").mkdir()
    source = root / "source.bin"
    source.write_bytes(b"next manual trial")
    config = lab.LabConfig(
        str(root),
        str(source),
        str(tmp_path / "monitor.sock"),
        "clean",
        ["rate", "50mbit"],
        ["rate", "50mbit"],
        42,
        300_000,
        1200,
        True,
        90,
        False,
        streaming_repairs=streaming,
    )
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(
        root / "source.json",
        {"path": str(source), "size": source.stat().st_size, "sha256": lab._hash(source)},
    )
    log = (root / "supervisor.log").open("w")
    process = lab._spawn(
        [*lab._namespace_prefix(), *lab._python("_supervise", str(root))],
        stdout=log,
        stderr=subprocess.STDOUT,
    )

    def status() -> dict[str, Any]:
        path = root / "lab-status.json"
        return json.loads(path.read_text()) if path.exists() else {}

    def wait_for(predicate: Any, timeout: float = 12) -> None:
        deadline = time.monotonic() + timeout
        while not predicate():
            assert process.poll() is None, (root / "supervisor.log").read_text()
            assert time.monotonic() < deadline, status()
            time.sleep(0.02)

    def request(command: str, **options: Any) -> dict[str, Any]:
        token = lab._request(root, command, **options)
        path = root / "control-responses" / f"{token}.json"
        wait_for(path.exists)
        response: dict[str, Any] = json.loads(path.read_text())
        assert response["success"], response
        return response

    try:
        wait_for((root / "ready").exists)
        receiver_pid = json.loads((root / "network.json").read_text())["receiver_pid"]
        request("uplink-off")  # Hold older transfers in their feedback/repair phase.
        if action == "cycle-stop":
            request("cycle-start")
            if streaming:
                wait_for(lambda: status().get("trial", 0) >= 3 and status().get("primary_running"))
                assert status()["inflight_trials"] >= 2
            else:
                wait_for(lambda: status().get("sender_running"))
        else:
            if streaming:
                request("send", payload="1kib")
                wait_for(
                    lambda: status().get("sender_running") and not status().get("primary_running")
                )
            request("send", payload="nested" if streaming else "1mib")
            wait_for(lambda: status().get("primary_running"))
        stopped_at = status()["trial"]
        kept = {
            p: p.read_bytes()
            for p in (root / "received").rglob("*")
            if p.is_file() and ".ssync-state" not in p.parts
        }
        request(action)
        wait_for(lambda: not status().get("sender_running") and not status().get("cancelling"), 4)
        assert not status()["cycle"]["enabled"]
        assert status()["last_cancelled"]
        for number in range(1, stopped_at + 1):
            result = json.loads((root / f"result-{number:03d}.json").read_text())
            assert result["cancelled"] and not result["success"]
        if streaming:
            wait_for(
                lambda: (
                    not json.loads((root / "received/.ssync-state/journal.json").read_text())[
                        "transfers"
                    ]
                )
            )
            first = json.loads((root / "sender-state.json").read_text())
            time.sleep(0.25)
            second = json.loads((root / "sender-state.json").read_text())
            assert first["primary_chunks"] == second["primary_chunks"]
            assert first["repair_chunks"] == second["repair_chunks"]
            assert not second["inflight_trials"]
        assert all(p.read_bytes() == data for p, data in kept.items())
        time.sleep(0.25)
        assert status()["trial"] == stopped_at
        assert json.loads((root / "network.json").read_text())["receiver_pid"] == receiver_pid
        request("restore")
        request("send", payload="startup")
        final = root / f"result-{stopped_at + 1:03d}.json"
        wait_for(final.exists)
        assert json.loads(final.read_text())["success"]
        request("stop")
        process.wait(timeout=8)
    finally:
        lab._stop(process)
        log.close()
    _assert_cleaned(root)


def test_cancelled_trial_does_not_wait_for_files_or_hash_completed_payloads(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "source"
    source.write_bytes(b"published data")
    config = lab.LabConfig(
        str(tmp_path),
        str(source),
        str(tmp_path / "monitor.sock"),
        "clean",
        [],
        [],
        42,
        0,
        1200,
        True,
        30,
        False,
    )
    lab._write_json(
        tmp_path / "source.json",
        {"path": str(source), "size": source.stat().st_size, "sha256": lab._hash(source)},
    )
    target = tmp_path / "received/trial-001/source"
    target.parent.mkdir(parents=True)
    target.write_bytes(source.read_bytes())
    lab._write_json(tmp_path / "sender-001.json", {"completed": True})

    def no_hash(_path: Path) -> str:
        raise AssertionError("cancelled verification must stop")

    monkeypatch.setattr(lab, "_hash", no_hash)
    assert not lab._verify(config, 1, 0, False, cancelled=True)
    result = json.loads((tmp_path / "result-001.json").read_text())
    assert result["cancelled"] and not result["success"]
    assert target.read_bytes() == source.read_bytes()


@pytest.mark.parametrize(
    ("outcome", "already_present", "success", "already_received"),
    [
        ("incomplete", True, False, False),
        ("sent_unconfirmed", True, False, True),
        ("sent_unconfirmed", False, True, False),
    ],
)
def test_open_loop_repeat_verification_uses_sender_outcome_and_existing_file_status(
    tmp_path: Path, outcome: str, already_present: bool, success: bool, already_received: bool
) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"data")
    target = tmp_path / "received/trial-001/source.bin"
    target.parent.mkdir(parents=True)
    target.write_bytes(source.read_bytes())
    config = lab.LabConfig(
        str(tmp_path),
        str(source),
        str(tmp_path / "monitor.sock"),
        "open_loop_harsh",
        [],
        [],
        42,
        0,
        1200,
        False,
        30,
        False,
    )
    lab._write_json(
        tmp_path / "trial-002-source.json",
        {
            "path": str(source),
            "size": source.stat().st_size,
            "sha256": lab._hash(source),
            "cycle": {"run": 1, "pass": 2},
            "receiver_prefix": "trial-001",
            "receiver_already_present": already_present,
        },
    )
    lab._write_json(tmp_path / "sender-002.json", {"outcome": outcome, "completed": False})
    assert lab._verify(config, 2, 0, False) == success
    result = json.loads((tmp_path / "result-002.json").read_text())
    assert result["success"] == success
    assert result["already_received"] == already_received
    assert result["verification_scope"] == "transfer"


def test_persistent_sender_reports_missing_source_and_accepts_next_trial(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"data")
    config = lab.LabConfig(
        str(tmp_path),
        str(source),
        str(tmp_path / "monitor.sock"),
        "clean",
        [],
        [],
        42,
        0,
        1200,
        False,
        30,
        False,
        # Drives the sender worker on this host or with its own receiver.
        nodes=False,
    )
    lab._write_json(tmp_path / "config.json", lab.dataclasses.asdict(config))
    commands = tmp_path / "sender-requests"
    commands.mkdir()
    bootstrap = (
        "import sys; from pathlib import Path; from ssync.space_sync import lab, lab_sender; "
        'lab.RX_HOST = "127.0.0.1"; '
        "raise SystemExit(lab_sender.run(lab.LabConfig.load(Path(sys.argv[1]))))"
    )
    with (tmp_path / "sender.log").open("w") as log:
        process = lab._spawn(
            [sys.executable, "-c", bootstrap, str(tmp_path)], stdout=log, stderr=subprocess.STDOUT
        )
        try:
            for trial, path in ((1, tmp_path / "missing.bin"), (2, source)):
                lab._write_json(tmp_path / f"trial-{trial:03d}-source.json", {"path": str(path)})
                lab._write_json(
                    commands / f"send-{trial:06d}.json", {"action": "send", "trial": trial}
                )
                # An open-loop trial repeats until it is told the payload arrived.
                lab._write_json(
                    commands / f"received-{trial:06d}.json",
                    {"action": "received", "trial": trial},
                )
                result = tmp_path / f"sender-{trial:03d}.json"
                deadline = time.monotonic() + 5
                while not result.exists():
                    assert process.poll() is None and time.monotonic() < deadline, (
                        tmp_path / "sender.log"
                    ).read_text()
                    time.sleep(0.02)
                report = json.loads(result.read_text())
                if trial == 1:
                    assert report["outcome"] == "incomplete" and "missing.bin" in report["error"]
                else:
                    assert report["outcome"] == "sent_unconfirmed"
        finally:
            lab._stop(process)


@pytest.mark.parametrize("timers", [(1, 3, 0.3), (5, 30, 2)])
def test_real_netem_uplink_outage_replays_and_profile_switches_live(
    rootless_networks: None,
    tmp_path: Path,
    timers: tuple[float, float, float],
) -> None:
    root = tmp_path / "uplink-outage"
    root.mkdir()
    (root / "requests").mkdir()
    source = root / "source.bin"
    source.write_bytes(bytes(range(256)) * 4096)
    config = lab.LabConfig(
        str(root),
        str(source),
        str(tmp_path / "monitor.sock"),
        "clean",
        shlex.split("rate 2mbit delay 20ms loss 5%"),
        shlex.split("rate 256kbit delay 30ms"),
        42,
        2_000_000,
        1200,
        True,
        0,
        False,
        uplink_loss_timeout_s=timers[0],
        uplink_repeat_after_s=timers[1],
        uplink_recovery_hold_s=timers[2],
    )
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(
        root / "source.json",
        {
            "path": str(source),
            "size": source.stat().st_size,
            "sha256": lab._hash(source),
        },
    )
    log = (root / "supervisor.log").open("w")
    process = lab._spawn(
        [*lab._namespace_prefix(), *lab._python("_supervise", str(root))],
        stdout=log,
        stderr=subprocess.STDOUT,
    )

    def read(name: str) -> dict[str, Any]:
        path = root / name
        return json.loads(path.read_text()) if path.exists() else {}

    def wait_for(predicate: Any, timeout: float = 20) -> None:
        deadline = time.monotonic() + timeout
        while not predicate():
            assert process.poll() is None, (root / "supervisor.log").read_text()
            assert time.monotonic() < deadline, read("sender-state.json")
            time.sleep(0.02)

    def request(action: str, **options: Any) -> None:
        token = lab._request(root, action, **options)
        path = root / "control-responses" / f"{token}.json"
        wait_for(path.exists)
        assert json.loads(path.read_text())["success"]

    try:
        wait_for((root / "ready").exists)
        request("uplink-off")
        request("send")
        wait_for(lambda: read("sender-state.json").get("uplink_mode") == "uplink_lost")
        assert read("sender-state.json")["repeated_chunks"] == 0
        wait_for(lambda: (root / "primary-001.json").exists())
        wait_for(lambda: read("sender-state.json").get("repeated_chunks", 0) > 10, timeout=40)
        assert not (root / "sender-001.json").exists()
        request("restore")
        wait_for(lambda: (root / "result-001.json").exists())
        result = read("result-001.json")
        assert result["success"] and not result["timed_out"]
        assert result["sender"]["repeated_chunks"] > 0
        sender_pid = read("network.json")["sender_pid"]
        receiver_pid = read("network.json")["receiver_pid"]
        request("send")
        for profile in ("open_loop_harsh", "leo_harsh", "clean"):
            request("profile", profile=profile)
            expected = profile != "open_loop_harsh"
            wait_for(
                lambda expected=expected: read("receiver-mode.json").get("feedback") is expected
            )
            wait_for(
                lambda expected=expected: read("sender-state.json").get("feedback") is expected
            )
            assert read("link.json")["profile"] == profile
            assert read("network.json")["sender_pid"] == sender_pid
            assert read("network.json")["receiver_pid"] == receiver_pid
        wait_for(lambda: (root / "result-002.json").exists())
        assert read("result-002.json")["success"]
        request("stop")
        process.wait(timeout=10)
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=10)
        log.close()
    _assert_cleaned(root)


@pytest.mark.parametrize("streaming", [True, False])
def test_open_loop_cycle_fills_original_holes_without_verification_pauses(
    rootless_networks: None,
    tmp_path: Path,
    streaming: bool,
) -> None:
    root = tmp_path / "open-loop-cycle"
    root.mkdir()
    (root / "requests").mkdir()
    source = root / "source.bin"
    source.write_bytes(b"startup")
    config = lab.LabConfig(
        str(root),
        str(source),
        str(tmp_path / "monitor.sock"),
        "open_loop_harsh",
        shlex.split("rate 20mbit delay 80ms loss 25%"),
        shlex.split("rate 64kbit"),
        42,
        0,
        1200,
        True,
        0,
        False,
        streaming_repairs=streaming,
    )
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(
        root / "source.json",
        {
            "path": str(source),
            "size": source.stat().st_size,
            "sha256": lab._hash(source),
        },
    )
    # Use two real payloads, including the full nested tree, so multiple passes
    # can be observed quickly without a 256 MiB transfer in the test suite.
    bootstrap = (
        "import sys; from pathlib import Path; from ssync.space_sync import lab, lab_cycle; "
        'lab_cycle.CYCLE_PAYLOADS = ("64kib", "nested"); '
        "raise SystemExit(lab._supervise(lab.LabConfig.load(Path(sys.argv[1]))))"
    )
    log = (root / "supervisor.log").open("w")
    process = lab._spawn(
        [*lab._namespace_prefix(), sys.executable, "-c", bootstrap, str(root)],
        stdout=log,
        stderr=subprocess.STDOUT,
    )

    def read(name: str) -> dict[str, Any]:
        path = root / name
        return json.loads(path.read_text()) if path.exists() else {}

    def wait_for(predicate: Any, timeout: float = 25) -> None:
        deadline = time.monotonic() + timeout
        while not predicate():
            assert process.poll() is None, (root / "supervisor.log").read_text()
            assert time.monotonic() < deadline, read("lab-status.json")
            time.sleep(0.01)

    def request(action: str) -> None:
        token = lab._request(root, action)
        path = root / "control-responses" / f"{token}.json"
        wait_for(path.exists)
        assert json.loads(path.read_text())["success"]

    try:
        wait_for((root / "ready").exists)
        request("cycle-start")
        wait_for(lambda: (root / "sender-001.json").exists())
        first = read("sender-001.json")
        target = root / "received/trial-001/random-64kib.bin"
        time.sleep(0.15)  # Allow the first pass's 80 ms forward propagation.
        assert not target.exists()
        assert not (root / "result-001.json").exists()  # Verification is still waiting.
        wait_for(lambda: (root / "sender-003.json").exists(), timeout=3)
        assert not first["settings"]["enable_feedback"]
        repeated = read("sender-003.json")
        first_file = first.get("files", [first])[0]
        repeated_file = repeated.get("files", [repeated])[0]
        assert first_file["transfer_id_hex"] == repeated_file["transfer_id_hex"]
        nested = root / "received/trial-002/nested-folders"
        wait_for(
            lambda: (
                target.is_file()
                and all(
                    (nested / item["relative_path"]).is_file()
                    for item in read("trial-002-source.json")["files"]
                )
            )
        )
        wait_for(lambda: read("lab-status.json")["cycle"]["passed"] == 2)
        wait_for(lambda: read("lab-status.json")["cycle"]["already_received"] > 0)
        assert read("lab-status.json")["cycle"]["cancelled"] == 0
        # Each pass is judged on what the receiver holds five seconds after it
        # ends, so a pass that left holes may be recorded as failed if the next
        # ones are slow to fill them. That is the only failure allowed here: a
        # payload still incomplete, never a wrong or unexpected file.
        for path in root.glob("result-*.json"):
            result = json.loads(path.read_text())
            if not (result["success"] or result.get("already_received")):
                assert result["received_sha256"] is None, result
                assert not result.get("unexpected_files"), result
                assert all(
                    check["received_sha256"] in (None, check["source_sha256"])
                    for check in result.get("files", [])
                ), result
        request("cycle-stop")
        wait_for(lambda: not read("lab-status.json").get("sender_running"))
        assert lab._hash(target) == first["source"]["sha256"]
        for item in read("trial-002-source.json")["files"]:
            assert lab._hash(nested / item["relative_path"]) == item["sha256"]
        assert {path.name for path in (root / "received").glob("trial-*")} == {
            "trial-001",
            "trial-002",
        }
        sent = [
            json.loads(path.read_text())
            for path in sorted(root.glob("sender-*.json"))
            if path.name != "sender-state.json"
        ]
        assert len(sent) >= 4
        assert all(row["repair_rounds"] == row["repaired_chunks"] == 0 for row in sent)
        if streaming:
            primary = sorted(
                (file["primary_started_s"], file["primary_finished_s"])
                for row in sent
                for file in row["files"]
                if file["total_chunks"] and file["primary_finished_s"] > 0
            )
            gaps = [
                right[0] - left[1] for left, right in zip(primary[:-1], primary[1:], strict=True)
            ]
            assert gaps and max(gaps) < 0.4, gaps
            print(f"Longest primary handoff: {max(gaps):.3f}s across {len(gaps)} boundaries")
        request("stop")
        process.wait(timeout=10)
    finally:
        if process.poll() is None:
            process.terminate()
            process.wait(timeout=10)
        log.close()
    _assert_cleaned(root)


@pytest.mark.parametrize("streaming", [True, False])
@pytest.mark.parametrize("action", ["cancel-transfers", "stop"])
def test_manual_startup_preparation_keeps_controls_responsive_and_cannot_admit_after_cancel(
    rootless_networks: None, tmp_path: Path, streaming: bool, action: str
) -> None:
    root = tmp_path / "startup-preparation"
    root.mkdir()
    (root / "requests").mkdir()
    source = root / "source.bin"
    source.write_bytes(b"payload")
    config = lab.LabConfig(
        str(root),
        str(source),
        str(root / "monitor.sock"),
        "clean",
        ["rate", "10mbit"],
        ["rate", "256kbit"],
        42,
        0,
        1200,
        True,
        30,
        False,
        streaming_repairs=streaming,
    )
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(
        root / "source.json",
        {"path": str(source), "size": source.stat().st_size, "sha256": lab._hash(source)},
    )
    bootstrap = """import sys, time
from pathlib import Path
from ssync.space_sync import lab
root = Path(sys.argv[1])
original = lab.select_payload
calls = 0
def controlled(root_arg, startup, selection, *, stop_requested=None):
    global calls
    if selection != "startup":
        return original(root_arg, startup, selection, stop_requested=stop_requested)
    calls += 1
    if calls == 2:
        raise OSError("controlled preparation failure")
    result = original(root_arg, startup, selection, stop_requested=stop_requested)
    if calls == 1:
        (root / "preparation-entered").touch()
        deadline = time.monotonic() + 12
        while time.monotonic() < deadline:
            if stop_requested is not None and stop_requested():
                (root / "preparation-cancel-observed").touch()
                break
            time.sleep(0.01)
        # Return a valid prepared result after cancellation to exercise the
        # supervisor's admission guard independently of cooperative hashing.
    return result
lab.select_payload = controlled
raise SystemExit(lab._supervise(lab.LabConfig.load(root)))
"""
    with (root / "supervisor.log").open("w") as log:
        process = lab._spawn(
            [*lab._namespace_prefix(), sys.executable, "-c", bootstrap, str(root)],
            stdout=log,
            stderr=subprocess.STDOUT,
        )

        def read(name: str) -> dict[str, Any]:
            path = root / name
            return json.loads(path.read_text()) if path.exists() else {}

        def wait_for(predicate: Any, timeout: float = 3) -> None:
            deadline = time.monotonic() + timeout
            while not predicate():
                assert process.poll() is None and time.monotonic() < deadline, (
                    root / "supervisor.log"
                ).read_text()
                time.sleep(0.01)

        def response(token: str) -> dict[str, Any]:
            name = f"control-responses/{token}.json"
            wait_for(lambda: bool(read(name)))
            return read(name)

        def request(command: str, **options: Any) -> dict[str, Any]:
            return response(lab._request(root, command, **options))

        try:
            wait_for((root / "ready").exists, 12)
            pending_send = lab._request(root, "send")
            wait_for((root / "preparation-entered").exists)
            state = read("lab-status.json")
            assert state["manual_preparing"] and state["preparing_payload"] == "startup"
            assert state["trial"] == 0 and not state["sender_running"]
            assert not read(f"control-responses/{pending_send}.json")
            assert request("configure", direction="down", changes={"rate": "8mbit"})["success"]
            assert not request("send", payload="1kib")["success"]
            assert request("cycle-start")["success"]
            time.sleep(0.15)
            assert not list(root.glob("trial-*-source.json"))
            assert request(action)["success"]
            original_response = response(pending_send)
            assert not original_response["success"] and original_response["cancelled"]
            wait_for((root / "preparation-cancel-observed").exists)
            assert not list(root.glob("trial-*-source.json"))
            if action == "cancel-transfers":
                wait_for(lambda: not read("lab-status.json")["manual_preparing"])
                failed = request("send")
                assert not failed["success"]
                assert "controlled preparation failure" in failed["message"]
                assert request("send")["success"]
                wait_for((root / "result-001.json").exists)
                assert read("result-001.json")["success"]
                assert read("lab-status.json")["trial"] == 1
                assert request("stop")["success"]
            process.wait(timeout=5)
        finally:
            lab._stop(process)
    _assert_cleaned(root)


@pytest.mark.parametrize("streaming", [True, False])
def test_manual_startup_trials_verify_the_current_source_version(
    rootless_networks: None, tmp_path: Path, streaming: bool
) -> None:
    root = tmp_path / "startup-versions"
    root.mkdir()
    (root / "requests").mkdir()
    source = root / "source.bin"
    contents = (b"original bytes", b"modified bytes", b"", b"a longer replacement source")
    source.write_bytes(contents[0])
    config = lab.LabConfig(
        str(root),
        str(source),
        str(root / "monitor.sock"),
        "clean",
        ["rate", "10mbit"],
        ["rate", "256kbit"],
        42,
        0,
        1200,
        True,
        30,
        False,
        streaming_repairs=streaming,
    )
    original = {"path": str(source), "size": source.stat().st_size, "sha256": lab._hash(source)}
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(root / "source.json", original)

    def read(name: str) -> dict[str, Any]:
        path = root / name
        return json.loads(path.read_text()) if path.exists() else {}

    with (root / "supervisor.log").open("w") as log:
        process = lab._spawn(
            [*lab._namespace_prefix(), *lab._python("_supervise", str(root))],
            stdout=log,
            stderr=subprocess.STDOUT,
        )

        def wait_for(predicate: Any) -> None:
            deadline = time.monotonic() + 15
            while not predicate():
                assert process.poll() is None and time.monotonic() < deadline, (
                    root / "supervisor.log"
                ).read_text()
                time.sleep(0.02)

        def request(action: str) -> None:
            token = lab._request(root, action)
            name = f"control-responses/{token}.json"
            wait_for(lambda: bool(read(name)))
            assert read(name)["success"]

        try:
            wait_for((root / "ready").exists)
            for trial, payload in enumerate(contents, 1):
                source.write_bytes(payload)
                expected_hash = lab._hash(source)
                request("send")
                result_path = root / f"result-{trial:03d}.json"
                wait_for(result_path.exists)
                result = read(result_path.name)
                assert result["success"] and result["sender"]["completed"]
                assert result["source_sha256"] == result["received_sha256"] == expected_hash
                assert result["source"]["size"] == len(payload)
                assert (root / f"received/trial-{trial:03d}/source.bin").read_bytes() == payload
                wait_for(
                    lambda: (
                        not read("lab-status.json").get("sender_running")
                        and not read("lab-status.json").get("verifying_trials")
                    )
                )
            assert read("source.json") == original
            request("stop")
            process.wait(timeout=10)
        finally:
            lab._stop(process)
    _assert_cleaned(root)


@pytest.mark.parametrize("streaming", [True, False])
def test_feedback_recovery_credits_retained_cycle_transaction_once(
    rootless_networks: None, tmp_path: Path, streaming: bool
) -> None:
    root = tmp_path / "profile-recovery"
    root.mkdir()
    (root / "requests").mkdir()
    source = root / "source.bin"
    source.write_bytes(b"startup")
    config = lab.LabConfig(
        str(root),
        str(source),
        str(root / "monitor.sock"),
        "open_loop_harsh",
        ["rate", "1mbit"],
        ["rate", "64kbit"],
        42,
        0,
        1200,
        True,
        30,
        False,
        streaming_repairs=streaming,
    )
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(
        root / "source.json",
        {"path": str(source), "size": source.stat().st_size, "sha256": lab._hash(source)},
    )
    bootstrap = (
        "import sys; from pathlib import Path; from ssync.space_sync import lab, lab_cycle; "
        'lab_cycle.CYCLE_PAYLOADS = ("1kib",); '
        "raise SystemExit(lab._supervise(lab.LabConfig.load(Path(sys.argv[1]))))"
    )
    with (root / "supervisor.log").open("w") as log:
        process = lab._spawn(
            [*lab._namespace_prefix(), sys.executable, "-c", bootstrap, str(root)],
            stdout=log,
            stderr=subprocess.STDOUT,
        )

        def read(name: str) -> dict[str, Any]:
            path = root / name
            return json.loads(path.read_text()) if path.exists() else {}

        def wait_for(predicate: Any) -> None:
            deadline = time.monotonic() + 12
            while not predicate():
                assert process.poll() is None and time.monotonic() < deadline, (
                    root / "supervisor.log"
                ).read_text()
                time.sleep(0.01)

        def request(action: str, **options: Any) -> None:
            token = lab._request(root, action, **options)
            response = root / "control-responses" / f"{token}.json"
            wait_for(response.exists)
            assert json.loads(response.read_text())["success"]

        def sources() -> list[dict[str, Any]]:
            return [read(path.name) for path in sorted(root.glob("trial-*-source.json"))]

        try:
            wait_for((root / "ready").exists)
            request("cycle-start")
            wait_for(lambda: read("lab-status.json")["cycle"]["passed"] == 1)
            first = read("trial-001-source.json")
            prefix = first["receiver_prefix"]
            request("profile", profile="clean")
            # Feedback heals the retained transaction once, then stops the
            # bidirectional cycle once confirmed.
            wait_for(
                lambda: (
                    not read("lab-status.json")["cycle"]["enabled"]
                    and read("lab-status.json")["cycle"]["finished"]
                    and not read("lab-status.json")["sender_running"]
                )
            )
            repeated = [
                (number, source)
                for number, source in enumerate(sources(), 1)
                if source.get("receiver_prefix") == prefix
            ]
            assert len(repeated) >= 2
            for number, source_info in repeated:
                assert source_info["transfer_id"] == first["transfer_id"]
                wait_for((root / f"result-{number:03d}.json").exists)
            results = [read(f"result-{number:03d}.json") for number, _ in repeated]
            healed = results[-1]
            assert healed["sender"]["settings"]["enable_feedback"]
            assert healed["already_received"] and not healed["success"]
            assert sum(result["success"] for result in results) == 1
            # A subsequent bidirectional cycle starts a fresh transaction.
            request("cycle-start")
            wait_for(lambda: any("receiver_prefix" not in source for source in sources()))
            wait_for(
                lambda: (
                    not read("lab-status.json")["cycle"]["enabled"]
                    and read("lab-status.json")["cycle"]["finished"]
                )
            )
            request("stop")
            process.wait(timeout=10)
        finally:
            lab._stop(process)
    _assert_cleaned(root)


@pytest.mark.parametrize("streaming", [True, False])
def test_cancel_during_verification_overrides_late_hash_success_and_keeps_lab_ready(
    rootless_networks: None, tmp_path: Path, streaming: bool
) -> None:
    root = tmp_path / "cancel-verification"
    root.mkdir()
    (root / "requests").mkdir()
    source = root / "source.bin"
    source.write_bytes(b"payload")
    config = lab.LabConfig(
        str(root),
        str(source),
        str(root / "monitor.sock"),
        "clean",
        ["rate", "10mbit"],
        ["rate", "256kbit"],
        42,
        0,
        1200,
        True,
        30,
        False,
        streaming_repairs=streaming,
    )
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(
        root / "source.json",
        {"path": str(source), "size": source.stat().st_size, "sha256": lab._hash(source)},
    )
    bootstrap = """import sys, time
from pathlib import Path
from ssync.space_sync import lab
root = Path(sys.argv[1])
original_hash = lab._hash
def controlled_hash(path):
    if "trial-001" in path.parts and "received" in path.parts:
        (root / "hash-entered").touch()
        deadline = time.monotonic() + 10
        while not (root / "release-hash").exists() and time.monotonic() < deadline:
            time.sleep(0.01)
    return original_hash(path)
lab._hash = controlled_hash
raise SystemExit(lab._supervise(lab.LabConfig.load(root)))
"""
    with (root / "supervisor.log").open("w") as log:
        process = lab._spawn(
            [*lab._namespace_prefix(), sys.executable, "-c", bootstrap, str(root)],
            stdout=log,
            stderr=subprocess.STDOUT,
        )

        def read(name: str) -> dict[str, Any]:
            path = root / name
            return json.loads(path.read_text()) if path.exists() else {}

        def wait_for(predicate: Any) -> None:
            deadline = time.monotonic() + 12
            while not predicate():
                assert process.poll() is None and time.monotonic() < deadline, (
                    root / "supervisor.log"
                ).read_text()
                time.sleep(0.01)

        def request(action: str) -> dict[str, Any]:
            token = lab._request(root, action)
            path = root / "control-responses" / f"{token}.json"
            wait_for(path.exists)
            response = read(str(path.relative_to(root)))
            assert response["success"]
            return response

        try:
            wait_for((root / "ready").exists)
            request("send")
            wait_for((root / "hash-entered").exists)
            state = read("lab-status.json")
            assert state["verifying_trials"] == 1 and not state["sender_running"]
            assert "1 active" in request("cancel-transfers")["message"]
            assert not (root / "result-001.json").exists()
            (root / "release-hash").touch()
            wait_for((root / "result-001.json").exists)
            result = read("result-001.json")
            assert result["received_sha256"] == lab._hash(source)
            assert result["cancelled"] and not result["success"]
            wait_for(lambda: read("lab-status.json")["last_cancelled"])
            assert not read("lab-status.json")["cancelling"]
            request("send")
            wait_for((root / "result-002.json").exists)
            assert read("result-002.json")["success"]
            request("stop")
            process.wait(timeout=10)
        finally:
            (root / "release-hash").touch()
            lab._stop(process)
    _assert_cleaned(root)


def test_receiver_clear_during_verification_fails_trial_and_keeps_lab_running(
    rootless_networks: None, tmp_path: Path
) -> None:
    from ssync.space_sync.output_dir import write_clear_request

    root = tmp_path / "clear-verification"
    root.mkdir()
    (root / "requests").mkdir()
    source = root / "source.bin"
    source.write_bytes(b"payload")
    config = lab.LabConfig(
        str(root),
        str(source),
        str(root / "monitor.sock"),
        "clean",
        ["rate", "10mbit"],
        ["rate", "256kbit"],
        42,
        0,
        1200,
        True,
        30,
        False,
    )
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(
        root / "source.json",
        {"path": str(source), "size": source.stat().st_size, "sha256": lab._hash(source)},
    )
    bootstrap = """import sys, time
from pathlib import Path
from ssync.space_sync import lab
root = Path(sys.argv[1])
original_hash = lab._hash
def controlled_hash(path):
    if "trial-001" in path.parts and "received" in path.parts:
        (root / "hash-entered").touch()
        deadline = time.monotonic() + 10
        while not (root / "release-hash").exists() and time.monotonic() < deadline:
            time.sleep(0.01)
    return original_hash(path)
lab._hash = controlled_hash
raise SystemExit(lab._supervise(lab.LabConfig.load(root)))
"""
    with (root / "supervisor.log").open("w") as log:
        process = lab._spawn(
            [*lab._namespace_prefix(), sys.executable, "-c", bootstrap, str(root)],
            stdout=log,
            stderr=subprocess.STDOUT,
        )

        def wait_for(predicate: Any) -> None:
            deadline = time.monotonic() + 12
            while not predicate():
                assert process.poll() is None and time.monotonic() < deadline, (
                    root / "supervisor.log"
                ).read_text()
                time.sleep(0.02)

        def request(action: str) -> None:
            token = lab._request(root, action)
            response = root / "control-responses" / f"{token}.json"
            wait_for(response.exists)
            assert json.loads(response.read_text())["success"]

        try:
            wait_for((root / "ready").exists)
            request("send")
            wait_for((root / "hash-entered").exists)
            target = root / "received/trial-001/source.bin"
            assert target.is_file()
            write_clear_request(root / "received")
            wait_for(lambda: not target.exists())
            (root / "release-hash").touch()
            wait_for((root / "result-001.json").exists)
            result = json.loads((root / "result-001.json").read_text())
            assert not result["success"] and result["error"]
            request("send")
            wait_for((root / "result-002.json").exists)
            assert json.loads((root / "result-002.json").read_text())["success"]
            request("stop")
            process.wait(timeout=10)
        finally:
            (root / "release-hash").touch()
            lab._stop(process)
    _assert_cleaned(root)


@pytest.mark.parametrize(("return_off", "trial_timeout"), [(True, 0), (False, 0), (True, 4)])
def test_cycle_replays_original_transfers_until_uplink_recovers(
    rootless_networks: None, tmp_path: Path, return_off: bool, trial_timeout: float
) -> None:
    root = tmp_path / "cycle-outage"
    root.mkdir()
    (root / "requests").mkdir()
    source = root / "source.bin"
    source.write_bytes(b"startup")
    up = shlex.split("rate 256kbit delay 30ms")
    if not return_off:
        up += ["loss", "100%"]
    config = lab.LabConfig(
        str(root),
        str(source),
        str(tmp_path / "monitor.sock"),
        "clean",
        shlex.split("rate 8mbit delay 30ms loss 25%"),
        up,
        42,
        0,
        1200,
        True,
        trial_timeout,
        False,
        uplink_loss_timeout_s=0.8,
        uplink_repeat_after_s=10 if trial_timeout else 3,
        uplink_recovery_hold_s=0.3,
    )
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(
        root / "source.json",
        {"path": str(source), "size": source.stat().st_size, "sha256": lab._hash(source)},
    )
    bootstrap = (
        "import sys; from pathlib import Path; from ssync.space_sync import lab, lab_cycle; "
        'lab_cycle.CYCLE_PAYLOADS = ("64kib", "1mib"); '
        "raise SystemExit(lab._supervise(lab.LabConfig.load(Path(sys.argv[1]))))"
    )

    def read(name: str) -> dict[str, Any]:
        path = root / name
        return json.loads(path.read_text()) if path.exists() else {}

    with (root / "supervisor.log").open("w") as log:
        process = lab._spawn(
            [*lab._namespace_prefix(), sys.executable, "-c", bootstrap, str(root)],
            stdout=log,
            stderr=subprocess.STDOUT,
        )

        def wait_for(predicate: Any, timeout: float = 15) -> None:
            deadline = time.monotonic() + timeout
            while not predicate():
                assert process.poll() is None, (root / "supervisor.log").read_text()
                assert time.monotonic() < deadline, read("lab-status.json")
                time.sleep(0.02)

        def request(action: str, **options: Any) -> None:
            token = lab._request(root, action, **options)
            path = root / "control-responses" / f"{token}.json"
            wait_for(path.exists)
            assert json.loads(path.read_text())["success"]

        try:
            wait_for((root / "ready").exists)
            if return_off:
                request("uplink-off")
            request("cycle-start")
            wait_for((root / "primary-002.json").exists)
            wait_for(lambda: read("lab-status.json")["cycle"]["outage_replay"])
            if trial_timeout:
                for trial in (1, 2):
                    name = f"result-{trial:03d}.json"
                    wait_for(lambda name=name: bool(read(name)))
                    assert read(name)["timed_out"]
                wait_for(lambda: read("sender-state.json")["live_files"] == 0)
                wait_for(lambda: not read("lab-status.json")["cycle"]["outage_replay"])
                assert read("lab-status.json")["cycle"]["waiting_for_uplink"]
                assert not (root / "trial-003-source.json").exists()
                request("restore")
                wait_for((root / "trial-003-source.json").exists)
                wait_for(lambda: not read("lab-status.json")["cycle"]["waiting_for_uplink"])
                request("stop")
                process.wait(timeout=10)
                _assert_cleaned(root)
                return
            assert read("sender-state.json")["repeated_chunks"] == 0
            target = root / "received/trial-001/random-64kib.bin"
            assert not target.exists()
            wait_for(lambda: read("sender-state.json")["repeated_chunks"] > 0)
            # Replay alone fills the file: one pass per file every 3 s at 25%
            # loss takes several passes, which can exceed 15 s on a busy host.
            wait_for(target.is_file, timeout=30)
            assert lab._hash(target) == read("trial-001-source.json")["sha256"]
            # The first pass recovered by replay while the sender still
            # awaited confirmation on the original transactions.
            assert not (root / "trial-003-source.json").exists()
            assert not (root / "sender-001.json").exists()

            if return_off:
                request("restore")
            else:
                request("configure", direction="up", changes={"loss": "0%"})
            wait_for((root / "result-001.json").exists)
            wait_for((root / "result-002.json").exists)
            first = read("result-001.json")
            assert first["success"] and first["sender"]["repeated_chunks"] > 0
            # Once Pass 1 is confirmed down on the bidirectional link, the cycle
            # stops automatically without starting a second pass.
            wait_for(
                lambda: (
                    not read("lab-status.json")["cycle"]["enabled"]
                    and read("lab-status.json")["cycle"]["finished"]
                    and not read("lab-status.json")["sender_running"]
                )
            )
            assert not (root / "trial-003-source.json").exists()
            assert not read("lab-status.json")["cycle"]["outage_replay"]
            request("stop")
            process.wait(timeout=10)
        finally:
            if process.poll() is None:
                process.terminate()
                process.wait(timeout=10)
    _assert_cleaned(root)


def test_node_mode_dashboard_lists_spacecraft_files_and_gets_one_now(
    rootless_networks: None, tmp_path: Path
) -> None:
    """Over the impaired link, the ground lists the spacecraft and F9 fetches a file."""
    from textual.widgets import DataTable

    from ssync.space_sync.lab_app import LabApp

    root = tmp_path / "nodes"
    (root / "requests").mkdir(parents=True)
    (root / "payloads" / "logs").mkdir(parents=True)
    wanted = root / "payloads" / "logs" / "pass-7.bin"
    wanted.write_bytes(os.urandom(150_000))
    source = root / "payload.bin"
    source.write_bytes(b"s" * 1000)
    config = lab.LabConfig(
        str(root),
        str(source),
        str(tmp_path / "monitor.sock"),
        "leo_nominal",
        shlex.split(lab.PROFILES["leo_nominal"][0]),
        shlex.split(lab.PROFILES["leo_nominal"][1]),
        42,
        0,
        1200,
        True,
        30,
        False,
    )
    assert config.node_mode
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    lab._write_json(root / "source.json", {"sha256": lab._hash(source)})
    process = lab._spawn(
        [*lab._namespace_prefix(), *lab._python("_supervise", str(root))],
        stdout=subprocess.DEVNULL,
        stderr=subprocess.DEVNULL,
    )

    async def exercise() -> None:
        from collections.abc import Callable

        deadline = time.monotonic() + 15
        while not (root / "ready").exists():
            assert process.poll() is None
            assert time.monotonic() < deadline
            await asyncio.sleep(0.05)
        app = LabApp(config)
        async with app.run_test(size=(180, 55)) as pilot:

            async def wait_for(predicate: Callable[[], bool], timeout: float = 30) -> None:
                deadline = time.monotonic() + timeout
                while not predicate():
                    assert process.poll() is None
                    assert time.monotonic() < deadline
                    await pilot.pause(0.05)

            table = app.query_one("#peer-files", DataTable)
            await wait_for(lambda: bool(app._spacecraft_files))
            assert "two-way" in str(table.border_subtitle)
            paths = [entry["path"] for entry in app._spacecraft_files]
            assert "logs/pass-7.bin" in paths
            table.move_cursor(row=paths.index("logs/pass-7.bin"))
            await pilot.press("f9")
            fetched = root / "received" / "requested" / "logs" / "pass-7.bin"
            await wait_for(fetched.exists)
            assert fetched.read_bytes() == wanted.read_bytes()
            await wait_for(lambda: not app._ground_pending)
            await pilot.press("f10")
            await wait_for(lambda: not app._ground_pending)
            assert "refreshed" in str(app.query_one("#control-feedback").render())
            await pilot.press("f12")
            await wait_for(lambda: (root / "stopped.json").exists())

    try:
        asyncio.run(exercise())
        process.wait(timeout=15)
    finally:
        lab._stop(process)
    _assert_cleaned(root)


def test_the_largest_chunk_follows_the_link_mtu() -> None:
    from ssync.space_sync.lab import MAX_CHUNK_SIZE, max_chunk_size

    # IP and UDP headers, then ssync's own, leave this much for file bytes.
    assert max_chunk_size(1500) == MAX_CHUNK_SIZE == 1440
    assert max_chunk_size(9000) == 8940
    assert max_chunk_size(65535) == 65475  # also the most one datagram carries
