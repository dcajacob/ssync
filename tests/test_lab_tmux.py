from __future__ import annotations

import fcntl
import json
import os
import pty
import select
import shutil
import struct
import subprocess
import sys
import termios
import time
from collections.abc import Callable
from pathlib import Path

import pytest

from ssync.space_sync import lab
from ssync.space_sync.lab_tmux import TmuxLab


def test_tmux_views_are_visible_interactive_and_isolated(tmp_path: Path) -> None:
    binary = shutil.which("tmux")
    if binary is None:
        pytest.skip("tmux is not installed")
    root = tmp_path / "lab with spaces"
    root.mkdir()
    (root / "received").mkdir()
    (root / "requests").mkdir()
    config = lab.LabConfig(
        str(root),
        str(root / "source.bin"),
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
    lab._write_json(root / "config.json", lab.dataclasses.asdict(config))
    session = TmuxLab(binary, tmp_path / "lab.sock")
    sentinel = TmuxLab(binary, tmp_path / "other.sock")
    sentinel.run(
        "new-session", "-d", "-s", "unrelated", sys.executable, "-c", "import time; time.sleep(60)"
    )
    master, slave = pty.openpty()
    fcntl.ioctl(slave, termios.TIOCSWINSZ, struct.pack("HHHH", 45, 150, 0, 0))
    client: subprocess.Popen[bytes] | None = None

    def wait_for(predicate: Callable[[], bool]) -> None:
        deadline = time.monotonic() + 10
        while not predicate():
            if select.select([master], [], [], 0.05)[0]:
                os.read(master, 65536)
            assert time.monotonic() < deadline

    try:
        session.start(
            {
                role: lab._python("_panel", role, str(root))
                for role in ("monitor", "sender", "receiver", "link")
            },
            lab._python("_request", str(root), "stop"),
        )
        wait_for(lambda: all((root / f"panel-{role}.ready").exists() for role in session.panes))
        client = subprocess.Popen(
            session.attach_command(),
            stdin=slave,
            stdout=slave,
            stderr=slave,
            env={**session.client_environment(), "TERM": "xterm-256color"},
        )
        wait_for(session.attached)
        panes = session.run(
            "list-panes", "-F", "#{pane_id}|#{pane_width}|#{pane_height}"
        ).splitlines()
        assert len(panes) == 4
        assert all(int(line.split("|")[1]) > 0 and int(line.split("|")[2]) > 0 for line in panes)
        assert "SSYNC SENDER" in session.run("capture-pane", "-p", "-t", session.panes["sender"])
        assert "SSYNC RECEIVER" in session.run(
            "capture-pane", "-p", "-t", session.panes["receiver"]
        )
        assert "SSYNC LINK" in session.run("capture-pane", "-p", "-t", session.panes["link"])
        wait_for(lambda: (root / "monitor.json").exists())
        assert json.loads((root / "monitor.json").read_text())["ipc_bound"]
        session.run("send-keys", "-t", session.panes["sender"], "Enter")
        wait_for(
            lambda: any(
                json.loads(p.read_text())["action"] == "send"
                for p in (root / "requests").glob("*.json")
            )
        )
        session.run("send-keys", "-K", "F4")
        wait_for(
            lambda: session.run("display-message", "-p", "#{pane_id}") == session.panes["link"]
        )
        session.run("send-keys", "-t", session.panes["link"], "u", "Enter")
        wait_for(
            lambda: any(
                json.loads(p.read_text())["action"] == "uplink-off"
                for p in (root / "requests").glob("*.json")
            )
        )
        session.run("send-keys", "-t", session.panes["link"], "e", "Enter")
        wait_for(
            lambda: (
                "LIVE LINK EDITOR" in session.run("capture-pane", "-p", "-t", session.panes["link"])
            )
        )
        session.run(
            "send-keys", "-l", "-t", session.panes["link"], "down rate 2mbit delay 100ms loss 2%"
        )
        session.run("send-keys", "-t", session.panes["link"], "Enter")

        def configured() -> list[Path]:
            return [
                p
                for p in (root / "requests").glob("*.json")
                if json.loads(p.read_text())["action"] == "configure"
            ]

        wait_for(lambda: bool(configured()))
        request = configured()[0]
        data = json.loads(request.read_text())
        assert data["direction"] == "down"
        assert data["changes"] == {"rate": "2mbit", "delay": "100ms", "loss": "2%"}
        (root / "control-responses").mkdir()
        lab._write_json(
            root / "control-responses" / request.name,
            {"success": True, "message": "Applied down: rate 2mbit"},
        )
        wait_for(
            lambda: "Applied down" in session.run("capture-pane", "-p", "-t", session.panes["link"])
        )
        session.run("send-keys", "-t", session.panes["link"], "back", "Enter")
        session.run("send-keys", "-K", "F5")
        wait_for(lambda: session.run("display-message", "-p", "#{window_zoomed_flag}") == "1")
        session.run("send-keys", "-K", "F12")
        wait_for(
            lambda: any(
                json.loads(p.read_text())["action"] == "stop"
                for p in (root / "requests").glob("*.json")
            )
        )
        session.stop()
        assert sentinel.run("has-session", "-t", "unrelated") == ""
    finally:
        session.stop()
        sentinel.stop()
        os.close(master)
        os.close(slave)
        if client is not None:
            lab._stop(client)
