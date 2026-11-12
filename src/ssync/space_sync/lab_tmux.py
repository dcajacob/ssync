"""One private tmux server per local lab; existing user sessions are untouched."""

from __future__ import annotations

import json
import os
import shlex
import subprocess
from pathlib import Path


class TmuxLab:
    def __init__(self, binary: str, socket: Path) -> None:
        self.binary = binary
        self.socket = socket
        self.panes: dict[str, str] = {}

    def command(self, *args: str) -> list[str]:
        return [self.binary, "-S", str(self.socket), "-f", "/dev/null", *args]

    def run(self, *args: str) -> str:
        result = subprocess.run(self.command(*args), capture_output=True, text=True, timeout=10)
        if result.returncode:
            raise RuntimeError(f"tmux {' '.join(args[:2])}: {result.stderr.strip()}")
        return result.stdout.strip()

    def start(
        self,
        commands: dict[str, list[str]],
        stop_command: list[str],
        width: int = 180,
        height: int = 50,
    ) -> None:
        try:
            self.panes["monitor"] = self.run(
                "new-session",
                "-d",
                "-s",
                "ssync",
                "-n",
                "Lab",
                "-x",
                str(width),
                "-y",
                str(height),
                "-P",
                "-F",
                "#{pane_id}",
                *commands["monitor"],
            )
            self.panes["sender"] = self.run(
                "split-window",
                "-d",
                "-h",
                "-l",
                "40%",
                "-t",
                self.panes["monitor"],
                "-P",
                "-F",
                "#{pane_id}",
                *commands["sender"],
            )
            self.panes["receiver"] = self.run(
                "split-window",
                "-d",
                "-v",
                "-l",
                "67%",
                "-t",
                self.panes["sender"],
                "-P",
                "-F",
                "#{pane_id}",
                *commands["receiver"],
            )
            self.panes["link"] = self.run(
                "split-window",
                "-d",
                "-v",
                "-l",
                "50%",
                "-t",
                self.panes["receiver"],
                "-P",
                "-F",
                "#{pane_id}",
                *commands["link"],
            )
            for option, value in (
                ("mouse", "on"),
                ("pane-border-status", "top"),
                ("pane-border-format", " #{pane_title} "),
                ("pane-active-border-style", "fg=cyan"),
                ("status-left", " SSYNC "),
                ("status-left-length", "10"),
                ("status-right", "F1 Send | F2 Recv | F3 Monitor | F4 Link | F5 Zoom | F12 Quit "),
                ("status-right-length", "85"),
            ):
                self.run("set-option", "-g", option, value)
            for key, role in (
                ("F1", "sender"),
                ("F2", "receiver"),
                ("F3", "monitor"),
                ("F4", "link"),
            ):
                self.run("select-pane", "-t", self.panes[role], "-T", role.title())
                self.run("bind-key", "-n", key, "select-pane", "-t", self.panes[role])
            self.run("bind-key", "-n", "F5", "resize-pane", "-Z")
            self.run("bind-key", "-n", "F12", "run-shell", shlex.join(stop_command))
            self.run("select-pane", "-t", self.panes["sender"])
        except BaseException:
            self.stop()
            raise

    def attach_command(self) -> list[str]:
        return self.command("attach-session", "-t", "ssync")

    def attached(self) -> bool:
        result = subprocess.run(
            self.command("list-clients", "-t", "ssync", "-F", "#{client_pid}"),
            capture_output=True,
            text=True,
            timeout=5,
        )
        return result.returncode == 0 and bool(result.stdout.strip())

    def save(self, root: Path) -> None:
        (root / "tmux.json").write_text(
            json.dumps(
                {
                    "socket": str(self.socket),
                    "session": "ssync",
                    "panes": self.panes,
                },
                indent=2,
            )
            + "\n"
        )

    def stop(self) -> None:
        if self.socket.exists():
            subprocess.run(self.command("kill-server"), capture_output=True, timeout=5)

    @staticmethod
    def client_environment() -> dict[str, str]:
        environment = dict(os.environ)
        # A private lab server is safe to attach even from an existing tmux session.
        environment.pop("TMUX", None)
        environment.pop("TMUX_PANE", None)
        return environment
