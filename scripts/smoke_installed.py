"""Verify an installed ssync: two nodes exchange files, and a bad start fails.

Run with the Python interpreter of a fresh space or ground installation.
No source-path injection: subprocesses run from a temporary directory.
"""

from __future__ import annotations

import os
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as reserved:
        reserved.bind(("127.0.0.1", 0))
        return int(reserved.getsockname()[1])


def wait_for(path: Path, what: str, timeout: float = 30) -> None:
    deadline = time.monotonic() + timeout
    while not path.exists():
        assert time.monotonic() < deadline, f"timed out waiting for {what}"
        time.sleep(0.05)


def main() -> None:
    binary = Path(sys.executable).parent
    ssync, ssyncd = str(binary / "ssync"), str(binary / "ssyncd")
    with tempfile.TemporaryDirectory(prefix="ssync-smoke-") as directory:
        root = Path(directory)
        craft, ground = root / "craft", root / "ground"
        ports = {"craft": free_port(), "ground": free_port()}
        payload = os.urandom(200_000)
        (craft / "outbox" / "archive").mkdir(parents=True)
        (craft / "outbox" / "pass.bin").write_bytes(payload)
        (craft / "outbox" / "archive" / "stored.bin").write_bytes(b"stored")

        def node(name: str, peer: str) -> subprocess.Popen[str]:
            return subprocess.Popen(
                [
                    ssyncd,
                    "--peer",
                    f"127.0.0.1:{ports[peer]}",
                    "--bind-host",
                    "127.0.0.1",
                    "--bind-port",
                    str(ports[name]),
                    "--root",
                    str(root / name),
                    "--control-socket",
                    str(root / f"{name}.sock"),
                ],
                cwd=root,
                stdout=subprocess.PIPE,
                stderr=subprocess.STDOUT,
                text=True,
            )

        def client(*argv: str) -> subprocess.CompletedProcess[str]:
            return subprocess.run(
                [ssync, *argv, "--control-socket", str(root / "ground.sock")],
                cwd=root,
                capture_output=True,
                text=True,
                timeout=60,
            )

        nodes = [node("craft", "ground"), node("ground", "craft")]
        try:
            # Both nodes start silent: nothing moves until a pass is opened.
            wait_for(root / "ground.sock", "the ground node")
            time.sleep(3)
            assert not (ground / "inbox" / "pass.bin").exists(), "a waiting node transmitted"
            opened = client("pass", "start")
            assert opened.returncode == 0 and "pass open" in opened.stdout, opened
            # The craft hears the call and its outbox flows, with nothing asked of it.
            wait_for(ground / "inbox" / "pass.bin", "the outbox file")
            assert (ground / "inbox" / "pass.bin").read_bytes() == payload
            # The peer's outbox can be browsed and fetched from.
            listed = client("-r", ":")
            assert listed.returncode == 0 and "archive/stored.bin" in listed.stdout, listed
            got = client(":archive/stored.bin", str(root / "copy.bin"))
            assert got.returncode == 0, got
            assert (root / "copy.bin").read_bytes() == b"stored"
            (root / "up.bin").write_bytes(b"uplink")
            assert client(str(root / "up.bin"), ":cmds/").returncode == 0
            wait_for(craft / "inbox" / "cmds" / "up.bin", "the pushed file")
            status = client("-c", "status")
            assert status.returncode == 0 and "two-way" in status.stdout, status
        finally:
            for process in nodes:
                process.terminate()
            for process in nodes:
                process.communicate(timeout=15)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as occupied:
            occupied.bind(("127.0.0.1", 0))
            failed = subprocess.run(
                [
                    ssyncd,
                    "--peer",
                    "127.0.0.1:9",
                    "--bind-host",
                    "127.0.0.1",
                    "--bind-port",
                    str(occupied.getsockname()[1]),
                    "--root",
                    str(root / "busy"),
                    "--control-socket",
                    str(root / "busy.sock"),
                ],
                cwd=root,
                capture_output=True,
                text=True,
                timeout=15,
            )
            assert failed.returncode == 1, failed
        assert client(":").returncode == 1  # no node any more
        print("Installed ssync: pass, outbox, list, get, push and startup failure verified")


if __name__ == "__main__":
    main()
