"""Verify the installed CLI, including loss repair and startup failure.

Run with the Python interpreter of a fresh space or ground installation.
No source-path injection: subprocesses run from a temporary directory.
"""

from __future__ import annotations

import hashlib
import json
import socket
import subprocess
import sys
import tempfile
import time
from pathlib import Path


def main() -> None:
    binary = Path(sys.executable).parent
    with tempfile.TemporaryDirectory(prefix="ssync-smoke-") as directory:
        root = Path(directory)
        source = root / "source.bin"
        source.write_bytes(b"installed-wheel-check" * 8192)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as reserved:
            reserved.bind(("127.0.0.1", 0))
            port = reserved.getsockname()[1]
        receiver = subprocess.Popen(
            [
                str(binary / "ssyncd"),
                "--bind-port",
                str(port),
                "--root-dir",
                str(root / "rx"),
            ],
            cwd=root,
            stdout=subprocess.PIPE,
            stderr=subprocess.PIPE,
            text=True,
        )
        try:
            time.sleep(0.4)
            sent = subprocess.run(
                [
                    str(binary / "ssync"),
                    "send",
                    str(source),
                    "--dest-port",
                    str(port),
                    "--feedback",
                    "--chunk-size",
                    "1200",
                    "--inter-packet-delay-s",
                    ".002",
                    "--drop-every-nth-data",
                    "5",
                    "--json",
                ],
                cwd=root,
                capture_output=True,
                text=True,
                timeout=30,
                check=True,
            )
            status = json.loads(sent.stdout)
            assert status["completed"] and status["outcome"] == "verified_complete"
            assert status["repaired"] > 0
            assert (
                hashlib.sha256(source.read_bytes()).digest()
                == hashlib.sha256((root / "rx" / source.name).read_bytes()).digest()
            )
        finally:
            receiver.terminate()
            receiver.communicate(timeout=10)
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as occupied:
            occupied.bind(("127.0.0.1", 0))
            failed = subprocess.run(
                [
                    str(binary / "ssyncd"),
                    "--bind-port",
                    str(occupied.getsockname()[1]),
                    "--root-dir",
                    str(root / "busy"),
                ],
                cwd=root,
                capture_output=True,
                text=True,
                timeout=5,
            )
            assert failed.returncode != 0 and "listening" not in failed.stdout
        print("Installed CLI: verified loss repair and correct startup failure")


if __name__ == "__main__":
    main()
