"""`ssync bench`: how fast this machine hashes and moves packets.

Meant to be run on the target hardware (a flight computer, a ground server) to
see which limit comes first: the checksum, the receiver's per-packet work, or
the whole path through the kernel. Every figure is one process on one core
unless stated; it is a guide for choosing settings, not a link test.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import socket
import tempfile
import time
import uuid
from pathlib import Path
from typing import Any

from .checksums import CHECKSUM_NAMES, new_hasher
from .manifest import TransferManifest
from .types import ChecksumType, ReceiverConfig, SenderConfig

_HASH_BUFFER = 16 * 1024 * 1024
# The receive measurement writes real files; it starts over on a fresh one
# rather than let a fast machine fill a small or RAM-backed temp directory.
_RECEIVE_SCRATCH_BYTES = 256 * 1024 * 1024


def add_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=1200,
        help="DATA payload size to measure with; use your link's (e.g. 8940 for jumbo frames)",
    )
    parser.add_argument("--seconds", type=float, default=2.0, help="Time spent on each measurement")
    parser.add_argument(
        "--loopback-mb",
        type=int,
        default=64,
        help="File size for the loopback transfer; 0 skips it",
    )
    parser.add_argument(
        "--scratch-dir",
        type=Path,
        help=(
            "Where temporary files go (default: the system temp directory); at most "
            "about 256 MB, plus twice --loopback-mb"
        ),
    )
    parser.add_argument("--json", dest="json_output", action="store_true")


def hash_rates(seconds: float) -> dict[str, float]:
    """Bytes per second for each checksum type, hashing from memory."""
    buffer = os.urandom(_HASH_BUFFER)
    rates: dict[str, float] = {}
    for name, kind in CHECKSUM_NAMES.items():
        if kind == ChecksumType.NONE:
            continue
        hasher = new_hasher(kind)
        hashed, started = 0, time.perf_counter()
        while time.perf_counter() - started < seconds:
            hasher.update(buffer)
            hashed += len(buffer)
        rates[name] = hashed / (time.perf_counter() - started)
    return rates


def receive_rate(
    chunk_size: int,
    seconds: float,
    scratch_dir: Path | None = None,
    scratch_bytes: int = _RECEIVE_SCRATCH_BYTES,
) -> float:
    """DATA packets per second through the receiver's own work, without a socket.

    Writes at most ``scratch_bytes`` at a time: when a file reaches that size the
    measurement carries on with a fresh one, and only time spent accepting DATA
    is counted.
    """
    from .receiver import SpaceSyncReceiver

    # One chunk is never sent, so a file is never complete and never verified.
    per_file = max(1, scratch_bytes // chunk_size)
    total = per_file + 1
    payload = os.urandom(chunk_size)
    peer = ("127.0.0.1", 9)
    accepted, busy = 0, 0.0
    previous_disable = logging.root.manager.disable
    logging.disable(logging.WARNING)
    try:
        while busy < seconds:
            with tempfile.TemporaryDirectory(
                prefix="ssync-bench-", dir=scratch_dir
            ) as scratch, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
                receiver = SpaceSyncReceiver(
                    "127.0.0.1",
                    0,
                    ReceiverConfig(Path(scratch), max_file_size_bytes=total * chunk_size),
                )
                try:
                    manifest = TransferManifest(
                        uuid.uuid4().bytes,
                        "bench.bin",
                        total * chunk_size,
                        chunk_size,
                        total,
                        b"\0" * 32,
                    )
                    receiver._prepare_transfer(sock, manifest, peer)
                    index, started = 0, time.perf_counter()
                    while index < per_file and busy + time.perf_counter() - started < seconds:
                        receiver._accept_data(sock, manifest.transfer_id, index, payload, peer)
                        index += 1
                    busy += time.perf_counter() - started
                    accepted += index
                finally:
                    receiver.stop()
        return accepted / busy
    finally:
        logging.disable(previous_disable)


def loopback_rate(
    chunk_size: int, size_mb: int, scratch_dir: Path | None = None
) -> dict[str, float]:
    """One verified transfer between two nodes over loopback, with feedback."""
    from .endpoint import Endpoint
    from .sender import SpaceSyncSender

    previous_disable = logging.root.manager.disable
    logging.disable(logging.WARNING)
    try:
        with tempfile.TemporaryDirectory(prefix="ssync-bench-", dir=scratch_dir) as scratch:
            root = Path(scratch)
            source = root / "source.bin"
            with source.open("wb") as stream:
                for _ in range(size_mb):
                    stream.write(os.urandom(1024 * 1024))
            sender = SpaceSyncSender(
                SenderConfig(
                    chunk_size=chunk_size, enable_feedback=True, auto_feedback_discovery=False
                )
            )
            with Endpoint("127.0.0.1", 0, sender=sender) as near:
                with Endpoint(
                    "127.0.0.1",
                    0,
                    sender=SpaceSyncSender(),
                    receiver_config=ReceiverConfig(
                        root / "received", enable_feedback=True, max_file_size_bytes=size_mb << 21
                    ),
                ) as far:
                    with near.open_session("127.0.0.1", far.bind_port) as session:
                        started = time.perf_counter()
                        result = session.submit(source).wait(max(60.0, size_mb * 2.0))
                        elapsed = time.perf_counter() - started
            if result.outcome != "verified_complete":
                raise RuntimeError(f"loopback transfer ended {result.outcome}")
            return {
                "seconds": elapsed,
                "bytes_per_second": size_mb * 1024 * 1024 / elapsed,
                "repaired_chunks": float(result.repaired_chunks),
            }
    finally:
        logging.disable(previous_disable)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ssync bench", description=__doc__)
    add_arguments(parser)
    args = parser.parse_args(argv)
    if not 1 <= args.chunk_size <= 65475 or args.seconds <= 0 or args.loopback_mb < 0:
        parser.error("need 1 <= --chunk-size <= 65475, --seconds > 0, --loopback-mb >= 0")
    if args.scratch_dir is not None and not args.scratch_dir.is_dir():
        parser.error(f"--scratch-dir {args.scratch_dir} is not a directory")
    report: dict[str, Any] = {
        "cpu_count": os.cpu_count(),
        "chunk_size": args.chunk_size,
        "hash_bytes_per_second": hash_rates(args.seconds),
    }
    packets = receive_rate(args.chunk_size, args.seconds, args.scratch_dir)
    report["receive_packets_per_second"] = packets
    report["receive_bytes_per_second"] = packets * args.chunk_size
    if args.loopback_mb:
        report["loopback"] = loopback_rate(args.chunk_size, args.loopback_mb, args.scratch_dir)
    if args.json_output:
        print(json.dumps(report))
        return 0

    def rate(bytes_per_second: float) -> str:
        return f"{bytes_per_second / 1e6:9.1f} MB/s  {bytes_per_second * 8 / 1e9:6.2f} Gbit/s"

    print(f"CPUs: {report['cpu_count']}   chunk size: {args.chunk_size} bytes")
    for name, value in report["hash_bytes_per_second"].items():
        print(f"hash {name:<8}          {rate(value)}   (one core, from memory)")
    print(
        f"receiver DATA work     {rate(report['receive_bytes_per_second'])}"
        f"   ({packets:,.0f} packets/s, no socket)"
    )
    if args.loopback_mb:
        loop = report["loopback"]
        print(
            f"loopback transfer      {rate(loop['bytes_per_second'])}"
            f"   ({args.loopback_mb} MB verified in {loop['seconds']:.2f} s)"
        )
    return 0
