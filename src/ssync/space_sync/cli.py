from __future__ import annotations

import argparse
import collections
import dataclasses
import fnmatch
import glob
import inspect
import json
import logging
import os
import signal
import socket
import sys
import threading
import time
from collections.abc import Callable, Sequence
from hashlib import sha256
from pathlib import Path, PurePosixPath
from typing import Any

from .checksums import checksum_type_named
from .config_file import detect_cli_command, load_cli_config_defaults
from .receiver import SpaceSyncReceiver
from .sender import SpaceSyncSender
from .types import DEFAULT_CHUNK_SIZE, ReceiverConfig, RemoteFileInfo, SenderConfig, SendResult

_REVISIT_WORKER_POLL_INTERVAL_S = 0.05
_DEFAULT_OPEN_LOOP_MAX_ROUNDS = 10


class _OverrideAppendAction(argparse.Action):
    def __call__(
        self,
        parser: argparse.ArgumentParser,
        namespace: argparse.Namespace,
        values: str | Sequence[Any] | None,
        option_string: str | None = None,
    ) -> None:
        marker = f"_{self.dest}_explicit"
        if not getattr(namespace, marker, False):
            setattr(namespace, self.dest, [])
            setattr(namespace, marker, True)
        items = getattr(namespace, self.dest)
        if isinstance(values, list):
            items.extend(values)
        else:
            items.append(values)


def _make_default_getter(
    config_defaults: dict[str, Any] | None,
) -> Callable[[str, Any], Any]:
    data = config_defaults if config_defaults is not None else {}

    def g(name: str, builtin: Any) -> Any:
        if name in data:
            return data[name]
        return builtin

    return g


def _add_cli_argument(
    parser: argparse.ArgumentParser,
    *name_or_flags: str,
    hidden: bool = False,
    **kwargs: Any,
) -> None:
    if hidden:
        kwargs.setdefault("help", argparse.SUPPRESS)
    parser.add_argument(*name_or_flags, **kwargs)


def _default_log_level() -> str:
    return os.getenv("SSYNC_LOG_LEVEL", "WARNING")


def _default_monitor_ipc_socket_for_dir(base_dir: Path) -> Path:
    return base_dir / ".ssync-monitor.sock"


def _add_log_level_arg(parser: argparse.ArgumentParser, g: Callable[[str, Any], Any]) -> None:
    parser.add_argument(
        "--log-level",
        default=g("log_level", _default_log_level()),
        choices=["CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"],
        help="Runtime logging level (or set SSYNC_LOG_LEVEL)",
    )


def _configure_logging(level_name: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level_name.upper(), logging.WARNING),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def _build_parser(config_defaults: dict[str, Any] | None = None) -> argparse.ArgumentParser:
    g = _make_default_getter(config_defaults)
    parser = argparse.ArgumentParser(description="Space Sync UDP file transport prototype")
    subparsers = parser.add_subparsers(dest="command", required=True)

    from .lab import add_arguments as add_lab_arguments

    add_lab_arguments(subparsers.add_parser("lab", help="Open a local tc/netem test lab"))
    subparsers.add_parser(
        "node", help="Run the always-on node, or talk to one (ssync node --help)", add_help=False
    )
    from .bench import add_arguments as add_bench_arguments

    add_bench_arguments(
        subparsers.add_parser("bench", help="Measure hashing and packet speed on this machine")
    )

    recv = subparsers.add_parser("receive", help="Run a Space Sync receiver")
    _add_receiver_limits(recv, g)
    recv.add_argument("--bind-host", default=g("bind_host", "127.0.0.1"))
    recv.add_argument("--bind-port", type=int, default=g("bind_port", 9000))
    recv.add_argument("--output-dir", type=Path, default=g("output_dir", Path("./received")))
    _add_cli_argument(
        recv,
        "--monitor-ipc-socket",
        type=Path,
        default=g("monitor_ipc_socket", None),
        hidden=True,
    )
    recv.add_argument(
        "--feedback",
        action="store_true",
        default=g("feedback", False),
        help="Enable repair feedback",
    )
    _add_cli_argument(
        recv,
        "--keep-part-files-on-complete",
        action="store_true",
        default=g("keep_part_files_on_complete", False),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--status-repeat",
        type=int,
        default=g("status_repeat", 3),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--periodic-repair-request-s",
        type=float,
        default=g("periodic_repair_request_s", 0.5),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--periodic-repair-min-seen-chunks",
        type=int,
        default=g("periodic_repair_min_seen_chunks", 32),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--max-repair-chunks-per-request",
        type=int,
        default=g("max_repair_chunks_per_request", 256),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--repair-pipeline-batches",
        type=int,
        default=g("repair_pipeline_batches", 8),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--adaptive-repair-window",
        action=argparse.BooleanOptionalAction,
        default=g("adaptive_repair_window", True),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--adaptive-repair-timeout",
        action=argparse.BooleanOptionalAction,
        default=g("adaptive_repair_timeout", True),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--repair-pipeline-max-batches",
        type=int,
        default=g("repair_pipeline_max_batches", 64),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--adaptive-leading-hole-boost",
        action=argparse.BooleanOptionalAction,
        default=g("adaptive_leading_hole_boost", True),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--leading-hole-start-threshold-chunks",
        type=int,
        default=g("leading_hole_start_threshold_chunks", 512),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--leading-hole-min-span-chunks",
        type=int,
        default=g("leading_hole_min_span_chunks", 2048),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--leading-hole-boost-multiplier",
        type=int,
        default=g("leading_hole_boost_multiplier", 4),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--leading-hole-max-repair-chunks-per-request",
        type=int,
        default=g("leading_hole_max_repair_chunks_per_request", 2048),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--repair-request-cooldown-s",
        type=float,
        default=g("repair_request_cooldown_s", 0.2),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--repair-request-inflight-timeout-s",
        type=float,
        default=g("repair_request_inflight_timeout_s", 1.5),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--transfer-inactivity-timeout-s",
        type=float,
        default=g("transfer_inactivity_timeout_s", 10.0),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--socket-rcvbuf-bytes",
        type=int,
        default=g("socket_rcvbuf_bytes", 8 * 1024 * 1024),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--journal-flush-interval-s",
        type=float,
        default=g("journal_flush_interval_s", 0.5),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--beacon-interval-s",
        type=float,
        default=g("beacon_interval_s", 1.0),
        hidden=True,
    )
    recv.add_argument(
        "--forward-stream-quiet-s",
        type=float,
        default=g("forward_stream_quiet_s", 0.5),
        help="Seconds of DATA silence before state advertisements during forward streaming",
    )
    _add_cli_argument(
        recv,
        "--pre-metadata-max-pending-bytes",
        type=int,
        default=g("pre_metadata_max_pending_bytes", 8 * 1024 * 1024),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--pre-metadata-max-pending-bytes-per-transfer",
        type=int,
        default=g("pre_metadata_max_pending_bytes_per_transfer", 512 * 1024),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--pre-metadata-max-pending-transfers",
        type=int,
        default=g("pre_metadata_max_pending_transfers", 128),
        hidden=True,
    )
    _add_cli_argument(
        recv,
        "--pre-metadata-ttl-s",
        type=float,
        default=g("pre_metadata_ttl_s", 30.0),
        hidden=True,
    )
    _add_log_level_arg(recv, g)

    server = subparsers.add_parser(
        "server",
        help="Run a destination server for rsync-like ssync sync operations",
    )
    _add_server_args(server, g)
    ssyncd = subparsers.add_parser(
        "ssyncd",
        help="Alias for the Space Sync destination server daemon",
    )
    _add_server_args(ssyncd, g)

    send = subparsers.add_parser("send", help="Send file(s) over Space Sync")
    _add_streaming_args(send, g, sender=True)
    send.add_argument("files", nargs="+")
    send.add_argument("--dest-host", default=g("dest_host", "127.0.0.1"))
    send.add_argument("--dest-port", type=int, default=g("dest_port", 9000))
    send.add_argument("--chunk-size", type=int, default=g("chunk_size", DEFAULT_CHUNK_SIZE))
    _add_cli_argument(
        send,
        "--manifest-repeats",
        type=int,
        default=g("manifest_repeats", 3),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--metadata-repeats",
        type=int,
        dest="manifest_repeats",
        hidden=True,
    )
    send_feedback = send.add_mutually_exclusive_group()
    send_feedback.add_argument(
        "--feedback",
        action="store_const",
        const=True,
        default=None,
        dest="feedback",
        help="Force feedback/repair flow on",
    )
    send_feedback.add_argument(
        "--no-feedback",
        action="store_const",
        const=False,
        dest="feedback",
        help="Force feedback/repair flow off",
    )
    _add_cli_argument(
        send,
        "--feedback-wait-s",
        type=float,
        default=g("feedback_wait_s", 2.0),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--max-repair-rounds",
        type=int,
        default=g("max_repair_rounds", 64),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--max-feedback-idle-timeouts",
        type=int,
        default=g("max_feedback_idle_timeouts", 2),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--drop-every-nth-data",
        type=int,
        default=g("drop_every_nth_data", 0),
        hidden=True,
    )
    send.add_argument(
        "--inter-packet-delay-s",
        type=float,
        default=g("inter_packet_delay_s", 0.0),
        help="Delay between UDP sends in seconds (0 disables pacing)",
    )
    _add_cli_argument(
        send,
        "--drop-rate",
        type=float,
        default=g("drop_rate", 0.0),
        hidden=True,
    )
    send.add_argument(
        "--max-data-rate-bps",
        type=int,
        default=g("max_data_rate_bps", 0),
        help="Throttle payload transmit rate in bits/sec (0 means unlimited)",
    )
    _add_cli_argument(
        send,
        "--midstream-repair-max-rounds-per-poll",
        type=int,
        default=g("midstream_repair_max_rounds_per_poll", 1),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--midstream-repair-max-chunks-per-poll",
        type=int,
        default=g("midstream_repair_max_chunks_per_poll", 512),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--repair-duplicate-suppression-s",
        type=float,
        default=g("repair_duplicate_suppression_s", 1.0),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--repair-queue-max-pending-requests",
        type=int,
        default=g("repair_queue_max_pending_requests", 1024),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--repair-worker-max-chunks-per-burst",
        type=int,
        default=g("repair_worker_max_chunks_per_burst", 256),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--initial-pass-repair-max-chunks-per-burst",
        type=int,
        default=g("initial_pass_repair_max_chunks_per_burst", 16),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--repair-worker-poll-interval-s",
        type=float,
        default=g("repair_worker_poll_interval_s", 0.01),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--beacon-interval-s",
        type=float,
        default=g("beacon_interval_s", 1.0),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--periodic-metadata-interval-s",
        type=float,
        default=g("periodic_metadata_interval_s", 10.0),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--periodic-metadata-every-n-chunks",
        type=int,
        default=g("periodic_metadata_every_n_chunks", 0),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--revisit-incomplete-passes",
        type=int,
        default=g("revisit_incomplete_passes", None),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--revisit-max-rounds-per-pass",
        type=int,
        default=g("revisit_max_rounds_per_pass", None),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--primary-feedback-max-rounds",
        type=int,
        default=g("primary_feedback_max_rounds", None),
        hidden=True,
    )
    _add_cli_argument(
        send,
        "--primary-feedback-max-seconds",
        type=float,
        default=g("primary_feedback_max_seconds", None),
        hidden=True,
    )
    send.add_argument(
        "--json",
        action="store_true",
        dest="json_output",
        default=g("json_output", False),
        help="Emit machine-readable JSON events to stdout",
    )
    _add_log_level_arg(send, g)
    if config_defaults is not None and "feedback" in config_defaults:
        send.set_defaults(feedback=config_defaults["feedback"])

    monitor = subparsers.add_parser(
        "monitor",
        help="Run a TUI monitor for receiver transfer progress",
    )
    monitor.add_argument(
        "--output-dir",
        type=Path,
        default=g("output_dir", Path("./received")),
        help="Receiver output directory containing .ssync-journal.json",
    )
    monitor.add_argument(
        "--refresh-interval-s",
        type=float,
        default=g("refresh_interval_s", 0.5),
        help="TUI refresh interval in seconds",
    )
    _add_cli_argument(
        monitor,
        "--monitor-ipc-socket",
        type=Path,
        default=g("monitor_ipc_socket", None),
        hidden=True,
    )
    monitor.add_argument(
        "--node-port",
        type=int,
        default=g("node_port", None),
        help="Port of a running `ssync node` to show the peer's files and act on them",
    )
    monitor.add_argument(
        "--control-socket",
        type=Path,
        default=g("control_socket", None),
        help="Control socket of a running node (instead of --node-port)",
    )
    _add_log_level_arg(monitor, g)
    return parser


def _build_rsync_parser(config_defaults: dict[str, Any] | None = None) -> argparse.ArgumentParser:
    g = _make_default_getter(config_defaults)
    parser = argparse.ArgumentParser(description="Space Sync rsync-like file synchronization")
    _add_sync_args(parser, g, config_defaults)
    _add_log_level_arg(parser, g)
    return parser


def _build_ssyncd_parser(config_defaults: dict[str, Any] | None = None) -> argparse.ArgumentParser:
    g = _make_default_getter(config_defaults)
    parser = argparse.ArgumentParser(description="Space Sync destination server daemon")
    _add_server_args(parser, g)
    return parser


def _add_streaming_args(
    parser: argparse.ArgumentParser, g: Callable[[str, Any], Any], *, sender: bool = False
) -> None:
    parser.add_argument(
        "--streaming-repairs",
        action=argparse.BooleanOptionalAction,
        default=g("streaming_repairs", True),
        help="Repair alongside original DATA and across files",
    )
    if sender:
        parser.add_argument(
            "--adaptive-feedback",
            action=argparse.BooleanOptionalAction,
            default=g("adaptive_feedback", True),
            help="Continue open-loop on uplink loss; delay replay until a prolonged outage",
        )
        for name, default, help_text in (
            ("uplink_loss_timeout_s", 5.0, "Silence before treating the uplink as lost"),
            ("uplink_repeat_after_s", 30.0, "Silence before replaying unconfirmed files"),
            ("uplink_recovery_hold_s", 2.0, "Stable uplink period before resuming repairs"),
        ):
            parser.add_argument(
                "--" + name.replace("_", "-"), type=float, default=g(name, default), help=help_text
            )
        parser.add_argument(
            "--checksum-type",
            choices=("sha256", "crc32", "none"),
            default=g("checksum_type", "sha256"),
            help=(
                "Whole-file digest the receiver checks (default sha256). "
                "crc32 is cheaper; none trusts the link's own integrity"
            ),
        )
        parser.add_argument(
            "--hash-first",
            action="store_true",
            default=g("hash_first", False),
            help=(
                "Hash each file before sending instead of while sending: the first byte "
                "waits, but a receiver that already has the file confirms it at once"
            ),
        )
        parser.add_argument(
            "--uplink-max-repeat-passes",
            type=int,
            default=g("uplink_max_repeat_passes", 3),
            help="Full replays of an unconfirmed file per uplink outage (0 means no limit)",
        )
        parser.add_argument(
            "--open-loop-passes",
            type=int,
            default=1,
            help=(
                "For testing: with feedback off, send each file this many times "
                "(0 repeats until interrupted). Default: 1"
            ),
        )
        parser.add_argument(
            "--repair-policy",
            choices=("priority", "weighted"),
            default=g("repair_policy", "priority"),
        )
        parser.add_argument(
            "--repair-share",
            type=float,
            default=g("repair_share", 0.10),
            help="Repair wire-byte share when weighted (default: 0.10)",
        )


def _resolve_sender_limits(args: argparse.Namespace, *, sync: bool) -> None:
    streaming = getattr(args, "streaming_repairs", False)
    defaults = {
        "primary_feedback_max_rounds": 0 if streaming or not sync else 64,
        "primary_feedback_max_seconds": 0.0 if streaming or not sync else 8.0,
        "revisit_incomplete_passes": 0 if streaming else 2,
        "revisit_max_rounds_per_pass": 8,
    }
    if args.revisit_incomplete_passes is None and args.revisit_max_rounds_per_pass is not None:
        defaults["revisit_incomplete_passes"] = 2
    for key, value in defaults.items():
        if getattr(args, key) is None:
            setattr(args, key, value)


def _add_receiver_limits(parser: argparse.ArgumentParser, g: Callable[[str, Any], Any]) -> None:
    _add_streaming_args(parser, g)
    parser.add_argument(
        "--incomplete-retention-s", type=float, default=g("incomplete_retention_s", 86400.0)
    )
    for key, default in (
        ("max_file_size_bytes", 8 * 1024**3),
        ("max_active_transfers", 64),
        ("max_active_allocation_bytes", 32 * 1024**3),
    ):
        parser.add_argument("--" + key.replace("_", "-"), type=int, default=g(key, default))


def _add_server_args(parser: argparse.ArgumentParser, g: Callable[[str, Any], Any]) -> None:
    _add_receiver_limits(parser, g)
    parser.add_argument("--bind-host", default=g("bind_host", "127.0.0.1"))
    parser.add_argument("--bind-port", type=int, default=g("bind_port", 9000))
    parser.add_argument(
        "--root-dir",
        type=Path,
        default=g("root_dir", Path("./received")),
        help="Root directory where incoming files are written",
    )
    _add_cli_argument(
        parser,
        "--monitor-ipc-socket",
        type=Path,
        default=g("monitor_ipc_socket", None),
        hidden=True,
    )
    parser.add_argument(
        "--feedback",
        action="store_true",
        default=g("feedback", True),
        help="Enable repair feedback (default: enabled)",
    )
    parser.add_argument(
        "--no-feedback",
        action="store_false",
        dest="feedback",
        help="Disable feedback for open-loop only operation",
    )
    _add_cli_argument(
        parser,
        "--keep-part-files-on-complete",
        action="store_true",
        default=g("keep_part_files_on_complete", False),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--status-repeat",
        type=int,
        default=g("status_repeat", 3),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--periodic-repair-request-s",
        type=float,
        default=g("periodic_repair_request_s", 0.5),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--periodic-repair-min-seen-chunks",
        type=int,
        default=g("periodic_repair_min_seen_chunks", 32),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--max-repair-chunks-per-request",
        type=int,
        default=g("max_repair_chunks_per_request", 256),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--repair-pipeline-batches",
        type=int,
        default=g("repair_pipeline_batches", 8),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--adaptive-repair-window",
        action=argparse.BooleanOptionalAction,
        default=g("adaptive_repair_window", True),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--adaptive-repair-timeout",
        action=argparse.BooleanOptionalAction,
        default=g("adaptive_repair_timeout", True),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--repair-pipeline-max-batches",
        type=int,
        default=g("repair_pipeline_max_batches", 64),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--adaptive-leading-hole-boost",
        action=argparse.BooleanOptionalAction,
        default=g("adaptive_leading_hole_boost", True),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--leading-hole-start-threshold-chunks",
        type=int,
        default=g("leading_hole_start_threshold_chunks", 512),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--leading-hole-min-span-chunks",
        type=int,
        default=g("leading_hole_min_span_chunks", 2048),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--leading-hole-boost-multiplier",
        type=int,
        default=g("leading_hole_boost_multiplier", 4),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--leading-hole-max-repair-chunks-per-request",
        type=int,
        default=g("leading_hole_max_repair_chunks_per_request", 2048),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--repair-request-cooldown-s",
        type=float,
        default=g("repair_request_cooldown_s", 0.2),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--repair-request-inflight-timeout-s",
        type=float,
        default=g("repair_request_inflight_timeout_s", 1.5),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--transfer-inactivity-timeout-s",
        type=float,
        default=g("transfer_inactivity_timeout_s", 10.0),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--socket-rcvbuf-bytes",
        type=int,
        default=g("socket_rcvbuf_bytes", 8 * 1024 * 1024),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--journal-flush-interval-s",
        type=float,
        default=g("journal_flush_interval_s", 0.5),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--beacon-interval-s",
        type=float,
        default=g("beacon_interval_s", 1.0),
        hidden=True,
    )
    parser.add_argument(
        "--forward-stream-quiet-s",
        type=float,
        default=g("forward_stream_quiet_s", 0.5),
        help="Seconds of DATA silence before state advertisements during forward streaming",
    )
    _add_cli_argument(
        parser,
        "--pre-metadata-max-pending-bytes",
        type=int,
        default=g("pre_metadata_max_pending_bytes", 8 * 1024 * 1024),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--pre-metadata-max-pending-bytes-per-transfer",
        type=int,
        default=g("pre_metadata_max_pending_bytes_per_transfer", 512 * 1024),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--pre-metadata-max-pending-transfers",
        type=int,
        default=g("pre_metadata_max_pending_transfers", 128),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--pre-metadata-ttl-s",
        type=float,
        default=g("pre_metadata_ttl_s", 30.0),
        hidden=True,
    )
    _add_log_level_arg(parser, g)


def _add_sync_args(
    parser: argparse.ArgumentParser,
    g: Callable[[str, Any], Any],
    config_defaults: dict[str, Any] | None,
) -> None:
    _add_streaming_args(parser, g, sender=True)
    parser.add_argument(
        "paths",
        nargs="+",
        help="Source path(s) followed by destination in host:path form",
    )
    parser.add_argument(
        "-D",
        "--destination",
        action=_OverrideAppendAction,
        default=g("destinations", []),
        dest="destinations",
        help="Additional destination in host:path form (repeatable)",
    )
    parser.add_argument(
        "-r",
        "--recursive",
        action="store_true",
        default=g("recursive", False),
        help="Recurse into source directories",
    )
    parser.add_argument(
        "-n",
        "--dry-run",
        action="store_true",
        default=g("dry_run", False),
        help="Show actions without sending data",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="count",
        default=g("verbose", 0),
        help="Increase verbosity",
    )
    parser.add_argument(
        "--include",
        action=_OverrideAppendAction,
        default=g("include", []),
        help="Include only paths matching glob",
    )
    parser.add_argument(
        "--exclude",
        action=_OverrideAppendAction,
        default=g("exclude", []),
        help="Exclude paths matching glob",
    )
    _add_cli_argument(
        parser,
        "--delete",
        action="store_true",
        default=g("delete", False),
        hidden=True,
    )
    parser.add_argument(
        "--skip-unchanged",
        action="store_true",
        default=g("skip_unchanged", False),
        help="Query destination metadata and skip unchanged files",
    )
    parser.add_argument(
        "--checksum",
        action="store_true",
        default=g("checksum", False),
        help="Use checksum (with --skip-unchanged) for unchanged checks",
    )
    parser.add_argument("--dest-port", type=int, default=g("dest_port", 9000))
    parser.add_argument("--chunk-size", type=int, default=g("chunk_size", DEFAULT_CHUNK_SIZE))
    _add_cli_argument(
        parser,
        "--manifest-repeats",
        type=int,
        default=g("manifest_repeats", 3),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--metadata-repeats",
        type=int,
        dest="manifest_repeats",
        hidden=True,
    )
    feedback_group = parser.add_mutually_exclusive_group()
    feedback_group.add_argument(
        "--feedback",
        action="store_const",
        const=True,
        default=None,
        dest="feedback",
        help="Force feedback/repair flow on",
    )
    feedback_group.add_argument(
        "--no-feedback",
        action="store_const",
        const=False,
        dest="feedback",
        help="Force feedback/repair flow off",
    )
    _add_cli_argument(
        parser,
        "--feedback-wait-s",
        type=float,
        default=g("feedback_wait_s", 2.0),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--max-repair-rounds",
        type=int,
        default=g("max_repair_rounds", 64),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--max-feedback-idle-timeouts",
        type=int,
        default=g("max_feedback_idle_timeouts", 2),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--drop-every-nth-data",
        type=int,
        default=g("drop_every_nth_data", 0),
        hidden=True,
    )
    parser.add_argument(
        "--inter-packet-delay-s",
        type=float,
        default=g("inter_packet_delay_s", 0.0),
        help="Delay between UDP sends in seconds (0 disables pacing)",
    )
    _add_cli_argument(
        parser,
        "--drop-rate",
        type=float,
        default=g("drop_rate", 0.0),
        hidden=True,
    )
    parser.add_argument(
        "--max-data-rate-bps",
        type=int,
        default=g("max_data_rate_bps", 0),
        help="Throttle payload transmit rate in bits/sec (0 means unlimited)",
    )
    _add_cli_argument(
        parser,
        "--midstream-repair-max-rounds-per-poll",
        type=int,
        default=g("midstream_repair_max_rounds_per_poll", 1),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--midstream-repair-max-chunks-per-poll",
        type=int,
        default=g("midstream_repair_max_chunks_per_poll", 512),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--repair-duplicate-suppression-s",
        type=float,
        default=g("repair_duplicate_suppression_s", 1.0),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--repair-queue-max-pending-requests",
        type=int,
        default=g("repair_queue_max_pending_requests", 1024),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--repair-worker-max-chunks-per-burst",
        type=int,
        default=g("repair_worker_max_chunks_per_burst", 256),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--initial-pass-repair-max-chunks-per-burst",
        type=int,
        default=g("initial_pass_repair_max_chunks_per_burst", 16),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--repair-worker-poll-interval-s",
        type=float,
        default=g("repair_worker_poll_interval_s", 0.01),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--beacon-interval-s",
        type=float,
        default=g("beacon_interval_s", 1.0),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--periodic-metadata-interval-s",
        type=float,
        default=g("periodic_metadata_interval_s", 10.0),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--periodic-metadata-every-n-chunks",
        type=int,
        default=g("periodic_metadata_every_n_chunks", 0),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--revisit-incomplete-passes",
        type=int,
        default=g("revisit_incomplete_passes", None),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--revisit-max-rounds-per-pass",
        type=int,
        default=g("revisit_max_rounds_per_pass", None),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--primary-feedback-max-rounds",
        type=int,
        default=g("primary_feedback_max_rounds", None),
        hidden=True,
    )
    _add_cli_argument(
        parser,
        "--primary-feedback-max-seconds",
        type=float,
        default=g("primary_feedback_max_seconds", None),
        hidden=True,
    )
    parser.add_argument(
        "--state-file",
        type=Path,
        default=g("state_file", Path(".ssync-open-loop-state.json")),
        help="Persistent send-state file used for open-loop retransmission ordering",
    )
    parser.add_argument(
        "--open-loop-max-rounds",
        type=int,
        default=g("open_loop_max_rounds", _DEFAULT_OPEN_LOOP_MAX_ROUNDS),
        help=(
            "Open-loop rounds to run when feedback is unavailable "
            f"(default: {_DEFAULT_OPEN_LOOP_MAX_ROUNDS}, 0 means run continuously)"
        ),
    )
    parser.add_argument(
        "--json",
        action="store_true",
        dest="json_output",
        default=g("json_output", False),
        help="Emit machine-readable JSON events to stdout",
    )
    if config_defaults is not None and "feedback" in config_defaults:
        parser.set_defaults(feedback=config_defaults["feedback"])


def _run_receiver_common(
    *,
    bind_host: str,
    bind_port: int,
    output_dir: Path,
    feedback: bool,
    keep_part_files_on_complete: bool,
    status_repeat: int,
    periodic_repair_request_s: float,
    periodic_repair_min_seen_chunks: int,
    max_repair_chunks_per_request: int,
    adaptive_leading_hole_boost: bool,
    leading_hole_start_threshold_chunks: int,
    leading_hole_min_span_chunks: int,
    leading_hole_boost_multiplier: int,
    leading_hole_max_repair_chunks_per_request: int,
    repair_request_cooldown_s: float,
    repair_request_inflight_timeout_s: float,
    transfer_inactivity_timeout_s: float,
    socket_rcvbuf_bytes: int,
    journal_flush_interval_s: float,
    beacon_interval_s: float,
    forward_stream_quiet_s: float,
    monitor_ipc_socket: Path | None,
    pre_metadata_max_pending_bytes: int,
    pre_metadata_max_pending_bytes_per_transfer: int,
    pre_metadata_max_pending_transfers: int,
    pre_metadata_ttl_s: float,
    banner: str,
    incomplete_retention_s: float = 86400.0,
    max_file_size_bytes: int = 8 * 1024**3,
    max_active_transfers: int = 64,
    max_active_allocation_bytes: int = 32 * 1024**3,
    repair_pipeline_batches: int = 8,
    adaptive_repair_window: bool = True,
    adaptive_repair_timeout: bool = True,
    repair_pipeline_max_batches: int = 64,
    streaming_repairs: bool = True,
) -> int:
    resolved_monitor_ipc_socket = monitor_ipc_socket or _default_monitor_ipc_socket_for_dir(
        output_dir
    )
    receiver = SpaceSyncReceiver(
        bind_host=bind_host,
        bind_port=bind_port,
        config=ReceiverConfig(
            output_dir=output_dir,
            streaming_repairs=streaming_repairs,
            incomplete_retention_s=incomplete_retention_s,
            max_file_size_bytes=max_file_size_bytes,
            max_active_transfers=max_active_transfers,
            max_active_allocation_bytes=max_active_allocation_bytes,
            enable_feedback=feedback,
            keep_part_files_on_complete=keep_part_files_on_complete,
            status_repeat=max(1, status_repeat),
            periodic_repair_request_s=max(0.0, periodic_repair_request_s),
            periodic_repair_min_seen_chunks=max(1, periodic_repair_min_seen_chunks),
            max_repair_chunks_per_request=max(0, max_repair_chunks_per_request),
            repair_pipeline_batches=max(1, min(64, repair_pipeline_batches)),
            adaptive_repair_window=adaptive_repair_window,
            adaptive_repair_timeout=adaptive_repair_timeout,
            repair_pipeline_max_batches=max(1, min(64, repair_pipeline_max_batches)),
            adaptive_leading_hole_boost=adaptive_leading_hole_boost,
            leading_hole_start_threshold_chunks=max(0, leading_hole_start_threshold_chunks),
            leading_hole_min_span_chunks=max(1, leading_hole_min_span_chunks),
            leading_hole_boost_multiplier=max(1, leading_hole_boost_multiplier),
            leading_hole_max_repair_chunks_per_request=max(
                0,
                leading_hole_max_repair_chunks_per_request,
            ),
            repair_request_cooldown_s=max(0.0, repair_request_cooldown_s),
            repair_request_inflight_timeout_s=max(0.0, repair_request_inflight_timeout_s),
            transfer_inactivity_timeout_s=max(0.0, transfer_inactivity_timeout_s),
            socket_rcvbuf_bytes=max(0, socket_rcvbuf_bytes),
            journal_flush_interval_s=max(0.0, journal_flush_interval_s),
            beacon_interval_s=max(0.0, beacon_interval_s),
            forward_stream_quiet_s=max(0.0, forward_stream_quiet_s),
            monitor_ipc_socket=resolved_monitor_ipc_socket,
            pre_metadata_max_pending_bytes=max(0, pre_metadata_max_pending_bytes),
            pre_metadata_max_pending_bytes_per_transfer=max(
                0, pre_metadata_max_pending_bytes_per_transfer
            ),
            pre_metadata_max_pending_transfers=max(1, pre_metadata_max_pending_transfers),
            pre_metadata_ttl_s=max(0.0, pre_metadata_ttl_s),
        ),
    )
    try:
        receiver.start()
    except (OSError, ValueError) as exc:
        print(f"receiver startup failed: {exc}", file=sys.stderr)
        return 1
    should_stop = False

    def _handle_signal(_signum: int, _frame: object) -> None:
        nonlocal should_stop
        should_stop = True

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    print(banner)
    try:
        while not should_stop and receiver.failure is None:
            time.sleep(0.25)
    finally:
        receiver.stop()
        print("Receiver stopped")
    return 1 if receiver.failure is not None else 0


def _run_receiver(args: argparse.Namespace) -> int:
    return _run_receiver_common(
        incomplete_retention_s=args.incomplete_retention_s,
        max_file_size_bytes=args.max_file_size_bytes,
        max_active_transfers=args.max_active_transfers,
        max_active_allocation_bytes=args.max_active_allocation_bytes,
        bind_host=args.bind_host,
        bind_port=args.bind_port,
        output_dir=args.output_dir,
        feedback=args.feedback,
        keep_part_files_on_complete=args.keep_part_files_on_complete,
        status_repeat=args.status_repeat,
        periodic_repair_request_s=args.periodic_repair_request_s,
        periodic_repair_min_seen_chunks=args.periodic_repair_min_seen_chunks,
        max_repair_chunks_per_request=args.max_repair_chunks_per_request,
        repair_pipeline_batches=args.repair_pipeline_batches,
        adaptive_repair_window=args.adaptive_repair_window,
        adaptive_repair_timeout=args.adaptive_repair_timeout,
        streaming_repairs=args.streaming_repairs,
        repair_pipeline_max_batches=args.repair_pipeline_max_batches,
        adaptive_leading_hole_boost=args.adaptive_leading_hole_boost,
        leading_hole_start_threshold_chunks=args.leading_hole_start_threshold_chunks,
        leading_hole_min_span_chunks=args.leading_hole_min_span_chunks,
        leading_hole_boost_multiplier=args.leading_hole_boost_multiplier,
        leading_hole_max_repair_chunks_per_request=args.leading_hole_max_repair_chunks_per_request,
        repair_request_cooldown_s=args.repair_request_cooldown_s,
        repair_request_inflight_timeout_s=args.repair_request_inflight_timeout_s,
        transfer_inactivity_timeout_s=args.transfer_inactivity_timeout_s,
        socket_rcvbuf_bytes=args.socket_rcvbuf_bytes,
        journal_flush_interval_s=args.journal_flush_interval_s,
        beacon_interval_s=args.beacon_interval_s,
        forward_stream_quiet_s=args.forward_stream_quiet_s,
        monitor_ipc_socket=args.monitor_ipc_socket,
        pre_metadata_max_pending_bytes=args.pre_metadata_max_pending_bytes,
        pre_metadata_max_pending_bytes_per_transfer=(
            args.pre_metadata_max_pending_bytes_per_transfer
        ),
        pre_metadata_max_pending_transfers=args.pre_metadata_max_pending_transfers,
        pre_metadata_ttl_s=args.pre_metadata_ttl_s,
        banner=f"Space Sync receiver listening on {args.bind_host}:{args.bind_port}",
    )


def _run_server(args: argparse.Namespace) -> int:
    return _run_receiver_common(
        incomplete_retention_s=args.incomplete_retention_s,
        max_file_size_bytes=args.max_file_size_bytes,
        max_active_transfers=args.max_active_transfers,
        max_active_allocation_bytes=args.max_active_allocation_bytes,
        bind_host=args.bind_host,
        bind_port=args.bind_port,
        output_dir=args.root_dir,
        feedback=args.feedback,
        keep_part_files_on_complete=args.keep_part_files_on_complete,
        status_repeat=args.status_repeat,
        periodic_repair_request_s=args.periodic_repair_request_s,
        periodic_repair_min_seen_chunks=args.periodic_repair_min_seen_chunks,
        max_repair_chunks_per_request=args.max_repair_chunks_per_request,
        repair_pipeline_batches=args.repair_pipeline_batches,
        adaptive_repair_window=args.adaptive_repair_window,
        adaptive_repair_timeout=args.adaptive_repair_timeout,
        streaming_repairs=args.streaming_repairs,
        repair_pipeline_max_batches=args.repair_pipeline_max_batches,
        adaptive_leading_hole_boost=args.adaptive_leading_hole_boost,
        leading_hole_start_threshold_chunks=args.leading_hole_start_threshold_chunks,
        leading_hole_min_span_chunks=args.leading_hole_min_span_chunks,
        leading_hole_boost_multiplier=args.leading_hole_boost_multiplier,
        leading_hole_max_repair_chunks_per_request=args.leading_hole_max_repair_chunks_per_request,
        repair_request_cooldown_s=args.repair_request_cooldown_s,
        repair_request_inflight_timeout_s=args.repair_request_inflight_timeout_s,
        transfer_inactivity_timeout_s=args.transfer_inactivity_timeout_s,
        socket_rcvbuf_bytes=args.socket_rcvbuf_bytes,
        journal_flush_interval_s=args.journal_flush_interval_s,
        beacon_interval_s=args.beacon_interval_s,
        forward_stream_quiet_s=args.forward_stream_quiet_s,
        monitor_ipc_socket=args.monitor_ipc_socket,
        pre_metadata_max_pending_bytes=args.pre_metadata_max_pending_bytes,
        pre_metadata_max_pending_bytes_per_transfer=(
            args.pre_metadata_max_pending_bytes_per_transfer
        ),
        pre_metadata_max_pending_transfers=args.pre_metadata_max_pending_transfers,
        pre_metadata_ttl_s=args.pre_metadata_ttl_s,
        banner=(
            f"Space Sync server listening on {args.bind_host}:{args.bind_port} root={args.root_dir}"
        ),
    )


def _transmission_complete(result: Any) -> bool:
    return bool(getattr(result, "transmission_complete", result.completed))


def _outcome(result: Any) -> str:
    return str(
        getattr(result, "outcome", "verified_complete" if result.completed else "incomplete")
    )


def _run_sender(args: argparse.Namespace) -> int:
    _resolve_sender_limits(args, sync=False)
    feedback_forced_on = args.feedback is True
    feedback_forced_off = args.feedback is False
    sender = SpaceSyncSender(
        config=SenderConfig(
            streaming_repairs=getattr(args, "streaming_repairs", False),
            repair_policy=getattr(args, "repair_policy", "priority"),
            repair_share=getattr(args, "repair_share", 0.10),
            adaptive_feedback=getattr(args, "adaptive_feedback", True),
            uplink_loss_timeout_s=getattr(args, "uplink_loss_timeout_s", 5.0),
            uplink_repeat_after_s=getattr(args, "uplink_repeat_after_s", 30.0),
            uplink_recovery_hold_s=getattr(args, "uplink_recovery_hold_s", 2.0),
            uplink_max_repeat_passes=getattr(args, "uplink_max_repeat_passes", 3),
            open_loop_passes=getattr(args, "open_loop_passes", 1),
            checksum_type=checksum_type_named(getattr(args, "checksum_type", "sha256")),
            hash_while_sending=not getattr(args, "hash_first", False),
            chunk_size=args.chunk_size,
            manifest_repeats=args.manifest_repeats,
            inter_packet_delay_s=args.inter_packet_delay_s,
            enable_feedback=feedback_forced_on,
            auto_feedback_discovery=not (feedback_forced_on or feedback_forced_off),
            feedback_wait_s=args.feedback_wait_s,
            max_repair_rounds=args.max_repair_rounds,
            max_feedback_idle_timeouts=args.max_feedback_idle_timeouts,
            drop_every_nth_data=args.drop_every_nth_data,
            drop_rate=max(0.0, min(1.0, args.drop_rate)),
            max_data_rate_bps=max(0, args.max_data_rate_bps),
            midstream_repair_max_rounds_per_poll=max(0, args.midstream_repair_max_rounds_per_poll),
            midstream_repair_max_chunks_per_poll=max(0, args.midstream_repair_max_chunks_per_poll),
            repair_duplicate_suppression_s=max(0.0, args.repair_duplicate_suppression_s),
            repair_queue_max_pending_requests=max(1, args.repair_queue_max_pending_requests),
            repair_worker_max_chunks_per_burst=max(1, args.repair_worker_max_chunks_per_burst),
            initial_pass_repair_max_chunks_per_burst=max(
                1, args.initial_pass_repair_max_chunks_per_burst
            ),
            repair_worker_poll_interval_s=max(0.001, args.repair_worker_poll_interval_s),
            beacon_interval_s=max(0.0, args.beacon_interval_s),
            periodic_metadata_interval_s=max(0.0, args.periodic_metadata_interval_s),
            periodic_metadata_every_n_chunks=max(0, args.periodic_metadata_every_n_chunks),
            revisit_incomplete_passes=max(0, args.revisit_incomplete_passes),
            revisit_max_rounds_per_pass=max(0, args.revisit_max_rounds_per_pass),
            primary_feedback_max_rounds=max(0, args.primary_feedback_max_rounds),
            primary_feedback_max_seconds=max(0.0, args.primary_feedback_max_seconds),
        )
    )
    try:
        files = _expand_sync_sources(args.files)
    except ValueError as exc:
        print(f"send error: {exc}")
        return 2
    if not files:
        print("send error: no files selected")
        return 2

    results: list[dict[str, object]] = []
    failed = 0
    should_stop = False

    def _handle_signal(_signum: int, _frame: object) -> None:
        nonlocal should_stop
        should_stop = True

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)
    for file_path in files:
        if should_stop:
            break
        if not file_path.is_file():
            print(f"send error: not a file: {file_path}")
            return 2
        result = sender.send_file(
            file_path=file_path,
            destination_host=args.dest_host,
            destination_port=args.dest_port,
            stop_requested=lambda: should_stop,
        )
        if not _transmission_complete(result):
            failed += 1
        entry = {
            "source": str(file_path),
            "transfer_id": result.transfer_id_hex,
            "chunks": result.total_chunks,
            "repaired": result.repaired_chunks,
            "rounds": result.repair_rounds,
            "completed": result.completed,
            "outcome": _outcome(result),
        }
        if getattr(result, "reason", ""):
            entry["reason"] = result.reason
        results.append(entry)
        if not args.json_output:
            print(
                f"source={file_path} transfer_id={result.transfer_id_hex} "
                f"chunks={result.total_chunks} repaired={result.repaired_chunks} "
                f"rounds={result.repair_rounds} completed={result.completed} "
                f"outcome={_outcome(result)}"
            )

    if should_stop:
        failed = max(1, failed)
    if args.json_output:
        if len(results) == 1 and not should_stop:
            single = results[0]
            print(
                json.dumps(
                    {
                        "transfer_id": single["transfer_id"],
                        "chunks": single["chunks"],
                        "repaired": single["repaired"],
                        "rounds": single["rounds"],
                        "completed": single["completed"],
                        "outcome": single["outcome"],
                        **({"reason": single["reason"]} if "reason" in single else {}),
                    }
                )
            )
        else:
            print(
                json.dumps(
                    {
                        "summary": {
                            "files": len(results),
                            "incomplete": failed,
                            "success": failed == 0,
                        },
                        "results": results,
                    }
                )
            )
    return 130 if should_stop else 0 if failed == 0 else 1


def _parse_destination(destination: str) -> tuple[str, str]:
    host, sep, remote_path = destination.partition(":")
    if not sep or not host or not remote_path:
        raise ValueError("destination must be in host:path format")
    if "@" in host:
        _, host = host.split("@", 1)
        if not host:
            raise ValueError("destination host must not be empty")
    if remote_path.startswith("/"):
        raise ValueError("destination path must be relative to the server root")
    return host, remote_path


def _path_matches(path: str, patterns: list[str]) -> bool:
    return any(fnmatch.fnmatch(path, pattern) for pattern in patterns)


def _collect_sync_items(
    source: Path,
    remote_root: str,
    *,
    recursive: bool,
    includes: list[str],
    excludes: list[str],
    source_prefix: str | None = None,
) -> list[tuple[Path, str]]:
    source = source.absolute()
    remote_root_path = PurePosixPath(remote_root)
    if source.is_file():
        if source_prefix is not None:
            remote_name = str(remote_root_path / source_prefix)
        elif remote_root.endswith("/"):
            remote_name = str(remote_root_path / source.name)
        else:
            remote_name = str(remote_root_path)
        return [(source, remote_name)]
    if source.is_dir():
        if not recursive:
            raise ValueError("source is a directory; use -r/--recursive")
        files: list[Path] = []

        def raise_walk_error(error: OSError) -> None:
            raise ValueError(f"cannot read source directory {error.filename}: {error.strerror}")

        for dirpath, _dirnames, filenames in os.walk(source, onerror=raise_walk_error):
            for fname in filenames:
                fpath = Path(dirpath) / fname
                try:
                    if fpath.is_file():
                        files.append(fpath)
                except OSError as exc:
                    raise ValueError(f"cannot inspect source {fpath}: {exc}") from exc
        files.sort()
        items: list[tuple[Path, str]] = []
        for file_path in files:
            relative = file_path.relative_to(source).as_posix()
            if includes and not _path_matches(relative, includes):
                continue
            if excludes and _path_matches(relative, excludes):
                continue
            remote_base = remote_root_path / source_prefix if source_prefix else remote_root_path
            remote_name = str(remote_base / relative)
            items.append((file_path, remote_name))
        return items
    raise ValueError(f"source not found: {source}")


def _expand_sync_sources(source_args: list[str]) -> list[Path]:
    expanded: list[Path] = []
    seen: set[Path] = set()
    for value in source_args:
        matched_paths: list[Path]
        if glob.has_magic(value):
            matches = [Path(match).absolute() for match in glob.glob(value, recursive=True)]
            if not matches:
                raise ValueError(f"source pattern matched no paths: {value}")
            matched_paths = sorted(matches)
        else:
            matched_paths = [Path(value).absolute()]
        for matched in matched_paths:
            if matched in seen:
                continue
            seen.add(matched)
            expanded.append(matched)
    return expanded


def _is_unchanged(
    source_file: Path,
    remote_info: RemoteFileInfo | None,
    *,
    checksum: bool,
) -> bool:
    if remote_info is None:
        return False
    if not remote_info.exists:
        return False
    source_stat = source_file.stat()
    if source_stat.st_size != remote_info.size:
        return False
    if checksum:
        source_hash = SpaceSyncSender.local_file_checksum(source_file)
        return remote_info.sha256 == source_hash
    # Zero also represents an mtime unavailable in the unsigned wire field.
    return remote_info.mtime_ns != 0 and source_stat.st_mtime_ns == remote_info.mtime_ns


def _retransmission_key(
    *,
    destination_host: str,
    destination_port: int,
    remote_name: str,
) -> str:
    return f"{destination_host}:{destination_port}:{remote_name}"


def _load_open_loop_state(state_file: Path) -> dict[str, int]:
    if not state_file.exists():
        return {}
    try:
        raw = json.loads(state_file.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return {}
    counts = raw.get("retransmission_counts")
    if not isinstance(counts, dict):
        return {}
    normalized: dict[str, int] = {}
    for key, value in counts.items():
        if not isinstance(key, str):
            continue
        if not isinstance(value, int):
            continue
        if value < 0:
            continue
        normalized[key] = value
    return normalized


def _save_open_loop_state(state_file: Path, counts: dict[str, int]) -> None:
    state_file.parent.mkdir(parents=True, exist_ok=True)
    temp_path = state_file.with_suffix(state_file.suffix + ".tmp")
    temp_path.write_text(
        json.dumps({"version": 1, "retransmission_counts": counts}, indent=2, sort_keys=True),
        encoding="utf-8",
    )
    temp_path.replace(state_file)


def _order_items_for_open_loop(
    items: list[tuple[Path, str]],
    *,
    destination_host: str,
    destination_port: int,
    counts: dict[str, int],
) -> list[tuple[Path, str]]:
    return sorted(
        items,
        key=lambda item: (
            counts.get(
                _retransmission_key(
                    destination_host=destination_host,
                    destination_port=destination_port,
                    remote_name=item[1],
                ),
                0,
            ),
            item[1],
        ),
    )


@dataclasses.dataclass(slots=True)
class _RevisitEntry:
    source_file: Path
    destination_host: str
    remote_name: str
    transfer_id_hex: str
    attempts: int = 0


def _run_sync(args: argparse.Namespace) -> int:
    _resolve_sender_limits(args, sync=True)
    if len(args.paths) < 2:
        print("sync error: expected at least one source and one destination")
        return 2
    source_args = args.paths[:-1]
    destination_args = [args.paths[-1], *args.destinations]
    try:
        sources = _expand_sync_sources(source_args)
        internal_paths = {
            args.state_file.resolve(),
            args.state_file.with_suffix(args.state_file.suffix + ".tmp").resolve(),
        }
        sync_plans: list[tuple[str, list[tuple[Path, str]]]] = []
        for destination in destination_args:
            destination_host, remote_root = _parse_destination(destination)
            if len(sources) > 1 and not remote_root.endswith("/"):
                raise ValueError("destination must end with '/' when syncing multiple source paths")
            destination_items: list[tuple[Path, str]] = []
            for source in sources:
                source_prefix = source.name if len(sources) > 1 else None
                destination_items.extend(
                    item
                    for item in _collect_sync_items(
                        source,
                        remote_root,
                        recursive=args.recursive,
                        includes=args.include,
                        excludes=args.exclude,
                        source_prefix=source_prefix,
                    )
                    if item[0].resolve() not in internal_paths
                )
            sync_plans.append((destination_host, destination_items))
    except ValueError as exc:
        print(f"sync error: {exc}")
        return 2
    if args.delete:
        print("sync error: --delete is not implemented yet")
        return 2
    if args.checksum and not args.skip_unchanged:
        print("sync error: --checksum requires --skip-unchanged")
        return 2
    if not sync_plans or not any(items for _, items in sync_plans):
        print("sync error: source directory contains no files")
        return 2

    feedback_forced_on = args.feedback is True
    feedback_forced_off = args.feedback is False
    sender = SpaceSyncSender(
        config=SenderConfig(
            streaming_repairs=getattr(args, "streaming_repairs", False),
            repair_policy=getattr(args, "repair_policy", "priority"),
            repair_share=getattr(args, "repair_share", 0.10),
            adaptive_feedback=getattr(args, "adaptive_feedback", True),
            uplink_loss_timeout_s=getattr(args, "uplink_loss_timeout_s", 5.0),
            uplink_repeat_after_s=getattr(args, "uplink_repeat_after_s", 30.0),
            uplink_recovery_hold_s=getattr(args, "uplink_recovery_hold_s", 2.0),
            uplink_max_repeat_passes=getattr(args, "uplink_max_repeat_passes", 3),
            open_loop_passes=getattr(args, "open_loop_passes", 1),
            checksum_type=checksum_type_named(getattr(args, "checksum_type", "sha256")),
            hash_while_sending=not getattr(args, "hash_first", False),
            chunk_size=args.chunk_size,
            manifest_repeats=args.manifest_repeats,
            inter_packet_delay_s=args.inter_packet_delay_s,
            enable_feedback=feedback_forced_on,
            auto_feedback_discovery=not (feedback_forced_on or feedback_forced_off),
            feedback_wait_s=args.feedback_wait_s,
            max_repair_rounds=args.max_repair_rounds,
            max_feedback_idle_timeouts=args.max_feedback_idle_timeouts,
            drop_every_nth_data=args.drop_every_nth_data,
            drop_rate=max(0.0, min(1.0, args.drop_rate)),
            max_data_rate_bps=max(0, args.max_data_rate_bps),
            midstream_repair_max_rounds_per_poll=max(0, args.midstream_repair_max_rounds_per_poll),
            midstream_repair_max_chunks_per_poll=max(0, args.midstream_repair_max_chunks_per_poll),
            repair_duplicate_suppression_s=max(0.0, args.repair_duplicate_suppression_s),
            repair_queue_max_pending_requests=max(1, args.repair_queue_max_pending_requests),
            repair_worker_max_chunks_per_burst=max(1, args.repair_worker_max_chunks_per_burst),
            initial_pass_repair_max_chunks_per_burst=max(
                1, args.initial_pass_repair_max_chunks_per_burst
            ),
            repair_worker_poll_interval_s=max(0.001, args.repair_worker_poll_interval_s),
            beacon_interval_s=max(0.0, args.beacon_interval_s),
            periodic_metadata_interval_s=max(0.0, args.periodic_metadata_interval_s),
            periodic_metadata_every_n_chunks=max(0, args.periodic_metadata_every_n_chunks),
            revisit_incomplete_passes=max(0, args.revisit_incomplete_passes),
            revisit_max_rounds_per_pass=max(0, args.revisit_max_rounds_per_pass),
            primary_feedback_max_rounds=max(0, args.primary_feedback_max_rounds),
            primary_feedback_max_seconds=max(0.0, args.primary_feedback_max_seconds),
        )
    )

    streaming_mode = sender.config.streaming_repairs and hasattr(sender, "open_session")
    sessions: dict[str, Any] = {}
    pending_handles: dict[str, tuple[Any, Any]] = {}
    pending_entries: list[tuple[Any, Any, dict[str, object]]] = []
    failed = 0
    sent_count = 0

    def harvest_streaming() -> None:
        nonlocal sent_count, failed
        if not streaming_mode:
            return
        waiting = []
        for session, handle, pending_entry in pending_entries:
            if not handle.done.is_set():
                waiting.append((session, handle, pending_entry))
                continue
            if args.revisit_incomplete_passes > 0 and session.can_revisit(handle):
                waiting.append((session, handle, pending_entry))
                continue
            terminal = handle.wait()
            sent_count += int(terminal.transmission_complete)
            failed += int(not terminal.transmission_complete)
            pending_entry.update(
                status="sent" if terminal.transmission_complete else "incomplete",
                repaired=terminal.repaired_chunks,
                rounds=terminal.repair_rounds,
                completed=terminal.completed,
                outcome=terminal.outcome,
            )
        pending_entries[:] = waiting
        for session in sessions.values():
            if args.revisit_incomplete_passes > 0:
                session.reap(retain_incomplete=True)
            else:
                session.reap()

    def primary_send(**kwargs: Any) -> SendResult:
        if not streaming_mode:
            return sender.send_file(**kwargs)
        host = kwargs.pop("destination_host")
        port = kwargs.pop("destination_port")
        stop = kwargs.pop("stop_requested", None)
        session = sessions.get(host)
        if session is None:
            session = sessions[host] = sender.open_session(host, port, stop)
        handle = session.submit(**kwargs)
        handle.wait_primary()
        if handle.done.is_set() and not (
            args.revisit_incomplete_passes > 0 and session.can_revisit(handle)
        ):
            return handle.wait()
        pending_handles[handle.manifest.transfer_id.hex()] = session, handle
        return SendResult(
            handle.manifest.transfer_id.hex(),
            handle.manifest.total_chunks,
            completed=False,
            outcome="streaming",
        )

    skipped_count = 0
    dry_run_count = 0
    should_query_destination = bool(args.skip_unchanged)
    send_file_params = inspect.signature(sender.send_file).parameters
    supports_sha256_override = "local_sha256_override" in send_file_params or any(
        parameter.kind == inspect.Parameter.VAR_KEYWORD for parameter in send_file_params.values()
    )

    checksum_prefetch_lock = threading.Lock()
    checksum_prefetch_cv = threading.Condition(checksum_prefetch_lock)
    checksum_prefetch_stop = threading.Event()
    checksum_prefetch_queue: collections.deque[Path] = collections.deque()
    checksum_prefetch_inflight: Path | None = None
    checksum_prefetch_cache: dict[Path, tuple[int, int, bytes]] = {}
    checksum_prefetch_thread: threading.Thread | None = None

    if supports_sha256_override:
        seen_sources: set[Path] = set()
        for _destination_host, items in sync_plans:
            for source_file, _remote_name in items:
                if source_file in seen_sources:
                    continue
                checksum_prefetch_queue.append(source_file)
                seen_sources.add(source_file)

    def _checksum_prefetch_worker() -> None:
        nonlocal checksum_prefetch_inflight
        while not checksum_prefetch_stop.is_set():
            with checksum_prefetch_cv:
                while not checksum_prefetch_queue and not checksum_prefetch_stop.is_set():
                    checksum_prefetch_cv.wait(timeout=0.1)
                if checksum_prefetch_stop.is_set():
                    break
                source_file = checksum_prefetch_queue.popleft()
                checksum_prefetch_inflight = source_file
            try:
                stat_result = source_file.stat()
                digest = sha256()
                with source_file.open("rb") as stream:
                    for chunk in iter(lambda: stream.read(1024 * 1024), b""):
                        if checksum_prefetch_stop.is_set():
                            return
                        digest.update(chunk)
                checksum_value = digest.digest()
                with checksum_prefetch_cv:
                    checksum_prefetch_cache[source_file] = (
                        stat_result.st_size,
                        int(stat_result.st_mtime_ns),
                        checksum_value,
                    )
            except OSError:
                pass
            finally:
                with checksum_prefetch_cv:
                    checksum_prefetch_inflight = None
                    checksum_prefetch_cv.notify_all()

    def _start_checksum_prefetch_worker() -> None:
        nonlocal checksum_prefetch_thread
        if not supports_sha256_override:
            return
        if checksum_prefetch_thread is not None:
            return
        checksum_prefetch_stop.clear()
        checksum_prefetch_thread = threading.Thread(
            target=_checksum_prefetch_worker,
            name="ssync-sync-checksum-prefetch",
            daemon=True,
        )
        checksum_prefetch_thread.start()

    def _stop_checksum_prefetch_worker() -> None:
        nonlocal checksum_prefetch_thread
        if checksum_prefetch_thread is None:
            return
        checksum_prefetch_stop.set()
        with checksum_prefetch_cv:
            checksum_prefetch_cv.notify_all()
        checksum_prefetch_thread.join()
        checksum_prefetch_thread = None

    def _get_prefetched_checksum(source_file: Path) -> bytes | None:
        if not supports_sha256_override:
            return None
        try:
            stat_result = source_file.stat()
        except OSError:
            return None
        size = stat_result.st_size
        mtime_ns = int(stat_result.st_mtime_ns)
        with checksum_prefetch_cv:
            cached = checksum_prefetch_cache.get(source_file)
            if cached is not None:
                cached_size, cached_mtime_ns, cached_digest = cached
                if cached_size == size and cached_mtime_ns == mtime_ns:
                    return cached_digest
                checksum_prefetch_cache.pop(source_file, None)
            if checksum_prefetch_inflight != source_file:
                return None
            deadline = time.monotonic() + 0.2
            while checksum_prefetch_inflight == source_file:
                remaining = deadline - time.monotonic()
                if remaining <= 0:
                    break
                checksum_prefetch_cv.wait(timeout=remaining)
                cached = checksum_prefetch_cache.get(source_file)
                if cached is None:
                    continue
                cached_size, cached_mtime_ns, cached_digest = cached
                if cached_size == size and cached_mtime_ns == mtime_ns:
                    return cached_digest
        return None

    def _refresh_auto_feedback_idle_state() -> None:
        if getattr(sender.config, "streaming_repairs", False) and getattr(
            sender.config, "adaptive_feedback", True
        ):
            return  # The destination session owns link health and replay hysteresis.
        if feedback_forced_off or feedback_forced_on:
            return
        if not bool(getattr(sender, "_auto_feedback_active", False)):
            return
        last_uplink_activity_s = getattr(sender, "_last_auto_uplink_activity_s", None)
        if last_uplink_activity_s is None:
            return
        idle_timeout_s = max(
            0.0,
            float(getattr(sender.config, "auto_feedback_idle_timeout_s", 0.0)),
        )
        if idle_timeout_s <= 0:
            return
        if (time.monotonic() - float(last_uplink_activity_s)) >= idle_timeout_s:
            sender._auto_feedback_active = False

    def _open_loop_mode_active(destination_host: str | None = None) -> bool:
        if feedback_forced_off:
            return True
        if feedback_forced_on:
            return False
        if destination_host is None:
            return any(_open_loop_mode_active(host) for host, items in sync_plans if items)
        session = sessions.get(destination_host)
        if session is not None and sender.config.adaptive_feedback:
            return not session.feedback_expected
        known_feedback = getattr(sender, "_known_feedback", None)
        if callable(known_feedback):
            if not getattr(sender, "_feedback_peers", {}):
                return True
            try:
                destination = socket.gethostbyname(destination_host), args.dest_port
            except OSError:
                return True
            return not known_feedback(destination)
        _refresh_auto_feedback_idle_state()
        return not bool(getattr(sender, "_auto_feedback_active", False))

    def _feedback_mode_active_for_repairs(destination_host: str | None = None) -> bool:
        if destination_host is None:
            return any(
                _feedback_mode_active_for_repairs(host) for host, items in sync_plans if items
            )
        return not _open_loop_mode_active(destination_host)

    def _sync_revisit_sender_mode(destination_host: str) -> None:
        if feedback_forced_on:
            revisit_sender.config.enable_feedback = True
            revisit_sender.config.auto_feedback_discovery = False
            revisit_sender._auto_feedback_active = True
            return
        if feedback_forced_off:
            revisit_sender.config.enable_feedback = False
            revisit_sender.config.auto_feedback_discovery = False
            revisit_sender._auto_feedback_active = False
            return
        revisit_sender.config.enable_feedback = False
        revisit_sender.config.auto_feedback_discovery = True
        revisit_sender._auto_feedback_active = bool(getattr(sender, "_auto_feedback_active", False))
        revisit_sender._last_auto_uplink_activity_s = getattr(
            sender,
            "_last_auto_uplink_activity_s",
            None,
        )
        remember_feedback = getattr(revisit_sender, "_remember_feedback", None)
        if callable(remember_feedback):
            destination = socket.gethostbyname(destination_host), args.dest_port
            active = _feedback_mode_active_for_repairs(destination_host)
            remember_feedback(
                destination, active, getattr(sender, "_last_auto_uplink_activity_s", None)
            )

    if args.open_loop_max_rounds < 0:
        print("sync error: --open-loop-max-rounds must be >= 0")
        return 2
    if args.revisit_incomplete_passes < 0:
        print("sync error: --revisit-incomplete-passes must be >= 0")
        return 2
    if args.revisit_max_rounds_per_pass < 0:
        print("sync error: --revisit-max-rounds-per-pass must be >= 0")
        return 2
    if args.primary_feedback_max_rounds < 0:
        print("sync error: --primary-feedback-max-rounds must be >= 0")
        return 2
    if args.primary_feedback_max_seconds < 0:
        print("sync error: --primary-feedback-max-seconds must be >= 0")
        return 2
    open_loop_state = _load_open_loop_state(args.state_file)
    round_index = 0
    should_stop = False

    def _handle_signal(_signum: int, _frame: object) -> None:
        nonlocal should_stop
        should_stop = True

    signal.signal(signal.SIGINT, _handle_signal)
    signal.signal(signal.SIGTERM, _handle_signal)

    collect_item_results = (
        (not _open_loop_mode_active()) or args.dry_run or args.open_loop_max_rounds > 0
    )
    item_results: list[dict[str, object]] | None = [] if collect_item_results else None
    total_items = sum(len(items) for _, items in sync_plans)
    revisit_enabled = (
        not streaming_mode
        and (not feedback_forced_off)
        and not args.dry_run
        and args.revisit_incomplete_passes > 0
    )
    revisit_queue: collections.deque[_RevisitEntry] = collections.deque()
    revisit_active_keys: set[tuple[str, str]] = set()
    revisit_running_keys: set[tuple[str, str]] = set()
    revisit_lock = threading.Lock()
    revisit_cv = threading.Condition(revisit_lock)
    counters_lock = threading.Lock()
    revisit_worker_stop = threading.Event()
    revisit_worker_thread: threading.Thread | None = None
    revisit_sender = SpaceSyncSender(config=dataclasses.replace(sender.config))
    if hasattr(sender, "_pacing"):
        revisit_sender._pacing = sender._pacing
    current_primary_revisit_key: tuple[str, str] | None = None

    def _enqueue_revisit(
        *,
        source_file: Path,
        destination_host: str,
        remote_name: str,
        transfer_id_hex: str,
        prioritize: bool = False,
    ) -> None:
        revisit_key = (destination_host, remote_name)
        with revisit_lock:
            if revisit_key in revisit_active_keys:
                return
            entry = _RevisitEntry(
                source_file=source_file,
                destination_host=destination_host,
                remote_name=remote_name,
                transfer_id_hex=transfer_id_hex,
            )
            if prioritize:
                revisit_queue.appendleft(entry)
            else:
                revisit_queue.append(entry)
            revisit_active_keys.add(revisit_key)

    def _run_revisit_attempts(
        max_attempts: int,
        *,
        repair_sender: SpaceSyncSender | None = None,
    ) -> tuple[int, int]:
        nonlocal should_stop, sent_count, failed
        if not _feedback_mode_active_for_repairs():
            return 0, 0
        completed_transfers = 0
        retired_incomplete_transfers = 0
        attempts_remaining = max(0, max_attempts)
        sender_for_attempts = repair_sender or sender
        while attempts_remaining > 0 and not should_stop:
            with revisit_lock:
                if not revisit_queue:
                    break
                entry = revisit_queue.popleft()
                revisit_key = (entry.destination_host, entry.remote_name)
                if repair_sender is not None and current_primary_revisit_key == revisit_key:
                    revisit_queue.append(entry)
                    break  # Wait for the primary rather than spinning on this key.
                if not _feedback_mode_active_for_repairs(entry.destination_host):
                    revisit_queue.append(entry)
                    attempts_remaining -= 1
                    continue
                revisit_running_keys.add(revisit_key)
            destination_host = entry.destination_host
            remote_name = entry.remote_name
            attempts_remaining -= 1
            transfer_id_hex = entry.transfer_id_hex
            attempts = entry.attempts + 1
            try:
                transfer_id = bytes.fromhex(transfer_id_hex)
            except ValueError:
                transfer_id = b""
            if len(transfer_id) != 16:
                with counters_lock:
                    failed += 1
                retired_incomplete_transfers += 1
                with revisit_lock:
                    revisit_active_keys.discard(revisit_key)
                    revisit_running_keys.discard(revisit_key)
                continue
            source_file = entry.source_file
            try:
                try:
                    if repair_sender is not None:
                        _sync_revisit_sender_mode(destination_host)
                    result = sender_for_attempts.send_file(
                        file_path=source_file,
                        destination_host=destination_host,
                        destination_port=args.dest_port,
                        remote_name=remote_name,
                        stop_requested=lambda: (
                            should_stop
                            or (repair_sender is not None and revisit_worker_stop.is_set())
                        ),
                        transfer_id=transfer_id,
                        send_initial_data=False,
                        max_repair_rounds_override=args.revisit_max_rounds_per_pass,
                        max_feedback_seconds_override=0.0,
                        max_feedback_total_rounds_override=0,
                    )
                except (OSError, ValueError) as exc:
                    print(f"ssync: revisit failed for {source_file}: {exc}", file=sys.stderr)
                    result = SendResult("", 0, completed=False, outcome="failed")
                if (
                    repair_sender is not None
                    and revisit_worker_stop.is_set()
                    and not should_stop
                    and _outcome(result) == "cancelled"
                ):
                    with revisit_lock:
                        revisit_queue.appendleft(entry)
                    break  # The main thread will drain interrupted work after joining.
                status = "revisit-sent" if _transmission_complete(result) else "revisit-incomplete"
                item_result = {
                    "status": status,
                    "source": str(source_file),
                    "destination": f"{destination_host}:{remote_name}",
                    "transfer_id": result.transfer_id_hex,
                    "chunks": result.total_chunks,
                    "repaired": result.repaired_chunks,
                    "rounds": result.repair_rounds,
                    "completed": result.completed,
                    "outcome": _outcome(result),
                    "revisit_attempt": attempts,
                }
                if item_results is not None:
                    item_results.append(item_result)
                if args.verbose and not args.json_output:
                    print(
                        f"[{status}] {source_file} -> {destination_host}:{remote_name} "
                        f"completed={result.completed} attempt={attempts}"
                    )
                if _transmission_complete(result):
                    with counters_lock:
                        sent_count += 1
                    completed_transfers += 1
                    with revisit_lock:
                        revisit_active_keys.discard(revisit_key)
                    continue
                if _outcome(result) in {
                    "failed",
                    "cancelled",
                    "hash_mismatch",
                    "network_error",
                    "refused",
                    "superseded",
                }:
                    with counters_lock:
                        failed += 1
                    with revisit_lock:
                        revisit_active_keys.discard(revisit_key)
                    retired_incomplete_transfers += 1
                    continue
                made_feedback_progress = (
                    int(getattr(result, "repair_rounds", 0)) > 0
                    or int(getattr(result, "repaired_chunks", 0)) > 0
                )
                if not made_feedback_progress:
                    with revisit_lock:
                        revisit_queue.append(entry)
                    continue
                if attempts >= args.revisit_incomplete_passes:
                    with counters_lock:
                        failed += 1
                    retired_incomplete_transfers += 1
                    with revisit_lock:
                        revisit_active_keys.discard(revisit_key)
                    continue
                entry.attempts = attempts
                with revisit_lock:
                    revisit_queue.append(entry)
            finally:
                # Keep the path reserved through outcome classification, queue
                # updates and output. A later primary must not see stale active work.
                with revisit_cv:
                    revisit_running_keys.discard(revisit_key)
                    revisit_cv.notify_all()
        return completed_transfers, retired_incomplete_transfers

    def _start_revisit_worker() -> None:
        nonlocal revisit_worker_thread
        if not revisit_enabled or revisit_worker_thread is not None:
            return
        revisit_worker_stop.clear()

        def _worker() -> None:
            while not revisit_worker_stop.is_set() and not should_stop:
                _run_revisit_attempts(1, repair_sender=revisit_sender)
                time.sleep(_REVISIT_WORKER_POLL_INTERVAL_S)

        revisit_worker_thread = threading.Thread(
            target=_worker,
            name="ssync-sync-revisit-worker",
            daemon=True,
        )
        revisit_worker_thread.start()

    def _stop_revisit_worker() -> None:
        nonlocal revisit_worker_thread
        if revisit_worker_thread is None:
            return
        revisit_worker_stop.set()
        revisit_worker_thread.join()
        revisit_worker_thread = None

    def _reserve_primary_path(source_file: Path, destination_host: str, remote_name: str) -> bool:
        nonlocal current_primary_revisit_key, failed
        if not revisit_enabled:
            return True
        key = destination_host, remote_name
        with revisit_cv:
            while key in revisit_running_keys and not should_stop:
                revisit_cv.wait(timeout=0.05)
            if should_stop:
                return False
            # A queued predecessor must never overwrite this item's destination.
            predecessors = [
                entry
                for entry in revisit_queue
                if (entry.destination_host, entry.remote_name) == key
                and entry.source_file != source_file
            ]
            for entry in predecessors:
                revisit_queue.remove(entry)
            if predecessors:
                revisit_active_keys.discard(key)
                with counters_lock:
                    failed += len(predecessors)
            current_primary_revisit_key = key
            return True

    _start_checksum_prefetch_worker()

    try:
        while True:
            round_index += 1
            for destination_host, items in sync_plans:
                if round_index > 1 and not _open_loop_mode_active(destination_host):
                    continue
                ordered_items = (
                    _order_items_for_open_loop(
                        items,
                        destination_host=destination_host,
                        destination_port=args.dest_port,
                        counts=open_loop_state,
                    )
                    if _open_loop_mode_active(destination_host)
                    else items
                )
                for source_file, remote_name in ordered_items:
                    harvest_streaming()
                    if should_stop or not _reserve_primary_path(
                        source_file, destination_host, remote_name
                    ):
                        break
                    remote_info = None
                    if should_query_destination:
                        session = sessions.get(destination_host)
                        try:
                            if session is not None and not session.retire_path(remote_name):
                                break
                            remote_info = sender.query_remote_file(
                                destination_host=destination_host,
                                destination_port=args.dest_port,
                                remote_name=remote_name,
                                include_checksum=args.checksum,
                            )
                        except (TimeoutError, ValueError):
                            remote_info = None

                    if args.skip_unchanged and _is_unchanged(
                        source_file,
                        remote_info,
                        checksum=args.checksum,
                    ):
                        with revisit_lock:
                            current_primary_revisit_key = None
                        status = "skipped"
                        skipped_count += 1
                        item_result = {
                            "status": status,
                            "source": str(source_file),
                            "destination": f"{destination_host}:{remote_name}",
                            "completed": True,
                        }
                    elif args.dry_run:
                        status = "would-send"
                        dry_run_count += 1
                        item_result = {
                            "status": status,
                            "source": str(source_file),
                            "destination": f"{destination_host}:{remote_name}",
                            "completed": True,
                        }
                    else:
                        if not streaming_mode:
                            _start_revisit_worker()
                        try:
                            prefetched_checksum = _get_prefetched_checksum(source_file)
                            if prefetched_checksum is not None:
                                result = primary_send(
                                    file_path=source_file,
                                    destination_host=destination_host,
                                    destination_port=args.dest_port,
                                    remote_name=remote_name,
                                    stop_requested=lambda: should_stop,
                                    max_feedback_seconds_override=args.primary_feedback_max_seconds,
                                    max_feedback_total_rounds_override=args.primary_feedback_max_rounds,
                                    local_sha256_override=prefetched_checksum,
                                )
                            else:
                                result = primary_send(
                                    file_path=source_file,
                                    destination_host=destination_host,
                                    destination_port=args.dest_port,
                                    remote_name=remote_name,
                                    stop_requested=lambda: should_stop,
                                    max_feedback_seconds_override=args.primary_feedback_max_seconds,
                                    max_feedback_total_rounds_override=args.primary_feedback_max_rounds,
                                )
                        except (OSError, ValueError) as exc:
                            print(
                                f'ssync: send_files failed to open "{source_file}": {exc}',
                                file=sys.stderr,
                            )
                            result = SendResult("", 0, completed=False, outcome="failed")
                        finally:
                            with revisit_lock:
                                current_primary_revisit_key = None
                        status = "sent" if _transmission_complete(result) else "incomplete"
                        if _outcome(result) == "streaming":
                            pass
                        elif not _transmission_complete(result):
                            if revisit_enabled and _outcome(result) not in {"failed", "cancelled"}:
                                _enqueue_revisit(
                                    source_file=source_file,
                                    destination_host=destination_host,
                                    remote_name=remote_name,
                                    transfer_id_hex=result.transfer_id_hex,
                                    prioritize=True,
                                )
                            else:
                                failed += 1
                        else:
                            sent_count += 1
                        item_result = {
                            "status": status,
                            "source": str(source_file),
                            "destination": f"{destination_host}:{remote_name}",
                            "transfer_id": result.transfer_id_hex,
                            "chunks": result.total_chunks,
                            "repaired": result.repaired_chunks,
                            "rounds": result.repair_rounds,
                            "completed": result.completed,
                            "outcome": _outcome(result),
                        }
                        if _outcome(result) == "streaming":
                            pending_entries.append(
                                (*pending_handles.pop(result.transfer_id_hex), item_result)
                            )
                        if _open_loop_mode_active(destination_host):
                            key = _retransmission_key(
                                destination_host=destination_host,
                                destination_port=args.dest_port,
                                remote_name=remote_name,
                            )
                            open_loop_state[key] = open_loop_state.get(key, 0) + 1
                            _save_open_loop_state(args.state_file, open_loop_state)

                    if item_results is not None:
                        item_results.append(item_result)
                    if args.verbose and not args.json_output:
                        print(
                            f"[{status}] {source_file} -> {destination_host}:{remote_name} "
                            f"completed={item_result.get('completed', False)}"
                        )

            harvest_streaming()
            if args.dry_run:
                break
            if should_stop:
                break
            if not _open_loop_mode_active():
                break
            if args.open_loop_max_rounds > 0 and round_index >= args.open_loop_max_rounds:
                break
    finally:
        _stop_revisit_worker()
        _stop_checksum_prefetch_worker()
    for session in sessions.values():
        if not should_stop:
            session.finish_fallbacks(
                args.revisit_incomplete_passes, args.revisit_max_rounds_per_pass
            )
        session.close(cancel=should_stop)
    for _session, handle, pending_entry in pending_entries:
        result = handle.wait()
        sent_count += int(result.transmission_complete)
        failed += int(not result.transmission_complete)
        pending_entry.update(
            status="sent" if result.transmission_complete else "incomplete",
            repaired=result.repaired_chunks,
            rounds=result.repair_rounds,
            completed=result.completed,
            outcome=result.outcome,
        )
    if revisit_enabled and not should_stop:
        idle_passes = 0
        while True:
            with revisit_lock:
                queue_size = len(revisit_queue)
            if queue_size <= 0:
                break
            completed_now, retired_now = _run_revisit_attempts(queue_size)
            if completed_now == 0 and retired_now == 0:
                idle_passes += 1
                if idle_passes > args.revisit_incomplete_passes:
                    break
                time.sleep(_REVISIT_WORKER_POLL_INTERVAL_S)
            else:
                idle_passes = 0
    with revisit_lock:
        remaining_revisits = len(revisit_active_keys)
        revisit_queue.clear()
        revisit_active_keys.clear()
        assert not revisit_running_keys
    if remaining_revisits:
        failed += remaining_revisits

    if should_stop:
        failed = max(1, failed)
    if failed:
        if args.json_output:
            print(
                json.dumps(
                    {
                        "summary": {
                            "files": total_items,
                            "incomplete": failed,
                            "sent": sent_count,
                            "skipped": skipped_count,
                            "would_send": dry_run_count,
                            "success": False,
                        },
                        "results": item_results if item_results is not None else [],
                        "results_limited": item_results is None,
                    }
                )
            )
        else:
            print(f"sync completed with {failed} incomplete transfer(s)")
        return 130 if should_stop else 1
    if args.json_output:
        print(
            json.dumps(
                {
                    "summary": {
                        "files": total_items,
                        "incomplete": 0,
                        "sent": sent_count,
                        "skipped": skipped_count,
                        "would_send": dry_run_count,
                        "success": True,
                    },
                    "results": item_results if item_results is not None else [],
                    "results_limited": item_results is None,
                }
            )
        )
    else:
        print(
            "sync complete: "
            f"files={total_items} sent={sent_count} skipped={skipped_count} "
            f"would_send={dry_run_count}"
        )
    return 0


def _monitor_control_socket(args: argparse.Namespace) -> Path | None:
    if getattr(args, "control_socket", None) is not None:
        return Path(args.control_socket)
    if getattr(args, "node_port", None) is not None:
        from .node_control import find_control_socket

        return find_control_socket(int(args.node_port))
    return None


def _run_monitor(args: argparse.Namespace) -> int:
    try:
        from .monitor import run_monitor_tui
    except ModuleNotFoundError as exc:
        if exc.name not in {"textual", "rich"}:
            raise
        print(
            "monitor error: Textual is required for the ground monitor. "
            "Install ssync with the 'ground' extra (ssync[ground]).",
            file=sys.stderr,
        )
        return 2

    try:
        return run_monitor_tui(
            output_dir=args.output_dir,
            refresh_interval_s=args.refresh_interval_s,
            monitor_ipc_socket=(
                args.monitor_ipc_socket or _default_monitor_ipc_socket_for_dir(args.output_dir)
            ),
            control_socket=_monitor_control_socket(args),
        )
    except KeyboardInterrupt:
        return 0


def _main(argv: list[str] | None = None) -> int:
    argv = argv if argv is not None else sys.argv[1:]
    if argv and argv[0] == "node":
        from .node_cli import main as node_main

        return node_main(argv[1:])
    if argv and argv[0] == "bench":
        from .bench import main as bench_main

        return bench_main(argv[1:])
    if argv and argv[0] == "lab":
        from .lab import main as lab_main

        return lab_main(argv[1:])
    if argv == ["--version"]:
        from importlib.metadata import version

        print(f"ssync {version('ssync')}")
        return 0
    if argv and argv[0] == "config":
        command = argv[1] if len(argv) > 1 else "sync"
        defaults = load_cli_config_defaults(command)
        parser = (
            _build_ssyncd_parser(defaults)
            if command in {"server", "ssyncd"}
            else _build_rsync_parser(defaults)
            if command == "sync"
            else _build_parser(defaults)
        )
        selected = parser
        if command not in {"server", "ssyncd", "sync"}:
            for action in parser._actions:
                if isinstance(action, argparse._SubParsersAction):
                    selected = action.choices[command]
                    break
        values = {
            a.dest: a.default for a in selected._actions if a.dest != "help" and a.option_strings
        }
        print(json.dumps(values, default=str, indent=2, sort_keys=True))
        return 0
    if argv and argv[0] == "sync":
        print("sync error: 'ssync sync' is deprecated; use 'ssync <sources> <destination>'")
        return 2
    subcommands = {"receive", "server", "ssyncd", "send", "monitor"}
    cmd = detect_cli_command(argv)
    config_defaults: dict[str, Any] | None = None
    if cmd is not None:
        try:
            config_defaults = load_cli_config_defaults(cmd)
        except ValueError as exc:
            print(f"config error: {exc}", file=sys.stderr)
            return 2
    if argv and argv[0] in subcommands:
        parser = _build_parser(config_defaults)
        args = parser.parse_args(argv)
    else:
        parser = _build_rsync_parser(config_defaults)
        args = parser.parse_args(argv)
        args.command = "sync"
    _configure_logging(args.log_level)
    if args.command == "receive":
        return _run_receiver(args)
    if args.command in {"server", "ssyncd"}:
        return _run_server(args)
    if args.command == "send":
        return _run_sender(args)
    if args.command == "sync":
        return _run_sync(args)
    if args.command == "monitor":
        return _run_monitor(args)
    parser.print_help()
    return 1


def _ssyncd_main(argv: list[str] | None = None) -> int:
    argv = argv if argv is not None else sys.argv[1:]
    try:
        config_defaults = load_cli_config_defaults("ssyncd")
    except ValueError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2
    if argv == ["--version"]:
        return _main(["--version"])
    parser = _build_ssyncd_parser(config_defaults)
    args = parser.parse_args(argv)
    _configure_logging(args.log_level)
    return _run_server(args)


def main(argv: list[str] | None = None) -> int:
    try:
        return _main(argv)
    except (OSError, ValueError) as exc:
        print(f"ssync: {exc}", file=sys.stderr)
        return 2


def ssyncd_main(argv: list[str] | None = None) -> int:
    try:
        return _ssyncd_main(argv)
    except (OSError, ValueError) as exc:
        print(f"ssyncd: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
