"""Entry points: `ssync` (the client and tools) and `ssyncd` (the node).

ssync ...            move files between this node and its peer (client_cli)
ssync term           the interactive prompt
ssync monitor        watch transfers in a terminal dashboard
ssync lab            a local tc/netem test link
ssync bench          hashing and packet speed on this machine
ssync config         print the node's effective settings
ssyncd               run the node (daemon_cli)
"""

from __future__ import annotations

import argparse
import json
import logging
import math
import os
import sys
from pathlib import Path
from typing import Any

from .config_file import load_cli_config_defaults

TOOLS = ("monitor", "lab", "bench", "config", "term")
_GROUND_MIN_PYTHON = (3, 11)


def _check_ground_python(tool: str) -> int | None:
    if sys.version_info < _GROUND_MIN_PYTHON:
        found = f"{sys.version_info[0]}.{sys.version_info[1]}"
        req = f"{_GROUND_MIN_PYTHON[0]}.{_GROUND_MIN_PYTHON[1]}"
        print(
            f"{tool} error: ssync {tool} requires Python {req} or newer "
            f"(running Python {found}). ssyncd and the ssync client work on Python 3.9+.",
            file=sys.stderr,
        )
        return 2
    return None


def _default_monitor_ipc_socket_for_dir(base_dir: Path) -> Path:
    return base_dir / ".ssync-monitor.sock"


def _configure_logging(level_name: str) -> None:
    logging.basicConfig(
        level=getattr(logging, level_name.upper(), logging.WARNING),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )


def build_monitor_parser(defaults: dict[str, Any] | None = None) -> argparse.ArgumentParser:
    from .daemon_cli import DEFAULT_PORT

    d = defaults or {}
    parser = argparse.ArgumentParser(
        prog="ssync monitor", description="Watch the node's transfers and the peer's files"
    )
    parser.add_argument(
        "--config",
        type=Path,
        help="Read only this TOML config file instead of default locations",
    )
    parser.add_argument(
        "--output-dir",
        type=Path,
        default=d.get("output_dir"),
        help="Inbox to watch (default: the selected node's inbox)",
    )
    parser.add_argument(
        "--refresh-interval-s",
        type=float,
        default=d.get("refresh_interval_s", 0.5),
        help="Refresh interval in seconds",
    )
    parser.add_argument(
        "--monitor-ipc-socket",
        type=Path,
        default=d.get("monitor_ipc_socket"),
        help=argparse.SUPPRESS,
    )
    parser.add_argument(
        "--node-port",
        type=int,
        default=d.get("node_port"),
        help=f"Port of the running node, to show and act on the peer's files ({DEFAULT_PORT})",
    )
    parser.add_argument(
        "--control-socket",
        type=Path,
        default=d.get("control_socket"),
        help="Control socket of the running node (instead of --node-port)",
    )
    parser.add_argument(
        "--log-level",
        default=d.get("log_level", os.getenv("SSYNC_LOG_LEVEL", "WARNING")),
        choices=["CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"],
    )
    return parser


def _monitor_control_socket(args: argparse.Namespace) -> Path | None:
    from .daemon_cli import DEFAULT_PORT
    from .node_control import find_control_socket

    if getattr(args, "control_socket", None) is not None:
        return Path(args.control_socket)
    if getattr(args, "node_port", None) is not None:
        return find_control_socket(int(args.node_port))
    # Not told which node: use the default one when it is running.
    default = find_control_socket(DEFAULT_PORT)
    return default if default.exists() else None


def _run_monitor(args: argparse.Namespace) -> int:
    blocked = _check_ground_python("monitor")
    if blocked is not None:
        return blocked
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

    if not math.isfinite(args.refresh_interval_s) or args.refresh_interval_s <= 0:
        print(
            "monitor error: --refresh-interval-s must be a positive finite number",
            file=sys.stderr,
        )
        return 2
    from .daemon_cli import default_root
    from .node_control import ControlError, call

    control = _monitor_control_socket(args)
    output_dir = args.output_dir
    ipc = args.monitor_ipc_socket
    if output_dir is None and control is not None:
        try:
            status = call(control, {"op": "status"}, timeout=3)["status"]
            if not status.get("inbox_dir"):
                raise ControlError("the selected node has no inbox")
            output_dir = Path(status["inbox_dir"])
            if ipc is None and status.get("monitor_ipc_socket"):
                ipc = Path(status["monitor_ipc_socket"])
        except ControlError as exc:
            print(f"monitor error: {exc}. Use --output-dir to select an inbox.", file=sys.stderr)
            return 2
    if output_dir is None:
        output_dir = default_root() / "inbox"
    try:
        return run_monitor_tui(
            output_dir=output_dir,
            refresh_interval_s=args.refresh_interval_s,
            monitor_ipc_socket=ipc or _default_monitor_ipc_socket_for_dir(output_dir),
            control_socket=control,
            follow_node_inbox=args.output_dir is None and control is not None,
            follow_node_ipc=args.monitor_ipc_socket is None
            and args.output_dir is None
            and control is not None,
        )
    except KeyboardInterrupt:
        return 0


def _print_config(argv: list[str]) -> int:
    """The node's settings after the config files are applied, as JSON."""
    from .daemon_cli import build_parser, default_root

    pre = argparse.ArgumentParser(prog="ssync config")
    pre.add_argument("--config", type=Path, help="Read only this TOML file")
    known = pre.parse_args(argv)
    parser = build_parser(load_cli_config_defaults("node", explicit=known.config))
    parsed = parser.parse_args([])
    values = {
        action.dest: getattr(parsed, action.dest)
        for action in parser._actions
        if action.option_strings and action.dest not in {"help", "version", "config"}
    }
    root = values["root"] or default_root()
    values["root"] = root
    for name in ("inbox", "outbox"):
        if values[name] is None:
            values[name] = Path(root) / name
    print(json.dumps(values, default=str, indent=2, sort_keys=True))
    return 0


def _main(argv: list[str] | None = None) -> int:
    argv = argv if argv is not None else sys.argv[1:]
    if argv == ["--version"]:
        from importlib.metadata import version

        print(f"ssync {version('ssync')}")
        return 0
    command = argv[0] if argv else None
    if command == "bench":
        from .bench import main as bench_main

        return bench_main(argv[1:])
    if command == "lab":
        blocked = _check_ground_python("lab")
        if blocked is not None:
            return blocked
        from .lab import main as lab_main

        return lab_main(argv[1:])
    if command == "config":
        return _print_config(argv[1:])
    if command == "monitor":
        pre = argparse.ArgumentParser(add_help=False)
        pre.add_argument("--config", type=Path)
        known, _ = pre.parse_known_args(argv[1:])
        args = build_monitor_parser(
            load_cli_config_defaults("monitor", explicit=known.config)
        ).parse_args(argv[1:])
        _configure_logging(args.log_level)
        return _run_monitor(args)
    from .client_cli import main as client_main

    return client_main(argv)


def main(argv: list[str] | None = None) -> int:
    try:
        return _main(argv)
    except (OSError, ValueError) as exc:
        print(f"ssync: {exc}", file=sys.stderr)
        return 2


def ssyncd_main(argv: list[str] | None = None) -> int:
    from .daemon_cli import main as daemon_main

    try:
        return daemon_main(argv)
    except (OSError, ValueError) as exc:
        print(f"ssyncd: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    raise SystemExit(main())
