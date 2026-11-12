"""`ssync node`: run the always-on node, and talk to a running one.

    ssync node run --peer HOST:PORT [--incoming DIR] [--export DIR] [--outbox DIR]
    ssync node status | ls [PATH] | get PATH [--now] | cancel PATH | queue | push FILE

Client commands find the node by its control socket, which defaults from the
node's port (``--port``, 9000) or is given with ``--control-socket``.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import signal
import socket
import sys
import threading
from pathlib import Path
from typing import Any

from .checksums import checksum_type_named
from .config_file import load_cli_config_defaults
from .node_control import (
    ControlError,
    ControlServer,
    call,
    default_control_socket,
    find_control_socket,
)
from .types import DEFAULT_CHUNK_SIZE, SenderConfig


def _peer(value: str) -> tuple[str, int]:
    host, _, port = value.rpartition(":")
    if not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise argparse.ArgumentTypeError("expected HOST:PORT")
    return host, int(port)


def build_parser(defaults: dict[str, Any] | None = None) -> argparse.ArgumentParser:
    d = defaults or {}
    parser = argparse.ArgumentParser(prog="ssync node", description=__doc__.split("\n\n")[0])
    parser.add_argument(
        "--config",
        type=Path,
        help="Read settings only from this TOML file (e.g. /etc/ssync/node.toml)",
    )
    commands = parser.add_subparsers(dest="node_command", required=True)

    def locate(sub: argparse.ArgumentParser) -> None:
        sub.add_argument("--port", type=int, default=d.get("bind_port", 9000))
        sub.add_argument("--control-socket", type=Path, default=d.get("control_socket"))
        sub.add_argument("--json", dest="json_output", action="store_true")

    run = commands.add_parser("run", help="Run the node until stopped")
    peer_default = d.get("peer")
    run.add_argument(
        "--peer",
        type=_peer,
        default=_peer(peer_default) if isinstance(peer_default, str) else None,
        required=peer_default is None,
        help="The node at the other end of the link, HOST:PORT",
    )
    run.add_argument("--bind-host", default=d.get("bind_host", "0.0.0.0"))
    run.add_argument("--bind-port", type=int, default=d.get("bind_port", 9000))
    run.add_argument(
        "--incoming",
        type=Path,
        default=d.get("incoming"),
        help="Accept files from the peer into this directory",
    )
    run.add_argument(
        "--export",
        type=Path,
        default=d.get("export"),
        help="Let the peer list and get files from this directory",
    )
    run.add_argument(
        "--outbox",
        type=Path,
        default=d.get("outbox"),
        help="Keep sending every file in this directory to the peer",
    )
    run.add_argument(
        "--outbox-prefix",
        default=d.get("outbox_prefix", ""),
        help="Directory on the peer that outbox files land in",
    )
    run.add_argument(
        "--open-loop-passes",
        type=int,
        default=d.get("open_loop_passes", 10),
        help=(
            "Times to send an outbox file that nobody confirms (a one-way link); "
            "each pass fills holes left by the last. 0: until confirmed"
        ),
    )
    run.add_argument(
        "--pass-interval-s",
        type=float,
        default=d.get("pass_interval_s", 30.0),
        help="Wait between passes of the same unconfirmed file",
    )
    run.add_argument(
        "--max-repair-rounds",
        type=int,
        default=d.get("max_repair_rounds", 0),
        help=(
            "Give up repairing a file after this many repair requests once its "
            "first pass is done; 0 (default): keep repairing while the peer asks"
        ),
    )
    run.add_argument("--max-data-rate-bps", type=int, default=d.get("max_data_rate_bps", 0))
    run.add_argument("--chunk-size", type=int, default=d.get("chunk_size", DEFAULT_CHUNK_SIZE))
    run.add_argument(
        "--checksum-type",
        choices=("sha256", "crc32", "none"),
        default=d.get("checksum_type", "sha256"),
    )
    run.add_argument("--hash-first", action="store_true", default=d.get("hash_first", False))
    run.add_argument(
        "--auto-list",
        action=argparse.BooleanOptionalAction,
        default=d.get("auto_list", True),
        help="Fetch the peer's listing once the link is two-way",
    )
    run.add_argument("--control-socket", type=Path, default=d.get("control_socket"))
    run.add_argument(
        "--control-group",
        default=d.get("control_group"),
        help="Let members of this group use the control socket (default: owner only)",
    )
    run.add_argument(
        "--log-level",
        default=d.get("log_level", "INFO"),
        choices=["CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"],
    )

    locate(commands.add_parser("status", help="Show the node, its link and its transfers"))
    ls = commands.add_parser("ls", help="List files the peer exports")
    ls.add_argument("path", nargs="?", default="")
    ls.add_argument("--flat", action="store_true", help="Do not descend into directories")
    ls.add_argument("--pattern", help="Only paths matching this glob")
    ls.add_argument("--cached", action="store_true", help="Show the last automatic listing")
    locate(ls)
    get = commands.add_parser("get", help="Ask the peer to send a file")
    get.add_argument("path")
    get.add_argument("--now", action="store_true", help="Send it ahead of everything else")
    get.add_argument("--save-as", help="Name to store it under")
    locate(get)
    cancel = commands.add_parser("cancel", help="Stop a file the peer is sending")
    cancel.add_argument("path")
    cancel.add_argument("--local", action="store_true", help="Stop a file this node is sending")
    locate(cancel)
    queue = commands.add_parser("queue", help="Files the peer is sending to this node")
    queue.add_argument("--local", action="store_true", help="Files this node is sending")
    locate(queue)
    push = commands.add_parser("push", help="Send a file to the peer now")
    push.add_argument("file", type=Path)
    push.add_argument("--as", dest="remote_name", help="Name on the peer")
    push.add_argument("--now", action="store_true", help="Send it ahead of everything else")
    locate(push)
    return parser


def main(argv: list[str]) -> int:
    # `--config FILE` may appear anywhere; it picks the file the defaults come from.
    pre = argparse.ArgumentParser(add_help=False)
    pre.add_argument("--config", type=Path)
    known, rest = pre.parse_known_args(argv)
    try:
        defaults = load_cli_config_defaults("node", explicit=known.config)
    except ValueError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2
    args = build_parser(defaults).parse_args(rest)
    if args.node_command == "run":
        return _run(args)
    return _client(args)


def _run(args: argparse.Namespace) -> int:
    from .node import Node, NodeConfig

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    if args.open_loop_passes < 0 or args.pass_interval_s < 0 or args.max_repair_rounds < 0:
        print(
            "ssync node: --open-loop-passes, --pass-interval-s and --max-repair-rounds "
            "must be >= 0",
            file=sys.stderr,
        )
        return 2
    sender = SenderConfig(
        chunk_size=args.chunk_size,
        max_data_rate_bps=args.max_data_rate_bps,
        max_repair_rounds=args.max_repair_rounds,
        checksum_type=checksum_type_named(args.checksum_type),
        hash_while_sending=not args.hash_first,
    )
    config = NodeConfig(
        peer=args.peer,
        bind_host=args.bind_host,
        bind_port=args.bind_port,
        incoming_dir=args.incoming,
        export_dir=args.export,
        outbox_dir=args.outbox,
        outbox_remote_prefix=args.outbox_prefix,
        outbox_open_loop_passes=args.open_loop_passes,
        outbox_pass_interval_s=args.pass_interval_s,
        auto_list=args.auto_list,
        sender=sender,
    )
    stop = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    node: Node | None = None
    # Exit status tells a supervisor what to do: 0 stopped on request, 1 failed
    # and is worth restarting, 2 misconfigured (restarting will not help).
    try:
        node = Node(config)  # resolves the peer's name
        node.start()
        control_path = args.control_socket or default_control_socket(node.endpoint.bind_port)
        control = ControlServer(node, control_path, group=args.control_group)
    except ValueError as exc:
        if node is not None:
            node.stop()
        print(f"ssync node: {exc}", file=sys.stderr)
        return 2
    except socket.gaierror as exc:  # may clear up (name service not ready yet): retry
        print(
            f"ssync node: cannot resolve the peer {args.peer[0]}: {exc.strerror or exc}",
            file=sys.stderr,
        )
        return 1
    except OSError as exc:
        if node is not None:
            node.stop()
        print(f"ssync node: {exc}", file=sys.stderr)
        return 1
    control.start()
    print(
        f"node on port {node.endpoint.bind_port}, peer {args.peer[0]}:{args.peer[1]}, "
        f"control {control_path}",
        flush=True,
    )
    notify_service("READY=1\nSTATUS=running")
    failed = False
    try:
        while not stop.wait(0.5):
            failure = node.endpoint.failure or (
                node.endpoint.receiver.failure if node.endpoint.receiver else None
            )
            if failure is not None:
                print(f"ssync node: stopped after a failure: {failure}", file=sys.stderr)
                failed = True
                break
    finally:
        notify_service("STOPPING=1")
        control.stop()
        node.stop()
    return 1 if failed else 0


def notify_service(state: str) -> bool:
    """Tell systemd (Type=notify) about the service; a no-op elsewhere."""
    target = os.environ.get("NOTIFY_SOCKET")
    if not target:
        return False
    address = "\0" + target[1:] if target.startswith("@") else target
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as sock:
            sock.sendto(state.encode(), address)
    except OSError:
        return False
    return True


def _client(args: argparse.Namespace) -> int:
    path = args.control_socket or find_control_socket(args.port)
    command = args.node_command
    request: dict[str, Any] = {"op": command}
    if command == "ls":
        request.update(
            path=args.path, recursive=not args.flat, pattern=args.pattern, cached=args.cached
        )
    elif command == "get":
        request.update(path=args.path, now=args.now, save_as=args.save_as)
    elif command == "cancel":
        request.update(path=args.path, local=args.local)
    elif command == "queue":
        request.update(local=args.local)
    elif command == "push":
        request.update(source=str(args.file.resolve()), remote_name=args.remote_name, now=args.now)
    try:
        answer = call(path, request)
    except ControlError as exc:
        print(f"ssync node {command}: {exc}", file=sys.stderr)
        return 1
    answer.pop("ok", None)
    if args.json_output:
        print(json.dumps(answer))
        return 0
    _print(command, answer)
    return 0


def _size(value: int) -> str:
    size = float(value)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} GB"


def _print(command: str, answer: dict[str, Any]) -> None:
    if command == "status":
        status = answer["status"]
        heard = status["peer_heard_s_ago"]
        print(f"node {status['node_id'][:8]} on port {status['bind_port']}")
        print(
            f"peer {status['peer']}: {status['link']}"
            + (f", heard {heard:.1f} s ago" if heard is not None else ", never heard")
        )
        print(f"sending {len(status['sending'])} file(s), receiving {status['receiving']}")
        for item in status["sending"]:
            done = item["sent_chunks"] * 100 // max(1, item["chunks"])
            print(f"  -> {item['path']}  {_size(item['size'])}  {done}%")
        if status["outbox_dir"]:
            counts: dict[str, int] = {}
            for item in status["outbox"]:
                state = item["state"]
                if state == "sent_unconfirmed" and not item.get("finished", True):
                    state = "unconfirmed, more passes due"
                counts[state] = counts.get(state, 0) + 1
            summary = ", ".join(f"{n} {state}" for state, n in sorted(counts.items()))
            print(f"outbox {status['outbox_dir']}: {summary or 'empty'}")
        if status["peer_listing_age_s"] is not None:
            print(
                f"peer listing: {status['peer_listing_files']} files, "
                f"{status['peer_listing_age_s']:.0f} s old"
            )
    elif command in {"ls", "queue"}:
        for item in answer["files"]:
            print(f"{_size(int(item.get('size', 0))):>10}  {item['path']}")
    elif command == "push":
        print(f"queued as transfer {answer['transfer_id'][:8]}")
    else:
        print("ok")
