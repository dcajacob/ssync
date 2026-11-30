"""`ssyncd`: the always-on node at one end of a link.

    ssyncd --peer HOST[:PORT] [--root DIR]

With nothing but a peer, the node uses two directories under its root
(under ``--root``, ``$SSYNC_ROOT``, ``$STATE_DIRECTORY``, or ``~/ssync``):

    outbox/   every file here is sent to the peer, with no client needed;
              the peer may also list it, and get, take and delete files in it
    inbox/    files from the peer land here

Each can be put elsewhere (``--inbox DIR``) or switched off (``--no-inbox``).
The ``ssync`` command talks to a running node through its control socket.
"""

from __future__ import annotations

import argparse
import logging
import math
import os
import signal
import socket
import sys
import threading
from pathlib import Path
from typing import Any

from .checksums import checksum_type_named
from .config_file import load_cli_config_defaults
from .fec import parse_fec_spec
from .node_control import ControlServer, default_control_socket
from .types import DEFAULT_CHUNK_SIZE, DEFAULT_DSCP, SenderConfig, dscp_named

DEFAULT_PORT = 9000
DIRECTORIES = ("inbox", "outbox")


def default_root() -> Path:
    return Path(
        os.environ.get("SSYNC_ROOT") or os.environ.get("STATE_DIRECTORY") or Path.home() / "ssync"
    )


def parse_peer(value: str) -> tuple[str, int]:
    if value.startswith("["):
        host, sep, rest = value[1:].partition("]")
        if not sep or not host:
            raise argparse.ArgumentTypeError("expected HOST or HOST:PORT")
        if rest == "":
            port = str(DEFAULT_PORT)
        elif rest.startswith(":"):
            port = rest[1:]
        else:
            raise argparse.ArgumentTypeError("expected HOST or HOST:PORT")
    elif value.count(":") > 1:
        # Bare IPv6 address with no port.
        host, port = value, str(DEFAULT_PORT)
    else:
        host, colon, port = value.rpartition(":")
        if not colon:
            host, port = value, str(DEFAULT_PORT)
    if not host or not port.isdigit() or not 0 < int(port) < 65536:
        raise argparse.ArgumentTypeError("expected HOST or HOST:PORT")
    return host, int(port)


def _dscp(text: str) -> int:
    try:
        return dscp_named(text)
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


def _fec(text: str) -> str:
    try:
        return parse_fec_spec(text).name
    except ValueError as exc:
        raise argparse.ArgumentTypeError(str(exc)) from None


def build_parser(defaults: dict[str, Any] | None = None) -> argparse.ArgumentParser:
    d = defaults or {}
    parser = argparse.ArgumentParser(
        prog="ssyncd",
        description="Run the ssync node: send the outbox, fill the inbox, answer the peer.",
    )
    parser.add_argument("--version", action="store_true", help="Print the version and exit")
    parser.add_argument(
        "--config",
        type=Path,
        help="Read settings only from this TOML file (e.g. /etc/ssync/node.toml)",
    )
    peer_default = d.get("peer")
    parser.add_argument(
        "--peer",
        type=parse_peer,
        default=peer_default,
        help=f"The node at the other end of the link, HOST or HOST:PORT (port {DEFAULT_PORT})",
    )
    parser.add_argument("--bind-host", default=d.get("bind_host", "0.0.0.0"))
    parser.add_argument("--bind-port", type=int, default=d.get("bind_port", DEFAULT_PORT))
    parser.add_argument(
        "--root",
        type=Path,
        default=d.get("root"),
        help="Directory holding inbox/ and outbox/ ($SSYNC_ROOT, $STATE_DIRECTORY, or ~/ssync)",
    )
    purposes = {
        "inbox": "Files from the peer land here",
        "outbox": "Every file here is sent to the peer, which may also browse it",
    }
    for name in DIRECTORIES:
        group = parser.add_mutually_exclusive_group()
        group.add_argument(
            f"--{name}",
            type=Path,
            default=d.get(name),
            help=f"{purposes[name]} (default: ROOT/{name})",
        )
        group.add_argument(
            f"--no-{name}",
            dest=name,
            action="store_const",
            const=False,
            help=f"Run without the {name}",
        )
    parser.add_argument(
        "--outbox-prefix",
        default=d.get("outbox_prefix", ""),
        help="Directory in the peer's inbox that outbox files land in",
    )
    parser.add_argument(
        "--allow-browse",
        action=argparse.BooleanOptionalAction,
        default=d.get("allow_browse", True),
        help="Let the peer list the outbox and get files from it (default: allowed)",
    )
    parser.add_argument(
        "--allow-delete",
        action=argparse.BooleanOptionalAction,
        default=d.get("allow_delete", True),
        help="Let the peer also delete and take outbox files (default: allowed)",
    )
    parser.add_argument(
        "--allow-anywhere",
        action=argparse.BooleanOptionalAction,
        default=d.get("allow_anywhere", False),
        help=(
            "Let absolute paths (ssync :/any/path) reach any file this node can read "
            "or write. Both nodes must allow it (default: not allowed)"
        ),
    )
    parser.add_argument(
        "--open-loop-passes",
        type=int,
        default=d.get("open_loop_passes", 10),
        help=(
            "Times to send an outbox file that nobody confirms (a one-way link); "
            "each pass fills holes left by the last. 0: until confirmed"
        ),
    )
    parser.add_argument(
        "--pass-interval-s",
        type=float,
        default=d.get("pass_interval_s", 30.0),
        help="Wait between passes of the same unconfirmed file",
    )
    parser.add_argument(
        "--max-repair-rounds",
        type=int,
        default=d.get("max_repair_rounds", 0),
        help="Give up repairing a file after this many requests; 0 (default): never",
    )
    parser.add_argument(
        "--max-data-rate-bps",
        type=int,
        default=d.get("max_data_rate_bps", 0),
        help="Cap on file data sent to the peer, in bits per second; 0: no cap",
    )
    parser.add_argument(
        "--dscp",
        type=_dscp,
        default=d.get("dscp", DEFAULT_DSCP),
        metavar="CLASS",
        help="DiffServ class on every packet sent: le (default; bulk, gives way "
        "to other traffic), cs1, none, or a number from 0 to 63",
    )
    parser.add_argument(
        "--chunk-size",
        type=int,
        default=d.get("chunk_size", DEFAULT_CHUNK_SIZE),
        help="File bytes per packet; the packet must fit the path MTU",
    )
    parser.add_argument(
        "--checksum-type",
        choices=("sha256", "crc32", "none"),
        default=d.get("checksum_type", "sha256"),
    )
    parser.add_argument(
        "--fec",
        type=_fec,
        default=d.get("fec", "none"),
        metavar="SPEC",
        help="Optional packet-level FEC: none (default), xor (xor:16), "
        "light (rs:32+4), medium (rs:32+8), heavy (rs:16+8), extreme (rs:16+16), "
        "or custom rs:K+M / xor:K",
    )
    parser.add_argument(
        "--hash-first",
        action=argparse.BooleanOptionalAction,
        default=d.get("hash_first", False),
        help="Hash each file before sending it rather than while sending",
    )
    parser.add_argument(
        "--auto-list",
        action=argparse.BooleanOptionalAction,
        default=d.get("auto_list", True),
        help="Fetch the peer's listing once the link is two-way",
    )
    parser.add_argument(
        "--wait-for-pass",
        action=argparse.BooleanOptionalAction,
        default=d.get("wait_for_pass", True),
        help="Start silent (the default): transmit nothing until `ssync pass start`, "
        "or until its peer calls (a peer with a pass open is always answered). With "
        "--no-wait-for-pass the node transmits whenever it has something to send",
    )
    parser.add_argument("--control-socket", type=Path, default=d.get("control_socket"))
    parser.add_argument(
        "--control-group",
        default=d.get("control_group"),
        help="Let members of this group use the control socket (default: owner only)",
    )
    parser.add_argument(
        "--log-level",
        default=d.get("log_level", "INFO"),
        choices=["CRITICAL", "ERROR", "WARNING", "INFO", "DEBUG"],
    )
    return parser


def resolve_directories(args: argparse.Namespace) -> dict[str, Path | None]:
    """The node's directories (inbox, outbox): given, defaulted under the root, or off."""
    root = args.root if args.root is not None else default_root()
    chosen: dict[str, Path | None] = {}
    for name in DIRECTORIES:
        value = getattr(args, name)
        if value is False:
            chosen[name] = None
            continue
        path = Path(value) if value is not None else root / name
        path.mkdir(mode=0o700, parents=True, exist_ok=True)
        chosen[name] = path
    return chosen


def parse_args(argv: list[str]) -> argparse.Namespace:
    # `--config FILE` picks the file the defaults come from.
    pre = argparse.ArgumentParser(add_help=False)
    pre.add_argument("--config", type=Path)
    known, _ = pre.parse_known_args(argv)
    defaults = load_cli_config_defaults("node", explicit=known.config)
    return build_parser(defaults).parse_args(argv)


def main(argv: list[str] | None = None) -> int:
    argv = sys.argv[1:] if argv is None else argv
    if "--version" in argv:
        from importlib.metadata import version

        print(f"ssync {version('ssync')}")
        return 0
    try:
        args = parse_args(argv)
    except ValueError as exc:
        print(f"config error: {exc}", file=sys.stderr)
        return 2
    if args.version:
        from importlib.metadata import version

        print(f"ssync {version('ssync')}")
        return 0
    if args.peer is None:
        print(
            "ssyncd: a peer is required (--peer HOST, or peer = ... in the config)",
            file=sys.stderr,
        )
        return 2
    return run(args)


def run(args: argparse.Namespace) -> int:
    from .node import Node, NodeConfig

    logging.basicConfig(
        level=getattr(logging, args.log_level),
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    if (
        args.open_loop_passes < 0
        or not math.isfinite(args.pass_interval_s)
        or args.pass_interval_s < 0
        or args.max_repair_rounds < 0
    ):
        print(
            "ssyncd: --open-loop-passes, --pass-interval-s and --max-repair-rounds must be >= 0",
            file=sys.stderr,
        )
        return 2
    if not 0 <= args.bind_port <= 65535:
        print("ssyncd: --bind-port must be between 0 and 65535", file=sys.stderr)
        return 2
    if not 1 <= args.chunk_size <= 65475:
        print("ssyncd: --chunk-size must be between 1 and 65475", file=sys.stderr)
        return 2
    if args.max_data_rate_bps < 0:
        print("ssyncd: --max-data-rate-bps must be >= 0", file=sys.stderr)
        return 2
    stop = threading.Event()
    for signum in (signal.SIGINT, signal.SIGTERM):
        signal.signal(signum, lambda *_: stop.set())
    node: Node | None = None
    control: ControlServer | None = None
    # Exit status tells a supervisor what to do: 0 stopped on request, 1 failed
    # and is worth restarting, 2 misconfigured (restarting will not help).
    try:
        directories = resolve_directories(args)
        config = NodeConfig(
            peer=args.peer,
            bind_host=args.bind_host,
            bind_port=args.bind_port,
            inbox_dir=directories["inbox"],
            outbox_dir=directories["outbox"],
            allow_browse=args.allow_browse,
            outbox_remote_prefix=args.outbox_prefix,
            outbox_open_loop_passes=args.open_loop_passes,
            outbox_pass_interval_s=args.pass_interval_s,
            auto_list=args.auto_list,
            wait_for_pass=args.wait_for_pass,
            allow_delete=args.allow_delete,
            allow_anywhere=args.allow_anywhere,
            sender=SenderConfig(
                chunk_size=args.chunk_size,
                max_data_rate_bps=args.max_data_rate_bps,
                dscp=args.dscp,
                max_repair_rounds=args.max_repair_rounds,
                checksum_type=checksum_type_named(args.checksum_type),
                hash_while_sending=not args.hash_first,
                fec=args.fec,
            ),
        )
        node = Node(config)  # resolves the peer's name
        node.start()
        control_path = args.control_socket or default_control_socket(node.endpoint.bind_port)
        control = ControlServer(node, control_path, group=args.control_group)
        control.start()
    except ValueError as exc:
        if control is not None:
            control.stop()
        if node is not None:
            node.stop()
        print(f"ssyncd: {exc}", file=sys.stderr)
        return 2
    except socket.gaierror as exc:  # may clear up (name service not ready yet): retry
        if control is not None:
            control.stop()
        if node is not None:
            node.stop()
        print(
            f"ssyncd: cannot resolve the peer {args.peer[0]}: {exc.strerror or exc}",
            file=sys.stderr,
        )
        return 1
    except OSError as exc:
        if control is not None:
            control.stop()
        if node is not None:
            node.stop()
        print(f"ssyncd: {exc}", file=sys.stderr)
        return 1
    print(
        f"node on port {node.endpoint.bind_port}, peer {args.peer[0]}:{args.peer[1]}, "
        f"control {control_path}",
        flush=True,
    )
    for name, path in directories.items():
        print(f"  {name}: {path if path is not None else 'off'}", flush=True)
    notify_service("READY=1\nSTATUS=running")
    failed = False
    try:
        while not stop.wait(0.5):
            failure = node.endpoint.failure or (
                node.endpoint.receiver.failure if node.endpoint.receiver else None
            )
            if failure is not None:
                print(f"ssyncd: stopped after a failure: {failure}", file=sys.stderr)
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
