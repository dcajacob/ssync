"""Rootless, two-network tc/netem lab with an interactive Textual dashboard.

The supervisor owns every network process. Terminal tabs are disposable views;
closing the launcher or requesting quit stops the workers and releases the networks.
No named namespaces, host interfaces, routes, or qdiscs are changed.
"""

from __future__ import annotations

import argparse
import ctypes
import dataclasses
import hashlib
import importlib.util
import json
import logging
import math
import os
import platform
import select
import shlex
import shutil
import signal
import subprocess
import sys
import tempfile
import threading
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import TYPE_CHECKING, Any, TextIO

from .fec import parse_fec_spec
from .frames import DATA_FIXED_STRUCT, HEADER_STRUCT
from .lab_catalog import (
    CycleTransfers,
    PayloadCache,
    receiver_payload_ready,
    receiver_target,
)
from .lab_cycle import LabCycle
from .lab_link import merge_options, parse_change, validate_change
from .lab_pacing import WIRE_OVERHEAD_BYTES, link_rate_bps
from .lab_payloads import random_file, select_payload, source_identity, tree_hash
from .lab_tmux import TmuxLab
from .output_dir import write_clear_request

if TYPE_CHECKING:
    from .monitor import MonitorApp

MODULE = "ssync.space_sync.lab"
NETNS_HELPER = Path("/usr/local/libexec/ssync-lab-netns")
TX_HOST, RX_HOST = "10.23.0.1", "10.23.0.2"
TX_IFACE, RX_IFACE = "ssync_tx", "ssync_rx"


def max_chunk_size(mtu: int) -> int:
    """The most file bytes one packet carries on a link without fragmenting."""
    return mtu - 20 - 8 - HEADER_STRUCT.size - DATA_FIXED_STRUCT.size


MAX_CHUNK_SIZE = max_chunk_size(1500)
PROFILES = {
    "clean": ("rate 50mbit", "rate 50mbit"),
    "leo_nominal": (
        "rate 50mbit delay 120ms 10ms distribution normal loss 0.2% corrupt 0.01%",
        "rate 256kbit delay 220ms 25ms distribution normal loss 1% corrupt 0.03%",
    ),
    "leo_stressed": (
        "rate 20mbit delay 180ms 30ms distribution normal loss 1.5% corrupt 0.05%",
        "rate 128kbit delay 320ms 60ms distribution normal loss 4% corrupt 0.1%",
    ),
    "open_loop_harsh": (
        "rate 8mbit delay 220ms 60ms distribution normal loss 4% corrupt 0.15%",
        "rate 64kbit delay 500ms 100ms distribution normal loss 20% corrupt 0.3%",
    ),
}

# Same impaired link, with a deliberately separate feedback-enabled profile.
PROFILES["leo_harsh"] = PROFILES["open_loop_harsh"]


@dataclasses.dataclass
class LabConfig:
    run_dir: str
    source: str
    ipc_socket: str
    profile: str
    down: list[str]
    up: list[str]
    seed: int
    rate_bps: int
    chunk_size: int
    feedback: bool
    timeout: float
    headless: bool
    adaptive_repair_window: bool = True
    adaptive_repair_timeout: bool = True
    streaming_repairs: bool = True
    repair_policy: str = "priority"
    repair_share: float = 0.10
    adaptive_feedback: bool = True
    uplink_loss_timeout_s: float = 5.0
    uplink_repeat_after_s: float = 30.0
    uplink_recovery_hold_s: float = 2.0
    # Run each side as a node endpoint (one port, beacons, requests, uplink);
    # otherwise the separate sender and receiver workers, for comparison.
    nodes: bool = True
    # With feedback off, repeat a trial's files until the receiver has them all
    # (the trial timeout still applies); otherwise one pass.
    open_loop_repeat: bool = True
    # MTU of the simulated link, for trying packets larger than Ethernet's.
    mtu: int = 1500
    # Optional packet-level FEC ("none", "xor", "light", "medium", "heavy",
    # "extreme", "rs:K+M", or "xor:K").
    fec: str = "none"

    @property
    def node_mode(self) -> bool:
        # Nodes need the persistent session sender.
        return self.nodes and self.streaming_repairs

    @property
    def effective_feedback(self) -> bool:
        return self.feedback and self.profile != "open_loop_harsh"

    @property
    def root(self) -> Path:
        return Path(self.run_dir)

    @classmethod
    def load(cls, root: Path) -> LabConfig:
        return cls(**json.loads((root / "config.json").read_text()))


def add_arguments(parser: argparse.ArgumentParser) -> None:
    parser.add_argument("--adaptive-feedback", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument("--uplink-loss-timeout-s", type=float, default=5.0)
    parser.add_argument("--uplink-repeat-after-s", type=float, default=30.0)
    parser.add_argument("--uplink-recovery-hold-s", type=float, default=2.0)
    parser.add_argument("--streaming-repairs", action=argparse.BooleanOptionalAction, default=True)
    parser.add_argument(
        "--nodes",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "Run each side as a node: one port, beacons, requests (get now, cancel, "
            "listing) and uplink. --no-nodes uses the separate sender and receiver "
            "workers, for comparison"
        ),
    )
    parser.add_argument("--repair-policy", choices=("priority", "weighted"), default="priority")
    parser.add_argument("--repair-share", type=float, default=0.10)
    parser.add_argument(
        "source", nargs="?", type=Path, help="File to send; default: generated demo"
    )
    parser.add_argument(
        "--profile", choices=PROFILES, default="clean", help="Link conditions (default: clean)"
    )
    parser.add_argument(
        "--adaptive-repair-window",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Size the repair window from live link bandwidth and delay (default: enabled)",
    )
    parser.add_argument(
        "--adaptive-repair-timeout",
        action=argparse.BooleanOptionalAction,
        default=True,
        help="Adapt repair retries to measured response delay and jitter (default: enabled)",
    )
    parser.add_argument(
        "--size-mib", type=int, default=16, help="Generated demo size (default: 16)"
    )
    parser.add_argument(
        "--rate-bps",
        type=int,
        default=0,
        help="Optional sender payload cap in bit/s (default: follow the live downlink; 0 = auto)",
    )
    parser.add_argument("--chunk-size", type=int, default=1200)
    parser.add_argument(
        "--fec",
        default="none",
        metavar="SPEC",
        help="Optional packet-level FEC: none (default), xor (xor:16), "
        "light (rs:32+4), medium (rs:32+8), heavy (rs:16+8), extreme (rs:16+16), "
        "or custom rs:K+M / xor:K",
    )
    parser.add_argument(
        "--mtu",
        type=int,
        default=1500,
        help="MTU of the simulated link (default: 1500); raise it to try larger chunks",
    )
    parser.add_argument("--seed", type=int, default=42, help="netem random seed")
    parser.add_argument(
        "--down-netem", help="Override forward netem options, quoted as one argument"
    )
    parser.add_argument("--up-netem", help="Override return netem options, quoted as one argument")
    parser.add_argument(
        "--no-feedback",
        action="store_true",
        help="Send open-loop, repeating until the receiver has the file",
    )
    parser.add_argument(
        "--open-loop-repeat",
        action=argparse.BooleanOptionalAction,
        default=True,
        help=(
            "With feedback off, repeat each trial until the receiver has the whole "
            "payload or the trial times out; --no-open-loop-repeat sends one pass"
        ),
    )
    parser.add_argument(
        "--timeout",
        type=float,
        default=0,
        help="Per-trial limit in seconds (default: 0 = automatic for payload size and link rate)",
    )
    parser.add_argument(
        "--output-dir", type=Path, help="New directory for logs, settings, and files"
    )
    parser.add_argument(
        "--headless", action="store_true", help="Run one trial without an interactive display"
    )
    parser.add_argument(
        "--layout",
        choices=("textual", "tmux", "tabs"),
        default="textual",
        help="Textual dashboard (default), or legacy tmux/tabs layouts",
    )
    parser.add_argument(
        "--terminal",
        choices=("auto", "ptyxis", "gnome-terminal", "konsole"),
        default="auto",
        help="Desktop terminal (default: auto)",
    )


def _python(*args: str) -> list[str]:
    return [sys.executable, "-u", "-m", MODULE, *args]


def _namespace_prefix() -> list[str]:
    if NETNS_HELPER.is_file() and os.access(NETNS_HELPER, os.X_OK):
        return [str(NETNS_HELPER)]
    return ["unshare", "--user", "--map-root-user", "--net"]


def _check_namespaces() -> None:
    probe = subprocess.run(
        [*_namespace_prefix(), "true"], capture_output=True, text=True, timeout=10
    )
    if probe.returncode == 0:
        return
    detail = probe.stderr.strip()
    restriction = Path("/proc/sys/kernel/apparmor_restrict_unprivileged_userns")
    if restriction.is_file() and restriction.read_text().strip() == "1":
        raise RuntimeError(
            "This process cannot create the lab's user/network namespaces. Ubuntu's "
            "AppArmor namespace restriction is enabled.\n"
            "Install the app-specific lab permission once from this checkout:\n"
            "  sudo python3 scripts/install_lab_apparmor.py\n"
            "Then run: uv run ssync lab\n"
            "The installer leaves system-wide restrictions enabled; normal runs need no sudo.\n"
            f"Namespace error: {detail}"
        )
    raise RuntimeError(f"User/network namespaces are unavailable in this process: {detail}")


def _write_json(path: Path, value: object) -> None:
    temporary = path.with_name(f".{path.name}.{os.getpid()}.{threading.get_ident()}.tmp")
    temporary.write_text(json.dumps(value, indent=2, default=str) + "\n")
    temporary.replace(path)


def _hash(path: Path) -> str:
    with path.open("rb") as stream:
        return hashlib.file_digest(stream, "sha256").hexdigest()


def _request(root: Path, action: str, **options: Any) -> str:
    path = root / "requests" / f"{time.time_ns()}-{os.getpid()}.json"
    _write_json(path, {"action": action, **options})
    return path.stem


def _stop(process: subprocess.Popen[Any] | None, timeout: float = 5) -> None:
    if process is None or process.poll() is not None:
        return
    try:
        process.terminate()
    except ProcessLookupError:
        return
    try:
        process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        process.kill()
        process.wait(timeout=5)


def _die_with_parent() -> None:
    # Prevent orphan lab workers even when a launcher/supervisor is killed.
    parent = int(os.environ.pop("SSYNC_LAB_PARENT_PID"))
    libc = ctypes.CDLL(None, use_errno=True)
    if libc.prctl(1, signal.SIGTERM, 0, 0, 0) != 0:
        raise OSError(ctypes.get_errno(), "prctl(PR_SET_PDEATHSIG)")
    if os.getppid() != parent:
        raise SystemExit(1)


def _spawn(command: list[str], **kwargs: Any) -> subprocess.Popen[Any]:
    return subprocess.Popen(
        command, env={**os.environ, "SSYNC_LAB_PARENT_PID": str(os.getpid())}, **kwargs
    )


def _net(pid: int, *command: str) -> list[str]:
    return ["nsenter", f"--net=/proc/{pid}/ns/net", "--", *command]


def _run(*command: str) -> str:
    result = subprocess.run(command, capture_output=True, text=True, timeout=10)
    if result.returncode:
        raise RuntimeError(f"{shlex.join(command)}: {result.stderr.strip()}")
    return result.stdout


def _hold() -> int:
    _die_with_parent()
    print("ready", flush=True)
    sys.stdin.buffer.read()
    return 0


def _shape(
    config: LabConfig,
    rx_pid: int,
    mode: str = "restore",
    *,
    operation: str = "replace",
    direction: str | None = None,
) -> None:
    for side, pid, iface, options, seed in (
        ("down", os.getpid(), TX_IFACE, config.down, config.seed),
        ("up", rx_pid, RX_IFACE, config.up, (config.seed + 1) % 2**32),
    ):
        if direction is not None and side != direction:
            continue
        if mode == "blackout" or (mode == "uplink-off" and iface == RX_IFACE):
            options = ["loss", "100%"]
        # Optional netem attributes can survive `change` when omitted. Supply
        # explicit neutral values so the requested settings replace old ones.
        options = list(options)
        for key, value in (("corrupt", "0%"), ("reorder", "0%"), ("rate", "0bit"), ("slot", "0ms")):
            if key not in options:
                options.extend((key, value))
        _run(
            *_net(
                pid,
                "tc",
                "qdisc",
                operation,
                "dev",
                iface,
                "root",
                "netem",
                "limit",
                "10000",
                *options,
                *(["seed", str(seed)] if operation == "replace" else []),
            )
        )


def _profile_name(down: list[str], up: list[str], preferred: str | None = None) -> str:
    if preferred in PROFILES:
        forward, reverse = PROFILES[preferred]
        if down == shlex.split(forward) and up == shlex.split(reverse):
            return preferred
        if preferred == "open_loop_harsh":
            return "custom"  # Editing impairments does not change protocol policy.
    return next(
        (
            name
            for name, (forward, reverse) in PROFILES.items()
            if down == shlex.split(forward)
            and up == shlex.split(reverse)
            and (preferred is None or name != "open_loop_harsh")
        ),
        "custom",
    )


def _stats(config: LabConfig, rx_pid: int, mode: str) -> None:
    stats = {
        "mode": mode,
        "profile": _profile_name(config.down, config.up, config.profile),
        "feedback": config.effective_feedback,
        "time": time.time(),
        "down_netem": config.down,
        "up_netem": config.up,
        "forward": _run("tc", "-s", "qdisc", "show", "dev", TX_IFACE),
        "return": _run(*_net(rx_pid, "tc", "-s", "qdisc", "show", "dev", RX_IFACE)),
    }
    _write_json(config.root / "link.json", stats)


def _receiver(config: LabConfig) -> int:
    from .lab_feedback import LabFeedback
    from .lab_pacing import LabRepairLink
    from .receiver import SpaceSyncReceiver
    from .types import ReceiverConfig

    _die_with_parent()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    receiver_config = ReceiverConfig(
        output_dir=config.root / "received",
        streaming_repairs=config.streaming_repairs,
        enable_feedback=config.effective_feedback,
        adaptive_repair_window=config.adaptive_repair_window,
        adaptive_repair_timeout=config.adaptive_repair_timeout,
        monitor_ipc_socket=Path(config.ipc_socket),
    )
    receiver = SpaceSyncReceiver(
        RX_HOST,
        9000,
        receiver_config,
        repair_link=LabRepairLink(
            config.root, config.down, config.up, config.chunk_size, config.rate_bps
        ),
    )
    stopping = False

    def stop(_sig: int, _frame: object) -> None:
        nonlocal stopping
        stopping = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    feedback_mode = LabFeedback(config.root, config.effective_feedback)
    ground: GroundNode | None = None
    if config.node_mode:
        ground = GroundNode(config, receiver_config)
        receiver = ground.start()
    receiver.set_feedback_enabled(feedback_mode())
    try:
        if ground is None:
            receiver.start()
        _write_json(
            config.root / "receiver-ready.json",
            {
                **dataclasses.asdict(receiver_config),
                "network_namespace": os.readlink("/proc/self/ns/net"),
            },
        )
        print(f"Receiver ready: {RX_HOST}:9000", flush=True)
        commands = config.root / "receiver-requests"
        commands.mkdir(exist_ok=True)
        while not stopping and receiver.failure is None:
            if ground is not None and ground.endpoint.failure is not None:
                break
            enabled = feedback_mode()
            receiver.set_feedback_enabled(enabled)
            _write_json(config.root / "receiver-mode.json", {"feedback": enabled})
            for command in sorted(commands.glob("*.json")):
                message = json.loads(command.read_text())
                for prefix in message.get("cancel_prefixes", []):
                    receiver.cancel_transfers(prefix)
                command.unlink()
            if ground is not None:
                ground.tick()
            time.sleep(0.05)
        failed = receiver.failure is not None or (
            ground is not None and ground.endpoint.failure is not None
        )
        return int(failed)
    finally:
        if ground is not None:
            ground.stop()
        else:
            receiver.stop()


class GroundNode:
    """The ground side as a node: one port, beacons, requests to the spacecraft.

    The dashboard asks it for things through ``ground-requests/*.json``
    (op: get, cancel or list) and reads ``ground-responses/``, the spacecraft's
    listing in ``peer-listing.json``, and the link in ``ground-node.json``.
    Requested files land under ``received/requested/``, apart from trials.
    """

    def __init__(self, config: LabConfig, receiver_config: Any) -> None:
        from .endpoint import Endpoint
        from .lab_pacing import LabRepairLink
        from .sender import SpaceSyncSender
        from .types import SenderConfig

        self.root = config.root
        self.endpoint = Endpoint(
            RX_HOST,
            9000,
            sender=SpaceSyncSender(SenderConfig(chunk_size=config.chunk_size, feedback_wait_s=1)),
            receiver_config=receiver_config,
            peer=(TX_HOST, 9000),
            auto_list=True,
            auto_list_interval_s=30,
            on_peer_listing=self._listed,
            repair_link=LabRepairLink(
                config.root, config.down, config.up, config.chunk_size, config.rate_bps
            ),
        )
        self.requests_dir = self.root / "ground-requests"
        self.responses_dir = self.root / "ground-responses"
        self._busy: set[str] = set()
        self._next_status_s = 0.0

    def start(self) -> Any:
        self.requests_dir.mkdir(exist_ok=True)
        self.responses_dir.mkdir(exist_ok=True)
        self.endpoint.start()
        assert self.endpoint.receiver is not None
        return self.endpoint.receiver

    def stop(self) -> None:
        self.endpoint.stop()

    def _listed(self, listing: list[dict[str, Any]]) -> None:
        _write_json(self.root / "peer-listing.json", {"time": time.time(), "files": listing})

    def tick(self) -> None:
        now = time.monotonic()
        if now >= self._next_status_s:
            self._next_status_s = now + 0.5
            heard = self.endpoint.peer_heard_s()
            _write_json(
                self.root / "ground-node.json",
                {
                    "link": self.endpoint.link_state(),
                    "peer_heard_s_ago": None if heard is None else round(now - heard, 2),
                    "listing_at": self.endpoint.peer_listing_at_s or None,
                },
            )
        for path in sorted(self.requests_dir.glob("*.json")):
            if path.stem in self._busy:
                continue
            try:
                message = json.loads(path.read_text())
            except (OSError, ValueError):
                continue
            self._busy.add(path.stem)
            # Requests wait for the spacecraft; never on the receive worker's loop.
            threading.Thread(
                target=self._serve, args=(path, message), name="lab-ground-request", daemon=True
            ).start()

    def _serve(self, path: Path, message: dict[str, Any]) -> None:
        from .node_requests import RequestRefused

        requests = self.endpoint.requests
        answer: dict[str, Any] = {"ok": True}
        try:
            op = message.get("op")
            if op == "get":
                name = str(message["path"])
                requests.get(name, now=bool(message.get("now")), save_as=f"requested/{name}")
            elif op == "cancel":
                requests.cancel(path=str(message["path"]))
            elif op == "list":
                answer["files"] = requests.list_files(now=True)
                self._listed(answer["files"])
            else:
                raise ValueError(f"unknown op {op!r}")
        except RequestRefused as exc:
            answer = {"ok": False, "error": str(exc)}
        except (TimeoutError, ValueError, KeyError, RuntimeError, OSError) as exc:
            answer = {"ok": False, "error": str(exc) or type(exc).__name__}
        _write_json(self.responses_dir / f"{path.stem}.json", answer)
        path.unlink(missing_ok=True)
        self._busy.discard(path.stem)


def ground_request(root: Path, op: str, **options: Any) -> str:
    """Queue a request for the lab's ground node; the answer appears in
    ``ground-responses/<id>.json``."""
    directory = root / "ground-requests"
    directory.mkdir(exist_ok=True)
    request_id = f"{time.time_ns()}-{os.getpid()}"
    _write_json(directory / f"{request_id}.json", {"op": op, **options})
    return request_id


def _trial_source(config: LabConfig, trial: int) -> dict[str, Any]:
    path = config.root / f"trial-{trial:03d}-source.json"
    if not path.exists():
        path = config.root / "source.json"
    info: dict[str, Any] = json.loads(path.read_text())
    return {"path": config.source, **info}


def _trial_timeout(config: LabConfig, source: dict[str, Any], down: list[str]) -> float:
    if config.timeout > 0:
        return config.timeout
    size = int(source.get("size", 0))
    files = source.get("files", [source])
    chunks = sum(math.ceil(int(item.get("size", 0)) / config.chunk_size) for item in files)
    rate = link_rate_bps(down)
    transmit_s = ((size + chunks * WIRE_OVERHEAD_BYTES) * 8 / rate) if rate > 0 else 0.0
    if config.rate_bps > 0:
        transmit_s = max(transmit_s, size * 8 / config.rate_bps)
    return max(180.0, 2 * transmit_s + 60)


def _sender(config: LabConfig, trial: int) -> int:
    from .lab_feedback import LabFeedback
    from .lab_pacing import WIRE_OVERHEAD_BYTES, LabPacer
    from .sender import SpaceSyncSender
    from .types import SenderConfig

    _die_with_parent()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    sender_config = SenderConfig(
        chunk_size=config.chunk_size,
        enable_feedback=config.effective_feedback,
        auto_feedback_discovery=False,
        max_data_rate_bps=config.rate_bps,
        feedback_wait_s=3,
        max_feedback_idle_timeouts=20,
        max_repair_rounds=256,
        streaming_repairs=config.streaming_repairs,
        repair_policy=config.repair_policy,
        repair_share=config.repair_share,
        adaptive_feedback=config.adaptive_feedback,
        uplink_loss_timeout_s=config.uplink_loss_timeout_s,
        uplink_repeat_after_s=config.uplink_repeat_after_s,
        uplink_recovery_hold_s=config.uplink_recovery_hold_s,
        # Lab cycles hold files across long outages; trial timeouts bound replay.
        uplink_max_repeat_passes=0,
        fec=config.fec,
    )
    stopped = False

    def stop(_sig: int, _frame: object) -> None:
        nonlocal stopped
        stopped = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    source = _trial_source(config, trial)
    source_path = Path(source["path"])
    pacer = LabPacer(config.root, config.down, config.rate_bps, lambda: stopped)
    started = time.monotonic()
    sender = SpaceSyncSender(
        sender_config,
        data_pacer=pacer,
        feedback_provider=LabFeedback(config.root, config.effective_feedback),
    )
    directory = source.get("kind") == "directory"
    files = source["files"] if directory else [source]
    results: list[dict[str, Any]] = []
    all_transmitted = True
    for item in files:
        name = source_path.name
        if directory:
            name += "/" + item["relative_path"]
        cycle_pass = int(source.get("cycle", {}).get("pass", 1))
        result = sender.send_file(
            Path(item["path"]),
            RX_HOST,
            9000,
            remote_name=f"{source.get('receiver_prefix', f'trial-{trial:03d}')}/{name}",
            transfer_id=bytes.fromhex(item["transfer_id"]) if item.get("transfer_id") else None,
            stop_requested=lambda: stopped,
            fec_parity_pass=max(0, cycle_pass - 1),
        )
        results.append({**dataclasses.asdict(result), "relative_path": name})
        if not result.transmission_complete:
            all_transmitted = False
            break
    if directory:
        completed = len(results) == len(files) and all(r["completed"] for r in results)
        outcome = (
            "verified_complete"
            if completed
            else "sent_unconfirmed"
            if all_transmitted
            else results[-1]["outcome"]
        )
        summary: dict[str, Any] = {
            "completed": completed,
            "outcome": outcome,
            "files": results,
            **{
                key: sum(r[key] for r in results)
                for key in ("total_chunks", "repaired_chunks", "repair_rounds")
            },
        }
    else:
        summary = results[0]
    data = {
        **summary,
        "elapsed_s": time.monotonic() - started,
        "settings": dataclasses.asdict(sender_config),
        "source": source,
        "pacing": {
            "mode": "follow_downlink",
            "payload_cap_bps": config.rate_bps,
            "wire_overhead_bytes": WIRE_OVERHEAD_BYTES,
            "changes": pacer.changes,
        },
        "network_namespace": os.readlink("/proc/self/ns/net"),
    }
    _write_json(config.root / f"sender-{trial:03d}.json", data)
    print(
        f"{data['outcome']}: {data['total_chunks']} chunks, "
        f"{data['repaired_chunks']} repaired, {data['elapsed_s']:.2f}s",
        flush=True,
    )
    return 0 if all_transmitted else 1


def _verify_result(
    config: LabConfig,
    trial: int,
    sender_rc: int,
    timed_out: bool,
    *,
    timeout_s: float | None = None,
    cancelled: bool = False,
    wait_s: float = 5.0,
) -> dict[str, Any]:
    source = _trial_source(config, trial)
    target = receiver_target(config.root, source, trial)
    source_hash = source["sha256"]
    deadline = time.monotonic() + wait_s
    while not target.exists() and time.monotonic() < deadline and not timed_out and not cancelled:
        time.sleep(0.1)
    checks: list[dict[str, Any]] = []
    unexpected: list[str] = []
    identities: dict[Path, tuple[int, int, int, int, int]] = {}

    def hash_received_file(path: Path) -> str:
        identities[path] = source_identity(path)
        return _hash(path)

    received_hash = None
    error = None
    try:
        if source.get("kind") == "directory":
            received_files = []
            for item in source["files"]:
                path = target / item["relative_path"]
                while (
                    not path.exists()
                    and time.monotonic() < deadline
                    and not timed_out
                    and not cancelled
                ):
                    time.sleep(0.1)
                actual_hash = hash_received_file(path) if path.is_file() and not cancelled else None
                checks.append(
                    {
                        "relative_path": item["relative_path"],
                        "source_sha256": item["sha256"],
                        "received_sha256": actual_hash,
                        "success": actual_hash == item["sha256"],
                    }
                )
                if actual_hash is not None:
                    received_files.append(
                        {
                            "relative_path": item["relative_path"],
                            "size": path.stat().st_size,
                            "sha256": actual_hash,
                        }
                    )
            expected = {item["relative_path"] for item in source["files"]}
            actual = {
                path.relative_to(target).as_posix() for path in target.rglob("*") if path.is_file()
            }
            unexpected = sorted(actual - expected)
            received_hash = (
                tree_hash(received_files) if len(received_files) == len(source["files"]) else None
            )
        else:
            received_hash = (
                hash_received_file(target) if target.is_file() and not cancelled else None
            )
        if any(source_identity(path) != identity for path, identity in identities.items()):
            raise OSError("receiver output changed during verification")
    except OSError as exc:
        received_hash = None
        error = str(exc)
    result_path = config.root / f"sender-{trial:03d}.json"
    sender = json.loads(result_path.read_text()) if result_path.exists() else {}
    success = (
        sender_rc == 0
        and not timed_out
        and not cancelled
        and received_hash == source_hash
        and not unexpected
        and (
            sender.get("outcome") in {"sent_unconfirmed", "verified_complete"}
            or (sender.get("outcome") is None and sender.get("completed") is True)
        )
    )
    already_received = success and bool(source.get("receiver_already_present"))
    success = success and not already_received
    result = {
        "trial": trial,
        "success": success,
        "timed_out": timed_out,
        "cancelled": cancelled,
        "timeout_s": timeout_s
        if timeout_s is not None
        else _trial_timeout(config, source, config.down),
        "source_sha256": source_hash,
        "source": source,
        "received_sha256": received_hash,
        "sender_exit_code": sender_rc,
        "sender": sender,
    }
    if source.get("kind") == "directory":
        result.update(files=checks, unexpected_files=unexpected, verification="tree_sha256")
    if "cycle" in source:
        result["cycle"] = source["cycle"]
        result["already_received"] = already_received
        result["verification_scope"] = "transfer" if "receiver_prefix" in source else "trial"
    if error is not None:
        result["error"] = error
    return result


def _publish_verification(config: LabConfig, result: dict[str, Any]) -> bool:
    trial = result["trial"]
    _write_json(config.root / f"result-{trial:03d}.json", result)
    label = (
        "CANCELLED"
        if result["cancelled"]
        else "already received"
        if result.get("already_received")
        else "SHA-256 verified"
        if result["success"]
        else "FAILED"
    )
    print(f"Trial {trial}: {label}", flush=True)
    return bool(result["success"])


def _verify(
    config: LabConfig,
    trial: int,
    sender_rc: int,
    timed_out: bool,
    *,
    timeout_s: float | None = None,
    cancelled: bool = False,
    wait_s: float = 5.0,
) -> bool:
    result = _verify_result(
        config,
        trial,
        sender_rc,
        timed_out,
        timeout_s=timeout_s,
        cancelled=cancelled,
        wait_s=wait_s,
    )
    return _publish_verification(config, result)


def _supervise(config: LabConfig) -> int:
    _die_with_parent()
    root = config.root
    rx: subprocess.Popen[Any] | None = None
    receiver: subprocess.Popen[Any] | None = None
    sender: subprocess.Popen[Any] | None = None
    handles: list[TextIO] = []
    stopping = False
    trial, last_success = 0, True
    last_cancelled = False
    last_already_received = False
    inflight: dict[int, dict[str, Any]] = {}
    verifying: dict[int, dict[str, Any]] = {}
    verify_pool = ThreadPoolExecutor(max_workers=2, thread_name_prefix="lab-verify")
    prepare_pool = ThreadPoolExecutor(max_workers=1, thread_name_prefix="lab-prepare")
    payload_cache = PayloadCache(root, Path(config.source))
    cycle_transfers = CycleTransfers()
    prepared: tuple[int, str, Any] | None = None
    manual_preparing: dict[str, Any] | None = None
    primary_trial: int | None = None
    legacy_cancelled = False
    cycle = LabCycle()
    active_cycle: dict[str, int] | None = None
    bidirectional_pass_sent = False
    reset_seq = 0
    trial_at_reset = 0
    started = 0.0
    active_source = _trial_source(config, 0)
    trial_timeout = _trial_timeout(config, active_source, config.down)
    live = dataclasses.replace(config, down=list(config.down), up=list(config.up))
    session_state: dict[str, Any] = {}
    (root / "control-responses").mkdir(exist_ok=True)

    def prepare_upcoming() -> tuple[int, str, Any]:
        payload, info = cycle.upcoming()
        return info["run"], payload, prepare_pool.submit(payload_cache.get, payload)

    def hold_cycle_for_uplink(session: dict[str, Any]) -> bool:
        # Finish admitting this pass, then let the sender replay its retained
        # transfers. A fresh lab pass would allocate new IDs for those files.
        return (
            cycle.enabled
            and config.streaming_repairs
            and config.adaptive_feedback
            and live.effective_feedback
            and (mode in {"uplink-off", "blackout"} or session.get("uplink_mode") == "uplink_lost")
            and active_cycle is not None
            and active_cycle["run"] == cycle.run
            and active_cycle["pass"] < cycle.round
        )

    def waiting_for_bidirectional_pass() -> bool:
        # On a bidirectional link, finish and confirm the current pass before
        # deciding whether to stop (all confirmed) or retry an unconfirmed pass.
        return cycle.enabled and live.effective_feedback and bidirectional_pass_sent

    def publish_status(sender_running: bool) -> None:
        session = (
            json.loads((root / "sender-state.json").read_text())
            if (root / "sender-state.json").exists()
            else {}
        )
        waiting_for_uplink = hold_cycle_for_uplink(session)
        confirming_pass = waiting_for_bidirectional_pass() and not waiting_for_uplink
        _write_json(
            root / "lab-status.json",
            {
                "sender_running": sender_running,
                "primary_running": primary_trial is not None
                if config.streaming_repairs
                else sender_running,
                "inflight_trials": len(inflight),
                "verifying_trials": len(verifying),
                "manual_preparing": manual_preparing is not None,
                "preparing_payload": "startup"
                if manual_preparing is not None
                else prepared[1]
                if prepared and not prepared[2].done()
                else None,
                "cancelling": (legacy_cancelled and sender_running)
                or any(
                    state.get("cancelled") for state in (*inflight.values(), *verifying.values())
                ),
                "session": session,
                "trial": trial,
                "last_success": last_success
                if trial > trial_at_reset and not sender_running and trial not in verifying
                else None,
                "last_cancelled": last_cancelled if trial > trial_at_reset else False,
                "last_already_received": (
                    last_already_received if trial > trial_at_reset else False
                ),
                "source": active_source,
                "feedback": live.effective_feedback,
                "fec": live.fec,
                "reset_seq": reset_seq,
                "cycle": {
                    **cycle.status(active_cycle if sender_running else None),
                    "waiting_for_uplink": waiting_for_uplink,
                    "outage_replay": waiting_for_uplink and bool(session.get("live_files")),
                    "confirming_pass": confirming_pass,
                },
                "timeout_s": trial_timeout,
                "timeout_auto": config.timeout == 0,
            },
        )

    def start_trial(
        payload: object,
        cycle_info: dict[str, int] | None = None,
        source_override: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        nonlocal sender, trial, active_source, active_cycle, started, trial_timeout, primary_trial
        source = (
            source_override
            if source_override is not None
            else select_payload(root, Path(config.source), payload)
        )
        if cycle_info is not None:
            source["cycle"] = cycle_info
        next_trial = trial + 1
        if cycle_info is not None:
            source = cycle_transfers.assign(
                source, next_trial, config.chunk_size, live.effective_feedback
            )
            if (
                not live.effective_feedback
                and source.get("receiver_prefix", f"trial-{next_trial:03d}")
                != f"trial-{next_trial:03d}"
                and receiver_payload_ready(root, source, next_trial)
            ):
                source["receiver_already_present"] = True
        _write_json(root / f"trial-{next_trial:03d}-source.json", source)
        print(f"Starting trial {next_trial}: {Path(source['path']).name}", flush=True)
        if config.streaming_repairs:
            (root / "sender-requests").mkdir(exist_ok=True)
            _write_json(
                root / "sender-requests" / f"send-{next_trial:06d}.json",
                {"action": "send", "trial": next_trial},
            )
            primary_trial = next_trial
            inflight[next_trial] = {
                "source": source,
                "cycle": cycle_info,
                "started": time.monotonic(),
                "timeout": _trial_timeout(config, source, live.down),
                "timed_out": False,
            }
        else:
            sender = _spawn(
                _python("_sender", str(root), str(next_trial)),
                stdout=sender_log,
                stderr=subprocess.STDOUT,
            )
        trial, active_source, active_cycle = next_trial, source, cycle_info
        trial_timeout = _trial_timeout(config, source, live.down)
        assert sender is not None
        network["sender_pid"] = sender.pid
        _write_json(root / "network.json", network)
        started = time.monotonic()
        publish_status(True)
        return source

    def queue_verification(number: int, state: dict[str, Any], sender_rc: int) -> None:
        path = root / f"sender-{number:03d}.json"
        sent = json.loads(path.read_text()) if path.exists() else {}
        transmitted = sent.get("outcome") in {"sent_unconfirmed", "verified_complete"}
        if not transmitted:
            cycle_transfers.discard(state["source"].get("receiver_prefix", f"trial-{number:03d}"))
        state.update(
            sender_rc=sender_rc or int(not transmitted),
            verify_ready_at=time.monotonic() + 5,
            future=None,
        )
        verifying[number] = state

    def cancel_manual_preparation() -> bool:
        nonlocal manual_preparing
        if manual_preparing is None:
            return False
        state, manual_preparing = manual_preparing, None
        state["cancel"].set()
        state["future"].cancel()
        _write_json(
            root / "control-responses" / state["request"],
            {"success": False, "cancelled": True, "message": "Test file preparation cancelled"},
        )
        return True

    def cancel_active_trials() -> int:
        nonlocal legacy_cancelled
        preparing_cancelled = cancel_manual_preparation()
        numbers = list(inflight) if config.streaming_repairs else [trial] if sender else []
        prefixes = list(cycle_transfers.prefixes())
        for number, state in verifying.items():
            state["cancelled"] = True
            prefixes.append(state["source"].get("receiver_prefix", f"trial-{number:03d}"))
        cancelled = []
        for number in numbers:
            if config.streaming_repairs:
                inflight[number]["cancelled"] = True
                _write_json(
                    root / "sender-requests" / f"cancel-{number:06d}.json",
                    {"action": "cancel", "trial": number},
                )
            else:
                legacy_cancelled = True
                _stop(sender)
            cancelled.append(number)
            source = inflight[number]["source"] if config.streaming_repairs else active_source
            prefixes.append(source.get("receiver_prefix", f"trial-{number:03d}"))
        if prefixes:
            queue = root / "receiver-requests"
            queue.mkdir(exist_ok=True)
            _write_json(
                queue / f"cancel-{time.monotonic_ns()}.json",
                {"cancel_prefixes": sorted(set(prefixes))},
            )
        return len(cancelled) + len(verifying) + int(preparing_cancelled)

    def stop(_sig: int, _frame: object) -> None:
        nonlocal stopping
        stopping = True
        if manual_preparing is not None:
            manual_preparing["cancel"].set()

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    try:
        rx = _spawn(
            ["unshare", "--net", *_python("_hold")],
            stdin=subprocess.PIPE,
            stdout=subprocess.PIPE,
            text=True,
        )
        assert rx.stdout is not None
        if not select.select([rx.stdout], [], [], 10)[0] or rx.stdout.readline() != "ready\n":
            raise RuntimeError("Receiver network namespace did not start")
        _run("ip", "link", "add", TX_IFACE, "type", "veth", "peer", "name", RX_IFACE)
        _run("ip", "link", "set", RX_IFACE, "netns", str(rx.pid))
        for pid, iface, host in ((os.getpid(), TX_IFACE, TX_HOST), (rx.pid, RX_IFACE, RX_HOST)):
            _run(*_net(pid, "ip", "addr", "add", f"{host}/30", "dev", iface))
            _run(*_net(pid, "ip", "link", "set", "lo", "up"))
            _run(*_net(pid, "ip", "link", "set", iface, "mtu", str(config.mtu), "up"))
        tx_links = json.loads(_run("ip", "-j", "address"))
        rx_links = json.loads(_run(*_net(rx.pid, "ip", "-j", "address")))
        # This point-to-point simulation must keep forwarding without return
        # ARP replies, including before the first packet and after long outages.
        for pid, iface, peer_host, peer_links, peer_iface in (
            (os.getpid(), TX_IFACE, RX_HOST, rx_links, RX_IFACE),
            (rx.pid, RX_IFACE, TX_HOST, tx_links, TX_IFACE),
        ):
            peer_mac = next(link["address"] for link in peer_links if link["ifname"] == peer_iface)
            _run(
                *_net(
                    pid,
                    "ip",
                    "neigh",
                    "replace",
                    peer_host,
                    "lladdr",
                    peer_mac,
                    "nud",
                    "permanent",
                    "dev",
                    iface,
                )
            )
        mode = "restore"
        _shape(config, rx.pid)
        _stats(config, rx.pid, mode)
        _write_json(
            root / "network.json",
            {
                "supervisor_pid": os.getpid(),
                "receiver_namespace_pid": rx.pid,
                "tx_namespace": os.readlink("/proc/self/ns/net"),
                "rx_namespace": os.readlink(f"/proc/{rx.pid}/ns/net"),
                "tx_links": tx_links,
                "rx_links": rx_links,
            },
        )
        receiver_log = (root / "receiver.log").open("w")
        handles.append(receiver_log)
        receiver = _spawn(
            _net(rx.pid, *_python("_receiver", str(root))),
            stdout=receiver_log,
            stderr=subprocess.STDOUT,
        )
        network = json.loads((root / "network.json").read_text())
        network["receiver_pid"] = receiver.pid
        _write_json(root / "network.json", network)
        deadline = time.monotonic() + 15
        while not (root / "receiver-ready.json").exists():
            if stopping or receiver.poll() is not None or time.monotonic() > deadline:
                raise RuntimeError("Receiver did not become ready; see receiver.log")
            time.sleep(0.05)
        (root / "ready").touch()
        publish_status(False)
        sender_log = (root / "sender.log").open("a")
        handles.append(sender_log)
        if config.streaming_repairs:
            sender = _spawn(
                _python("_sender_worker", str(root)), stdout=sender_log, stderr=subprocess.STDOUT
            )
        if config.headless:
            _request(root, "send")
        last_stats = 0.0
        while not stopping:
            if receiver.poll() is not None or rx.poll() is not None:
                raise RuntimeError("Receiver or namespace worker exited unexpectedly")
            for request in sorted((root / "requests").glob("*.json")):
                message = json.loads(request.read_text())
                action = message["action"]
                request.unlink()
                response: dict[str, Any] = {"success": True, "message": action}
                if action == "stop":
                    cycle.stop()
                    cancel_manual_preparation()
                    stopping = True
                elif action in {"cycle-start", "cycle-stop"}:
                    if action == "cycle-start":
                        already_running = cycle.enabled
                        if not already_running:
                            bidirectional_pass_sent = False
                        cycle.start(time.monotonic())
                        response["message"] = (
                            "Cycle already running"
                            if already_running
                            else "Cycle queued; starts after the current trial"
                            if (
                                manual_preparing is not None
                                or (
                                    primary_trial is not None
                                    if config.streaming_repairs
                                    else sender is not None
                                )
                            )
                            else "Cycle started"
                        )
                    else:
                        cycle.stop()
                        bidirectional_pass_sent = False
                        count = cancel_active_trials()
                        response["message"] = f"Cycle stopped; cancelling {count} active trial(s)"
                    running_now = bool(inflight) if config.streaming_repairs else sender is not None
                    publish_status(running_now)
                    response["cycle"] = cycle.status(active_cycle if running_now else None)
                    with (root / "events.jsonl").open("a") as events:
                        events.write(
                            json.dumps({"time": time.time(), **message, **response}) + "\n"
                        )
                elif action == "cancel-transfers":
                    cycle.stop()
                    bidirectional_pass_sent = False
                    count = cancel_active_trials()
                    response["message"] = f"Cancelled {count} active transfer(s); files & link kept"
                    publish_status(
                        bool(inflight) if config.streaming_repairs else sender is not None
                    )
                elif action == "reset-test":
                    cycle.reset()
                    bidirectional_pass_sent = False
                    cancel_active_trials()
                    cycle_transfers.reset()
                    if prepared is not None:
                        prepared[2].cancel()
                        prepared = None
                    try:
                        write_clear_request(root / "received")
                    except OSError as exc:
                        response = {
                            "success": False,
                            "message": f"Could not clear received directory: {exc}",
                        }
                    else:
                        if config.streaming_repairs:
                            (root / "sender-requests").mkdir(exist_ok=True)
                            _write_json(
                                root / "sender-requests" / f"reset-{time.monotonic_ns()}.json",
                                {"action": "reset-counters"},
                            )
                        last_success = False
                        last_cancelled = False
                        last_already_received = False
                        active_cycle = None
                        trial_at_reset = trial
                        reset_seq += 1
                        response["reset_seq"] = reset_seq
                        response["message"] = (
                            "Test reset: cleared received files, ledger & counters "
                            "(link profile & FEC kept)"
                        )
                    publish_status(
                        bool(inflight) if config.streaming_repairs else sender is not None
                    )
                    with (root / "events.jsonl").open("a") as events:
                        events.write(
                            json.dumps({"time": time.time(), **message, **response}) + "\n"
                        )
                elif action == "fec":
                    try:
                        spec = parse_fec_spec(message.get("fec", "none"))
                        live = dataclasses.replace(live, fec=spec.name)
                        _write_json(root / "config.json", dataclasses.asdict(live))
                        if config.streaming_repairs:
                            (root / "sender-requests").mkdir(exist_ok=True)
                            _write_json(
                                root / "sender-requests" / f"fec-{time.monotonic_ns()}.json",
                                {"action": "fec", "fec": spec.name},
                            )
                        response["fec"] = spec.name
                        response["message"] = (
                            f"FEC set to {spec.name} (applies to next transfer)"
                            if spec.enabled
                            else "FEC turned off (applies to next transfer)"
                        )
                    except ValueError as exc:
                        response = {"success": False, "message": str(exc)}
                    publish_status(
                        bool(inflight) if config.streaming_repairs else sender is not None
                    )
                    with (root / "events.jsonl").open("a") as events:
                        events.write(
                            json.dumps({"time": time.time(), **message, **response}) + "\n"
                        )
                elif action in {
                    "blackout",
                    "uplink-off",
                    "restore",
                    "reset",
                    "configure",
                    "profile",
                }:
                    try:
                        candidate = live
                        direction = None
                        next_mode = action
                        if action == "configure":
                            direction, changes = validate_change(
                                message.get("direction"), message.get("changes")
                            )
                            options = merge_options(getattr(live, direction), changes)
                            candidate = (
                                dataclasses.replace(live, down=options)
                                if direction == "down"
                                else dataclasses.replace(live, up=options)
                            )
                            next_mode = mode if mode in {"blackout", "uplink-off"} else "custom"
                            disabled = mode == "blackout" or (
                                mode == "uplink-off" and direction == "up"
                            )
                            response["message"] = (
                                f"{'Saved' if disabled else 'Applied'} {direction}: "
                                + " ".join(f"{key} {value}" for key, value in changes.items())
                                + (f"; {mode} remains active (r restores)" if disabled else "")
                            )
                        elif action == "profile":
                            profile = message.get("profile")
                            if not isinstance(profile, str) or profile not in PROFILES:
                                raise ValueError("Choose a known profile: " + ", ".join(PROFILES))
                            down, up = PROFILES[profile]
                            candidate = dataclasses.replace(
                                live, profile=profile, down=shlex.split(down), up=shlex.split(up)
                            )
                            disabled = mode in {"blackout", "uplink-off"}
                            next_mode = mode if disabled else "restore"
                            response["message"] = (
                                f"Applied profile: {profile} · "
                                + (
                                    "feedback enabled"
                                    if candidate.effective_feedback
                                    else "open-loop; feedback disabled"
                                )
                            ) + (
                                "; outage retained, Restore enables saved links" if disabled else ""
                            )
                        elif action == "reset":
                            candidate = dataclasses.replace(config)
                            next_mode = "restore"
                        try:
                            _shape(
                                candidate,
                                rx.pid,
                                next_mode,
                                operation="change",
                                direction=direction,
                            )
                        except (ValueError, RuntimeError, subprocess.TimeoutExpired):
                            if action == "profile":
                                _shape(live, rx.pid, mode, operation="change")
                            raise
                        live, mode = candidate, next_mode
                        _stats(live, rx.pid, mode)
                        if action not in {"configure", "profile"}:
                            response["message"] = {
                                "blackout": "Cut both directions (100% blackout)",
                                "uplink-off": "Cut return link (100% feedback outage)",
                                "restore": "Link resumed with current settings",
                                "reset": "Startup link defaults restored (files & ledger kept)",
                            }[action]
                    except (ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
                        response = {"success": False, "message": str(exc)}
                    response.update(
                        mode=mode,
                        profile=_profile_name(live.down, live.up, live.profile),
                        feedback=live.effective_feedback,
                        down=live.down,
                        up=live.up,
                    )
                    with (root / "events.jsonl").open("a") as events:
                        events.write(
                            json.dumps({"time": time.time(), **message, **response}) + "\n"
                        )
                    _write_json(root / "link-control.json", response)
                elif action == "send" and (
                    (primary_trial is not None if config.streaming_repairs else sender is not None)
                    or manual_preparing is not None
                    or stopping
                    or cycle.enabled
                    or any(
                        state.get("cancelled")
                        for state in (*inflight.values(), *verifying.values())
                    )
                ):
                    response = {
                        "success": False,
                        "message": "Stop the cycle before a single trial"
                        if cycle.enabled
                        else "A trial is already running",
                    }
                elif action == "send":
                    if message.get("payload", "startup") == "startup":
                        preparation_cancel = threading.Event()
                        manual_preparing = {
                            "request": request.name,
                            "cancel": preparation_cancel,
                            "future": prepare_pool.submit(
                                select_payload,
                                root,
                                Path(config.source),
                                "startup",
                                stop_requested=preparation_cancel.is_set,
                            ),
                        }
                        publish_status(
                            bool(inflight) if config.streaming_repairs else sender is not None
                        )
                        continue
                    try:
                        source = start_trial(message.get("payload", "startup"))
                        response["message"] = f"Started trial {trial}"
                        response["source"] = source
                    except (ValueError, OSError) as exc:
                        response = {
                            "success": False,
                            "message": f"Could not prepare test file: {exc}",
                        }
                _write_json(root / "control-responses" / request.name, response)
            if not stopping and manual_preparing is not None and manual_preparing["future"].done():
                preparation, manual_preparing = manual_preparing, None
                try:
                    source = start_trial("startup", source_override=preparation["future"].result())
                    response = {
                        "success": True,
                        "message": f"Started trial {trial}",
                        "source": source,
                    }
                except (ValueError, OSError) as exc:
                    response = {
                        "success": False,
                        "message": f"Could not prepare test file: {exc}",
                    }
                _write_json(root / "control-responses" / preparation["request"], response)
                publish_status(bool(inflight) if config.streaming_repairs else sender is not None)
            if config.streaming_repairs:
                if sender is None or sender.poll() is not None:
                    raise RuntimeError("Persistent sender exited unexpectedly; see sender.log")
                if (
                    primary_trial is not None
                    and (root / f"primary-{primary_trial:03d}.json").exists()
                ):
                    primary_trial = None
                    cycle.next_at = time.monotonic()
                session_state = (
                    json.loads((root / "sender-state.json").read_text())
                    if (root / "sender-state.json").exists()
                    else {}
                )
                for number, state in list(inflight.items()):
                    if (
                        config.open_loop_repeat
                        and not live.effective_feedback
                        and not state.get("received")
                        and receiver_payload_ready(root, state["source"], number)
                    ):
                        # Nothing tells an open-loop sender the payload arrived.
                        state["received"] = True
                        _write_json(
                            root / "sender-requests" / f"received-{number:06d}.json",
                            {"action": "received", "trial": number},
                        )
                    if config.timeout == 0:
                        state["timeout"] = max(
                            state["timeout"], _trial_timeout(config, state["source"], live.down)
                        )
                        if session_state.get("uplink_mode") == "uplink_lost":
                            state["timeout"] = max(
                                state["timeout"],
                                time.monotonic()
                                - state["started"]
                                + _trial_timeout(config, state["source"], live.down),
                            )
                    if (
                        time.monotonic() - state["started"] > state["timeout"]
                        and not state["timed_out"]
                    ):
                        state["timed_out"] = True
                        _write_json(
                            root / "sender-requests" / f"cancel-{number:06d}.json",
                            {"action": "cancel", "trial": number},
                        )
                    if (root / f"sender-{number:03d}.json").exists():
                        if primary_trial == number:
                            primary_trial = None
                        queue_verification(number, state, 0)
                        del inflight[number]
                publish_status(bool(inflight))
            elif sender is not None:
                if config.timeout == 0:
                    extended = _trial_timeout(config, active_source, live.down)
                    if extended > trial_timeout:
                        trial_timeout = extended
                        publish_status(True)
                timed_out = time.monotonic() - started > trial_timeout
                if timed_out:
                    _stop(sender)
                if sender.poll() is not None:
                    legacy_state = {
                        "source": active_source,
                        "cycle": active_cycle,
                        "sender_rc": sender.returncode,
                        "timed_out": timed_out,
                        "timeout": trial_timeout,
                        "cancelled": legacy_cancelled,
                        "verify_ready_at": time.monotonic() + 5,
                        "future": None,
                    }
                    queue_verification(trial, legacy_state, sender.returncode)
                    sender = None
                    legacy_cancelled = False
                    active_cycle = None
                    publish_status(False)
            for number, state in list(verifying.items()):
                future = state["future"]
                if future is None:
                    source = state["source"]
                    if (
                        receiver_payload_ready(root, source, number)
                        or time.monotonic() >= state["verify_ready_at"]
                        or (state.get("cancelled") or state["timed_out"])
                    ):
                        state["future"] = verify_pool.submit(
                            _verify_result,
                            config,
                            number,
                            state["sender_rc"],
                            state["timed_out"],
                            timeout_s=state["timeout"],
                            cancelled=bool(state.get("cancelled")),
                            wait_s=0,
                        )
                elif future.done():
                    result = future.result()
                    cancelled = bool(state.get("cancelled"))
                    if cancelled:
                        result.update(cancelled=True, success=False)
                        if "already_received" in result:
                            result["already_received"] = False
                    else:
                        cycle_transfers.classify_verification(result)
                    success = _publish_verification(config, result)
                    already_received = bool(result.get("already_received"))
                    if number == trial:
                        last_success, last_cancelled = success, cancelled
                        last_already_received = already_received
                    cycle.finished(
                        state["cycle"],
                        success,
                        time.monotonic(),
                        cancelled=cancelled,
                        already_received=already_received,
                    )
                    del verifying[number]
                    publish_status(
                        bool(inflight) if config.streaming_repairs else sender is not None
                    )
            pending_sources = [
                state["source"] for state in (*inflight.values(), *verifying.values())
            ]
            if not config.streaming_repairs and sender is not None:
                # Feedback healing removes the retained open-loop entry. The
                # legacy sender still owns that transaction until it is verified.
                pending_sources.append(active_source)
            cycle_transfers.prune_verifications(pending_sources)
            if (
                config.headless
                and trial
                and manual_preparing is None
                and not cycle.enabled
                and not verifying
                and (not inflight if config.streaming_repairs else sender is None)
            ):
                stopping = True
            if not live.effective_feedback:
                bidirectional_pass_sent = False
            if (
                waiting_for_bidirectional_pass()
                and not verifying
                and (not inflight if config.streaming_repairs else sender is None)
                and cycle.pass_failed == 0
            ):
                cycle.complete()
                bidirectional_pass_sent = False
                if prepared is not None:
                    prepared[2].cancel()
                    prepared = None
                publish_status(False)
            hold_for_confirmation = waiting_for_bidirectional_pass() and (
                bool(verifying)
                or (bool(inflight) if config.streaming_repairs else sender is not None)
                or cycle.pass_failed == 0
            )
            if cycle.enabled and not hold_for_confirmation:
                payload, info = cycle.upcoming()
                if prepared is None or prepared[:2] != (info["run"], payload):
                    if prepared is not None:
                        prepared[2].cancel()
                    prepared = prepare_upcoming()
            if (
                not stopping
                and cycle.enabled
                and manual_preparing is None
                and (primary_trial is None if config.streaming_repairs else sender is None)
                and not hold_cycle_for_uplink(session_state)
                and not hold_for_confirmation
                and len(inflight) < 32
                and len(verifying) < 128
                and prepared is not None
                and prepared[2].done()
                and time.monotonic() >= cycle.next_at
            ):
                payload, info = cycle.upcoming()
                try:
                    assert prepared is not None
                    start_trial(payload, info, prepared[2].result())
                    cycle.started()
                    bidirectional_pass_sent = live.effective_feedback and cycle.index == 0
                    prepared = (
                        prepare_upcoming()
                        if cycle.enabled and not waiting_for_bidirectional_pass()
                        else None
                    )
                    publish_status(True)
                except (ValueError, OSError) as exc:
                    cycle.stop(f"Could not prepare cycle payload: {exc}")
                    bidirectional_pass_sent = False
                    publish_status(
                        bool(inflight) if config.streaming_repairs else sender is not None
                    )
            if time.monotonic() - last_stats >= 1:
                _stats(live, rx.pid, mode)
                with (root / "link-history.jsonl").open("a") as history:
                    history.write((root / "link.json").read_text().strip().replace("\n", "") + "\n")
                last_stats = time.monotonic()
            time.sleep(0.05)
        return 0 if last_success or last_already_received else 1
    finally:
        cancel_manual_preparation()
        interrupted = inflight.keys() | verifying.keys()
        if sender is not None and not config.streaming_repairs:
            interrupted.add(trial)
        prepare_pool.shutdown(wait=True, cancel_futures=True)
        verify_pool.shutdown(wait=True, cancel_futures=True)
        cycle.stop(cycle.error)
        _stop(sender)
        _stop(receiver)
        if rx is not None and rx.poll() is None:
            try:
                _stats(live, rx.pid, "stopped")
            except (OSError, RuntimeError, subprocess.TimeoutExpired):
                pass
        _stop(rx)
        for handle in handles:
            handle.close()
        _write_json(
            root / "stopped.json",
            {
                "trials": trial,
                "last_success": last_success,
                "interrupted_trial": max(interrupted, default=None),
                "cycle": cycle.status(active_cycle),
            },
        )


def _choose_terminal(choice: str) -> str:
    candidates = ("ptyxis", "gnome-terminal", "konsole") if choice == "auto" else (choice,)
    for candidate in candidates:
        if shutil.which(candidate):
            return candidate
    raise ValueError(
        "No supported terminal found; use --headless or install Ptyxis/GNOME Terminal/Konsole"
    )


def _desktop_command(terminal: str, command: list[str], title: str, first: bool) -> list[str]:
    if terminal == "ptyxis":
        return [
            terminal,
            "--new-window" if first else "--tab",
            *(["--maximize"] if first else []),
            f"--title={title}",
            "--",
            *command,
        ]
    if terminal == "gnome-terminal":
        return [terminal, "--window" if first else "--tab", f"--title={title}", "--", *command]
    return [terminal, *([] if first else ["--new-tab"]), "-p", f"tabtitle={title}", "-e", *command]


def _terminal_command(terminal: str, root: Path, role: str, first: bool) -> list[str]:
    return _desktop_command(
        terminal,
        _python("_panel", role, str(root)),
        f"ssync · {role.title()}",
        first,
    )


def _wait_panel(root: Path, role: str, supervisor: subprocess.Popen[Any]) -> None:
    deadline = time.monotonic() + 20
    while not (root / f"panel-{role}.ready").exists():
        if supervisor.poll() is not None or time.monotonic() > deadline:
            raise RuntimeError(f"The {role} view did not start; see {root}")
        time.sleep(0.05)


def _make_monitor(config: LabConfig) -> MonitorApp:
    from .monitor import MonitorApp

    class LabMonitor(MonitorApp):
        def on_ready(self) -> None:
            self.set_interval(0.5, self.check_lab)
            (config.root / "panel-monitor.ready").touch()

        def check_lab(self) -> None:
            _write_json(
                config.root / "monitor.json",
                {
                    "transfers": len(self.snapshots),
                    "completed": self.completed_count,
                    "repairs": self.cumulative_repairs,
                    "ipc_bound": self.ipc_sock is not None,
                },
            )
            if (config.root / "stopped.json").exists():
                self.exit(0)

    return LabMonitor(config.root / "received", 0.2, Path(config.ipc_socket))


def _monitor(config: LabConfig) -> int:
    return _make_monitor(config).run() or 0


def _dashboard(config: LabConfig) -> int:
    from .lab_app import run_dashboard

    return run_dashboard(config)


def _wait_dashboard(root: Path, supervisor: subprocess.Popen[Any]) -> int:
    deadline = time.monotonic() + 20
    while not (root / "dashboard-ready.json").exists():
        if (
            supervisor.poll() is not None
            or time.monotonic() > deadline
            or (root / "dashboard-closed.json").exists()
        ):
            raise RuntimeError(f"The Textual dashboard did not start; see {root}")
        time.sleep(0.05)
    return int(json.loads((root / "dashboard-ready.json").read_text())["pid"])


def _link_command(root: Path, line: str) -> str:
    action = {"b": "blackout", "u": "uplink-off", "r": "restore", "p": "reset", "q": "stop"}.get(
        line.strip().lower()
    )
    if action is not None:
        return _request(root, action)
    direction, changes = parse_change(line)
    return _request(root, "configure", direction=direction, changes=changes)


def _edit_link(root: Path) -> None:
    print(
        "\033[2J\033[HLIVE LINK EDITOR\n"
        "down rate 5mbit delay 100ms loss 2%\n"
        "up rate 128kbit delay 300ms loss 5%\n"
        "For no injected errors/jitter: down loss 0 jitter 0 corrupt 0 (then up).\n"
        "Any subset changes just those parameters. Delay is one-way.\n"
        "b: blackout | u: return off | r: restore | p: startup profile | q: quit lab\n"
        "Enter a blank line or 'back' to return to live statistics.\n"
        "The transfer continues while you edit.\n",
        flush=True,
    )
    while not (root / "stopped.json").exists():
        try:
            line = input("link> ").strip()
        except EOFError:
            return
        if not line or line.lower() == "back":
            return
        try:
            request_id = _link_command(root, line)
        except ValueError as exc:
            print(f"Invalid setting: {exc}", flush=True)
            continue
        response = root / "control-responses" / f"{request_id}.json"
        deadline = time.monotonic() + 10
        while not response.exists() and time.monotonic() < deadline:
            if (root / "stopped.json").exists():
                return
            time.sleep(0.05)
        if response.exists():
            data = json.loads(response.read_text())
            print(data["message"], flush=True)
        else:
            print("No acknowledgement. Restart the lab to load the current controls.", flush=True)


def _panel(role: str, config: LabConfig) -> int:
    root = config.root
    if role == "monitor":
        return _monitor(config)
    title = "Link | e + Enter: edit" if role == "link" else role.title()
    print(f"\033]0;ssync · {title}\007", end="", flush=True)
    print(f"SSYNC {role.upper()}", flush=True)
    print(
        {
            "sender": "Enter: send | q: quit",
            "receiver": "Receiver log | q: quit",
            "link": "e:edit b:off u:up-off r:on p:reset q:quit (then Enter)",
        }[role],
        flush=True,
    )
    (root / f"panel-{role}.ready").touch()
    offset, last_link = 0, ""
    try:
        while not (root / "stopped.json").exists():
            if role == "link":
                path = root / "link.json"
                if path.exists():
                    content = path.read_text()
                    if content != last_link:
                        data = json.loads(content)
                        print(
                            f"\033[2J\033[HSSYNC LINK · {data['mode']}\n"
                            "e: edit | b: blackout | u: return off | r: restore | "
                            "p: reset | q: stop\n\n"
                            f"Forward {TX_HOST} → {RX_HOST}\n{data['forward']}\n"
                            f"Return {RX_HOST} → {TX_HOST}\n{data['return']}",
                            flush=True,
                        )
                        last_link = content
            else:
                path = root / f"{role}.log"
                if path.exists():
                    with path.open() as stream:
                        stream.seek(offset)
                        content = stream.read()
                        offset = stream.tell()
                    print(content, end="", flush=True)
                if role == "sender":
                    for result in sorted(root.glob("result-*.json")):
                        marker = root / f"panel-{result.stem}.seen"
                        if not marker.exists():
                            data = json.loads(result.read_text())
                            label = "VERIFIED" if data["success"] else "FAILED"
                            print(f"Trial {data['trial']}: {label}", flush=True)
                            print("Enter: send | q: quit", flush=True)
                            marker.touch()
            if select.select([sys.stdin], [], [], 0.2)[0]:
                line = sys.stdin.readline()
                if not line:
                    return 0
                if role == "link":
                    if line.strip().lower() == "e":
                        _edit_link(root)
                        last_link = ""
                    else:
                        try:
                            _link_command(root, line)
                        except ValueError as exc:
                            print(
                                f"Invalid command: {exc}. Use e + Enter for the editor.", flush=True
                            )
                    continue
                action = {"q": "stop", "b": "blackout", "u": "uplink-off", "r": "restore"}.get(
                    line.strip().lower()
                )
                if role == "sender" and not line.strip():
                    action = "send"
                if action and (action == "stop" or role == "link" or action == "send"):
                    _request(root, action)
    except KeyboardInterrupt:
        _request(root, "stop")
    return 0


def run_lab(args: argparse.Namespace) -> int:
    if sys.platform != "linux":
        raise ValueError("The tc/netem lab requires Linux")
    for tool in ("unshare", "nsenter", "ip", "tc"):
        if not shutil.which(tool):
            raise ValueError(f"Missing {tool}; install iproute2 and util-linux")
    if not 1 <= args.size_mib <= 1024 or args.rate_bps < 0:
        raise ValueError("size-mib must be 1–1024 and rate-bps must be nonnegative (0 = auto)")
    if not 576 <= args.mtu <= 65535:
        raise ValueError("mtu must be 576–65535")
    largest = max_chunk_size(args.mtu)
    if not 1 <= args.chunk_size <= largest:
        raise ValueError(f"chunk-size must be 1–{largest} for a {args.mtu}-byte MTU (see --mtu)")
    from .uplink import UplinkHealth

    UplinkHealth(
        args.uplink_loss_timeout_s, args.uplink_repeat_after_s, args.uplink_recovery_hold_s
    )
    if not 0 <= args.seed < 2**32 or not math.isfinite(args.timeout) or args.timeout < 0:
        raise ValueError(
            "seed must be uint32 and timeout must be finite and nonnegative (0 = auto)"
        )
    if args.source is not None and not args.source.is_file():
        raise ValueError(f"Source is not a file: {args.source}")
    fec_name = parse_fec_spec(args.fec).name
    _check_namespaces()
    terminal = None
    tmux_binary = None
    in_terminal = sys.stdin.isatty() and sys.stdout.isatty()
    if not args.headless:
        if args.layout == "tmux":
            tmux_binary = shutil.which("tmux")
            if tmux_binary is None:
                raise ValueError(
                    "tmux is required for the pane layout. Install once: sudo apt install tmux"
                )
        if args.layout == "tabs" or not in_terminal:
            terminal = _choose_terminal(args.terminal)
    if not args.headless and importlib.util.find_spec("textual") is None:
        raise ValueError("The monitor needs the ground extra: pip install 'ssync[ground]'")
    if args.output_dir:
        root = args.output_dir.resolve()
        root.mkdir(mode=0o700, parents=True, exist_ok=False)
    else:
        parent = Path("artifacts").resolve()
        parent.mkdir(exist_ok=True)
        root = Path(tempfile.mkdtemp(prefix="lab-", dir=parent))
    (root / "requests").mkdir()
    (root / "received").mkdir()
    source = args.source.resolve() if args.source else root / "source.bin"
    if args.source is None:
        source_info = random_file(source, args.size_mib * 1024**2)
    else:
        source_info = {"path": str(source), "size": source.stat().st_size, "sha256": _hash(source)}
    _write_json(
        root / "source.json",
        source_info,
    )
    _write_json(
        root / "revision.json",
        {
            "git": subprocess.run(
                ["git", "rev-parse", "HEAD"], capture_output=True, text=True
            ).stdout.strip()
            if shutil.which("git")
            else "",
            "python": sys.version,
            "kernel": platform.release(),
            "code_sha256": {
                name: _hash(Path(__file__).with_name(name))
                for name in (
                    "lab.py",
                    "lab_cycle.py",
                    "lab_app.py",
                    "lab_link.py",
                    "lab_pacing.py",
                    "lab_payloads.py",
                    "lab_tmux.py",
                    "sender.py",
                    "receiver.py",
                    "frames.py",
                    "types.py",
                )
            },
        },
    )
    down, up = PROFILES[args.profile]
    with tempfile.TemporaryDirectory(prefix="ssync-lab-ipc-") as ipc:
        config = LabConfig(
            str(root),
            str(source),
            str(Path(ipc) / "monitor.sock"),
            args.profile,
            shlex.split(args.down_netem or down),
            shlex.split(args.up_netem or up),
            args.seed,
            args.rate_bps,
            args.chunk_size,
            not args.no_feedback,
            args.timeout,
            args.headless,
            args.adaptive_repair_window,
            args.adaptive_repair_timeout,
            args.streaming_repairs,
            args.repair_policy,
            args.repair_share,
            args.adaptive_feedback,
            args.uplink_loss_timeout_s,
            args.uplink_repeat_after_s,
            args.uplink_recovery_hold_s,
            args.nodes,
            args.open_loop_repeat,
            args.mtu,
            fec_name,
        )
        _write_json(root / "config.json", dataclasses.asdict(config))
        print(
            f"Local lab: {root}\nProfile: {args.profile}; no sudo. Ctrl-C stops all workers.",
            flush=True,
        )
        with (root / "supervisor.log").open("w") as log:
            supervisor = _spawn(
                [*_namespace_prefix(), *_python("_supervise", str(root))],
                stdout=log,
                stderr=subprocess.STDOUT,
                start_new_session=True,
            )

            def terminated(_sig: int, _frame: object) -> None:
                raise KeyboardInterrupt

            previous_term = signal.signal(signal.SIGTERM, terminated)
            tmux: TmuxLab | None = None
            client: subprocess.Popen[Any] | None = None
            dashboard_pid: int | None = None
            try:
                deadline = time.monotonic() + 25
                while not (root / "ready").exists():
                    if supervisor.poll() is not None or time.monotonic() > deadline:
                        raise RuntimeError(
                            f"Lab startup failed.\n{(root / 'supervisor.log').read_text()}"
                        )
                    time.sleep(0.05)
                if not args.headless and args.layout == "textual":
                    if in_terminal:
                        if _dashboard(config):
                            raise RuntimeError("The Textual dashboard exited with an error")
                        _request(root, "stop")
                    else:
                        assert terminal is not None
                        _run(
                            *_desktop_command(
                                terminal, _python("_dashboard", str(root)), "ssync · Link Lab", True
                            )
                        )
                        dashboard_pid = _wait_dashboard(root, supervisor)
                elif tmux_binary is not None:
                    tmux = TmuxLab(tmux_binary, Path(ipc) / "tmux.sock")
                    size = shutil.get_terminal_size(fallback=(180, 50))
                    tmux.start(
                        {
                            role: _python("_panel", role, str(root))
                            for role in ("sender", "receiver", "monitor", "link")
                        },
                        _python("_request", str(root), "stop"),
                        size.columns,
                        size.lines,
                    )
                    tmux.save(root)
                    for role in tmux.panes:
                        _wait_panel(root, role, supervisor)
                    if in_terminal:
                        print(
                            "Four-pane lab ready: click Sender and press Enter. F12 stops the lab.",
                            flush=True,
                        )
                        client = subprocess.Popen(
                            tmux.attach_command(), env=tmux.client_environment()
                        )
                    else:
                        assert terminal is not None
                        _run(
                            *_desktop_command(terminal, tmux.attach_command(), "ssync · Lab", True)
                        )
                    deadline = time.monotonic() + 20
                    while not tmux.attached():
                        if (
                            supervisor.poll() is not None
                            or time.monotonic() > deadline
                            or (client is not None and client.poll() is not None)
                        ):
                            raise RuntimeError("The tmux display could not attach to the lab")
                        time.sleep(0.05)
                elif terminal is not None:
                    for i, role in enumerate(("receiver", "sender", "link", "monitor")):
                        _run(*_terminal_command(terminal, root, role, i == 0))
                        _wait_panel(root, role, supervisor)
                    print(
                        "Tabs ready. Press Enter in Sender to start; Link has outage controls.",
                        flush=True,
                    )
                detached = False
                while supervisor.poll() is None:
                    if tmux is not None and not detached and not tmux.attached():
                        _request(root, "stop")
                        detached = True
                    if dashboard_pid is not None and not detached:
                        if (root / "dashboard-closed.json").exists() or not Path(
                            f"/proc/{dashboard_pid}"
                        ).exists():
                            _request(root, "stop")
                            detached = True
                    time.sleep(0.2)
                print((root / "supervisor.log").read_text(), end="")
                return supervisor.returncode
            except KeyboardInterrupt:
                print("\nStopping local lab…", flush=True)
                return 130
            finally:
                signal.signal(signal.SIGTERM, previous_term)
                _stop(supervisor, timeout=15)
                if tmux is not None:
                    tmux.stop()
                _stop(client)
                print(f"Lab stopped. Results retained: {root}", flush=True)


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="ssync lab", description=__doc__)
    add_arguments(parser)
    try:
        return run_lab(parser.parse_args(argv))
    except (OSError, ValueError, RuntimeError, subprocess.TimeoutExpired) as exc:
        print(f"ssync lab: {exc}", file=sys.stderr)
        return 2


if __name__ == "__main__":
    args = sys.argv[1:]
    if args and args[0] == "_request":
        _request(Path(args[1]), args[2])
        raise SystemExit(0)
    if args and args[0] == "_hold":
        raise SystemExit(_hold())
    if args and args[0].startswith("_"):
        config = LabConfig.load(Path(args[-1] if args[0] == "_panel" else args[1]))
        if args[0] == "_supervise":
            raise SystemExit(_supervise(config))
        if args[0] == "_receiver":
            raise SystemExit(_receiver(config))
        if args[0] == "_sender_worker":
            from .lab_sender import run

            raise SystemExit(run(config))
        if args[0] == "_sender":
            raise SystemExit(_sender(config, int(args[2])))
        if args[0] == "_panel":
            raise SystemExit(_panel(args[1], config))
        if args[0] == "_dashboard":
            raise SystemExit(_dashboard(config))
        raise SystemExit("Unknown lab worker")
    raise SystemExit(main())
