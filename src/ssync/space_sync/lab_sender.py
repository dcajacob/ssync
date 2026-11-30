"""Persistent lab sender. Its command queue is separate from supervisor controls."""

from __future__ import annotations

import dataclasses
import json
import logging
import os
import signal
import time
from collections.abc import Callable
from pathlib import Path
from typing import Any

from .endpoint import Endpoint
from .fec import parse_fec_spec
from .lab_feedback import LabFeedback
from .lab_pacing import WIRE_OVERHEAD_BYTES, LabPacer
from .sender import SpaceSyncSender
from .sender_session import SenderSession, TransferHandle
from .types import ReceiverConfig, SenderConfig


def run(config: Any) -> int:
    from .lab import RX_HOST, TX_HOST, _die_with_parent

    _die_with_parent()
    logging.basicConfig(level=logging.INFO, format="%(asctime)s %(message)s")
    stopped = False

    def stop(_sig: int, _frame: object) -> None:
        nonlocal stopped
        stopped = True

    signal.signal(signal.SIGTERM, stop)
    signal.signal(signal.SIGINT, stop)
    settings = SenderConfig(
        chunk_size=config.chunk_size,
        enable_feedback=config.effective_feedback,
        auto_feedback_discovery=False,
        max_data_rate_bps=config.rate_bps,
        feedback_wait_s=3,
        max_feedback_idle_timeouts=20,
        max_repair_rounds=256,
        streaming_repairs=True,
        repair_policy=config.repair_policy,
        repair_share=config.repair_share,
        adaptive_feedback=config.adaptive_feedback,
        uplink_loss_timeout_s=config.uplink_loss_timeout_s,
        uplink_repeat_after_s=config.uplink_repeat_after_s,
        uplink_recovery_hold_s=config.uplink_recovery_hold_s,
        # Lab cycles hold files across long outages; trial timeouts bound replay.
        uplink_max_repeat_passes=0,
        # Open-loop trials repeat until the supervisor reports the payload received.
        open_loop_passes=0 if getattr(config, "open_loop_repeat", True) else 1,
        fec=getattr(config, "fec", "none"),
    )
    pacer = LabPacer(config.root, config.down, config.rate_bps, lambda: stopped)
    feedback_mode = LabFeedback(config.root, config.effective_feedback)
    sender = SpaceSyncSender(settings, data_pacer=pacer, feedback_provider=feedback_mode)
    root = config.root
    queue = root / "sender-requests"
    queue.mkdir(exist_ok=True)
    endpoint: Endpoint | None = None
    if config.node_mode:
        # The spacecraft as a node: it serves the lab's payload cache to the
        # ground's requests and accepts files sent up from the ground.
        (root / "payloads").mkdir(exist_ok=True)
        endpoint = Endpoint(
            TX_HOST,
            9000,
            sender=sender,
            receiver_config=ReceiverConfig(
                root / "uplinked", enable_feedback=config.effective_feedback
            ),
            peer=(RX_HOST, 9000),
            export_dir=root / "payloads",
        )
        endpoint.start()
        opened = endpoint.open_session(RX_HOST, 9000, lambda: stopped)
    else:
        opened = sender.open_session(RX_HOST, 9000, lambda: stopped)
    try:
        return _serve_trials(
            config, opened, settings, pacer, feedback_mode, root, queue, lambda: stopped
        )
    finally:
        if endpoint is not None:
            endpoint.stop()


def _serve_trials(
    config: Any,
    opened: SenderSession,
    settings: SenderConfig,
    pacer: LabPacer,
    feedback_mode: LabFeedback,
    root: Path,
    queue: Path,
    is_stopped: Callable[[], bool],
) -> int:
    from .lab import _trial_source, _write_json

    trials: dict[int, dict[str, Any]] = {}
    cancelled_trials: set[int] = set()
    received_trials: set[int] = set()
    current: int | None = None
    interrupted = False  # the session refused work because it is closing
    with opened as session:
        while not (stopped := interrupted or is_stopped()) or trials:
            session.set_feedback_enabled(feedback_mode())
            if not stopped:
                for path in sorted(queue.glob("*.json")):
                    command = json.loads(path.read_text())
                    if command.get("action") == "fec":
                        try:
                            settings.fec = parse_fec_spec(command.get("fec", "none")).name
                        except ValueError:
                            pass
                        path.unlink()
                        continue
                    if command.get("action") == "reset-counters":
                        session.reset_counters()
                        path.unlink()
                        continue
                    trial = int(command["trial"])
                    if command.get("action") == "cancel":
                        cancelled_trials.add(trial)
                        if len(cancelled_trials) > 128:
                            cancelled_trials.remove(min(cancelled_trials))
                        if trial in trials:
                            trials[trial]["cancelled"] = True
                        for handle in trials.get(trial, {}).get("handles", []):
                            session.cancel_transfer(handle)
                        path.unlink()
                        continue
                    if command.get("action") == "received":
                        received_trials.add(trial)
                        if len(received_trials) > 128:
                            received_trials.remove(min(received_trials))
                        path.unlink()
                        continue
                    if current is not None:
                        continue
                    source = _trial_source(config, trial)
                    files = source["files"] if source.get("kind") == "directory" else [source]
                    trials[trial] = {
                        "source": source,
                        "files": files,
                        "handles": [],
                        "names": [],
                        "next": 0,
                        "started": time.monotonic(),
                        "cancelled": trial in cancelled_trials,
                    }
                    current = trial
                    path.unlink()
                    break
            if current is not None:
                state = trials[current]
                handles: list[TransferHandle] = state["handles"]
                primary_complete = all(h.primary_done.is_set() or h.done.is_set() for h in handles)
                # Keep one file ready behind the active primary. A stalled
                # first file must not admit the rest of the directory.
                can_prefill = state["next"] < len(state["files"]) and all(
                    h.primary_done.is_set() or h.done.is_set() for h in handles[:-1]
                )
                if can_prefill or primary_complete:
                    if (
                        state["next"] < len(state["files"])
                        and not stopped
                        and not state.get("cancelled")
                    ):
                        item = state["files"][state["next"]]
                        name = Path(state["source"]["path"]).name
                        if state["source"].get("kind") == "directory":
                            name += "/" + item["relative_path"]
                        prefix = state["source"].get("receiver_prefix", f"trial-{current:03d}")
                        remote_name = f"{prefix}/{name}"
                        try:
                            path = Path(item["path"])
                            size = path.stat().st_size
                            if size > settings.max_live_bytes:
                                raise ValueError("file exceeds sender session allocation limit")
                            if not session.can_submit(size, remote_name):
                                # Keep consuming cancellation commands while
                                # the existing DATA writer frees admission.
                                time.sleep(0.02)
                                continue
                            cycle_pass = int(state["source"].get("cycle", {}).get("pass", 1))
                            handle = session.submit(
                                path,
                                remote_name=remote_name,
                                transfer_id=bytes.fromhex(item["transfer_id"])
                                if item.get("transfer_id")
                                else None,
                                local_sha256_override=bytes.fromhex(item["sha256"])
                                if item.get("source_identity")
                                else None,
                                expected_source_identity=tuple(item["source_identity"])
                                if item.get("source_identity")
                                else None,
                                previously_sent_chunks=int(item.get("previously_sent_chunks", 0)),
                                fec_parity_pass=max(0, cycle_pass - 1),
                            )
                        except InterruptedError:
                            stopped = interrupted = True
                        except (OSError, ValueError) as exc:
                            state["admission_error"] = str(exc)
                            state["next"] = len(state["files"])
                        else:
                            handles.append(handle)
                            state["names"].append(name)
                            state["next"] += 1
                    else:
                        if (
                            not stopped
                            and state["next"] == len(state["files"])
                            and not state.get("cancelled")
                            and not state.get("admission_error")
                        ):
                            _write_json(
                                root / f"primary-{current:03d}.json",
                                {"trial": current, "time": time.monotonic(), "files": len(handles)},
                            )
                        current = None
            for trial, state in list(trials.items()):
                handles = state["handles"]
                # A cycle carries its files over to the next contact itself.
                if trial in received_trials or state["source"].get("cycle"):
                    for h in handles:
                        if not (h.done.is_set() or h.feedback_active or h.automatic_open_loop):
                            session.release_unconfirmed(h)
                if (trial == current or not all(h.done.is_set() for h in handles)) and not stopped:
                    continue
                if stopped:
                    for h in handles:
                        session.cancel_transfer(h)
                    if not all(h.done.is_set() for h in handles):
                        continue
                results = [
                    {
                        **dataclasses.asdict(h.wait()),
                        "relative_path": name,
                        "primary_started_s": h.started_s,
                        "primary_finished_s": h.primary_finished_s,
                    }
                    for h, name in zip(handles, state["names"], strict=True)
                ]
                complete = (
                    not state.get("cancelled")
                    and len(results) == len(state["files"])
                    and all(r["completed"] for r in results)
                )
                transmitted = (
                    not state.get("cancelled")
                    and len(results) == len(state["files"])
                    and all(r["completed"] or r["outcome"] == "sent_unconfirmed" for r in results)
                )
                data = {
                    "completed": complete,
                    "outcome": "cancelled"
                    if state.get("cancelled")
                    else (
                        "verified_complete"
                        if complete
                        else "sent_unconfirmed"
                        if transmitted
                        else "incomplete"
                    ),
                    "files": results,
                    "error": state.get("admission_error"),
                    **{
                        key: sum(r[key] for r in results)
                        for key in (
                            "total_chunks",
                            "repaired_chunks",
                            "repair_rounds",
                            "repeated_chunks",
                        )
                    },
                    "elapsed_s": time.monotonic() - state["started"],
                    "settings": dataclasses.asdict(settings),
                    "source": state["source"],
                    "pacing": {
                        "mode": "follow_downlink",
                        "payload_cap_bps": config.rate_bps,
                        "wire_overhead_bytes": WIRE_OVERHEAD_BYTES,
                        "changes": pacer.changes,
                    },
                    "network_namespace": os.readlink("/proc/self/ns/net"),
                }
                _write_json(root / f"sender-{trial:03d}.json", data)
                print(
                    f"Trial {trial}: {data['outcome']}; {data['repaired_chunks']} repaired",
                    flush=True,
                )
                del trials[trial]
                cancelled_trials.discard(trial)
                received_trials.discard(trial)
                session.reap()
            _write_json(
                root / "sender-state.json",
                {**session.snapshot(), "primary_trial": current, "inflight_trials": list(trials)},
            )
            time.sleep(0.02)
    return 0
