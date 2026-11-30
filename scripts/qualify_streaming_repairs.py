"""Real netem comparison of legacy and three streaming policies.

Run with the project interpreter. Uses the installed rootless lab helper and
writes all inputs, binary DATA traces, invariant failures and verified results.
"""

from __future__ import annotations

import concurrent.futures
import dataclasses
import hashlib
import json
import shlex
import shutil
import struct
import subprocess
import sys
import tempfile
import threading
import time
from pathlib import Path
from typing import Any

from ssync.space_sync import lab
from ssync.space_sync.lab_cycle import CYCLE_PAYLOADS

TRACE = struct.Struct("<Q16sBII")
MODES = {
    "legacy": (False, "priority", 0.1),
    "priority": (True, "priority", 0.1),
    "weighted05": (True, "weighted", 0.05),
    "weighted10": (True, "weighted", 0.1),
}
SCRIPT = str(Path(__file__).resolve())


def instrument(root: Path, role: str, trial: int = 0) -> int:
    from ssync.space_sync.frames import decode_data_chunk, decode_frame, decode_status
    from ssync.space_sync.receiver import SpaceSyncReceiver
    from ssync.space_sync.sender import SpaceSyncSender
    from ssync.space_sync.types import FrameType

    config = lab.LabConfig.load(root)
    is_rx = role == "_receiver"
    stream = (root / ("rx.bin" if is_rx else "tx.bin")).open("ab", buffering=1024 * 1024)
    events = (root / ("receiver-events.jsonl" if is_rx else "sender-events.jsonl")).open(
        "a", buffering=1
    )
    lock = threading.Lock()
    highest: dict[bytes, int] = {}
    unique: dict[bytes, set[int]] = {}
    last_control_tick: dict[str, tuple[int, int]] = {}

    def event(kind: str, **data: Any) -> None:
        with lock:
            events.write(json.dumps({"event": kind, "time": time.monotonic(), **data}) + "\n")

    send = SpaceSyncSender._sendto_with_interrupt

    def tx(self: Any, **kwargs: Any) -> bool:
        ok = send(self, **kwargs)
        if ok and kwargs.get("data_bytes"):
            chunk = decode_data_chunk(decode_frame(kwargs["payload"]).payload)
            previous = highest.get(chunk.transfer_id, -1)
            repair = chunk.chunk_index <= previous
            highest[chunk.transfer_id] = max(previous, chunk.chunk_index)
            with lock:
                stream.write(
                    TRACE.pack(
                        time.monotonic_ns(),
                        chunk.transfer_id,
                        repair,
                        chunk.chunk_index,
                        len(kwargs["payload"]) + 42,
                    )
                )
        return ok

    accept = SpaceSyncReceiver._accept_data

    def rx(
        self: Any, sock: Any, tid: bytes, index: int, data: bytes, source_addr: Any = None
    ) -> None:
        transfer = self._transfers.get(tid)
        before = transfer.tracker.received_count() if transfer else 0
        accept(self, sock, tid, index, data, source_addr)
        transfer = self._transfers.get(tid)
        count = transfer.tracker.received_count() if transfer else before
        fresh = count > before
        # Completed transfer may be retired between the call and inspection.
        seen = unique.setdefault(tid, set())
        fresh = fresh or index not in seen
        seen.add(index)
        with lock:
            stream.write(TRACE.pack(time.monotonic_ns(), tid, not fresh, index, len(data) + 74))

    control = SpaceSyncReceiver._sendto_best_effort

    def emit(self: Any, sock: Any, payload: bytes, dest: Any, **kwargs: Any) -> bool:
        frame = decode_frame(payload)
        if frame.frame_type == FrameType.STATUS:
            status = decode_status(frame.payload)
            if status.missing_ranges:
                transfer = self._transfers.get(status.transfer_id)
                if len(payload) > 1200:
                    event("violation", reason="STATUS larger than MTU budget", bytes=len(payload))
                if transfer is not None and transfer.primary_frontier is not None:
                    frontier = transfer.primary_frontier.eligible
                    if any(b > frontier for a, b in status.missing_ranges):
                        event("violation", reason="request beyond mature frontier")
                    peer_pending = sum(
                        t.repair_pipeline.pending_count
                        for t in self._transfers.values()
                        if not t.done and not t.finalized and t.source_addr[0] == dest[0]
                    )
                    capacity = transfer.repair_pipeline.window.selected_chunks
                    tick = int(time.monotonic() / 0.05)
                    old_tick, used = last_control_tick.get(dest[0], (tick, 0))
                    used = (used if old_tick == tick else 0) + 1
                    last_control_tick[dest[0]] = tick, used
                    if used > 8:
                        event("violation", reason="peer emission budget", used=used)
                    event(
                        "status",
                        transfer_id=status.transfer_id.hex(),
                        frontier=frontier,
                        pending=peer_pending,
                        capacity=capacity,
                        bytes=len(payload),
                        retry_s=self._repair_response_timeout(transfer),
                    )
        return control(self, sock, payload, dest, **kwargs)

    SpaceSyncSender._sendto_with_interrupt = tx
    SpaceSyncReceiver._accept_data = rx
    SpaceSyncReceiver._sendto_best_effort = emit
    try:
        if is_rx:
            return lab._receiver(config)
        if role == "_sender_worker":
            from ssync.space_sync.lab_sender import run

            return run(config)
        return lab._sender(config, trial)
    finally:
        stream.close()
        events.close()


def supervise(root: Path) -> int:
    config = lab.LabConfig.load(root)
    if config.seed in (43, 44):
        from ssync.space_sync import lab_cycle

        # Additional seeds target overlapping multi-file work. The complete
        # size/profile/policy matrix already runs with seed 42.
        lab_cycle.CYCLE_PAYLOADS = ("1mib", "nested", "16mib", "nested", "16mib", "1mib", "nested")
    from ssync.space_sync.lab_cycle import LabCycle

    started = LabCycle.started

    def finite_cycle(self: LabCycle) -> None:
        started(self)
        if self.index == 0:
            # A naturally finished finite workload drains its seventh trial.
            # The user-facing Stop cycle action now deliberately cancels work.
            self.stop()

    LabCycle.started = finite_cycle
    original = lab._python

    def command(role: str, *args: str) -> list[str]:
        if role in {"_receiver", "_sender", "_sender_worker"}:
            return [sys.executable, "-u", SCRIPT, role, *args]
        return original(role, *args)

    lab._python = command
    return lab._supervise(lab.LabConfig.load(root))


def hashes() -> dict[str, str]:
    return {
        p.name: hashlib.sha256(p.read_bytes()).hexdigest()
        for p in Path(lab.__file__).parent.glob("*.py")
    }


def run_case(parent: Path, profile: str, mode: str, seed: int = 42) -> dict[str, Any]:
    root = parent / f"{profile}-{mode}-seed{seed}"
    root.mkdir()
    (root / "requests").mkdir()
    (root / "received").mkdir()
    inputs = parent / "inputs" / "payloads"
    shutil.copytree(inputs, root / "payloads", copy_function=shutil.copyfile)
    source = root / "payloads/random-1kib.bin"
    down, up = map(shlex.split, lab.PROFILES[profile])
    streaming, policy, share = MODES[mode]
    config = lab.LabConfig(
        str(root),
        str(source),
        str(root / "monitor.sock"),
        profile,
        down,
        up,
        seed,
        0,
        1200,
        True,
        0,
        False,
        True,
        True,
        streaming,
        policy,
        share,
        nodes=False,
    )
    lab._write_json(root / "config.json", dataclasses.asdict(config))
    lab._write_json(
        root / "source.json",
        {"path": str(source), "size": source.stat().st_size, "sha256": lab._hash(source)},
    )
    lab._write_json(root / "code-before.json", hashes())
    started = time.monotonic()
    error = ""
    results = []
    with (root / "supervisor.log").open("w") as log:
        process = lab._spawn(
            [*lab._namespace_prefix(), sys.executable, "-u", SCRIPT, "supervise", str(root)],
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            deadline = time.monotonic() + 30
            while not (root / "ready").exists():
                if process.poll() is not None or time.monotonic() > deadline:
                    raise RuntimeError("lab startup failed")
                time.sleep(0.05)
            lab._request(root, "cycle-start")
            seen = set()
            while len(results) < 7:
                for path in sorted(root.glob("result-*.json")):
                    if path.name not in seen:
                        seen.add(path.name)
                        result = json.loads(path.read_text())
                        results.append(result)
                        print(
                            json.dumps(
                                {
                                    "case": root.name,
                                    "trial": result["trial"],
                                    "success": result["success"],
                                    "elapsed_s": result["sender"].get("elapsed_s"),
                                }
                            ),
                            flush=True,
                        )
                if process.poll() is not None:
                    raise RuntimeError("lab exited during cycle")
                if time.monotonic() - started > 1200:
                    raise TimeoutError("cycle exceeded 20 minutes")
                time.sleep(0.05)
            lab._request(root, "stop")
            process.wait(timeout=20)
        except Exception as exc:
            error = repr(exc)
        finally:
            lab._stop(process)
    violations = []
    for path in root.glob("*events.jsonl"):
        violations.extend(
            x
            for line in path.read_text().splitlines()
            if (x := json.loads(line)).get("event") == "violation"
        )
    summary = {
        "case": root.name,
        "profile": profile,
        "mode": mode,
        "seed": seed,
        "trials": len(results),
        "files": sum(len(r["sender"].get("files", [1])) for r in results),
        "success": len(results) == 7
        and all(r["success"] for r in results)
        and not error
        and not violations,
        "error": error,
        "violations": violations,
        "elapsed_s": time.monotonic() - started,
        "code_unchanged": hashes() == json.loads((root / "code-before.json").read_text()),
    }
    lab._write_json(root / "run-summary.json", summary)
    print(json.dumps(summary), flush=True)
    return summary


def main() -> None:
    Path("artifacts").mkdir(parents=True, exist_ok=True)
    parent = Path(tempfile.mkdtemp(prefix="streaming-qualification-", dir="artifacts")).resolve()
    shutil.copyfile(__file__, parent / "harness.py")
    lab._write_json(parent / "code-start.json", hashes())
    print(f"Campaign: {parent}", flush=True)
    from ssync.space_sync.lab_payloads import select_payload

    inputs = parent / "inputs"
    inputs.mkdir()
    manifest = {
        payload: select_payload(inputs, inputs / "unused", payload) for payload in CYCLE_PAYLOADS
    }
    lab._write_json(parent / "inputs.json", manifest)
    # Compare feedback schedulers; true open-loop is qualified separately.
    profiles = ("clean", "leo_nominal", "leo_stressed", "leo_harsh")
    cases = [(p, m) for p in reversed(profiles) for m in MODES]
    with concurrent.futures.ThreadPoolExecutor(max_workers=4) as pool:
        futures = [pool.submit(run_case, parent, p, m) for p, m in cases]
        futures.extend(
            pool.submit(run_case, parent, "leo_harsh", "priority", seed) for seed in (43, 44)
        )
        summaries = [f.result() for f in futures]
    lab._write_json(
        parent / "report.json", {"success": all(r["success"] for r in summaries), "runs": summaries}
    )
    print(f"Completed: {parent}", flush=True)


if __name__ == "__main__":
    if len(sys.argv) > 1:
        role, root = sys.argv[1], Path(sys.argv[2])
        raise SystemExit(
            supervise(root)
            if role == "supervise"
            else instrument(root, role, int(sys.argv[3]) if len(sys.argv) > 3 else 0)
        )
    main()
