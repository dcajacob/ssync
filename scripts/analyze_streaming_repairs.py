"""Summarize qualification traces without counting duplicate DATA as useful."""

from __future__ import annotations

import json
import struct
import sys
from pathlib import Path
from typing import Any

TRACE = struct.Struct("<Q16sBII")


def records(path: Path) -> list[tuple[int, bytes, int, int, int]]:
    if not path.exists():
        return []
    raw = path.read_bytes()
    return list(TRACE.iter_unpack(raw))


def analyze(root: Path) -> dict[str, Any]:
    config = json.loads((root / "config.json").read_text())
    from ssync.space_sync.lab_pacing import link_rate_bps

    rate = link_rate_bps(config["down"])
    tx = records(root / "tx.bin")
    rx = records(root / "rx.bin")
    results = [json.loads(p.read_text()) for p in sorted(root.glob("result-*.json"))]
    by_tid: dict[bytes, dict[str, Any]] = {}
    for ns, tid, repair, index, wire in tx:
        state = by_tid.setdefault(
            tid,
            {
                "first": ns,
                "last": ns,
                "primary_last": ns,
                "wire": 0,
                "primary": 0,
                "repair": 0,
                "seen": set(),
                "duplicates": 0,
            },
        )
        state["last"] = ns
        state["wire"] += wire
        state["repair" if repair else "primary"] += 1
        state["duplicates"] += int(index in state["seen"])
        state["seen"].add(index)
        if not repair:
            state["primary_last"] = ns
    spans = sorted(
        (state["first"], state["primary_last"])
        for state in by_tid.values()
        if state["primary_last"] > state["first"]
    )
    merged: list[list[int]] = []
    for start, stop in spans:
        if merged and start <= merged[-1][1]:
            merged[-1][1] = max(merged[-1][1], stop)
        else:
            merged.append([start, stop])
    span_ns = sum(b - a for a, b in merged)
    active_wire = sum(wire for ns, _, _, _, wire in tx if any(a <= ns <= b for a, b in merged))
    unique: dict[bytes, set[int]] = {}
    duplicate_rx = 0
    for _, tid, _, index, _ in rx:
        seen = unique.setdefault(tid, set())
        duplicate_rx += int(index in seen)
        seen.add(index)
    trials = []
    for result in results:
        sender = result["sender"]
        source = result["source"]
        trials.append(
            {
                "trial": result["trial"],
                "payload": source.get("payload"),
                "bytes": source["size"],
                "elapsed_s": sender["elapsed_s"],
                "verified_goodput_bps": source["size"] * 8 / sender["elapsed_s"],
                "repair_chunks": sender["repaired_chunks"],
                "success": result["success"],
            }
        )
    run_summary = json.loads((root / "run-summary.json").read_text())
    return {
        "case": root.name,
        "cycle_elapsed_s": run_summary["elapsed_s"],
        "cycle_verified_goodput_bps": sum(r["source"]["size"] for r in results)
        * 8
        / run_summary["elapsed_s"],
        "primary_ready_offered_utilization": active_wire * 8 / (span_ns / 1e9) / rate
        if span_ns
        else 0,
        "primary_ready_s": span_ns / 1e9,
        "tx_DATA": len(tx),
        "retransmitted_DATA": sum(s["duplicates"] for s in by_tid.values()),
        "rx_DATA": len(rx),
        "rx_duplicate_DATA": duplicate_rx,
        "unique_received_chunks": sum(len(x) for x in unique.values()),
        "trials": trials,
    }


def main(parent: Path) -> None:
    runs = [
        analyze(root) for root in sorted(parent.iterdir()) if (root / "run-summary.json").exists()
    ]
    comparisons = []
    for run in runs:
        if "-legacy-" in run["case"]:
            continue
        profile = run["case"].split("-")[0]
        baseline = next((r for r in runs if r["case"] == f"{profile}-legacy-seed42"), None)
        if baseline:
            for trial, old in zip(run["trials"], baseline["trials"], strict=True):
                comparisons.append(
                    {
                        "case": run["case"],
                        "payload": trial["payload"],
                        "goodput_ratio": trial["verified_goodput_bps"]
                        / old["verified_goodput_bps"],
                    }
                )
    aggregate = []
    for run in runs:
        if "-legacy-" in run["case"] or not run["case"].endswith("seed42"):
            continue
        profile = run["case"].split("-")[0]
        old = next(r for r in runs if r["case"] == f"{profile}-legacy-seed42")
        aggregate.append(
            {
                "case": run["case"],
                "verified_goodput_ratio": run["cycle_verified_goodput_bps"]
                / old["cycle_verified_goodput_bps"],
                "offered_utilization": run["primary_ready_offered_utilization"],
            }
        )
    report = {"runs": runs, "comparisons": comparisons, "aggregate_comparisons": aggregate}
    (parent / "analysis.json").write_text(json.dumps(report, indent=2) + "\n")
    for run in runs:
        print(
            run["case"],
            f"offered={run['primary_ready_offered_utilization']:.2%}",
            f"retransmitted={run['retransmitted_DATA']} rxdup={run['rx_duplicate_DATA']}",
        )


if __name__ == "__main__":
    main(Path(sys.argv[1]))
