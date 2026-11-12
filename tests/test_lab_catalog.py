from __future__ import annotations

import copy
from pathlib import Path
from typing import Any

import pytest

from ssync.space_sync.lab_catalog import CycleTransfers, PayloadCache, entries, receiver_target


def test_cycle_reuses_open_loop_ids_paths_and_frontier(tmp_path: Path) -> None:
    cache = PayloadCache(tmp_path, tmp_path / "unused")
    catalog = CycleTransfers()
    original = cache.get("nested")
    original["cycle"] = {"run": 1, "pass": 1}
    first = catalog.assign(original, 1, 1200, False)
    later = cache.get("nested")
    later["cycle"] = {"run": 1, "pass": 2}
    second = catalog.assign(later, 8, 1200, False)
    assert first["receiver_prefix"] == second["receiver_prefix"] == "trial-001"
    assert [item["transfer_id"] for item in entries(first)] == [
        item["transfer_id"] for item in entries(second)
    ]
    assert [item["previously_sent_chunks"] for item in entries(second)] == [
        (item["size"] + 1199) // 1200 for item in entries(first)
    ]
    assert receiver_target(tmp_path, second, 8) == tmp_path / "received/trial-001/nested-folders"
    # A recovered feedback link heals that original transaction once.
    recovered = catalog.assign(copy.deepcopy(later), 15, 1200, True)
    assert recovered["receiver_prefix"] == "trial-001"
    fresh = cache.get("nested")
    fresh["cycle"] = {"run": 1, "pass": 4}
    assert "receiver_prefix" not in catalog.assign(fresh, 22, 1200, True)


def test_cycle_identity_changes_with_source_version_geometry_or_new_run(tmp_path: Path) -> None:
    cache = PayloadCache(tmp_path, tmp_path / "unused")
    catalog = CycleTransfers()

    def prepare(trial: int, chunk: int = 1200, run: int = 1) -> dict:
        source = cache.get("1kib")
        source["cycle"] = {"run": run, "pass": trial}
        return catalog.assign(source, trial, chunk, False)

    first = prepare(1)
    path = Path(first["path"])
    path.write_bytes(b"x" * 1024)
    changed = prepare(2)
    assert changed["sha256"] != first["sha256"]
    assert changed["transfer_id"] != first["transfer_id"]
    geometry = prepare(3, 600)
    assert geometry["transfer_id"] != changed["transfer_id"]
    restarted = prepare(4, 600, 2)
    assert restarted["transfer_id"] != geometry["transfer_id"]
    catalog.discard(restarted["receiver_prefix"])
    assert prepare(5, 600, 2)["transfer_id"] != restarted["transfer_id"]


def test_payload_cache_avoids_preparing_unchanged_payload_twice(
    tmp_path: Path,
    monkeypatch,
) -> None:
    from ssync.space_sync import lab_catalog

    cache = PayloadCache(tmp_path, tmp_path / "unused")
    source = cache.get("64kib")
    monkeypatch.setattr(
        lab_catalog,
        "select_payload",
        lambda *args: (_ for _ in ()).throw(AssertionError("unchanged payload was prepared twice")),
    )
    again = cache.get("64kib")
    assert source == again and source is not again


@pytest.mark.parametrize("order", [(1, 2, 3), (3, 1, 2)])
def test_repeat_verification_credits_one_receipt_in_any_completion_order(
    order: tuple[int, int, int],
) -> None:
    catalog = CycleTransfers()
    results: list[dict[str, Any]] = []
    for trial in order:
        result = {
            "trial": trial,
            "source": {"receiver_prefix": "trial-001"},
            "success": trial != 3,
            "already_received": trial == 3,
        }
        catalog.classify_verification(result)
        results.append(result)
        catalog.prune_verifications([{"receiver_prefix": "trial-001"}])
    assert sum(result["success"] for result in results) == 1
    assert sum(result["already_received"] for result in results) == 2
    catalog.prune_verifications([])
    assert not catalog._verified_prefixes
