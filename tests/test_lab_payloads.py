from __future__ import annotations

import json
import shutil
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from ssync.space_sync import lab, lab_payloads
from ssync.space_sync.lab_payloads import NESTED_FILES, select_payload, tree_hash


def test_random_payloads_are_lazy_cached_and_preserve_startup_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    startup = tmp_path / "custom.bin"
    startup.write_bytes(b"user supplied contents")
    original = {"path": str(startup), "size": startup.stat().st_size, "sha256": lab._hash(startup)}
    lab._write_json(tmp_path / "source.json", original)
    first = select_payload(tmp_path, startup, "1kib")
    assert first["size"] == 1024 and lab._hash(Path(first["path"])) == first["sha256"]
    assert select_payload(tmp_path, startup, "1kib") == first
    assert len(list((tmp_path / "payloads").iterdir())) == 1
    monkeypatch.setattr(lab_payloads.secrets, "choice", lambda choices: "64kib")
    random_choice = select_payload(tmp_path, startup, "random")
    assert random_choice["payload"] == "64kib" and random_choice["size"] == 64 * 1024
    assert random_choice["selection"] == "random"
    assert select_payload(tmp_path, startup, "startup")["sha256"] == original["sha256"]
    assert json.loads((tmp_path / "source.json").read_text()) == original
    assert startup.read_bytes() == b"user supplied contents"


@pytest.mark.parametrize("selection", ["../outside", None, 500, {"size": 1024}])
def test_unknown_payload_is_rejected_without_creating_files(
    tmp_path: Path, selection: object
) -> None:
    with pytest.raises(ValueError, match="payload selector"):
        select_payload(tmp_path, tmp_path / "source.bin", selection)
    assert not list(tmp_path.iterdir())


@pytest.mark.parametrize("current", [b"changed!", b"longer new source contents", b""])
def test_startup_selection_refreshes_hash_and_size_for_each_trial(
    tmp_path: Path, current: bytes
) -> None:
    startup = tmp_path / "custom.bin"
    startup.write_bytes(b"original")
    original = {"path": str(startup), "size": 8, "sha256": lab._hash(startup)}
    lab._write_json(tmp_path / "source.json", original)
    first = select_payload(tmp_path, startup, "startup")
    startup.write_bytes(current)
    second = select_payload(tmp_path, startup, "startup")
    assert first["sha256"] == original["sha256"]
    assert second["sha256"] == lab._hash(startup) != first["sha256"]
    assert second["size"] == len(current)
    assert tuple(second["source_identity"]) == lab_payloads.source_identity(startup)
    assert json.loads((tmp_path / "source.json").read_text()) == original


@pytest.mark.parametrize("replace", [False, True])
def test_startup_selection_rejects_changes_during_hashing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, replace: bool
) -> None:
    startup = tmp_path / "custom.bin"
    startup.write_bytes(b"original")
    lab._write_json(
        tmp_path / "source.json",
        {"path": str(startup), "size": 8, "sha256": lab._hash(startup)},
    )
    digest = lab_payloads.hashlib.sha256

    def change_after_hash() -> Any:
        result = digest()

        def update(block: bytes) -> None:
            result.update(block)
            if replace:
                replacement = tmp_path / "replacement"
                replacement.write_bytes(b"changed!")
                replacement.replace(startup)
            else:
                startup.write_bytes(b"changed!")

        return SimpleNamespace(update=update, hexdigest=result.hexdigest)

    monkeypatch.setattr(lab_payloads.hashlib, "sha256", change_after_hash)
    with pytest.raises(OSError, match="changed while preparing"):
        select_payload(tmp_path, startup, "startup")


def test_startup_preparation_observes_cancellation_between_hash_blocks(tmp_path: Path) -> None:
    startup = tmp_path / "custom.bin"
    startup.write_bytes(b"x" * (2 * 1024**2))
    original = {"path": str(startup), "size": startup.stat().st_size, "sha256": lab._hash(startup)}
    lab._write_json(tmp_path / "source.json", original)
    checks = 0

    def cancelled() -> bool:
        nonlocal checks
        checks += 1
        return checks >= 3

    with pytest.raises(InterruptedError, match="preparation cancelled"):
        select_payload(tmp_path, startup, "startup", stop_requested=cancelled)
    assert checks == 3
    assert json.loads((tmp_path / "source.json").read_text()) == original
    assert lab._hash(startup) == original["sha256"]


def test_nested_tree_verifies_each_path_and_rejects_corruption_and_extra_files(
    tmp_path: Path,
) -> None:
    source = select_payload(tmp_path, tmp_path / "source.bin", "nested")
    assert {item["relative_path"] for item in source["files"]} == set(NESTED_FILES)
    assert select_payload(tmp_path, tmp_path / "source.bin", "nested") == source
    renamed = [dict(item) for item in source["files"]]
    renamed[0]["relative_path"] = "other-name.bin"
    assert tree_hash(renamed) != source["sha256"]
    lab._write_json(tmp_path / "trial-001-source.json", source)
    lab._write_json(tmp_path / "sender-001.json", {"completed": True})
    target = tmp_path / "received" / "trial-001" / "nested-folders"
    shutil.copytree(source["path"], target)
    config = lab.LabConfig(
        str(tmp_path),
        str(tmp_path / "source.bin"),
        str(tmp_path / "monitor.sock"),
        "clean",
        [],
        [],
        42,
        0,
        1200,
        True,
        30,
        False,
    )
    assert lab._verify(config, 1, 0, False)
    corrupt = target / "telemetry/day-001/log.bin"
    corrupt.write_bytes(b"corrupted")
    assert not lab._verify(config, 1, 0, False)
    report = json.loads((tmp_path / "result-001.json").read_text())
    assert sum(not item["success"] for item in report["files"]) == 1
    shutil.copyfile(Path(source["path"]) / "telemetry/day-001/log.bin", corrupt)
    (target / "unexpected.bin").write_bytes(b"extra")
    assert not lab._verify(config, 1, 0, False)
    report = json.loads((tmp_path / "result-001.json").read_text())
    assert report["unexpected_files"] == ["unexpected.bin"]
