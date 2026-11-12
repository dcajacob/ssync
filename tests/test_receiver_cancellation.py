from __future__ import annotations

import json
import os
import socket
import threading
import time
from dataclasses import replace
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import Mock

import pytest

from ssync.space_sync import receiver as receiver_module
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.output_dir import (
    clear_acknowledged_at,
    read_clear_request,
    write_clear_request,
)
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.types import ReceiverConfig

PEER = ("127.0.0.1", 12345)


def _partial(receiver: SpaceSyncReceiver, name: str) -> TransferManifest:
    manifest = TransferManifest.from_bytes(raw=b"abcdefgh", file_name=name, chunk_size=4)
    sock = Mock(spec=socket.socket)
    receiver._prepare_transfer(sock, manifest, PEER)
    receiver._accept_data(sock, manifest.transfer_id, 0, b"abcd", PEER)
    return manifest


def _maintain(receiver: SpaceSyncReceiver) -> None:
    receiver._maintenance_thread = threading.Thread(
        target=lambda: receiver._supervise(receiver._run_maintenance_loop)
    )
    receiver._maintenance_thread.start()


def _wait_for(predicate: Any) -> None:
    deadline = time.monotonic() + 2
    while not predicate():
        assert time.monotonic() < deadline
        time.sleep(0.01)


@pytest.mark.parametrize("fault", ["unlink", "journal"])
def test_cancellation_retries_io_failures_without_aborting_the_batch(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path))
    cancelled = [_partial(receiver, f"trial-001/{name}.bin") for name in ("a", "b")]
    unrelated = _partial(receiver, "trial-002/c.bin")
    parts = [receiver._transfers[m.transfer_id].part_path for m in cancelled]
    receiver._flush_journal_locked(force=True)
    operation = "unlink" if fault == "unlink" else "write_journal"
    original = getattr(receiver._storage, operation)
    attempts = 0

    def fail_once(*args: Any, **kwargs: Any) -> None:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise OSError(f"one-shot {fault} error")
        original(*args, **kwargs)

    monkeypatch.setattr(receiver._storage, operation, fail_once)
    try:
        assert receiver.cancel_transfers("trial-001") == 2
        if fault == "unlink":
            assert not parts[1].exists()
        else:
            # A failed cancellation commit must leave staging intact until
            # its pending cancellation record has reached the journal.
            assert all(part.exists() for part in parts)
            records = json.loads(receiver._journal_path().read_text())["transfers"]
            assert all(item["cancelled"] for item in records[:2])
        assert unrelated.transfer_id in receiver._transfers
        for manifest in cancelled:
            receiver._prepare_transfer(Mock(), manifest, PEER)
            receiver._accept_data(Mock(), manifest.transfer_id, 1, b"efgh", PEER)
        assert not (tmp_path / "trial-001").exists()
        _maintain(receiver)
        _wait_for(lambda: all(not part.exists() for part in parts))
        _wait_for(
            lambda: (
                [
                    item["transfer_id_hex"]
                    for item in json.loads(receiver._journal_path().read_text())["transfers"]
                ]
                == [unrelated.transfer_id.hex()]
            )
        )
        assert attempts >= 2
        assert receiver.failure is None
        assert receiver.cancel_transfers("trial-001") == 0
        assert unrelated.transfer_id in receiver._transfers
    finally:
        receiver.stop()


def test_restart_retries_pending_cancellation_and_rejects_its_late_packets(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    config = ReceiverConfig(tmp_path)
    receiver = SpaceSyncReceiver("127.0.0.1", 0, config)
    manifest = _partial(receiver, "trial-001/file.bin")
    part = receiver._transfers[manifest.transfer_id].part_path

    def unavailable(*args: Any, **kwargs: Any) -> None:
        raise OSError("temporarily unavailable staging unlink")

    monkeypatch.setattr(receiver._storage, "unlink", unavailable)
    assert receiver.cancel_transfers("trial-001") == 1
    assert json.loads(receiver._journal_path().read_text())["transfers"][0]["cancelled"]
    receiver.stop()

    restored = SpaceSyncReceiver("127.0.0.1", 0, config)
    try:
        restored._load_journal()
        pending = restored._transfers[manifest.transfer_id]
        assert pending.cancelled and pending.finalized and pending.mapped_file is None
        restored._prepare_transfer(Mock(), manifest, PEER)
        restored._accept_data(Mock(), manifest.transfer_id, 1, b"efgh", PEER)
        assert pending.tracker.received_count() == 1
        _maintain(restored)
        _wait_for(lambda: not part.exists())
        _wait_for(lambda: json.loads(restored._journal_path().read_text())["transfers"] == [])
        restored._prepare_transfer(Mock(), manifest, PEER)
        assert manifest.transfer_id not in restored._transfers
        assert not (tmp_path / "trial-001/file.bin").exists()
        assert restored.failure is None
    finally:
        restored.stop()


@pytest.mark.parametrize("fault", ["none", "unlink", "journal_before", "journal_after"])
def test_cancellation_tombstones_survive_cleanup_and_restart(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path))
    manifest = _partial(receiver, "trial-001/file.bin")
    receiver._flush_journal_locked(force=True)
    operation = "unlink" if fault == "unlink" else "write_journal"
    original = getattr(receiver._storage, operation)
    attempts = 0

    def fail_once(*args: Any, **kwargs: Any) -> None:
        nonlocal attempts
        attempts += 1
        if (fault in {"unlink", "journal_before"} and attempts == 1) or (
            fault == "journal_after" and attempts == 2
        ):
            raise OSError("one-shot cancellation I/O failure")
        original(*args, **kwargs)

    if fault != "none":
        monkeypatch.setattr(receiver._storage, operation, fail_once)
    assert receiver.cancel_transfers("trial-001") == 1
    saved = json.loads(receiver._journal_path().read_text())
    assert saved["cancelled_ids"] == [manifest.transfer_id.hex()]
    assert saved["cancelled_prefixes"] == ["trial-001/"]
    # Simulate a process exit without giving stop() another journal attempt.
    for transfer in receiver._transfers.values():
        receiver._close_transfer_mmap(transfer, flush=False)

    restored = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path))
    try:
        restored._load_journal()
        restored._retry_cancelled_transfers_locked()
        restored._flush_journal_locked(force=True)
        assert not restored._transfers
        assert not list((tmp_path / ".ssync-state").glob("*.part"))
        # The ID and directory tombstones each reject work independently.
        renamed = replace(manifest, file_name="elsewhere/renamed.bin")
        later = TransferManifest.from_bytes(
            raw=b"ijklmnop", file_name="trial-001/later.bin", chunk_size=4
        )
        for late in (manifest, renamed, later):
            restored._prepare_transfer(Mock(), late, PEER)
            restored._accept_data(Mock(), late.transfer_id, 0, b"abcd", PEER)
        assert not restored._transfers and not restored._pending_pre_metadata
        assert not (tmp_path / "trial-001").exists()
        assert not (tmp_path / "elsewhere").exists()
        assert json.loads(restored._journal_path().read_text())["cancelled_ids"]
    finally:
        restored.stop()
        receiver.stop()


def test_cancellation_commits_pending_record_before_unlink(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path))
    manifest = _partial(receiver, "trial-001/file.bin")
    original = receiver._storage.unlink

    def inspect_commit(relative: str, **kwargs: Any) -> None:
        journal = json.loads(receiver._journal_path().read_text())
        assert journal["cancelled_ids"] == [manifest.transfer_id.hex()]
        assert journal["cancelled_prefixes"] == ["trial-001/"]
        assert journal["transfers"][0]["cancelled"]
        original(relative, **kwargs)

    monkeypatch.setattr(receiver._storage, "unlink", inspect_commit)
    try:
        receiver.cancel_transfers("trial-001")
        assert not receiver._transfers
    finally:
        receiver.stop()


def test_cancellation_journal_fields_are_bounded_and_optional(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(receiver_module, "_CANCELLATION_TOMBSTONE_LIMIT", 2)
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path))
    for index in range(3):
        receiver._remember_cancelled_id(index.to_bytes(16, "big"))
        receiver.cancel_transfers(f"trial-{index}")
    receiver.stop()
    restored = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path))
    try:
        restored._load_journal()
        assert list(restored._cancelled_ids) == [index.to_bytes(16, "big") for index in (1, 2)]
        assert list(restored._cancelled_prefixes) == ["trial-1/", "trial-2/"]
    finally:
        restored.stop()
    # Older journals omit both fields, and malformed additions are ignored.
    for additions in ({}, {"cancelled_ids": [None, "bad"], "cancelled_prefixes": [None, "../"]}):
        receiver._storage.write_journal(json.dumps({"transfers": [], **additions}).encode())
        legacy = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path))
        try:
            legacy._load_journal()
            assert not legacy._cancelled_ids and not legacy._cancelled_prefixes
        finally:
            legacy.stop()


def test_clear_releases_persisted_cancellation_tombstones(tmp_path: Path) -> None:
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path))
    manifest = _partial(receiver, "trial-001/file.bin")
    try:
        receiver.cancel_transfers("trial-001")
        write_clear_request(tmp_path)
        receiver._maybe_handle_clear_request()
        saved = json.loads(receiver._journal_path().read_text())
        assert not saved["cancelled_ids"] and not saved["cancelled_prefixes"]
        receiver._prepare_transfer(Mock(), manifest, PEER)
        assert manifest.transfer_id in receiver._transfers
    finally:
        receiver.stop()


def test_cancellation_during_hashing_never_publishes_after_cleanup_failure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path))
    manifest = _partial(receiver, "trial-001/file.bin")
    part = receiver._transfers[manifest.transfer_id].part_path
    entered, release = threading.Event(), threading.Event()
    original_hash, original_unlink = receiver._hash_stream, receiver._storage.unlink

    def blocked_hash(stream: Any, *kind: Any) -> bytes:
        entered.set()
        assert release.wait(2)
        return original_hash(stream, *kind)

    def unlink_once(relative: str, **kwargs: Any) -> None:
        monkeypatch.setattr(receiver._storage, "unlink", original_unlink)
        raise OSError("one-shot unlink error")

    monkeypatch.setattr(receiver, "_hash_stream", blocked_hash)
    monkeypatch.setattr(receiver._storage, "unlink", unlink_once)
    worker = threading.Thread(
        target=lambda: receiver._accept_data(Mock(), manifest.transfer_id, 1, b"efgh", PEER)
    )
    worker.start()
    try:
        assert entered.wait(2)
        assert receiver.cancel_transfers("trial-001") == 1
        assert receiver._transfers[manifest.transfer_id].cancelled
        release.set()
        worker.join(timeout=2)
        assert not worker.is_alive()
        assert not (tmp_path / "trial-001/file.bin").exists()
        assert not receiver.completed_transfers
        _maintain(receiver)
        _wait_for(lambda: not part.exists())
        assert receiver.failure is None
    finally:
        release.set()
        worker.join(timeout=2)
        receiver.stop()


@pytest.mark.parametrize("fault", ["journal", "acknowledgment"])
def test_clear_retries_commit_without_erasing_later_arrivals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path))
    old = _partial(receiver, "before/file.bin")
    old_part = receiver._transfers[old.transfer_id].part_path
    receiver._flush_journal_locked(force=True)
    owner: Any = receiver._storage if fault == "journal" else receiver_module
    operation = "write_journal" if fault == "journal" else "acknowledge_clear_request"
    original = getattr(owner, operation)
    attempts = 0

    def fail_once(*args: Any, **kwargs: Any) -> Any:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            raise OSError(f"one-shot {fault} error")
        return original(*args, **kwargs)

    monkeypatch.setattr(owner, operation, fail_once)
    try:
        write_clear_request(tmp_path)
        receiver._maybe_handle_clear_request()
        cutoff = receiver._clear_completed_at_s
        assert receiver._clear_pending and cutoff is not None
        assert not old_part.exists() and clear_acknowledged_at(tmp_path) == 0
        newer = _partial(receiver, "after/file.bin")
        new_transfer = receiver._transfers[newer.transfer_id]
        assert new_transfer.last_arrival_s > cutoff
        _maintain(receiver)
        _wait_for(lambda: not receiver._clear_pending)
        assert clear_acknowledged_at(tmp_path) == cutoff
        assert newer.transfer_id in receiver._transfers
        assert new_transfer.part_path.exists()
        assert receiver.failure is None
    finally:
        receiver.stop()


def test_new_clear_request_during_ack_retry_clears_the_newer_payload(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path))
    _partial(receiver, "before/file.bin")
    original = receiver_module.acknowledge_clear_request

    def fail_once(*args: Any, **kwargs: Any) -> float:
        monkeypatch.setattr(receiver_module, "acknowledge_clear_request", original)
        raise OSError("one-shot acknowledgment error")

    monkeypatch.setattr(receiver_module, "acknowledge_clear_request", fail_once)
    try:
        write_clear_request(tmp_path)
        receiver._maybe_handle_clear_request()
        first_cutoff = receiver._clear_completed_at_s
        assert receiver._clear_pending and first_cutoff is not None
        newer = _partial(receiver, "after/file.bin")
        new_part = receiver._transfers[newer.transfer_id].part_path
        write_clear_request(tmp_path)
        _maintain(receiver)
        _wait_for(lambda: not receiver._clear_pending)
        assert clear_acknowledged_at(tmp_path) > first_cutoff
        assert not new_part.exists() and not receiver._transfers
        assert receiver.failure is None
    finally:
        receiver.stop()


@pytest.mark.parametrize("fault", ["acknowledge_clear_request", "finish_clear_request"])
def test_restart_finishes_clear_without_erasing_post_clear_arrivals(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fault: str
) -> None:
    config = ReceiverConfig(tmp_path)
    receiver = SpaceSyncReceiver("127.0.0.1", 0, config)
    _partial(receiver, "before/file.bin")
    newer: TransferManifest
    cutoff: float | None = None
    with monkeypatch.context() as patch:

        def unavailable(*args: Any, **kwargs: Any) -> None:
            raise OSError("temporarily unavailable clear acknowledgment")

        patch.setattr(receiver_module, fault, unavailable)
        write_clear_request(tmp_path)
        receiver._maybe_handle_clear_request()
        assert receiver._clear_pending
        cutoff = receiver._clear_completed_at_s
        assert cutoff is not None and read_clear_request(tmp_path) is not None
        newer = _partial(receiver, "after/file.bin")
        receiver.stop()

    restored = SpaceSyncReceiver("127.0.0.1", 0, config)
    try:
        restored._load_journal()
        assert restored._clear_pending and restored._clear_completed_at_s == cutoff
        assert newer.transfer_id in restored._transfers
        part = restored._transfers[newer.transfer_id].part_path
        restored._maybe_handle_clear_request()
        assert not restored._clear_pending
        assert read_clear_request(tmp_path) is None
        assert clear_acknowledged_at(tmp_path) == cutoff
        assert newer.transfer_id in restored._transfers and part.exists()
    finally:
        restored.stop()


@pytest.mark.parametrize("fault", ["acknowledge_clear_request", "finish_clear_request"])
@pytest.mark.parametrize("legacy", [False, True])
@pytest.mark.parametrize("restart", ["same_boot", "lower_uptime", "higher_uptime"])
def test_reboot_preserves_completed_clear_and_its_newer_payloads(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    fault: str,
    legacy: bool,
    restart: str,
) -> None:
    from ssync.space_sync import output_dir as output_module

    uptime = 500.0
    clock = SimpleNamespace(monotonic=lambda: uptime, time=lambda: 3000.0)
    monkeypatch.setattr(receiver_module, "time", clock)
    monkeypatch.setattr(output_module, "time", clock)
    monkeypatch.setattr(output_module, "_BOOT_ID", "old-boot")
    monkeypatch.setattr(output_module, "_BOOT_STARTED_AT_S", 2000.0)
    config = ReceiverConfig(tmp_path, enable_feedback=False)
    receiver = SpaceSyncReceiver("127.0.0.1", 0, config)
    _partial(receiver, "before/file.bin")
    with monkeypatch.context() as patch:
        patch.setattr(receiver_module, fault, Mock(side_effect=OSError("ack retry")))
        write_clear_request(tmp_path)
        receiver._maybe_handle_clear_request()
    assert receiver._clear_pending and receiver._clear_physically_completed
    assert receiver._clear_completed_at_s == 500

    uptime = 501.0
    newer = _partial(receiver, "after/partial.bin")
    complete = TransferManifest.from_bytes(
        raw=b"new file", file_name="after/complete.bin", chunk_size=4
    )
    receiver._prepare_transfer(Mock(), complete, PEER)
    receiver._accept_data(Mock(), complete.transfer_id, 0, b"new ", PEER)
    receiver._accept_data(Mock(), complete.transfer_id, 1, b"file", PEER)
    receiver.stop()
    assert (tmp_path / "after/complete.bin").read_bytes() == b"new file"
    journal_path = receiver._journal_path()
    saved = json.loads(journal_path.read_text())
    assert saved["pending_clear"]["physically_completed"]
    assert saved["pending_clear"]["boot_id"] == "old-boot"
    if legacy:
        # Existing journals recorded completion only through this timestamp.
        saved["pending_clear"].pop("physically_completed")
        saved["pending_clear"].pop("boot_id")
        journal_path.write_text(json.dumps(saved))
        modified_at_s = 2500.0 if restart == "same_boot" else 1000.0
        os.utime(journal_path, (modified_at_s, modified_at_s))
    if restart != "same_boot":
        monkeypatch.setattr(output_module, "_BOOT_ID", "new-boot")
    uptime = 100.0 if restart == "lower_uptime" else 900.0

    restored = SpaceSyncReceiver("127.0.0.1", 0, config)
    try:
        restored._load_journal()
        assert restored._clear_pending and restored._clear_physically_completed
        assert restored._clear_completed_at_s == 500
        part = restored._transfers[newer.transfer_id].part_path
        restored._maybe_handle_clear_request()
        assert not restored._clear_pending and read_clear_request(tmp_path) is None
        assert part.exists()
        assert (tmp_path / "after/complete.bin").read_bytes() == b"new file"
        assert clear_acknowledged_at(tmp_path) == (500 if restart == "same_boot" else 0)
        restored._accept_data(Mock(), newer.transfer_id, 1, b"efgh", PEER)
        assert (tmp_path / "after/partial.bin").read_bytes() == b"abcdefgh"
        # A subsequent generation still performs a real clear on this boot.
        write_clear_request(tmp_path)
        restored._maybe_handle_clear_request()
        assert not (tmp_path / "after").exists()
        assert clear_acknowledged_at(tmp_path) == uptime
    finally:
        restored.stop()
