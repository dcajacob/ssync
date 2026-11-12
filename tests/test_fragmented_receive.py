from __future__ import annotations

import errno
import random
import socket
import time
import uuid
from pathlib import Path

import pytest

from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.ranges import ChunkTracker, expand_ranges
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.repair_pipeline import MAX_BATCH_CHUNKS, RepairPipeline
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.types import ReceiverConfig, SenderConfig


def random_tracker(rng: random.Random, total: int, keep: float) -> ChunkTracker:
    tracker = ChunkTracker(total)
    for index in rng.sample(range(total), int(total * keep)):
        tracker.add(index)
    return tracker


@pytest.mark.parametrize("seed", range(20))
def test_contains_and_missing_prefix_agree_with_full_walks(seed: int) -> None:
    rng = random.Random(seed)
    total = rng.randint(1, 300)
    tracker = random_tracker(rng, total, rng.random())
    received = set(expand_ranges(tracker.received_ranges()))
    assert [tracker.contains(i) for i in range(-1, total + 1)] == [
        i in received for i in range(-1, total + 1)
    ]
    assert tracker.range_count() == len(tracker.received_ranges())
    for _ in range(20):
        end, budget = rng.randint(-1, total + 5), rng.randint(0, total + 5)
        expected = expand_ranges(tracker.missing_ranges_upto(end))[:budget]
        assert expand_ranges(tracker.missing_prefix(end, budget)) == expected


@pytest.mark.parametrize("seed", range(30))
def test_repair_requests_from_lowest_holes_match_the_full_hole_list(seed: int) -> None:
    """The receiver passes only a prefix of the holes; requests must not change."""
    rng = random.Random(seed)
    total = rng.randint(50, 4000)
    tracker = random_tracker(rng, total, rng.uniform(0.2, 0.95))
    full, bounded = RepairPipeline(), RepairPipeline()
    batches, batch_chunks = rng.randint(1, 8), rng.choice([1, 4, 32, 256])
    limit = max(1, min(batch_chunks, MAX_BATCH_CHUNKS))
    now = 100.0
    for _ in range(12):
        frontier = rng.randint(0, total)
        settings = {
            "now": now,
            "max_batches": batches,
            "batch_chunks": batch_chunks,
            "retry_timeout": 0.2,
            "request_budget": rng.choice([None, 1, 3, 8]),
            "new_credit": rng.choice([None, 0, limit // 2, batches * limit]),
        }
        prefix = tracker.missing_prefix(frontier, (batches + 1) * limit + bounded.pending_count)
        expected = full.requests(tracker.missing_ranges(), frontier, **settings)  # type: ignore[arg-type]
        assert bounded.requests(prefix, frontier, **settings) == expected  # type: ignore[arg-type]
        assert bounded.pending_count == full.pending_count
        # Some requested chunks arrive before the next tick.
        for batch in list(full.batches):
            for chunk in sorted(batch.pending):
                if rng.random() < 0.6:
                    tracker.add(chunk)
                    full.received(chunk, now, 0.2)
                    bounded.received(chunk, now, 0.2)
        now += rng.choice([0.05, 0.3])


def test_receive_cost_does_not_grow_with_fragmentation(tmp_path: Path) -> None:
    receiver = SpaceSyncReceiver(
        "127.0.0.1", 0, ReceiverConfig(tmp_path / "received", enable_feedback=True)
    )
    receiver.start()
    holes, total = 60_000, 400_000
    manifest = TransferManifest(uuid.uuid4().bytes, "big.bin", total * 8, 8, total, b"\0" * 32)
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            sock.bind(("127.0.0.1", 0))
            address = sock.getsockname()
            receiver._prepare_transfer(sock, manifest, address)
            with receiver._lock:
                transfer = receiver._transfers[manifest.transfer_id]
                transfer.tracker._received_ranges = [(i, i + 1) for i in range(0, 2 * holes, 2)]
                transfer.tracker._received_count = holes
                transfer.highest_chunk_seen = 2 * holes - 2
            started = time.perf_counter()
            for index in range(2 * holes, 2 * holes + 20_000):
                receiver._accept_data(sock, manifest.transfer_id, index, b"x" * 8, address)
            elapsed = time.perf_counter() - started
            # A duplicate and a hole inside the fragmented region are still told apart.
            receiver._accept_data(sock, manifest.transfer_id, 10, b"y" * 8, address)
            receiver._accept_data(sock, manifest.transfer_id, 11, b"y" * 8, address)
            with receiver._lock:
                assert transfer.tracker.received_count() == holes + 20_001
                assert transfer.mapped_file is not None
                assert bytes(transfer.mapped_file[80:96]) == b"\0" * 8 + b"y" * 8
                transfer.last_data_s = time.monotonic() - 5
                tick_started = time.perf_counter()
                receiver._send_pipelined_repairs(sock, transfer, time.monotonic())
                tick = time.perf_counter() - tick_started
                assert transfer.repair_pipeline.pending_count > 0
        # The committed code needed about 30 s and 60 ms here; allow wide margins.
        assert elapsed < 5
        assert tick < 0.03
        assert receiver.failure is None
    finally:
        receiver.stop()


def test_large_journal_is_saved_less_often(tmp_path: Path) -> None:
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path / "received"))
    receiver.start()
    try:
        with receiver._lock:
            receiver._flush_journal_locked(force=True)
            interval = receiver.config.journal_flush_interval_s
            receiver._mark_journal_dirty_locked()
            receiver._last_journal_flush_s = time.monotonic() - 2 * interval
            receiver._last_journal_save_cost_s = interval  # a slow save
            receiver._flush_journal_locked(force=False)
            assert receiver._journal_dirty
            receiver._flush_journal_locked(force=True)  # state changes still commit at once
            assert not receiver._journal_dirty
            receiver._mark_journal_dirty_locked()
            receiver._last_journal_flush_s = time.monotonic() - 2 * interval
            receiver._last_journal_save_cost_s = 0.0
            receiver._flush_journal_locked(force=False)
            assert not receiver._journal_dirty
    finally:
        receiver.stop()


@pytest.mark.parametrize(
    ("error", "outcome"),
    [
        (OSError(errno.ENETUNREACH, "Network is unreachable"), "network_error"),
        (RuntimeError("bug"), "failed"),
    ],
)
def test_send_errors_are_not_reported_as_a_changed_source(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, error: Exception, outcome: str
) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"x" * 5000)
    sender = SpaceSyncSender(SenderConfig(chunk_size=1000, auto_feedback_discovery=False))

    def refuse(**_kwargs: object) -> bool:
        raise error

    monkeypatch.setattr(sender, "_sendto_with_interrupt", refuse)
    with sender.open_session("127.0.0.1", 19999) as session:
        result = session.submit(source).wait(5)
    assert result.outcome == outcome
    assert not result.completed and not result.transmission_complete
