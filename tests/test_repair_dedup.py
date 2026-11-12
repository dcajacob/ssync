from __future__ import annotations

import socket
from typing import cast

import pytest

from ssync.space_sync import sender as sender_module
from ssync.space_sync.frames import decode_data_chunk, decode_frame
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.repair_dedup import MAX_RECENT_REPAIR_REQUESTS, RepairRequestDeduplicator
from ssync.space_sync.sender import SpaceSyncSender


def test_identical_requests_coalesce_across_interleaved_requests() -> None:
    dedup = RepairRequestDeduplicator(1)
    assert dedup.admit([(0, 4)], now=0)
    assert dedup.admit([(10, 12)], now=0)
    assert not dedup.admit([(0, 1), (1, 4)], now=10)  # Still queued or active.
    assert dedup.admit([(2, 6)], now=10)  # A different request is immediately eligible.
    dedup.complete([(0, 4)], now=11, serviced=True)
    dedup.complete([(10, 12)], now=11.1, serviced=True)
    assert not dedup.admit([(0, 4)], now=11.9)
    assert dedup.admit([(0, 4)], now=12.01)  # Actual DATA loss remains recoverable.
    assert dedup.suppressed_requests == 2


def test_failed_or_rejected_requests_are_immediately_retryable() -> None:
    dedup = RepairRequestDeduplicator(1)
    assert dedup.admit([(0, 10)], now=0)
    dedup.release([(0, 10)])  # Queue full or worker stopped before service.
    assert dedup.admit([(0, 10)], now=0.01)
    dedup.complete([(0, 10)], now=1, serviced=False)
    assert dedup.admit([(0, 10)], now=1)


def test_recent_request_history_is_bounded_without_expanding_chunks() -> None:
    dedup = RepairRequestDeduplicator(1)
    assert dedup.admit([(0, 2**32 - 1)], now=0)
    assert len(dedup._pending) == 1  # One compact signature, no per-chunk state.
    dedup.release([(0, 2**32 - 1)])
    for i in range(MAX_RECENT_REPAIR_REQUESTS + 1):
        assert dedup.admit([(i, i + 1)], now=1)
        dedup.complete([(i, i + 1)], now=1, serviced=True)
    assert len(dedup._recent) == MAX_RECENT_REPAIR_REQUESTS
    assert ((0, 1),) not in dedup._recent
    assert dedup.admit([(1, 2)], now=2.1)
    assert not dedup._recent


def test_disabled_cooldown_still_coalesces_pending_requests() -> None:
    dedup = RepairRequestDeduplicator(0)
    assert dedup.admit([(0, 1)], now=0)
    assert not dedup.admit([(0, 1)], now=1)
    dedup.complete([(0, 1)], now=2, serviced=True)
    assert dedup.admit([(0, 1)], now=2)


@pytest.mark.parametrize("fail_second", [False, True])
def test_slow_burst_deduplicates_requests_until_completion_and_releases_partial_work(
    monkeypatch: pytest.MonkeyPatch,
    fail_second: bool,
) -> None:
    clock = [0.0]
    monkeypatch.setattr(sender_module.time, "monotonic", lambda: clock[0])
    sender = SpaceSyncSender()
    dedup = RepairRequestDeduplicator(1)
    manifest = TransferManifest.from_bytes(raw=b"abc", file_name="dedup.bin", chunk_size=1)
    failed = False

    def send(**kwargs: object) -> bool:
        nonlocal failed
        chunk = decode_data_chunk(decode_frame(cast(bytes, kwargs["payload"])).payload)
        clock[0] += 2
        assert not dedup.admit([(0, 3)], now=clock[0])
        if fail_second and chunk.chunk_index == 1 and not failed:
            failed = True
            return False
        return True

    monkeypatch.setattr(sender, "_sendto_with_interrupt", send)

    def repair() -> int:
        return sender._send_requested_repairs(
            sock=cast(socket.socket, object()),
            manifest=manifest,
            total_chunks=3,
            chunk_reader=lambda index: b"abc"[index : index + 1],
            destination=("127.0.0.1", 9000),
            missing_ranges=[(0, 3)],
            paced_start_s=0,
            paced_data_bytes=0,
            repair_dedup=dedup,
        )[0]

    assert repair() == (1 if fail_second else 3)
    assert not dedup._pending
    if fail_second:
        assert repair() == 3  # A partial request must not be remembered as fully serviced.
    else:
        assert repair() == 0
        clock[0] += 1.01
        assert repair() == 3


def test_send_exception_releases_the_request(monkeypatch: pytest.MonkeyPatch) -> None:
    sender = SpaceSyncSender()
    dedup = RepairRequestDeduplicator(1)
    manifest = TransferManifest.from_bytes(raw=b"abc", file_name="dedup.bin", chunk_size=1)

    def fail(**kwargs: object) -> bool:
        raise OSError("send failed")

    monkeypatch.setattr(sender, "_sendto_with_interrupt", fail)
    with pytest.raises(OSError, match="send failed"):
        sender._send_requested_repairs(
            sock=cast(socket.socket, object()),
            manifest=manifest,
            total_chunks=3,
            chunk_reader=lambda index: b"abc"[index : index + 1],
            destination=("127.0.0.1", 9000),
            missing_ranges=[(0, 3)],
            paced_start_s=0,
            paced_data_bytes=0,
            repair_dedup=dedup,
        )
    assert not dedup._pending and not dedup._recent
