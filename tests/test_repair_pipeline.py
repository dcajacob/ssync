from __future__ import annotations

import socket
import time
from pathlib import Path

import pytest

from ssync.space_sync.frames import TransferStatus, decode_frame, decode_status, encode_status
from ssync.space_sync.ranges import expand_ranges
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.repair_pipeline import (
    MAX_BATCH_CHUNKS,
    MAX_REPAIR_STATUS_BYTES,
    RepairPipeline,
)
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.types import ReceiverConfig, SenderConfig, StatusKind, TransferState


def test_pipeline_requests_are_disjoint_bounded_and_fit_one_datagram() -> None:
    pipeline = RepairPipeline()
    holes = [(index, index + 1) for index in range(0, 10000, 2)]
    requests = pipeline.requests(
        holes, 10000, now=0, max_batches=8, batch_chunks=256, retry_timeout=1.5
    )
    assert len(requests) == 8
    requested = [chunk for ranges in requests for chunk in expand_ranges(ranges)]
    assert len(set(requested)) == len(requested) == 8 * MAX_BATCH_CHUNKS
    assert all(chunk % 2 == 0 for chunk in requested)
    for ranges in requests:
        frame = encode_status(
            TransferStatus(
                transfer_id=b"p" * 16,
                kind=StatusKind.TRANSFER,
                state=TransferState.INCOMPLETE,
                missing_ranges=ranges,
            )
        )
        assert len(frame) <= MAX_REPAIR_STATUS_BYTES
    assert (
        pipeline.requests(holes, 10000, now=0.1, max_batches=8, batch_chunks=256, retry_timeout=1.5)
        == []
    )


def test_completed_batch_opens_slot_without_waiting_for_other_batches() -> None:
    pipeline = RepairPipeline()
    requests = pipeline.requests(
        [(0, 1000)], 1000, now=0, max_batches=3, batch_chunks=32, retry_timeout=1.5
    )
    assert requests == [[(0, 32)], [(32, 64)], [(64, 96)]]
    pipeline.received(999, now=0.1, retry_timeout=1.5)  # Unrelated progress isn't an ACK.
    assert pipeline.pending_count == 96
    for chunk in range(32):
        pipeline.received(chunk, now=0.1, retry_timeout=1.5)
    refill = pipeline.requests(
        [(32, 1000)], 1000, now=0.2, max_batches=3, batch_chunks=32, retry_timeout=1.5
    )
    assert refill == [[(96, 128)]]
    assert pipeline.pending_count == 96


def test_partially_received_batches_free_window_capacity_before_retry() -> None:
    pipeline = RepairPipeline()
    pipeline.requests([(0, 100)], 100, now=0, max_batches=2, batch_chunks=16, retry_timeout=1)
    for chunk in [*range(14), *range(16, 30)]:
        pipeline.received(chunk, now=0.1, retry_timeout=1)
    requests = pipeline.requests(
        [(14, 16), (30, 100)],
        100,
        now=0.2,
        max_batches=2,
        batch_chunks=16,
        retry_timeout=1,
    )
    assert requests == [[(32, 48)]]
    assert pipeline.pending_count == 20 <= 2 * 16
    assert len(pipeline.batches) == 3  # Residual holes don't occupy a whole batch slot.
    assert (
        pipeline.requests(
            [(14, 16), (30, 100)],
            100,
            now=0.3,
            max_batches=2,
            batch_chunks=16,
            retry_timeout=1,
        )
        == []
    )


def test_partial_batch_retries_only_remaining_holes_at_a_steady_interval() -> None:
    pipeline = RepairPipeline()
    pipeline.requests([(0, 10)], 10, now=0, max_batches=8, batch_chunks=256, retry_timeout=1.5)
    for chunk in range(10):
        if chunk != 7:
            pipeline.received(chunk, now=0.2, retry_timeout=1.5)
    due = 1.7
    for _ in range(11):
        assert not pipeline.requests(
            [(7, 8)], 10, now=due - 0.01, max_batches=8, batch_chunks=256, retry_timeout=1.5
        )
        assert pipeline.requests(
            [(7, 8)], 10, now=due, max_batches=8, batch_chunks=256, retry_timeout=1.5
        ) == [[(7, 8)]]
        due += 1.5
    pipeline.received(7, now=20, retry_timeout=1.5)
    assert not pipeline.requests(
        [], 10, now=100, max_batches=8, batch_chunks=256, retry_timeout=1.5
    )
    assert pipeline.pending_count == 0


def test_lost_request_does_not_stall_other_slots() -> None:
    pipeline = RepairPipeline()
    pipeline.requests([(0, 100)], 100, now=0, max_batches=2, batch_chunks=16, retry_timeout=1)
    for chunk in range(16, 32):
        pipeline.received(chunk, now=0.2, retry_timeout=1)
    assert pipeline.requests(
        [(0, 16), (32, 100)],
        100,
        now=0.3,
        max_batches=2,
        batch_chunks=16,
        retry_timeout=1,
    ) == [[(32, 48)]]
    retry = pipeline.requests(
        [(0, 16), (32, 100)],
        100,
        now=1.01,
        max_batches=2,
        batch_chunks=16,
        retry_timeout=1,
    )
    assert retry == [[(0, 16)]]


def test_real_progress_restarts_the_retry_timer() -> None:
    pipeline = RepairPipeline()
    pipeline.requests([(0, 2)], 2, now=0, max_batches=8, batch_chunks=256, retry_timeout=1.5)
    pipeline.requests([(0, 2)], 2, now=1.51, max_batches=8, batch_chunks=256, retry_timeout=1.5)
    pipeline.received(0, now=2, retry_timeout=1.5)
    assert pipeline.requests(
        [(1, 2)], 2, now=3.51, max_batches=8, batch_chunks=256, retry_timeout=1.5
    ) == [[(1, 2)]]


def test_pipeline_does_not_request_beyond_supplied_forward_frontier() -> None:
    pipeline = RepairPipeline()
    requests = pipeline.requests(
        [(0, 1000000)], 400, now=0, max_batches=8, batch_chunks=256, retry_timeout=1.5
    )
    assert expand_ranges([item for ranges in requests for item in ranges]) == list(range(400))


@pytest.mark.parametrize("batches", [0, 65])
def test_pipeline_window_configuration_is_bounded(tmp_path: Path, batches: int) -> None:
    with pytest.raises(ValueError, match="repair_pipeline_batches"):
        ReceiverConfig(tmp_path, repair_pipeline_batches=batches)


@pytest.mark.parametrize("streaming", [False, True])
def test_lost_feedback_and_repair_data_do_not_block_other_batches(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    streaming: bool,
) -> None:
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "received",
            enable_feedback=True,
            streaming_repairs=False,
            repair_pipeline_batches=3,
            periodic_repair_request_s=0.05,
            forward_stream_quiet_s=0.05,
            adaptive_repair_timeout=False,
            # Give the two delivered batches time to drain before the lost
            # feedback and the deliberately dropped repair are requested again.
            repair_request_inflight_timeout_s=2.0,
        ),
    )
    requests: list[tuple[float, set[int], int]] = []
    accepted: list[tuple[float, int]] = []
    repair_chunk_to_drop: int | None = None
    dropped_repair = False
    original_control = receiver._sendto_best_effort
    original_data = receiver._accept_data

    def control(
        sock: socket.socket | None, payload: bytes, destination: tuple[str, int], *, reason: str
    ) -> None:
        nonlocal repair_chunk_to_drop
        if reason == "repair_status_incomplete":
            status = decode_status(decode_frame(payload).payload)
            indexes = set(expand_ranges(status.missing_ranges))
            requests.append((time.monotonic(), indexes, len(payload)))
            if len(requests) == 1:
                return  # Lose the first request entirely.
            if len(requests) == 2:
                repair_chunk_to_drop = min(indexes)
        original_control(sock, payload, destination, reason=reason)

    def data(
        sock: socket.socket,
        transfer_id: bytes,
        chunk_index: int,
        payload: bytes,
        source_addr: tuple[str, int] | None = None,
    ) -> None:
        nonlocal dropped_repair
        if chunk_index == repair_chunk_to_drop and not dropped_repair:
            dropped_repair = True
            return
        original_data(sock, transfer_id, chunk_index, payload, source_addr)
        accepted.append((time.monotonic(), chunk_index))

    monkeypatch.setattr(receiver, "_sendto_best_effort", control)
    monkeypatch.setattr(receiver, "_accept_data", data)
    source = tmp_path / "source.bin"
    source.write_bytes(bytes(range(256)) * 4096)
    receiver.start()
    try:
        result = SpaceSyncSender(
            SenderConfig(
                streaming_repairs=streaming,
                enable_feedback=True,
                auto_feedback_discovery=False,
                drop_every_nth_data=2,
                max_data_rate_bps=10_000_000,
                feedback_wait_s=0.1,
                max_feedback_idle_timeouts=50,
                max_repair_rounds=64,
            )
        ).send_file(source, "127.0.0.1", receiver.bind_port)
        assert result.completed
        assert (receiver.config.output_dir / source.name).read_bytes() == source.read_bytes()
        assert receiver.failure is None
        assert len(requests) >= 4 and dropped_repair
        first_time, first_indexes, _ = requests[0]
        assert requests[1][1].isdisjoint(first_indexes)
        assert requests[2][1].isdisjoint(first_indexes | requests[1][1])
        assert any(
            first_time <= ts < first_time + receiver.config.repair_request_inflight_timeout_s
            and chunk in requests[1][1]
            for ts, chunk in accepted
        )
        assert all(size <= MAX_REPAIR_STATUS_BYTES for _, _, size in requests)
        retry = next(indexes for ts, indexes, _ in requests[3:] if repair_chunk_to_drop in indexes)
        assert retry == {repair_chunk_to_drop}
    finally:
        receiver.stop()


def test_pipeline_recovers_a_missing_only_chunk(tmp_path: Path) -> None:
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "received",
            enable_feedback=True,
            periodic_repair_request_s=0.03,
            forward_stream_quiet_s=0.02,
            repair_request_inflight_timeout_s=0.2,
        ),
    )
    source = tmp_path / "tiny.bin"
    source.write_bytes(b"lost tail")
    receiver.start()
    try:
        result = SpaceSyncSender(
            SenderConfig(
                enable_feedback=True,
                auto_feedback_discovery=False,
                drop_every_nth_data=1,
                feedback_wait_s=0.1,
                max_feedback_idle_timeouts=30,
            )
        ).send_file(source, "127.0.0.1", receiver.bind_port)
        assert result.completed and result.repaired_chunks >= 1
        assert (receiver.config.output_dir / source.name).read_bytes() == source.read_bytes()
    finally:
        receiver.stop()


def test_default_round_allowance_covers_packetized_feedback(tmp_path: Path) -> None:
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "received",
            enable_feedback=True,
            periodic_repair_request_s=0.05,
            forward_stream_quiet_s=0.05,
        ),
    )
    source = tmp_path / "many-chunks.bin"
    source.write_bytes(bytes(range(256)) * 8192)
    receiver.start()
    try:
        result = SpaceSyncSender(
            SenderConfig(
                chunk_size=128,
                enable_feedback=True,
                auto_feedback_discovery=False,
                drop_every_nth_data=2,
                max_data_rate_bps=5_000_000,
                feedback_wait_s=0.2,
                max_feedback_idle_timeouts=30,
            )
        ).send_file(source, "127.0.0.1", receiver.bind_port)
        assert result.completed
        assert result.repair_rounds > 32
        assert (receiver.config.output_dir / source.name).read_bytes() == source.read_bytes()
    finally:
        receiver.stop()


@pytest.mark.parametrize("streaming", [False, True])
def test_repeated_ground_requests_do_not_replay_work_or_consume_repair_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    streaming: bool,
) -> None:
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "received",
            enable_feedback=True,
            streaming_repairs=False,
            adaptive_repair_window=False,
            periodic_repair_request_s=0.03,
            adaptive_repair_timeout=False,
            repair_request_inflight_timeout_s=2.0,
            # This test duplicates one post-primary repair request. A short
            # scheduling gap in the paced primary must not solicit the tail.
            # The final primary chunk is delivered and triggers feedback itself.
            forward_stream_quiet_s=30.0,
        ),
    )
    first_missing: list[int] = []
    dropped = False
    control = receiver._sendto_best_effort
    accept = receiver._accept_data

    def repeated(
        sock: socket.socket | None,
        payload: bytes,
        destination: tuple[str, int],
        *,
        reason: str,
    ) -> None:
        repeats = 1
        if reason == "repair_status_incomplete":
            status = decode_status(decode_frame(payload).payload)
            if not first_missing:
                first_missing.append(status.missing_ranges[0][0])
                repeats = 12  # Copies accumulate while the space-side send is paced.
        for _ in range(repeats):
            control(sock, payload, destination, reason=reason)

    def data(
        sock: socket.socket,
        transfer_id: bytes,
        chunk_index: int,
        payload: bytes,
        source_addr: tuple[str, int] | None = None,
    ) -> None:
        nonlocal dropped
        if first_missing and chunk_index == first_missing[0] and not dropped:
            dropped = True  # A genuine repair DATA loss must still be recovered.
            return
        accept(sock, transfer_id, chunk_index, payload, source_addr)

    monkeypatch.setattr(receiver, "_sendto_best_effort", repeated)
    monkeypatch.setattr(receiver, "_accept_data", data)
    source = tmp_path / "repeats.bin"
    source.write_bytes(bytes(range(256)) * 256)
    receiver.start()
    try:
        result = SpaceSyncSender(
            SenderConfig(
                streaming_repairs=streaming,
                enable_feedback=True,
                auto_feedback_discovery=False,
                drop_every_nth_data=2,
                max_data_rate_bps=500_000,
                feedback_wait_s=0.1,
                max_feedback_idle_timeouts=50,
            )
        ).send_file(source, "127.0.0.1", receiver.bind_port, max_feedback_total_rounds_override=2)
        assert result.completed and dropped
        assert result.repaired_chunks == result.total_chunks // 2 + 1
        assert result.repair_rounds == 2
        assert (receiver.config.output_dir / source.name).read_bytes() == source.read_bytes()
        assert receiver.failure is None
    finally:
        receiver.stop()
