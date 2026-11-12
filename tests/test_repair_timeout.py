from __future__ import annotations

import math
import socket
import time
from pathlib import Path

import pytest

from ssync.space_sync.frames import decode_frame, decode_status
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.repair_pipeline import RepairPipeline
from ssync.space_sync.repair_window import RepairLink, RepairWindow
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.types import ReceiverConfig, SenderConfig


def timeout(window: RepairWindow, adaptive: bool = True) -> float:
    return window.retry_timeout(fallback_s=1.5, chunk_size=1200, adaptive=adaptive)


def test_retry_estimator_learns_delay_with_variation_margin_and_fallback() -> None:
    window = RepairWindow()
    assert timeout(window) == 1.5
    window.response(0.2)
    assert window.smoothed_rtt_s == 0.2
    assert window.rtt_variation_s == 0.1
    assert timeout(window) == pytest.approx(0.6)
    window.response(0.4)
    assert window.smoothed_rtt_s == pytest.approx(0.225)
    assert window.rtt_variation_s == pytest.approx(0.125)
    assert timeout(window) == pytest.approx(0.725)
    for _ in range(40):
        window.response(0.2)
    assert 0.25 <= timeout(window) < 0.3
    assert timeout(window, adaptive=False) == 1.5
    window.response(1)
    assert timeout(window) > 1  # A sudden delay increase widens the jitter margin.


def test_retry_floor_covers_scheduler_slow_chunks_and_live_delay_changes() -> None:
    window = RepairWindow()
    for _ in range(40):
        window.response(0.001)
    assert timeout(window) == 0.1
    window.select(
        chunk_size=1200,
        batch_chunks=146,
        fallback_batches=8,
        max_batches=64,
        adaptive=True,
        link=RepairLink(10_000_000, 2, 1_000_000),
    )
    assert timeout(window) >= 2.05
    window.selected_rtt_s = 0
    window.selected_rate_bps = 9_600
    assert timeout(window) == 4  # Four chunk times at a very slow payload rate.


@pytest.mark.parametrize("bad", [0, -1, math.inf, math.nan])
def test_retry_estimator_ignores_invalid_samples(bad: float) -> None:
    window = RepairWindow()
    window.response(bad)
    assert timeout(window) == 1.5


def test_new_measurements_retime_existing_holes_without_resetting_timer_origin() -> None:
    pipeline = RepairPipeline()
    pipeline.requests([(0, 2)], 2, now=10, max_batches=2, batch_chunks=1, retry_timeout=1.5)
    pipeline.received(0, now=10.1, retry_timeout=1.5)
    learned = timeout(pipeline.window)
    assert learned == pytest.approx(0.3)
    assert not pipeline.requests(
        [(1, 2)],
        2,
        now=10.29,
        max_batches=2,
        batch_chunks=1,
        retry_timeout=learned,
    )
    assert pipeline.requests(
        [(1, 2)],
        2,
        now=10.31,
        max_batches=2,
        batch_chunks=1,
        retry_timeout=learned,
    ) == [[(1, 2)]]  # Previously waited until 12.25.
    assert not pipeline.requests(
        [(1, 2)],
        2,
        now=10.6,
        max_batches=2,
        batch_chunks=1,
        retry_timeout=learned,
    )
    assert pipeline.requests(
        [(1, 2)],
        2,
        now=10.62,
        max_batches=2,
        batch_chunks=1,
        retry_timeout=learned,
    ) == [[(1, 2)]]  # Each repeat uses the updated base interval.
    pipeline.received(1, now=11.1, retry_timeout=learned)
    assert len(pipeline.window._delays) == 1  # Retried responses aren't RTT samples.


def test_faster_measurement_preserves_slow_return_queue_allowance() -> None:
    pipeline = RepairPipeline()
    holes = [(i, i + 1) for i in range(0, 1000, 2)]
    pipeline.requests(
        holes,
        1000,
        now=10,
        max_batches=4,
        batch_chunks=146,
        retry_timeout=1.5,
        return_bps=8_000,
        feedback_delay_s=0.5,
    )
    last = pipeline.batches[-1]
    deadline = last.not_before_s
    assert deadline > 14
    pipeline.requests(
        holes,
        1000,
        now=10.8,
        max_batches=4,
        batch_chunks=146,
        retry_timeout=0.1,
        return_bps=8_000,
        feedback_delay_s=0.5,
    )
    assert last.retry_at == deadline
    assert last.retries == 0


def test_known_feedback_queue_does_not_inflate_tail_retry_estimate() -> None:
    pipeline = RepairPipeline()
    holes = [(i, i + 1) for i in range(0, 2400, 2)]
    pipeline.requests(
        holes,
        2400,
        now=10,
        max_batches=8,
        batch_chunks=146,
        retry_timeout=1.5,
        return_bps=128_000,
        feedback_delay_s=0.5,
    )
    for batch in pipeline.batches:
        pipeline.received(min(batch.pending), now=10.6 + batch.queued_s, retry_timeout=1.5)
    assert pipeline.window.smoothed_rtt_s == pytest.approx(0.6)
    assert timeout(pipeline.window) < 0.8
    assert max(pipeline.window._delays) > 1  # Raw queue-inclusive RTT remains available.


def test_feedback_queue_drains_even_when_all_feedback_is_lost() -> None:
    pipeline = RepairPipeline()
    holes = [(i, i + 1) for i in range(0, 6000, 2)]
    pipeline.requests(
        holes,
        6000,
        now=10,
        max_batches=8,
        batch_chunks=146,
        retry_timeout=20,
        return_bps=128_000,
        feedback_delay_s=0.5,
    )
    assert pipeline.batches[-1].queued_s > 0.5
    pipeline.requests(
        holes,
        6000,
        now=11,
        max_batches=16,
        batch_chunks=146,
        retry_timeout=20,
        return_bps=128_000,
        feedback_delay_s=0.5,
    )
    fresh = pipeline.batches[8]
    assert fresh.queued_s == 0
    pipeline.received(min(fresh.pending), now=11.6, retry_timeout=20)
    assert pipeline.window.smoothed_rtt_s == pytest.approx(0.6)


def test_feedback_queue_preserves_remaining_bytes_on_live_rate_change() -> None:
    pipeline = RepairPipeline()
    holes = [(i, i + 1) for i in range(0, 1000, 2)]
    pipeline.requests(
        holes,
        1000,
        now=10,
        max_batches=1,
        batch_chunks=146,
        retry_timeout=20,
        return_bps=128_000,
    )
    remaining_s = pipeline._feedback_ready_s - 10.02
    pipeline.requests(
        holes,
        1000,
        now=10.02,
        max_batches=2,
        batch_chunks=146,
        retry_timeout=20,
        return_bps=64_000,
    )
    assert pipeline.batches[1].queued_s == pytest.approx(remaining_s * 2)


def test_delayed_measurement_extends_existing_deadline() -> None:
    pipeline = RepairPipeline()
    pipeline.requests([(0, 2)], 2, now=10, max_batches=1, batch_chunks=2, retry_timeout=0.1)
    assert not pipeline.requests(
        [(0, 2)],
        2,
        now=10.2,
        max_batches=1,
        batch_chunks=2,
        retry_timeout=1,
    )
    assert pipeline.batches[0].retry_at == 11


def test_real_udp_tail_retries_before_old_fixed_floor(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "received",
            enable_feedback=True,
            periodic_repair_request_s=0.05,
            forward_stream_quiet_s=0.05,
            adaptive_repair_window=False,
        ),
    )
    requests: list[tuple[float, list[tuple[int, int]]]] = []
    dropped: list[int] = []
    control = receiver._sendto_best_effort
    accept = receiver._accept_data

    def send_control(
        sock: socket.socket | None,
        payload: bytes,
        destination: tuple[str, int],
        *,
        reason: str,
    ) -> None:
        if reason == "repair_status_incomplete":
            status = decode_status(decode_frame(payload).payload)
            requests.append((time.monotonic(), status.missing_ranges))
        control(sock, payload, destination, reason=reason)

    def data(
        sock: socket.socket,
        transfer_id: bytes,
        chunk_index: int,
        payload: bytes,
        source_addr: tuple[str, int] | None = None,
    ) -> None:
        if requests and not dropped:
            dropped.append(chunk_index)  # Lose exactly one repair DATA packet.
            return
        accept(sock, transfer_id, chunk_index, payload, source_addr)

    monkeypatch.setattr(receiver, "_sendto_best_effort", send_control)
    monkeypatch.setattr(receiver, "_accept_data", data)
    source = tmp_path / "tail.bin"
    source.write_bytes(bytes(range(256)) * 256)
    receiver.start()
    try:
        result = SpaceSyncSender(
            SenderConfig(
                enable_feedback=True,
                auto_feedback_discovery=False,
                drop_every_nth_data=2,
                feedback_wait_s=0.1,
                max_feedback_idle_timeouts=30,
            )
        ).send_file(source, "127.0.0.1", receiver.bind_port)
        assert result.completed and dropped
        assert len(requests) >= 2
        retry = next(ts for ts, ranges in requests[1:] if ranges == [(dropped[0], dropped[0] + 1)])
        assert 0.09 < retry - requests[0][0] < 1
        assert (receiver.config.output_dir / source.name).read_bytes() == source.read_bytes()
        assert receiver.failure is None
    finally:
        receiver.stop()
