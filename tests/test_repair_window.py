from __future__ import annotations

import math
import socket
import time
from collections.abc import Callable
from pathlib import Path

import pytest

from ssync.space_sync.frames import encode_data_chunk, encode_manifest
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.repair_pipeline import MAX_BATCH_CHUNKS, RepairPipeline
from ssync.space_sync.repair_window import RepairLink, RepairWindow
from ssync.space_sync.types import ReceiverConfig


def select(
    window: RepairWindow,
    link: RepairLink | None = None,
    adaptive: bool = True,
    max_batches: int = 64,
) -> int:
    return window.select(
        chunk_size=1200,
        batch_chunks=MAX_BATCH_CHUNKS,
        fallback_batches=8,
        max_batches=max_batches,
        adaptive=adaptive,
        link=link,
    )


def test_window_uses_bandwidth_delay_product_and_bounds() -> None:
    window = RepairWindow()
    assert select(window) == 8
    window.rate_bps = 20_000_000
    assert select(window) == 8  # No response delay measurement yet.
    window.response(0.5)
    assert select(window) == 12
    assert window.selected_chunks == 12 * MAX_BATCH_CHUNKS
    assert select(window, RepairLink(1_000_000, 0.05, 256_000)) == 1
    assert select(window, RepairLink(1_000_000_000, 10, 1_000_000_000)) == 64
    assert select(window, RepairLink(20_000_000, 0.5), max_batches=4) == 4


def test_live_hints_grow_and_shrink_window_without_stale_rtt() -> None:
    window = RepairWindow()
    window.response(5)
    low = select(window, RepairLink(4_000_000, 0.1, 1_000_000))
    fast = select(window, RepairLink(40_000_000, 0.1, 1_000_000))
    delayed = select(window, RepairLink(40_000_000, 1, 1_000_000))
    assert low < fast < delayed
    assert select(window, RepairLink(4_000_000, 0.1, 1_000_000)) == low
    assert select(window, RepairLink(1e300, 1e300)) == 64


def test_return_bandwidth_limits_estimated_sustainable_payload_rate() -> None:
    window = RepairWindow()
    fast_return = select(window, RepairLink(20_000_000, 0.5, 128_000))
    slow_return = select(window, RepairLink(20_000_000, 0.5, 8_000))
    assert slow_return < fast_return
    assert window.selected_rate_bps <= 8_000 * 1200 / window.feedback_bytes_per_chunk
    window.feedback(38, 146)  # A contiguous hole needs much less return bandwidth.
    assert window.feedback_bytes_per_chunk < 8.25


def test_forward_rate_estimate_ignores_repair_waits_and_follows_slower_stream() -> None:
    window = RepairWindow()
    for index in range(1001):
        window.forward_data(1200, index * 0.001)
    assert window.rate_bps == pytest.approx(9_600_000)
    window.forward_data(1200, 10)
    assert window.rate_bps == pytest.approx(9_600_000)
    for index in range(1, 1601):
        window.forward_data(1200, 10 + index * 0.002)
    assert window.rate_bps == pytest.approx(4_800_000)


def test_fixed_window_selection_does_not_resize() -> None:
    window = RepairWindow()
    assert select(window, RepairLink(1_000_000_000, 5), adaptive=False) == 8
    assert select(window, RepairLink(1_000, 0), adaptive=False) == 8


def test_rtt_samples_exclude_retransmitted_batches_and_duplicate_observations() -> None:
    pipeline = RepairPipeline()
    pipeline.requests([(0, 300)], 300, now=10, max_batches=2, batch_chunks=146, retry_timeout=1.5)
    pipeline.received(0, 10.6, retry_timeout=1.5)
    pipeline.received(1, 10.7, retry_timeout=1.5)
    assert list(pipeline.window._delays) == [pytest.approx(0.6)]
    pipeline.requests([(2, 300)], 300, now=13, max_batches=2, batch_chunks=146, retry_timeout=1.5)
    pipeline.received(146, 13.1, retry_timeout=1.5)
    assert len(pipeline.window._delays) == 1


def test_larger_window_keeps_feedback_emission_bounded() -> None:
    pipeline = RepairPipeline()
    requests = pipeline.requests(
        [(0, 20000)],
        20000,
        now=0,
        max_batches=64,
        batch_chunks=146,
        retry_timeout=1.5,
        request_budget=8,
    )
    assert len(requests) == 8
    assert pipeline.pending_count == 8 * 146
    assert (
        pipeline.requests(
            [(0, 20000)], 20000, now=0.1, max_batches=2, batch_chunks=146, retry_timeout=1.5
        )
        == []
    )
    assert pipeline.pending_count == 8 * 146  # Existing work drains; it isn't forgotten.


def test_slow_return_queue_is_allowed_time_to_deliver_its_requests() -> None:
    pipeline = RepairPipeline()
    holes = [(index, index + 1) for index in range(0, 4000, 2)]
    pipeline.requests(
        holes,
        4000,
        now=0,
        max_batches=8,
        batch_chunks=146,
        retry_timeout=0.1,
        return_bps=8_000,
        feedback_delay_s=0.5,
    )
    assert pipeline.batches[-1].retry_at >= 0.5 + 8 * 1198 * 8 / 8_000


@pytest.mark.parametrize("value", [-1, math.nan, math.inf])
def test_link_hints_reject_invalid_values(value: float) -> None:
    with pytest.raises(ValueError):
        RepairLink(value, 0)


def test_live_receiver_resizes_idle_window_and_publishes_changes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    hint = [RepairLink(1_000_000, 0.05, 1_000_000)]
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "received",
            enable_feedback=True,
            forward_stream_quiet_s=10,
            periodic_repair_request_s=0.05,
        ),
        repair_link=lambda: hint[0],
    )
    events: list[dict[str, object]] = []
    monkeypatch.setattr(receiver, "_publish_monitor_event", events.append)
    manifest = TransferManifest.from_bytes(raw=b"x" * 65536, file_name="live.bin", chunk_size=1200)
    receiver.start()

    def wait_for_batches(predicate: Callable[[int], bool]) -> int:
        deadline = time.monotonic() + 2
        while time.monotonic() < deadline:
            with receiver._lock:
                transfer = receiver._transfers.get(manifest.transfer_id)
                if transfer is not None and transfer.repair_pipeline.window.selected_chunks:
                    batches = transfer.repair_pipeline.window.selected_batches
                    if predicate(batches):
                        return batches
            time.sleep(0.01)
        raise AssertionError("Window did not follow the changed link")

    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as tx:
            destination = ("127.0.0.1", receiver.bind_port)
            tx.sendto(encode_manifest(manifest), destination)
            tx.sendto(encode_data_chunk(manifest.transfer_id, 0, b"x" * 1200), destination)
        assert wait_for_batches(lambda batches: batches == 1) == 1
        hint[0] = RepairLink(40_000_000, 1, 1_000_000)
        assert wait_for_batches(lambda batches: batches > 8) > 8
        hint[0] = RepairLink(1_000_000, 0.05, 1_000_000)
        assert wait_for_batches(lambda batches: batches == 1) == 1
        assert any(
            isinstance(value, int) and value > 8
            for value in (event.get("repair_window_batches") for event in events)
        )
        assert receiver.failure is None
    finally:
        receiver.stop()
