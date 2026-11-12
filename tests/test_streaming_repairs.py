from __future__ import annotations

import time
from pathlib import Path
from typing import Any

import pytest

from ssync.space_sync.frames import decode_data_chunk, decode_frame
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.sender_session import DataScheduler, TransferHandle
from ssync.space_sync.streaming_frontier import PrimaryFrontier
from ssync.space_sync.types import FrameType, ReceiverConfig, SenderConfig


@pytest.mark.parametrize("share", [0.05, 0.10])
def test_weighted_service_counts_wire_bytes_and_does_not_bank(share: float) -> None:
    scheduler = DataScheduler("weighted", share)
    primary = repair = 0
    for n in range(100_000):
        p, r = (1274 if n % 3 else 500), (1274 if n % 7 else 80)
        if scheduler.choose(p, r):
            repair += r
        else:
            primary += p
    assert abs(repair / (primary + repair) - share) < 0.0001
    for _ in range(100):
        assert not scheduler.choose(1274, 0)
    assert not scheduler.choose(1274, 1274)
    for _ in range(100):
        assert scheduler.choose(0, 1274)


def test_priority_guarantees_original_progress() -> None:
    scheduler = DataScheduler("priority", 0.1)
    assert [scheduler.choose(1274, 1274) for _ in range(34)] == ([True] * 16 + [False]) * 2


def test_frontier_ages_progress_and_never_exposes_unsent_tail() -> None:
    frontier = PrimaryFrontier()
    assert frontier.sample(40, 10) == 0
    frontier.advertised = 30
    assert frontier.sample(40, 10.49) == 0
    assert frontier.sample(40, 10.51) == 40
    assert frontier.sample(40, 100) == 40
    frontier.advertised = 100
    assert frontier.sample(40, 100.1) == 40
    assert frontier.sample(40, 100.59) == 40
    assert frontier.sample(40, 100.61) == 100


def test_metadata_requests_streaming_repair_without_periodic_timer(tmp_path: Path) -> None:
    from unittest.mock import Mock

    from ssync.space_sync.frames import decode_status
    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.types import MetadataType

    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(tmp_path, enable_feedback=True, periodic_repair_request_s=0),
    )
    manifest = TransferManifest.from_bytes(raw=b"ab", file_name="eof.bin", chunk_size=1)
    manifest.metadata[int(MetadataType.PRIMARY_FRONTIER)] = (2).to_bytes(4, "big")
    peer = ("127.0.0.1", 10000)
    sock = Mock()
    try:
        receiver._prepare_transfer(sock, manifest, peer)
        receiver._accept_data(sock, manifest.transfer_id, 0, b"a", peer)
        time.sleep(0.52)
        receiver._prepare_transfer(sock, manifest, peer)
        frames = (decode_frame(call.args[0]) for call in sock.sendto.call_args_list)
        assert any(
            frame.frame_type == FrameType.STATUS
            and decode_status(frame.payload).missing_ranges == [(1, 2)]
            for frame in frames
        )
    finally:
        receiver.stop()


@pytest.mark.parametrize(("tail", "outcome"), [(1, "incomplete"), (3, "sent_unconfirmed")])
def test_streaming_open_loop_tracks_unsent_chunks(tmp_path: Path, tail: int, outcome: str) -> None:
    source = tmp_path / "source"
    source.write_bytes(b"abcd")
    sender = SpaceSyncSender(
        SenderConfig(
            chunk_size=1,
            drop_every_nth_data=2,
            tail_redundancy_chunks=tail,
            revisit_incomplete_passes=2,
            revisit_max_rounds_per_pass=1,
            auto_feedback_discovery=False,
            streaming_repairs=True,
        )
    )
    result = sender.send_file(source, "127.0.0.1", 19999)
    assert result.outcome == outcome
    assert result.transmission_complete == (outcome == "sent_unconfirmed")


@pytest.mark.parametrize("cancel", [False, True])
def test_terminal_and_transfer_cancel_interrupt_inter_packet_delay(
    tmp_path: Path, cancel: bool
) -> None:
    import socket

    from ssync.space_sync.frames import TransferStatus, encode_status
    from ssync.space_sync.types import StatusKind, TransferState

    source = tmp_path / "source"
    source.write_bytes(b"data")
    sender = SpaceSyncSender(
        SenderConfig(
            enable_feedback=True,
            auto_feedback_discovery=False,
            adaptive_feedback=False,
            inter_packet_delay_s=2,
        )
    )
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as ground:
        ground.bind(("127.0.0.1", 0))
        ground.settimeout(2)
        with sender.open_session("127.0.0.1", ground.getsockname()[1]) as session:
            handle = session.submit(source)
            while decode_frame(ground.recvfrom(65535)[0]).frame_type != FrameType.DATA:
                pass
            started = time.monotonic()
            if cancel:
                session.cancel_transfer(handle)
            else:
                ground.sendto(
                    encode_status(
                        TransferStatus(
                            handle.manifest.transfer_id,
                            StatusKind.TRANSFER,
                            TransferState.COMPLETE,
                            [],
                        )
                    ),
                    ("127.0.0.1", session.rx.getsockname()[1]),
                )
            result = handle.wait(0.5)
            assert result.outcome == ("cancelled" if cancel else "verified_complete")
            assert time.monotonic() - started < 0.4
            assert not session.live and not session.paths


def test_repair_deadline_interrupts_inter_packet_delay(tmp_path: Path) -> None:
    import socket

    from ssync.space_sync.frames import TransferStatus, encode_status
    from ssync.space_sync.types import StatusKind, TransferState

    source = tmp_path / "source"
    source.write_bytes(b"data")
    sender = SpaceSyncSender(
        SenderConfig(
            enable_feedback=True,
            auto_feedback_discovery=False,
            adaptive_feedback=False,
            inter_packet_delay_s=0.5,
            primary_feedback_max_seconds=0.6,
            feedback_wait_s=0.03,
        )
    )
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as ground:
        ground.bind(("127.0.0.1", 0))
        with sender.open_session("127.0.0.1", ground.getsockname()[1]) as session:
            handle = session.submit(source)
            assert handle.wait_primary(1)
            ground.sendto(
                encode_status(
                    TransferStatus(
                        handle.manifest.transfer_id,
                        StatusKind.TRANSFER,
                        TransferState.INCOMPLETE,
                        [(0, 1)],
                    )
                ),
                ("127.0.0.1", session.rx.getsockname()[1]),
            )
            result = handle.wait(0.35)
            assert result.outcome == "incomplete" and result.repaired_chunks == 1
            assert time.monotonic() - handle.started_s < 0.85


def test_uplink_loss_interrupts_a_paced_repair(tmp_path: Path) -> None:
    import socket
    import threading

    from ssync.space_sync.frames import TransferStatus, encode_status
    from ssync.space_sync.types import StatusKind, TransferState

    source = tmp_path / "source"
    source.write_bytes(b"data")
    armed, paced, interrupted = threading.Event(), threading.Event(), threading.Event()

    def pace(_size: int, stop_event: threading.Event | None) -> None:
        if armed.is_set():
            assert stop_event is not None
            paced.set()
            if stop_event.wait(1.5):
                interrupted.set()

    sender = SpaceSyncSender(
        SenderConfig(
            enable_feedback=True,
            adaptive_feedback=True,
            auto_feedback_discovery=False,
            uplink_loss_timeout_s=0.2,
            uplink_repeat_after_s=2,
            streaming_repairs=True,
        ),
        data_pacer=pace,
    )
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as ground:
        ground.bind(("127.0.0.1", 0))
        with sender.open_session("127.0.0.1", ground.getsockname()[1]) as session:
            handle = session.submit(source)
            try:
                assert handle.wait_primary(1)
                armed.set()
                ground.sendto(
                    encode_status(
                        TransferStatus(
                            handle.manifest.transfer_id,
                            StatusKind.TRANSFER,
                            TransferState.INCOMPLETE,
                            [(0, 1)],
                        )
                    ),
                    ("127.0.0.1", session.rx.getsockname()[1]),
                )
                assert paced.wait(1)
                assert interrupted.wait(0.7)
                assert session.snapshot()["uplink_mode"] == "uplink_lost"
                assert handle.repaired_chunks == 0
            finally:
                session.cancel_transfer(handle)


@pytest.mark.parametrize("policy,share", [("priority", 0.1), ("weighted", 0.05), ("weighted", 0.1)])
def test_streaming_repairs_overlap_primary_and_following_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    policy: str,
    share: float,
) -> None:
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "received",
            enable_feedback=True,
            streaming_repairs=True,
            periodic_repair_request_s=0.05,
            adaptive_repair_window=False,
        ),
    )
    receiver.start()
    sender = SpaceSyncSender(
        SenderConfig(
            enable_feedback=True,
            auto_feedback_discovery=False,
            streaming_repairs=True,
            max_data_rate_bps=800_000,
            drop_every_nth_data=7,
            repair_policy=policy,
            repair_share=share,
            feedback_wait_s=0.1,
        )
    )
    source = tmp_path / "a.bin"
    source.write_bytes(bytes(range(256)) * 2048)
    second = tmp_path / "b.bin"
    second.write_bytes(b"abc" * 180_000)
    sent: list[tuple[bytes, int, bool]] = []
    original = sender._sendto_with_interrupt
    handles: list[TransferHandle] = []

    def send(**kwargs: object) -> bool:
        raw = kwargs["payload"]
        assert isinstance(raw, bytes)
        frame = decode_frame(raw)
        if frame.frame_type == FrameType.DATA:
            chunk = decode_data_chunk(frame.payload)
            tid, index = chunk.transfer_id, chunk.chunk_index
            handle = next((h for h in handles if h.manifest.transfer_id == tid), None)
            sent.append((tid, index, bool(handle and handle.primary_done.is_set())))
        return original(**kwargs)  # type: ignore[arg-type]

    monkeypatch.setattr(sender, "_sendto_with_interrupt", send)
    try:
        with sender.open_session("127.0.0.1", receiver.bind_port) as session:
            first = session.submit(source)
            handles.append(first)
            assert first.wait_primary(30)
            # Force a repair for the old file to wait until the new primary exists.
            second_handle = session.submit(second)
            handles.append(second_handle)
            assert first.wait(30).completed
            assert second_handle.wait(30).completed
            assert first.repaired_chunks > 0
            assert first.repair_rounds > 0
        indexes = [idx for tid, idx, _ in sent if tid == first.manifest.transfer_id]
        first_pass_last = indexes.index(first.manifest.total_chunks - 1)
        assert 6 in indexes[:first_pass_last]  # Dropped original repaired before EOF.
        b_start = next(
            n for n, (tid, _, _) in enumerate(sent) if tid == second_handle.manifest.transfer_id
        )
        assert any(tid == first.manifest.transfer_id for tid, _, _ in sent[b_start:])
        assert (tmp_path / "received" / "a.bin").read_bytes() == source.read_bytes()
        assert (tmp_path / "received" / "b.bin").read_bytes() == second.read_bytes()
    finally:
        receiver.stop()


def test_streaming_cancellation_does_not_claim_primary_eof(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"a" * 1_000_000)
    sender = SpaceSyncSender(
        SenderConfig(streaming_repairs=True, enable_feedback=True, max_data_rate_bps=10_000)
    )
    with sender.open_session("127.0.0.1", 19999) as session:
        handle = session.submit(source)
        time.sleep(0.05)
        session.cancelled.set()
        result = handle.wait(5)
        assert result.outcome == "cancelled"
        assert not handle.primary_done.is_set()
        assert handle.stream.closed


def test_shared_receiver_window_and_partial_refill() -> None:
    from ssync.space_sync.repair_pipeline import RepairPipeline

    queue = RepairPipeline()
    a, b = RepairPipeline(feedback_queue=queue), RepairPipeline(feedback_queue=queue)
    args: dict[str, Any] = dict(
        now=1.0, max_batches=8, batch_chunks=146, retry_timeout=1.0, return_bps=64_000.0
    )
    a.requests([(0, 1000)], 1000, new_credit=100, **args)
    b.requests([(0, 1000)], 1000, new_credit=13, **args)
    assert a.pending_count == 100
    assert b.pending_count == 13
    assert b.batches[0].queued_s > 0
    assert b.requests([(0, 1000)], 1000, request_budget=0, **args) == []


def test_streaming_pause_requests_only_mature_sent_holes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import socket

    from ssync.space_sync.frames import decode_status, encode_data_chunk, encode_metadata
    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.types import MetadataType

    manifest = TransferManifest.from_bytes(
        raw=b"a" * 120_000, file_name="pause.bin", chunk_size=1200
    )
    manifest.metadata[int(MetadataType.PRIMARY_FRONTIER)] = (0).to_bytes(4, "big")
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "rx",
            enable_feedback=True,
            streaming_repairs=True,
            periodic_repair_request_s=0.05,
            adaptive_repair_window=False,
        ),
    )
    requests: list[list[tuple[int, int]]] = []
    send = receiver._sendto_best_effort

    def control(sock: Any, payload: bytes, destination: Any, **kwargs: Any) -> bool:
        if kwargs["reason"] == "repair_status_incomplete":
            requests.append(decode_status(decode_frame(payload).payload).missing_ranges)
        return send(sock, payload, destination, **kwargs)

    monkeypatch.setattr(receiver, "_sendto_best_effort", control)
    receiver.start()
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as tx:
            destination = "127.0.0.1", receiver.bind_port
            tx.sendto(encode_metadata(manifest), destination)
            for index in range(30):
                if index != 6:
                    tx.sendto(
                        encode_data_chunk(manifest.transfer_id, index, b"a" * 1200), destination
                    )
            time.sleep(0.35)
            assert not requests
            deadline = time.monotonic() + 2
            while not requests and time.monotonic() < deadline:
                time.sleep(0.01)
            assert requests and all(ranges == [(6, 7)] for ranges in requests)
            # Duplicate metadata with a regressive cursor cannot reset mature coverage.
            tx.sendto(encode_metadata(manifest), destination)
            time.sleep(0.1)
            with receiver._lock:
                transfer = receiver._transfers[manifest.transfer_id]
                assert transfer.primary_frontier is not None
                assert transfer.primary_frontier.eligible == 30
    finally:
        receiver.stop()


def test_eof_and_last_chunk_ahead_do_not_skip_reorder_grace(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import socket

    from ssync.space_sync.frames import encode_data_chunk, encode_metadata
    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.types import MetadataType

    manifest = TransferManifest.from_bytes(
        raw=b"z" * 120_000, file_name="reordered.bin", chunk_size=1200
    )
    manifest.metadata[int(MetadataType.PRIMARY_FRONTIER)] = manifest.total_chunks.to_bytes(4, "big")
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "rx",
            enable_feedback=True,
            streaming_repairs=True,
            periodic_repair_request_s=0.05,
        ),
    )
    repairs = []
    send = receiver._sendto_best_effort

    def control(sock: Any, payload: bytes, destination: Any, **kwargs: Any) -> bool:
        if kwargs["reason"] == "repair_status_incomplete":
            repairs.append(payload)
        return send(sock, payload, destination, **kwargs)

    monkeypatch.setattr(receiver, "_sendto_best_effort", control)
    receiver.start()
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as tx:
            destination = "127.0.0.1", receiver.bind_port
            tx.sendto(encode_metadata(manifest), destination)
            tx.sendto(encode_data_chunk(manifest.transfer_id, 99, b"z" * 1200), destination)
            for index in range(99):
                if index != 6:
                    tx.sendto(
                        encode_data_chunk(manifest.transfer_id, index, b"z" * 1200), destination
                    )
            time.sleep(0.3)
            tx.sendto(encode_data_chunk(manifest.transfer_id, 6, b"z" * 1200), destination)
            deadline = time.monotonic() + 3
            while not (tmp_path / "rx/reordered.bin").exists() and time.monotonic() < deadline:
                time.sleep(0.01)
            assert (tmp_path / "rx/reordered.bin").read_bytes() == b"z" * 120_000
            assert not repairs
    finally:
        receiver.stop()


def test_receiver_shares_credit_across_reply_ports_and_ignores_bad_frontiers(
    tmp_path: Path,
) -> None:
    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.ranges import ChunkTracker
    from ssync.space_sync.receiver import _TransferStateData
    from ssync.space_sync.types import MetadataType

    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path,
            enable_feedback=True,
            streaming_repairs=True,
            repair_pipeline_batches=1,
            adaptive_repair_window=False,
        ),
    )
    transfers = []
    now = time.monotonic()
    for i in range(2):
        manifest = TransferManifest.from_bytes(
            raw=b"a" * 120_000, file_name=str(i), chunk_size=1200
        )
        state = _TransferStateData(
            manifest,
            tmp_path / "part",
            tmp_path / str(i),
            ChunkTracker(100),
            ("127.0.0.1", 2000 + i),
        )
        for raw in [b"bad", (101).to_bytes(4, "big")]:
            manifest.metadata[int(MetadataType.PRIMARY_FRONTIER)] = raw
            receiver._update_primary_frontier(state, manifest)
            assert state.primary_frontier is None
        manifest.metadata[int(MetadataType.PRIMARY_FRONTIER)] = (100).to_bytes(4, "big")
        receiver._update_primary_frontier(state, manifest)
        assert state.primary_frontier is not None
        receiver._transfers[manifest.transfer_id] = state
        transfers.append(state)
    receiver._send_pipelined_repairs(None, transfers[0], now + 1)
    receiver._send_pipelined_repairs(None, transfers[1], now + 1)
    assert [t.repair_pipeline.pending_count for t in transfers] == [100, 46]
    assert transfers[0].repair_pipeline.window is transfers[1].repair_pipeline.window
    assert (
        transfers[0].repair_pipeline.feedback_queue is transfers[1].repair_pipeline.feedback_queue
    )


def test_whole_request_claim_survives_many_quanta(tmp_path: Path) -> None:
    import socket
    import threading

    from ssync.space_sync.frames import TransferStatus, decode_manifest, encode_status
    from ssync.space_sync.types import StatusKind, TransferState

    source = tmp_path / "source.bin"
    source.write_bytes(b"x" * 1200 * 45)
    sender = SpaceSyncSender(
        SenderConfig(
            streaming_repairs=True,
            enable_feedback=True,
            auto_feedback_discovery=False,
            max_data_rate_bps=128_000,
            feedback_wait_s=0.1,
        )
    )
    error = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.bind(("127.0.0.1", 0))
        peer.settimeout(0.1)
        stop = threading.Event()

        def ground() -> None:
            try:
                manifest = None
                reply = None
                start = 0.0
                while not stop.is_set():
                    try:
                        raw, _ = peer.recvfrom(65535)
                    except TimeoutError:
                        raw = b""
                    if raw:
                        frame = decode_frame(raw)
                        if frame.frame_type == FrameType.METADATA:
                            from ssync.space_sync.types import MetadataType

                            manifest = decode_manifest(frame.payload)
                            reply = (
                                "127.0.0.1",
                                int.from_bytes(
                                    manifest.metadata[int(MetadataType.REPLY_PORT)], "big"
                                ),
                            )
                            cursor = int.from_bytes(
                                manifest.metadata[int(MetadataType.PRIMARY_FRONTIER)], "big"
                            )
                            if cursor == 45 and start == 0:
                                start = time.monotonic()
                    if start and manifest is not None and reply is not None:
                        elapsed = time.monotonic() - start
                        if elapsed < 2.7:
                            peer.sendto(
                                encode_status(
                                    TransferStatus(
                                        manifest.transfer_id,
                                        StatusKind.TRANSFER,
                                        TransferState.INCOMPLETE,
                                        [(0, 32)],
                                    )
                                ),
                                reply,
                            )
                        elif elapsed > 3.2:
                            peer.sendto(
                                encode_status(
                                    TransferStatus(
                                        manifest.transfer_id,
                                        StatusKind.TRANSFER,
                                        TransferState.COMPLETE,
                                        [],
                                    )
                                ),
                                reply,
                            )
                            return
            except BaseException as exc:
                error.append(exc)

        thread = threading.Thread(target=ground)
        thread.start()
        try:
            result = sender.send_file(source, "127.0.0.1", peer.getsockname()[1])
            assert result.completed
            assert result.repair_rounds == 1
            assert result.repaired_chunks == 32
            assert not error
        finally:
            stop.set()
            thread.join()


def test_hard_deadline_never_truncates_original_pass(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"q" * 12_000)
    sender = SpaceSyncSender(
        SenderConfig(
            streaming_repairs=True,
            enable_feedback=True,
            max_data_rate_bps=80_000,
            primary_feedback_max_seconds=0.1,
        )
    )
    with sender.open_session("127.0.0.1", 19999) as session:
        handle = session.submit(source)
        result = handle.wait(5)
        assert not result.completed
        assert handle.cursor == handle.manifest.total_chunks
        assert handle.primary_done.is_set()
        assert handle.primary_chunks == 10


def test_source_replacement_cancels_deferred_reads(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"q" * 120_000)
    sender = SpaceSyncSender(
        SenderConfig(streaming_repairs=True, enable_feedback=True, max_data_rate_bps=80_000)
    )
    with sender.open_session("127.0.0.1", 19999) as session:
        handle = session.submit(source)
        time.sleep(0.05)
        replacement = tmp_path / "replacement"
        replacement.write_bytes(b"z" * 120_000)
        replacement.replace(source)
        assert handle.wait(5).outcome == "source_changed"
        assert not handle.primary_done.is_set()


def test_limit_provenance_and_explicit_revisit_resolution() -> None:
    from ssync.space_sync.cli import _build_rsync_parser, _resolve_sender_limits

    parser = _build_rsync_parser()
    for flags, expected in [
        (["--streaming-repairs"], (0, 0.0, 0, 8)),
        (["--no-streaming-repairs"], (64, 8.0, 2, 8)),
        (["--streaming-repairs", "--revisit-max-rounds-per-pass", "5"], (0, 0.0, 2, 5)),
        (
            [
                "--streaming-repairs",
                "--revisit-max-rounds-per-pass",
                "5",
                "--revisit-incomplete-passes",
                "0",
            ],
            (0, 0.0, 0, 5),
        ),
        (
            [
                "--streaming-repairs",
                "--primary-feedback-max-seconds",
                "7",
                "--primary-feedback-max-rounds",
                "11",
            ],
            (11, 7.0, 0, 8),
        ),
    ]:
        args = parser.parse_args([*flags, "source", "127.0.0.1:target"])
        _resolve_sender_limits(args, sync=True)
        assert (
            args.primary_feedback_max_rounds,
            args.primary_feedback_max_seconds,
            args.revisit_incomplete_passes,
            args.revisit_max_rounds_per_pass,
        ) == expected


def test_lost_eof_metadata_and_final_data_recover_without_other_file_traffic(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync.frames import decode_manifest
    from ssync.space_sync.types import MetadataType

    source = tmp_path / "last.bin"
    source.write_bytes(b"last" * 30_000)
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "rx",
            streaming_repairs=True,
            enable_feedback=True,
            periodic_repair_request_s=0.05,
        ),
    )
    sender = SpaceSyncSender(
        SenderConfig(
            streaming_repairs=True,
            enable_feedback=True,
            auto_feedback_discovery=False,
            feedback_wait_s=0.1,
        )
    )
    original = sender._sendto_with_interrupt
    lost_eof = 0
    lost_last = False

    def send(**kwargs: Any) -> bool:
        nonlocal lost_eof, lost_last
        frame = decode_frame(kwargs["payload"])
        if frame.frame_type == FrameType.METADATA:
            manifest = decode_manifest(frame.payload)
            cursor = int.from_bytes(manifest.metadata[int(MetadataType.PRIMARY_FRONTIER)], "big")
            if cursor == manifest.total_chunks and lost_eof < 3:
                lost_eof += 1
                return True
        elif frame.frame_type == FrameType.DATA:
            chunk = decode_data_chunk(frame.payload)
            if chunk.chunk_index == 99 and not lost_last:
                lost_last = True
                return True
        return original(**kwargs)

    monkeypatch.setattr(sender, "_sendto_with_interrupt", send)
    receiver.start()
    try:
        result = sender.send_file(source, "127.0.0.1", receiver.bind_port)
        assert result.completed and lost_eof == 3 and lost_last
        assert result.repaired_chunks >= 1
        assert (tmp_path / "rx/last.bin").read_bytes() == source.read_bytes()
    finally:
        receiver.stop()


def test_streaming_old_source_fallback_cannot_replace_new_path_owner(tmp_path: Path) -> None:
    source = tmp_path / "old.bin"
    newer = tmp_path / "new.bin"
    source.write_bytes(b"old")
    newer.write_bytes(b"new")
    sender = SpaceSyncSender(
        SenderConfig(
            streaming_repairs=True,
            enable_feedback=True,
            transfer_silence_timeout_s=0.1,
            feedback_wait_s=0.05,
        )
    )
    with sender.open_session("127.0.0.1", 19999) as session:
        a = session.submit(source, remote_name="./shared.bin")
        assert a.wait(3).outcome == "incomplete"
        b = session.submit(newer, remote_name="shared.bin")
        assert b.wait(3).outcome == "incomplete"
        session.finish_fallbacks(1, 1)
        assert len(session.handles) == 3  # Only the newer owner may reopen for fallback.
        assert session.handles[-1].source == newer
        assert session.handles[-1].manifest.transfer_id == b.manifest.transfer_id


def test_streaming_terminal_error_and_empty_files_release_admission(tmp_path: Path) -> None:
    source = tmp_path / "empty"
    source.write_bytes(b"")
    sender = SpaceSyncSender(
        SenderConfig(
            streaming_repairs=True,
            enable_feedback=False,
            auto_feedback_discovery=False,
            max_live_files=1,
            max_live_bytes=10,
        )
    )
    with sender.open_session("127.0.0.1", 19999) as session:
        a = session.submit(source)
        assert a.wait(3).outcome == "sent_unconfirmed"
        assert a.primary_done.is_set()
        assert a.stream.closed
        assert not session.paths and not session.live
        source.write_bytes(b"x" * 11)
        with pytest.raises(ValueError, match="allocation"):
            session.submit(source)


def test_cli_batch_uses_one_session_and_waits_for_terminal_results(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import json

    from ssync.space_sync import cli

    source = tmp_path / "source"
    source.mkdir()
    for name in ("a", "b"):
        (source / name).write_bytes(bytes(range(256)) * 1024)
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "rx",
            enable_feedback=True,
            streaming_repairs=True,
            periodic_repair_request_s=0.05,
        ),
    )
    calls = []
    original = SpaceSyncSender.open_session

    def session(self: SpaceSyncSender, *args: Any, **kwargs: Any) -> Any:
        calls.append(args)
        return original(self, *args, **kwargs)

    monkeypatch.setattr(SpaceSyncSender, "open_session", session)
    receiver.start()
    try:
        args = cli._build_rsync_parser().parse_args(
            [
                "--streaming-repairs",
                "--feedback",
                "--json",
                "--drop-every-nth-data",
                "13",
                "--max-data-rate-bps",
                "1000000",
                "--dest-port",
                str(receiver.bind_port),
                "-r",
                str(source),
                "127.0.0.1:target/",
            ]
        )
        assert cli._run_sync(args) == 0
        output = json.loads(capsys.readouterr().out)
        assert output["summary"]["sent"] == 2 and output["summary"]["success"] is True
        assert all(
            entry["completed"] and entry["outcome"] == "verified_complete"
            for entry in output["results"]
        )
        assert len(calls) == 1
    finally:
        receiver.stop()


def test_forced_open_loop_ignores_feedback_and_reaping_keeps_totals(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.write_bytes(b"abc" * 1000)
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(tmp_path / "rx", enable_feedback=True, streaming_repairs=True),
    )
    sender = SpaceSyncSender(
        SenderConfig(streaming_repairs=True, enable_feedback=False, auto_feedback_discovery=False)
    )
    receiver.start()
    try:
        with sender.open_session("127.0.0.1", receiver.bind_port) as session:
            for _ in range(3):
                handle = session.submit(source)
                assert handle.wait(5).outcome == "sent_unconfirmed"
                session.reap()
                assert not session.handles
            assert session.snapshot()["primary_chunks"] == 9
    finally:
        receiver.stop()


def test_deleting_one_source_does_not_abort_the_next_file(tmp_path: Path) -> None:
    first = tmp_path / "first"
    second = tmp_path / "second"
    first.write_bytes(b"a" * 120_000)
    second.write_bytes(b"b" * 12_000)
    sender = SpaceSyncSender(
        SenderConfig(
            streaming_repairs=True,
            enable_feedback=False,
            auto_feedback_discovery=False,
            max_data_rate_bps=80_000,
        )
    )
    with sender.open_session("127.0.0.1", 19999) as session:
        a = session.submit(first)
        b = session.submit(second)
        time.sleep(0.05)
        first.unlink()
        assert a.wait(5).outcome == "source_changed"
        assert b.wait(5).outcome == "sent_unconfirmed"
        assert b.primary_chunks == 10


def test_metadata_socket_backpressure_does_not_block_feedback_pump(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import socket
    import threading

    from ssync.space_sync.frames import TransferStatus, decode_manifest, encode_status
    from ssync.space_sync.types import MetadataType, StatusKind, TransferState

    source = tmp_path / "short"
    source.write_bytes(b"short")
    sender = SpaceSyncSender(SenderConfig(streaming_repairs=True, enable_feedback=True))
    blocked = threading.Event()
    release = threading.Event()
    original = sender._sendto_with_interrupt

    def send(**kwargs: Any) -> bool:
        frame = decode_frame(kwargs["payload"])
        if frame.frame_type == FrameType.METADATA:
            manifest = decode_manifest(frame.payload)
            cursor = int.from_bytes(manifest.metadata[int(MetadataType.PRIMARY_FRONTIER)], "big")
            if cursor == manifest.total_chunks:
                blocked.set()
                assert release.wait(5)
        return original(**kwargs)

    monkeypatch.setattr(sender, "_sendto_with_interrupt", send)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as ground:
        ground.bind(("127.0.0.1", 0))
        with sender.open_session("127.0.0.1", ground.getsockname()[1]) as session:
            handle = session.submit(source)
            try:
                assert blocked.wait(3)
                reply_port = int.from_bytes(
                    handle.manifest.metadata[int(MetadataType.REPLY_PORT)], "big"
                )
                ground.sendto(
                    encode_status(
                        TransferStatus(
                            handle.manifest.transfer_id,
                            StatusKind.TRANSFER,
                            TransferState.COMPLETE,
                            [],
                        )
                    ),
                    ("127.0.0.1", reply_port),
                )
                deadline = time.monotonic() + 1
                while handle.result is None and time.monotonic() < deadline:
                    time.sleep(0.01)
                assert handle.result is not None and handle.result.completed
            finally:
                release.set()
            assert handle.wait(3).completed


def test_open_loop_batch_reaps_terminal_contexts_between_passes(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import json

    from ssync.space_sync import cli
    from ssync.space_sync.sender_session import SenderSession

    source = tmp_path / "source"
    source.mkdir()
    for name in ("a", "b"):
        (source / name).write_bytes(b"payload")
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(tmp_path / "rx", enable_feedback=True, streaming_repairs=True),
    )
    sizes = []
    reap = SenderSession.reap

    def track(self: SenderSession) -> None:
        reap(self)
        sizes.append(len(self.handles))

    monkeypatch.setattr(SenderSession, "reap", track)
    receiver.start()
    try:
        args = cli._build_rsync_parser().parse_args(
            [
                "--streaming-repairs",
                "--no-feedback",
                "--open-loop-max-rounds",
                "3",
                "--json",
                "--state-file",
                str(tmp_path / "state"),
                "--dest-port",
                str(receiver.bind_port),
                "-r",
                str(source),
                "127.0.0.1:target/",
            ]
        )
        assert cli._run_sync(args) == 0
        output = json.loads(capsys.readouterr().out)
        assert output["summary"]["sent"] == 6
        assert all(r["outcome"] == "sent_unconfirmed" for r in output["results"])
        assert sizes and max(sizes) < 4
    finally:
        receiver.stop()


def test_streaming_keeps_pre_epoch_mtime_and_checksum_override_compatibility(
    tmp_path: Path,
) -> None:
    import os

    from ssync.space_sync.types import MetadataType

    source = tmp_path / "historic"
    source.write_bytes(b"old file")
    os.utime(source, ns=(-5_000_000_000, -5_000_000_000))
    sender = SpaceSyncSender(
        SenderConfig(streaming_repairs=True, enable_feedback=False, auto_feedback_discovery=False)
    )
    with sender.open_session("127.0.0.1", 19999) as session:
        handle = session.submit(source, local_sha256_override=b"wrong length")
        assert handle.wait(3).transmission_complete
        assert int(MetadataType.SOURCE_MTIME_NS) not in handle.manifest.metadata
        assert len(handle.manifest.sha256) == 32


def test_streaming_sender_preserves_feedback_beacon_monitoring(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync.frames import BEACON_PEER_AGE_NEVER

    source = tmp_path / "source"
    source.write_bytes(b"x" * 24_000)
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "rx",
            enable_feedback=True,
            streaming_repairs=True,
            periodic_repair_request_s=0.05,
        ),
    )
    ages = []
    publish = receiver._publish_beacon_event_locked

    def event(transfer: Any, **kwargs: Any) -> None:
        if kwargs["direction"] == "rx":
            ages.append(transfer.last_sender_peer_age_ms)
        publish(transfer, **kwargs)

    monkeypatch.setattr(receiver, "_publish_beacon_event_locked", event)
    receiver.start()
    try:
        result = SpaceSyncSender(
            SenderConfig(
                streaming_repairs=True,
                enable_feedback=True,
                max_data_rate_bps=40_000,
                periodic_metadata_every_n_chunks=4,
            )
        ).send_file(source, "127.0.0.1", receiver.bind_port)
        assert result.completed
        assert any(age < 5000 for age in ages)
        assert BEACON_PEER_AGE_NEVER in ages
    finally:
        receiver.stop()


def test_stale_stream_releases_shared_credit_without_losing_coverage(tmp_path: Path) -> None:
    from unittest.mock import Mock

    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.ranges import ChunkTracker
    from ssync.space_sync.receiver import _TransferStateData
    from ssync.space_sync.types import MetadataType

    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path,
            enable_feedback=True,
            streaming_repairs=True,
            transfer_inactivity_timeout_s=0.01,
        ),
    )
    manifest = TransferManifest.from_bytes(raw=b"a" * 120_000, file_name="stale", chunk_size=1200)
    manifest.metadata[int(MetadataType.PRIMARY_FRONTIER)] = (100).to_bytes(4, "big")
    transfer = _TransferStateData(
        manifest, tmp_path / "part", tmp_path / "stale", ChunkTracker(100), ("127.0.0.1", 10000)
    )
    receiver._transfers[manifest.transfer_id] = transfer
    receiver._update_primary_frontier(transfer, manifest)
    transfer.tracker.add(0)
    transfer.repair_pipeline.requests(
        [(1, 100)], 100, now=0, max_batches=1, batch_chunks=146, retry_timeout=1
    )
    assert transfer.repair_pipeline.pending_count == 99
    transfer.last_activity_s = time.monotonic() - 1
    receiver._maybe_finalize_stale_transfer(Mock(), transfer)
    assert transfer.repair_suspended and transfer.repair_pipeline.pending_count == 0
    assert transfer.tracker.received_count() == 1
    receiver._update_primary_frontier(transfer, manifest)
    assert not transfer.repair_suspended


@pytest.mark.parametrize("preexisting", [False, True])
def test_delayed_old_metadata_and_data_cannot_replace_newer_file(
    tmp_path: Path, preexisting: bool
) -> None:
    import socket

    from ssync.space_sync.frames import encode_data_chunk, encode_metadata
    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.types import MetadataType

    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "rx",
            enable_feedback=True,
            streaming_repairs=True,
            keep_part_files_on_complete=True,
        ),
    )
    old = TransferManifest.from_bytes(raw=b"old", file_name="same", chunk_size=1200)
    new = TransferManifest.from_bytes(raw=b"new", file_name="same", chunk_size=1200)
    if preexisting:
        (tmp_path / "rx").mkdir()
        (tmp_path / "rx/same").write_bytes(b"old")
    receiver.start()
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as tx:
            destination = ("127.0.0.1", receiver.bind_port)
            for manifest, data in ((old, b"old"), (new, b"new")):
                manifest.metadata[int(MetadataType.PRIMARY_FRONTIER)] = (1).to_bytes(4, "big")
                tx.sendto(encode_metadata(manifest), destination)
                tx.sendto(encode_data_chunk(manifest.transfer_id, 0, data), destination)
                deadline = time.monotonic() + 3
                while (
                    len(receiver.completed_transfers) < (1 if manifest is old else 2)
                    and time.monotonic() < deadline
                ):
                    time.sleep(0.01)
            for _ in range(5):
                tx.sendto(encode_metadata(old), destination)
                tx.sendto(encode_data_chunk(old.transfer_id, 0, b"old"), destination)
            time.sleep(0.2)
        assert (tmp_path / "rx/same").read_bytes() == b"new"
        assert len(receiver.completed_transfers) == 2
        if not preexisting:
            assert (
                tmp_path / "rx/.ssync-state" / f".{old.transfer_id.hex()}.part"
            ).read_bytes() == b"old"
    finally:
        receiver.stop()


def test_recovery_context_preserves_absolute_original_deadline(tmp_path: Path) -> None:
    source = tmp_path / "source"
    source.write_bytes(b"file")
    sender = SpaceSyncSender(SenderConfig(streaming_repairs=True, enable_feedback=True))
    origin = time.monotonic() - 5
    with sender.open_session("127.0.0.1", 19999) as session:
        handle = session.submit(
            source,
            send_initial_data=False,
            budget_started_s_override=origin,
            max_feedback_seconds_override=0.1,
        )
        result = handle.wait(3)
        assert handle.started_s == origin
        assert result.outcome == "incomplete" and result.repaired_chunks == 0


def test_cancelling_one_transfer_interrupts_its_pacing_and_keeps_session_usable(
    tmp_path: Path,
) -> None:
    source = tmp_path / "slow"
    source.write_bytes(b"x" * 1200)
    empty = tmp_path / "empty"
    empty.touch()
    sender = SpaceSyncSender(
        SenderConfig(
            streaming_repairs=True,
            enable_feedback=False,
            auto_feedback_discovery=False,
            max_data_rate_bps=1,
        )
    )
    with sender.open_session("127.0.0.1", 19999) as session:
        handle = session.submit(source)
        time.sleep(0.05)
        start = time.monotonic()
        session.cancel_transfer(handle)
        assert handle.wait(2).outcome == "cancelled"
        assert time.monotonic() - start < 1
        assert session.submit(empty).wait(2).outcome == "sent_unconfirmed"


def test_receiver_cancel_prefix_releases_credit_and_ignores_late_packets(tmp_path: Path) -> None:
    from unittest.mock import Mock

    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.types import MetadataType

    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path, enable_feedback=True))
    sock = Mock()
    old = TransferManifest.from_bytes(raw=b"a" * 2400, file_name="trial-001/a", chunk_size=1200)
    other = TransferManifest.from_bytes(raw=b"b" * 2400, file_name="trial-002/b", chunk_size=1200)
    later = TransferManifest.from_bytes(
        raw=b"c" * 1200, file_name="trial-001/later", chunk_size=1200
    )
    for manifest in (old, other):
        manifest.metadata[int(MetadataType.PRIMARY_FRONTIER)] = (2).to_bytes(4, "big")
        receiver._prepare_transfer(sock, manifest, ("127.0.0.1", 10000))
    transfer = receiver._transfers[old.transfer_id]
    transfer.repair_pipeline.requests(
        [(0, 2)], 2, now=0, max_batches=8, batch_chunks=146, retry_timeout=1
    )
    completed = tmp_path / "trial-001/completed"
    completed.parent.mkdir(exist_ok=True)
    completed.write_bytes(b"keep verified file")
    assert receiver.cancel_transfers("trial-001") == 1
    assert transfer.finalized and transfer.repair_pipeline.pending_count == 0
    assert old.transfer_id not in receiver._transfers
    assert not transfer.part_path.exists()
    assert other.transfer_id in receiver._transfers
    receiver._prepare_transfer(sock, old, ("127.0.0.1", 10000))
    receiver._accept_data(sock, old.transfer_id, 0, b"a" * 1200)
    receiver._prepare_transfer(sock, later, ("127.0.0.1", 10000))
    receiver._accept_data(sock, later.transfer_id, 0, b"c" * 1200)
    assert old.transfer_id not in receiver._transfers
    assert later.transfer_id not in receiver._transfers
    assert not receiver._pending_pre_metadata
    assert completed.read_bytes() == b"keep verified file"
    receiver.stop()


def test_transfer_cancel_interrupts_metadata_backpressure(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import threading

    source = tmp_path / "source"
    source.write_bytes(b"data")
    sender = SpaceSyncSender(SenderConfig(streaming_repairs=True, enable_feedback=True))
    entered = threading.Event()

    def congested(**kwargs: Any) -> bool:
        event = kwargs.get("stop_event")
        assert isinstance(event, threading.Event)
        entered.set()
        assert event.wait(2)
        return False

    monkeypatch.setattr(sender, "_sendto_with_interrupt", congested)
    with sender.open_session("127.0.0.1", 19999) as session:
        handle = session.submit(source)
        assert entered.wait(2)
        session.cancel_transfer(handle)
        assert handle.wait(2).outcome == "cancelled"
