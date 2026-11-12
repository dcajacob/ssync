from __future__ import annotations

import time
from collections.abc import Callable
from pathlib import Path

import pytest

from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.types import ReceiverConfig, SenderConfig
from ssync.space_sync.uplink import UplinkHealth


def wait_for(predicate: Callable[[], bool], timeout: float = 5) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline
        time.sleep(0.01)


def test_peer_health_hysteresis_and_transient_recovery() -> None:
    health = UplinkHealth()
    health.begin(100)
    assert health.tick(104.9)
    assert not health.tick(105)
    assert not health.repeat_due(129.9)
    assert health.repeat_due(130)
    health.received(131)
    assert not health.tick(131)
    health.received(132)
    assert not health.tick(132)
    health.received(133)
    assert health.tick(133)
    assert not health.repeat_due(134)
    # One packet cannot restore feedback, nor postpone the original replay threshold.
    assert not health.tick(138)
    health.received(140)
    assert not health.tick(140)
    assert not health.tick(146)
    health.received(147)
    assert not health.tick(147)
    assert health.repeat_due(163)
    health.reset(200)
    health.begin(1000)  # Idle time between sessions is not an outage.
    assert health.tick(1004)


@pytest.mark.parametrize("timers", [(0, 30, 2), (5, 4, 2), (5, 30, -1), (5, float("nan"), 2)])
def test_invalid_uplink_timers(timers: tuple[float, float, float]) -> None:
    with pytest.raises(ValueError):
        UplinkHealth(*timers)


@pytest.mark.parametrize("overlap", [False, True])
def test_feedback_discovery_is_local_to_each_destination(tmp_path: Path, overlap: bool) -> None:
    import socket

    from ssync.space_sync.frames import TransferStatus, decode_frame, encode_status
    from ssync.space_sync.types import FrameType, StatusKind, TransferState

    short, longer = tmp_path / "short", tmp_path / "longer"
    short.write_bytes(b"x")
    longer.write_bytes(b"y" * 6000)
    sender = SpaceSyncSender(
        SenderConfig(
            chunk_size=1000,
            inter_packet_delay_s=0.03,
            feedback_wait_s=0.05,
            uplink_loss_timeout_s=0.2,
            uplink_repeat_after_s=1,
        )
    )
    with (
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as ground,
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as silent,
    ):
        ground.bind(("127.0.0.1", 0))
        ground.settimeout(2)
        silent.bind(("127.0.0.2", 0))
        with (
            sender.open_session("127.0.0.1", ground.getsockname()[1]) as active_session,
            sender.open_session("127.0.0.2", silent.getsockname()[1]) as silent_session,
        ):
            pending = silent_session.submit(longer) if overlap else None
            active = active_session.submit(short)
            while decode_frame(ground.recvfrom(65535)[0]).frame_type != FrameType.DATA:
                pass
            ground.sendto(
                encode_status(
                    TransferStatus(
                        active.manifest.transfer_id, StatusKind.TRANSFER, TransferState.COMPLETE, []
                    )
                ),
                ("127.0.0.1", active_session.rx.getsockname()[1]),
            )
            assert active.wait(1).completed
            assert sender._auto_feedback_active
            if pending is None:
                pending = silent_session.submit(short)
            try:
                assert pending.wait(1).outcome == "sent_unconfirmed"
                assert not pending.feedback_active and not pending.automatic_open_loop
                assert silent_session.snapshot()["uplink_mode"] == "open_loop"
            finally:
                silent_session.cancel_transfer(pending)


def test_legacy_feedback_discovery_stays_with_its_destination(tmp_path: Path) -> None:
    import socket

    source = tmp_path / "source"
    source.write_bytes(b"x" * 1000)
    target = tmp_path / "received/source"
    target.parent.mkdir()
    target.write_bytes(source.read_bytes())
    receiver = SpaceSyncReceiver(
        "127.0.0.1", 0, ReceiverConfig(tmp_path / "received", enable_feedback=True)
    )
    sender = SpaceSyncSender(
        SenderConfig(
            streaming_repairs=False,
            feedback_wait_s=0.03,
            max_feedback_idle_timeouts=2,
            max_data_rate_bps=80_000,
            tail_redundancy_chunks=0,
        )
    )
    receiver.start()
    try:
        assert sender.send_file(source, "127.0.0.1", receiver.bind_port).completed
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as silent:
            silent.bind(("127.0.0.2", receiver.bind_port))
            result = sender.send_file(source, "127.0.0.2", receiver.bind_port)
            assert result.outcome == "sent_unconfirmed"
        assert sender._auto_feedback_active
        receiver.set_feedback_enabled(False)
        remembered = sender.send_file(
            source,
            "127.0.0.1",
            receiver.bind_port,
            remote_name="second",
            max_feedback_seconds_override=0.1,
        )
        assert remembered.outcome == "incomplete"
    finally:
        receiver.stop()


def test_uplink_loss_retains_files_delays_replay_and_cancels(tmp_path: Path) -> None:
    a, b = tmp_path / "a.bin", tmp_path / "b.bin"
    a.write_bytes(b"a" * 2400)
    b.write_bytes(b"b" * 48_000)
    sender = SpaceSyncSender(
        SenderConfig(
            enable_feedback=True,
            auto_feedback_discovery=False,
            max_data_rate_bps=240_000,
            uplink_loss_timeout_s=0.2,
            uplink_repeat_after_s=0.8,
            uplink_recovery_hold_s=0.1,
            feedback_wait_s=0.1,
            transfer_silence_timeout_s=0.3,
            tail_redundancy_chunks=0,
        )
    )
    with sender.open_session("127.0.0.1", 19999) as session:
        first = session.submit(a)
        assert first.wait_primary(2)
        wait_for(lambda: first.automatic_open_loop)
        assert session.snapshot()["uplink_mode"] == "uplink_lost"
        assert not first.done.is_set()
        time.sleep(0.2)
        assert first.repeated_chunks == 0
        second = session.submit(b)
        wait_for(lambda: second.cursor > 2)
        assert first.repeated_chunks == 0  # New data gets the pipe before any full replay.
        assert second.wait_primary(3)
        wait_for(lambda: first.repeated_chunks > 0 and second.repeated_chunks > 0)
        assert first.primary_done.is_set() and not first.done.is_set()
        assert session.snapshot()["live_files"] == 2
        session.cancel_transfer(first)
        session.cancel_transfer(second)
        assert first.wait(2).outcome == "cancelled"
        assert second.wait(2).outcome == "cancelled"


def test_real_receiver_outage_replay_and_uplink_recovery(tmp_path: Path) -> None:
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "received",
            enable_feedback=True,
            periodic_repair_request_s=0.05,
        ),
    )
    # Simulate a failed return path, retaining feedback policy at both endpoints.
    receiver._return_muted = True
    receiver.start()
    source = tmp_path / "source.bin"
    source.write_bytes(bytes(range(256)) * 600)
    sender = SpaceSyncSender(
        SenderConfig(
            enable_feedback=True,
            auto_feedback_discovery=False,
            max_data_rate_bps=1_600_000,
            drop_every_nth_data=3,
            feedback_wait_s=0.1,
            tail_redundancy_chunks=0,
            uplink_loss_timeout_s=0.2,
            uplink_repeat_after_s=1.1,
            uplink_recovery_hold_s=0.1,
        )
    )
    try:
        with sender.open_session("127.0.0.1", receiver.bind_port) as session:
            handle = session.submit(source)
            assert handle.wait_primary(3)
            assert handle.automatic_open_loop and not handle.done.is_set()
            assert handle.repeated_chunks == 0
            wait_for(lambda: handle.repeated_chunks > 0)
            with receiver._lock:
                receiver._return_muted = False
            result = handle.wait(8)
            assert result.completed and result.repeated_chunks > 0
        assert (tmp_path / "received" / "source.bin").read_bytes() == source.read_bytes()
    finally:
        receiver.stop()


def test_live_profile_disables_feedback_without_restarting_receiver(tmp_path: Path) -> None:
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "received",
            enable_feedback=True,
            periodic_repair_request_s=0.05,
        ),
    )
    receiver.start()
    enabled = True
    source = tmp_path / "source.bin"
    source.write_bytes(b"x" * 100_000)
    sender = SpaceSyncSender(
        SenderConfig(
            enable_feedback=True,
            auto_feedback_discovery=False,
            max_data_rate_bps=400_000,
            drop_every_nth_data=3,
            feedback_wait_s=0.1,
        ),
        feedback_provider=lambda: enabled,
    )
    try:
        with sender.open_session("127.0.0.1", receiver.bind_port) as session:
            first = session.submit(source)
            wait_for(lambda: first.cursor > 5)
            enabled = False
            receiver.set_feedback_enabled(False)
            session.set_feedback_enabled(False)
            repairs = first.repaired_chunks
            time.sleep(0.1)
            assert not first.feedback_active and not first.automatic_open_loop
            assert first.repaired_chunks <= repairs + 1  # An already sent datagram may arrive.
            result = first.wait(5)
            assert result.outcome == "incomplete" and not result.transmission_complete
            assert not receiver.config.enable_feedback and receiver._return_muted
            enabled = True
            receiver.set_feedback_enabled(True)
            session.set_feedback_enabled(True)
            second = session.submit(source, remote_name="second.bin")
            assert second.wait(8).completed
            assert receiver._repair_timer_thread is not None
            assert receiver._repair_timer_thread.is_alive()
    finally:
        receiver.stop()


def test_clean_stream_heartbeats_prevent_false_uplink_loss(tmp_path: Path) -> None:
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "received",
            enable_feedback=True,
        ),
    )
    receiver.start()
    source = tmp_path / "source.bin"
    source.write_bytes(b"a" * 480_000)
    sender = SpaceSyncSender(
        SenderConfig(
            enable_feedback=True,
            auto_feedback_discovery=False,
            max_data_rate_bps=400_000,
        )
    )
    try:
        with sender.open_session("127.0.0.1", receiver.bind_port) as session:
            handle = session.submit(source)
            wait_for(lambda: handle.cursor > 240, timeout=10)
            assert session.uplink.last_rx_s > 0
            assert session.snapshot()["uplink_mode"] == "feedback"
            assert not handle.automatic_open_loop and handle.repeated_chunks == 0
            assert handle.wait(10).completed
    finally:
        receiver.stop()


def test_session_recovery_uses_peer_heartbeats_and_hysteresis(tmp_path: Path) -> None:
    import socket

    from ssync.space_sync.frames import encode_beacon
    from ssync.space_sync.types import BeaconRole

    source = tmp_path / "source.bin"
    source.write_bytes(b"x" * 2400)
    empty = tmp_path / "empty.bin"
    empty.touch()
    sender = SpaceSyncSender(
        SenderConfig(
            enable_feedback=True,
            auto_feedback_discovery=False,
            uplink_loss_timeout_s=0.25,
            uplink_repeat_after_s=2,
            uplink_recovery_hold_s=0.15,
        )
    )
    with (
        sender.open_session("127.0.0.1", 19999) as session,
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer,
    ):
        first = session.submit(source, remote_name="first.bin")
        second = session.submit(empty, remote_name="second.bin")
        wait_for(lambda: first.automatic_open_loop and second.automatic_open_loop)
        reply = ("127.0.0.1", session.rx.getsockname()[1])
        peer.sendto(encode_beacon(BeaconRole.SENDER, first.manifest.transfer_id, 0), reply)
        time.sleep(0.05)
        assert session.uplink.last_rx_s == 0  # An echoed sender beacon is not uplink evidence.
        for _ in range(2):
            peer.sendto(encode_beacon(BeaconRole.RECEIVER, first.manifest.transfer_id, 0), reply)
            time.sleep(0.08)
            assert not first.feedback_active and not second.feedback_active
        peer.sendto(encode_beacon(BeaconRole.RECEIVER, first.manifest.transfer_id, 0), reply)
        wait_for(lambda: first.feedback_active and second.feedback_active)
        assert first.repeated_chunks == second.repeated_chunks == 0
        session.cancel_transfer(first)
        session.cancel_transfer(second)
        assert first.wait(2).outcome == second.wait(2).outcome == "cancelled"
