from __future__ import annotations

import hashlib
import os
import socket
import threading
import time
import uuid
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path

import pytest

from ssync.space_sync.frames import decode_frame
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.types import FrameType, MetadataType, ReceiverConfig, SenderConfig


def outage_config(**overrides: object) -> SenderConfig:
    settings: dict[str, object] = {
        "chunk_size": 1000,
        "enable_feedback": True,
        "auto_feedback_discovery": False,
        "feedback_wait_s": 0.1,
        "tail_redundancy_chunks": 0,
        "uplink_loss_timeout_s": 0.2,
        "uplink_repeat_after_s": 0.5,
        "uplink_recovery_hold_s": 0.1,
    }
    return SenderConfig(**{**settings, **overrides})  # type: ignore[arg-type]


@contextmanager
def silent_peer() -> Iterator[tuple[int, list[int]]]:
    """A bound port that never answers; counts the DATA datagrams it is sent."""
    data_frames = [0]
    stop = threading.Event()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sink:
        sink.bind(("127.0.0.1", 0))
        sink.settimeout(0.05)

        def drain() -> None:
            while not stop.is_set():
                try:
                    raw = sink.recv(65535)
                except TimeoutError:
                    continue
                data_frames[0] += int(decode_frame(raw).frame_type == FrameType.DATA)

        thread = threading.Thread(target=drain, daemon=True)
        thread.start()
        try:
            yield sink.getsockname()[1], data_frames
        finally:
            stop.set()
            thread.join()


def test_outage_replay_is_spaced_bounded_and_then_ends(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"x" * 3000)
    sender = SpaceSyncSender(outage_config(uplink_max_repeat_passes=2))
    with silent_peer() as (port, data_frames), sender.open_session("127.0.0.1", port) as session:
        started = time.monotonic()
        handle = session.submit(source)
        result = handle.wait(6)
        elapsed = time.monotonic() - started
        time.sleep(0.2)
        assert result.outcome == "sent_unconfirmed" and not result.completed
        assert handle.repeat_passes == 2 and result.repeated_chunks == 6
        # One original pass and two replays, each replay a full interval apart.
        assert data_frames[0] == 9
        assert elapsed >= 1.4


def test_unlimited_replay_is_still_spaced_and_retains_the_file(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"x" * 3000)
    sender = SpaceSyncSender(outage_config(uplink_max_repeat_passes=0))
    with silent_peer() as (port, _), sender.open_session("127.0.0.1", port) as session:
        handle = session.submit(source)
        started = time.monotonic()
        time.sleep(2.2)
        assert not handle.done.is_set()
        elapsed = time.monotonic() - started
        assert 2 <= handle.repeat_passes <= int(elapsed / 0.5) + 1
        session.cancel_transfer(handle)
        assert handle.wait(2).outcome == "cancelled"


def test_empty_file_ends_after_a_prolonged_outage(tmp_path: Path) -> None:
    source = tmp_path / "empty.bin"
    source.touch()
    sender = SpaceSyncSender(outage_config())
    with silent_peer() as (port, _), sender.open_session("127.0.0.1", port) as session:
        result = session.submit(source).wait(4)
    assert result.outcome == "sent_unconfirmed"


def test_negative_replay_limit_is_rejected() -> None:
    sender = SpaceSyncSender(outage_config(uplink_max_repeat_passes=-1))
    with pytest.raises(ValueError, match="uplink_max_repeat_passes"):
        sender.open_session("127.0.0.1", 19999)


def manifest_for(data: bytes, mtime_ns: int | None) -> TransferManifest:
    metadata = {}
    if mtime_ns is not None:
        metadata[int(MetadataType.SOURCE_MTIME_NS)] = mtime_ns.to_bytes(8, "big")
    return TransferManifest(
        uuid.uuid4().bytes,
        "data/report.bin",
        len(data),
        1000,
        (len(data) + 999) // 1000,
        hashlib.sha256(data).digest(),
        metadata,
    )


def hold_partial(
    receiver: SpaceSyncReceiver, sock: socket.socket, mtime_ns: int | None
) -> TransferManifest:
    held = manifest_for(b"a" * 4000, mtime_ns)
    receiver._prepare_transfer(sock, held, ("127.0.0.1", 40000))
    receiver._accept_data(sock, held.transfer_id, 0, b"a" * 1000, source_addr=("127.0.0.1", 40000))
    assert list(receiver._transfers) == [held.transfer_id]
    return held


@pytest.fixture
def receiver(tmp_path: Path) -> Iterator[SpaceSyncReceiver]:
    instance = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path / "received"))
    instance.start()
    try:
        yield instance
    finally:
        instance.stop()


def test_newer_source_replaces_a_live_partial_transfer(receiver: SpaceSyncReceiver) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        held = hold_partial(receiver, sock, mtime_ns=1_000)
        newer = manifest_for(b"b" * 4000, mtime_ns=2_000)
        receiver._prepare_transfer(sock, newer, ("127.0.0.1", 40000))
        assert list(receiver._transfers) == [newer.transfer_id]
        assert held.transfer_id in receiver._cancelled_ids
        staged = receiver.config.output_dir / ".ssync-state"
        assert not (staged / f".{held.transfer_id.hex()}.part").exists()
        # Late packets of the replaced version cannot take the path back.
        receiver._transfers[newer.transfer_id].last_activity_s -= 3600
        receiver._prepare_transfer(sock, held, ("127.0.0.1", 40000))
        assert list(receiver._transfers) == [newer.transfer_id]


@pytest.mark.parametrize("offered_mtime_ns", [None, 500, 1_000])
def test_live_partial_transfer_keeps_its_path_without_a_newer_source(
    receiver: SpaceSyncReceiver, offered_mtime_ns: int | None
) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        held = hold_partial(receiver, sock, mtime_ns=1_000)
        other = manifest_for(b"b" * 4000, offered_mtime_ns)
        receiver._prepare_transfer(sock, other, ("127.0.0.1", 40001))
        assert list(receiver._transfers) == [held.transfer_id]
        # Once the holder has gone quiet, the path is released to the other content.
        receiver._transfers[
            held.transfer_id
        ].last_activity_s -= receiver.config.transfer_inactivity_timeout_s
        receiver._prepare_transfer(sock, other, ("127.0.0.1", 40001))
        assert list(receiver._transfers) == [other.transfer_id]


def test_fully_received_transfer_is_never_superseded(receiver: SpaceSyncReceiver) -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        held = hold_partial(receiver, sock, mtime_ns=1_000)
        with receiver._lock:
            transfer = receiver._transfers[held.transfer_id]
            newer = manifest_for(b"b" * 4000, mtime_ns=2_000)
            transfer.finalized = True
            assert not receiver._supersedes_locked(transfer, newer)
            transfer.finalized = False
            assert receiver._supersedes_locked(transfer, newer)


def test_changed_file_is_delivered_after_an_interrupted_older_version(tmp_path: Path) -> None:
    receiver = SpaceSyncReceiver(
        "127.0.0.1", 0, ReceiverConfig(tmp_path / "received", enable_feedback=True)
    )
    receiver.start()
    older, newer = tmp_path / "older.bin", tmp_path / "newer.bin"
    older.write_bytes(os.urandom(40_000))
    newer.write_bytes(os.urandom(40_000))
    stamp = older.stat().st_mtime_ns
    os.utime(newer, ns=(stamp + 1_000_000_000, stamp + 1_000_000_000))
    try:
        first = SpaceSyncSender(
            SenderConfig(
                chunk_size=1000,
                auto_feedback_discovery=False,
                drop_every_nth_data=3,
                tail_redundancy_chunks=0,
            )
        ).send_file(older, "127.0.0.1", receiver.bind_port, remote_name="data/report.bin")
        assert not first.completed

        def received() -> list[int]:
            with receiver._lock:
                return [t.tracker.received_count() for t in receiver._transfers.values()]

        # An open-loop send returns once transmitted; a loaded receiver may lag.
        deadline = time.monotonic() + 5
        while received() != [27] and time.monotonic() < deadline:
            time.sleep(0.02)
        assert received() == [27]
        second = SpaceSyncSender(
            SenderConfig(chunk_size=1000, enable_feedback=True, auto_feedback_discovery=False)
        ).send_file(
            newer,
            "127.0.0.1",
            receiver.bind_port,
            remote_name="data/report.bin",
            max_feedback_seconds_override=10,
        )
        assert second.completed
        delivered = tmp_path / "received/data/report.bin"
        assert delivered.read_bytes() == newer.read_bytes()
    finally:
        receiver.stop()


def open_loop_config(**overrides: object) -> SenderConfig:
    settings: dict[str, object] = {
        "chunk_size": 1000,
        "enable_feedback": False,
        "auto_feedback_discovery": False,
        "tail_redundancy_chunks": 0,
    }
    return SenderConfig(**{**settings, **overrides})  # type: ignore[arg-type]


def test_open_loop_sends_the_number_of_passes_asked_for(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"x" * 3000)
    sender = SpaceSyncSender(open_loop_config(open_loop_passes=3, open_loop_pass_interval_s=0.3))
    with silent_peer() as (port, data_frames), sender.open_session("127.0.0.1", port) as session:
        started = time.monotonic()
        result = session.submit(source).wait(6)
        elapsed = time.monotonic() - started
        time.sleep(0.2)
    assert result.outcome == "sent_unconfirmed" and result.repeated_chunks == 6
    assert data_frames[0] == 9
    assert elapsed >= 0.6  # two pauses between three passes


def test_open_loop_is_one_pass_unless_asked(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"x" * 3000)
    sender = SpaceSyncSender(open_loop_config())
    with silent_peer() as (port, data_frames), sender.open_session("127.0.0.1", port) as session:
        result = session.submit(source).wait(6)
        time.sleep(0.2)
    assert result.outcome == "sent_unconfirmed" and data_frames[0] == 3


def test_open_loop_repeats_until_the_receiver_has_the_file(tmp_path: Path) -> None:
    payload = os.urandom(200_000)
    source = tmp_path / "source.bin"
    source.write_bytes(payload)
    receiver = SpaceSyncReceiver(
        bind_host="127.0.0.1",
        bind_port=0,
        config=ReceiverConfig(output_dir=tmp_path / "rx", enable_feedback=False),
    )
    receiver.start()
    # A fifth of the first pass is lost and nothing ever asks for it again.
    sender = SpaceSyncSender(open_loop_config(open_loop_passes=0, drop_rate=0.2))
    try:
        with sender.open_session("127.0.0.1", receiver.bind_port) as session:
            handle = session.submit(source)
            target = tmp_path / "rx" / "source.bin"
            deadline = time.monotonic() + 10
            while not target.exists() and time.monotonic() < deadline:
                time.sleep(0.02)
            assert target.read_bytes() == payload
            # Nothing tells the sender, so it is still going until it is released.
            assert not handle.done.is_set() and handle.repeat_passes + handle.repeat_cursor > 0
            assert session.release_unconfirmed(handle)
            assert handle.wait(2).outcome == "sent_unconfirmed"
    finally:
        receiver.stop()


def test_negative_open_loop_passes_are_rejected() -> None:
    sender = SpaceSyncSender(open_loop_config(open_loop_passes=-1))
    with pytest.raises(ValueError, match="open_loop_passes"):
        sender.open_session("127.0.0.1", 19999)
