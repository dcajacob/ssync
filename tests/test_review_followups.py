"""Second-review regressions, keyed to findings F1 through F9."""

from __future__ import annotations

import hashlib
import json
import os
import socket
import threading
import time
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from ssync.space_sync.frames import (
    Request,
    decode_frame,
    decode_manifest,
    decode_status,
    encode_manifest,
    encode_request,
)
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.monitor import _count_completed_files
from ssync.space_sync.output_dir import write_clear_request
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.types import (
    FrameType,
    MetadataType,
    ReceiverConfig,
    RequestField,
    RequestOp,
    ResultCode,
    SenderConfig,
)

ADDR = ("127.0.0.1", 12345)


def wait_for(predicate: Any, timeout: float = 2) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline
        time.sleep(0.005)


@pytest.mark.parametrize("failures", [1, 3])
def test_f2_hash_mismatch_commit_is_retryable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    failures: int,
) -> None:
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path / "rx"))
    sock = Mock(spec=socket.socket)
    m = TransferManifest.from_bytes(raw=b"data", file_name="file", chunk_size=4)
    receiver._prepare_transfer(sock, m, ADDR)
    original = receiver._storage.write_journal
    attempts = 0

    def fail_terminal(data: bytes) -> None:
        nonlocal attempts
        if not json.loads(data)["transfers"]:
            attempts += 1
            if attempts <= failures:
                raise OSError("temporary terminal commit failure")
        original(data)

    monkeypatch.setattr(receiver._storage, "write_journal", fail_terminal)
    try:
        receiver._accept_data(sock, m.transfer_id, 0, b"DATA")
        transfer = receiver._transfers[m.transfer_id]
        for _ in range(failures):
            assert transfer.part_path.read_bytes() == b"DATA"
            assert not transfer.hash_mismatch and not transfer.finalized
            receiver._flush_journal_locked(force=True)
            assert len(json.loads(receiver._journal_path().read_text())["transfers"]) == 1
            receiver._queue_finalization(sock, transfer, [])
        assert m.transfer_id not in receiver._transfers
        assert receiver.completed_transfers[-1].hash_mismatch
        assert not transfer.part_path.exists()
        assert json.loads(receiver._journal_path().read_text())["transfers"] == []
        monkeypatch.setattr(receiver._storage, "write_journal", original)
        retry = TransferManifest.from_bytes(raw=b"data", file_name="file", chunk_size=4)
        receiver._prepare_transfer(sock, retry, ADDR)
        receiver._accept_data(sock, retry.transfer_id, 0, b"data")
        assert (receiver.config.output_dir / "file").read_bytes() == b"data"
    finally:
        receiver.stop()


def test_f2_restart_after_failed_integrity_commit_keeps_staging(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    config = ReceiverConfig(tmp_path / "rx")
    receiver = SpaceSyncReceiver("127.0.0.1", 0, config)
    sock = Mock(spec=socket.socket)
    m = TransferManifest.from_bytes(raw=b"data", file_name="file", chunk_size=4)
    receiver._prepare_transfer(sock, m, ADDR)
    original = receiver._storage.write_journal

    def fail_terminal(data: bytes) -> None:
        if not json.loads(data)["transfers"]:
            raise OSError("terminal commit interrupted")
        original(data)

    with monkeypatch.context() as patch:
        patch.setattr(receiver._storage, "write_journal", fail_terminal)
        receiver._accept_data(sock, m.transfer_id, 0, b"DATA")
        receiver.stop()
    restored = SpaceSyncReceiver("127.0.0.1", 0, config)
    try:
        restored._load_journal()
        transfer = restored._transfers[m.transfer_id]
        assert transfer.part_path.read_bytes() == b"DATA"
        restored._queue_finalization(sock, transfer, [])
        assert restored.completed_transfers[-1].hash_mismatch
        assert not restored._transfers
    finally:
        restored.stop()


@pytest.mark.parametrize("streaming", [False, True])
def test_f3_congested_metadata_retry_respects_overall_deadline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    streaming: bool,
) -> None:
    source = tmp_path / "file"
    source.write_bytes(b"x")
    sender = SpaceSyncSender(
        SenderConfig(
            streaming_repairs=streaming,
            chunk_size=1,
            enable_feedback=True,
            auto_feedback_discovery=False,
            feedback_wait_s=0.02,
            max_feedback_idle_timeouts=2,
            primary_feedback_max_seconds=0.1,
        )
    )
    timeouts: list[float] = []

    class Congested:
        timeout: float | None = None

        def gettimeout(self) -> float | None:
            return self.timeout

        def settimeout(self, value: float | None) -> None:
            self.timeout = value
            if value is not None:
                timeouts.append(value)

        def sendto(self, *args: Any) -> None:
            time.sleep(self.timeout if self.timeout is not None else 0.05)
            raise TimeoutError("full local queue")

    original = sender._sendto_with_interrupt
    congested = Congested()
    metadata_count = 0

    def send(**kwargs: Any) -> bool:
        nonlocal metadata_count
        if decode_frame(kwargs["payload"]).frame_type == FrameType.METADATA:
            metadata_count += 1
            if metadata_count > 3:
                kwargs["sock"] = congested
        return original(**kwargs)

    monkeypatch.setattr(sender, "_sendto_with_interrupt", send)
    started = time.monotonic()
    result = sender.send_file(
        source, "127.0.0.1", 9, stop_requested=lambda: time.monotonic() - started > 0.5
    )
    assert time.monotonic() - started < 0.3
    assert result.outcome == "incomplete"
    assert metadata_count >= 4 and timeouts and max(timeouts) <= 0.05
    assert congested.timeout is None


@pytest.mark.parametrize("streaming", [False, True])
def test_f4_existing_file_completion_interrupts_forward_pacing(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    streaming: bool,
) -> None:
    source = tmp_path / "same"
    source.write_bytes(b"x" * 1000)
    root = tmp_path / "rx"
    root.mkdir()
    (root / "same").write_bytes(source.read_bytes())
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(root, enable_feedback=True))
    received = Mock(wraps=receiver._accept_data)
    monkeypatch.setattr(receiver, "_accept_data", received)
    receiver.start()
    try:
        sender = SpaceSyncSender(
            SenderConfig(
                streaming_repairs=streaming,
                chunk_size=1000,
                max_data_rate_bps=8000,
                enable_feedback=True,
                auto_feedback_discovery=False,
                feedback_wait_s=0.1,
                # The existing-file shortcut needs the digest in the first METADATA.
                hash_while_sending=False,
            )
        )
        started = time.monotonic()
        result = sender.send_file(
            source,
            "127.0.0.1",
            receiver.bind_port,
            stop_requested=lambda: time.monotonic() - started > 0.75,
        )
        assert result.completed and result.outcome == "verified_complete"
        assert time.monotonic() - started < 0.5
        received.assert_not_called()
    finally:
        receiver.stop()


@pytest.mark.parametrize("clear", [False, True])
def test_f5_checksum_query_does_not_block_data_or_return_cleared_file(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    clear: bool,
) -> None:
    root = tmp_path / "rx"
    root.mkdir()
    existing = root / "existing"
    existing.write_bytes(b"existing file")
    inode = existing.stat().st_ino
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(root, beacon_interval_s=0))
    entered, release = threading.Event(), threading.Event()
    original = receiver._hash_stream

    def slow_hash(stream: Any, *kind: Any) -> bytes:
        if os.fstat(stream.fileno()).st_ino == inode:
            entered.set()
            assert release.wait(3)
        return original(stream, *kind)

    monkeypatch.setattr(receiver, "_hash_stream", slow_hash)
    receiver.start()
    try:
        token = b"correlation-0001"
        query = Request(
            token,
            int(RequestOp.FILE_INFO),
            fields={
                int(RequestField.PATH): b"existing",
                int(RequestField.INCLUDE_CHECKSUM): b"\x01",
            },
        )
        incoming = TransferManifest.from_bytes(raw=b"abcdefgh", file_name="incoming", chunk_size=4)
        from ssync.space_sync.frames import encode_data_chunk

        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
            peer.settimeout(1)
            destination = ("127.0.0.1", receiver.bind_port)
            peer.sendto(encode_request(query), destination)
            assert entered.wait(1)
            peer.sendto(encode_manifest(incoming), destination)
            peer.sendto(encode_data_chunk(incoming.transfer_id, 0, b"abcd"), destination)
            wait_for(
                lambda: (
                    incoming.transfer_id in receiver._transfers
                    and receiver._transfers[incoming.transfer_id].tracker.received_count() == 1
                ),
                0.5,
            )
            if clear:
                write_clear_request(root)
                receiver._maybe_handle_clear_request()
            release.set()
            status = decode_status(decode_frame(peer.recv(65535)).payload)
            assert status.transfer_id == token and status.file_info is not None
            assert status.file_info.exists == (not clear)
            if not clear:
                assert status.file_info.sha256 == hashlib.sha256(b"existing file").digest()
            assert receiver.failure is None
    finally:
        release.set()
        receiver.stop()


def test_f5_checksum_query_queue_is_bounded(tmp_path: Path) -> None:
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path / "rx"))
    receiver._existing_thread = Mock()
    query = Request(
        b"\x07" * 16,
        int(RequestOp.FILE_INFO),
        fields={int(RequestField.PATH): b"existing", int(RequestField.INCLUDE_CHECKSUM): b"\x01"},
    )
    sock = Mock(spec=socket.socket)
    for _ in range(129):
        receiver._answer_file_info(sock, query, ADDR)
    assert receiver._existing_queue.qsize() == 128 and receiver.rejected_packets == 1
    # The overflowing query is refused as BUSY instead of being dropped silently.
    sock.sendto.assert_called_once()
    busy = decode_status(decode_frame(sock.sendto.call_args.args[0]).payload)
    assert busy.transfer_id == b"\x07" * 16 and busy.result == ResultCode.BUSY
    receiver._existing_thread = None
    receiver.stop()


def test_f6_old_timestamps_transfer_and_query_without_crashing(tmp_path: Path) -> None:
    source = tmp_path / "old.txt"
    source.write_bytes(b"archival data")
    os.utime(source, ns=(-1_000_000_000, -1_000_000_000))
    receiver = SpaceSyncReceiver(
        "127.0.0.1", 0, ReceiverConfig(tmp_path / "rx", enable_feedback=True)
    )
    receiver.start()
    try:
        sender = SpaceSyncSender(
            SenderConfig(
                streaming_repairs=False, enable_feedback=True, auto_feedback_discovery=False
            )
        )
        result = sender.send_file(source, "127.0.0.1", receiver.bind_port)
        assert result.completed
        target = receiver.config.output_dir / "old.txt"
        assert target.read_bytes() == source.read_bytes()
        os.utime(target, ns=(-1_000_000_000, -1_000_000_000))
        for checksum in (False, True):
            info = sender.query_remote_file(
                destination_host="127.0.0.1",
                destination_port=receiver.bind_port,
                remote_name="old.txt",
                include_checksum=checksum,
            )
            assert info.exists and info.mtime_ns == 0
        assert receiver.failure is None
    finally:
        receiver.stop()


def test_f9_monitor_counts_hidden_payloads_but_not_internal_state(tmp_path: Path) -> None:
    (tmp_path / "visible.bin").write_bytes(b"abc")
    (tmp_path / ".hidden.bin").write_bytes(b"abcd")
    (tmp_path / ".archive").mkdir()
    (tmp_path / ".archive/mission.bin").write_bytes(b"abcde")
    (tmp_path / ".ssync-state").mkdir()
    (tmp_path / ".ssync-state/journal.json").write_bytes(b"private")
    (tmp_path / ".ssync-monitor.sock").write_bytes(b"private")
    (tmp_path / ("." + "a" * 32 + ".part")).write_bytes(b"staging")
    (tmp_path / "alias").symlink_to(tmp_path / ".hidden.bin")
    assert _count_completed_files(tmp_path) == (3, 12)


def test_f3_congested_retry_respects_confirmation_only_deadline(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from ssync.space_sync.frames import TransferStatus, decode_data_chunk, encode_status
    from ssync.space_sync.types import StatusKind, TransferState

    source = tmp_path / "file"
    source.write_bytes(b"x")
    stop, repaired = threading.Event(), threading.Event()
    congested_calls = []

    class Congested:
        def sendto(self, *args: Any) -> None:
            congested_calls.append(time.monotonic())
            raise TimeoutError("full local queue")

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.bind(("127.0.0.1", 0))
        peer.settimeout(0.005)

        def serve() -> None:
            manifest = None
            reply = ADDR
            request_at = None
            requested = False
            while not stop.is_set():
                if request_at is not None and time.monotonic() >= request_at and not requested:
                    assert manifest is not None
                    peer.sendto(
                        encode_status(
                            TransferStatus(
                                manifest.transfer_id,
                                StatusKind.TRANSFER,
                                TransferState.INCOMPLETE,
                                [(0, 1)],
                            )
                        ),
                        reply,
                    )
                    requested = True
                try:
                    raw, addr = peer.recvfrom(65535)
                except TimeoutError:
                    continue
                frame = decode_frame(raw)
                if frame.frame_type == FrameType.METADATA and manifest is None:
                    manifest = decode_manifest(frame.payload)
                    reply = (
                        addr[0],
                        int.from_bytes(
                            manifest.metadata[int(MetadataType.REPLY_PORT)],
                            "big",
                        ),
                    )
                    request_at = time.monotonic() + 0.06
                elif frame.frame_type == FrameType.DATA:
                    assert decode_data_chunk(frame.payload).payload == b"x"
                    repaired.set()

        server = threading.Thread(target=serve)
        server.start()
        sender = SpaceSyncSender(
            SenderConfig(
                streaming_repairs=False,
                chunk_size=1,
                enable_feedback=True,
                auto_feedback_discovery=False,
                drop_every_nth_data=1,
                max_repair_rounds=1,
                feedback_wait_s=0.04,
                max_feedback_idle_timeouts=3,
            )
        )
        original = sender._sendto_with_interrupt

        def send(**kwargs: Any) -> bool:
            if (
                repaired.is_set()
                and decode_frame(kwargs["payload"]).frame_type == FrameType.METADATA
            ):
                kwargs["sock"] = Congested()
            return original(**kwargs)

        monkeypatch.setattr(sender, "_sendto_with_interrupt", send)
        started = time.monotonic()
        try:
            result = sender.send_file(
                source,
                "127.0.0.1",
                peer.getsockname()[1],
                stop_requested=lambda: time.monotonic() - started > 0.8,
            )
            assert result.outcome == "incomplete" and result.repaired_chunks == 1
            assert repaired.is_set() and congested_calls
            assert time.monotonic() - started < 0.5
        finally:
            stop.set()
            server.join(1)
