"""Regression coverage for completion, pacing, and publication ownership."""

from __future__ import annotations

import json
import os
import socket
import threading
import time
from pathlib import Path
from typing import Any
from unittest.mock import Mock

import pytest

from ssync.space_sync import cli
from ssync.space_sync.frames import (
    TransferStatus,
    decode_data_chunk,
    decode_frame,
    decode_manifest,
    encode_status,
)
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.output_dir import write_clear_request
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.types import (
    FrameType,
    MetadataType,
    ReceiverConfig,
    SenderConfig,
    SendResult,
    StatusKind,
    TransferState,
)

ADDR = ("127.0.0.1", 12345)


def wait_for(predicate: Any, timeout: float = 3) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline
        time.sleep(0.01)


def test_batch_waits_for_inflight_revisit_before_reporting(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    source = tmp_path / "source"
    source.mkdir()
    for name in ("a", "b"):
        (source / name).write_bytes(b"data")
    entered = threading.Event()

    def send(
        self: SpaceSyncSender,
        file_path: Path,
        *args: Any,
        send_initial_data: bool = True,
        **kwargs: Any,
    ) -> SendResult:
        tid = ("11" if file_path.name == "a" else "22") * 16
        if send_initial_data:
            if file_path.name == "a":
                return SendResult(tid, 1, completed=False)
            assert entered.wait(2)
            return SendResult(tid, 1)
        if threading.current_thread().name == "ssync-sync-revisit-worker":
            entered.set()
            time.sleep(1.15)  # Outlast the old timed join, simulating a delayed send.
            return SendResult(tid, 1, completed=False, outcome="failed")
        return SendResult(tid, 1, completed=False)

    monkeypatch.setattr(SpaceSyncSender, "send_file", send)
    args = cli._build_rsync_parser().parse_args(
        [
            "--no-streaming-repairs",
            "-r",
            str(source),
            "127.0.0.1:out/",
            "--feedback",
            "--json",
            "--state-file",
            str(tmp_path / "state"),
        ]
    )
    assert cli._run_sync(args) == 1
    summary = json.loads(capsys.readouterr().out)["summary"]
    assert not summary["success"] and summary["incomplete"] == 1
    assert summary["sent"] == 1
    assert not any(t.name == "ssync-sync-revisit-worker" for t in threading.enumerate())


@pytest.mark.parametrize("stage", ["flush", "journal"])
@pytest.mark.parametrize("failures", [1, 3])
def test_preparation_failure_retries_without_packets_or_restart(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    stage: str,
    failures: int,
) -> None:
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path / "rx"))
    receiver.start()
    m = TransferManifest.from_bytes(raw=b"data", file_name="file", chunk_size=4)
    calls = 0
    owner: Any = receiver if stage == "flush" else receiver._storage
    method = "_close_transfer_mmap" if stage == "flush" else "write_journal"
    original = getattr(owner, method)

    def fail_temporarily(*args: Any, **kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        if calls <= failures:
            raise OSError("temporary preparation failure")
        return original(*args, **kwargs)

    try:
        assert receiver._rx_sock is not None
        with receiver._lock:
            receiver._prepare_transfer(receiver._rx_sock, m, ADDR)
            monkeypatch.setattr(owner, method, fail_temporarily)
            receiver._accept_data(receiver._rx_sock, m.transfer_id, 0, b"data")
            assert not receiver._transfers[m.transfer_id].finalized
        wait_for(lambda: (receiver.config.output_dir / "file").exists())
        assert (receiver.config.output_dir / "file").read_bytes() == b"data"
        assert receiver.failure is None
        assert calls > failures
    finally:
        receiver.stop()


@pytest.mark.parametrize("clear", [False, True])
def test_hashing_allows_other_data_and_clear_invalidates_publication(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    clear: bool,
) -> None:
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path / "rx"))
    a = TransferManifest.from_bytes(raw=b"data", file_name="a", chunk_size=4)
    b = TransferManifest.from_bytes(raw=b"abcdefgh", file_name="b", chunk_size=4)
    sock = Mock(spec=socket.socket)
    receiver._prepare_transfer(sock, a, ADDR)
    receiver._prepare_transfer(sock, b, ADDR)
    entered, release, accepted = threading.Event(), threading.Event(), threading.Event()

    def slow_hash(path: Path, *kind: Any) -> bytes:
        relative = str(path.relative_to(receiver.config.output_dir))
        with receiver._storage.open(relative, internal=True) as stream:
            entered.set()
            assert release.wait(3)
            return receiver._hash_stream(stream, *kind)

    monkeypatch.setattr(receiver, "_stream_file_digest", slow_hash)
    worker = threading.Thread(target=receiver._accept_data, args=(sock, a.transfer_id, 0, b"data"))
    worker.start()
    try:
        assert entered.wait(1)

        def receive_b() -> None:
            receiver._accept_data(sock, b.transfer_id, 0, b"abcd")
            accepted.set()

        other = threading.Thread(target=receive_b)
        other.start()
        try:
            assert accepted.wait(0.5), "another transfer was blocked by hashing"
        finally:
            release.set() if not accepted.is_set() else None
            other.join(1)
        if clear:
            write_clear_request(receiver.config.output_dir)
            receiver._maybe_handle_clear_request()
    finally:
        release.set()
        worker.join(2)
        receiver.stop()
    assert not worker.is_alive()
    if clear:
        assert not (receiver.config.output_dir / "a").exists()
        assert not receiver.completed_transfers
    else:
        assert (receiver.config.output_dir / "a").read_bytes() == b"data"


@pytest.mark.parametrize("clear", [False, True])
def test_cold_existing_hash_accepts_data_and_deduplicates_checks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    clear: bool,
) -> None:
    root = tmp_path / "rx"
    root.mkdir()
    final = root / "a"
    final.write_bytes(b"data")
    inode = final.stat().st_ino
    entered, release = threading.Event(), threading.Event()
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(root))
    original = receiver._hash_stream
    hashes = []

    def slow_hash(stream: Any, *kind: Any) -> bytes:
        if os.fstat(stream.fileno()).st_ino == inode:
            hashes.append(inode)
            entered.set()
            assert release.wait(3)
        return original(stream, *kind)

    monkeypatch.setattr(receiver, "_hash_stream", slow_hash)
    receiver.start()
    try:
        assert receiver._rx_sock is not None
        a = TransferManifest.from_bytes(raw=b"data", file_name="a", chunk_size=4)
        b = TransferManifest.from_bytes(raw=b"abcdefgh", file_name="b", chunk_size=4)
        receiver._prepare_transfer(receiver._rx_sock, a, ADDR)
        assert entered.wait(1)
        receiver._prepare_transfer(receiver._rx_sock, b, ADDR)
        receiver._accept_data(receiver._rx_sock, b.transfer_id, 0, b"abcd")
        for _ in range(3):
            receiver._prepare_transfer(receiver._rx_sock, a, ADDR)
        assert receiver._transfers[b.transfer_id].tracker.received_count() == 1
        assert len(hashes) == 1
        if clear:
            write_clear_request(root)
            receiver._maybe_handle_clear_request()
        release.set()
        if clear:
            wait_for(lambda: not receiver._transfers)
        else:
            wait_for(lambda: bool(receiver.completed_transfers))
            assert final.read_bytes() == b"data" and final.stat().st_ino == inode
    finally:
        release.set()
        receiver.stop()
    if clear:
        assert not final.exists() and not receiver.completed_transfers


@pytest.mark.parametrize("relative", [".ssync-monitor.sock", "ipc/nested/monitor.sock"])
def test_clear_preserves_live_monitor_socket_and_clears_neighbors(
    tmp_path: Path,
    relative: str,
) -> None:
    root = tmp_path / "rx"
    path = root / relative
    path.parent.mkdir(parents=True)
    (path.parent / "payload").write_bytes(b"clear")
    (root / "other").write_bytes(b"clear")
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(root, monitor_ipc_socket=path),
    )
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as listener:
        listener.bind(str(path))
        listener.settimeout(0.5)
        try:
            receiver._publish_monitor_event({"type": "before"})
            assert json.loads(listener.recv(4096))["type"] == "before"
            write_clear_request(root)
            receiver._maybe_handle_clear_request()
            receiver._publish_monitor_event({"type": "after"})
            assert json.loads(listener.recv(4096))["type"] == "after"
            assert path.exists()
            assert not (root / "other").exists() and not (path.parent / "payload").exists()
        finally:
            receiver.stop()


def test_concurrent_data_producers_share_budget_and_pace_before_send() -> None:
    one = SpaceSyncSender(
        SenderConfig(streaming_repairs=False, chunk_size=100, max_data_rate_bps=16000)
    )
    two = SpaceSyncSender(
        SenderConfig(streaming_repairs=False, chunk_size=100, max_data_rate_bps=16000)
    )
    two._pacing = one._pacing
    stamps: list[float] = []
    lock = threading.Lock()
    started = time.monotonic()

    def record(*args: Any) -> None:
        with lock:
            stamps.append(time.monotonic() - started)

    sock = Mock(spec=socket.socket)
    sock.sendto.side_effect = record
    m = TransferManifest.from_bytes(raw=b"x" * 500, file_name="file", chunk_size=100)

    def produce(sender: SpaceSyncSender) -> None:
        sender._send_requested_repairs(
            sock=sock,
            manifest=m,
            total_chunks=5,
            chunk_reader=lambda _: b"x" * 100,
            destination=ADDR,
            missing_ranges=[(0, 5)],
            paced_start_s=started,
            paced_data_bytes=0,
        )

    workers = [threading.Thread(target=produce, args=(sender,)) for sender in (one, two)]
    for worker in workers:
        worker.start()
    for worker in workers:
        worker.join(3)
        assert not worker.is_alive()
    assert len(stamps) == 10
    assert stamps[0] >= 0.045
    for count, elapsed in enumerate(stamps, 1):
        assert count * 100 <= elapsed * 16000 / 8 + 1


def test_cancelled_pacing_emits_no_data() -> None:
    sender = SpaceSyncSender(SenderConfig(streaming_repairs=False, max_data_rate_bps=1))
    sock = Mock(spec=socket.socket)
    stop = threading.Event()
    result = []
    worker = threading.Thread(
        target=lambda: result.append(
            sender._sendto_with_interrupt(
                sock=sock,
                payload=b"data",
                destination=ADDR,
                data_bytes=4,
                stop_requested=stop.is_set,
            )
        )
    )
    worker.start()
    stop.set()
    worker.join(0.5)
    assert not worker.is_alive() and result == [False]
    sock.sendto.assert_not_called()


@pytest.mark.parametrize("terminal", ["immediate", "metadata", "never"])
def test_final_repair_round_waits_for_bounded_confirmation(tmp_path: Path, terminal: str) -> None:
    source = tmp_path / "file"
    source.write_bytes(b"abcd")
    stop = threading.Event()
    repair_received = threading.Event()
    repairs = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.bind(("127.0.0.1", 0))
        peer.settimeout(0.02)

        def respond() -> None:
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
                                [(3, 4)],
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
                if frame.frame_type == FrameType.METADATA:
                    manifest = decode_manifest(frame.payload)
                    reply = (
                        addr[0],
                        int.from_bytes(
                            manifest.metadata[int(MetadataType.REPLY_PORT)],
                            "big",
                        ),
                    )
                    if repair_received.is_set():
                        state = (
                            TransferState.INCOMPLETE
                            if terminal == "never"
                            else TransferState.COMPLETE
                        )
                        peer.sendto(
                            encode_status(
                                TransferStatus(
                                    manifest.transfer_id,
                                    StatusKind.TRANSFER,
                                    state,
                                    [(3, 4)] if state == TransferState.INCOMPLETE else [],
                                )
                            ),
                            reply,
                        )
                elif frame.frame_type == FrameType.DATA:
                    chunk = decode_data_chunk(frame.payload)
                    if chunk.chunk_index == 2:
                        request_at = time.monotonic() + 0.08
                    if chunk.chunk_index == 3:
                        repairs.append(3)
                        repair_received.set()
                        if terminal == "immediate":
                            peer.sendto(
                                encode_status(
                                    TransferStatus(
                                        chunk.transfer_id,
                                        StatusKind.TRANSFER,
                                        TransferState.COMPLETE,
                                        [],
                                    )
                                ),
                                reply,
                            )

        worker = threading.Thread(target=respond)
        worker.start()
        try:
            sender = SpaceSyncSender(
                SenderConfig(
                    streaming_repairs=False,
                    chunk_size=1,
                    enable_feedback=True,
                    auto_feedback_discovery=False,
                    drop_every_nth_data=4,
                    max_repair_rounds=1,
                    feedback_wait_s=0.15,
                    max_feedback_idle_timeouts=3,
                    primary_feedback_max_seconds=2,
                )
            )
            started = time.monotonic()
            result = sender.send_file(source, "127.0.0.1", peer.getsockname()[1])
            assert time.monotonic() - started < 1.5
            assert result.completed == (terminal != "never")
            assert repairs == [3] and result.repaired_chunks == 1
        finally:
            stop.set()
            worker.join(1)


def test_idle_credit_is_limited_to_one_chunk(monkeypatch: pytest.MonkeyPatch) -> None:
    sender = SpaceSyncSender(
        SenderConfig(streaming_repairs=False, chunk_size=100, max_data_rate_bps=8000)
    )
    now = [10.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    monkeypatch.setattr(
        sender._pacing._condition, "wait", lambda delay: now.__setitem__(0, now[0] + delay)
    )
    assert sender._pace_data(ADDR, 100)
    assert now[0] == pytest.approx(10.1)
    now[0] += 100
    assert sender._pace_data(ADDR, 100)
    assert sender._pace_data(ADDR, 100)
    assert now[0] == pytest.approx(110.2)


def test_late_wakeups_do_not_lower_the_rate(monkeypatch: pytest.MonkeyPatch) -> None:
    sender = SpaceSyncSender(
        SenderConfig(streaming_repairs=False, chunk_size=100, max_data_rate_bps=8000)
    )
    now = [10.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    # Every sleep ends 2 ms late, as real ones do.
    monkeypatch.setattr(
        sender._pacing._condition, "wait", lambda delay: now.__setitem__(0, now[0] + delay + 0.002)
    )
    for _ in range(50):
        assert sender._pace_data(ADDR, 100)
    # One chunk every 0.1 s: 5 s in all, not the 5.1 s of fifty late starts.
    assert now[0] == pytest.approx(15.0, abs=0.003)


def test_a_long_stall_is_made_up_only_in_part(monkeypatch: pytest.MonkeyPatch) -> None:
    sender = SpaceSyncSender(
        SenderConfig(streaming_repairs=False, chunk_size=100, max_data_rate_bps=800_000)
    )
    now = [10.0]
    stalls = [1.0]
    monkeypatch.setattr(time, "monotonic", lambda: now[0])
    monkeypatch.setattr(
        sender._pacing._condition,
        "wait",
        lambda delay: now.__setitem__(0, now[0] + delay + (stalls.pop() if stalls else 0.0)),
    )
    assert sender._pace_data(ADDR, 100)  # woken a second late
    woken = now[0]
    for _ in range(10):  # 10 ms of the lost second is owed: ten chunks at 1 ms each
        assert sender._pace_data(ADDR, 100)
    assert now[0] == woken
    assert sender._pace_data(ADDR, 100)
    assert now[0] == pytest.approx(woken + 0.001)
    # Credit owed for a stall is not kept through a pause in sending.
    stalls.append(1.0)
    assert sender._pace_data(ADDR, 100)
    now[0] += 5
    resumed = now[0]
    assert sender._pace_data(ADDR, 100)
    assert now[0] == resumed
    assert sender._pace_data(ADDR, 100)
    assert now[0] == pytest.approx(resumed + 0.001)


def test_paced_repair_deadline_prevents_a_late_datagram() -> None:
    sender = SpaceSyncSender(SenderConfig(streaming_repairs=False, max_data_rate_bps=1))
    sock = Mock(spec=socket.socket)
    m = TransferManifest.from_bytes(raw=b"data", file_name="file", chunk_size=4)
    started = time.monotonic()
    repaired, _, _ = sender._send_requested_repairs(
        sock=sock,
        manifest=m,
        total_chunks=1,
        chunk_reader=lambda _: b"data",
        destination=ADDR,
        missing_ranges=[(0, 1)],
        paced_start_s=started,
        paced_data_bytes=0,
        deadline=started + 0.08,
    )
    assert repaired == 0
    assert time.monotonic() - started < 0.5
    sock.sendto.assert_not_called()


def test_cleanup_failure_does_not_undo_committed_completion(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path / "rx"))
    sock = Mock(spec=socket.socket)
    m = TransferManifest.from_bytes(raw=b"data", file_name="file", chunk_size=4)
    receiver._prepare_transfer(sock, m, ADDR)
    monkeypatch.setattr(receiver._storage, "unlink", Mock(side_effect=OSError("cleanup failed")))
    try:
        receiver._accept_data(sock, m.transfer_id, 0, b"data")
        assert (receiver.config.output_dir / "file").read_bytes() == b"data"
        assert receiver.completed_transfers[0].completed
        assert m.transfer_id not in receiver._transfers
        assert json.loads(receiver._journal_path().read_text())["transfers"] == []
    finally:
        receiver.stop()


@pytest.mark.parametrize("interrupt", [False, True])
def test_batch_stops_active_worker_on_exception_or_interrupt(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    interrupt: bool,
) -> None:
    import signal

    source = tmp_path / "source"
    source.mkdir()
    for name in ("a", "b"):
        (source / name).write_bytes(b"data")
    entered = threading.Event()

    def send(
        self: SpaceSyncSender,
        file_path: Path,
        *args: Any,
        send_initial_data: bool = True,
        **kwargs: Any,
    ) -> SendResult:
        tid = ("11" if file_path.name == "a" else "22") * 16
        if send_initial_data:
            if file_path.name == "a":
                return SendResult(tid, 1, completed=False)
            assert entered.wait(2)
            if not interrupt:
                raise RuntimeError("unexpected primary failure")
            signal.raise_signal(signal.SIGINT)
            return SendResult(tid, 1, completed=False, outcome="cancelled")
        entered.set()
        wait_for(kwargs["stop_requested"])
        return SendResult(tid, 1, completed=False, outcome="cancelled")

    monkeypatch.setattr(SpaceSyncSender, "send_file", send)
    args = cli._build_rsync_parser().parse_args(
        [
            "--no-streaming-repairs",
            "-r",
            str(source),
            "127.0.0.1:out/",
            "--feedback",
            "--state-file",
            str(tmp_path / "state"),
        ]
    )
    if interrupt:
        assert cli._run_sync(args) == 130
    else:
        with pytest.raises(RuntimeError, match="unexpected primary failure"):
            cli._run_sync(args)
    assert not any(t.name.startswith("ssync-sync-") for t in threading.enumerate())
