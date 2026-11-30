"""Release gates derived from the announcement review's known-bad cases."""

from __future__ import annotations

import hashlib
import json
import os
import socket
import time
from collections.abc import Iterator
from pathlib import Path
from unittest.mock import Mock

import pytest

from ssync.space_sync.frames import (
    decode_frame,
    encode_frame,
    encode_manifest,
)
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.output_dir import write_clear_request
from ssync.space_sync.ranges import iter_range_chunks
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.storage import STATE_DIR, ReceiverStorage
from ssync.space_sync.types import FrameType, MetadataType, ReceiverConfig, SenderConfig

ADDR = ("127.0.0.1", 12345)


@pytest.fixture
def peer() -> Iterator[socket.socket]:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        yield sock


@pytest.fixture
def rx(tmp_path: Path) -> Iterator[SpaceSyncReceiver]:
    root = tmp_path / "rx"
    root.mkdir()
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(root, beacon_interval_s=0))
    yield receiver
    receiver.stop()


def manifest(raw: bytes = b"abcdefgh", name: str = "payload.bin") -> TransferManifest:
    return TransferManifest.from_bytes(raw=raw, file_name=name, chunk_size=4)


@pytest.mark.parametrize(
    "name",
    [
        ".ssync-clear-request.json",
        ".ssync-journal.json",
        ".ssync-monitor.sock",
        ".ssync-state/clear-request",
        "nested/.ssync-journal.json",
        "." + "a" * 32 + ".part",
        "../outside",
        "/absolute",
        "bad\0path",
    ],
)
def test_remote_control_names_are_rejected(
    rx: SpaceSyncReceiver, peer: socket.socket, name: str
) -> None:
    victim = rx.config.output_dir / "valuable.bin"
    victim.write_bytes(b"keep")
    rx._prepare_transfer(peer, manifest(b"data", name), ADDR)
    rx._maybe_handle_clear_request()
    assert victim.read_bytes() == b"keep"
    assert not rx._transfers


def test_symlink_parent_cannot_publish_or_query(
    rx: SpaceSyncReceiver, peer: socket.socket, tmp_path: Path
) -> None:
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "secret").write_bytes(b"secret")
    (rx.config.output_dir / "link").symlink_to(outside)
    rx._prepare_transfer(peer, manifest(b"data", "link/new"), ADDR)
    assert not rx._transfers
    assert not rx._query_local_file(remote_path="link/secret", include_checksum=True).exists
    assert not (outside / "new").exists()


def test_parent_swapped_after_metadata_cannot_escape(
    rx: SpaceSyncReceiver, peer: socket.socket, tmp_path: Path
) -> None:
    parent = rx.config.output_dir / "parent"
    parent.mkdir()
    m = manifest(b"data", "parent/file")
    rx._prepare_transfer(peer, m, ADDR)
    parent.rmdir()
    outside = tmp_path / "outside"
    outside.mkdir()
    parent.symlink_to(outside)
    rx._accept_data(peer, m.transfer_id, 0, b"data")
    assert not (outside / "file").exists()
    assert m.transfer_id in rx._transfers  # publication failure stays resumable
    parent.unlink()
    rx._queue_finalization(peer, rx._transfers[m.transfer_id], [])
    assert (parent / "file").read_bytes() == b"data"


def test_staging_symlink_rejected(
    rx: SpaceSyncReceiver, peer: socket.socket, tmp_path: Path
) -> None:
    m = manifest()
    outside = tmp_path / "outside"
    outside.write_bytes(b"keep")
    state = rx.config.output_dir / STATE_DIR
    state.mkdir()
    (state / f".{m.transfer_id.hex()}.part").symlink_to(outside)
    rx._handle_frame(peer, FrameType.METADATA, decode_frame(encode_manifest(m)).payload, ADDR)
    assert outside.read_bytes() == b"keep"
    assert not rx._transfers


def test_same_size_mtime_and_replaced_cache_are_not_hash_matches(rx: SpaceSyncReceiver) -> None:
    m = manifest()
    final = rx.config.output_dir / m.file_name
    final.write_bytes(b"WRONG!!!")
    m.metadata[int(MetadataType.SOURCE_MTIME_NS)] = final.stat().st_mtime_ns.to_bytes(8, "big")
    assert not rx._is_matching_completed_file(final, m)
    final.write_bytes(b"abcdefgh")
    assert rx._is_matching_completed_file(final, m)
    timestamp = final.stat().st_mtime_ns
    final.write_bytes(b"XXXXXXXX")
    os.utime(final, ns=(timestamp, timestamp))
    assert not rx._is_matching_completed_file(final, m)


@pytest.mark.parametrize("payload", [b"", b"a", b"abcde", b"abcdefgh"])
def test_malformed_chunk_never_changes_coverage(
    rx: SpaceSyncReceiver, peer: socket.socket, payload: bytes
) -> None:
    m = manifest()
    rx._prepare_transfer(peer, m, ADDR)
    rx._accept_data(peer, m.transfer_id, 0, payload)
    transfer = rx._transfers[m.transfer_id]
    assert transfer.tracker.received_count() == 0
    assert transfer.part_path.read_bytes() == bytes(8)


def test_duplicate_cannot_overwrite(rx: SpaceSyncReceiver, peer: socket.socket) -> None:
    m = manifest()
    rx._prepare_transfer(peer, m, ADDR)
    rx._accept_data(peer, m.transfer_id, 0, b"abcd")
    rx._accept_data(peer, m.transfer_id, 0, b"XXXX")
    rx._accept_data(peer, m.transfer_id, 1, b"efgh")
    assert (rx.config.output_dir / m.file_name).read_bytes() == b"abcdefgh"


def test_new_id_replays_buffered_data(rx: SpaceSyncReceiver, peer: socket.socket) -> None:
    old, new = manifest(), manifest()
    rx._prepare_transfer(peer, old, ADDR)
    rx._accept_data(peer, old.transfer_id, 0, b"abcd")
    rx._accept_data(peer, new.transfer_id, 1, b"efgh")
    rx._prepare_transfer(peer, new, ADDR)
    assert (rx.config.output_dir / new.file_name).read_bytes() == b"abcdefgh"
    assert new.transfer_id not in rx._pending_pre_metadata


@pytest.mark.parametrize("inactivity_timeout", [0, 30])
def test_pending_finalization_survives_restart(
    rx: SpaceSyncReceiver,
    peer: socket.socket,
    monkeypatch: pytest.MonkeyPatch,
    inactivity_timeout: int,
) -> None:
    m = manifest(b"data")
    rx._prepare_transfer(peer, m, ADDR)
    monkeypatch.setattr(rx, "_finish_safely", lambda *args: None)
    rx._accept_data(peer, m.transfer_id, 0, b"data")
    records = json.loads(rx._journal_path().read_text())["transfers"]
    assert records[0]["finalizing"]
    rx.config.transfer_inactivity_timeout_s = inactivity_timeout
    restored = SpaceSyncReceiver("127.0.0.1", 0, rx.config)
    try:
        restored._load_journal()
        transfer = restored._transfers[m.transfer_id]
        restored._maybe_finalize_stale_transfer(peer, transfer)
        assert transfer.final_path.read_bytes() == b"data"
        assert json.loads(restored._journal_path().read_text())["transfers"] == []
    finally:
        restored.stop()


@pytest.mark.parametrize("stage", ["hash", "publish", "journal"])
def test_finalization_io_failure_is_retryable(
    rx: SpaceSyncReceiver, peer: socket.socket, monkeypatch: pytest.MonkeyPatch, stage: str
) -> None:
    m = manifest(b"data")
    rx._prepare_transfer(peer, m, ADDR)
    failed = Mock(side_effect=OSError("simulated I/O failure"))
    with monkeypatch.context() as patch:
        if stage == "hash":
            patch.setattr(rx, "_stream_file_digest", failed)
        elif stage == "publish":
            patch.setattr(rx._storage, "replace", failed)
        else:
            original = rx._storage.write_journal

            def fail_after_queue(data: bytes) -> None:
                if not json.loads(data)["transfers"]:
                    raise OSError("simulated commit failure")
                original(data)

            patch.setattr(rx._storage, "write_journal", fail_after_queue)
        if stage == "publish":
            # Journal replacement still needs to work before publication begins.
            original_replace = ReceiverStorage.replace

            def fail_publish(source: str, destination: str, **kwargs: bool) -> None:
                if not kwargs.get("destination_internal"):
                    raise OSError("simulated rename failure")
                original_replace(rx._storage, source, destination, **kwargs)

            patch.setattr(rx._storage, "replace", fail_publish)
        rx._accept_data(peer, m.transfer_id, 0, b"data")
    assert m.transfer_id in rx._transfers
    transfer = rx._transfers[m.transfer_id]
    assert transfer.part_path.exists()
    rx._queue_finalization(peer, transfer, [])
    assert transfer.final_path.read_bytes() == b"data"
    assert m.transfer_id not in rx._transfers


def test_administrative_clear_invalidates_queued_publication(
    rx: SpaceSyncReceiver, peer: socket.socket, monkeypatch: pytest.MonkeyPatch
) -> None:
    m = manifest(b"data")
    rx._prepare_transfer(peer, m, ADDR)
    transfer = rx._transfers[m.transfer_id]
    with monkeypatch.context() as patch:
        patch.setattr(rx, "_finish_safely", lambda *args: None)
        rx._accept_data(peer, m.transfer_id, 0, b"data")
    write_clear_request(rx.config.output_dir)
    rx._maybe_handle_clear_request()
    rx._finish_safely(peer, transfer, [])
    assert not transfer.final_path.exists()
    assert not rx._transfers


def test_repair_range_is_lazy_and_clamped() -> None:
    assert list(iter_range_chunks([(0, 2**32 - 1)], 2)) == [0, 1]


def test_empty_feedback_transfer_does_not_claim_delivery(
    tmp_path: Path, peer: socket.socket
) -> None:
    source = tmp_path / "empty"
    source.touch()
    sender = SpaceSyncSender(
        SenderConfig(
            transfer_silence_timeout_s=0.1,
            enable_feedback=True,
            auto_feedback_discovery=False,
            feedback_wait_s=0.02,
            max_feedback_idle_timeouts=1,
        )
    )
    result = sender.send_file(source, "127.0.0.1", peer.getsockname()[1])
    assert not result.completed
    assert result.outcome == "incomplete"


def test_port_conflict_and_single_writer_fail_startup(tmp_path: Path, peer: socket.socket) -> None:
    rx = SpaceSyncReceiver("127.0.0.1", peer.getsockname()[1], ReceiverConfig(tmp_path / "rx"))
    with pytest.raises(OSError):
        rx.start()
    assert rx._root_lock is None
    first = SpaceSyncReceiver("127.0.0.1", 0, rx.config)
    second = SpaceSyncReceiver("127.0.0.1", 0, rx.config)
    first.start()
    try:
        with pytest.raises(OSError):
            second.start()
    finally:
        first.stop()
    second.start()
    second.stop()


def test_receiver_bounds_and_retention(rx: SpaceSyncReceiver, peer: socket.socket) -> None:
    rx.config.max_active_transfers = 1
    one, two = manifest(), manifest(name="second")
    rx._prepare_transfer(peer, one, ADDR)
    rx._prepare_transfer(peer, two, ADDR)
    assert list(rx._transfers) == [one.transfer_id]
    rx._transfers[one.transfer_id].last_activity_wall_s = time.time() - 90000
    rx._expire_incomplete_locked()
    assert not rx._transfers
    rx.config.max_file_size_bytes = 4
    rx._prepare_transfer(peer, two, ADDR)
    assert not rx._transfers


def test_malformed_status_and_query_are_ignored(rx: SpaceSyncReceiver, peer: socket.socket) -> None:
    rx._handle_frame(peer, FrameType.REQUEST, b"\x00" * 7, ADDR)  # shorter than a request
    assert rx.rejected_packets == 1
    peer.setblocking(False)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as tx:
        tx.sendto(encode_frame(FrameType.STATUS, b""), peer.getsockname())
    result = SpaceSyncSender()._drain_repair_requests(
        rx_sock=peer,
        tx_sock=peer,
        manifest=manifest(),
        total_chunks=2,
        chunk_reader=lambda i: b"abcd",
        destination=ADDR,
        paced_start_s=time.monotonic(),
        paced_data_bytes=0,
        max_rounds=1,
        max_chunks=4,
    )
    assert not result[3]


def test_legacy_journal_migrates_without_losing_coverage(
    rx: SpaceSyncReceiver, peer: socket.socket
) -> None:
    m = manifest()
    rx._prepare_transfer(peer, m, ADDR)
    rx._accept_data(peer, m.transfer_id, 0, b"abcd")
    rx.stop()
    records = json.loads(rx._journal_path().read_text())
    part = rx._transfers[m.transfer_id].part_path
    legacy_part = rx.config.output_dir / part.name
    part.replace(legacy_part)
    records["transfers"][0]["part_path"] = part.name
    (rx.config.output_dir / ".ssync-journal.json").write_text(json.dumps(records))
    rx._journal_path().unlink()
    restored = SpaceSyncReceiver("127.0.0.1", 0, rx.config)
    try:
        restored._load_journal()
        assert restored._transfers[m.transfer_id].tracker.received_count() == 1
        restored._accept_data(peer, m.transfer_id, 1, b"efgh")
        assert (
            hashlib.sha256((rx.config.output_dir / m.file_name).read_bytes()).digest() == m.sha256
        )
    finally:
        restored.stop()


@pytest.mark.parametrize("state_name", ["COMPLETE", "HASH_MISMATCH"])
def test_early_terminal_status_stops_forward_data(tmp_path: Path, state_name: str) -> None:
    import threading

    from ssync.space_sync.frames import TransferStatus, decode_manifest, encode_status
    from ssync.space_sync.types import StatusKind, TransferState

    source = tmp_path / "source"
    source.write_bytes(b"abcdefgh" * 128)
    state = TransferState[state_name]
    received: list[bytes] = []
    stop = threading.Event()
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        sock.settimeout(0.05)

        def respond() -> None:
            while not stop.is_set():
                try:
                    raw, addr = sock.recvfrom(65535)
                except TimeoutError:
                    continue
                frame = decode_frame(raw)
                if frame.frame_type == FrameType.METADATA:
                    m = decode_manifest(frame.payload)
                    port = int.from_bytes(m.metadata[int(MetadataType.REPLY_PORT)], "big")
                    sock.sendto(encode_frame(FrameType.STATUS, b"bad"), (addr[0], port))
                    sock.sendto(
                        encode_status(
                            TransferStatus(m.transfer_id, StatusKind.TRANSFER, state, [])
                        ),
                        (addr[0], port),
                    )
                elif frame.frame_type == FrameType.DATA:
                    received.append(frame.payload)

        thread = threading.Thread(target=respond)
        thread.start()
        try:
            sender = SpaceSyncSender(
                SenderConfig(
                    chunk_size=8,
                    enable_feedback=True,
                    auto_feedback_discovery=False,
                    inter_packet_delay_s=0.003,
                    manifest_repeats=1,
                    beacon_interval_s=0,
                )
            )
            result = sender.send_file(source, "127.0.0.1", sock.getsockname()[1])
        finally:
            stop.set()
            thread.join()
    assert len(received) < 128
    assert result.completed == (state == TransferState.COMPLETE)
    if state == TransferState.HASH_MISMATCH:
        assert result.outcome == "hash_mismatch"


def test_repair_budget_limits_empty_source_reads() -> None:
    sender = SpaceSyncSender(SenderConfig(repair_worker_max_chunks_per_burst=3))
    reader = Mock(return_value=b"")
    sender._send_requested_repairs(
        sock=Mock(),
        manifest=manifest(),
        total_chunks=10**9,
        chunk_reader=reader,
        destination=ADDR,
        missing_ranges=[(0, 10**9)],
        paced_start_s=time.monotonic(),
        paced_data_bytes=0,
    )
    assert reader.call_count == 3


def test_repair_rate_wait_can_be_stopped() -> None:
    import threading

    sender = SpaceSyncSender(SenderConfig(max_data_rate_bps=1))
    event = threading.Event()
    worker = threading.Thread(
        target=lambda: sender._pace_data(
            ADDR,
            100,
            stop_event=event,
        )
    )
    worker.start()
    event.set()
    worker.join(timeout=1)
    assert not worker.is_alive()


@pytest.mark.parametrize("refuse", [False, True])
def test_destination_placement_precedes_every_completion(
    rx: SpaceSyncReceiver,
    peer: socket.socket,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    refuse: bool,
) -> None:
    from concurrent.futures import ThreadPoolExecutor
    from threading import Event

    from ssync.space_sync.frames import decode_status
    from ssync.space_sync.types import ResultCode, TransferState

    target = tmp_path / "placed"
    m = manifest(b"data")
    m.metadata[int(MetadataType.DESTINATION)] = os.fsencode(target)
    entered, release = Event(), Event()
    feedback, terminal = Mock(), Mock()
    monkeypatch.setattr(rx, "_sendto_best_effort", feedback)
    monkeypatch.setattr(rx, "_publish_transfer_terminal_event", terminal)
    rx.config.enable_feedback = True

    def place(_manifest: TransferManifest, holding: Path) -> None:
        entered.set()
        if not release.wait(5) or refuse:
            raise OSError("placement refused")
        holding.replace(target)

    rx.placed = place
    rx._prepare_transfer(peer, m, ADDR)
    with ThreadPoolExecutor(1) as worker:
        delivery = worker.submit(rx._accept_data, peer, m.transfer_id, 0, b"data")
        try:
            assert entered.wait(3)
            feedback.reset_mock()
            rx._prepare_transfer(peer, m, ADDR)  # retransmitted EOF
            assert not target.exists() and not rx.completed_transfers
            terminal.assert_not_called()
            assert all(
                decode_status(decode_frame(c.args[1]).payload).state != TransferState.COMPLETE
                for c in feedback.call_args_list
            )
            assert json.loads(rx._journal_path().read_text())["transfers"][0]["finalizing"]
        finally:
            release.set()
        delivery.result()
    assert rx.completed_transfers[0].completed is (not refuse)
    assert terminal.call_args.kwargs["state"] == ("REFUSED" if refuse else "COMPLETE")
    assert target.exists() is (not refuse)
    for retry in (False, True):
        if retry:
            rx._prepare_transfer(peer, m, ADDR)
        answer = decode_status(decode_frame(feedback.call_args.args[1]).payload)
        if refuse:
            assert answer.result == ResultCode.NOT_PERMITTED
        else:
            assert answer.state == TransferState.COMPLETE


def test_checksum_free_versions_never_share_chunks(
    rx: SpaceSyncReceiver, peer: socket.socket
) -> None:
    from ssync.space_sync.types import ChecksumType

    old, new = manifest(b"old-OLD!"), manifest(b"new-NEW!")
    for stamp, offer in enumerate((old, new), start=1):
        offer.sha256 = b""
        offer.checksum_type = ChecksumType.NONE
        offer.metadata[int(MetadataType.SOURCE_MTIME_NS)] = stamp.to_bytes(8)
    rx._prepare_transfer(peer, old, ADDR)
    rx._accept_data(peer, old.transfer_id, 0, b"old-")
    rx._prepare_transfer(peer, new, ADDR)
    rx._accept_data(peer, new.transfer_id, 1, b"NEW!")
    output = rx.config.output_dir / new.file_name
    assert not output.exists()
    rx._accept_data(peer, new.transfer_id, 0, b"new-")
    assert output.read_bytes() == b"new-NEW!"


@pytest.mark.parametrize("expire", [False, True])
def test_abandoned_digest_releases_complete_bitmap(
    rx: SpaceSyncReceiver, peer: socket.socket, expire: bool
) -> None:
    first, second = manifest(b"aaaa"), manifest(b"bbbbcccc")
    first.sha256 = b""
    for stamp, offer in enumerate((first, second), start=1):
        offer.metadata[int(MetadataType.SOURCE_MTIME_NS)] = stamp.to_bytes(8)
    rx._prepare_transfer(peer, first, ADDR)
    rx._accept_data(peer, first.transfer_id, 0, b"aaaa")
    assert not rx.completed_transfers
    if expire:
        with rx._lock:
            rx._transfers[first.transfer_id].last_activity_wall_s -= (
                rx.config.incomplete_retention_s + 1
            )
            rx._expire_incomplete_locked()
        assert first.transfer_id not in rx._transfers
    rx._prepare_transfer(peer, second, ADDR)
    rx._accept_data(peer, second.transfer_id, 0, b"bbbb")
    rx._accept_data(peer, second.transfer_id, 1, b"cccc")
    assert (rx.config.output_dir / second.file_name).read_bytes() == b"bbbbcccc"


def test_existing_crc_file_completes_without_data(
    rx: SpaceSyncReceiver, peer: socket.socket
) -> None:
    import zlib

    from ssync.space_sync.types import ChecksumType

    raw = b"same file bytes"
    offer = manifest(raw)
    offer.sha256 = zlib.crc32(raw).to_bytes(4)
    offer.checksum_type = ChecksumType.CRC32
    (rx.config.output_dir / offer.file_name).write_bytes(raw)
    rx.start()
    rx._prepare_transfer(peer, offer, ADDR)
    deadline = time.monotonic() + 3
    while not rx.completed_transfers and time.monotonic() < deadline:
        time.sleep(0.01)
    assert [entry.completed for entry in rx.completed_transfers] == [True]


def test_receipt_uses_verified_inode_when_inbox_is_replaced_during_placement(
    rx: SpaceSyncReceiver, peer: socket.socket
) -> None:
    from ssync.space_sync.storage import file_identity

    token = bytes(range(16))
    incoming = manifest(b"good")
    incoming.metadata[int(MetadataType.IN_REPLY_TO)] = token
    target = rx.config.output_dir / incoming.file_name
    replacement = target.with_name("replacement")
    replacement.write_bytes(b"evil")
    watch = rx.watch_arrival(incoming.file_name, token)

    def replace_after_publication(_manifest: TransferManifest, published: Path) -> None:
        assert published.read_bytes() == b"good"
        replacement.replace(published)

    rx.placed = replace_after_publication
    rx._prepare_transfer(peer, incoming, ADDR)
    rx._accept_data(peer, incoming.transfer_id, 0, b"good")
    assert watch.verified and target.read_bytes() == b"evil"
    assert watch.identity != file_identity(target.stat())


def test_missing_digest_does_not_reuse_equal_timestamp_chunks(
    rx: SpaceSyncReceiver, peer: socket.socket
) -> None:
    from dataclasses import replace

    old, new = manifest(b"old-OLD!"), manifest(b"new-NEW!")
    for offer in (old, new):
        offer.metadata[int(MetadataType.SOURCE_MTIME_NS)] = (12345).to_bytes(8)
    rx._prepare_transfer(peer, replace(old, sha256=b""), ADDR)
    for index, data in enumerate((b"old-", b"OLD!")):
        rx._accept_data(peer, old.transfer_id, index, data)
    rx._prepare_transfer(peer, replace(new, sha256=b""), ADDR)
    assert rx._transfers[new.transfer_id].tracker.received_count() == 0
    for index, data in enumerate((b"new-", b"NEW!")):
        rx._accept_data(peer, new.transfer_id, index, data)
    rx._prepare_transfer(peer, new, ADDR)
    rx._queue_finalization(peer, rx._transfers[new.transfer_id], [])
    assert (rx.config.output_dir / new.file_name).read_bytes() == b"new-NEW!"


def test_join_receipt_outlives_unrelated_terminal_history(
    rx: SpaceSyncReceiver, peer: socket.socket, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync.storage import file_identity

    monkeypatch.setattr("ssync.space_sync.receiver._TERMINAL_TRANSFER_LIMIT", 1)
    first, other = manifest(b"join"), manifest(b"misc", "other.bin")
    watch = rx.watch_arrival(first.file_name, bytes(range(16)))
    for item, data in ((first, b"join"), (other, b"misc")):
        rx._prepare_transfer(peer, item, ADDR)
        rx._accept_data(peer, item.transfer_id, 0, data)
    assert first.transfer_id not in rx._completed
    assert watch.verified is None
    rx.bind_arrival(first.file_name, first.transfer_id, watch)
    assert watch.verified and watch.size == 4
    assert watch.identity == file_identity((rx.config.output_dir / first.file_name).stat())


def test_checksum_free_fetch_retains_local_digest_before_publication(
    rx: SpaceSyncReceiver, peer: socket.socket
) -> None:
    from ssync.space_sync.types import ChecksumType

    incoming = manifest(b"data")
    incoming.checksum_type = ChecksumType.NONE
    incoming.sha256 = b""
    token = bytes(range(16))
    incoming.metadata[int(MetadataType.IN_REPLY_TO)] = token
    watch = rx.watch_arrival(incoming.file_name, token)
    rx._prepare_transfer(peer, incoming, ADDR)
    rx._accept_data(peer, incoming.transfer_id, 0, b"data")
    assert watch.verified and watch.digest == (
        ChecksumType.SHA256,
        hashlib.sha256(b"data").digest(),
    )


@pytest.mark.parametrize("capacity", [1, 4])
def test_delayed_join_never_accepts_a_later_same_name_publication(
    rx: SpaceSyncReceiver, peer: socket.socket, monkeypatch: pytest.MonkeyPatch, capacity: int
) -> None:
    from ssync.space_sync.storage import check_file_version
    from ssync.space_sync.types import ResultCode

    monkeypatch.setattr("ssync.space_sync.receiver._TERMINAL_TRANSFER_LIMIT", 1)
    monkeypatch.setattr("ssync.space_sync.receiver._ARRIVAL_CANDIDATE_LIMIT", capacity)
    first, newer, elsewhere = manifest(b"have"), manifest(b"next"), manifest(b"else", "other")
    watch = rx.watch_arrival(first.file_name, bytes(range(16)))
    for item, payload in ((first, b"have"), (newer, b"next"), (elsewhere, b"else")):
        rx._prepare_transfer(peer, item, ADDR)
        rx._accept_data(peer, item.transfer_id, 0, payload)
    landed = rx.config.output_dir / first.file_name
    assert landed.read_bytes() == b"next"
    assert first.transfer_id not in rx._completed
    result = rx.bind_arrival(first.file_name, first.transfer_id, watch)
    if capacity == 1:
        assert result == ResultCode.SUPERSEDED
        assert watch.verified is None
    else:
        assert result is None and watch.verified and watch.identity is not None
        with pytest.raises(OSError, match="changed"):
            check_file_version(landed, watch.identity, watch.digest)
