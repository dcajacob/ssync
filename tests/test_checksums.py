from __future__ import annotations

import hashlib
import os
import zlib
from pathlib import Path

import pytest

from ssync.space_sync.checksums import checksum_type_named, file_digest
from ssync.space_sync.config_file import load_cli_config_defaults
from ssync.space_sync.frames import decode_frame, decode_manifest, encode_manifest
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.types import ChecksumType, ReceiverConfig, SenderConfig


def test_digests_match_their_algorithms(tmp_path: Path) -> None:
    data = os.urandom(3_000_000)
    path = tmp_path / "f.bin"
    path.write_bytes(data)
    assert file_digest(path, ChecksumType.SHA256) == hashlib.sha256(data).digest()
    assert file_digest(path, ChecksumType.CRC32) == zlib.crc32(data).to_bytes(4, "big")
    assert file_digest(path, ChecksumType.NONE) == b""
    assert checksum_type_named("CRC32") == ChecksumType.CRC32
    with pytest.raises(ValueError, match="sha256, crc32, none"):
        checksum_type_named("md5")


@pytest.mark.parametrize("kind", [ChecksumType.NONE, ChecksumType.CRC32, ChecksumType.SHA256])
def test_manifest_round_trips_every_checksum_type(kind: ChecksumType) -> None:
    digest = {ChecksumType.NONE: b"", ChecksumType.CRC32: b"\x01\x02\x03\x04"}.get(
        kind, b"\x05" * 32
    )
    manifest = TransferManifest(b"\x01" * 16, "a.bin", 10, 4, 3, digest, checksum_type=kind)
    assert decode_manifest(decode_frame(encode_manifest(manifest)).payload) == manifest


@pytest.mark.parametrize("kind", [ChecksumType.NONE, ChecksumType.CRC32, ChecksumType.SHA256])
@pytest.mark.parametrize("streaming", [True, False])
def test_transfer_is_verified_with_the_chosen_checksum(
    tmp_path: Path, kind: ChecksumType, streaming: bool
) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(os.urandom(200_000))
    receiver = SpaceSyncReceiver(
        "127.0.0.1", 0, ReceiverConfig(tmp_path / "rx", enable_feedback=True)
    )
    receiver.start()
    try:
        sender = SpaceSyncSender(
            SenderConfig(
                chunk_size=1000,
                enable_feedback=True,
                auto_feedback_discovery=False,
                drop_every_nth_data=9,
                checksum_type=kind,
                streaming_repairs=streaming,
            )
        )
        result = sender.send_file(source, "127.0.0.1", receiver.bind_port)
        assert result.outcome == "verified_complete"
        assert (tmp_path / "rx" / "source.bin").read_bytes() == source.read_bytes()
    finally:
        receiver.stop()


def test_crc_mismatch_is_reported_as_hash_mismatch(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(os.urandom(20_000))
    receiver = SpaceSyncReceiver(
        "127.0.0.1", 0, ReceiverConfig(tmp_path / "rx", enable_feedback=True)
    )
    original = receiver._stream_file_digest
    receiver._stream_file_digest = lambda path, kind: b"\x00" * 4  # type: ignore[method-assign,assignment]
    receiver.start()
    try:
        sender = SpaceSyncSender(
            SenderConfig(
                chunk_size=1000,
                enable_feedback=True,
                auto_feedback_discovery=False,
                checksum_type=ChecksumType.CRC32,
            )
        )
        result = sender.send_file(source, "127.0.0.1", receiver.bind_port)
        assert result.outcome == "hash_mismatch"
        assert not (tmp_path / "rx" / "source.bin").exists()
    finally:
        receiver._stream_file_digest = original  # type: ignore[method-assign,assignment]
        receiver.stop()


def test_unchecked_file_is_never_taken_from_an_existing_copy(tmp_path: Path) -> None:
    """With no digest, an existing same-size file cannot stand in for the transfer."""
    root = tmp_path / "rx"
    root.mkdir()
    (root / "same.bin").write_bytes(b"x" * 100)
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(root))
    manifest = TransferManifest(
        b"\x01" * 16, "same.bin", 100, 10, 10, b"", checksum_type=ChecksumType.NONE
    )
    assert not receiver._is_matching_completed_file(root / "same.bin", manifest)
    receiver.stop()


def test_config_file_accepts_checksum_type(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    monkeypatch.chdir(tmp_path)
    config = tmp_path / ".ssync.toml"
    config.write_text('[node]\nchecksum_type = "crc32"\n')
    assert load_cli_config_defaults("node")["checksum_type"] == "crc32"
    config.write_text('[node]\nchecksum_type = "md5"\n')
    with pytest.raises(ValueError, match="checksum_type"):
        load_cli_config_defaults("node")


def test_session_hashes_while_sending_and_sends_the_digest_at_eof(tmp_path: Path) -> None:
    import socket

    from ssync.space_sync.types import FrameType

    data = os.urandom(50_000)
    source = tmp_path / "source.bin"
    source.write_bytes(data)
    sender = SpaceSyncSender(SenderConfig(chunk_size=1000, auto_feedback_discovery=False))
    digests: list[bytes] = []
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sink:
        sink.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
        sink.bind(("127.0.0.1", 0))
        sink.settimeout(0.5)
        with sender.open_session("127.0.0.1", sink.getsockname()[1]) as session:
            handle = session.submit(source)
            assert handle.manifest.sha256 == b"" and handle.hasher is not None
            assert handle.wait(5).outcome == "sent_unconfirmed"
            while True:
                try:
                    frame = decode_frame(sink.recv(65535))
                except TimeoutError:
                    break
                if frame.frame_type == FrameType.METADATA:
                    digests.append(decode_manifest(frame.payload).sha256)
    assert digests[0] == b""  # the first byte left before any hashing
    assert digests[-1] == hashlib.sha256(data).digest()


def test_revisit_and_precomputed_digest_skip_streaming_hash(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(b"z" * 5000)
    known = hashlib.sha256(b"z" * 5000).digest()
    sender = SpaceSyncSender(SenderConfig(chunk_size=1000, auto_feedback_discovery=False))
    with sender.open_session("127.0.0.1", 9) as session:
        given = session.submit(source, local_sha256_override=known, remote_name="a")
        revisit = session.submit(source, send_initial_data=False, remote_name="b")
        for handle in (given, revisit):
            assert handle.hasher is None and handle.manifest.sha256 == known
            session.cancel_transfer(handle)


def pending_manifest(data: bytes, mtime: int | None = 7) -> TransferManifest:
    from ssync.space_sync.types import MetadataType

    metadata = (
        {} if mtime is None else {int(MetadataType.SOURCE_MTIME_NS): mtime.to_bytes(8, "big")}
    )
    return TransferManifest(
        os.urandom(16), "late.bin", len(data), 10, -(-len(data) // 10), b"", metadata
    )


@pytest.mark.parametrize("right", [True, False])
def test_receiver_waits_for_a_late_digest_before_publishing(tmp_path: Path, right: bool) -> None:
    import socket
    import time

    data = os.urandom(95)
    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path / "rx"))
    receiver.start()
    peer = ("127.0.0.1", 40000)
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            manifest = pending_manifest(data)
            receiver._prepare_transfer(sock, manifest, peer)
            for index in range(manifest.total_chunks):
                chunk = data[index * 10 : index * 10 + 10]
                receiver._accept_data(sock, manifest.transfer_id, index, chunk, peer)
            time.sleep(0.3)
            assert not (tmp_path / "rx" / "late.bin").exists()  # all chunks, no digest yet
            final = TransferManifest(
                manifest.transfer_id,
                manifest.file_name,
                manifest.file_size,
                manifest.chunk_size,
                manifest.total_chunks,
                hashlib.sha256(data if right else b"other").digest(),
                dict(manifest.metadata),
            )
            receiver._prepare_transfer(sock, final, peer)
            deadline = time.monotonic() + 5
            while not receiver.completed_transfers and time.monotonic() < deadline:
                time.sleep(0.02)
        [info] = receiver.completed_transfers
        assert info.completed is right and info.hash_mismatch is not right
        assert (tmp_path / "rx" / "late.bin").exists() is right
    finally:
        receiver.stop()


def test_pending_digest_resumes_only_the_same_transfer_id(tmp_path: Path) -> None:
    import socket
    from dataclasses import replace

    receiver = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path / "rx"))
    peer = ("127.0.0.1", 40000)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock, receiver._lock:
        first = pending_manifest(b"a" * 50, mtime=7)
        receiver._prepare_transfer(sock, first, peer)
        assert receiver._find_transfer_by_manifest_locked(replace(first)) is not None
        same_timestamp = pending_manifest(b"a" * 50, mtime=7)
        assert receiver._find_transfer_by_manifest_locked(same_timestamp) is None
        other_version = pending_manifest(b"b" * 50, mtime=8)
        assert receiver._find_transfer_by_manifest_locked(other_version) is None
        unknown = pending_manifest(b"c" * 50, mtime=None)
        assert receiver._find_transfer_by_manifest_locked(unknown) is None
    receiver.stop()


def test_tracker_discard_range_reopens_chunks() -> None:
    from ssync.space_sync.ranges import ChunkTracker

    tracker = ChunkTracker(10)
    for index in range(10):
        tracker.add(index)
    assert tracker.discard_range(4, 8) == 4
    assert tracker.missing_ranges() == [(4, 8)] and tracker.received_count() == 6
    assert tracker.discard_range(6, 20) == 2  # only what was still held
    assert tracker.missing_ranges() == [(4, 10)] and tracker.received_count() == 4


def corrupting_receiver(tmp_path: Path, bad_chunk: int) -> tuple[SpaceSyncReceiver, list[int]]:
    """A receiver that stores the first copy of one chunk with a flipped byte."""
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(tmp_path / "rx", enable_feedback=True, periodic_repair_request_s=0.05),
    )
    original = receiver._accept_data
    corrupted: list[int] = []

    def accept(sock, transfer_id, index, payload, source_addr=None):  # type: ignore[no-untyped-def]
        if index == bad_chunk and not corrupted:
            corrupted.append(index)
            payload = bytes([payload[0] ^ 0xFF]) + payload[1:]
        return original(sock, transfer_id, index, payload, source_addr)

    receiver._accept_data = accept  # type: ignore[method-assign]
    return receiver, corrupted


@pytest.mark.parametrize("kind", [ChecksumType.SHA256, ChecksumType.CRC32])
def test_corrupted_block_is_resent_alone(tmp_path: Path, kind: ChecksumType) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(os.urandom(20_000))  # 20 chunks, 5 blocks of 4
    receiver, corrupted = corrupting_receiver(tmp_path, bad_chunk=9)
    receiver.start()
    try:
        sender = SpaceSyncSender(
            SenderConfig(
                chunk_size=1000,
                enable_feedback=True,
                auto_feedback_discovery=False,
                block_digest_bytes=4000,
                checksum_type=kind,
                feedback_wait_s=0.3,
            )
        )
        with sender.open_session("127.0.0.1", receiver.bind_port) as session:
            result = session.submit(source).wait(15)
        assert corrupted == [9]
        assert result.outcome == "verified_complete"
        assert result.repaired_chunks == 4  # block 2 only: chunks 8-11
        assert (tmp_path / "rx" / "source.bin").read_bytes() == source.read_bytes()
    finally:
        receiver.stop()


def test_corruption_without_block_crcs_is_a_hash_mismatch(tmp_path: Path) -> None:
    source = tmp_path / "source.bin"
    source.write_bytes(os.urandom(20_000))
    receiver, corrupted = corrupting_receiver(tmp_path, bad_chunk=9)
    receiver.start()
    try:
        sender = SpaceSyncSender(
            SenderConfig(
                chunk_size=1000,
                enable_feedback=True,
                auto_feedback_discovery=False,
                block_digest_bytes=0,
            )
        )
        with sender.open_session("127.0.0.1", receiver.bind_port) as session:
            assert session.submit(source).wait(15).outcome == "hash_mismatch"
        assert corrupted == [9]
    finally:
        receiver.stop()


def test_block_crcs_span_several_metadata_pages(tmp_path: Path) -> None:
    import socket
    import zlib

    from ssync.space_sync.types import FrameType, MetadataType

    data = os.urandom(300 * 200)  # 200 chunks of 300 bytes, one block each
    source = tmp_path / "source.bin"
    source.write_bytes(data)
    sender = SpaceSyncSender(
        SenderConfig(chunk_size=300, auto_feedback_discovery=False, block_digest_bytes=300)
    )
    pages: dict[int, bytes] = {}
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sink:
        # Read only after the send: hold every datagram until then.
        sink.setsockopt(socket.SOL_SOCKET, socket.SO_RCVBUF, 4 * 1024 * 1024)
        sink.bind(("127.0.0.1", 0))
        sink.settimeout(0.5)
        with sender.open_session("127.0.0.1", sink.getsockname()[1]) as session:
            session.submit(source).wait(10)
            while True:
                try:
                    frame = decode_frame(sink.recv(65535))
                except TimeoutError:
                    break
                if frame.frame_type == FrameType.METADATA:
                    raw = encode_manifest(decode_manifest(frame.payload))
                    assert len(raw) <= 300 + 10 + 22  # no bigger than a DATA frame
                    page = decode_manifest(frame.payload).metadata.get(int(MetadataType.BLOCK_CRCS))
                    if page:
                        pages[int.from_bytes(page[:4], "big")] = page[4:]
    assert len(pages) > 1
    crcs = b"".join(pages[first] for first in sorted(pages))
    expected = b"".join(
        zlib.crc32(data[i : i + 300]).to_bytes(4, "big") for i in range(0, len(data), 300)
    )
    assert crcs == expected
