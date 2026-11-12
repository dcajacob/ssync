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
    config.write_text('[send]\nchecksum_type = "crc32"\n')
    assert load_cli_config_defaults("send")["checksum_type"] == "crc32"
    config.write_text('[send]\nchecksum_type = "md5"\n')
    with pytest.raises(ValueError, match="checksum_type"):
        load_cli_config_defaults("send")
