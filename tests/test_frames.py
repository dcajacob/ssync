from ssync.space_sync.frames import (
    FILE_INFO_RESPONSE_FIXED_STRUCT,
    HEADER_STRUCT,
    TransferStatus,
    decode_beacon,
    decode_data_chunk,
    decode_file_info_response,
    decode_frame,
    decode_manifest,
    decode_metadata,
    decode_status,
    encode_beacon,
    encode_data_chunk,
    encode_file_info_response,
    encode_manifest,
    encode_metadata,
    encode_status,
)
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.types import FrameType, RemoteFileInfo, StatusKind, TransferState


def test_manifest_frame_round_trip() -> None:
    manifest = TransferManifest(
        transfer_id=b"\x01" * 16,
        file_name="payload.bin",
        file_size=4096,
        chunk_size=1024,
        total_chunks=4,
        sha256=b"\x02" * 32,
        metadata={1: b"leo-pass", 2: b"note"},
    )
    raw = encode_manifest(manifest)
    parsed = decode_frame(raw)
    assert parsed.frame_type == FrameType.METADATA
    decoded = decode_manifest(parsed.payload)
    assert decoded == manifest


def test_metadata_alias_round_trip() -> None:
    manifest = TransferManifest(
        transfer_id=b"\x11" * 16,
        file_name="payload.bin",
        file_size=1024,
        chunk_size=256,
        total_chunks=4,
        sha256=b"\x22" * 32,
        metadata={1: b"meta"},
    )
    raw = encode_metadata(manifest)
    parsed = decode_frame(raw)
    assert parsed.frame_type == FrameType.METADATA
    decoded = decode_metadata(parsed.payload)
    assert decoded == manifest


def test_data_frame_round_trip() -> None:
    raw = encode_data_chunk(transfer_id=b"\xaa" * 16, chunk_index=3, chunk_payload=b"hello")
    parsed = decode_frame(raw)
    decoded = decode_data_chunk(parsed.payload)
    assert decoded.transfer_id == b"\xaa" * 16
    assert decoded.chunk_index == 3
    assert decoded.payload == b"hello"


def test_decode_unknown_frame_type() -> None:
    payload = b"abc"
    raw = HEADER_STRUCT.pack(b"SS", 2, 99, 0, 0, len(payload)) + payload
    parsed = decode_frame(raw)
    assert parsed.frame_type is None
    assert parsed.frame_type_raw == 99


def test_manifest_validation_rejects_inconsistent_total_chunks() -> None:
    manifest = TransferManifest(
        transfer_id=b"\x01" * 16,
        file_name="payload.bin",
        file_size=4096,
        chunk_size=1024,
        total_chunks=5,
        sha256=b"\x02" * 32,
        metadata={},
    )
    try:
        encode_manifest(manifest)
    except ValueError as exc:
        assert "total_chunks" in str(exc)
    else:
        raise AssertionError("expected manifest validation failure")


def test_file_info_response_payload_round_trip() -> None:
    response_payload = encode_file_info_response(
        RemoteFileInfo(
            path="nested/file.bin",
            exists=True,
            size=123,
            mtime_ns=456,
            sha256=b"\xaa" * 32,
        )
    )
    response = decode_file_info_response(response_payload)
    assert response.path == "nested/file.bin"
    assert response.exists is True
    assert response.size == 123
    assert response.mtime_ns == 456
    assert response.sha256 == b"\xaa" * 32


def test_unavailable_file_time_does_not_match_epoch_for_older_senders() -> None:
    raw = encode_file_info_response(RemoteFileInfo("old.bin", True, size=3, mtime_ns=-1))
    _, _, size, old_decoder_mtime, _, _ = FILE_INFO_RESPONSE_FIXED_STRUCT.unpack_from(raw)
    assert size == 3 and old_decoder_mtime != 0
    assert decode_file_info_response(raw).mtime_ns == 0


def test_status_transfer_round_trip() -> None:
    status_raw = encode_status(
        TransferStatus(
            transfer_id=b"\xbb" * 16,
            kind=StatusKind.TRANSFER,
            state=TransferState.INCOMPLETE,
            missing_ranges=[(2, 5), (8, 9)],
        )
    )
    status_decoded = decode_status(decode_frame(status_raw).payload)
    assert status_decoded.transfer_id == b"\xbb" * 16
    assert status_decoded.missing_ranges == [(2, 5), (8, 9)]


def test_status_file_info_response_round_trip() -> None:
    status_raw = encode_status(
        TransferStatus(
            transfer_id=b"\xcc" * 16,
            kind=StatusKind.FILE_INFO_RESPONSE,
            state=TransferState.COMPLETE,
            missing_ranges=[],
            file_info=RemoteFileInfo(
                path="nested/file.bin",
                exists=True,
                size=11,
                mtime_ns=22,
                sha256=b"\xab" * 32,
            ),
        )
    )
    status_decoded = decode_status(decode_frame(status_raw).payload)
    assert status_decoded.kind == StatusKind.FILE_INFO_RESPONSE
    assert status_decoded.transfer_id == b"\xcc" * 16  # the request token
    assert status_decoded.file_info is not None
    assert status_decoded.file_info.path == "nested/file.bin"


def test_beacon_round_trip() -> None:
    from ssync.space_sync.frames import NodeBeacon
    from ssync.space_sync.types import NodeCapability

    beacon = NodeBeacon(b"\xee" * 16, int(NodeCapability.SENDS | NodeCapability.RECEIVES), 1234, 3)
    parsed = decode_frame(encode_beacon(beacon))
    assert parsed.frame_type == FrameType.BEACON
    assert decode_beacon(parsed.payload) == beacon


def test_version_1_frames_are_rejected() -> None:
    import pytest

    raw = HEADER_STRUCT.pack(b"SS", 1, int(FrameType.DATA), 0, 0, 0)
    with pytest.raises(ValueError, match="version"):
        decode_frame(raw)


def test_manifest_carries_its_checksum_type_and_digest() -> None:
    import pytest

    from ssync.space_sync.frames import MANIFEST_FIXED_STRUCT
    from ssync.space_sync.types import ChecksumType

    manifest = TransferManifest(b"\x01" * 16, "a.bin", 10, 4, 3, b"\x07" * 32)
    raw = encode_manifest(manifest)
    payload = decode_frame(raw).payload
    fixed = MANIFEST_FIXED_STRUCT.unpack_from(payload)
    assert fixed[-2:] == (int(ChecksumType.SHA256), 32)
    assert decode_manifest(payload).checksum_type == ChecksumType.SHA256
    with pytest.raises(ValueError, match="digest size"):
        encode_manifest(TransferManifest(b"\x01" * 16, "a.bin", 10, 4, 3, b"\x07" * 4))
    # A digest size that does not match its type is rejected.
    crc = bytearray(payload)
    crc[MANIFEST_FIXED_STRUCT.size - 2 : MANIFEST_FIXED_STRUCT.size] = bytes([1, 32])
    with pytest.raises(ValueError, match="digest size"):
        decode_manifest(bytes(crc))


def test_request_frame_round_trip_keeps_unknown_operations() -> None:
    from ssync.space_sync.frames import Request, decode_request, encode_request
    from ssync.space_sync.types import RequestField, RequestFlag, RequestOp

    request = Request(
        b"\x05" * 16,
        int(RequestOp.GET),
        int(RequestFlag.NOW),
        {int(RequestField.PATH): b"logs/pass-42.bin"},
    )
    parsed = decode_frame(encode_request(request))
    assert parsed.frame_type == FrameType.REQUEST
    assert decode_request(parsed.payload) == request
    unknown = Request(b"\x06" * 16, 200)
    assert decode_request(decode_frame(encode_request(unknown)).payload).op == 200


def test_request_result_round_trip() -> None:
    from ssync.space_sync.frames import encode_request_result
    from ssync.space_sync.types import ResultCode

    parsed = decode_frame(encode_request_result(b"\x09" * 16, ResultCode.NOT_SUPPORTED))
    status = decode_status(parsed.payload)
    assert status.kind == StatusKind.REQUEST_RESULT
    assert status.transfer_id == b"\x09" * 16
    assert status.result == ResultCode.NOT_SUPPORTED


def test_fetch_binding_round_trip_and_malformed_tail() -> None:
    import pytest

    token, transfer_id = bytes(range(16)), bytes(reversed(range(16)))
    status = TransferStatus(
        token,
        StatusKind.FETCH_BINDING,
        TransferState.INCOMPLETE,
        [],
        related_transfer_id=transfer_id,
    )
    payload = decode_frame(encode_status(status)).payload
    assert decode_status(payload) == status
    for invalid in (payload[:-1], payload + b"x", payload[:17] + b"\x01" + payload[18:]):
        with pytest.raises(ValueError):
            decode_status(invalid)
