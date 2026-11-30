"""Independent fixed vectors: expected bytes do not come from the encoder."""

from __future__ import annotations

import pytest

from ssync.space_sync.fec import (
    FecScheme,
    FecSpec,
    decode_fec_metadata,
    encode_fec_metadata,
)
from ssync.space_sync.frames import (
    FecParity,
    NodeBeacon,
    Request,
    TransferStatus,
    decode_beacon,
    decode_data_chunk,
    decode_fec_parity,
    decode_frame,
    decode_manifest,
    decode_request,
    decode_status,
    encode_beacon,
    encode_data_chunk,
    encode_fec_parity,
    encode_manifest,
    encode_request,
    encode_request_result,
    encode_status,
)
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.types import (
    FrameType,
    MetadataType,
    RequestFlag,
    RequestOp,
    ResultCode,
    StatusKind,
    TransferState,
)

TID = bytes.fromhex("000102030405060708090a0b0c0d0e0f")
SHA = bytes.fromhex("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
# Version 2. METADATA: checksum type 2 (SHA-256) and digest size 32 precede the digest.
METADATA = bytes.fromhex(
    "53530201000000000047"
    "000102030405060708090a0b0c0d0e0f"
    "00000000000000030000000300000001"
    "0220"
    "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    "0001610000"
)
DATA = bytes.fromhex("53530202000000000019000102030405060708090a0b0c0d0e0f000000000003616263")
COMPLETE = bytes.fromhex("53530204000000000014000102030405060708090a0b0c0d0e0f00010000")
# BEACON: node ID, capabilities 0x0007 (receives, feedback, sends), peer age 1000 ms,
# sending 2 transfers.
BEACON = bytes.fromhex("5353020a000000000018000102030405060708090a0b0c0d0e0f0007000003e80002")
# REQUEST: token, op 3 (GET), flags 1 (NOW), 4 field bytes: tag 1 (PATH), length 1, "a".
REQUEST = bytes.fromhex("53530203000000000018000102030405060708090a0b0c0d0e0f0301000401000161")
# STATUS kind 2 (request result), result 3 (NOT_SUPPORTED), no body.
NOT_SUPPORTED = bytes.fromhex("53530204000000000014000102030405060708090a0b0c0d0e0f02030000")
# FEC: RS_GF256, block_start_chunk=32, block_k=16, parity_index=2, 3-byte payload 0xdeadbe.
FEC_RS = bytes.fromhex(
    "5353020500000000001c"
    "000102030405060708090a0b0c0d0e0f"
    "000000200110020003deadbe"
)
# FEC: XOR, block_start_chunk=0, block_k=8, parity_index=0, 3-byte payload "xyz".
FEC_XOR = bytes.fromhex(
    "5353020500000000001c"
    "000102030405060708090a0b0c0d0e0f"
    "00000000020800000378797a"
)
# METADATA carrying TLV tag 11 (FEC_SCHEME): RS_GF256, k=32, m=8, reserved=0.
METADATA_FEC = bytes.fromhex(
    "5353020100000000004e"
    "000102030405060708090a0b0c0d0e0f"
    "00000000000000030000000300000001"
    "0220"
    "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    "00016100070b000401200800"
)


def test_fixed_wire_vectors() -> None:
    m = TransferManifest(TID, "a", 3, 3, 1, SHA)
    assert encode_manifest(m) == METADATA
    assert decode_manifest(decode_frame(METADATA).payload) == m
    assert encode_data_chunk(TID, 0, b"abc") == DATA
    assert decode_data_chunk(decode_frame(DATA).payload).payload == b"abc"
    status = TransferStatus(TID, StatusKind.TRANSFER, TransferState.COMPLETE, [])
    assert encode_status(status) == COMPLETE
    assert decode_status(decode_frame(COMPLETE).payload) == status
    beacon = NodeBeacon(TID, 7, 1000, 2)
    assert encode_beacon(beacon) == BEACON
    assert decode_beacon(decode_frame(BEACON).payload) == beacon
    assert decode_frame(DATA).frame_type == FrameType.DATA
    request = Request(TID, int(RequestOp.GET), int(RequestFlag.NOW), {1: b"a"})
    assert encode_request(request) == REQUEST
    assert decode_request(decode_frame(REQUEST).payload) == request
    assert encode_request_result(TID, ResultCode.NOT_SUPPORTED) == NOT_SUPPORTED
    assert decode_status(decode_frame(NOT_SUPPORTED).payload).result == ResultCode.NOT_SUPPORTED

    fec_meta_raw = bytes.fromhex("01200800")
    fec_spec = FecSpec(FecScheme.RS_GF256, 32, 8)
    assert encode_fec_metadata(fec_spec) == fec_meta_raw
    assert decode_fec_metadata(fec_meta_raw) == fec_spec

    m_fec = TransferManifest(
        TID,
        "a",
        3,
        3,
        1,
        SHA,
        metadata={int(MetadataType.FEC_SCHEME): fec_meta_raw},
    )
    assert encode_manifest(m_fec) == METADATA_FEC
    assert decode_manifest(decode_frame(METADATA_FEC).payload) == m_fec

    assert encode_fec_parity(TID, 32, FecScheme.RS_GF256, 16, 2, b"\xde\xad\xbe") == FEC_RS
    parsed_fec_rs = decode_frame(FEC_RS)
    assert parsed_fec_rs.frame_type == FrameType.FEC
    assert decode_fec_parity(parsed_fec_rs.payload) == FecParity(
        TID, 32, FecScheme.RS_GF256, 16, 2, b"\xde\xad\xbe"
    )

    assert encode_fec_parity(TID, 0, FecScheme.XOR, 8, 0, b"xyz") == FEC_XOR
    parsed_fec_xor = decode_frame(FEC_XOR)
    assert parsed_fec_xor.frame_type == FrameType.FEC
    assert decode_fec_parity(parsed_fec_xor.payload) == FecParity(
        TID, 0, FecScheme.XOR, 8, 0, b"xyz"
    )


@pytest.mark.parametrize("raw", [DATA[:-1], b"SS", b"XX" + DATA[2:], DATA[:2] + b"\x01" + DATA[3:]])
def test_fixed_malformed_vectors(raw: bytes) -> None:
    with pytest.raises(ValueError):
        decode_frame(raw)


@pytest.mark.parametrize(
    "raw_payload",
    [
        FEC_RS[10:-1],
        FEC_RS[10:34],
        FEC_RS[10:30] + b"\x00" + FEC_RS[31:],
        FEC_RS[10:30] + b"\x09" + FEC_RS[31:],
        FEC_XOR[10:32] + b"\x01" + FEC_XOR[33:],
        FEC_RS[10:33] + b"\x00\x00",
    ],
)
def test_fixed_malformed_fec_vectors(raw_payload: bytes) -> None:
    with pytest.raises(ValueError):
        decode_fec_parity(raw_payload)


@pytest.mark.parametrize("raw_meta", [b"\x01\x20\x08", b"\x09\x10\x04\x00"])
def test_fixed_malformed_fec_metadata_vectors(raw_meta: bytes) -> None:
    with pytest.raises(ValueError):
        decode_fec_metadata(raw_meta)
