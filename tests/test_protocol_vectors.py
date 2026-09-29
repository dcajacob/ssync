"""Independent fixed vectors: expected bytes do not come from the encoder."""

from __future__ import annotations

import pytest

from ssync.space_sync.frames import (
    TransferStatus,
    decode_beacon,
    decode_data_chunk,
    decode_frame,
    decode_manifest,
    decode_status,
    encode_beacon,
    encode_data_chunk,
    encode_manifest,
    encode_status,
)
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.types import BeaconRole, FrameType, StatusKind, TransferState

TID = bytes.fromhex("000102030405060708090a0b0c0d0e0f")
SHA = bytes.fromhex("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
METADATA = bytes.fromhex(
    "53530101000000000045"
    "000102030405060708090a0b0c0d0e0f"
    "00000000000000030000000300000001"
    "ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad"
    "0001610000"
)
DATA = bytes.fromhex("53530102000000000019000102030405060708090a0b0c0d0e0f000000000003616263")
COMPLETE = bytes.fromhex("53530104000000000014000102030405060708090a0b0c0d0e0f00010000")
BEACON = bytes.fromhex("5353010a00000000001502000102030405060708090a0b0c0d0e0f000003e8")


def test_fixed_wire_vectors() -> None:
    m = TransferManifest(TID, "a", 3, 3, 1, SHA)
    assert encode_manifest(m) == METADATA
    assert decode_manifest(decode_frame(METADATA).payload) == m
    assert encode_data_chunk(TID, 0, b"abc") == DATA
    assert decode_data_chunk(decode_frame(DATA).payload).payload == b"abc"
    status = TransferStatus(TID, StatusKind.TRANSFER, TransferState.COMPLETE, [])
    assert encode_status(status) == COMPLETE
    assert decode_status(decode_frame(COMPLETE).payload) == status
    assert encode_beacon(BeaconRole.RECEIVER, TID, 1000) == BEACON
    assert decode_beacon(decode_frame(BEACON).payload) == (BeaconRole.RECEIVER, TID, 1000)
    assert decode_frame(DATA).frame_type == FrameType.DATA


@pytest.mark.parametrize("raw", [DATA[:-1], b"SS", b"XX" + DATA[2:], DATA[:2] + b"\x02" + DATA[3:]])
def test_fixed_malformed_vectors(raw: bytes) -> None:
    with pytest.raises(ValueError):
        decode_frame(raw)
