from __future__ import annotations

import struct
from dataclasses import field

from .compat import slotted_dataclass
from .fec import FecScheme
from .manifest import TransferManifest
from .ranges import decode_ranges, encode_ranges
from .types import (
    CHECKSUM_DIGEST_SIZES,
    MAX_FILE_NAME_BYTES,
    MAX_RANGES_PER_FRAME,
    MAX_TLV_TOTAL_SIZE,
    MAX_TLV_VALUE_SIZE,
    PROTOCOL_MAGIC,
    PROTOCOL_VERSION,
    SHA256_SIZE,
    TRANSFER_ID_SIZE,
    ChecksumType,
    FrameType,
    RemoteFileInfo,
    ResultCode,
    StatusKind,
    TransferState,
)

HEADER_STRUCT = struct.Struct("!2sBBBBI")
# transfer_id, file_size, chunk_size, total_chunks, checksum_type, digest_size;
# the digest follows, then the file name size, name, metadata size and TLVs.
MANIFEST_FIXED_STRUCT = struct.Struct(f"!{TRANSFER_ID_SIZE}sQIIBB")
METADATA_FIXED_STRUCT = MANIFEST_FIXED_STRUCT
DATA_FIXED_STRUCT = struct.Struct(f"!{TRANSFER_ID_SIZE}sIH")
FEC_FIXED_STRUCT = struct.Struct(f"!{TRANSFER_ID_SIZE}sIBBBH")
STATUS_FIXED_STRUCT = struct.Struct(f"!{TRANSFER_ID_SIZE}sBBH")
TLV_HEADER_STRUCT = struct.Struct("!BH")
REQUEST_FIXED_STRUCT = struct.Struct(f"!{TRANSFER_ID_SIZE}sBBH")
FILE_INFO_RESPONSE_FIXED_STRUCT = struct.Struct(f"!BBQQ{SHA256_SIZE}sH")
# Older senders compare the raw unsigned timestamp, so zero would match the epoch.
_UNAVAILABLE_FILE_MTIME_NS = 2**64 - 1
# node_id, capabilities, peer_age_ms, sending_transfers
BEACON_STRUCT = struct.Struct(f"!{TRANSFER_ID_SIZE}sHIH")
BEACON_PEER_AGE_NEVER: int = 0xFFFFFFFF
KNOWN_FRAME_TYPE_VALUES = {item.value for item in FrameType}


@slotted_dataclass
class ParsedFrame:
    frame_type: FrameType | None
    frame_type_raw: int
    flags: int
    payload: bytes


@slotted_dataclass
class DataChunk:
    transfer_id: bytes
    chunk_index: int
    payload: bytes


@slotted_dataclass
class FecParity:
    transfer_id: bytes
    block_start_chunk: int
    scheme: FecScheme
    block_k: int
    parity_index: int
    payload: bytes


@slotted_dataclass
class Request:
    """A peer's request. ``op`` stays an int so an unknown one can be refused."""

    token: bytes
    op: int
    flags: int = 0
    fields: dict[int, bytes] = field(default_factory=dict)


@slotted_dataclass(frozen=True)
class NodeBeacon:
    """Liveness and capabilities of a node, not tied to any one transfer."""

    node_id: bytes
    capabilities: int = 0
    # Milliseconds since this node last heard a beacon from the peer it is addressing.
    peer_age_ms: int = 0xFFFFFFFF
    # Files this node is currently sending.
    sending_transfers: int = 0


@slotted_dataclass
class TransferStatus:
    transfer_id: bytes
    kind: StatusKind
    state: TransferState
    missing_ranges: list[tuple[int, int]]
    file_info: RemoteFileInfo | None = None
    result: ResultCode | None = None
    related_transfer_id: bytes | None = None


def encode_frame(frame_type: FrameType, payload: bytes, flags: int = 0) -> bytes:
    header = HEADER_STRUCT.pack(
        PROTOCOL_MAGIC,
        PROTOCOL_VERSION,
        int(frame_type),
        flags,
        0,
        len(payload),
    )
    return header + payload


def decode_frame(raw: bytes) -> ParsedFrame:
    if len(raw) < HEADER_STRUCT.size:
        raise ValueError("Frame too short")
    magic, version, frame_type, flags, _reserved, payload_size = HEADER_STRUCT.unpack_from(raw, 0)
    if magic != PROTOCOL_MAGIC:
        raise ValueError("Invalid protocol magic")
    if version != PROTOCOL_VERSION:
        raise ValueError(f"Unsupported protocol version: {version}")
    payload = raw[HEADER_STRUCT.size :]
    if payload_size != len(payload):
        raise ValueError("Invalid payload size")
    parsed_type: FrameType | None = None
    if frame_type in KNOWN_FRAME_TYPE_VALUES:
        parsed_type = FrameType(frame_type)
    return ParsedFrame(
        frame_type=parsed_type,
        frame_type_raw=frame_type,
        flags=flags,
        payload=payload,
    )


def encode_tlvs(metadata: dict[int, bytes]) -> bytes:
    out = bytearray()
    for key, value in metadata.items():
        if len(value) > MAX_TLV_VALUE_SIZE:
            raise ValueError("TLV value too large")
        out.extend(TLV_HEADER_STRUCT.pack(key, len(value)))
        out.extend(value)
    if len(out) > MAX_TLV_TOTAL_SIZE:
        raise ValueError("TLV payload too large")
    return bytes(out)


def decode_tlvs(payload: bytes) -> dict[int, bytes]:
    cursor = 0
    tlvs: dict[int, bytes] = {}
    while cursor < len(payload):
        if len(payload) - cursor < TLV_HEADER_STRUCT.size:
            raise ValueError("Corrupt TLV payload")
        key, value_size = TLV_HEADER_STRUCT.unpack_from(payload, cursor)
        cursor += TLV_HEADER_STRUCT.size
        if len(payload) - cursor < value_size:
            raise ValueError("Corrupt TLV value length")
        tlvs[key] = payload[cursor : cursor + value_size]
        cursor += value_size
    return tlvs


def encode_manifest(manifest: TransferManifest) -> bytes:
    if manifest.chunk_size <= 0:
        raise ValueError("chunk_size must be positive")
    if manifest.file_size:
        expected_total_chunks = (
            manifest.file_size + manifest.chunk_size - 1
        ) // manifest.chunk_size
    else:
        expected_total_chunks = 0
    if manifest.total_chunks != expected_total_chunks:
        raise ValueError("manifest total_chunks does not match file_size/chunk_size")
    file_name_bytes = manifest.file_name.encode("utf-8")
    if not file_name_bytes:
        raise ValueError("file_name must not be empty")
    if len(file_name_bytes) > MAX_FILE_NAME_BYTES:
        raise ValueError("file_name too long")
    if len(manifest.transfer_id) != TRANSFER_ID_SIZE:
        raise ValueError("transfer_id must be 16 bytes")
    if len(manifest.sha256) not in {0, CHECKSUM_DIGEST_SIZES[ChecksumType(manifest.checksum_type)]}:
        raise ValueError("digest size does not match checksum type")
    tlv_bytes = encode_tlvs(manifest.metadata)
    fixed = MANIFEST_FIXED_STRUCT.pack(
        manifest.transfer_id,
        manifest.file_size,
        manifest.chunk_size,
        manifest.total_chunks,
        int(manifest.checksum_type),
        len(manifest.sha256),
    )
    tail = (
        manifest.sha256
        + struct.pack("!H", len(file_name_bytes))
        + file_name_bytes
        + struct.pack("!H", len(tlv_bytes))
        + tlv_bytes
    )
    return encode_frame(FrameType.METADATA, fixed + tail)


def decode_manifest(payload: bytes) -> TransferManifest:
    if len(payload) < MANIFEST_FIXED_STRUCT.size + 4:
        raise ValueError("Manifest payload too short")
    (
        transfer_id,
        file_size,
        chunk_size,
        total_chunks,
        raw_checksum_type,
        digest_size,
    ) = MANIFEST_FIXED_STRUCT.unpack_from(payload, 0)
    checksum_type = ChecksumType(raw_checksum_type)
    # Zero means the sender is still hashing; a later METADATA carries the digest.
    if digest_size not in {0, CHECKSUM_DIGEST_SIZES[checksum_type]}:
        raise ValueError("Manifest digest size does not match its checksum type")
    cursor = MANIFEST_FIXED_STRUCT.size
    if len(payload) - cursor < digest_size + 2:
        raise ValueError("Manifest missing digest or file name size")
    sha256 = payload[cursor : cursor + digest_size]
    cursor += digest_size
    file_name_size = struct.unpack_from("!H", payload, cursor)[0]
    cursor += 2
    if len(payload) - cursor < file_name_size + 2:
        raise ValueError("Manifest missing file name or metadata size")
    file_name = payload[cursor : cursor + file_name_size].decode("utf-8")
    if not file_name:
        raise ValueError("Manifest file name must not be empty")
    if file_name_size > MAX_FILE_NAME_BYTES:
        raise ValueError("Manifest file name too large")
    cursor += file_name_size
    tlv_size = struct.unpack_from("!H", payload, cursor)[0]
    cursor += 2
    if len(payload) - cursor != tlv_size:
        raise ValueError("Manifest metadata size mismatch")
    metadata = decode_tlvs(payload[cursor:])
    if chunk_size <= 0:
        raise ValueError("Manifest chunk_size must be positive")
    expected_total_chunks = ((file_size + chunk_size - 1) // chunk_size) if file_size else 0
    if total_chunks != expected_total_chunks:
        raise ValueError("Manifest total_chunks mismatch")
    return TransferManifest(
        transfer_id=transfer_id,
        file_name=file_name,
        file_size=file_size,
        chunk_size=chunk_size,
        total_chunks=total_chunks,
        sha256=sha256,
        metadata=metadata,
        checksum_type=checksum_type,
    )


def try_decode_manifest(payload: bytes) -> TransferManifest | None:
    try:
        return decode_manifest(payload)
    except (ValueError, UnicodeDecodeError):
        return None


def encode_metadata(metadata: TransferManifest) -> bytes:
    return encode_manifest(metadata)


def decode_metadata(payload: bytes) -> TransferManifest:
    return decode_manifest(payload)


def encode_data_chunk(transfer_id: bytes, chunk_index: int, chunk_payload: bytes) -> bytes:
    if len(transfer_id) != TRANSFER_ID_SIZE:
        raise ValueError("transfer_id must be 16 bytes")
    if len(chunk_payload) > 65535:
        raise ValueError("Chunk payload too large")
    fixed = DATA_FIXED_STRUCT.pack(transfer_id, chunk_index, len(chunk_payload))
    return encode_frame(FrameType.DATA, fixed + chunk_payload)


def decode_data_chunk(payload: bytes) -> DataChunk:
    if len(payload) < DATA_FIXED_STRUCT.size:
        raise ValueError("Data payload too short")
    transfer_id, chunk_index, payload_size = DATA_FIXED_STRUCT.unpack_from(payload, 0)
    chunk_payload = payload[DATA_FIXED_STRUCT.size :]
    if payload_size != len(chunk_payload):
        raise ValueError("Chunk payload size mismatch")
    return DataChunk(
        transfer_id=transfer_id,
        chunk_index=chunk_index,
        payload=chunk_payload,
    )


def encode_fec_parity(
    transfer_id: bytes,
    block_start_chunk: int,
    scheme: FecScheme,
    block_k: int,
    parity_index: int,
    parity_payload: bytes,
) -> bytes:
    if len(transfer_id) != TRANSFER_ID_SIZE:
        raise ValueError("transfer_id must be 16 bytes")
    if block_start_chunk < 0 or block_start_chunk > 0xFFFFFFFF:
        raise ValueError("block_start_chunk out of range")
    if scheme not in {FecScheme.RS_GF256, FecScheme.XOR}:
        raise ValueError(f"Unsupported FEC parity scheme: {scheme!r}")
    if not 1 <= block_k <= 255:
        raise ValueError("block_k must be between 1 and 255")
    if scheme == FecScheme.XOR and parity_index != 0:
        raise ValueError("XOR parity_index must be 0")
    if scheme == FecScheme.RS_GF256 and not 0 <= parity_index < 256 - block_k:
        raise ValueError(f"RS parity_index {parity_index} out of range for block_k={block_k}")
    if not 1 <= len(parity_payload) <= 65535:
        raise ValueError("FEC parity payload size out of range")
    fixed = FEC_FIXED_STRUCT.pack(
        transfer_id,
        block_start_chunk,
        int(scheme),
        block_k,
        parity_index,
        len(parity_payload),
    )
    return encode_frame(FrameType.FEC, fixed + parity_payload)


def decode_fec_parity(payload: bytes) -> FecParity:
    if len(payload) < FEC_FIXED_STRUCT.size:
        raise ValueError("FEC payload too short")
    (
        transfer_id,
        block_start_chunk,
        scheme_raw,
        block_k,
        parity_index,
        payload_size,
    ) = FEC_FIXED_STRUCT.unpack_from(payload, 0)
    try:
        scheme = FecScheme(scheme_raw)
    except ValueError:
        raise ValueError(f"Unknown FEC scheme: {scheme_raw}") from None
    if scheme not in {FecScheme.RS_GF256, FecScheme.XOR}:
        raise ValueError(f"Unsupported FEC scheme: {scheme_raw}")
    if block_k < 1:
        raise ValueError("FEC block_k must be positive")
    if scheme == FecScheme.XOR and parity_index != 0:
        raise ValueError("XOR parity_index must be 0")
    if scheme == FecScheme.RS_GF256 and parity_index >= 256 - block_k:
        raise ValueError("RS parity_index out of range")
    parity_payload = payload[FEC_FIXED_STRUCT.size :]
    if payload_size == 0 or payload_size != len(parity_payload):
        raise ValueError("FEC payload size mismatch")
    return FecParity(
        transfer_id=transfer_id,
        block_start_chunk=block_start_chunk,
        scheme=scheme,
        block_k=block_k,
        parity_index=parity_index,
        payload=parity_payload,
    )


def encode_status(status: TransferStatus) -> bytes:
    if len(status.transfer_id) != TRANSFER_ID_SIZE:
        raise ValueError("transfer_id must be 16 bytes")
    if status.kind == StatusKind.TRANSFER:
        if len(status.missing_ranges) > MAX_RANGES_PER_FRAME:
            raise ValueError("Too many ranges in STATUS")
        ranges_payload = encode_ranges(status.missing_ranges)
        tail = ranges_payload
    elif status.kind == StatusKind.FILE_INFO_RESPONSE:
        if status.file_info is None:
            raise ValueError("file_info required for FILE_INFO_RESPONSE status")
        # The STATUS ID is the request token; the body is the file info alone.
        tail = encode_file_info_response(status.file_info)
        ranges_payload = b""
    elif status.kind == StatusKind.FETCH_BINDING:
        if status.state != TransferState.INCOMPLETE or status.missing_ranges:
            raise ValueError("Fetch binding requires zero state and range count")
        if (
            status.related_transfer_id is None
            or len(status.related_transfer_id) != TRANSFER_ID_SIZE
        ):
            raise ValueError("Fetch binding requires a transfer ID")
        tail = status.related_transfer_id
        ranges_payload = b""
    elif status.kind == StatusKind.REQUEST_RESULT:
        if status.result is None:
            raise ValueError("result required for REQUEST_RESULT status")
        tail = ranges_payload = b""
    else:
        raise ValueError("Unknown STATUS kind")
    state_byte = int(status.state)
    if status.kind == StatusKind.REQUEST_RESULT and status.result is not None:
        state_byte = int(status.result)
    fixed = STATUS_FIXED_STRUCT.pack(
        status.transfer_id,
        int(status.kind),
        state_byte,
        len(ranges_payload) // 8,
    )
    return encode_frame(FrameType.STATUS, fixed + tail)


def decode_status(payload: bytes) -> TransferStatus:
    if len(payload) < STATUS_FIXED_STRUCT.size:
        raise ValueError("Status payload too short")
    transfer_id, raw_kind, raw_state, range_count = STATUS_FIXED_STRUCT.unpack_from(payload, 0)
    cursor = STATUS_FIXED_STRUCT.size
    kind = StatusKind(raw_kind)
    if range_count > MAX_RANGES_PER_FRAME:
        raise ValueError("STATUS range count too large")
    if kind == StatusKind.TRANSFER:
        ranges_payload = payload[cursor:]
        if len(ranges_payload) != range_count * 8:
            raise ValueError("Status range count mismatch")
        return TransferStatus(
            transfer_id=transfer_id,
            kind=kind,
            state=TransferState(raw_state),
            missing_ranges=decode_ranges(ranges_payload),
        )
    if kind == StatusKind.FETCH_BINDING:
        if range_count or raw_state or len(payload) != cursor + TRANSFER_ID_SIZE:
            raise ValueError("Malformed fetch binding")
        return TransferStatus(
            transfer_id, kind, TransferState.INCOMPLETE, [], related_transfer_id=payload[cursor:]
        )
    if kind == StatusKind.REQUEST_RESULT:
        if range_count or len(payload) != cursor:
            raise ValueError("Request result carries no body")
        return TransferStatus(
            transfer_id=transfer_id,
            kind=kind,
            state=TransferState.INCOMPLETE,
            missing_ranges=[],
            result=ResultCode(raw_state),
        )
    if range_count:
        raise ValueError("File info answer carries no ranges")
    return TransferStatus(
        transfer_id=transfer_id,
        kind=kind,
        state=TransferState(raw_state),
        missing_ranges=[],
        file_info=decode_file_info_response(payload[cursor:]),
    )


def try_decode_status(payload: bytes) -> TransferStatus | None:
    try:
        return decode_status(payload)
    except ValueError:
        return None


def encode_request(request: Request) -> bytes:
    if len(request.token) != TRANSFER_ID_SIZE:
        raise ValueError("Request token size mismatch")
    if not 0 <= request.op <= 0xFF or not 0 <= request.flags <= 0xFF:
        raise ValueError("Request op and flags must fit in one byte")
    tlv_bytes = encode_tlvs(request.fields)
    fixed = REQUEST_FIXED_STRUCT.pack(request.token, request.op, request.flags, len(tlv_bytes))
    return encode_frame(FrameType.REQUEST, fixed + tlv_bytes)


def decode_request(payload: bytes) -> Request:
    if len(payload) < REQUEST_FIXED_STRUCT.size:
        raise ValueError("Request payload too short")
    token, op, flags, tlv_size = REQUEST_FIXED_STRUCT.unpack_from(payload, 0)
    if len(payload) - REQUEST_FIXED_STRUCT.size != tlv_size:
        raise ValueError("Request field size mismatch")
    return Request(token, op, flags, decode_tlvs(payload[REQUEST_FIXED_STRUCT.size :]))


def encode_request_result(token: bytes, result: ResultCode) -> bytes:
    return encode_status(
        TransferStatus(
            transfer_id=token,
            kind=StatusKind.REQUEST_RESULT,
            state=TransferState.INCOMPLETE,
            missing_ranges=[],
            result=result,
        )
    )


def encode_beacon(beacon: NodeBeacon) -> bytes:
    if len(beacon.node_id) != TRANSFER_ID_SIZE:
        raise ValueError("Beacon node_id size mismatch")
    return encode_frame(
        FrameType.BEACON,
        BEACON_STRUCT.pack(
            beacon.node_id,
            beacon.capabilities & 0xFFFF,
            min(max(0, beacon.peer_age_ms), BEACON_PEER_AGE_NEVER),
            min(max(0, beacon.sending_transfers), 0xFFFF),
        ),
    )


def decode_beacon(payload: bytes) -> NodeBeacon:
    if len(payload) != BEACON_STRUCT.size:
        raise ValueError("Beacon payload size mismatch")
    return NodeBeacon(*BEACON_STRUCT.unpack(payload))


def peer_age_ms(last_heard_s: float, now_s: float) -> int:
    """Encode "time since last heard" for a beacon, saturating below NEVER."""
    if last_heard_s <= 0:
        return BEACON_PEER_AGE_NEVER
    return min(int((now_s - last_heard_s) * 1000), BEACON_PEER_AGE_NEVER - 1)


def encode_file_info_response(file_info: RemoteFileInfo) -> bytes:
    path_bytes = file_info.path.encode("utf-8")
    if not path_bytes:
        raise ValueError("File info response path must not be empty")
    if len(path_bytes) > MAX_FILE_NAME_BYTES:
        raise ValueError("File info response path too long")
    sha256 = file_info.sha256 if file_info.sha256 is not None else b"\x00" * SHA256_SIZE
    if len(sha256) != SHA256_SIZE:
        raise ValueError("File info response sha256 must be 32 bytes")
    payload = (
        FILE_INFO_RESPONSE_FIXED_STRUCT.pack(
            1 if file_info.exists else 0,
            1 if file_info.sha256 is not None else 0,
            file_info.size,
            file_info.mtime_ns
            if 0 <= file_info.mtime_ns < _UNAVAILABLE_FILE_MTIME_NS
            else _UNAVAILABLE_FILE_MTIME_NS,
            sha256,
            len(path_bytes),
        )
        + path_bytes
    )
    return payload


def decode_file_info_response(payload: bytes) -> RemoteFileInfo:
    if len(payload) < FILE_INFO_RESPONSE_FIXED_STRUCT.size:
        raise ValueError("File info response payload too short")
    (
        exists_raw,
        has_sha_raw,
        size,
        mtime_ns,
        sha256,
        path_size,
    ) = FILE_INFO_RESPONSE_FIXED_STRUCT.unpack_from(payload, 0)
    path_bytes = payload[FILE_INFO_RESPONSE_FIXED_STRUCT.size :]
    if len(path_bytes) != path_size:
        raise ValueError("File info response path size mismatch")
    path = path_bytes.decode("utf-8")
    if not path:
        raise ValueError("File info response path must not be empty")
    return RemoteFileInfo(
        path=path,
        exists=bool(exists_raw),
        size=size,
        mtime_ns=0 if mtime_ns == _UNAVAILABLE_FILE_MTIME_NS else mtime_ns,
        sha256=sha256 if has_sha_raw else None,
    )
