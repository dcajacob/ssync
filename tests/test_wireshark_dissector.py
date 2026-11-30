"""The Wireshark dissector decodes frames produced by the project's own encoders.

A small capture is written with ``frames.py``, read back through
``tshark -X lua_script:tools/wireshark/ssync.lua`` and the decoded fields are
compared with what was encoded. Skipped when ``tshark`` is not installed.
"""

from __future__ import annotations

import os
import shutil
import struct
import subprocess
import zlib
from pathlib import Path

import pytest

from ssync.space_sync.fec import FecScheme, FecSpec, encode_fec_metadata
from ssync.space_sync.frames import (
    BEACON_PEER_AGE_NEVER,
    NodeBeacon,
    Request,
    TransferStatus,
    encode_beacon,
    encode_data_chunk,
    encode_fec_parity,
    encode_frame,
    encode_manifest,
    encode_request,
    encode_request_result,
    encode_status,
)
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.types import (
    ChecksumType,
    ContentKind,
    FrameType,
    MetadataType,
    NodeCapability,
    RemoteFileInfo,
    RequestField,
    RequestFlag,
    RequestOp,
    ResultCode,
    StatusKind,
    TransferState,
)

TSHARK = shutil.which("tshark")
pytestmark = pytest.mark.skipif(TSHARK is None, reason="tshark is not installed")

DISSECTOR = Path(__file__).resolve().parents[1] / "tools" / "wireshark" / "ssync.lua"

TID = bytes.fromhex("000102030405060708090a0b0c0d0e0f")
TID2 = bytes.fromhex("a0a1a2a3a4a5a6a7a8a9aaabacadaeaf")
TOKEN = bytes.fromhex("f0f1f2f3f4f5f6f7f8f9fafbfcfdfeff")
NODE_ID = bytes.fromhex("11223344556677889900aabbccddeeff")
SHA = bytes.fromhex("ba7816bf8f01cfea414140de5dae2223b00361a396177a9cb410ff61f20015ad")
MTIME_NS = 1_700_000_000_123_456_789
BLOCK_CRCS = [0xDEADBEEF, 0x00C0FFEE, 0x12345678]
CHUNK = bytes(range(200))
NODE_PORT = 9000
OTHER_PORT = 40123

FIELDS = [
    "frame.number",
    "udp.srcport",
    "ssync.version",
    "ssync.type",
    "ssync.payload_length",
    "ssync.transfer_id",
    "ssync.token",
    "ssync.metadata.file_size",
    "ssync.metadata.chunk_size",
    "ssync.metadata.total_chunks",
    "ssync.metadata.checksum_type",
    "ssync.metadata.digest_size",
    "ssync.metadata.digest",
    "ssync.metadata.digest_pending",
    "ssync.metadata.file_name",
    "ssync.metadata.tag",
    "ssync.metadata.mission_tag",
    "ssync.metadata.user_note",
    "ssync.metadata.source_mtime_ns",
    "ssync.metadata.reply_port",
    "ssync.metadata.primary_frontier",
    "ssync.metadata.in_reply_to",
    "ssync.metadata.content_kind",
    "ssync.metadata.block_chunks",
    "ssync.metadata.block_crcs.first_block",
    "ssync.metadata.block_crc",
    "ssync.metadata.destination",
    "ssync.metadata.fec.scheme",
    "ssync.metadata.fec.data_shards",
    "ssync.metadata.fec.parity_shards",
    "ssync.data.chunk_index",
    "ssync.data.length",
    "ssync.data.payload",
    "ssync.fec.block_start_chunk",
    "ssync.fec.scheme",
    "ssync.fec.block_k",
    "ssync.fec.parity_index",
    "ssync.fec.length",
    "ssync.fec.payload",
    "ssync.request.op",
    "ssync.request.flags",
    "ssync.request.flags.now",
    "ssync.request.flags.want_binding",
    "ssync.request.field",
    "ssync.request.path",
    "ssync.request.include_checksum",
    "ssync.request.recursive",
    "ssync.request.pattern",
    "ssync.request.save_as",
    "ssync.request.rate_limit_bps",
    "ssync.request.rate_limit_group",
    "ssync.status.kind",
    "ssync.status.state",
    "ssync.status.result",
    "ssync.status.range_count",
    "ssync.status.range.start",
    "ssync.status.range.end",
    "ssync.status.missing_chunks",
    "ssync.status.file_info.exists",
    "ssync.status.file_info.has_sha256",
    "ssync.status.file_info.size",
    "ssync.status.file_info.mtime_ns",
    "ssync.status.file_info.sha256",
    "ssync.status.file_info.path",
    "ssync.beacon.node_id",
    "ssync.beacon.capabilities",
    "ssync.beacon.capabilities.receives",
    "ssync.beacon.capabilities.feedback",
    "ssync.beacon.capabilities.sends",
    "ssync.beacon.capabilities.serves_requests",
    "ssync.beacon.capabilities.calling",
    "ssync.beacon.peer_age_ms",
    "ssync.beacon.sending_transfers",
    "ssync.unsupported_version",
    "ssync.bad_length",
    "ssync.malformed",
    "ssync.unknown_type",
]


def _frames() -> dict[str, tuple[int, int, bytes]]:
    """Name -> (source port, destination port, datagram), in capture order."""
    metadata = TransferManifest(
        transfer_id=TID,
        file_name="images/pass-042.bin",
        file_size=3000,
        chunk_size=1200,
        total_chunks=3,
        sha256=SHA,
        metadata={
            int(MetadataType.MISSION_TAG): b"\x01\x02",
            int(MetadataType.USER_NOTE): b"note",
            int(MetadataType.SOURCE_MTIME_NS): MTIME_NS.to_bytes(8, "big"),
            int(MetadataType.REPLY_PORT): (40000).to_bytes(2, "big"),
            int(MetadataType.PRIMARY_FRONTIER): (2).to_bytes(4, "big"),
            int(MetadataType.IN_REPLY_TO): TOKEN,
            int(MetadataType.CONTENT_KIND): bytes([ContentKind.DIRECTORY_LISTING]),
            int(MetadataType.BLOCK_CHUNKS): (3495).to_bytes(4, "big"),
            int(MetadataType.BLOCK_CRCS): (7).to_bytes(4, "big")
            + b"".join(crc.to_bytes(4, "big") for crc in BLOCK_CRCS),
            int(MetadataType.DESTINATION): b"/tmp/pass-042.bin",
            int(MetadataType.FEC_SCHEME): encode_fec_metadata(FecSpec(FecScheme.RS_GF256, 32, 8)),
        },
    )
    pending = TransferManifest(
        transfer_id=TID2,
        file_name="pending.bin",
        file_size=5,
        chunk_size=1200,
        total_chunks=1,
        sha256=b"",
    )
    crc = TransferManifest(
        transfer_id=TID2,
        file_name="crc.bin",
        file_size=3,
        chunk_size=1200,
        total_chunks=1,
        sha256=zlib.crc32(b"abc").to_bytes(4, "big"),
        checksum_type=ChecksumType.CRC32,
    )
    file_info = TransferStatus(
        transfer_id=TOKEN,
        kind=StatusKind.FILE_INFO_RESPONSE,
        state=TransferState.COMPLETE,
        missing_ranges=[],
        file_info=RemoteFileInfo(
            path="images/pass-042.bin", exists=True, size=3000, mtime_ns=MTIME_NS, sha256=SHA
        ),
    )
    to_node = (OTHER_PORT, NODE_PORT)
    from_node = (NODE_PORT, OTHER_PORT)
    frames: dict[str, tuple[int, int, bytes]] = {
        "metadata": (*to_node, encode_manifest(metadata)),
        "metadata_pending": (*to_node, encode_manifest(pending)),
        "metadata_crc": (*to_node, encode_manifest(crc)),
        "data": (*to_node, encode_data_chunk(TID, 5, CHUNK)),
        "fec_rs": (*to_node, encode_fec_parity(TID, 32, FecScheme.RS_GF256, 16, 2, CHUNK)),
        "fec_xor": (*to_node, encode_fec_parity(TID, 0, FecScheme.XOR, 8, 0, CHUNK)),
        "get": (
            *from_node,
            encode_request(
                Request(
                    TOKEN,
                    RequestOp.GET,
                    RequestFlag.NOW,
                    {
                        int(RequestField.PATH): b"logs/today.txt",
                        int(RequestField.SAVE_AS): b"fetched/today.txt",
                    },
                )
            ),
        ),
        "list": (
            *from_node,
            encode_request(
                Request(
                    TOKEN,
                    RequestOp.LIST,
                    0,
                    {
                        int(RequestField.RECURSIVE): b"\x01",
                        int(RequestField.PATH): b"logs",
                        int(RequestField.PATTERN): b"*.txt",
                    },
                )
            ),
        ),
        "file_info": (
            *from_node,
            encode_request(
                Request(
                    TOKEN,
                    RequestOp.FILE_INFO,
                    0,
                    {
                        int(RequestField.PATH): b"images/pass-042.bin",
                        int(RequestField.INCLUDE_CHECKSUM): b"\x01",
                    },
                )
            ),
        ),
        "cancel": (
            *from_node,
            encode_request(
                Request(TOKEN, RequestOp.CANCEL, 0, {int(RequestField.TRANSFER_ID): TID})
            ),
        ),
        "queue_info": (*from_node, encode_request(Request(TOKEN, RequestOp.QUEUE_INFO))),
        "delete": (
            *from_node,
            encode_request(Request(TOKEN, RequestOp.DELETE, 0, {int(RequestField.PATH): b"old"})),
        ),
        "take": (
            *from_node,
            encode_request(Request(TOKEN, RequestOp.TAKE, 0, {int(RequestField.PATH): b"old"})),
        ),
        "fetch_status": (
            *from_node,
            encode_request(
                Request(TOKEN, RequestOp.FETCH_STATUS, RequestFlag.WANT_BINDING)
            ),
        ),
        "get_rate_limited": (
            *from_node,
            encode_request(
                Request(
                    TOKEN,
                    RequestOp.GET,
                    RequestFlag.WANT_BINDING,
                    {
                        int(RequestField.PATH): b"logs/today.txt",
                        int(RequestField.RATE_LIMIT): (500_000).to_bytes(8, "big") + b"grp1",
                    },
                )
            ),
        ),
        "fetch_binding": (
            *to_node,
            encode_status(
                TransferStatus(
                    TOKEN,
                    StatusKind.FETCH_BINDING,
                    TransferState.INCOMPLETE,
                    [],
                    related_transfer_id=TID,
                )
            ),
        ),
        "incomplete": (
            *from_node,
            encode_status(
                TransferStatus(
                    TID, StatusKind.TRANSFER, TransferState.INCOMPLETE, [(1, 3), (10, 20)]
                )
            ),
        ),
        "complete": (
            *from_node,
            encode_status(TransferStatus(TID, StatusKind.TRANSFER, TransferState.COMPLETE, [])),
        ),
        "file_info_response": (*to_node, encode_status(file_info)),
        "beacon": (
            *to_node,
            encode_beacon(
                NodeBeacon(
                    NODE_ID,
                    NodeCapability.RECEIVES
                    | NodeCapability.FEEDBACK
                    | NodeCapability.SERVES_REQUESTS,
                    1500,
                    2,
                )
            ),
        ),
        "beacon_never": (*to_node, encode_beacon(NodeBeacon(NODE_ID, NodeCapability.SENDS))),
    }
    for code in ResultCode:
        frames[f"result_{code.name}"] = (*to_node, encode_request_result(TOKEN, code))
    version_1 = bytearray(encode_data_chunk(TID, 5, CHUNK))
    version_1[2] = 1
    frames["version_1"] = (*to_node, bytes(version_1))
    unknown_type = bytearray(encode_frame(FrameType.DATA, b"\x00" * 8))
    unknown_type[3] = 9
    frames["unknown_type"] = (*to_node, bytes(unknown_type))
    frames["bad_length"] = (*to_node, encode_beacon(NodeBeacon(NODE_ID)) + b"\x00")
    # Neither port is 9000: a reply between two other ports.
    frames["other_ports"] = (OTHER_PORT, OTHER_PORT + 1, encode_data_chunk(TID2, 9, b"xyz"))
    return frames


def _write_pcap(path: Path, datagrams: list[tuple[int, int, bytes]]) -> None:
    """Classic pcap, raw IPv4 link type, one UDP datagram per record."""
    out = bytearray(struct.pack("!IHHiIII", 0xA1B2C3D4, 2, 4, 0, 0, 65535, 101))
    for number, (source_port, destination_port, payload) in enumerate(datagrams):
        udp = struct.pack("!HHHH", source_port, destination_port, 8 + len(payload), 0) + payload
        ip = struct.pack(
            "!BBHHHBBH4s4s",
            0x45,
            0,
            20 + len(udp),
            number,
            0,
            64,
            17,
            0,
            bytes([10, 23, 0, 1]),
            bytes([10, 23, 0, 2]),
        )
        packet = ip + udp
        out += struct.pack("!IIII", 1_700_000_000 + number, 0, len(packet), len(packet)) + packet
    path.write_bytes(bytes(out))


def _tshark(home: Path, capture: Path, *args: str) -> str:
    assert TSHARK is not None
    # A private home keeps the user's own profile and plugins out of the run.
    env = {**os.environ, "HOME": str(home), "XDG_CONFIG_HOME": str(home / "config")}
    done = subprocess.run(
        [TSHARK, "-X", f"lua_script:{DISSECTOR}", "-r", str(capture), *args],
        capture_output=True,
        text=True,
        env=env,
        timeout=120,
        check=False,
    )
    assert done.returncode == 0, done.stderr
    assert "lua" not in done.stderr.lower(), done.stderr
    return done.stdout


class Decoded:
    def __init__(self, tmp_path: Path) -> None:
        frames = _frames()
        self.capture = tmp_path / "ssync.pcap"
        self.home = tmp_path / "home"
        self.home.mkdir()
        _write_pcap(self.capture, list(frames.values()))
        self.names = list(frames)

        field_args = [arg for name in FIELDS for arg in ("-e", name)]
        rows = _tshark(
            self.home,
            self.capture,
            "-T",
            "fields",
            "-E",
            "separator=/t",
            "-E",
            "occurrence=a",
            "-E",
            "aggregator=/s",
            *field_args,
        ).splitlines()
        assert len(rows) == len(frames)
        self.fields = {
            name: dict(zip(FIELDS, row.split("\t"), strict=True))
            for name, row in zip(self.names, rows, strict=True)
        }
        summary = _tshark(self.home, self.capture).splitlines()
        assert len(summary) == len(frames)
        self.summary = dict(zip(self.names, summary, strict=True))
        detail = _tshark(self.home, self.capture, "-V").split("\nFrame ")
        assert len(detail) == len(frames)
        self.detail = dict(zip(self.names, detail, strict=True))

    def values(self, frame: str, field: str) -> list[str]:
        """Every occurrence of a field in a frame; byte strings as plain hex."""
        return self.fields[frame][field].replace(":", "").split()

    def value(self, frame: str, field: str) -> str:
        (only,) = self.values(frame, field)
        return only

    def flag(self, frame: str, field: str) -> bool:
        return self.value(frame, field).lower() in {"1", "true"}


@pytest.fixture(scope="module")
def decoded(tmp_path_factory: pytest.TempPathFactory) -> Decoded:
    return Decoded(tmp_path_factory.mktemp("wireshark"))


def test_every_frame_is_recognised_as_version_2(decoded: Decoded) -> None:
    for name in decoded.names:
        assert " SSYNC " in decoded.summary[name], name
        if name != "version_1":
            assert decoded.value(name, "ssync.version") == "2", name
            assert decoded.values(name, "ssync.unsupported_version") == [], name
    clean = set(decoded.names) - {"version_1", "unknown_type", "bad_length"}
    for name in clean:
        assert decoded.values(name, "ssync.malformed") == [], name
        assert decoded.values(name, "ssync.bad_length") == [], name
        assert decoded.values(name, "ssync.unknown_type") == [], name
        assert "Malformed" not in decoded.detail[name], name


def test_metadata_fixed_fields_and_digest(decoded: Decoded) -> None:
    assert decoded.value("metadata", "ssync.type") == str(int(FrameType.METADATA))
    assert decoded.value("metadata", "ssync.transfer_id") == TID.hex()
    assert decoded.value("metadata", "ssync.metadata.file_size") == "3000"
    assert decoded.value("metadata", "ssync.metadata.chunk_size") == "1200"
    assert decoded.value("metadata", "ssync.metadata.total_chunks") == "3"
    assert decoded.value("metadata", "ssync.metadata.checksum_type") == "2"
    assert decoded.value("metadata", "ssync.metadata.digest_size") == "32"
    assert decoded.value("metadata", "ssync.metadata.digest") == SHA.hex()
    assert not decoded.flag("metadata", "ssync.metadata.digest_pending")
    assert decoded.value("metadata", "ssync.metadata.file_name") == "images/pass-042.bin"
    assert "Frame type: METADATA (1)" in decoded.detail["metadata"]
    assert "Checksum type: SHA256 (2)" in decoded.detail["metadata"]
    summary = decoded.summary["metadata"]
    assert "METADATA 00010203 name=images/pass-042.bin size=3000 chunks=3" in summary


def test_metadata_tagged_fields(decoded: Decoded) -> None:
    assert decoded.values("metadata", "ssync.metadata.tag") == [str(n) for n in range(1, 12)]
    assert decoded.value("metadata", "ssync.metadata.mission_tag") == "0102"
    assert decoded.value("metadata", "ssync.metadata.user_note") == b"note".hex()
    assert decoded.value("metadata", "ssync.metadata.source_mtime_ns") == str(MTIME_NS)
    assert decoded.value("metadata", "ssync.metadata.reply_port") == "40000"
    assert decoded.value("metadata", "ssync.metadata.primary_frontier") == "2"
    assert decoded.value("metadata", "ssync.metadata.in_reply_to") == TOKEN.hex()
    assert decoded.value("metadata", "ssync.token") == TOKEN.hex()
    assert decoded.value("metadata", "ssync.metadata.content_kind") == "1"
    assert decoded.value("metadata", "ssync.metadata.block_chunks") == "3495"
    assert decoded.value("metadata", "ssync.metadata.block_crcs.first_block") == "7"
    crcs = [int(text, 16) for text in decoded.values("metadata", "ssync.metadata.block_crc")]
    assert crcs == BLOCK_CRCS
    assert decoded.value("metadata", "ssync.metadata.destination") == "/tmp/pass-042.bin"
    assert decoded.value("metadata", "ssync.metadata.fec.scheme") == str(int(FecScheme.RS_GF256))
    assert decoded.value("metadata", "ssync.metadata.fec.data_shards") == "32"
    assert decoded.value("metadata", "ssync.metadata.fec.parity_shards") == "8"
    detail = decoded.detail["metadata"]
    assert "Content kind: DIRECTORY_LISTING (1)" in detail
    assert "Tag: IN_REPLY_TO (6)" in detail
    assert "Tag: FEC_SCHEME (11)" in detail
    assert "FEC_SCHEME: RS_GF256 32+8" in detail
    assert "Block 9 CRC-32: 0x12345678" in detail
    assert "Source mtime: " in detail and "2023" in detail


def test_metadata_pending_and_crc32_digests(decoded: Decoded) -> None:
    assert decoded.value("metadata_pending", "ssync.metadata.digest_size") == "0"
    assert decoded.values("metadata_pending", "ssync.metadata.digest") == []
    assert decoded.flag("metadata_pending", "ssync.metadata.digest_pending")
    assert "digest=pending" in decoded.summary["metadata_pending"]
    assert decoded.value("metadata_crc", "ssync.metadata.checksum_type") == "1"
    assert decoded.value("metadata_crc", "ssync.metadata.digest") == f"{zlib.crc32(b'abc'):08x}"
    assert "Checksum type: CRC32 (1)" in decoded.detail["metadata_crc"]


def test_data(decoded: Decoded) -> None:
    assert decoded.value("data", "ssync.type") == str(int(FrameType.DATA))
    assert decoded.value("data", "ssync.transfer_id") == TID.hex()
    assert decoded.value("data", "ssync.data.chunk_index") == "5"
    assert decoded.value("data", "ssync.data.length") == str(len(CHUNK))
    assert decoded.value("data", "ssync.data.payload") == CHUNK.hex()
    assert "DATA 00010203 chunk 5 (200 bytes)" in decoded.summary["data"]


def test_fec(decoded: Decoded) -> None:
    assert decoded.value("fec_rs", "ssync.type") == str(int(FrameType.FEC))
    assert decoded.value("fec_rs", "ssync.transfer_id") == TID.hex()
    assert decoded.value("fec_rs", "ssync.fec.block_start_chunk") == "32"
    assert decoded.value("fec_rs", "ssync.fec.scheme") == str(int(FecScheme.RS_GF256))
    assert decoded.value("fec_rs", "ssync.fec.block_k") == "16"
    assert decoded.value("fec_rs", "ssync.fec.parity_index") == "2"
    assert decoded.value("fec_rs", "ssync.fec.length") == str(len(CHUNK))
    assert decoded.value("fec_rs", "ssync.fec.payload") == CHUNK.hex()
    assert "Frame type: FEC (5)" in decoded.detail["fec_rs"]
    assert "FEC scheme: RS_GF256 (1)" in decoded.detail["fec_rs"]
    summary_rs = decoded.summary["fec_rs"]
    assert "FEC 00010203 RS_GF256 block=32 (k=16) parity=2 (200 bytes)" in summary_rs

    assert decoded.value("fec_xor", "ssync.type") == str(int(FrameType.FEC))
    assert decoded.value("fec_xor", "ssync.transfer_id") == TID.hex()
    assert decoded.value("fec_xor", "ssync.fec.block_start_chunk") == "0"
    assert decoded.value("fec_xor", "ssync.fec.scheme") == str(int(FecScheme.XOR))
    assert decoded.value("fec_xor", "ssync.fec.block_k") == "8"
    assert decoded.value("fec_xor", "ssync.fec.parity_index") == "0"
    assert decoded.value("fec_xor", "ssync.fec.length") == str(len(CHUNK))
    assert decoded.value("fec_xor", "ssync.fec.payload") == CHUNK.hex()
    assert "FEC scheme: XOR (2)" in decoded.detail["fec_xor"]
    summary_xor = decoded.summary["fec_xor"]
    assert "FEC 00010203 XOR block=0 (k=8) parity=0 (200 bytes)" in summary_xor


def test_requests(decoded: Decoded) -> None:
    for name, op in [
        ("file_info", RequestOp.FILE_INFO),
        ("list", RequestOp.LIST),
        ("get", RequestOp.GET),
        ("cancel", RequestOp.CANCEL),
        ("queue_info", RequestOp.QUEUE_INFO),
        ("delete", RequestOp.DELETE),
        ("take", RequestOp.TAKE),
        ("fetch_status", RequestOp.FETCH_STATUS),
    ]:
        assert decoded.value(name, "ssync.type") == str(int(FrameType.REQUEST))
        assert decoded.value(name, "ssync.token") == TOKEN.hex()
        assert decoded.value(name, "ssync.request.op") == str(int(op))
        assert f"Operation: {op.name} ({int(op)})" in decoded.detail[name]
        assert f"REQUEST f0f1f2f3 {op.name}" in decoded.summary[name]

    assert decoded.flag("get", "ssync.request.flags.now")
    assert decoded.value("get", "ssync.request.path") == "logs/today.txt"
    assert decoded.value("get", "ssync.request.save_as") == "fetched/today.txt"
    assert decoded.values("get", "ssync.request.field") == ["1", "5"]
    assert "GET NOW path=logs/today.txt save_as=fetched/today.txt" in decoded.summary["get"]
    assert "Field: SAVE_AS (5)" in decoded.detail["get"]

    assert decoded.flag("fetch_status", "ssync.request.flags.want_binding")
    assert not decoded.flag("fetch_status", "ssync.request.flags.now")
    assert "FETCH_STATUS WANT_BINDING" in decoded.summary["fetch_status"]

    assert decoded.flag("get_rate_limited", "ssync.request.flags.want_binding")
    assert decoded.value("get_rate_limited", "ssync.request.rate_limit_bps") == "500000"
    assert decoded.value("get_rate_limited", "ssync.request.rate_limit_group") == b"grp1".hex()
    summary = decoded.summary["get_rate_limited"]
    assert "GET WANT_BINDING path=logs/today.txt rate=500000bps" in summary

    assert not decoded.flag("list", "ssync.request.flags.now")
    assert decoded.flag("list", "ssync.request.recursive")
    assert decoded.value("list", "ssync.request.path") == "logs"
    assert decoded.value("list", "ssync.request.pattern") == "*.txt"

    assert decoded.flag("file_info", "ssync.request.include_checksum")
    assert decoded.value("cancel", "ssync.transfer_id") == TID.hex()
    assert "CANCEL transfer=00010203" in decoded.summary["cancel"]
    assert decoded.values("queue_info", "ssync.request.field") == []


def test_transfer_status_and_missing_ranges(decoded: Decoded) -> None:
    assert decoded.value("incomplete", "ssync.type") == str(int(FrameType.STATUS))
    assert decoded.value("incomplete", "ssync.transfer_id") == TID.hex()
    assert decoded.value("incomplete", "ssync.status.kind") == "0"
    assert decoded.value("incomplete", "ssync.status.state") == "0"
    assert decoded.value("incomplete", "ssync.status.range_count") == "2"
    assert decoded.values("incomplete", "ssync.status.range.start") == ["1", "10"]
    assert decoded.values("incomplete", "ssync.status.range.end") == ["3", "20"]
    assert decoded.value("incomplete", "ssync.status.missing_chunks") == "12"
    assert "Kind: TRANSFER (0)" in decoded.detail["incomplete"]
    assert "State: INCOMPLETE (0)" in decoded.detail["incomplete"]
    summary = decoded.summary["incomplete"]
    assert "STATUS 00010203 INCOMPLETE missing 12 chunks in 2 ranges: 1-2,10-19" in summary

    assert decoded.value("complete", "ssync.status.state") == "1"
    assert decoded.value("complete", "ssync.status.range_count") == "0"
    assert decoded.values("complete", "ssync.status.range.start") == []
    assert "STATUS 00010203 COMPLETE" in decoded.summary["complete"]


def test_file_info_response(decoded: Decoded) -> None:
    name = "file_info_response"
    assert decoded.value(name, "ssync.status.kind") == "1"
    assert decoded.value(name, "ssync.token") == TOKEN.hex()
    assert decoded.flag(name, "ssync.status.file_info.exists")
    assert decoded.flag(name, "ssync.status.file_info.has_sha256")
    assert decoded.value(name, "ssync.status.file_info.size") == "3000"
    assert decoded.value(name, "ssync.status.file_info.mtime_ns") == str(MTIME_NS)
    assert decoded.value(name, "ssync.status.file_info.sha256") == SHA.hex()
    assert decoded.value(name, "ssync.status.file_info.path") == "images/pass-042.bin"
    assert "Kind: FILE_INFO_RESPONSE (1)" in decoded.detail[name]
    assert "FILE_INFO_RESPONSE path=images/pass-042.bin size=3000" in decoded.summary[name]


def test_fetch_binding_identifies_exact_transfer(decoded: Decoded) -> None:
    assert decoded.value("fetch_binding", "ssync.status.kind") == "3"
    assert decoded.value("fetch_binding", "ssync.token") == TOKEN.hex()
    assert decoded.value("fetch_binding", "ssync.transfer_id") == TID.hex()
    assert "FETCH_BINDING" in decoded.summary["fetch_binding"]


def test_request_results_are_named(decoded: Decoded) -> None:
    assert [int(code) for code in ResultCode] == list(range(9))
    assert ResultCode.CANCELLED == 8
    for code in ResultCode:
        name = f"result_{code.name}"
        assert decoded.value(name, "ssync.status.kind") == "2"
        assert decoded.value(name, "ssync.status.result") == str(int(code))
        assert decoded.values(name, "ssync.status.state") == []
        # The ID may be a request token or a transfer ID, so it matches either filter.
        assert decoded.value(name, "ssync.token") == TOKEN.hex()
        assert decoded.value(name, "ssync.transfer_id") == TOKEN.hex()
        assert f"Result: {code.name} ({int(code)})" in decoded.detail[name]
        assert f"STATUS f0f1f2f3 RESULT {code.name}" in decoded.summary[name]


def test_beacon(decoded: Decoded) -> None:
    assert decoded.value("beacon", "ssync.type") == str(int(FrameType.BEACON))
    assert decoded.value("beacon", "ssync.beacon.node_id") == NODE_ID.hex()
    assert int(decoded.value("beacon", "ssync.beacon.capabilities"), 16) == 0x0B
    assert decoded.flag("beacon", "ssync.beacon.capabilities.receives")
    assert decoded.flag("beacon", "ssync.beacon.capabilities.feedback")
    assert not decoded.flag("beacon", "ssync.beacon.capabilities.sends")
    assert decoded.flag("beacon", "ssync.beacon.capabilities.serves_requests")
    assert not decoded.flag("beacon", "ssync.beacon.capabilities.calling")
    assert decoded.value("beacon", "ssync.beacon.peer_age_ms") == "1500"
    assert decoded.value("beacon", "ssync.beacon.sending_transfers") == "2"
    summary = decoded.summary["beacon"]
    assert "BEACON node 11223344 caps=RECEIVES|FEEDBACK|SERVES_REQUESTS" in summary
    assert "peer_age=1500ms sending=2" in summary

    assert decoded.value("beacon_never", "ssync.beacon.peer_age_ms") == str(BEACON_PEER_AGE_NEVER)
    assert "caps=SENDS peer_age=never sending=0" in decoded.summary["beacon_never"]


def test_version_1_is_rejected_not_decoded(decoded: Decoded) -> None:
    assert decoded.value("version_1", "ssync.version") == "1"
    assert decoded.values("version_1", "ssync.unsupported_version") != []
    for field in ("ssync.type", "ssync.transfer_id", "ssync.data.chunk_index"):
        assert decoded.values("version_1", field) == []
    assert "Unsupported Space Sync version 1" in decoded.summary["version_1"]


def test_unknown_type_and_bad_length_are_flagged(decoded: Decoded) -> None:
    assert decoded.value("unknown_type", "ssync.type") == "9"
    assert decoded.values("unknown_type", "ssync.unknown_type") != []
    assert "Unknown frame type 9" in decoded.summary["unknown_type"]
    assert decoded.values("bad_length", "ssync.bad_length") != []
    assert decoded.values("bad_length", "ssync.beacon.node_id") == []


def test_other_ports_by_heuristic_and_decode_as(decoded: Decoded) -> None:
    # Neither port is 9000; the frame is recognised by its header.
    assert decoded.value("other_ports", "udp.srcport") == str(OTHER_PORT)
    assert decoded.value("other_ports", "ssync.data.chunk_index") == "9"

    number = decoded.names.index("other_ports") + 1
    query = ["-Y", f"frame.number == {number}", "-T", "fields", "-e", "ssync.data.chunk_index"]
    without = _tshark(decoded.home, decoded.capture, "-o", "ssync.heuristic:FALSE", *query)
    assert without.strip() == ""
    decode_as = _tshark(
        decoded.home,
        decoded.capture,
        "-o",
        "ssync.heuristic:FALSE",
        "-d",
        f"udp.port=={OTHER_PORT},ssync",
        *query,
    )
    assert decode_as.strip() == "9"

    # The port preference moves the default registration.
    moved = _tshark(
        decoded.home,
        decoded.capture,
        "-o",
        "ssync.heuristic:FALSE",
        "-o",
        f"ssync.udp_port:{OTHER_PORT + 1}",
        *query,
    )
    assert moved.strip() == "9"
