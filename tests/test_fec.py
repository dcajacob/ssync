from __future__ import annotations

import asyncio
import hashlib
import json
import os
import random
import socket
import time
from pathlib import Path
from typing import Any

import pytest

from ssync.space_sync import config_file, daemon_cli
from ssync.space_sync.fec import (
    FEC_PRESETS,
    FecScheme,
    FecSpec,
    decode_block,
    decode_fec_metadata,
    encode_fec_metadata,
    encode_parity,
    parse_fec_spec,
)
from ssync.space_sync.frames import (
    decode_fec_parity,
    decode_frame,
    encode_data_chunk,
    encode_fec_parity,
    encode_metadata,
)
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.types import (
    ChecksumType,
    FrameType,
    MetadataType,
    ReceiverConfig,
    SenderConfig,
)


def _free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as s:
        s.bind(("127.0.0.1", 0))
        return int(s.getsockname()[1])


def test_fec_spec_parsing_and_metadata_roundtrip() -> None:
    assert parse_fec_spec(None).scheme == FecScheme.NONE
    assert parse_fec_spec("none").name == "none"
    assert parse_fec_spec("off").name == "none"
    assert parse_fec_spec("xor") == FecSpec(FecScheme.XOR, 16, 1)
    assert parse_fec_spec("light") == FecSpec(FecScheme.RS_GF256, 32, 4)
    assert parse_fec_spec("medium") == FecSpec(FecScheme.RS_GF256, 32, 8)
    assert parse_fec_spec("heavy") == FecSpec(FecScheme.RS_GF256, 16, 8)
    assert parse_fec_spec("extreme") == FecSpec(FecScheme.RS_GF256, 16, 16)
    assert parse_fec_spec("RS:64+12") == FecSpec(FecScheme.RS_GF256, 64, 12)
    assert parse_fec_spec("xor:8") == FecSpec(FecScheme.XOR, 8, 1)
    assert parse_fec_spec("xor:8+1") == FecSpec(FecScheme.XOR, 8, 1)

    for spec in FEC_PRESETS.values():
        assert decode_fec_metadata(encode_fec_metadata(spec)) == spec

    for bad in (
        "bogus",
        "rs:0+4",
        "rs:32+0",
        "rs:200+60",
        "rs:32",
        "xor:0",
        "xor:256",
        "xor:16+2",
        123,
    ):
        with pytest.raises(ValueError):
            parse_fec_spec(bad)


def test_fec_xor_and_rs_codec_recovery_and_incremental_passes() -> None:
    rng = random.Random(1337)
    chunk_size = 256

    # XOR single erasure including a short tail chunk.
    xor_chunks = [rng.randbytes(chunk_size) for _ in range(7)] + [rng.randbytes(91)]
    parity = encode_parity(FecScheme.XOR, xor_chunks, 0, chunk_size)
    for drop_idx in (0, 3, 7):
        present = {i: c for i, c in enumerate(xor_chunks) if i != drop_idx}
        recovered = decode_block(FecScheme.XOR, len(xor_chunks), chunk_size, present, {0: parity})
        assert set(recovered) == {drop_idx}
        assert recovered[drop_idx][: len(xor_chunks[drop_idx])] == xor_chunks[drop_idx]
    # Two drops cannot be recovered by single-parity XOR.
    assert (
        decode_block(
            FecScheme.XOR,
            len(xor_chunks),
            chunk_size,
            {i: c for i, c in enumerate(xor_chunks) if i >= 2},
            {0: parity},
        )
        == {}
    )

    # RS(1, m) single-chunk file.
    single = [b"hello-world"]
    p0 = encode_parity(FecScheme.RS_GF256, single, 0, 64)
    rec = decode_block(FecScheme.RS_GF256, 1, 64, {}, {0: p0})
    assert rec[0][: len(single[0])] == single[0]

    # RS(32, 8) random and burst erasures + incremental parity across passes.
    k, m = 32, 8
    spec = FecSpec(FecScheme.RS_GF256, k, m)
    chunks = [rng.randbytes(chunk_size) for _ in range(k - 1)] + [rng.randbytes(113)]
    pass0_indices = spec.parity_indices_for_pass(k, 0)
    pass1_indices = spec.parity_indices_for_pass(k, 1)
    assert pass0_indices == list(range(0, 8))
    assert pass1_indices == list(range(8, 16))
    parities = {
        r: encode_parity(FecScheme.RS_GF256, chunks, r, chunk_size)
        for r in (*pass0_indices, *pass1_indices)
    }

    # Burst erasure of 8 consecutive chunks recovered from pass 0 alone.
    burst_dropped = set(range(10, 18))
    present = {i: c for i, c in enumerate(chunks) if i not in burst_dropped}
    rec_burst = decode_block(
        FecScheme.RS_GF256, k, chunk_size, present, {r: parities[r] for r in pass0_indices}
    )
    assert set(rec_burst) == burst_dropped
    for idx in burst_dropped:
        assert rec_burst[idx][: len(chunks[idx])] == chunks[idx]

    # Heavy erasure of 14 chunks (> m) recovered by combining pass 0 + pass 1 parities!
    heavy_dropped = set(rng.sample(range(k), 14))
    present_heavy = {i: c for i, c in enumerate(chunks) if i not in heavy_dropped}
    rec_heavy = decode_block(FecScheme.RS_GF256, k, chunk_size, present_heavy, parities)
    assert set(rec_heavy) == heavy_dropped
    for idx in heavy_dropped:
        assert rec_heavy[idx][: len(chunks[idx])] == chunks[idx]


def test_fec_frame_encode_decode_and_validation() -> None:
    tid = os.urandom(16)
    raw = encode_fec_parity(tid, 64, FecScheme.RS_GF256, 32, 5, b"\xab" * 1200)
    frame = decode_frame(raw)
    assert frame.frame_type == FrameType.FEC
    parsed = decode_fec_parity(frame.payload)
    assert parsed.transfer_id == tid
    assert parsed.block_start_chunk == 64
    assert parsed.scheme == FecScheme.RS_GF256
    assert parsed.block_k == 32
    assert parsed.parity_index == 5
    assert parsed.payload == b"\xab" * 1200

    with pytest.raises(ValueError):
        encode_fec_parity(tid, 0, FecScheme.XOR, 16, 1, b"x")
    with pytest.raises(ValueError):
        encode_fec_parity(tid, 0, FecScheme.RS_GF256, 200, 56, b"x")
    with pytest.raises(ValueError):
        decode_fec_parity(frame.payload[:10])


@pytest.mark.parametrize("streaming", [True, False])
@pytest.mark.parametrize("fec_mode,drop_nth", [("medium", 5), ("xor:4", 5)])
def test_open_loop_single_pass_recovers_packet_drops_with_fec(
    tmp_path: Path, streaming: bool, fec_mode: str, drop_nth: int
) -> None:
    src = tmp_path / "payload.bin"
    # Non-multiple of chunk_size to exercise tail block + short final chunk.
    data = os.urandom(520 * 73 + 177)
    src.write_bytes(data)

    out_dir = tmp_path / "rx"
    port = _free_port()
    receiver = SpaceSyncReceiver("127.0.0.1", port, ReceiverConfig(out_dir, enable_feedback=False))
    receiver.start()
    try:
        sender = SpaceSyncSender(
            SenderConfig(
                chunk_size=520,
                enable_feedback=False,
                auto_feedback_discovery=False,
                streaming_repairs=streaming,
                drop_every_nth_data=drop_nth,
                tail_redundancy_chunks=0,
                fec=fec_mode,
            )
        )
        result = sender.send_file(src, "127.0.0.1", port, remote_name="payload.bin")
        assert result.fec_packets_sent > 0

        deadline = time.monotonic() + 10.0
        target = out_dir / "payload.bin"
        while not target.is_file() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert target.is_file()
        assert target.read_bytes() == data
        assert receiver.fec_recovered_chunks > 0
    finally:
        receiver.stop()


def test_open_loop_incremental_parity_recovers_heavy_loss_across_two_passes(
    tmp_path: Path,
) -> None:
    src = tmp_path / "heavy.bin"
    data = os.urandom(512 * 16 + 123)  # 17 chunks: block 0 (k=16) + tail block (k=1)
    src.write_bytes(data)
    tid = os.urandom(16)

    out_dir = tmp_path / "rx"
    port = _free_port()
    receiver = SpaceSyncReceiver("127.0.0.1", port, ReceiverConfig(out_dir, enable_feedback=False))
    receiver.start()
    try:
        # 50% data drops (8 chunks lost in block 0, while rs:16+4 sends 4 parities per pass).
        # Pass 1 sends parities 0..3; Pass 2 sends fresh parities 4..7 -> full recovery.
        sender = SpaceSyncSender(
            SenderConfig(
                chunk_size=512,
                enable_feedback=False,
                auto_feedback_discovery=False,
                streaming_repairs=True,
                drop_every_nth_data=2,
                tail_redundancy_chunks=0,
                fec="rs:16+4",
            )
        )
        r1 = sender.send_file(
            src, "127.0.0.1", port, remote_name="heavy.bin", transfer_id=tid, fec_parity_pass=0
        )
        assert r1.fec_packets_sent == 8  # 4 for block 0 + 4 for tail block 1
        time.sleep(0.15)
        assert not (out_dir / "heavy.bin").exists()

        r2 = sender.send_file(
            src, "127.0.0.1", port, remote_name="heavy.bin", transfer_id=tid, fec_parity_pass=1
        )
        assert r2.fec_packets_sent == 8

        deadline = time.monotonic() + 10.0
        target = out_dir / "heavy.bin"
        while not target.is_file() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert target.is_file()
        assert target.read_bytes() == data
        assert receiver.fec_recovered_chunks >= 8
    finally:
        receiver.stop()


def test_bidirectional_fec_avoids_arq_within_budget_and_falls_back_above_budget(
    tmp_path: Path,
) -> None:
    src = tmp_path / "bidir.bin"
    data = os.urandom(600 * 48 + 55)
    src.write_bytes(data)

    # Loss (1/6 ~= 16.7%) within RS(32, 8) (25%) budget -> zero ARQ repairs needed!
    out1 = tmp_path / "rx1"
    port1 = _free_port()
    rx1 = SpaceSyncReceiver("127.0.0.1", port1, ReceiverConfig(out1, enable_feedback=True))
    rx1.start()
    try:
        tx1 = SpaceSyncSender(
            SenderConfig(
                chunk_size=600,
                enable_feedback=True,
                auto_feedback_discovery=False,
                drop_every_nth_data=6,
                fec="medium",
            )
        )
        res1 = tx1.send_file(src, "127.0.0.1", port1, remote_name="bidir.bin")
        assert res1.completed
        assert res1.repaired_chunks == 0
        assert res1.fec_packets_sent > 0
        assert rx1.fec_recovered_chunks > 0
        assert (out1 / "bidir.bin").read_bytes() == data
    finally:
        rx1.stop()

    # Loss (50%) exceeds RS(32, 4) (12.5%) budget -> FEC + ARQ repair together complete cleanly!
    out2 = tmp_path / "rx2"
    port2 = _free_port()
    rx2 = SpaceSyncReceiver("127.0.0.1", port2, ReceiverConfig(out2, enable_feedback=True))
    rx2.start()
    try:
        tx2 = SpaceSyncSender(
            SenderConfig(
                chunk_size=600,
                enable_feedback=True,
                auto_feedback_discovery=False,
                drop_every_nth_data=2,
                fec="light",
            )
        )
        res2 = tx2.send_file(src, "127.0.0.1", port2, remote_name="bidir.bin")
        assert res2.completed
        assert res2.repaired_chunks > 0
        assert (out2 / "bidir.bin").read_bytes() == data
    finally:
        rx2.stop()


def test_pre_metadata_fec_and_late_data_decode_and_buffer_cap(tmp_path: Path) -> None:
    chunk_size = 128
    chunks = [os.urandom(chunk_size) for _ in range(4)]
    payload = b"".join(chunks)
    tid = os.urandom(16)
    manifest = TransferManifest(
        transfer_id=tid,
        file_name="pre.bin",
        file_size=len(payload),
        chunk_size=chunk_size,
        total_chunks=4,
        sha256=hashlib.sha256(payload).digest(),
        metadata={
            int(MetadataType.FEC_SCHEME): encode_fec_metadata(
                FecSpec(FecScheme.RS_GF256, 4, 2)
            )
        },
        checksum_type=ChecksumType.SHA256,
    )
    p0 = encode_parity(FecScheme.RS_GF256, chunks, 0, chunk_size)
    p1 = encode_parity(FecScheme.RS_GF256, chunks, 1, chunk_size)

    out = tmp_path / "rx"
    port = _free_port()
    rx = SpaceSyncReceiver(
        "127.0.0.1",
        port,
        ReceiverConfig(out, enable_feedback=False, fec_max_pending_bytes_per_transfer=4096),
    )
    rx.start()
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
            dest = ("127.0.0.1", port)
            # Send FEC parities BEFORE metadata, then metadata, then only 2 of 4 DATA chunks!
            sock.sendto(encode_fec_parity(tid, 0, FecScheme.RS_GF256, 4, 0, p0), dest)
            sock.sendto(encode_fec_parity(tid, 0, FecScheme.RS_GF256, 4, 1, p1), dest)
            time.sleep(0.05)
            sock.sendto(encode_metadata(manifest), dest)
            time.sleep(0.05)
            sock.sendto(encode_data_chunk(tid, 0, chunks[0]), dest)
            sock.sendto(encode_data_chunk(tid, 3, chunks[3]), dest)

        deadline = time.monotonic() + 5.0
        target = out / "pre.bin"
        while not target.is_file() and time.monotonic() < deadline:
            time.sleep(0.02)
        assert target.is_file()
        assert target.read_bytes() == payload
        assert rx.fec_recovered_chunks == 2
        assert rx._fec_total_buffered_bytes == 0
    finally:
        rx.stop()


def test_daemon_cli_config_and_lab_app_fec_options(tmp_path: Path) -> None:
    cfg = tmp_path / "node.toml"
    cfg.write_text('[node]\npeer = "127.0.0.1"\nfec = "heavy"\n', encoding="utf-8")
    defaults = config_file.load_cli_config_defaults("node", explicit=cfg)
    assert defaults["fec"] == "rs:16+8"
    parsed = daemon_cli.parse_args(["--config", str(cfg)])
    assert parsed.fec == "rs:16+8"
    override = daemon_cli.parse_args(["--config", str(cfg), "--fec", "xor:8"])
    assert override.fec == "xor:8"

    from textual.widgets import Select

    from ssync.space_sync import lab
    from ssync.space_sync.lab_app import LabApp

    root = tmp_path / "lab"
    root.mkdir()
    (root / "requests").mkdir()
    (root / "control-responses").mkdir()
    src = root / "source.bin"
    src.write_bytes(b"demo")
    lab._write_json(root / "source.json", {"path": str(src), "size": 4, "sha256": lab._hash(src)})
    lab_cfg = lab.LabConfig(
        str(root),
        str(src),
        str(tmp_path / "ipc.sock"),
        "clean",
        ["rate", "10mbit"],
        ["rate", "10mbit"],
        42,
        0,
        1200,
        True,
        0,
        False,
        fec="rs:32+8",
    )

    async def exercise_ui() -> None:
        app = LabApp(lab_cfg)
        async with app.run_test(size=(160, 50)) as pilot:
            selector = app.query_one("#fec-select", Select)
            assert selector.value == "rs:32+8"
            selector.value = "rs:16+16"
            await pilot.click("#apply-fec")
            await pilot.pause(0.05)
            reqs = sorted((root / "requests").glob("*.json"))
            assert reqs
            payload: dict[str, Any] = json.loads(reqs[-1].read_text())
            assert payload["action"] == "fec"
            assert payload["fec"] == "rs:16+16"
            lab._write_json(
                root / "control-responses" / reqs[-1].name,
                {"success": True, "fec": "rs:16+16", "message": "FEC set"},
            )
            await pilot.pause(0.25)
            await pilot.click("#reset-test")
            await pilot.pause(0.05)
            reqs = sorted((root / "requests").glob("*.json"))
            reset_payload: dict[str, Any] = json.loads(reqs[-1].read_text())
            assert reset_payload["action"] == "reset-test"

    asyncio.run(exercise_ui())
