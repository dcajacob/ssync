from __future__ import annotations

import os
import socket
import time
from collections.abc import Iterator
from pathlib import Path

import pytest

from ssync.space_sync.endpoint import Endpoint
from ssync.space_sync.frames import decode_frame, decode_manifest, encode_manifest
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.types import FrameType, MetadataType, ReceiverConfig, SenderConfig


def node(root: Path | None, **sender: object) -> Endpoint:
    settings: dict[str, object] = {
        "chunk_size": 1000,
        "enable_feedback": True,
        "auto_feedback_discovery": False,
        "feedback_wait_s": 0.3,
    }
    return Endpoint(
        "127.0.0.1",
        0,
        sender=SpaceSyncSender(SenderConfig(**{**settings, **sender})),  # type: ignore[arg-type]
        receiver_config=ReceiverConfig(root, enable_feedback=True) if root else None,
    )


@pytest.fixture
def pair(tmp_path: Path) -> Iterator[tuple[Endpoint, Endpoint]]:
    with (
        node(tmp_path / "a", drop_every_nth_data=7) as a,
        node(tmp_path / "b", drop_every_nth_data=5) as b,
    ):
        yield a, b


def test_two_nodes_exchange_files_both_ways_at_once_with_repairs(
    pair: tuple[Endpoint, Endpoint], tmp_path: Path
) -> None:
    a, b = pair
    down, up = tmp_path / "down.bin", tmp_path / "up.bin"
    down.write_bytes(os.urandom(400_000))
    up.write_bytes(os.urandom(300_000))
    with (
        a.open_session("127.0.0.1", b.bind_port) as to_b,
        b.open_session("127.0.0.1", a.bind_port) as to_a,
    ):
        sent_down, sent_up = to_b.submit(down), to_a.submit(up)
        down_result, up_result = sent_down.wait(30), sent_up.wait(30)
    assert down_result.outcome == up_result.outcome == "verified_complete"
    assert down_result.repaired_chunks > 0 and up_result.repaired_chunks > 0
    assert (tmp_path / "b" / "down.bin").read_bytes() == down.read_bytes()
    assert (tmp_path / "a" / "up.bin").read_bytes() == up.read_bytes()
    assert a.failure is b.failure is None


def test_a_node_uses_one_port_and_advertises_no_reply_port(tmp_path: Path) -> None:
    source = tmp_path / "file.bin"
    source.write_bytes(b"x" * 3000)
    with (
        node(None, enable_feedback=False) as sender_node,
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer,
    ):
        peer.bind(("127.0.0.1", 0))
        peer.settimeout(2)
        with sender_node.open_session("127.0.0.1", peer.getsockname()[1]) as session:
            handle = session.submit(source)
            raw, origin = peer.recvfrom(65535)
            assert origin == ("127.0.0.1", sender_node.bind_port)
            frame = decode_frame(raw)
            assert frame.frame_type == FrameType.METADATA
            assert int(MetadataType.REPLY_PORT) not in decode_manifest(frame.payload).metadata
            assert handle.wait(5).outcome == "sent_unconfirmed"


def test_send_only_node_ignores_incoming_files(tmp_path: Path) -> None:
    manifest = TransferManifest.from_bytes(raw=b"abc", file_name="x.bin", chunk_size=2)
    with node(None) as send_only, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.sendto(encode_manifest(manifest), ("127.0.0.1", send_only.bind_port))
        peer.sendto(b"garbage", ("127.0.0.1", send_only.bind_port))
        time.sleep(0.2)
        assert send_only.receiver is None and send_only.failure is None


def test_one_session_per_peer_and_reopen_after_close(pair: tuple[Endpoint, Endpoint]) -> None:
    a, b = pair
    first = a.open_session("127.0.0.1", b.bind_port)
    with pytest.raises(ValueError, match="already open"):
        a.open_session("127.0.0.1", b.bind_port)
    first.close()
    a.open_session("127.0.0.1", b.bind_port).close()


def test_stopping_a_node_cancels_its_live_transfers(tmp_path: Path) -> None:
    source = tmp_path / "slow.bin"
    source.write_bytes(b"y" * 200_000)
    with node(tmp_path / "rx") as peer:
        sender_node = node(None, max_data_rate_bps=80_000)
        sender_node.start()
        handle = sender_node.open_session("127.0.0.1", peer.bind_port).submit(source)
        time.sleep(0.2)
        sender_node.stop()
        assert handle.wait(3).outcome == "cancelled"


def test_a_node_has_one_persistent_identity_and_advertises_both_roles(tmp_path: Path) -> None:
    from ssync.space_sync.frames import decode_beacon
    from ssync.space_sync.types import NodeCapability

    with node(tmp_path / "rx") as first:
        assert first.receiver is not None
        node_id = first.receiver.node_id
        assert first.sender.node_id == node_id
        beacon = decode_beacon(decode_frame(first.receiver.node_beacon("127.0.0.1", 1.0)).payload)
    assert beacon.node_id == node_id
    expected = NodeCapability.RECEIVES | NodeCapability.FEEDBACK | NodeCapability.SENDS
    assert beacon.capabilities == expected
    with node(tmp_path / "rx") as restarted:
        assert restarted.receiver is not None and restarted.receiver.node_id == node_id
    with node(tmp_path / "other") as other:
        assert other.receiver is not None and other.receiver.node_id != node_id


def test_charged_control_bytes_delay_later_data() -> None:
    from ssync.space_sync.pacing import DataPacing

    pacing, peer = DataPacing(), ("127.0.0.1", 9)
    pacing.charge(peer, 2000, 160_000, 1000)  # 0.1 s of link time at 20 kB/s
    started = time.monotonic()
    assert pacing.wait(peer, 1, 160_000, 1000, stop_requested=lambda: False)
    assert 0.08 <= time.monotonic() - started < 0.5
    pacing.charge(peer, 2000, 0, 1000)  # no rate cap: nothing to account
    started = time.monotonic()
    assert pacing.wait(peer, 1, 0, 1000, stop_requested=lambda: False)
    assert time.monotonic() - started < 0.05


def test_feedback_for_incoming_files_is_charged_to_outgoing_data(tmp_path: Path) -> None:
    up, down = tmp_path / "up.bin", tmp_path / "down.bin"
    up.write_bytes(os.urandom(200_000))
    down.write_bytes(os.urandom(200_000))
    with (
        node(tmp_path / "ground", max_data_rate_bps=4_000_000) as ground,
        node(tmp_path / "craft", drop_every_nth_data=4) as craft,
        ground.open_session("127.0.0.1", craft.bind_port) as uplink,
        craft.open_session("127.0.0.1", ground.bind_port) as downlink,
    ):
        sent_up, sent_down = uplink.submit(up), downlink.submit(down)
        assert sent_down.wait(30).outcome == "verified_complete"
        assert sent_up.wait(30).outcome == "verified_complete"
        # Ground's repair requests for the lossy downlink shared the uplink budget.
        assert ground.control_bytes_charged > 0
        assert craft.control_bytes_charged == 0  # craft has no rate cap to share
