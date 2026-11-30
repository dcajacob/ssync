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
        # Holding: it would transmit only to answer, and says so in both its beacons.
        first.set_hold(True)
        answering = [
            decode_beacon(decode_frame(raw).payload).capabilities
            for raw in (
                first.receiver.node_beacon("127.0.0.1", 1.0),
                first.node_beacon(("127.0.0.1", 9)),
            )
        ]
    assert beacon.node_id == node_id
    expected = NodeCapability.RECEIVES | NodeCapability.FEEDBACK | NodeCapability.SENDS
    # A node that transmits on its own account is calling, which wakes a silent peer.
    assert beacon.capabilities == expected | NodeCapability.CALLING
    assert answering == [expected, expected]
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
    # However much is charged, at most a second of the link is owed.
    pacing.charge(peer, 10_000_000, 160_000, 1000)
    started = time.monotonic()
    assert pacing.wait(peer, 1, 160_000, 1000, stop_requested=lambda: False)
    assert 0.9 <= time.monotonic() - started < 1.5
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


def test_a_failing_datagram_does_not_stop_the_node(tmp_path: Path) -> None:
    from ssync.space_sync.frames import Request, encode_request
    from ssync.space_sync.types import RequestField, RequestOp

    (tmp_path / "export").mkdir()
    craft = node(tmp_path / "craft")
    craft.export_dir = tmp_path / "export"
    with craft, socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        assert craft._server is not None

        def vanished(*_args: object) -> object:
            raise OSError("file vanished between checks")

        craft._server._admit = vanished  # type: ignore[method-assign,assignment]
        request = Request(b"\x01" * 16, int(RequestOp.GET), fields={int(RequestField.PATH): b"a"})
        peer.sendto(encode_request(request), ("127.0.0.1", craft.bind_port))
        deadline = time.monotonic() + 3
        while craft.rejected_datagrams == 0 and time.monotonic() < deadline:
            time.sleep(0.02)
        assert craft.rejected_datagrams == 1
        assert craft.failure is None and craft._thread is not None and craft._thread.is_alive()


def test_stop_does_not_hang_on_a_request_waiting_for_room(tmp_path: Path) -> None:
    import threading

    export = tmp_path / "export"
    export.mkdir()
    for name in ("a.bin", "b.bin"):
        (export / name).write_bytes(os.urandom(50_000))
    craft = node(tmp_path / "craft", max_live_files=1, max_data_rate_bps=40_000)
    craft.export_dir = export
    with node(tmp_path / "ground") as ground:
        craft.start()
        craft.set_peer("127.0.0.1", ground.bind_port)
        ground.set_peer("127.0.0.1", craft.bind_port)
        craft.session_for(("127.0.0.1", ground.bind_port)).submit(export / "a.bin")
        ground.requests.get("b.bin", timeout=3)  # accepted; waits for the only slot
        time.sleep(0.3)
        stopper = threading.Thread(target=craft.stop, daemon=True)
        stopper.start()
        stopper.join(10)
        assert not stopper.is_alive()


def test_a_send_only_node_refuses_files_at_once(tmp_path: Path) -> None:
    source = tmp_path / "up.bin"
    source.write_bytes(b"u" * 3000)
    with node(None) as send_only, node(tmp_path / "ground") as ground:
        session = ground.open_session("127.0.0.1", send_only.bind_port)
        with session:
            result = session.submit(source).wait(5)
    assert result.outcome == "refused" and result.reason == "not_permitted"


def test_a_cancelled_transfer_is_dropped_by_the_receiver(tmp_path: Path) -> None:
    """The receiver stops asking for chunks of a file the sender cancelled."""
    source = tmp_path / "big.bin"
    source.write_bytes(os.urandom(600_000))
    with (
        node(None, drop_every_nth_data=4, max_data_rate_bps=400_000) as a,
        node(tmp_path / "b") as b,
        a.open_session("127.0.0.1", b.bind_port) as session,
    ):
        assert b.receiver is not None
        handle = session.submit(source)
        deadline = time.monotonic() + 10
        while b.receiver.active_transfer_count() == 0:
            assert time.monotonic() < deadline
            time.sleep(0.05)
        time.sleep(0.5)  # holes behind the frontier: the receiver asks for them
        session.cancel_transfer(handle)
        assert handle.wait(5).outcome == "cancelled"
        deadline = time.monotonic() + 10
        while b.receiver.active_transfer_count():
            assert time.monotonic() < deadline, "receiver kept the cancelled transfer"
            time.sleep(0.05)
        assert not list((tmp_path / "b").glob("big.bin"))


def test_a_transfer_ended_by_stopping_is_not_announced_as_cancelled(tmp_path: Path) -> None:
    """Closing a session (the node stopping) leaves the receiver's chunks for a resume."""
    source = tmp_path / "big.bin"
    source.write_bytes(os.urandom(600_000))
    with (
        node(None, drop_every_nth_data=4, max_data_rate_bps=400_000) as a,
        node(tmp_path / "b") as b,
    ):
        assert b.receiver is not None
        session = a.open_session("127.0.0.1", b.bind_port)
        session.submit(source)
        deadline = time.monotonic() + 10
        while b.receiver.active_transfer_count() == 0:
            assert time.monotonic() < deadline
            time.sleep(0.05)
        session.close(cancel=True)
        time.sleep(2)
        assert b.receiver.active_transfer_count() == 1


def test_a_file_cancelled_before_any_data_is_dropped_by_the_receiver(tmp_path: Path) -> None:
    """With no chunks to ask for, the receiver learns of the cancel from the notice."""
    first, queued = tmp_path / "first.bin", tmp_path / "queued.bin"
    first.write_bytes(os.urandom(400_000))
    queued.write_bytes(os.urandom(200_000))
    with (
        node(None, max_data_rate_bps=200_000) as a,
        node(tmp_path / "b") as b,
        a.open_session("127.0.0.1", b.bind_port) as session,
    ):
        assert b.receiver is not None
        session.submit(first)
        waiting = session.submit(queued)  # its METADATA goes out; DATA waits its turn
        deadline = time.monotonic() + 10
        while b.receiver.active_transfer_count() < 2:
            assert time.monotonic() < deadline
            time.sleep(0.05)
        assert waiting.cursor == 0
        session.cancel_transfer(waiting)
        deadline = time.monotonic() + 5
        while b.receiver.active_transfer_count() > 1:
            assert time.monotonic() < deadline, "receiver kept the cancelled transfer"
            time.sleep(0.05)
        session.cancel_transfer(session.live_handles()[0])


def test_idle_beacons_reach_the_monitor_with_no_file_moving(tmp_path: Path) -> None:
    import json

    ipc = tmp_path / "m.sock"
    with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as monitor:
        monitor.bind(str(ipc))
        monitor.settimeout(5)
        ground = Endpoint(
            "127.0.0.1",
            0,
            sender=SpaceSyncSender(SenderConfig(chunk_size=1000)),
            receiver_config=ReceiverConfig(
                tmp_path / "ground", enable_feedback=True, monitor_ipc_socket=ipc
            ),
            idle_beacon_interval_s=0.2,
        )
        craft = Endpoint(
            "127.0.0.1",
            0,
            sender=SpaceSyncSender(SenderConfig(chunk_size=1000)),
            receiver_config=ReceiverConfig(tmp_path / "craft", enable_feedback=True),
            idle_beacon_interval_s=0.2,
        )
        with ground, craft:
            ground.set_peer("127.0.0.1", craft.bind_port)
            craft.set_peer("127.0.0.1", ground.bind_port)
            seen: set[str] = set()
            deadline = time.monotonic() + 5
            while seen != {"beacon_tx", "beacon_rx"} and time.monotonic() < deadline:
                event = json.loads(monitor.recv(4096))
                assert "transfer_id_hex" not in event and event["ts_s"] > 0
                seen.add(event["type"])
    assert seen == {"beacon_tx", "beacon_rx"}


def test_receiver_warns_once_when_the_monitor_socket_path_is_too_long(
    tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    from ssync.space_sync.receiver import SpaceSyncReceiver
    from ssync.space_sync.storage import UNIX_SOCKET_PATH_MAX

    ipc = tmp_path / ("d" * (UNIX_SOCKET_PATH_MAX + 1)) / "m.sock"
    receiver = SpaceSyncReceiver(
        "127.0.0.1", 0, ReceiverConfig(tmp_path / "rx", monitor_ipc_socket=ipc)
    )
    with caplog.at_level("WARNING"):
        receiver.start()
    try:
        warnings = [r.getMessage() for r in caplog.records if "no live updates" in r.getMessage()]
        assert len(warnings) == 1 and "use a shorter directory" in warnings[0]
        receiver.note_beacon("rx")  # nothing is attempted on a path that cannot work
        assert receiver._monitor_ipc_send_sock is None
    finally:
        receiver.stop()


def _send_buffer(requested: int) -> int:
    """What this kernel reports for a UDP socket asked for ``requested`` bytes."""
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as probe:
        if requested:
            probe.setsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF, requested)
        return int(probe.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF))


def test_the_send_buffer_follows_the_rate_cap() -> None:
    from ssync.space_sync.pacing import MAX_SEND_BUFFER_BYTES, send_buffer_for_rate

    # About 20 ms of data: enough for the sender to keep up, and no more queued
    # ahead of a control frame than that on a slow link.
    assert send_buffer_for_rate(100_000_000) == 250_000
    assert send_buffer_for_rate(1_000_000) == 2_500
    assert send_buffer_for_rate(10_000_000_000) == MAX_SEND_BUFFER_BYTES
    assert send_buffer_for_rate(0) == MAX_SEND_BUFFER_BYTES  # no cap: as fast as it goes
    assert SenderConfig().socket_sndbuf_bytes is None  # sized from the rate unless set


def test_a_node_sizes_its_send_buffer_and_never_shrinks_the_default() -> None:
    default = _send_buffer(0)
    larger = 2 * default  # more than the default, yet a size any kernel grants

    def effective(**sender: object) -> int:
        with node(None, **sender) as endpoint:
            assert endpoint.sock is not None
            return int(endpoint.sock.getsockopt(socket.SOL_SOCKET, socket.SO_SNDBUF))

    assert effective(socket_sndbuf_bytes=larger) == _send_buffer(larger) > default
    assert effective(socket_sndbuf_bytes=0) == default
    assert effective(socket_sndbuf_bytes=1024) == default  # smaller than the default: left alone
    # From the rate: 20 ms at this cap is the same request as `larger`.
    assert effective(max_data_rate_bps=larger * 8 * 50) == _send_buffer(larger)
    assert effective(max_data_rate_bps=1_000_000) == default  # a slow link keeps the default


def test_a_send_buffer_the_kernel_caps_is_reported(caplog: pytest.LogCaptureFixture) -> None:
    from unittest.mock import Mock

    from ssync.space_sync.pacing import set_send_buffer

    sock = Mock()
    sock.getsockopt.return_value = 425_984
    with caplog.at_level("INFO", logger="ssync.space_sync.pacing"):
        set_send_buffer(sock, None, 0)
    sock.setsockopt.assert_called_once_with(socket.SOL_SOCKET, socket.SO_SNDBUF, 4 * 1024 * 1024)
    assert "net.core.wmem_max" in caplog.text
    sock.setsockopt.side_effect = OSError("not supported")
    set_send_buffer(sock, None, 0)  # a refusal is not fatal: the default stays


def test_a_rate_limited_file_does_not_hold_up_the_ones_behind_it(tmp_path: Path) -> None:
    slow, quick = tmp_path / "slow.bin", tmp_path / "quick.bin"
    slow.write_bytes(os.urandom(40_000))
    quick.write_bytes(os.urandom(200_000))
    with (
        node(None) as a,
        node(tmp_path / "b") as b,
        a.open_session("127.0.0.1", b.bind_port) as session,
    ):
        first = session.submit(slow, max_rate_bps=80_000)  # 10 chunks a second: 4 s
        second = session.submit(quick)  # same priority, queued behind it
        assert second.wait(3).outcome == "verified_complete"
        assert not first.done.is_set()  # still at its own pace
        assert first.wait(15).outcome == "verified_complete"
    assert (tmp_path / "b" / "slow.bin").read_bytes() == slow.read_bytes()
    assert (tmp_path / "b" / "quick.bin").read_bytes() == quick.read_bytes()
    # Its budget went with it.
    assert not a.sender._pacing._budgets


def test_a_get_carries_its_rate_limit_to_the_peer() -> None:
    from ssync.space_sync.node_requests import decode_rate_limit, encode_rate_limit

    assert decode_rate_limit(encode_rate_limit(80_000, b"label")) == (80_000, b"label")
    assert decode_rate_limit(b"") == (0, b"")  # no field: no limit
    for bad in (b"\x00" * 8, b"\x01", (1).to_bytes(8, "big") + b"x" * 17):
        with pytest.raises(ValueError):
            decode_rate_limit(bad)
    with pytest.raises(ValueError):
        encode_rate_limit(0)


def test_a_node_marks_its_packets_as_bulk() -> None:
    from ssync.space_sync.types import dscp_named

    def tos(**sender: object) -> int:
        with node(None, **sender) as endpoint:
            assert endpoint.sock is not None
            return int(endpoint.sock.getsockopt(socket.IPPROTO_IP, socket.IP_TOS))

    assert tos() == 1 << 2  # LE, "lower effort": gives way to other traffic
    assert tos(dscp=dscp_named("cs1")) == 8 << 2
    assert tos(dscp=dscp_named("none")) == 0
    assert [dscp_named(v) for v in ("le", "LE", "cs1", "none", "0", "46", 63)] == [
        1, 1, 8, 0, 0, 46, 63,
    ]  # fmt: skip
    for bad in ("bulk", "64", "-1", "", 64, True, 1.5):
        with pytest.raises(ValueError):
            dscp_named(bad)


@pytest.mark.skipif(not hasattr(socket, "IP_RECVTOS"), reason="needs IP_RECVTOS")
def test_the_bulk_mark_is_on_the_packets_a_peer_receives() -> None:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer, node(None) as endpoint:
        peer.bind(("127.0.0.1", 0))
        peer.settimeout(5)
        peer.setsockopt(socket.IPPROTO_IP, socket.IP_RECVTOS, 1)
        endpoint.send_control(b"anything", peer.getsockname())
        _data, ancillary, _flags, _addr = peer.recvmsg(100, socket.CMSG_SPACE(4))
    marks = [data[0] for level, kind, data in ancillary if level == socket.IPPROTO_IP]
    assert marks == [1 << 2]


def test_a_rate_limited_file_does_not_slow_another_files_repairs(tmp_path: Path) -> None:
    # The limited file is the only one still on its first pass while the other
    # has repairs queued: the one writer must not sleep on the limit between them.
    slow, lossy = tmp_path / "slow.bin", tmp_path / "lossy.bin"
    slow.write_bytes(os.urandom(12_000))
    lossy.write_bytes(os.urandom(1_500_000))
    with (
        node(None, drop_every_nth_data=4) as a,
        node(tmp_path / "b") as b,
        a.open_session("127.0.0.1", b.bind_port) as session,
    ):
        limited = session.submit(slow, max_rate_bps=16_000)  # two chunks a second
        other = session.submit(lossy)  # a quarter of it lost, then repaired
        assert other.wait(4).outcome == "verified_complete"
        assert other.repaired_chunks > 300 and not limited.done.is_set()
        assert limited.wait(20).outcome == "verified_complete"
    assert (tmp_path / "b" / "lossy.bin").read_bytes() == lossy.read_bytes()
    assert (tmp_path / "b" / "slow.bin").read_bytes() == slow.read_bytes()


def test_a_rate_limit_has_a_floor() -> None:
    import argparse

    from ssync.space_sync.client_cli import rate_limit_bps
    from ssync.space_sync.node_requests import (
        MIN_RATE_LIMIT_BPS,
        decode_rate_limit,
        encode_rate_limit,
    )

    # A peer asking for one bit a second is held to the floor, not obeyed.
    assert decode_rate_limit(encode_rate_limit(1)) == (MIN_RATE_LIMIT_BPS, b"")
    assert rate_limit_bps("1") == 8192  # 1 KiB/s is fine
    with pytest.raises(argparse.ArgumentTypeError, match="slowest"):
        rate_limit_bps("0.0001")  # not rounded down to 0, which would mean no limit


def test_a_socket_error_does_not_stop_a_node_sending_for_good(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import errno

    during, after = tmp_path / "during.bin", tmp_path / "after.bin"
    during.write_bytes(os.urandom(50_000))
    after.write_bytes(os.urandom(50_000))
    with (
        node(None) as a,
        node(tmp_path / "b") as b,
        a.open_session("127.0.0.1", b.bind_port) as session,
    ):
        assert a.sock is not None
        real, down = a.sock.sendto, [True]

        def sendto(data: bytes, addr: tuple[str, int]) -> int:
            if down[0]:
                raise OSError(errno.ENETUNREACH, "Network is unreachable")
            return real(data, addr)

        monkeypatch.setattr(a.sock, "sendto", sendto)
        assert session.submit(during).wait(10).outcome == "network_error"
        down[0] = False  # the route is back
        # The same session carries on: it was not closed by one bad moment.
        assert session.submit(after).wait(20).outcome == "verified_complete"
        assert not session.failed and a.failure is None
    assert (tmp_path / "b" / "after.bin").read_bytes() == after.read_bytes()


def test_a_session_whose_writer_died_is_replaced(tmp_path: Path) -> None:
    source = tmp_path / "file.bin"
    source.write_bytes(os.urandom(20_000))
    with node(None) as a, node(tmp_path / "b") as b:
        peer = ("127.0.0.1", b.bind_port)
        broken = a.session_for(peer)

        def explode(primary_bytes: int, repair_bytes: int) -> bool:
            raise RuntimeError("a bug in the writer")

        broken.scheduler.choose = explode  # type: ignore[method-assign]
        abandoned = broken.submit(source)
        assert abandoned.wait(10).outcome == "failed"
        assert broken.failed
        assert b.receiver is not None
        # Left in place it would refuse every file from now on.
        fresh = a.session_for(peer)
        assert fresh is not broken
        assert fresh.submit(source).wait(20).outcome == "verified_complete"
        assert b.receiver.withdrawn_since(source.name, 0.0)
    assert (tmp_path / "b" / "file.bin").read_bytes() == source.read_bytes()


def test_a_sender_offering_a_file_the_receiver_dropped_is_told_so(tmp_path: Path) -> None:
    source = tmp_path / "big.bin"
    source.write_bytes(os.urandom(3_000_000))  # a minute at this rate
    with (
        node(None, max_data_rate_bps=400_000, periodic_metadata_interval_s=1.0) as a,
        node(tmp_path / "b") as b,
        a.open_session("127.0.0.1", b.bind_port) as session,
    ):
        assert b.receiver is not None
        handle = session.submit(source, remote_name="pass/big.bin")
        deadline = time.monotonic() + 10
        while b.receiver.active_transfer_count() == 0:
            assert time.monotonic() < deadline
            time.sleep(0.05)
        assert b.receiver.cancel_transfers("pass") == 1  # dropped at the receiving end
        # The sender is refused at its next offer, and stops, instead of sending
        # the rest of the minute into nothing.
        result = handle.wait(4)
        assert result.outcome == "refused" and result.reason == "not_permitted"
        # Offered again under the same identity, the answer is the same and prompt.
        again = session.submit(
            source, remote_name="pass/big.bin", transfer_id=handle.manifest.transfer_id
        )
        assert again.wait(4).outcome == "refused"


def test_cross_device_placement_keeps_staging_names(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import errno

    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.types import MetadataType

    endpoint = node(tmp_path / "rx")
    endpoint.allow_anywhere = True
    source = tmp_path / "received" / "file"
    source.parent.mkdir()
    source.write_bytes(b"fresh")
    target = tmp_path / "report"
    collision = tmp_path / ".report.ssync-part"
    collision.write_bytes(b"independent")
    offer = TransferManifest.from_bytes(
        raw=b"fresh",
        file_name="file",
        chunk_size=10,
        metadata={int(MetadataType.DESTINATION): os.fsencode(target)},
    )
    replace = os.replace

    def cross_device(src: Path, dst: Path) -> None:
        if src == source:
            raise OSError(errno.EXDEV, "cross device")
        replace(src, dst)

    monkeypatch.setattr(os, "replace", cross_device)
    endpoint._place(offer, source)
    assert target.read_bytes() == b"fresh"
    assert collision.read_bytes() == b"independent"
    assert not source.exists()
