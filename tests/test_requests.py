from __future__ import annotations

import socket
from pathlib import Path

import pytest

from ssync.space_sync.frames import Request, decode_frame, decode_status, encode_request
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.types import ReceiverConfig, RequestOp, ResultCode, StatusKind


@pytest.fixture
def receiver(tmp_path: Path):  # type: ignore[no-untyped-def]
    instance = SpaceSyncReceiver("127.0.0.1", 0, ReceiverConfig(tmp_path / "received"))
    instance.start()
    try:
        yield instance
    finally:
        instance.stop()


def ask(receiver: SpaceSyncReceiver, request: Request) -> object:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        sock.settimeout(2)
        sock.sendto(encode_request(request), ("127.0.0.1", receiver.bind_port))
        return decode_status(decode_frame(sock.recv(65535)).payload)


@pytest.mark.parametrize("op", [int(RequestOp.DELETE), int(RequestOp.TAKE), 200])
def test_unserved_requests_get_a_definite_refusal(receiver: SpaceSyncReceiver, op: int) -> None:
    token = bytes(range(16))
    status = ask(receiver, Request(token, op))
    assert status.kind == StatusKind.REQUEST_RESULT  # type: ignore[attr-defined]
    assert status.transfer_id == token  # type: ignore[attr-defined]
    assert status.result == ResultCode.NOT_SUPPORTED  # type: ignore[attr-defined]


def test_malformed_request_is_counted_and_not_answered(receiver: SpaceSyncReceiver) -> None:
    raw = bytearray(encode_request(Request(b"\x01" * 16, int(RequestOp.LIST))))
    raw[-1] = 0xFF  # field length no longer matches
    raw[-2] = 0xFF
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.settimeout(0.3)
        sock.sendto(bytes(raw), ("127.0.0.1", receiver.bind_port))
        with pytest.raises(TimeoutError):
            sock.recv(65535)
    assert receiver.rejected_packets == 1
    assert receiver.failure is None


def test_file_info_is_answered_under_the_request_token(
    receiver: SpaceSyncReceiver, tmp_path: Path
) -> None:
    from ssync.space_sync.types import RequestField

    (receiver.config.output_dir / "logs").mkdir()
    (receiver.config.output_dir / "logs" / "a.bin").write_bytes(b"abc")
    token = b"\x11" * 16
    fields = {int(RequestField.PATH): b"logs/a.bin", int(RequestField.INCLUDE_CHECKSUM): b"\x01"}
    status = ask(receiver, Request(token, int(RequestOp.FILE_INFO), fields=fields))
    assert status.kind == StatusKind.FILE_INFO_RESPONSE  # type: ignore[attr-defined]
    assert status.transfer_id == token  # type: ignore[attr-defined]
    info = status.file_info  # type: ignore[attr-defined]
    assert info.exists and info.size == 3 and info.sha256 is not None
    missing = ask(
        receiver,
        Request(token, int(RequestOp.FILE_INFO), fields={int(RequestField.PATH): b"../etc"}),
    )
    assert not missing.file_info.exists  # type: ignore[attr-defined]
    no_path = ask(receiver, Request(token, int(RequestOp.FILE_INFO)))
    assert no_path.result == ResultCode.BAD_REQUEST  # type: ignore[attr-defined]


def test_file_info_query_repeats_a_lost_request(tmp_path: Path) -> None:
    import threading

    from ssync.space_sync.frames import TransferStatus, encode_status
    from ssync.space_sync.sender import SpaceSyncSender
    from ssync.space_sync.types import RemoteFileInfo, SenderConfig, TransferState

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as peer:
        peer.bind(("127.0.0.1", 0))
        peer.settimeout(2)
        seen: list[int] = []

        def answer_second_copy() -> None:
            from ssync.space_sync.frames import decode_request

            for attempt in range(2):
                raw, address = peer.recvfrom(65535)
                seen.append(attempt)
                if attempt == 0:
                    continue  # the first request is "lost"
                request = decode_request(decode_frame(raw).payload)
                peer.sendto(
                    encode_status(
                        TransferStatus(
                            request.token,
                            StatusKind.FILE_INFO_RESPONSE,
                            TransferState.COMPLETE,
                            [],
                            file_info=RemoteFileInfo("a.bin", True, size=1),
                        )
                    ),
                    address,
                )

        thread = threading.Thread(target=answer_second_copy, daemon=True)
        thread.start()
        sender = SpaceSyncSender(SenderConfig(feedback_wait_s=1.5, manifest_repeats=3))
        info = sender.query_remote_file(
            destination_host="127.0.0.1",
            destination_port=peer.getsockname()[1],
            remote_name="a.bin",
            include_checksum=False,
        )
        thread.join(2)
    assert info.exists and seen == [0, 1]


def test_file_info_refusal_raises(receiver: SpaceSyncReceiver) -> None:
    from ssync.space_sync.sender import SpaceSyncSender
    from ssync.space_sync.types import SenderConfig

    with pytest.raises(ValueError, match="BAD_REQUEST"):
        SpaceSyncSender(SenderConfig(feedback_wait_s=1)).query_remote_file(
            destination_host="127.0.0.1",
            destination_port=receiver.bind_port,
            remote_name="",
            include_checksum=False,
        )


def refusal_for(receiver: SpaceSyncReceiver, manifest: object) -> object:
    """Offer METADATA from a fresh peer and return what comes back, or None."""
    from ssync.space_sync.frames import encode_manifest

    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        sock.settimeout(0.5)
        sock.sendto(encode_manifest(manifest), ("127.0.0.1", receiver.bind_port))  # type: ignore[arg-type]
        try:
            return decode_status(decode_frame(sock.recv(65535)).payload)
        except TimeoutError:
            return None


@pytest.fixture
def feedback_receiver(tmp_path: Path):  # type: ignore[no-untyped-def]
    instance = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "received",
            enable_feedback=True,
            beacon_interval_s=0,
            max_file_size_bytes=1000,
            max_active_transfers=1,
        ),
    )
    instance.start()
    try:
        yield instance
    finally:
        instance.stop()


def test_receiver_names_its_reason_for_refusing_a_transfer(
    feedback_receiver: SpaceSyncReceiver,
) -> None:
    from ssync.space_sync.manifest import TransferManifest

    def offer(raw: bytes, name: str) -> object:
        return refusal_for(
            feedback_receiver, TransferManifest.from_bytes(raw=raw, file_name=name, chunk_size=10)
        )

    unsafe = offer(b"x" * 20, ".ssync-state/journal.json")
    assert unsafe.result == ResultCode.NOT_PERMITTED  # type: ignore[attr-defined]
    too_large = offer(b"x" * 2000, "big.bin")
    assert too_large.result == ResultCode.TOO_LARGE  # type: ignore[attr-defined]
    first = offer(b"a" * 20, "one.bin")
    assert first is None or first.kind == StatusKind.TRANSFER  # type: ignore[attr-defined]
    full = offer(b"b" * 20, "two.bin")  # max_active_transfers=1
    assert full.result == ResultCode.BUSY  # type: ignore[attr-defined]
    assert feedback_receiver.failure is None


def test_superseded_sender_is_told_and_late_repeats_are_answered(
    feedback_receiver: SpaceSyncReceiver,
) -> None:
    import os

    from ssync.space_sync.frames import encode_data_chunk, encode_manifest
    from ssync.space_sync.manifest import TransferManifest
    from ssync.space_sync.types import MetadataType

    def version(raw: bytes, mtime: int) -> TransferManifest:
        stamp = {int(MetadataType.SOURCE_MTIME_NS): mtime.to_bytes(8, "big")}
        return TransferManifest.from_bytes(
            raw=raw, file_name="report.bin", chunk_size=10, metadata=stamp
        )

    old, new = version(os.urandom(30), 1), version(os.urandom(30), 2)
    address = ("127.0.0.1", feedback_receiver.bind_port)
    with (
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as old_peer,
        socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as new_peer,
    ):
        old_peer.bind(("127.0.0.1", 0))
        old_peer.settimeout(1)
        new_peer.bind(("127.0.0.1", 0))
        old_peer.sendto(encode_manifest(old), address)
        old_peer.sendto(encode_data_chunk(old.transfer_id, 0, b"\0" * 10), address)
        new_peer.sendto(encode_manifest(new), address)

        def next_result() -> object:
            while True:
                status = decode_status(decode_frame(old_peer.recv(65535)).payload)
                if status.kind == StatusKind.REQUEST_RESULT:
                    return status

        notice = next_result()
        assert notice.transfer_id == old.transfer_id  # type: ignore[attr-defined]
        assert notice.result == ResultCode.SUPERSEDED  # type: ignore[attr-defined]
        old_peer.sendto(encode_manifest(old), address)  # a repeat that crossed the notice
        assert next_result().result == ResultCode.SUPERSEDED  # type: ignore[attr-defined]


def test_refused_transfer_ends_promptly_with_its_reason(
    feedback_receiver: SpaceSyncReceiver, tmp_path: Path
) -> None:
    import time

    from ssync.space_sync.sender import SpaceSyncSender
    from ssync.space_sync.types import SenderConfig

    source = tmp_path / "big.bin"
    source.write_bytes(b"x" * 5000)  # over max_file_size_bytes=1000
    sender = SpaceSyncSender(
        SenderConfig(chunk_size=100, enable_feedback=True, auto_feedback_discovery=False)
    )
    started = time.monotonic()
    with sender.open_session("127.0.0.1", feedback_receiver.bind_port) as session:
        result = session.submit(source).wait(10)
    assert result.outcome == "refused" and result.reason == "too_large"
    assert not result.transmission_complete
    assert time.monotonic() - started < 3  # not the 60 s silence timeout
