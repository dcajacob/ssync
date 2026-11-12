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
