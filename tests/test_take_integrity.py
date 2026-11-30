from __future__ import annotations

import os
import signal
import subprocess
import sys
import threading
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast

import pytest
from test_node_requests import make_node

from ssync.space_sync import claim
from ssync.space_sync.claim import CLAIM_PREFIX, claim_path
from ssync.space_sync.node_requests import RequestServer
from ssync.space_sync.sender_session import SenderSession, TransferHandle, file_identity


def confirmed(source: Path) -> TransferHandle:
    done = threading.Event()
    done.set()
    return cast(
        TransferHandle,
        SimpleNamespace(
            done=done,
            carried=False,
            wait=lambda: SimpleNamespace(completed=True),
            identity=file_identity(source.stat()),
        ),
    )


def test_take_uses_the_identity_of_the_sent_file(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    export = tmp_path / "export"
    active = export / "release"
    active.mkdir(parents=True)
    previous, incoming = tmp_path / "previous", tmp_path / "incoming"
    incoming.mkdir()
    source = active / "document"
    source.write_bytes(b"unsent original")
    (incoming / source.name).write_bytes(b"current release")
    submit, remove = SenderSession.submit, RequestServer._remove_once_confirmed
    finished = threading.Event()

    def rotate_on_submit(session: SenderSession, path: Path, **kwargs: Any) -> TransferHandle:
        if path == source:
            active.rename(previous)
            incoming.rename(active)
        return submit(session, path, **kwargs)

    def restore_on_confirmation(handle: TransferHandle, path: Path) -> None:
        assert handle.wait(8).completed
        active.rename(incoming)
        previous.rename(active)
        remove(handle, path)
        finished.set()

    monkeypatch.setattr(SenderSession, "submit", rotate_on_submit)
    monkeypatch.setattr(
        RequestServer, "_remove_once_confirmed", staticmethod(restore_on_confirmation)
    )
    craft = make_node(tmp_path / "craft", export=export)
    craft.allow_delete = True
    with craft, make_node(tmp_path / "ground") as ground:
        craft.set_peer("127.0.0.1", ground.bind_port)
        ground.set_peer("127.0.0.1", craft.bind_port)
        ground.requests.take("release/document")
        assert finished.wait(12)
        assert (tmp_path / "ground/release/document").read_bytes() == b"current release"
        assert source.read_bytes() == b"unsent original"


@pytest.mark.parametrize("refill", [False, True])
def test_take_claim_restores_the_displaced_publication(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, refill: bool
) -> None:
    source = tmp_path / "payload"
    source.write_bytes(b"sent")
    handle = confirmed(source)
    replacement = tmp_path / "next"
    replacement.write_bytes(b"never sent")
    rename = os.rename

    def publish_before_claim(src: Any, dst: Any, **kwargs: Any) -> None:
        replacement.replace(source)
        rename(src, dst, **kwargs)
        if refill:
            source.write_bytes(b"later publication")

    monkeypatch.setattr(os, "rename", publish_before_claim)
    RequestServer._remove_once_confirmed(handle, source)
    saved = list(tmp_path.glob(CLAIM_PREFIX + "*/payload"))
    if refill:
        assert source.read_bytes() == b"later publication"
        assert len(saved) == 1 and saved[0].read_bytes() == b"never sent"
        server = object.__new__(RequestServer)
        server.export_dir = tmp_path
        assert server._export_path(str(saved[0]), directory=False) is None
        assert server._export_path(str(saved[0].relative_to(tmp_path)), directory=False) is None
        assert CLAIM_PREFIX.encode() not in server._listing(tmp_path, True, None)
    else:
        assert source.read_bytes() == b"never sent"
        assert not saved


def test_take_leaves_file_with_an_open_writer(tmp_path: Path) -> None:
    source = tmp_path / "payload"
    source.write_bytes(b"sent")
    handle = confirmed(source)
    with source.open("r+b") as writer:
        RequestServer._remove_once_confirmed(handle, source)
        writer.write(b"next")
    assert source.read_bytes() == b"next"


def test_lease_break_preserves_file_and_signal_handling(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "payload"
    source.write_bytes(b"sent")
    handle = confirmed(source)
    action = signal.getsignal(signal.SIGIO)
    mask = signal.pthread_sigmask(signal.SIG_BLOCK, set())
    rename = os.rename
    breaks = []

    def open_for_write_before_claim(src: Any, dst: Any, **kwargs: Any) -> None:
        with pytest.raises(BlockingIOError):
            os.close(os.open(source, os.O_WRONLY | os.O_NONBLOCK))
        breaks.append(True)
        rename(src, dst, **kwargs)

    monkeypatch.setattr(os, "rename", open_for_write_before_claim)
    RequestServer._remove_once_confirmed(handle, source)
    assert breaks and source.read_bytes() == b"sent"
    assert signal.getsignal(signal.SIGIO) == action
    assert signal.pthread_sigmask(signal.SIG_BLOCK, set()) == mask


def test_claim_survives_parent_rename(tmp_path: Path) -> None:
    parent = tmp_path / "published"
    parent.mkdir()
    source = parent / "data"
    source.write_text("sent")
    with claim_path(source, source.stat()) as remove:
        assert remove is not None
        parent.rename(tmp_path / "old")
        parent.mkdir()
        source.write_text("unsent")
        remove()
    assert source.read_text() == "unsent"
    assert not list((tmp_path / "old").iterdir())


def test_interrupted_claim_keeps_a_recoverable_named_file(tmp_path: Path) -> None:
    source = tmp_path / "file.bin"
    source.write_bytes(b"preserve")
    script = """from pathlib import Path
import os, sys
from ssync.space_sync.claim import claim_path
source = Path(sys.argv[1])
with claim_path(source, source.stat()) as remove:
    assert remove is not None
    os._exit(23)
"""
    process = subprocess.run(
        [sys.executable, "-c", script, str(source)],
        env={**os.environ, "PYTHONPATH": str(Path(claim.__file__).parents[2])},
    )
    assert process.returncode == 23
    (saved,) = tmp_path.glob(CLAIM_PREFIX + "*/file.bin")
    assert saved.read_bytes() == b"preserve"
    assert saved.parent.stat().st_mode & 0o777 == 0o700
