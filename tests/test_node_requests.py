from __future__ import annotations

import contextlib
import json
import os
import socket
import threading
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from ssync.space_sync.endpoint import Endpoint
from ssync.space_sync.frames import Request, encode_manifest, encode_request
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.node_requests import RequestRefused
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.types import (
    ContentKind,
    MetadataType,
    ReceiverConfig,
    RequestField,
    RequestOp,
    ResultCode,
    SenderConfig,
)


def wait_for(predicate: Callable[[], bool], timeout: float = 10) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline
        time.sleep(0.02)


def make_node(root: Path, *, export: Path | None = None, **sender: object) -> Endpoint:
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
        receiver_config=ReceiverConfig(root, enable_feedback=True),
        export_dir=export,
    )


@pytest.fixture
def export(tmp_path: Path) -> Path:
    root = tmp_path / "export"
    (root / "logs" / "old").mkdir(parents=True)
    (root / "logs" / "a.bin").write_bytes(os.urandom(3000))
    (root / "logs" / "b.txt").write_bytes(b"hello")
    (root / "logs" / "old" / "c.bin").write_bytes(b"c" * 10)
    (root / "top.bin").write_bytes(b"t" * 7)
    (root / ".ssync-hidden").write_bytes(b"x")
    (root / "outside-link").symlink_to(tmp_path)
    return root


@pytest.fixture
def link(tmp_path: Path, export: Path) -> Iterator[tuple[Endpoint, Endpoint]]:
    """A spacecraft that exports a directory and a ground station, peered."""
    with (
        make_node(tmp_path / "craft-in", export=export, max_data_rate_bps=8_000_000) as craft,
        make_node(tmp_path / "ground-in") as ground,
    ):
        craft.set_peer("127.0.0.1", ground.bind_port)
        ground.set_peer("127.0.0.1", craft.bind_port)
        yield craft, ground


def received(ground: Endpoint, name: str) -> Path:
    assert ground.receiver is not None
    return ground.receiver.config.output_dir / name


def test_list_returns_regular_files_without_following_links(
    link: tuple[Endpoint, Endpoint],
) -> None:
    _, ground = link
    paths = {entry["path"] for entry in ground.requests.list_files()}
    assert paths == {"logs/a.bin", "logs/b.txt", "logs/old/c.bin", "top.bin"}
    shallow = ground.requests.list_files("logs", recursive=False)
    assert {entry["path"] for entry in shallow} == {"logs/a.bin", "logs/b.txt"}
    assert all(set(entry) == {"path", "size", "mtime_ns"} for entry in shallow)
    assert [e["path"] for e in ground.requests.list_files(pattern="*.bin")] == [
        "logs/a.bin",
        "logs/old/c.bin",
        "top.bin",
    ]
    # The listing is handed to the requester, never published as a file.
    assert not any(received(ground, "").glob("reply-*"))
    for missing in ("nope", "outside-link", "../export"):
        with pytest.raises(RequestRefused) as refused:
            ground.requests.list_files(missing)
        assert refused.value.result in {ResultCode.NOT_FOUND, ResultCode.BAD_REQUEST}


def test_get_delivers_the_file_and_refuses_what_is_not_exported(
    link: tuple[Endpoint, Endpoint], export: Path
) -> None:
    _, ground = link
    ground.requests.get("logs/a.bin")
    wait_for(lambda: received(ground, "logs/a.bin").exists())
    assert received(ground, "logs/a.bin").read_bytes() == (export / "logs/a.bin").read_bytes()
    ground.requests.get("top.bin", save_as="saved/top-copy.bin")
    wait_for(lambda: received(ground, "saved/top-copy.bin").exists())
    for path in ("missing.bin", "outside-link", "../secret", "logs"):
        with pytest.raises(RequestRefused) as refused:
            ground.requests.get(path)
        assert refused.value.result == ResultCode.NOT_FOUND


def test_get_now_preempts_the_current_file_which_then_resumes(
    link: tuple[Endpoint, Endpoint], tmp_path: Path, export: Path
) -> None:
    craft, ground = link
    big = tmp_path / "big.bin"
    big.write_bytes(os.urandom(2_000_000))  # about 2 s at 8 Mbit/s
    session = craft.session_for(("127.0.0.1", ground.bind_port))
    streaming = session.submit(big, remote_name="big.bin")
    wait_for(lambda: streaming.cursor > 200, timeout=5)
    ground.requests.get("logs/a.bin", now=True)
    wait_for(lambda: received(ground, "logs/a.bin").exists())
    assert not streaming.primary_done.is_set()  # the small file overtook it
    result = streaming.wait(20)
    assert result.outcome == "verified_complete"
    # The interrupted file resumed where it was: no chunk went out twice.
    assert streaming.primary_chunks == streaming.manifest.total_chunks
    assert received(ground, "big.bin").read_bytes() == big.read_bytes()


def test_cancel_and_queue_info(link: tuple[Endpoint, Endpoint], tmp_path: Path) -> None:
    craft, ground = link
    big = tmp_path / "big.bin"
    big.write_bytes(os.urandom(3_000_000))
    session = craft.session_for(("127.0.0.1", ground.bind_port))
    streaming = session.submit(big, remote_name="big.bin")
    queue = ground.requests.queue_info()
    assert [entry["path"] for entry in queue] == ["big.bin"]
    assert queue[0]["transfer_id"] == streaming.manifest.transfer_id.hex()
    ground.requests.cancel(path="big.bin")
    assert streaming.wait(5).outcome == "cancelled"
    with pytest.raises(RequestRefused) as refused:
        ground.requests.cancel(path="big.bin")
    assert refused.value.result == ResultCode.NOT_FOUND


def test_repeated_request_does_no_new_work(link: tuple[Endpoint, Endpoint]) -> None:
    craft, ground = link
    raw = encode_request(
        Request(b"\x42" * 16, int(RequestOp.GET), fields={int(RequestField.PATH): b"top.bin"})
    )
    assert ground.sock is not None
    for _ in range(3):
        ground.sock.sendto(raw, ("127.0.0.1", craft.bind_port))
    wait_for(lambda: received(ground, "top.bin").exists())
    session = craft.session_if_open(("127.0.0.1", ground.bind_port))
    assert session is not None and len(session.handles) == 1


@pytest.mark.parametrize("op", [RequestOp.DELETE, RequestOp.TAKE])
def test_delete_and_take_are_refused_unless_the_node_allows_them(
    link: tuple[Endpoint, Endpoint], export: Path, op: RequestOp
) -> None:
    _, ground = link
    with pytest.raises(RequestRefused) as refused:
        ground.requests.ask(op, {int(RequestField.PATH): b"top.bin"})
    assert refused.value.result == ResultCode.NOT_PERMITTED
    assert (export / "top.bin").exists()


@pytest.fixture
def deleting_link(tmp_path: Path, export: Path) -> Iterator[tuple[Endpoint, Endpoint]]:
    """As ``link``, with a spacecraft that lets its peer delete and take."""
    craft = make_node(tmp_path / "craft-in", export=export, max_data_rate_bps=8_000_000)
    craft.allow_delete = True
    with craft, make_node(tmp_path / "ground-in") as ground:
        craft.set_peer("127.0.0.1", ground.bind_port)
        ground.set_peer("127.0.0.1", craft.bind_port)
        yield craft, ground


def test_delete_removes_one_exported_file(
    deleting_link: tuple[Endpoint, Endpoint], export: Path, tmp_path: Path
) -> None:
    _, ground = deleting_link
    ground.requests.delete("logs/b.txt")
    assert not (export / "logs" / "b.txt").exists()
    assert (export / "logs" / "a.bin").exists()
    # Nothing outside the export, no directories, and nothing that is not there.
    for path in ("outside-link", "logs", "../export/top.bin", "missing.bin"):
        with pytest.raises(RequestRefused) as refused:
            ground.requests.delete(path)
        assert refused.value.result in {ResultCode.NOT_FOUND, ResultCode.BAD_REQUEST}
    assert (export / "logs").is_dir() and (export / "top.bin").exists() and tmp_path.exists()


def test_take_removes_the_file_only_after_it_has_arrived(
    deleting_link: tuple[Endpoint, Endpoint], export: Path
) -> None:
    _, ground = deleting_link
    payload = (export / "logs" / "a.bin").read_bytes()
    ground.requests.take("logs/a.bin")
    wait_for(lambda: received(ground, "logs/a.bin").exists())
    assert received(ground, "logs/a.bin").read_bytes() == payload
    wait_for(lambda: not (export / "logs" / "a.bin").exists())


@pytest.mark.parametrize("case", ["unconfirmed", "changed", "preserved_mtime", "confirmed"])
def test_a_taken_file_is_removed_only_when_confirmed_and_unchanged(
    tmp_path: Path, case: str
) -> None:
    from types import SimpleNamespace

    from ssync.space_sync.node_requests import RequestServer
    from ssync.space_sync.storage import file_identity

    source = tmp_path / "taken.bin"
    source.write_bytes(b"first")
    version = os.lstat(source)
    if case == "changed":
        source.write_bytes(b"written again while it was being sent")
    if case == "preserved_mtime":
        source.write_bytes(b"other")
        os.utime(source, ns=(version.st_atime_ns, version.st_mtime_ns))
        assert source.stat().st_ctime_ns != version.st_ctime_ns
    over = threading.Event()
    over.set()

    def ended(completed: bool, **more: object) -> SimpleNamespace:
        result = SimpleNamespace(completed=completed)
        return SimpleNamespace(done=over, carried=False, wait=lambda: result, **more)

    handle = ended(case != "unconfirmed", identity=file_identity(version))
    if case == "confirmed":
        # Cut short by silence, then carried on: the attempt that finished it counts.
        handle = ended(False, successor=handle)
        handle.carried, handle.resumed = True, over
    RequestServer._remove_once_confirmed(handle, source)  # type: ignore[arg-type]
    assert source.exists() == (case != "confirmed")


def test_node_without_export_refuses_list_and_get(tmp_path: Path) -> None:
    with make_node(tmp_path / "a") as a, make_node(tmp_path / "b") as b:
        b.set_peer("127.0.0.1", a.bind_port)
        a.set_peer("127.0.0.1", b.bind_port)
        for ask in (lambda: b.requests.list_files(), lambda: b.requests.get("x")):
            with pytest.raises(RequestRefused) as refused:
                ask()
            assert refused.value.result == ResultCode.NOT_SUPPORTED


def test_unrequested_listing_is_refused(link: tuple[Endpoint, Endpoint], tmp_path: Path) -> None:
    craft, ground = link
    fake = tmp_path / "fake.jsonl"
    fake.write_bytes(b'{"path": "x"}\n')
    session = craft.session_for(("127.0.0.1", ground.bind_port))
    handle = session.submit(
        fake,
        remote_name="reply-fake.jsonl",
        metadata={
            int(MetadataType.IN_REPLY_TO): b"\x07" * 16,
            int(MetadataType.CONTENT_KIND): bytes([ContentKind.DIRECTORY_LISTING]),
        },
    )
    result = handle.wait(5)
    assert result.outcome == "refused" and result.reason == "not_permitted"
    assert not received(ground, "reply-fake.jsonl").exists()


def test_peer_lock_drops_other_senders(link: tuple[Endpoint, Endpoint]) -> None:
    _, ground = link
    manifest = TransferManifest.from_bytes(raw=b"abc", file_name="intruder.bin", chunk_size=2)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as stranger:
        stranger.sendto(encode_manifest(manifest), ("127.0.0.1", ground.bind_port))
    wait_for(lambda: ground.foreign_datagrams == 1)
    assert ground.receiver is not None and not ground.receiver._transfers


def test_requests_are_no_ops_when_the_return_path_is_down(
    link: tuple[Endpoint, Endpoint], tmp_path: Path
) -> None:
    craft, ground = link
    craft.set_peer("127.0.0.2", ground.bind_port)  # craft now hears nothing from ground
    big = tmp_path / "big.bin"
    big.write_bytes(os.urandom(400_000))
    session = craft.session_for(("127.0.0.1", ground.bind_port))
    streaming = session.submit(big, remote_name="big.bin")
    with pytest.raises(TimeoutError):
        ground.requests.get("top.bin", now=True, timeout=1)
    wait_for(lambda: streaming.primary_done.is_set())
    assert [handle.manifest.file_name for handle in session.live_handles()] in ([], ["big.bin"])
    assert not received(ground, "top.bin").exists()
    session.cancel_transfer(streaming)


def test_ground_lists_the_peer_automatically_once_the_link_is_two_way(
    tmp_path: Path, export: Path
) -> None:
    listings: list[list[dict[str, object]]] = []
    with make_node(tmp_path / "craft-in", export=export) as craft:
        ground = Endpoint(
            "127.0.0.1",
            0,
            sender=SpaceSyncSender(SenderConfig(chunk_size=1000, feedback_wait_s=0.3)),
            receiver_config=ReceiverConfig(tmp_path / "ground-in", enable_feedback=True),
            auto_list=True,
            on_peer_listing=listings.append,
        )
        with ground:
            craft.set_peer("127.0.0.1", ground.bind_port)
            ground.set_peer("127.0.0.1", craft.bind_port)
            payload = tmp_path / "pass.bin"
            payload.write_bytes(os.urandom(300_000))
            session = craft.session_for(("127.0.0.1", ground.bind_port))
            assert session.submit(payload).wait(20).outcome == "verified_complete"
            wait_for(lambda: bool(listings), timeout=15)
            assert ground.peer_listing == listings[0]
            assert {e["path"] for e in listings[0]} >= {"logs/a.bin", "top.bin"}


def test_idle_link_is_detected_and_listed_with_no_transfers(tmp_path: Path, export: Path) -> None:
    listings: list[list[dict[str, object]]] = []
    with make_node(tmp_path / "craft-in", export=export) as craft:
        ground = Endpoint(
            "127.0.0.1",
            0,
            sender=SpaceSyncSender(SenderConfig(chunk_size=1000, feedback_wait_s=0.3)),
            receiver_config=ReceiverConfig(tmp_path / "ground-in", enable_feedback=True),
            auto_list=True,
            on_peer_listing=listings.append,
            idle_beacon_interval_s=0.5,
        )
        with ground:
            craft.set_peer("127.0.0.1", ground.bind_port)
            ground.set_peer("127.0.0.1", craft.bind_port)
            wait_for(lambda: bool(listings), timeout=10)
    assert {e["path"] for e in listings[0]} >= {"logs/a.bin", "top.bin"}


def test_idle_beacon_interval_must_fit_the_two_way_window() -> None:
    with pytest.raises(ValueError, match="below"):
        Endpoint("127.0.0.1", 0, sender=SpaceSyncSender(), idle_beacon_interval_s=6)


def test_an_empty_file_is_not_held_back_by_a_higher_priority_one(tmp_path: Path) -> None:
    big, empty = tmp_path / "big.bin", tmp_path / "empty.bin"
    big.write_bytes(os.urandom(200_000))
    empty.touch()
    sender = SpaceSyncSender(
        SenderConfig(chunk_size=1000, auto_feedback_discovery=False, max_data_rate_bps=8_000)
    )
    with sender.open_session("127.0.0.1", 9) as session:
        slow = session.submit(big, priority=10)
        nothing = session.submit(empty)
        assert nothing.wait_primary(2)  # the slow file would take 200 s
        assert not slow.primary_done.is_set()
        session.cancel_transfer(slow)


def test_a_background_listing_is_not_held_up_by_a_file_being_sent(
    link: tuple[Endpoint, Endpoint], tmp_path: Path
) -> None:
    craft, ground = link
    big = tmp_path / "big.bin"
    big.write_bytes(os.urandom(2_000_000))  # about 2 s at 8 Mbit/s
    session = craft.session_for(("127.0.0.1", ground.bind_port))
    streaming = session.submit(big, remote_name="big.bin")
    wait_for(lambda: streaming.cursor > 200, timeout=5)
    # Asked for as an automatic refresh is: without "now".
    listing = ground.requests.list_files(timeout=5)
    assert not streaming.primary_done.is_set()  # it did not wait for the file
    assert {entry["path"] for entry in listing} >= {"logs/a.bin", "top.bin"}
    assert streaming.wait(20).outcome == "verified_complete"
    assert received(ground, "big.bin").read_bytes() == big.read_bytes()


@contextlib.contextmanager
def slow_link(tmp_path: Path, **craft_sender: object) -> Iterator[tuple[Endpoint, Endpoint]]:
    """A link on which the craft's listing takes many seconds to send."""
    export = tmp_path / "wide-export"
    export.mkdir()
    for index in range(200):
        (export / f"file-{index:03}.bin").write_bytes(b"x")
    with (
        # One chunk a second.
        make_node(
            tmp_path / "craft-in", export=export, max_data_rate_bps=8_000, **craft_sender
        ) as craft,
        make_node(tmp_path / "ground-in") as ground,
    ):
        craft.set_peer("127.0.0.1", ground.bind_port)
        ground.set_peer("127.0.0.1", craft.bind_port)
        yield craft, ground


def _reply_parts(ground: Endpoint) -> list[Path]:
    return list((received(ground, "") / ".ssync-state").glob(".*.part"))


def _replies_being_sent(craft: Endpoint, ground: Endpoint) -> list[str]:
    session = craft.session_if_open(("127.0.0.1", ground.bind_port))
    return [h.manifest.file_name for h in session.live_handles()] if session else []


def test_a_listing_given_up_on_is_dropped_at_both_ends(tmp_path: Path) -> None:
    # The craft repeats its offer only every 10 s, so it is the ground's own
    # notice that ends this within the time allowed.
    with slow_link(tmp_path) as (craft, ground):
        receiver = ground.receiver
        assert receiver is not None
        with pytest.raises(TimeoutError, match="did not arrive"):
            ground.requests.list_files(timeout=1.5)
        # The ground keeps nothing of it, and the craft stops sending it.
        wait_for(lambda: receiver.active_transfer_count() == 0, timeout=3)
        wait_for(lambda: not _reply_parts(ground), timeout=3)
        wait_for(lambda: not _replies_being_sent(craft, ground), timeout=3)
        session = craft.session_if_open(("127.0.0.1", ground.bind_port))
        assert session is not None
        assert [h.wait(1).outcome for h in session.handles] == ["refused"]


def test_a_listing_still_offered_after_its_request_ended_is_dropped(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """The requester's own notice is best effort; a repeat of the offer settles it."""
    with slow_link(tmp_path, periodic_metadata_interval_s=0.2) as (craft, ground):
        receiver = ground.receiver
        assert receiver is not None
        monkeypatch.setattr(receiver, "discard_reply", lambda token: 0)
        with pytest.raises(TimeoutError, match="did not arrive"):
            ground.requests.list_files(timeout=1.5)
        wait_for(lambda: receiver.active_transfer_count() == 0, timeout=3)
        wait_for(lambda: not _reply_parts(ground), timeout=3)
        wait_for(lambda: not _replies_being_sent(craft, ground), timeout=3)


def test_a_partly_received_listing_is_not_kept_across_a_restart(tmp_path: Path) -> None:
    with slow_link(tmp_path) as (_, ground):
        _check_listing_dropped_at_restart(ground, tmp_path)


def _check_listing_dropped_at_restart(ground: Endpoint, tmp_path: Path) -> None:
    assert ground.receiver is not None
    outcome: list[BaseException] = []

    def ask() -> None:
        try:
            ground.requests.list_files(timeout=4)
        except TimeoutError as exc:
            outcome.append(exc)

    asking = threading.Thread(target=ask)
    asking.start()
    try:
        wait_for(lambda: bool(_reply_parts(ground)), timeout=3)
        ground.stop()
        journal = tmp_path / "ground-in" / ".ssync-state" / "journal.json"
        held = json.loads(journal.read_text())["transfers"]
        assert [entry["manifest"]["file_name"].startswith("reply-") for entry in held] == [True]
        with make_node(tmp_path / "ground-in") as restarted:
            assert restarted.receiver is not None
            assert restarted.receiver.active_transfer_count() == 0
            assert not _reply_parts(restarted)
            assert json.loads(journal.read_text())["transfers"] == []
    finally:
        asking.join(10)
    assert len(outcome) == 1


def test_a_take_never_removes_a_file_other_than_the_one_sent(tmp_path: Path) -> None:
    # Two files asked for under one name. The second request must not join the
    # first one's transfer: confirming the first would then remove the second,
    # which was never sent.
    export = tmp_path / "export"
    export.mkdir()
    (export / "first.bin").write_bytes(os.urandom(6000))
    (export / "second.bin").write_bytes(os.urandom(6000))
    second = (export / "second.bin").read_bytes()
    craft = make_node(tmp_path / "craft-in", export=export, max_data_rate_bps=16_000)
    craft.allow_delete = True
    with craft, make_node(tmp_path / "ground-in") as ground:
        craft.set_peer("127.0.0.1", ground.bind_port)
        ground.set_peer("127.0.0.1", craft.bind_port)
        ground.requests.take("first.bin", save_as="log.bin")
        session = craft.session_for(("127.0.0.1", ground.bind_port))
        wait_for(lambda: session.find_live("log.bin") is not None)
        in_flight = session.find_live("log.bin")
        # Asking again for the file that is going joins it, and changes nothing.
        ground.requests.take("first.bin", save_as="log.bin")
        assert session.find_live("log.bin") is in_flight
        # The other file is told "not yet" until the name is free, then sent.
        ground.requests.take("second.bin", save_as="log.bin")
        # The first was confirmed and taken asynchronously once its handle settled.
        wait_for(lambda: not (export / "first.bin").exists(), timeout=10)
        assert (export / "second.bin").read_bytes() == second  # not removed with it
        wait_for(lambda: not (export / "second.bin").exists(), timeout=30)
    # What arrived last is the second file itself: it was sent, not just removed.
    assert received(ground, "log.bin").read_bytes() == second


def test_a_transfer_is_joined_only_by_a_request_for_the_same_file(tmp_path: Path) -> None:
    from types import SimpleNamespace

    from ssync.space_sync.node_requests import _is_sending
    from ssync.space_sync.sender_session import file_identity

    one, other = tmp_path / "one.bin", tmp_path / "other.bin"
    one.write_bytes(b"one")
    other.write_bytes(b"other")
    sending = SimpleNamespace(source=one.resolve(), identity=file_identity(one.stat()))
    assert _is_sending(sending, one)
    assert not _is_sending(sending, other)
    one.write_bytes(b"written again since")  # no longer the version being sent
    assert not _is_sending(sending, one)
    assert not _is_sending(sending, tmp_path / "gone.bin")


def test_many_gets_at_once_do_not_keep_a_listing_waiting(tmp_path: Path) -> None:
    # More files asked for than the session holds. They wait their turn on a
    # worker of their own, with a place kept free, so a listing still gets out.
    export = tmp_path / "export"
    export.mkdir()
    for index in range(10):
        (export / f"file-{index}.bin").write_bytes(os.urandom(8000))
    with (
        make_node(
            tmp_path / "craft-in", export=export, max_data_rate_bps=64_000, max_live_files=4
        ) as craft,
        make_node(tmp_path / "ground-in") as ground,
    ):
        craft.set_peer("127.0.0.1", ground.bind_port)
        ground.set_peer("127.0.0.1", craft.bind_port)
        for index in range(10):  # ten seconds of sending in all
            ground.requests.get(f"file-{index}.bin")
        session = craft.session_for(("127.0.0.1", ground.bind_port))
        wait_for(lambda: len(session.live_handles()) == 3)  # one of the four places kept free
        started = time.monotonic()
        listed = ground.requests.list_files()
        assert len(listed) == 10 and time.monotonic() - started < 5
        assert any(not received(ground, f"file-{index}.bin").exists() for index in range(10))
        wait_for(lambda: all(received(ground, f"file-{i}.bin").exists() for i in range(10)), 40)


def test_dot_names_are_not_offered_to_the_peer(tmp_path: Path) -> None:
    # A writer stages a file under a dot-name and renames it when done, so the
    # peer must not be able to list or fetch it half written.
    export = tmp_path / "export"
    (export / ".staging").mkdir(parents=True)
    (export / "ready.bin").write_bytes(b"ready")
    (export / ".half-written.bin").write_bytes(b"half")
    (export / ".staging" / "inner.bin").write_bytes(b"inner")
    with (
        make_node(tmp_path / "craft-in", export=export) as craft,
        make_node(tmp_path / "ground-in") as ground,
    ):
        craft.set_peer("127.0.0.1", ground.bind_port)
        ground.set_peer("127.0.0.1", craft.bind_port)
        assert {entry["path"] for entry in ground.requests.list_files()} == {"ready.bin"}
        for hidden in (".half-written.bin", ".staging/inner.bin"):
            with pytest.raises(RequestRefused) as refused:
                ground.requests.get(hidden)
            assert refused.value.result == ResultCode.NOT_FOUND


def test_busy_at_deadline_remains_a_file_refusal(
    link: tuple[Endpoint, Endpoint], monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync.frames import (
        decode_frame,
        decode_request,
        decode_status,
        encode_request_result,
    )

    _, asking = link

    def busy(raw: bytes, peer: tuple[str, int]) -> None:
        request = decode_request(decode_frame(raw).payload)
        status = decode_status(
            decode_frame(encode_request_result(request.token, ResultCode.BUSY)).payload
        )
        asking.requests.resolve(status)

    monkeypatch.setattr(asking, "send_control", busy)
    with pytest.raises(RequestRefused) as refusal:
        asking.requests.get("first", timeout=0.15)
    assert refusal.value.result == ResultCode.BUSY


def test_verified_listing_after_busy_is_still_accepted(
    link: tuple[Endpoint, Endpoint], monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync.frames import (
        decode_frame,
        decode_request,
        decode_status,
        encode_request_result,
    )
    from ssync.space_sync.types import ContentKind

    _, asking = link

    def answer(raw: bytes, peer: tuple[str, int]) -> None:
        token = decode_request(decode_frame(raw).payload).token
        asking.requests.resolve(
            decode_status(decode_frame(encode_request_result(token, ResultCode.BUSY)).payload)
        )
        asking.requests.deliver(token, ContentKind.DIRECTORY_LISTING, b'{"path":"second"}')

    monkeypatch.setattr(asking, "send_control", answer)
    assert asking.requests.list_files(timeout=0.2) == [{"path": "second"}]
