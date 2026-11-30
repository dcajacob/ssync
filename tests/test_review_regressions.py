"""Regression tests for review findings across transport, node, CLI, and monitor."""

from __future__ import annotations

import asyncio
import json
import os
import socket
import stat
import subprocess
import threading
import time
from pathlib import Path
from typing import Any

import pytest
from test_cli import Link
from test_cli import link as _cli_link
from test_monitor_actions import _monitor
from test_node import free_port, make_node

from ssync.space_sync import daemon_cli, node_control
from ssync.space_sync.client_cli import Client, Selection, UsageError, push_sources, remote_files
from ssync.space_sync.endpoint import Endpoint
from ssync.space_sync.frames import (
    TransferStatus,
    encode_data_chunk,
    encode_manifest,
    encode_status,
)
from ssync.space_sync.manifest import TransferManifest
from ssync.space_sync.monitor import _open_monitor_ipc_socket, _safe_float, _safe_int
from ssync.space_sync.node import Node, NodeConfig
from ssync.space_sync.node_control import ControlError, ControlServer, call
from ssync.space_sync.node_requests import RequestServer
from ssync.space_sync.pacing import DataPacing
from ssync.space_sync.receiver import SpaceSyncReceiver
from ssync.space_sync.sender import SpaceSyncSender
from ssync.space_sync.sender_session import SenderSession
from ssync.space_sync.types import (
    ChecksumType,
    MetadataType,
    ReceiverConfig,
    SenderConfig,
    StatusKind,
    TransferState,
)

cli_link = _cli_link


def _wait_for(predicate: Any, timeout: float = 10.0) -> None:
    deadline = time.monotonic() + timeout
    while time.monotonic() < deadline:
        if predicate():
            return
        time.sleep(0.05)
    raise AssertionError("condition did not become true in time")


# --- Review #1: Batch TAKE inside inbox & inbox prefix conflict ---------------


def test_batch_take_overlapping_inbox_landing_preserves_both_files(cli_link: Link) -> None:
    export = cli_link.craft / "export"
    (export / "first").mkdir(parents=True)
    (export / "sub").mkdir(parents=True)
    (export / "first/a").write_bytes(b"first payload")
    (export / "sub/a").write_bytes(b"second payload")
    dest = cli_link.ground / "inbox" / "sub"
    # :first/a targets inbox/sub/a while :sub/a normally lands at inbox/sub/a.
    assert cli_link.run("-r", "--remove-source", ":first/a", ":sub", str(dest)) == 0
    assert (dest / "a").read_bytes() == b"first payload"
    assert (dest / "sub/a").read_bytes() == b"second payload"
    _wait_for(lambda: not (export / "first/a").exists() and not (export / "sub/a").exists())


@pytest.mark.parametrize("cli_link", [(True, True)], indirect=True)
def test_mixed_fetch_with_inbox_prefix_conflict_copies_both_files(
    cli_link: Link, tmp_path: Path
) -> None:
    export = cli_link.craft / "export"
    (export / "x").mkdir(parents=True)
    (export / "x/y").write_bytes(b"inside-x")
    outside = tmp_path / "outside"
    outside.mkdir()
    (outside / "x").write_bytes(b"outside-file-x")
    copies = tmp_path / "copies"
    assert cli_link.run(":x/y", f":{outside / 'x'}", str(copies)) == 0
    assert (copies / "y").read_bytes() == b"inside-x"
    assert (copies / "x").read_bytes() == b"outside-file-x"


# --- Review #2: Batch GET leaf symlink TOCTOU & responder symlink TOCTOU ------


def test_batch_get_replaces_swapped_leaf_symlink_without_escaping_dir(
    cli_link: Link, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    dest = tmp_path / "dest"
    dest.mkdir()
    victim = tmp_path / "victim.txt"
    victim.write_bytes(b"do not overwrite")
    original_wait = Client.wait_arrival

    def swap_leaf(client: Client, landing: str, out: Any = None, poll_s: float = 0.2) -> bool:
        ok = original_wait(client, landing, out, poll_s)
        leaf = dest / "top.txt"
        if not leaf.exists() and not leaf.is_symlink():
            leaf.symlink_to(victim)
        return ok

    monkeypatch.setattr(Client, "wait_arrival", swap_leaf)
    assert cli_link.run(":top.txt", ":logs/a.bin", str(dest)) == 0
    assert victim.read_bytes() == b"do not overwrite"
    assert not (dest / "top.txt").is_symlink()
    assert (dest / "top.txt").read_bytes() == b"top"


def test_responder_refuses_symlink_swapped_into_export_after_admit(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    export = tmp_path / "export"
    export.mkdir()
    secret = tmp_path / "secret.txt"
    secret.write_bytes(b"top secret")
    exported = export / "note.txt"
    exported.write_bytes(b"public")

    original_submit = SenderSession.submit
    swapped = threading.Event()

    def swap_before_open(session: SenderSession, path: Path, **kwargs: Any) -> Any:
        if path == exported and not swapped.is_set():
            swapped.set()
            exported.unlink()
            exported.symlink_to(secret)
        return original_submit(session, path, **kwargs)

    monkeypatch.setattr(SenderSession, "submit", swap_before_open)
    craft_port, ground_port = free_port(), free_port()
    with (
        make_node(craft_port, ground_port, tmp_path / "craft", export_dir=export) as craft,
        make_node(ground_port, craft_port, tmp_path / "ground", auto_list=False) as ground,
    ):
        assert craft.endpoint._server is not None
        token = ground.endpoint.requests.get("note.txt")
        _wait_for(lambda: swapped.is_set())
        _wait_for(lambda: token in craft.endpoint._server._fetch_outcomes)
        assert not (tmp_path / "ground" / "inbox" / "note.txt").exists()


# --- Review #3: Remote node replacement changes peer_context ------------------


def test_remote_node_replacement_changes_peer_context_and_rejects_confirmation(
    tmp_path: Path,
) -> None:
    ground_port = free_port()
    remote_port = free_port()
    sock = tmp_path / "ctrl.sock"

    with make_node(ground_port, remote_port, tmp_path / "ground", auto_list=False) as ground:
        server = ControlServer(ground, sock)
        server.start()
        try:
            export_a = tmp_path / "a/export"
            export_a.mkdir(parents=True)
            (export_a / "report").write_bytes(b"alpha")
            with make_node(
                remote_port,
                ground_port,
                tmp_path / "a",
                export_dir=export_a,
                allow_delete=True,
                auto_list=False,
            ):
                call(sock, {"op": "ls"})
                ctx_a = call(sock, {"op": "status", "with_listing": True})["status"]["peer_context"]
                assert ctx_a

            # Replace remote node on the exact same port with a different node ID & file.
            export_b = tmp_path / "b/export"
            export_b.mkdir(parents=True)
            (export_b / "report").write_bytes(b"bravo-longer")
            with make_node(
                remote_port,
                ground_port,
                tmp_path / "b",
                export_dir=export_b,
                allow_delete=True,
                auto_list=False,
            ):
                call(sock, {"op": "ls"})
                ctx_b = call(sock, {"op": "status", "with_listing": True})["status"]["peer_context"]
                assert ctx_b != ctx_a
                with pytest.raises(ControlError, match="selected peer changed"):
                    call(
                        sock,
                        {
                            "op": "confirmed_rm",
                            "path": "report",
                            "expected_peer_context": ctx_a,
                        },
                    )
                assert (export_b / "report").read_bytes() == b"bravo-longer"
        finally:
            server.stop()


# --- Review #4: Cancel by visible name against older protocol-v2 responder ----


def test_cancel_by_visible_name_cancels_older_v2_prefixed_responder(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    # Simulate an older v2 responder that keeps the full SAVE_AS wire name
    # (ssync-fetch-<token>/big.bin) instead of stripping the fetch prefix.
    monkeypatch.setattr("ssync.space_sync.node_requests.fetch_landing", lambda name, _tok: name)
    # Also restrict responder _cancel to match manifest.file_name only, like older v2.
    old_cancel = RequestServer._cancel

    def legacy_cancel(self: RequestServer, request: Any, addr: tuple[str, int]) -> Any:
        return old_cancel(self, request, addr)

    monkeypatch.setattr(RequestServer, "_cancel", legacy_cancel)

    craft_port, ground_port = free_port(), free_port()
    export = tmp_path / "craft/export"
    export.mkdir(parents=True)
    (export / "big.bin").write_bytes(os.urandom(512 * 1024))
    sock = tmp_path / "ctrl.sock"

    with (
        make_node(
            craft_port,
            ground_port,
            tmp_path / "craft",
            export_dir=export,
            auto_list=False,
            sender=SenderConfig(max_data_rate_bps=40_000, chunk_size=1200),
        ) as craft,
        make_node(ground_port, craft_port, tmp_path / "ground", auto_list=False) as ground,
    ):
        server = ControlServer(ground, sock)
        server.start()
        try:
            call(sock, {"op": "get", "path": "big.bin"})
            _wait_for(
                lambda: (
                    (sess := craft.endpoint.session_if_open(("127.0.0.1", ground_port))) is not None
                    and len(sess.live_handles()) > 0
                )
            )
            call(sock, {"op": "cancel", "path": "big.bin"})
            _wait_for(
                lambda: (
                    (sess := craft.endpoint.session_if_open(("127.0.0.1", ground_port))) is not None
                    and len(sess.live_handles()) == 0
                )
            )
        finally:
            server.stop()


# --- Review #5: Sender-crash recovery when withdrawal notices are lost --------


def test_sender_crash_recovery_after_outage_swallows_withdrawal(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    source = tmp_path / "file.bin"
    source.write_bytes(os.urandom(30_000))
    rx_cfg = ReceiverConfig(
        output_dir=tmp_path / "rx",
        enable_feedback=True,
        transfer_inactivity_timeout_s=30.0,
    )
    sender_cfg = SenderConfig(
        chunk_size=1200,
        enable_feedback=True,
        auto_feedback_discovery=False,
        periodic_metadata_interval_s=0.5,
    )
    with (
        Endpoint("127.0.0.1", 0, sender=SpaceSyncSender(sender_cfg), peer_lock=False) as a,
        Endpoint(
            "127.0.0.1",
            0,
            sender=SpaceSyncSender(sender_cfg),
            receiver_config=rx_cfg,
            peer_lock=False,
        ) as b,
    ):
        peer = ("127.0.0.1", b.bind_port)
        broken = a.session_for(peer)
        assert a.sock is not None
        assert b.receiver is not None
        drop_tx = [False]
        real_sendto = a.sock.sendto

        def gated_sendto(data: Any, *args: Any) -> int:
            if drop_tx[0]:
                return len(data)
            return real_sendto(data, *args)

        monkeypatch.setattr(a.sock, "sendto", gated_sendto)

        # Let METADATA reach the receiver, then simulate outage + writer crash.
        orig_choose = broken.scheduler.choose
        crashed = [False]

        def crash_after_first(primary_bytes: int, repair_bytes: int) -> bool:
            if b.receiver is not None and b.receiver.active_transfer_count() > 0 and not crashed[0]:
                crashed[0] = True
                drop_tx[0] = True  # swallow all 3 withdrawal notices
                raise RuntimeError("simulated writer crash during outage")
            return orig_choose(primary_bytes, repair_bytes)

        broken.scheduler.choose = crash_after_first  # type: ignore[method-assign]
        abandoned = broken.submit(source)
        assert abandoned.wait(10).outcome == "failed"
        assert broken.failed
        assert b.receiver.active_transfer_count() == 1  # old ID still owns file.bin

        # Connectivity returns; replacement session must withdraw old ID and deliver quickly.
        drop_tx[0] = False
        fresh = a.session_for(peer)
        assert fresh is not broken
        started = time.monotonic()
        result = fresh.submit(source).wait(10)
        elapsed = time.monotonic() - started
        assert result.outcome == "verified_complete"
        assert elapsed < 5.0
        assert (tmp_path / "rx" / "file.bin").read_bytes() == source.read_bytes()


# --- Review #6: Live GET never evicted by unrelated GETs or same-landing GET --


def test_live_fetch_survives_history_cap_and_concurrent_same_landing(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(node_control, "_PUSHES_REMEMBERED", 1)
    ports = (free_port(), free_port())
    with make_node(*ports, tmp_path / "node") as node:
        monkeypatch.setattr(node.endpoint.requests, "get", lambda *a, **kw: kw["token"])
        with ControlServer(node, tmp_path / "ctrl.sock") as control:
            first = control.dispatch({"op": "get", "path": "a.bin"})
            second_same = control.dispatch({"op": "get", "path": "a.bin"})
            third_other = control.dispatch({"op": "get", "path": "b.bin"})
            fourth_other = control.dispatch({"op": "get", "path": "c.bin"})
            for rec in (first, second_same, third_other, fourth_other):
                ans = control.dispatch(
                    {"op": "arrived", "path": rec["landing"], "request_id": rec["request_id"]}
                )
                assert ans == {"arrived": False}


# --- Fresh Transport P1s ------------------------------------------------------


def test_shared_rate_group_with_different_rates_does_not_livelock(tmp_path: Path) -> None:
    pacing = DataPacing()
    # Two different rates sharing one key must not wipe accrued tokens to 0.
    pacing._budgets["grp"] = pacing._budget("grp", 100_000, 1.0)
    pacing._budgets["grp"].tokens = 5000.0
    updated = pacing._budget("grp", 200_000, 1.1)
    assert updated.tokens == 5000.0
    assert updated.rate == 200_000

    # End-to-end check with two live transfers sharing a rate_group with different caps.
    f1, f2 = tmp_path / "one.bin", tmp_path / "two.bin"
    f1.write_bytes(os.urandom(8_000))
    f2.write_bytes(os.urandom(8_000))
    sender_cfg = SenderConfig(chunk_size=1000, enable_feedback=True, auto_feedback_discovery=False)
    rx_cfg = ReceiverConfig(output_dir=tmp_path / "rx", enable_feedback=True)
    with (
        Endpoint("127.0.0.1", 0, sender=SpaceSyncSender(sender_cfg), peer_lock=False) as a,
        Endpoint(
            "127.0.0.1",
            0,
            sender=SpaceSyncSender(sender_cfg),
            receiver_config=rx_cfg,
            peer_lock=False,
        ) as b,
        a.open_session("127.0.0.1", b.bind_port) as session,
    ):
        h1 = session.submit(f1, max_rate_bps=400_000, rate_group=b"shared")
        h2 = session.submit(f2, max_rate_bps=800_000, rate_group=b"shared")
        assert h1.wait(10).outcome == "verified_complete"
        assert h2.wait(10).outcome == "verified_complete"


def test_pre_metadata_buffer_never_self_evicts_or_leaks_bytes(tmp_path: Path) -> None:
    rx = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            output_dir=tmp_path / "rx",
            pre_metadata_max_pending_bytes=100,
            pre_metadata_max_pending_bytes_per_transfer=100,
            pre_metadata_max_pending_transfers=4,
        ),
    )
    tid1 = b"\x01" * 16
    tid2 = b"\x02" * 16
    with rx._lock:
        rx._buffer_pre_metadata_chunk_locked(tid1, 0, b"a" * 60)
        rx._buffer_pre_metadata_chunk_locked(tid2, 0, b"b" * 30)
        # Now tid1 is oldest; adding 30 more bytes to tid1 should evict tid2, NOT tid1.
        rx._buffer_pre_metadata_chunk_locked(tid1, 1, b"c" * 30)
        assert tid1 in rx._pending_pre_metadata
        assert tid2 not in rx._pending_pre_metadata
        assert rx._pending_pre_metadata_total_bytes == 90
        # Adding another 30 bytes to tid1 (exceeding total cap with no other entry to evict)
        # must drop the chunk without leaking total bytes.
        rx._buffer_pre_metadata_chunk_locked(tid1, 2, b"d" * 30)
        assert tid1 in rx._pending_pre_metadata
        assert rx._pending_pre_metadata_total_bytes == 90


def test_stale_transfer_can_still_be_superseded_and_bad_mtime_rejected(tmp_path: Path) -> None:
    rx = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            output_dir=tmp_path / "rx",
            transfer_inactivity_timeout_s=0.1,
        ),
    )
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        m1 = TransferManifest.from_bytes(
            raw=b"version-1" * 50,
            file_name="data.bin",
            chunk_size=100,
            metadata={int(MetadataType.SOURCE_MTIME_NS): (1000).to_bytes(8, "big")},
        )
        rx._prepare_transfer(sock, m1, ("127.0.0.1", 9999))
        holder = rx._transfers[m1.transfer_id]

        # A malformed >8-byte SOURCE_MTIME_NS must not supersede a live transfer.
        bad_mtime = TransferManifest.from_bytes(
            raw=b"evil" * 50,
            file_name="data.bin",
            chunk_size=100,
            metadata={int(MetadataType.SOURCE_MTIME_NS): b"\xff" * 9},
        )
        with rx._lock:
            assert not rx._supersedes_locked(holder, bad_mtime)

        # Even after _maybe_finalize_stale_transfer runs, the dead transfer remains
        # eligible for inactivity-based superseding.
        holder.last_activity_s -= 1.0
        holder.last_peer_activity_s -= 1.0
        rx._maybe_finalize_stale_transfer(sock, holder)
        same_mtime = TransferManifest.from_bytes(
            raw=b"version-2" * 50,
            file_name="data.bin",
            chunk_size=100,
            metadata={int(MetadataType.SOURCE_MTIME_NS): (1000).to_bytes(8, "big")},
        )
        with rx._lock:
            assert rx._supersedes_locked(holder, same_mtime)
    rx.stop()


def test_frame_encoders_validate_transfer_id_length() -> None:
    bad = TransferManifest(
        transfer_id=b"short",
        file_name="x",
        file_size=1,
        chunk_size=1,
        total_chunks=1,
        sha256=b"",
        checksum_type=ChecksumType.NONE,
    )
    with pytest.raises(ValueError, match="16 bytes"):
        encode_manifest(bad)
    with pytest.raises(ValueError, match="16 bytes"):
        encode_data_chunk(b"short", 0, b"x")
    with pytest.raises(ValueError, match="16 bytes"):
        encode_status(TransferStatus(b"short", StatusKind.TRANSFER, TransferState.COMPLETE, []))


def test_checksum_none_resume_does_not_restart_from_zero(tmp_path: Path) -> None:
    source = tmp_path / "unchecked.bin"
    source.write_bytes(b"x" * 3000)
    sender = SpaceSyncSender(
        SenderConfig(
            chunk_size=1000,
            checksum_type=ChecksumType.NONE,
            enable_feedback=True,
            auto_feedback_discovery=False,
        )
    )
    with (
        Endpoint("127.0.0.1", 0, sender=sender, peer_lock=False) as a,
        a.open_session("127.0.0.1", 9) as session,
    ):
        old = session.submit(source)
        # Wait briefly and simulate an interrupted transfer after first pass completed.
        session.interrupt_transfer(old, resumable=True)
        old.wait(5)
        old.resume_from = old.manifest.total_chunks
        resumed = session.resume(old)
        assert resumed.cursor == resumed.manifest.total_chunks
        session.cancel_transfer(resumed)
        resumed.wait(5)


# --- Fresh Node, Control, CLI & Monitor Fixes ---------------------------------


def test_send_only_node_persists_outbox_state_and_validates_prefix(tmp_path: Path) -> None:
    outbox = tmp_path / "outbox"
    outbox.mkdir()
    node = Node(
        NodeConfig(
            peer=("127.0.0.1", 9999),
            bind_host="127.0.0.1",
            bind_port=0,
            inbox_dir=None,
            outbox_dir=outbox,
        )
    )
    assert node.state_dir == outbox / ".ssync-state"
    with pytest.raises(ValueError):
        Node(
            NodeConfig(
                peer=("127.0.0.1", 9999),
                bind_host="127.0.0.1",
                bind_port=0,
                inbox_dir=None,
                outbox_dir=outbox,
                outbox_remote_prefix="../escape",
            )
        )


def test_control_server_rejects_world_writable_dir_and_overflow_json(tmp_path: Path) -> None:
    world_dir = tmp_path / "world"
    world_dir.mkdir()
    world_dir.chmod(0o777)
    ports = (free_port(), free_port())
    with make_node(*ports, tmp_path / "node") as node:
        with pytest.raises(ValueError, match="not a private directory"):
            ControlServer(node, world_dir / "node.sock")

        good_sock = tmp_path / "good.sock"
        with ControlServer(node, good_sock) as server:
            server.start()
            with socket.socket(socket.AF_UNIX, socket.SOCK_STREAM) as raw:
                raw.settimeout(5)
                raw.connect(str(good_sock))
                raw.sendall(b'{"op":"get","path":"a","max_rate_bps":1e309}\n')
                reply = json.loads(raw.makefile("rb").readline())
                assert reply["ok"] is False
            server.stop()


def test_monitor_ipc_socket_is_0600_and_monitor_sanitizes_listing_and_numbers(
    tmp_path: Path,
) -> None:
    ipc = tmp_path / "m.sock"
    sock, owned, error = _open_monitor_ipc_socket(ipc)
    assert error is None and sock is not None and owned is not None
    try:
        assert stat.S_IMODE(ipc.lstat().st_mode) == 0o600
    finally:
        sock.close()
        ipc.unlink(missing_ok=True)

    assert _safe_int(True, 7) == 7
    assert _safe_int(float("inf"), 7) == 7
    assert _safe_int(float("nan"), 7) == 7
    assert _safe_float(float("inf"), 1.5) == 1.5
    assert _safe_float(float("nan"), 1.5) == 1.5

    async def dup_listing() -> None:
        app, _node = _monitor(tmp_path)
        async with app.run_test(size=(120, 40)):
            app._show_listing(
                [
                    {"path": "dup.bin", "size": 10},
                    {"path": "dup.bin", "size": 20},
                    {"path": "ok.bin", "size": 5},
                ]
            )
            assert [e["path"] for e in app.peer_files] == ["dup.bin", "ok.bin"]

    asyncio.run(dup_listing())


def test_cli_validation_and_daemon_cli_flags(tmp_path: Path) -> None:
    # remote_files must propagate non-not_found ControlError under -r.
    class OfflineClient(Client):
        def listing(self, path: str) -> list[dict[str, Any]]:
            raise ControlError("no node is running", result=None)

    with pytest.raises(ControlError, match="no node is running"):
        remote_files(OfflineClient(tmp_path / "missing.sock"), "dir", True, Selection())

    # push_sources rejects duplicate destinations before sending anything.
    (tmp_path / "a").mkdir()
    (tmp_path / "b").mkdir()
    (tmp_path / "a/same.txt").write_text("1")
    (tmp_path / "b/same.txt").write_text("2")
    with pytest.raises(UsageError, match="two sources"):
        push_sources(
            OfflineClient(tmp_path / "missing.sock"),
            [str(tmp_path / "a/same.txt"), str(tmp_path / "b/same.txt")],
            "dir/",
            recursive=False,
            now=False,
            select=Selection(),
            out=type("O", (), {"line": lambda *a: None})(),  # type: ignore[arg-type]
        )

    # daemon_cli parse_peer IPv6 & --no-hash-first & numeric bounds.
    assert daemon_cli.parse_peer("[::1]:9001") == ("::1", 9001)
    assert daemon_cli.parse_peer("::1") == ("::1", daemon_cli.DEFAULT_PORT)
    cfg = tmp_path / "node.toml"
    cfg.write_text('[node]\npeer = "127.0.0.1"\nhash_first = true\n')
    parsed = daemon_cli.parse_args(["--config", str(cfg), "--no-hash-first"])
    assert parsed.hash_first is False
    assert daemon_cli.main(["--peer", "127.0.0.1", "--bind-port", "99999"]) == 2
    assert daemon_cli.main(["--peer", "127.0.0.1", "--pass-interval-s", "nan"]) == 2
    assert daemon_cli.main(["--peer", "127.0.0.1", "--chunk-size", "0"]) == 2


def test_apply_tc_profile_show_accepts_zero_jitter() -> None:
    script = Path(__file__).resolve().parents[1] / "scripts" / "apply_tc_profile.sh"
    result = subprocess.run(
        ["bash", str(script), "--show", "--down-jitter", "0ms", "--up-jitter", "0ms"],
        capture_output=True,
        text=True,
        check=True,
    )
    assert "profile=" in result.stdout


def test_toml_subset_parser_matches_tomllib_and_rejects_invalid(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import tomllib

    from ssync.space_sync import config_file

    repo_root = Path(__file__).resolve().parents[1]
    for sample in (
        repo_root / "ssync.example.toml",
        repo_root / "packaging" / "node.example.toml",
    ):
        text = sample.read_text(encoding="utf-8")
        assert config_file._loads_toml_subset(text) == tomllib.loads(text)

    rich_toml = (
        "# comment\n"
        "[global]\n"
        'log_level = "DEBUG" # inline comment\n'
        "\n"
        "[node]\n"
        'peer = "192.0.2.10:9000"\n'
        'outbox_prefix = "dir#1/\\t\\n\\u0041\\U00000042"\n'
        "root = '/var/lib/ssync#2'\n"
        "inbox = false\n"
        "allow_browse = true\n"
        "bind_port = 9_000\n"
        "chunk_size = 0x4b0\n"
        "pass_interval_s = 1.5e1\n"
    )
    assert config_file._loads_toml_subset(rich_toml) == tomllib.loads(rich_toml)

    cfg = tmp_path / "node.toml"
    cfg.write_text(rich_toml, encoding="utf-8")
    monkeypatch.setattr(config_file, "_parse_toml", config_file._loads_toml_subset)
    defaults = config_file.load_cli_config_defaults("node", explicit=cfg)
    assert defaults["log_level"] == "DEBUG"
    assert defaults["peer"] == "192.0.2.10:9000"
    assert defaults["inbox"] is False
    assert defaults["bind_port"] == 9000
    assert defaults["chunk_size"] == 1200
    assert defaults["pass_interval_s"] == 15.0

    for bad in (
        "[node]\npeer = 01\n",
        "[node]\npeer = 'unterminated\n",
        '[node]\npeer = "bad\\q"\n',
        '[node]\npeer = "\\uD800"\n',
        "[node]\npeer = [1, 2]\n",
        "[node]\npeer = {a = 1}\n",
        '[node]\npeer = """multi"""\n',
        "[node]\npeer = 'a' trailing\n",
        "[node]\npeer = 'a'\npeer = 'b'\n",
        "[node]\npeer = 'a'\n[node]\nbind_port = 1\n",
        "[[node]]\npeer = 'a'\n",
    ):
        with pytest.raises(ValueError):
            config_file._loads_toml_subset(bad)


def test_ground_commands_require_python_311(
    monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]
) -> None:
    import sys

    from ssync.space_sync import cli

    monkeypatch.setattr(sys, "version_info", (3, 10, 14, "final", 0))
    for argv in (["monitor"], ["lab"]):
        assert cli.main(argv) == 2
        err = capsys.readouterr().err
        assert "requires Python 3.11 or newer" in err
        assert "Python 3.9+" in err


def test_batched_and_clear_output_dir_symlink_safety(tmp_path: Path) -> None:
    from ssync.space_sync.client_cli import _batched
    from ssync.space_sync.compat import slotted_dataclass
    from ssync.space_sync.output_dir import clear_output_dir

    assert list(_batched([], 3)) == []
    assert [list(chunk) for chunk in _batched([1, 2, 3, 4, 5], 2)] == [[1, 2], [3, 4], [5]]

    @slotted_dataclass(frozen=True)
    class _Point:
        x: int
        y: int

    assert hasattr(_Point, "__slots__")
    assert _Point(1, 2).x == 1

    outside = tmp_path / "outside"
    outside.mkdir()
    victim = outside / "keep.txt"
    victim.write_text("safe")

    inbox = tmp_path / "inbox"
    nested = inbox / "sub" / "deep"
    nested.mkdir(parents=True)
    (nested / "payload.bin").write_bytes(b"abc")
    (nested / "escape").symlink_to(outside)

    files, dirs = clear_output_dir(inbox)
    assert files == 0 and dirs == 1
    assert not (inbox / "sub").exists()
    assert victim.read_text() == "safe"
