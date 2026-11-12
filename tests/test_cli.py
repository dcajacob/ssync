from __future__ import annotations

import argparse
import time
from argparse import Namespace
from pathlib import Path
from types import SimpleNamespace

import pytest

from ssync.space_sync import cli as cli_module
from ssync.space_sync.cli import (
    _build_parser,
    _build_rsync_parser,
    _build_ssyncd_parser,
    _collect_sync_items,
    _is_unchanged,
    _load_open_loop_state,
    _order_items_for_open_loop,
    _parse_destination,
    _save_open_loop_state,
)
from ssync.space_sync.config_file import load_cli_config_defaults
from ssync.space_sync.output_dir import clear_output_dir
from ssync.space_sync.types import RemoteFileInfo


def test_parse_destination_valid() -> None:
    host, remote = _parse_destination("127.0.0.1:dropzone/file.bin")
    assert host == "127.0.0.1"
    assert remote == "dropzone/file.bin"


def test_receiver_pipeline_tuning_is_available_for_receive_and_daemon() -> None:
    receiver = _build_parser().parse_args(["receive", "--repair-pipeline-batches", "1"])
    daemon = _build_ssyncd_parser().parse_args(["--repair-pipeline-batches", "4"])
    assert receiver.repair_pipeline_batches == 1
    assert daemon.repair_pipeline_batches == 4
    assert _build_parser().parse_args(["receive"]).repair_pipeline_batches == 8
    fixed = _build_parser().parse_args(["receive", "--no-adaptive-repair-window"])
    limited = _build_ssyncd_parser().parse_args(["--repair-pipeline-max-batches", "16"])
    assert fixed.adaptive_repair_window is False
    assert limited.adaptive_repair_window and limited.repair_pipeline_max_batches == 16
    assert _build_parser().parse_args(["receive"]).adaptive_repair_timeout
    assert (
        not _build_parser()
        .parse_args(["receive", "--no-adaptive-repair-timeout"])
        .adaptive_repair_timeout
    )
    assert (
        not _build_ssyncd_parser()
        .parse_args(["--no-adaptive-repair-timeout"])
        .adaptive_repair_timeout
    )
    assert _build_parser().parse_args(["lab"]).adaptive_repair_timeout
    assert (
        not _build_parser()
        .parse_args(["lab", "--no-adaptive-repair-timeout"])
        .adaptive_repair_timeout
    )


def test_parse_destination_user_host_valid() -> None:
    host, remote = _parse_destination("dan@127.0.0.1:dropzone/file.bin")
    assert host == "127.0.0.1"
    assert remote == "dropzone/file.bin"


@pytest.mark.parametrize(
    "value",
    [
        "127.0.0.1",
        ":dropzone/file.bin",
        "127.0.0.1:",
        "127.0.0.1:/absolute/path",
        "dan@:dropzone/file.bin",
    ],
)
def test_parse_destination_invalid(value: str) -> None:
    with pytest.raises(ValueError):
        _parse_destination(value)


def test_collect_sync_items_file_explicit_name(tmp_path: Path) -> None:
    source_file = tmp_path / "data.bin"
    source_file.write_bytes(b"abc")
    items = _collect_sync_items(
        source_file,
        "incoming/final.bin",
        recursive=False,
        includes=[],
        excludes=[],
    )
    assert items == [(source_file.resolve(), "incoming/final.bin")]


def test_collect_sync_items_file_directory_target(tmp_path: Path) -> None:
    source_file = tmp_path / "data.bin"
    source_file.write_bytes(b"abc")
    items = _collect_sync_items(
        source_file,
        "incoming/",
        recursive=False,
        includes=[],
        excludes=[],
    )
    assert items == [(source_file.resolve(), "incoming/data.bin")]


def test_collect_sync_items_directory(tmp_path: Path) -> None:
    source_dir = tmp_path / "payload"
    (source_dir / "a").mkdir(parents=True, exist_ok=True)
    (source_dir / "root.txt").write_text("root")
    (source_dir / "a" / "nested.txt").write_text("nested")
    items = _collect_sync_items(
        source_dir,
        "missions/pass-001/",
        recursive=True,
        includes=[],
        excludes=[],
    )
    remote_names = {remote_name for _, remote_name in items}
    assert remote_names == {
        "missions/pass-001/root.txt",
        "missions/pass-001/a/nested.txt",
    }


def test_send_and_sync_support_json_flag() -> None:
    parser = _build_parser()
    rsync_parser = _build_rsync_parser()
    send_args = parser.parse_args(["send", "data.bin", "--json", "--beacon-interval-s", "2.5"])
    sync_args = rsync_parser.parse_args(
        ["src", "127.0.0.1:dst", "--json", "--beacon-interval-s", "0"]
    )
    assert send_args.json_output is True
    assert sync_args.json_output is True
    assert send_args.files == ["data.bin"]
    assert send_args.beacon_interval_s == pytest.approx(2.5)
    assert sync_args.beacon_interval_s == pytest.approx(0.0)


def _subparsers_action(parser: argparse.ArgumentParser) -> argparse._SubParsersAction:
    for action in parser._actions:
        if isinstance(action, argparse._SubParsersAction):
            return action
    raise AssertionError("parser has no subparsers")


def test_cli_help_shows_common_options_and_hides_advanced() -> None:
    parser = _build_parser()
    subparsers = _subparsers_action(parser)
    send_help = subparsers.choices["send"].format_help()
    assert "--chunk-size" in send_help
    assert "--max-data-rate-bps" in send_help
    assert "--inter-packet-delay-s" in send_help
    assert "--feedback" in send_help
    assert "--json" in send_help
    assert "--max-repair-rounds" not in send_help
    assert "--beacon-interval-s" not in send_help

    recv_help = subparsers.choices["receive"].format_help()
    assert "--bind-port" in recv_help
    assert "--output-dir" in recv_help
    assert "--status-repeat" not in recv_help
    assert "--pre-metadata-ttl-s" not in recv_help

    sync_help = _build_rsync_parser().format_help()
    assert "--open-loop-max-rounds" in sync_help
    assert "--skip-unchanged" in sync_help
    assert "--state-file" in sync_help
    assert "--manifest-repeats" not in sync_help
    assert "--max-repair-rounds" not in sync_help


def test_hidden_advanced_flags_still_parse_send_and_sync() -> None:
    parser = _build_parser()
    send_ns = parser.parse_args(
        [
            "send",
            "data.bin",
            "--max-repair-rounds",
            "0",
            "--metadata-repeats",
            "4",
        ]
    )
    assert send_ns.max_repair_rounds == 0
    assert send_ns.manifest_repeats == 4

    rsync_parser = _build_rsync_parser()
    sync_ns = rsync_parser.parse_args(
        [
            "src",
            "127.0.0.1:dst",
            "--delete",
            "--feedback-wait-s",
            "1.5",
            "--repair-worker-poll-interval-s",
            "0.02",
        ]
    )
    assert sync_ns.delete is True
    assert sync_ns.feedback_wait_s == pytest.approx(1.5)
    assert sync_ns.repair_worker_poll_interval_s == pytest.approx(0.02)


def test_parser_supports_metadata_alias_flags() -> None:
    parser = _build_parser()
    send_args = parser.parse_args(
        [
            "send",
            "data.bin",
            "--metadata-repeats",
            "5",
            "--periodic-metadata-interval-s",
            "1.5",
            "--periodic-metadata-every-n-chunks",
            "100",
        ]
    )
    receive_args = parser.parse_args(
        [
            "receive",
            "--pre-metadata-max-pending-bytes",
            "123456",
            "--pre-metadata-max-pending-bytes-per-transfer",
            "2048",
            "--pre-metadata-max-pending-transfers",
            "16",
            "--pre-metadata-ttl-s",
            "12.5",
        ]
    )
    assert send_args.manifest_repeats == 5
    assert send_args.periodic_metadata_interval_s == pytest.approx(1.5)
    assert send_args.periodic_metadata_every_n_chunks == 100
    assert receive_args.pre_metadata_max_pending_bytes == 123456
    assert receive_args.pre_metadata_max_pending_bytes_per_transfer == 2048
    assert receive_args.pre_metadata_max_pending_transfers == 16
    assert receive_args.pre_metadata_ttl_s == pytest.approx(12.5)


def test_parser_supports_adaptive_leading_hole_repair_flags() -> None:
    parser = _build_parser()
    receive_args = parser.parse_args(
        [
            "receive",
            "--adaptive-leading-hole-boost",
            "--leading-hole-start-threshold-chunks",
            "128",
            "--leading-hole-min-span-chunks",
            "4096",
            "--leading-hole-boost-multiplier",
            "6",
            "--leading-hole-max-repair-chunks-per-request",
            "8192",
        ]
    )
    assert receive_args.adaptive_leading_hole_boost is True
    assert receive_args.leading_hole_start_threshold_chunks == 128
    assert receive_args.leading_hole_min_span_chunks == 4096
    assert receive_args.leading_hole_boost_multiplier == 6
    assert receive_args.leading_hole_max_repair_chunks_per_request == 8192


def test_periodic_metadata_default_is_enabled() -> None:
    parser = _build_parser()
    rsync_parser = _build_rsync_parser()
    send_args = parser.parse_args(["send", "data.bin"])
    sync_args = rsync_parser.parse_args(["src", "127.0.0.1:dst"])
    assert send_args.feedback is None
    assert sync_args.feedback is None
    assert send_args.periodic_metadata_interval_s == pytest.approx(10.0)
    assert sync_args.periodic_metadata_interval_s == pytest.approx(10.0)
    assert send_args.revisit_incomplete_passes is None
    assert send_args.revisit_max_rounds_per_pass is None
    assert send_args.primary_feedback_max_rounds is None
    assert send_args.primary_feedback_max_seconds is None
    assert send_args.repair_queue_max_pending_requests == 1024
    assert send_args.repair_worker_max_chunks_per_burst == 256
    assert send_args.initial_pass_repair_max_chunks_per_burst == 16
    assert send_args.repair_worker_poll_interval_s == pytest.approx(0.01)
    assert sync_args.revisit_incomplete_passes is None
    assert sync_args.revisit_max_rounds_per_pass is None
    assert sync_args.primary_feedback_max_rounds is None
    assert sync_args.primary_feedback_max_seconds is None
    assert sync_args.repair_queue_max_pending_requests == 1024
    assert sync_args.repair_worker_max_chunks_per_burst == 256
    assert sync_args.initial_pass_repair_max_chunks_per_burst == 16
    assert sync_args.repair_worker_poll_interval_s == pytest.approx(0.01)
    assert sync_args.open_loop_max_rounds == 10


def test_parser_feedback_flags_support_auto_and_overrides() -> None:
    parser = _build_parser()
    rsync_parser = _build_rsync_parser()
    send_auto = parser.parse_args(["send", "data.bin"])
    send_on = parser.parse_args(["send", "data.bin", "--feedback"])
    send_off = parser.parse_args(["send", "data.bin", "--no-feedback"])
    sync_auto = rsync_parser.parse_args(["src", "127.0.0.1:dst"])
    sync_on = rsync_parser.parse_args(["src", "127.0.0.1:dst", "--feedback"])
    sync_off = rsync_parser.parse_args(["src", "127.0.0.1:dst", "--no-feedback"])
    assert send_auto.feedback is None
    assert send_on.feedback is True
    assert send_off.feedback is False
    assert sync_auto.feedback is None
    assert sync_on.feedback is True
    assert sync_off.feedback is False


def test_parser_supports_ssyncd_alias_subcommand() -> None:
    parser = _build_parser()
    args = parser.parse_args(["ssyncd", "--bind-port", "9010"])
    assert args.command == "ssyncd"
    assert args.bind_port == 9010


def test_parser_supports_monitor_subcommand() -> None:
    parser = _build_parser()
    args = parser.parse_args(
        ["monitor", "--output-dir", "./received", "--refresh-interval-s", "0.2"]
    )
    assert args.command == "monitor"
    assert args.output_dir == Path("./received")
    assert args.refresh_interval_s == pytest.approx(0.2)
    assert args.monitor_ipc_socket is None
    assert args.log_level == "WARNING"


def test_parser_supports_forward_stream_quiet_s_flag() -> None:
    parser = _build_parser()
    recv_default = parser.parse_args(["receive"])
    assert recv_default.forward_stream_quiet_s == pytest.approx(0.5)
    recv_custom = parser.parse_args(["receive", "--forward-stream-quiet-s", "1.25"])
    assert recv_custom.forward_stream_quiet_s == pytest.approx(1.25)
    ssyncd_default = parser.parse_args(["ssyncd"])
    assert ssyncd_default.forward_stream_quiet_s == pytest.approx(0.5)
    ssyncd_custom = parser.parse_args(["ssyncd", "--forward-stream-quiet-s", "0.1"])
    assert ssyncd_custom.forward_stream_quiet_s == pytest.approx(0.1)


def test_ssyncd_parser_accepts_forward_stream_quiet_s() -> None:
    parser = _build_ssyncd_parser()
    args = parser.parse_args(["--forward-stream-quiet-s", "2.0"])
    assert args.forward_stream_quiet_s == pytest.approx(2.0)


def test_ssyncd_parser_accepts_server_args() -> None:
    parser = _build_ssyncd_parser()
    args = parser.parse_args(["--bind-port", "9011", "--root-dir", "./rx"])
    assert args.bind_port == 9011
    assert args.root_dir == Path("./rx")
    assert args.monitor_ipc_socket is None


def test_top_level_rsync_parser_supports_options() -> None:
    parser = _build_rsync_parser()
    args = parser.parse_args(
        ["-r", "-n", "--skip-unchanged", "--include", "*.txt", "src", "127.0.0.1:dst"]
    )
    assert args.recursive is True
    assert args.dry_run is True
    assert args.skip_unchanged is True
    assert args.include == ["*.txt"]
    assert args.paths == ["src", "127.0.0.1:dst"]


def test_main_routes_top_level_to_sync(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    def _fake_run_sync(args: Namespace) -> int:
        assert args.paths == ["src", "127.0.0.1:dst"]
        return 0

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    monkeypatch.setattr(cli_module, "_run_sync", _fake_run_sync)
    assert cli_module.main(["src", "127.0.0.1:dst"]) == 0


def test_main_rejects_sync_subcommand(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    exit_code = cli_module.main(["sync", "src", "127.0.0.1:dst"])
    captured = capsys.readouterr()
    assert exit_code == 2
    assert "deprecated" in captured.out


def test_main_routes_ssyncd_to_server(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    def _fake_run_server(args: Namespace) -> int:
        assert args.bind_port == 9012
        return 0

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    monkeypatch.setattr(cli_module, "_run_server", _fake_run_server)
    assert cli_module.main(["ssyncd", "--bind-port", "9012"]) == 0


def test_checksum_requires_skip_unchanged(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    parser = _build_rsync_parser()
    source_file = tmp_path / "data.bin"
    source_file.write_bytes(b"abc")
    args = parser.parse_args([str(source_file), "127.0.0.1:dst.bin", "--checksum"])
    exit_code = cli_module._run_sync(args)
    captured = capsys.readouterr()
    assert exit_code == 2
    assert "--checksum requires --skip-unchanged" in captured.out


def test_directory_requires_recursive(tmp_path: Path) -> None:
    source_dir = tmp_path / "payload"
    source_dir.mkdir(parents=True, exist_ok=True)
    with pytest.raises(ValueError):
        _collect_sync_items(
            source_dir,
            "missions/pass-001/",
            recursive=False,
            includes=[],
            excludes=[],
        )


def test_clear_output_dir_removes_contents_but_keeps_directory(tmp_path: Path) -> None:
    output_dir = tmp_path / "received"
    nested_dir = output_dir / "nested"
    nested_dir.mkdir(parents=True)
    (output_dir / "file.bin").write_text("data")
    (nested_dir / "part.bin").write_text("part")
    removed_files, removed_dirs = clear_output_dir(output_dir)
    assert removed_files == 1
    assert removed_dirs == 1
    assert output_dir.exists()
    assert list(output_dir.iterdir()) == []


def test_collect_sync_items_respects_include_exclude(tmp_path: Path) -> None:
    source_dir = tmp_path / "payload"
    (source_dir / "a").mkdir(parents=True, exist_ok=True)
    (source_dir / "root.txt").write_text("root")
    (source_dir / "root.bin").write_text("bin")
    (source_dir / "a" / "nested.txt").write_text("nested")
    items = _collect_sync_items(
        source_dir,
        "missions/pass-001/",
        recursive=True,
        includes=["*.txt"],
        excludes=["a/*"],
    )
    remote_names = {remote_name for _, remote_name in items}
    assert remote_names == {"missions/pass-001/root.txt"}


def test_is_unchanged_by_size_and_mtime(tmp_path: Path) -> None:
    source_file = tmp_path / "data.bin"
    source_file.write_bytes(b"abc")
    mtime_ns = source_file.stat().st_mtime_ns
    remote = RemoteFileInfo(
        path="dst/data.bin",
        exists=True,
        size=3,
        mtime_ns=mtime_ns,
        sha256=None,
    )
    assert _is_unchanged(source_file, remote, checksum=False) is True


def test_is_unchanged_by_checksum(tmp_path: Path) -> None:
    source_file = tmp_path / "data.bin"
    source_file.write_bytes(b"abc")
    remote = RemoteFileInfo(
        path="dst/data.bin",
        exists=True,
        size=3,
        mtime_ns=0,
        sha256=b"\xba\x78\x16\xbf\x8f\x01\xcf\xea\x41\x41\x40\xde\x5d\xae\x22\x23"
        b"\xb0\x03\x61\xa3\x96\x17\x7a\x9c\xb4\x10\xff\x61\xf2\x00\x15\xad",
    )
    assert _is_unchanged(source_file, remote, checksum=True) is True


def test_open_loop_state_round_trip(tmp_path: Path) -> None:
    state_file = tmp_path / "state.json"
    _save_open_loop_state(state_file, {"127.0.0.1:9000:a.bin": 2, "127.0.0.1:9000:b.bin": 1})
    loaded = _load_open_loop_state(state_file)
    assert loaded == {"127.0.0.1:9000:a.bin": 2, "127.0.0.1:9000:b.bin": 1}


def test_order_items_for_open_loop_prefers_lowest_retransmissions(tmp_path: Path) -> None:
    a = tmp_path / "a.bin"
    b = tmp_path / "b.bin"
    c = tmp_path / "c.bin"
    a.write_bytes(b"a")
    b.write_bytes(b"b")
    c.write_bytes(b"c")
    items = [(a, "a.bin"), (b, "b.bin"), (c, "c.bin")]
    counts = {
        "127.0.0.1:9000:a.bin": 3,
        "127.0.0.1:9000:b.bin": 1,
        "127.0.0.1:9000:c.bin": 1,
    }
    ordered = _order_items_for_open_loop(
        items,
        destination_host="127.0.0.1",
        destination_port=9000,
        counts=counts,
    )
    assert [item[1] for item in ordered] == ["b.bin", "c.bin", "a.bin"]


def test_run_sync_open_loop_uses_persistent_order(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_dir = tmp_path / "payload"
    source_dir.mkdir(parents=True, exist_ok=True)
    (source_dir / "a.bin").write_bytes(b"a")
    (source_dir / "b.bin").write_bytes(b"b")
    state_file = tmp_path / "state.json"
    _save_open_loop_state(
        state_file,
        {
            "127.0.0.1:9000:a.bin": 5,
            "127.0.0.1:9000:b.bin": 1,
        },
    )

    send_order: list[str] = []

    class FakeSender:
        def __init__(self, config: object) -> None:
            self.config = config
            self._auto_feedback_active = True

        def send_file(
            self,
            file_path: Path,
            destination_host: str,
            destination_port: int,
            remote_name: str | None = None,
            stop_requested: object | None = None,
            **_kwargs: object,
        ) -> SimpleNamespace:
            send_order.append(remote_name or file_path.name)
            return SimpleNamespace(
                transfer_id_hex="id",
                total_chunks=1,
                repaired_chunks=0,
                repair_rounds=0,
                completed=True,
            )

        def query_remote_file(self, **kwargs: object) -> object:
            raise AssertionError("query_remote_file should not be called in default open-loop mode")

    monkeypatch.setattr(cli_module, "SpaceSyncSender", FakeSender)
    parser = _build_rsync_parser()
    args = parser.parse_args(
        [
            "--no-streaming-repairs",
            "-r",
            str(source_dir),
            "127.0.0.1:./",
            "--no-feedback",
            "--open-loop-max-rounds",
            "1",
            "--state-file",
            str(state_file),
        ]
    )
    exit_code = cli_module._run_sync(args)
    assert exit_code == 0
    assert send_order[0] == "b.bin"
    assert send_order[1] == "a.bin"


def test_run_sync_supports_multiple_destinations(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_dir = tmp_path / "payload"
    source_dir.mkdir(parents=True, exist_ok=True)
    (source_dir / "a.bin").write_bytes(b"a")

    send_targets: list[str] = []

    class FakeSender:
        def __init__(self, config: object) -> None:
            self.config = config
            self._auto_feedback_active = True

        def send_file(
            self,
            file_path: Path,
            destination_host: str,
            destination_port: int,
            remote_name: str | None = None,
            stop_requested: object | None = None,
            **_kwargs: object,
        ) -> SimpleNamespace:
            send_targets.append(f"{destination_host}:{remote_name}")
            return SimpleNamespace(
                transfer_id_hex="id",
                total_chunks=1,
                repaired_chunks=0,
                repair_rounds=0,
                completed=True,
            )

        def query_remote_file(self, **kwargs: object) -> object:
            raise AssertionError("query_remote_file should not be called without --skip-unchanged")

    monkeypatch.setattr(cli_module, "SpaceSyncSender", FakeSender)
    parser = _build_rsync_parser()
    args = parser.parse_args(
        [
            "--no-streaming-repairs",
            "-r",
            str(source_dir),
            "127.0.0.1:./",
            "--destination",
            "127.0.0.2:./",
            "--open-loop-max-rounds",
            "1",
        ]
    )
    exit_code = cli_module._run_sync(args)
    assert exit_code == 0
    assert sorted(send_targets) == ["127.0.0.1:a.bin", "127.0.0.2:a.bin"]


def test_run_sync_uses_prefetched_checksum_override_when_supported(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_dir = tmp_path / "payload"
    source_dir.mkdir(parents=True, exist_ok=True)
    source_file = source_dir / "a.bin"
    source_file.write_bytes(b"a" * (1024 * 1024))

    checksum_overrides: list[bytes | None] = []
    call_count = 0

    class FakeSender:
        def __init__(self, config: object) -> None:
            self.config = config
            self._auto_feedback_active = True

        def send_file(
            self,
            file_path: Path,
            destination_host: str,
            destination_port: int,
            remote_name: str | None = None,
            stop_requested: object | None = None,
            local_sha256_override: bytes | None = None,
            **_kwargs: object,
        ) -> SimpleNamespace:
            nonlocal call_count
            call_count += 1
            checksum_overrides.append(local_sha256_override)
            if call_count == 1:
                # Allow prefetch worker to finish and populate cache.
                time.sleep(0.1)
            return SimpleNamespace(
                transfer_id_hex=f"{call_count:032x}",
                total_chunks=1,
                repaired_chunks=0,
                repair_rounds=0,
                completed=True,
            )

        def query_remote_file(self, **kwargs: object) -> object:
            raise AssertionError("query_remote_file should not be called without --skip-unchanged")

    monkeypatch.setattr(cli_module, "SpaceSyncSender", FakeSender)
    parser = _build_rsync_parser()
    args = parser.parse_args(
        [
            "--no-streaming-repairs",
            "-r",
            str(source_dir),
            "127.0.0.1:./",
            "--destination",
            "127.0.0.2:./",
            "--open-loop-max-rounds",
            "1",
        ]
    )
    exit_code = cli_module._run_sync(args)
    assert exit_code == 0
    assert call_count == 2
    assert checksum_overrides[1] is not None
    assert len(checksum_overrides[1] or b"") == 32


def test_run_sync_feedback_revisits_incomplete_transfers(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_dir = tmp_path / "payload"
    source_dir.mkdir(parents=True, exist_ok=True)
    (source_dir / "a.bin").write_bytes(b"a" * 1024)
    (source_dir / "b.bin").write_bytes(b"b" * 1024)

    calls: list[dict[str, object]] = []

    class FakeSender:
        def __init__(self, config: object) -> None:
            self.config = config
            self._auto_feedback_active = True

        def send_file(
            self,
            file_path: Path,
            destination_host: str,
            destination_port: int,
            remote_name: str | None = None,
            stop_requested: object | None = None,
            transfer_id: bytes | None = None,
            send_initial_data: bool = True,
            max_repair_rounds_override: int | None = None,
            max_feedback_seconds_override: float | None = None,
            max_feedback_total_rounds_override: int | None = None,
        ) -> SimpleNamespace:
            calls.append(
                {
                    "remote_name": remote_name,
                    "transfer_id": transfer_id,
                    "send_initial_data": send_initial_data,
                    "max_repair_rounds_override": max_repair_rounds_override,
                    "max_feedback_seconds_override": max_feedback_seconds_override,
                    "max_feedback_total_rounds_override": max_feedback_total_rounds_override,
                }
            )
            if send_initial_data and remote_name == "a.bin":
                return SimpleNamespace(
                    transfer_id_hex="11" * 16,
                    total_chunks=10,
                    repaired_chunks=2,
                    repair_rounds=1,
                    completed=False,
                )
            return SimpleNamespace(
                transfer_id_hex=("11" * 16) if remote_name == "a.bin" else ("22" * 16),
                total_chunks=10,
                repaired_chunks=4,
                repair_rounds=2,
                completed=True,
            )

        def query_remote_file(self, **kwargs: object) -> object:
            raise AssertionError("query_remote_file should not be called without --skip-unchanged")

    monkeypatch.setattr(cli_module, "SpaceSyncSender", FakeSender)
    parser = _build_rsync_parser()
    args = parser.parse_args(
        [
            "--no-streaming-repairs",
            "-r",
            str(source_dir),
            "127.0.0.1:./",
            "--revisit-incomplete-passes",
            "2",
            "--revisit-max-rounds-per-pass",
            "3",
            "--open-loop-max-rounds",
            "1",
        ]
    )
    exit_code = cli_module._run_sync(args)
    assert exit_code == 0
    revisit_calls = [call for call in calls if call["send_initial_data"] is False]
    primary_calls = [call for call in calls if call["send_initial_data"] is True]
    assert primary_calls
    assert primary_calls[0]["max_feedback_seconds_override"] == pytest.approx(8.0)
    assert primary_calls[0]["max_feedback_total_rounds_override"] == 64
    assert len(revisit_calls) >= 1
    assert revisit_calls[0]["transfer_id"] == bytes.fromhex("11" * 16)
    assert revisit_calls[0]["max_repair_rounds_override"] == 3
    assert revisit_calls[0]["max_feedback_seconds_override"] == pytest.approx(0.0)
    assert revisit_calls[0]["max_feedback_total_rounds_override"] == 0


def test_run_sync_revisit_prioritizes_current_then_checks_others(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_dir = tmp_path / "payload"
    source_dir.mkdir(parents=True, exist_ok=True)
    (source_dir / "a.bin").write_bytes(b"a" * 1024)
    (source_dir / "b.bin").write_bytes(b"b" * 1024)

    call_order: list[tuple[str, bool]] = []
    revisit_counts: dict[str, int] = {"a.bin": 0, "b.bin": 0}

    class FakeSender:
        def __init__(self, config: object) -> None:
            self.config = config
            self._auto_feedback_active = True

        def send_file(
            self,
            file_path: Path,
            destination_host: str,
            destination_port: int,
            remote_name: str | None = None,
            stop_requested: object | None = None,
            transfer_id: bytes | None = None,
            send_initial_data: bool = True,
            **_kwargs: object,
        ) -> SimpleNamespace:
            assert remote_name is not None
            call_order.append((remote_name, send_initial_data))
            if send_initial_data:
                return SimpleNamespace(
                    transfer_id_hex=("aa" * 16) if remote_name == "a.bin" else ("bb" * 16),
                    total_chunks=10,
                    repaired_chunks=0,
                    repair_rounds=0,
                    completed=False,
                )
            revisit_counts[remote_name] += 1
            return SimpleNamespace(
                transfer_id_hex=("aa" * 16) if remote_name == "a.bin" else ("bb" * 16),
                total_chunks=10,
                repaired_chunks=0,
                repair_rounds=0,
                completed=revisit_counts[remote_name] >= 2,
            )

        def query_remote_file(self, **kwargs: object) -> object:
            raise AssertionError("query_remote_file should not be called without --skip-unchanged")

    monkeypatch.setattr(cli_module, "SpaceSyncSender", FakeSender)
    parser = _build_rsync_parser()
    args = parser.parse_args(
        [
            "--no-streaming-repairs",
            "-r",
            str(source_dir),
            "127.0.0.1:./",
            "--revisit-incomplete-passes",
            "2",
            "--revisit-max-rounds-per-pass",
            "3",
            "--open-loop-max-rounds",
            "1",
        ]
    )
    exit_code = cli_module._run_sync(args)
    assert exit_code == 0
    # Sequence should include both primary files and revisit coverage for both.
    primary_calls = [entry for entry in call_order if entry[1] is True]
    revisit_calls = [entry for entry in call_order if entry[1] is False]
    assert len(primary_calls) == 2
    assert len(revisit_calls) >= 2
    first_primary_name = primary_calls[0][0]
    second_primary_name = primary_calls[1][0]
    assert first_primary_name != second_primary_name
    revisit_names = {name for name, send_initial in revisit_calls if not send_initial}
    assert first_primary_name in revisit_names
    assert second_primary_name in revisit_names


def test_run_sync_auto_feedback_transition_stops_open_loop_repeats(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_dir = tmp_path / "payload"
    source_dir.mkdir(parents=True, exist_ok=True)
    (source_dir / "a.bin").write_bytes(b"a" * 1024)

    send_calls = 0

    class FakeSender:
        def __init__(self, config: object) -> None:
            self.config = config
            self._auto_feedback_active = False

        def send_file(
            self,
            file_path: Path,
            destination_host: str,
            destination_port: int,
            remote_name: str | None = None,
            stop_requested: object | None = None,
            **_kwargs: object,
        ) -> SimpleNamespace:
            nonlocal send_calls
            send_calls += 1
            if send_calls == 1:
                return SimpleNamespace(
                    transfer_id_hex="11" * 16,
                    total_chunks=10,
                    repaired_chunks=0,
                    repair_rounds=0,
                    completed=True,
                )
            self._auto_feedback_active = True
            return SimpleNamespace(
                transfer_id_hex="22" * 16,
                total_chunks=10,
                repaired_chunks=5,
                repair_rounds=2,
                completed=True,
            )

        def query_remote_file(self, **kwargs: object) -> object:
            raise AssertionError("query_remote_file should not be called without --skip-unchanged")

    monkeypatch.setattr(cli_module, "SpaceSyncSender", FakeSender)
    parser = _build_rsync_parser()
    args = parser.parse_args(
        [
            "--no-streaming-repairs",
            "-r",
            str(source_dir),
            "127.0.0.1:./",
            "--open-loop-max-rounds",
            "0",
        ]
    )
    exit_code = cli_module._run_sync(args)
    assert exit_code == 0
    assert send_calls == 2


def test_run_sync_auto_feedback_idle_demotion_resumes_open_loop_repeats(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_dir = tmp_path / "payload"
    source_dir.mkdir(parents=True, exist_ok=True)
    (source_dir / "a.bin").write_bytes(b"a" * 1024)

    send_calls = 0

    class FakeSender:
        def __init__(self, config: object) -> None:
            self.config = config
            self._auto_feedback_active = True
            self._last_auto_uplink_activity_s = time.monotonic() - 120.0

        def send_file(
            self,
            file_path: Path,
            destination_host: str,
            destination_port: int,
            remote_name: str | None = None,
            stop_requested: object | None = None,
            **_kwargs: object,
        ) -> SimpleNamespace:
            nonlocal send_calls
            send_calls += 1
            return SimpleNamespace(
                transfer_id_hex="11" * 16,
                total_chunks=10,
                repaired_chunks=0,
                repair_rounds=0,
                completed=True,
            )

        def query_remote_file(self, **kwargs: object) -> object:
            raise AssertionError("query_remote_file should not be called without --skip-unchanged")

    monkeypatch.setattr(cli_module, "SpaceSyncSender", FakeSender)
    parser = _build_rsync_parser()
    args = parser.parse_args(
        [
            "--no-streaming-repairs",
            "-r",
            str(source_dir),
            "127.0.0.1:./",
            "--open-loop-max-rounds",
            "2",
        ]
    )
    exit_code = cli_module._run_sync(args)
    assert exit_code == 0
    assert send_calls == 2


def test_run_sync_defers_revisits_until_feedback_becomes_active(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_dir = tmp_path / "payload"
    source_dir.mkdir(parents=True, exist_ok=True)
    (source_dir / "a.bin").write_bytes(b"a" * 1024)

    primary_calls = 0
    revisit_calls = 0

    class FakeSender:
        def __init__(self, config: object) -> None:
            self.config = config
            self._auto_feedback_active = False
            self._last_auto_uplink_activity_s: float | None = None

        def send_file(
            self,
            file_path: Path,
            destination_host: str,
            destination_port: int,
            remote_name: str | None = None,
            stop_requested: object | None = None,
            send_initial_data: bool = True,
            **_kwargs: object,
        ) -> SimpleNamespace:
            nonlocal primary_calls, revisit_calls
            if send_initial_data:
                primary_calls += 1
                if primary_calls == 1:
                    return SimpleNamespace(
                        transfer_id_hex="11" * 16,
                        total_chunks=10,
                        repaired_chunks=0,
                        repair_rounds=0,
                        completed=False,
                    )
                self._auto_feedback_active = True
                self._last_auto_uplink_activity_s = time.monotonic()
                return SimpleNamespace(
                    transfer_id_hex="22" * 16,
                    total_chunks=10,
                    repaired_chunks=2,
                    repair_rounds=1,
                    completed=True,
                )
            assert self._auto_feedback_active is True
            revisit_calls += 1
            return SimpleNamespace(
                transfer_id_hex="11" * 16,
                total_chunks=10,
                repaired_chunks=1,
                repair_rounds=1,
                completed=True,
            )

        def query_remote_file(self, **kwargs: object) -> object:
            raise AssertionError("query_remote_file should not be called without --skip-unchanged")

    monkeypatch.setattr(cli_module, "SpaceSyncSender", FakeSender)
    parser = _build_rsync_parser()
    args = parser.parse_args(
        [
            "--no-streaming-repairs",
            "-r",
            str(source_dir),
            "127.0.0.1:./",
            "--open-loop-max-rounds",
            "2",
        ]
    )
    exit_code = cli_module._run_sync(args)
    assert exit_code == 0
    assert primary_calls == 2
    assert revisit_calls >= 1


def test_run_sync_revisit_no_progress_does_not_consume_pass_budget(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    source_dir = tmp_path / "payload"
    source_dir.mkdir(parents=True, exist_ok=True)
    (source_dir / "a.bin").write_bytes(b"a" * 1024)
    (source_dir / "b.bin").write_bytes(b"b" * 1024)

    a_revisit_calls = 0

    class FakeSender:
        def __init__(self, config: object) -> None:
            self.config = config
            self._auto_feedback_active = True

        def send_file(
            self,
            file_path: Path,
            destination_host: str,
            destination_port: int,
            remote_name: str | None = None,
            stop_requested: object | None = None,
            send_initial_data: bool = True,
            **_kwargs: object,
        ) -> SimpleNamespace:
            nonlocal a_revisit_calls
            if send_initial_data:
                if remote_name == "a.bin":
                    return SimpleNamespace(
                        transfer_id_hex="11" * 16,
                        total_chunks=10,
                        repaired_chunks=0,
                        repair_rounds=0,
                        completed=False,
                    )
                return SimpleNamespace(
                    transfer_id_hex="22" * 16,
                    total_chunks=10,
                    repaired_chunks=0,
                    repair_rounds=0,
                    completed=True,
                )
            assert remote_name == "a.bin"
            a_revisit_calls += 1
            if a_revisit_calls == 1:
                # No STATUS-driven repair progress; should not burn revisit pass budget.
                return SimpleNamespace(
                    transfer_id_hex="11" * 16,
                    total_chunks=10,
                    repaired_chunks=0,
                    repair_rounds=0,
                    completed=False,
                )
            return SimpleNamespace(
                transfer_id_hex="11" * 16,
                total_chunks=10,
                repaired_chunks=1,
                repair_rounds=1,
                completed=True,
            )

        def query_remote_file(self, **kwargs: object) -> object:
            raise AssertionError("query_remote_file should not be called without --skip-unchanged")

    monkeypatch.setattr(cli_module, "SpaceSyncSender", FakeSender)
    parser = _build_rsync_parser()
    args = parser.parse_args(
        [
            "--no-streaming-repairs",
            "-r",
            str(source_dir),
            "127.0.0.1:./",
            "--revisit-incomplete-passes",
            "1",
            "--open-loop-max-rounds",
            "1",
        ]
    )
    exit_code = cli_module._run_sync(args)
    assert exit_code == 0
    assert a_revisit_calls >= 2


def test_run_sync_expands_source_wildcards(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    (tmp_path / "a.bin").write_bytes(b"a")
    (tmp_path / "b.bin").write_bytes(b"b")

    parser = _build_rsync_parser()
    args = parser.parse_args(
        [
            "--no-streaming-repairs",
            str(tmp_path / "*.bin"),
            "127.0.0.1:incoming/",
            "--dry-run",
        ]
    )
    exit_code = cli_module._run_sync(args)
    captured = capsys.readouterr()
    assert exit_code == 0
    assert "would_send=2" in captured.out


def test_run_sender_expands_quoted_wildcard(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    (tmp_path / "a.deb").write_bytes(b"a")
    (tmp_path / "b.deb").write_bytes(b"b")
    send_order: list[str] = []

    class FakeSender:
        def __init__(self, config: object) -> None:
            self.config = config

        def send_file(
            self,
            file_path: Path,
            destination_host: str,
            destination_port: int,
            remote_name: str | None = None,
            stop_requested: object | None = None,
            **_kwargs: object,
        ) -> SimpleNamespace:
            send_order.append(file_path.name)
            return SimpleNamespace(
                transfer_id_hex=file_path.name,
                total_chunks=1,
                repaired_chunks=0,
                repair_rounds=0,
                completed=True,
            )

    monkeypatch.setattr(cli_module, "SpaceSyncSender", FakeSender)
    parser = _build_parser()
    args = parser.parse_args(
        [
            "send",
            str(tmp_path / "*.deb"),
            "--dest-host",
            "127.0.0.1",
            "--dest-port",
            "9000",
        ]
    )
    exit_code = cli_module._run_sender(args)
    assert exit_code == 0
    assert send_order == ["a.deb", "b.deb"]


def test_run_sender_accepts_multiple_expanded_paths(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    a = tmp_path / "a.deb"
    b = tmp_path / "b.deb"
    a.write_bytes(b"a")
    b.write_bytes(b"b")
    send_order: list[str] = []

    class FakeSender:
        def __init__(self, config: object) -> None:
            self.config = config

        def send_file(
            self,
            file_path: Path,
            destination_host: str,
            destination_port: int,
            remote_name: str | None = None,
            stop_requested: object | None = None,
            **_kwargs: object,
        ) -> SimpleNamespace:
            send_order.append(file_path.name)
            return SimpleNamespace(
                transfer_id_hex=file_path.name,
                total_chunks=1,
                repaired_chunks=0,
                repair_rounds=0,
                completed=True,
            )

    monkeypatch.setattr(cli_module, "SpaceSyncSender", FakeSender)
    parser = _build_parser()
    args = parser.parse_args(
        [
            "send",
            str(a),
            str(b),
            "--dest-host",
            "127.0.0.1",
            "--dest-port",
            "9000",
        ]
    )
    exit_code = cli_module._run_sender(args)
    assert exit_code == 0
    assert send_order == ["a.deb", "b.deb"]


def test_config_local_send_chunk_size_applies_to_parser(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    (tmp_path / ".ssync.toml").write_text(
        "[send]\nchunk_size = 7777\n",
        encoding="utf-8",
    )
    cfg = load_cli_config_defaults("send")
    parser = _build_parser(cfg)
    args = parser.parse_args(["send", "data.bin"])
    assert args.chunk_size == 7777


def test_config_later_file_overrides_earlier(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    home = tmp_path / "home"
    monkeypatch.setenv("HOME", str(home))
    (home / ".config" / "ssync").mkdir(parents=True)
    (home / ".config" / "ssync" / "config.toml").write_text(
        "[send]\nchunk_size = 100\n",
        encoding="utf-8",
    )
    (home / ".ssync.toml").write_text(
        "[send]\nchunk_size = 200\n",
        encoding="utf-8",
    )
    (tmp_path / ".ssync.toml").write_text(
        "[send]\nchunk_size = 300\n",
        encoding="utf-8",
    )
    cfg = load_cli_config_defaults("send")
    parser = _build_parser(cfg)
    args = parser.parse_args(["send", "data.bin"])
    assert args.chunk_size == 300


def test_config_cli_overrides_toml(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    (tmp_path / ".ssync.toml").write_text(
        "[send]\nchunk_size = 5000\n",
        encoding="utf-8",
    )
    cfg = load_cli_config_defaults("send")
    parser = _build_parser(cfg)
    args = parser.parse_args(["send", "data.bin", "--chunk-size", "9999"])
    assert args.chunk_size == 9999


def test_config_unknown_key_in_section_errors(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    (tmp_path / ".ssync.toml").write_text(
        "[send]\nchunk_siz = 1\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Unknown config key"):
        load_cli_config_defaults("send")


def test_config_unknown_section_errors(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    (tmp_path / ".ssync.toml").write_text(
        "[bogus]\nx = 1\n",
        encoding="utf-8",
    )
    with pytest.raises(ValueError, match="Unknown config section"):
        load_cli_config_defaults("send")


def test_config_sync_lists_from_toml(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    (tmp_path / ".ssync.toml").write_text(
        '[sync]\ndestinations = ["127.0.0.2:extra/"]\ninclude = ["*.bin"]\nexclude = ["*.tmp"]\n',
        encoding="utf-8",
    )
    cfg = load_cli_config_defaults("sync")
    parser = _build_rsync_parser(cfg)
    args = parser.parse_args(["src", "127.0.0.1:dst"])
    assert args.destinations == ["127.0.0.2:extra/"]
    assert args.include == ["*.bin"]
    assert args.exclude == ["*.tmp"]


def test_config_sync_list_cli_values_replace_toml(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    (tmp_path / ".ssync.toml").write_text(
        '[sync]\ndestinations = ["127.0.0.2:extra/"]\ninclude = ["*.bin"]\nexclude = ["*.tmp"]\n',
        encoding="utf-8",
    )
    cfg = load_cli_config_defaults("sync")
    parser = _build_rsync_parser(cfg)
    args = parser.parse_args(
        [
            "--destination",
            "127.0.0.3:cli/",
            "--include",
            "*.txt",
            "--exclude",
            "*.bak",
            "src",
            "127.0.0.1:dst",
        ]
    )
    assert args.destinations == ["127.0.0.3:cli/"]
    assert args.include == ["*.txt"]
    assert args.exclude == ["*.bak"]


def test_main_config_load_error_returns_2(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("HOME", str(tmp_path / "home"))
    (tmp_path / "home").mkdir()
    (tmp_path / ".ssync.toml").write_text(
        "[send]\nchunk_siz = 1\n",
        encoding="utf-8",
    )
    exit_code = cli_module.main(["send", "data.bin"])
    assert exit_code == 2
    assert "config error" in capsys.readouterr().err


def test_streaming_options_are_available_on_all_endpoints() -> None:
    parser = _build_parser()
    for command in (["send", "file.bin"], ["receive"], ["server"], ["ssyncd"], ["lab"]):
        args = parser.parse_args([*command, "--streaming-repairs"])
        assert args.streaming_repairs is True
        args = parser.parse_args([*command, "--no-streaming-repairs"])
        assert args.streaming_repairs is False
    sync = _build_rsync_parser().parse_args(
        [
            "--streaming-repairs",
            "--repair-policy",
            "weighted",
            "--repair-share",
            ".05",
            "source",
            "127.0.0.1:target",
        ]
    )
    assert sync.repair_policy == "weighted" and sync.repair_share == 0.05


def test_config_streaming_policy_and_explicit_limits(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync import config_file
    from ssync.space_sync.cli import _resolve_sender_limits

    config = tmp_path / "config.toml"
    config.write_text(
        '[sync]\nstreaming_repairs = true\nrepair_policy = "weighted"\n'
        "repair_share = 0.05\nprimary_feedback_max_seconds = 3.0\n"
    )
    monkeypatch.setattr(config_file, "_config_file_paths", lambda: [config])
    defaults = config_file.load_cli_config_defaults("sync")
    args = _build_rsync_parser(defaults).parse_args(["source", "127.0.0.1:out"])
    _resolve_sender_limits(args, sync=True)
    assert args.streaming_repairs and args.repair_policy == "weighted"
    assert args.repair_share == 0.05 and args.primary_feedback_max_seconds == 3.0
    for value in ('"random"', "false"):
        config.write_text(f"[sync]\nrepair_policy = {value}\n")
        with pytest.raises(ValueError, match="repair_policy"):
            config_file.load_cli_config_defaults("sync")
    config.write_text("[sync]\nrepair_share = 1.0\n")
    with pytest.raises(ValueError, match="repair_share"):
        config_file.load_cli_config_defaults("sync")


@pytest.mark.parametrize("revisits", [0, 1, 2])
@pytest.mark.parametrize("drop_every", [0, 2])
def test_open_loop_sync_reaps_terminal_handles_with_fallback_enabled(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    revisits: int,
    drop_every: int,
) -> None:
    import json
    import socket
    from typing import Any

    from ssync.space_sync.sender_session import SenderSession, TransferHandle

    source = tmp_path / "source.bin"
    source.write_bytes(b"x" * 12_000)
    retained = []
    original_submit = SenderSession.submit

    def submit(session: SenderSession, *args: Any, **kwargs: Any) -> TransferHandle:
        handle = original_submit(session, *args, **kwargs)
        retained.append(len(session.handles))
        return handle

    monkeypatch.setattr(SenderSession, "submit", submit)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sink:
        sink.bind(("127.0.0.1", 0))
        args = _build_rsync_parser().parse_args(
            [
                str(source),
                "127.0.0.1:target/",
                "--streaming-repairs",
                "--no-feedback",
                "--open-loop-max-rounds",
                "30",
                "--revisit-incomplete-passes",
                str(revisits),
                "--drop-every-nth-data",
                str(drop_every),
                "--state-file",
                str(tmp_path / "state"),
                "--dest-port",
                str(sink.getsockname()[1]),
                "--json",
            ]
        )
        assert cli_module._run_sync(args) == (1 if drop_every else 0)
    report = json.loads(capsys.readouterr().out)
    assert max(retained) <= 3
    assert len(report["results"]) == 30
    assert report["summary"]["incomplete"] == (30 if drop_every else 0)
    assert report["summary"]["sent"] == (0 if drop_every else 30)


def test_streaming_sync_keeps_incomplete_handles_for_requested_fallback(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    import json

    from ssync.space_sync.receiver import SpaceSyncReceiver
    from ssync.space_sync.types import ReceiverConfig

    source = tmp_path / "source.bin"
    source.write_bytes(b"x" * 12_000)
    receiver = SpaceSyncReceiver(
        "127.0.0.1",
        0,
        ReceiverConfig(
            tmp_path / "received",
            enable_feedback=True,
            periodic_repair_request_s=0.02,
            max_repair_chunks_per_request=1,
            repair_pipeline_batches=1,
            adaptive_repair_window=False,
        ),
    )
    receiver.start()
    try:
        args = _build_rsync_parser().parse_args(
            [
                str(source),
                "127.0.0.1:target/",
                "--streaming-repairs",
                "--feedback",
                "--drop-every-nth-data",
                "2",
                "--max-repair-rounds",
                "1",
                "--feedback-wait-s",
                "0.04",
                "--max-feedback-idle-timeouts",
                "2",
                "--revisit-incomplete-passes",
                "1",
                "--revisit-max-rounds-per-pass",
                "8",
                "--state-file",
                str(tmp_path / "state"),
                "--dest-port",
                str(receiver.bind_port),
                "--json",
            ]
        )
        assert cli_module._run_sync(args) == 0
        report = json.loads(capsys.readouterr().out)
        assert report["summary"]["sent"] == 1 and report["summary"]["incomplete"] == 0
        assert report["results"][0]["rounds"] > 1
        assert (tmp_path / "received/target/source.bin").read_bytes() == source.read_bytes()
    finally:
        receiver.stop()


def test_streaming_sync_reaps_superseded_incomplete_fallbacks(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import json
    import socket
    from typing import Any

    from ssync.space_sync.sender_session import SenderSession, TransferHandle

    sources = []
    for index in range(15):
        source = tmp_path / str(index) / "same.bin"
        source.parent.mkdir()
        source.write_bytes(bytes([index]) * 1200)
        sources.append(str(source))
    retained = []
    original_submit = SenderSession.submit

    def submit(session: SenderSession, *args: Any, **kwargs: Any) -> TransferHandle:
        handle = original_submit(session, *args, **kwargs)
        retained.append(len(session.handles))
        return handle

    monkeypatch.setattr(SenderSession, "submit", submit)
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sink:
        sink.bind(("127.0.0.1", 0))
        args = _build_rsync_parser().parse_args(
            [
                *sources,
                "127.0.0.1:target/",
                "--streaming-repairs",
                "--feedback",
                "--no-adaptive-feedback",
                "--primary-feedback-max-seconds",
                "0.03",
                "--revisit-incomplete-passes",
                "1",
                "--state-file",
                str(tmp_path / "state"),
                "--dest-port",
                str(sink.getsockname()[1]),
                "--json",
            ]
        )
        assert cli_module._run_sync(args) == 1
    report = json.loads(capsys.readouterr().out)
    assert report["summary"]["incomplete"] == 15
    assert max(retained) <= 3


@pytest.mark.parametrize("streaming", [False, True])
@pytest.mark.parametrize("responding_first", [False, True])
def test_sync_repeats_silent_destination_independently_of_responding_peer(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
    streaming: bool,
    responding_first: bool,
) -> None:
    import json
    import socket
    from collections import Counter

    from ssync.space_sync.receiver import SpaceSyncReceiver
    from ssync.space_sync.types import ReceiverConfig

    source = tmp_path / "source.bin"
    source.write_bytes(b"x" * 12_000)
    receiver = SpaceSyncReceiver(
        "127.0.0.1", 0, ReceiverConfig(tmp_path / "received", enable_feedback=True)
    )
    receiver.start()
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as silent:
            silent.bind(("127.0.0.2", receiver.bind_port))
            destinations = ["127.0.0.1:active/", "127.0.0.2:silent/"]
            if not responding_first:
                destinations.reverse()
            args = _build_rsync_parser().parse_args(
                [
                    str(source),
                    destinations[0],
                    "-D",
                    destinations[1],
                    "--streaming-repairs" if streaming else "--no-streaming-repairs",
                    "--open-loop-max-rounds",
                    "3",
                    "--max-data-rate-bps",
                    "800000",
                    "--feedback-wait-s",
                    "0.05",
                    "--manifest-repeats",
                    "1",
                    "--state-file",
                    str(tmp_path / "state"),
                    "--dest-port",
                    str(receiver.bind_port),
                    "--json",
                ]
            )
            assert cli_module._run_sync(args) == 0
        report = json.loads(capsys.readouterr().out)
        assert Counter(row["destination"] for row in report["results"]) == {
            "127.0.0.1:active/source.bin": 1,
            "127.0.0.2:silent/source.bin": 3,
        }
        assert report["summary"]["sent"] == 4
        state = _load_open_loop_state(tmp_path / "state")
        key = f"127.0.0.2:{receiver.bind_port}:silent/source.bin"
        assert state[key] == 3
        assert (tmp_path / "received/active/source.bin").read_bytes() == source.read_bytes()
    finally:
        receiver.stop()


def test_sync_does_not_revisit_silent_peer_when_other_destination_has_feedback(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import json
    import socket
    from typing import Any

    from ssync.space_sync.receiver import SpaceSyncReceiver
    from ssync.space_sync.sender import SpaceSyncSender
    from ssync.space_sync.types import ReceiverConfig, SendResult

    source = tmp_path / "source.bin"
    source.write_bytes(b"x" * 12_000)
    published = tmp_path / "received/active/source.bin"
    published.parent.mkdir(parents=True)
    published.write_bytes(source.read_bytes())
    receiver = SpaceSyncReceiver(
        "127.0.0.1", 0, ReceiverConfig(tmp_path / "received", enable_feedback=True)
    )
    calls: list[tuple[str, bool]] = []
    original_send = SpaceSyncSender.send_file

    def send(sender: SpaceSyncSender, *args: Any, **kwargs: Any) -> SendResult:
        calls.append((kwargs["destination_host"], kwargs.get("send_initial_data", True)))
        return original_send(sender, *args, **kwargs)

    monkeypatch.setattr(SpaceSyncSender, "send_file", send)
    receiver.start()
    try:
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as silent:
            silent.bind(("127.0.0.2", receiver.bind_port))
            args = _build_rsync_parser().parse_args(
                [
                    str(source),
                    "127.0.0.1:active/",
                    "-D",
                    "127.0.0.2:silent/",
                    "--no-streaming-repairs",
                    "--open-loop-max-rounds",
                    "3",
                    "--max-data-rate-bps",
                    "800000",
                    "--drop-every-nth-data",
                    "2",
                    "--feedback-wait-s",
                    "0.05",
                    "--manifest-repeats",
                    "1",
                    "--revisit-incomplete-passes",
                    "1",
                    "--state-file",
                    str(tmp_path / "state"),
                    "--dest-port",
                    str(receiver.bind_port),
                    "--json",
                ]
            )
            assert cli_module._run_sync(args) == 1
        report = json.loads(capsys.readouterr().out)
        assert report["summary"]["success"] is False
        assert calls.count(("127.0.0.2", True)) == 3
        assert ("127.0.0.2", False) not in calls
        assert (tmp_path / "received/active/source.bin").read_bytes() == source.read_bytes()
    finally:
        receiver.stop()
