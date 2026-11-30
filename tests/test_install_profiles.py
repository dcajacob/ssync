from __future__ import annotations

import json
import os
import subprocess
import sys
from pathlib import Path
from types import SimpleNamespace

import pytest

from ssync.space_sync import cli

_SOURCE_DIR = Path(__file__).resolve().parents[1] / "src"


def _run_without_site_packages(
    tmp_path: Path, entrypoint: str, args: list[str]
) -> subprocess.CompletedProcess[str]:
    code = (
        "import sys\n"
        f"sys.path.insert(0, {str(_SOURCE_DIR)!r})\n"
        "from ssync.space_sync import cli\n"
        "assert 'textual' not in sys.modules\n"
        "assert 'ssync.space_sync.monitor' not in sys.modules\n"
        "raise SystemExit(getattr(cli, sys.argv[1])(sys.argv[2:]))\n"
    )
    return subprocess.run(
        [sys.executable, "-I", "-S", "-c", code, entrypoint, *args],
        cwd=tmp_path,
        env={**os.environ, "HOME": str(tmp_path), "XDG_CONFIG_HOME": str(tmp_path)},
        capture_output=True,
        text=True,
        timeout=10,
        check=False,
    )


@pytest.mark.parametrize(
    ("entrypoint", "args"),
    [
        ("main", ["--help"]),
        ("main", ["term", "--help"]),
        ("main", ["monitor", "--help"]),
        ("main", ["bench", "--help"]),
        ("ssyncd_main", ["--help"]),
    ],
)
def test_cli_help_without_third_party_packages(
    tmp_path: Path, entrypoint: str, args: list[str]
) -> None:
    result = _run_without_site_packages(tmp_path, entrypoint, args)
    assert result.returncode == 0, result.stderr
    assert "usage:" in result.stdout


def test_node_settings_print_without_third_party_packages(tmp_path: Path) -> None:
    result = _run_without_site_packages(tmp_path, "main", ["config"])
    assert result.returncode == 0, result.stderr
    settings = json.loads(result.stdout)
    # With nothing configured: both directories, under the default root, and
    # the peer may browse the outbox.
    for name in ("inbox", "outbox"):
        assert settings[name] == str(tmp_path / "ssync" / name)
    assert settings["allow_browse"] is True and settings["allow_delete"] is True


def test_monitor_without_textual_reports_ground_extra(tmp_path: Path) -> None:
    output_dir = tmp_path / "received"
    result = _run_without_site_packages(
        tmp_path, "main", ["monitor", "--output-dir", str(output_dir)]
    )
    assert result.returncode == 2
    assert "Textual is required" in result.stderr
    assert "ssync[ground]" in result.stderr
    assert "Traceback" not in result.stderr
    assert not output_dir.exists()


@pytest.mark.parametrize("ipc_path", [None, Path("custom.sock")])
def test_ground_monitor_dispatch(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, ipc_path: Path | None
) -> None:
    from ssync.space_sync import monitor

    def fake_monitor(
        output_dir: Path,
        refresh_interval_s: float,
        monitor_ipc_socket: Path | None,
        control_socket: Path | None = None,
        **following: bool,
    ) -> int:
        assert not any(following.values())
        assert output_dir == Path("received")
        assert refresh_interval_s == 0.2
        assert monitor_ipc_socket == (ipc_path or Path("received/.ssync-monitor.sock"))
        assert control_socket is None  # no node unless asked for
        return 0

    monkeypatch.setattr(monitor, "run_monitor_tui", fake_monitor)
    monkeypatch.setenv("XDG_RUNTIME_DIR", str(tmp_path))  # no node of this user's is found
    args = cli.build_monitor_parser().parse_args(
        ["--output-dir", "received", "--refresh-interval-s", "0.2"]
    )
    args.monitor_ipc_socket = ipc_path
    assert cli._run_monitor(args) == 0


def test_ground_monitor_keyboard_interrupt(monkeypatch: pytest.MonkeyPatch) -> None:
    def interrupted_monitor(**kwargs: object) -> int:
        raise KeyboardInterrupt

    monkeypatch.setitem(
        sys.modules,
        "ssync.space_sync.monitor",
        SimpleNamespace(run_monitor_tui=interrupted_monitor),
    )
    args = cli.build_monitor_parser().parse_args([])
    assert cli._run_monitor(args) == 0


def test_monitor_does_not_hide_unrelated_import_errors(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setitem(sys.modules, "ssync.space_sync.monitor", None)
    args = cli.build_monitor_parser().parse_args([])
    with pytest.raises(ModuleNotFoundError) as exc_info:
        cli._run_monitor(args)
    assert exc_info.value.name == "ssync.space_sync.monitor"


@pytest.mark.parametrize("selection", ["port", "socket", "default"])
def test_monitor_uses_selected_nodes_inbox_and_ipc(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    selection: str,
) -> None:
    from unittest.mock import Mock

    from ssync.space_sync import monitor, node_control

    chosen = tmp_path / "node.sock"
    chosen.touch()
    monkeypatch.setattr(node_control, "find_control_socket", lambda port: chosen)
    args = {
        "port": ["--node-port", "9100"],
        "socket": ["--control-socket", str(chosen)],
        "default": [],
    }
    inbox = tmp_path / "custom-inbox"
    ipc = tmp_path / "events.sock"
    status = Mock(
        return_value={"status": {"inbox_dir": str(inbox), "monitor_ipc_socket": str(ipc)}}
    )
    monkeypatch.setattr(node_control, "call", status)
    tui = Mock(return_value=0)
    monkeypatch.setattr(monitor, "run_monitor_tui", tui)
    assert cli._run_monitor(cli.build_monitor_parser().parse_args(args[selection])) == 0
    status.assert_called_once_with(chosen, {"op": "status"}, timeout=3)
    assert tui.call_args.kwargs["output_dir"] == inbox
    assert tui.call_args.kwargs["monitor_ipc_socket"] == ipc
    assert tui.call_args.kwargs["control_socket"] == chosen
    assert tui.call_args.kwargs["follow_node_inbox"] and tui.call_args.kwargs["follow_node_ipc"]
    status.reset_mock()
    configured = {"output_dir": str(tmp_path / "explicit")}
    assert cli._run_monitor(cli.build_monitor_parser(configured).parse_args(args[selection])) == 0
    status.assert_not_called()
    assert tui.call_args.kwargs["output_dir"] == tmp_path / "explicit"


def test_monitor_wont_clear_another_inbox_if_selected_node_is_unavailable(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    from unittest.mock import Mock

    from ssync.space_sync import monitor, node_control

    tui = Mock()
    monkeypatch.setattr(monitor, "run_monitor_tui", tui)
    selected = cli.build_monitor_parser().parse_args(["--control-socket", str(tmp_path / "gone")])
    for lookup in (
        Mock(side_effect=node_control.ControlError("offline")),
        Mock(return_value={"status": {"inbox_dir": None}}),
    ):
        monkeypatch.setattr(node_control, "call", lookup)
        assert cli._run_monitor(selected) == 2
        assert "--output-dir" in capsys.readouterr().err
        tui.assert_not_called()
