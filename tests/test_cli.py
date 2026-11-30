"""The `ssync` client: rsync-style transfers and the interactive prompt."""

from __future__ import annotations

import json
import os
import socket
import time
from collections.abc import Callable, Iterator
from pathlib import Path

import pytest

from ssync.space_sync import cli
from ssync.space_sync.client_cli import Client, Prompt, fold_listing, remote_join
from ssync.space_sync.node import Node, NodeConfig
from ssync.space_sync.node_control import ControlServer
from ssync.space_sync.types import SenderConfig


def wait_for(predicate: Callable[[], bool], timeout: float = 15) -> None:
    deadline = time.monotonic() + timeout
    while not predicate():
        assert time.monotonic() < deadline
        time.sleep(0.02)


def free_port() -> int:
    with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as sock:
        sock.bind(("127.0.0.1", 0))
        return int(sock.getsockname()[1])


def node(port: int, peer_port: int, root: Path, allow_anywhere: bool = False) -> Node:
    for name in ("inbox", "outbox", "export"):
        (root / name).mkdir(parents=True, exist_ok=True)
    return Node(
        NodeConfig(
            peer=("127.0.0.1", peer_port),
            bind_host="127.0.0.1",
            bind_port=port,
            inbox_dir=root / "inbox",
            outbox_dir=root / "outbox",
            export_dir=root / "export",
            outbox_scan_interval_s=0.2,
            outbox_settle_s=0.0,
            sender=SenderConfig(chunk_size=1000, feedback_wait_s=0.3),
            allow_anywhere=allow_anywhere,
            wait_for_pass=False,
        )
    )


class Link:
    """A craft and a ground node; ``run`` is the ssync command on the ground."""

    def __init__(self, craft: Path, ground: Path, sock: Path) -> None:
        self.craft, self.ground, self.sock = craft, ground, sock

    def run(self, *argv: str) -> int:
        return cli.main([*argv, "--control-socket", str(self.sock)])


@pytest.fixture
def link(tmp_path: Path, request: pytest.FixtureRequest) -> Iterator[Link]:
    """``@pytest.mark.parametrize("link", [(craft, ground)], indirect=True)`` sets
    whether each node allows absolute paths; neither does by default."""
    anywhere: tuple[bool, bool] = getattr(request, "param", (False, False))
    craft_root, ground_root = tmp_path / "craft", tmp_path / "ground"
    export = craft_root / "export"
    (export / "logs" / "old").mkdir(parents=True)
    (export / "logs" / "a.bin").write_bytes(os.urandom(3000))
    (export / "logs" / "old" / "c.bin").write_bytes(b"c" * 10)
    (export / "top.txt").write_bytes(b"top")
    ports = free_port(), free_port()
    with (
        node(ports[0], ports[1], craft_root, allow_anywhere=anywhere[0]),
        node(ports[1], ports[0], ground_root, allow_anywhere=anywhere[1]) as ground,
    ):
        control = ControlServer(ground, tmp_path / "ground.sock")
        control.start()
        try:
            wait_for(lambda: ground.endpoint.link_state() == "two-way")
            yield Link(craft_root, ground_root, tmp_path / "ground.sock")
        finally:
            control.stop()


def test_remote_paths_stay_inside_the_peer_root() -> None:
    assert remote_join("", "logs/a.bin") == "logs/a.bin"
    assert remote_join("logs", "old/../a.bin") == "logs/a.bin"
    assert remote_join("logs", "/top.txt") == "top.txt"
    assert remote_join("logs", "../../..") == ""


def test_a_listing_folds_into_one_directory_level() -> None:
    files = [
        {"path": "logs/a.bin", "size": 5},
        {"path": "logs/old/c.bin", "size": 7},
        {"path": "top.txt", "size": 3},
    ]
    assert fold_listing(files, "") == [("logs/", 12, 2), ("top.txt", 3, 0)]
    assert fold_listing(files, "logs") == [("old/", 7, 1), ("a.bin", 5, 0)]


def test_one_remote_path_lists_it(link: Link, capsys: pytest.CaptureFixture[str]) -> None:
    assert link.run(":") == 0
    out = capsys.readouterr().out
    assert "logs/  (2 files)" in out and "top.txt" in out and "a.bin" not in out
    assert link.run("-r", ":logs") == 0
    assert "logs/old/c.bin" in capsys.readouterr().out
    assert link.run(":logs", "--json") == 0
    listed = json.loads(capsys.readouterr().out)
    assert [item["path"] for item in listed] == ["logs/a.bin", "logs/old/c.bin"]


def test_remote_source_and_local_destination_gets(link: Link, tmp_path: Path) -> None:
    here = tmp_path / "here"
    here.mkdir()
    assert link.run(":logs/a.bin", ":top.txt", str(here)) == 0
    assert (here / "a.bin").read_bytes() == (link.craft / "export/logs/a.bin").read_bytes()
    assert (here / "top.txt").read_bytes() == b"top"
    # They came through the node's inbox, and the peer keeps its copies.
    assert (link.ground / "inbox/logs/a.bin").exists()
    assert (link.craft / "export/top.txt").exists()
    assert link.run(":top.txt", str(tmp_path / "renamed.txt")) == 0
    assert (tmp_path / "renamed.txt").read_bytes() == b"top"


def test_get_without_waiting_leaves_the_file_to_arrive(link: Link, tmp_path: Path) -> None:
    assert link.run("--no-wait", ":top.txt", str(tmp_path)) == 0
    wait_for((link.ground / "inbox/top.txt").exists)
    assert not (tmp_path / "top.txt").exists()


def test_remove_source_takes_the_file_from_the_peer(link: Link, tmp_path: Path) -> None:
    assert link.run("--remove-source", ":top.txt", str(tmp_path)) == 0
    assert (tmp_path / "top.txt").read_bytes() == b"top"
    wait_for(lambda: not (link.craft / "export/top.txt").exists())


def test_rm_deletes_on_the_peer(link: Link, capsys: pytest.CaptureFixture[str]) -> None:
    assert link.run("--rm", ":logs/old/c.bin") == 0
    assert not (link.craft / "export/logs/old/c.bin").exists()
    assert link.run("--rm", ":missing.bin") == 1
    assert "NOT_FOUND" in capsys.readouterr().err


def test_local_sources_and_remote_destination_push(link: Link, tmp_path: Path) -> None:
    single = tmp_path / "command.bin"
    single.write_bytes(b"uplink")
    tree = tmp_path / "tree"
    (tree / "sub").mkdir(parents=True)
    (tree / "one.bin").write_bytes(b"1")
    (tree / "sub" / "two.bin").write_bytes(b"22")
    (tree / ".hidden").write_bytes(b"no")
    inbox = link.craft / "inbox"
    assert link.run(str(single), ":cmds/") == 0
    assert link.run(str(single), ":cmds/renamed.bin") == 0
    assert link.run("-r", str(tree), ":up/") == 0
    wait_for((inbox / "up/tree/sub/two.bin").exists)
    wait_for((inbox / "cmds/renamed.bin").exists)
    assert (inbox / "cmds/command.bin").read_bytes() == b"uplink"
    assert (inbox / "up/tree/one.bin").read_bytes() == b"1"
    assert not (inbox / "up/tree/.hidden").exists()


@pytest.mark.parametrize(
    "argv",
    [
        ["local.bin"],  # no destination
        ["--rm", "local.bin"],  # deletes only on the peer
        ["a.bin", "b.bin"],  # neither side is the peer
        [":a.bin", ":b.bin"],  # both sides are the peer
        ["--remove-source", "a.bin", ":up/"],
    ],
)
def test_arguments_that_do_not_make_a_transfer_are_refused(
    tmp_path: Path, capsys: pytest.CaptureFixture[str], argv: list[str]
) -> None:
    assert cli.main([*argv, "--control-socket", str(tmp_path / "none.sock")]) == 2
    assert capsys.readouterr().err.startswith("ssync: ")


def test_a_directory_needs_the_recursive_option(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert cli.main([str(tmp_path), ":up/", "--control-socket", str(tmp_path / "none.sock")]) == 2
    assert "use -r" in capsys.readouterr().err


def test_a_missing_node_is_reported(tmp_path: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert cli.main([":", "--control-socket", str(tmp_path / "none.sock")]) == 1
    assert "no node is running" in capsys.readouterr().err


def test_one_prompt_command_runs_and_exits(link: Link, capsys: pytest.CaptureFixture[str]) -> None:
    assert link.run("-c", "ls logs") == 0
    assert "a.bin" in capsys.readouterr().out
    assert link.run("-c", "status") == 0
    out = capsys.readouterr().out
    assert "two-way" in out and f"inbox: {link.ground / 'inbox'}" in out
    assert link.run("term", "-c", "queue --local") == 0
    assert link.run("-c", "explode") == 1
    assert "unknown command" in capsys.readouterr().err
    assert link.run("-c", "get") == 1
    assert "usage: get PATH" in capsys.readouterr().err


def test_prompt_moves_around_and_transfers(
    link: Link, tmp_path: Path, capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    prompt = Prompt(Client(link.sock))
    prompt.onecmd("cd logs")
    assert prompt.prompt == "ssync:/logs> "
    prompt.onecmd("cd nowhere")  # refused by the peer; stays put
    assert prompt.remote_dir == "logs" and prompt.failed
    prompt.onecmd("pwd")
    assert capsys.readouterr().out.strip().endswith("/logs")
    assert prompt.completedefault("o", "get o", 4, 5) == ["old/"]
    prompt.onecmd("get a.bin --now")
    wait_for((link.ground / "inbox/logs/a.bin").exists)
    prompt.onecmd("take old/c.bin")
    wait_for(lambda: not (link.craft / "export/logs/old/c.bin").exists())
    assert (link.ground / "inbox/logs/old/c.bin").read_bytes() == b"c" * 10
    prompt.onecmd("rm /top.txt")
    assert not (link.craft / "export/top.txt").exists()
    (tmp_path / "up.bin").write_bytes(b"up")
    prompt.onecmd(f"lcd {tmp_path}")
    prompt.onecmd("put up.bin")
    wait_for((link.craft / "inbox/logs/up.bin").exists)
    prompt.onecmd("cd")
    assert prompt.prompt == "ssync:/> "
    assert prompt.onecmd("quit") is True


def test_tools_keep_their_names(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as stopped:
        cli.main(["--help"])
    assert stopped.value.code == 0
    out = capsys.readouterr().out
    for word in ("ssync monitor", "ssync lab", "ssync term", "ssyncd"):
        assert word in out
    assert cli.main(["--version"]) == 0
    assert capsys.readouterr().out.startswith("ssync ")


def test_filters_match_the_path_below_the_source_or_the_file_name() -> None:
    from ssync.space_sync.client_cli import Selection

    assert Selection().wants("any/thing.bin")
    only_text = Selection(include=("*.txt",))
    assert only_text.wants("deep/notes.txt") and not only_text.wants("deep/a.bin")
    no_tmp = Selection(exclude=("tmp/*", "*.part"))
    assert not no_tmp.wants("tmp/x.bin") and not no_tmp.wants("logs/a.part")
    assert no_tmp.wants("logs/a.bin")
    both = Selection(include=("logs/*",), exclude=("*.old",))
    assert both.wants("logs/a.bin") and not both.wants("logs/a.old") and not both.wants("b.bin")


def test_push_honours_filters_dry_run_and_a_trailing_slash(
    link: Link, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    tree = tmp_path / "tree"
    (tree / "tmp").mkdir(parents=True)
    (tree / "keep.txt").write_bytes(b"keep")
    (tree / "skip.bin").write_bytes(b"skip")
    (tree / "tmp" / "scratch.txt").write_bytes(b"scratch")
    inbox = link.craft / "inbox"
    chosen = ["--include", "*.txt", "--exclude", "tmp/*"]
    assert link.run("-n", "-r", *chosen, str(tree), ":up/") == 0
    out = capsys.readouterr().out
    assert out.count("would send") == 1 and ":up/tree/keep.txt" in out
    time.sleep(0.5)
    assert not (inbox / "up").exists()  # a dry run sends nothing
    # `tree/` sends what is in the directory, without the directory's own name.
    assert link.run("-r", *chosen, f"{tree}/", ":up/") == 0
    wait_for((inbox / "up/keep.txt").exists)
    time.sleep(0.5)
    assert sorted(p.name for p in (inbox / "up").rglob("*")) == ["keep.txt"]
    assert link.run("-r", "--include", "*.nothing", str(tree), ":up/") == 1
    assert "nothing to send" in capsys.readouterr().err


def test_get_fetches_a_directory_with_filters_and_dry_run(
    link: Link, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    here = tmp_path / "here"
    assert link.run("-n", "-r", ":logs", str(here)) == 0
    out = capsys.readouterr().out
    assert f"would get :logs/a.bin -> {here / 'logs/a.bin'}" in out
    assert f"would get :logs/old/c.bin -> {here / 'logs/old/c.bin'}" in out
    assert not here.exists() and not (link.ground / "inbox/logs").exists()
    assert link.run("-r", ":logs", str(here)) == 0
    assert (here / "logs/old/c.bin").read_bytes() == b"c" * 10
    assert (here / "logs/a.bin").stat().st_size == 3000
    # `:logs/` fetches what is in the directory; the filter drops the big file.
    flat = tmp_path / "flat"
    assert link.run("-r", "--exclude", "a.bin", ":logs/", str(flat)) == 0
    assert sorted(p.relative_to(flat).as_posix() for p in flat.rglob("*") if p.is_file()) == [
        "old/c.bin"
    ]
    # With -r a plain file is still just a file.
    assert link.run("-r", ":top.txt", str(tmp_path / "one.txt")) == 0
    assert (tmp_path / "one.txt").read_bytes() == b"top"


def test_dry_run_deletes_and_takes_nothing(
    link: Link, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert link.run("-n", "--rm", ":top.txt") == 0
    assert "would delete :top.txt" in capsys.readouterr().out
    assert link.run("-n", "--remove-source", ":top.txt", str(tmp_path)) == 0
    assert "would take :top.txt" in capsys.readouterr().out
    time.sleep(0.5)
    assert (link.craft / "export/top.txt").exists() and not (tmp_path / "top.txt").exists()


@pytest.mark.parametrize("link", [(True, True)], indirect=True)
def test_absolute_paths_reach_anywhere_when_both_nodes_allow_it(
    link: Link, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    elsewhere = tmp_path / "elsewhere"  # on the "craft", outside its outbox and export
    (elsewhere / "sub").mkdir(parents=True)
    (elsewhere / "report.txt").write_bytes(b"report")
    (elsewhere / "sub" / "deep.bin").write_bytes(b"deep")
    assert link.run(f":{elsewhere}") == 0
    out = capsys.readouterr().out
    assert "report.txt" in out and "sub/  (1 file)" in out
    here = tmp_path / "here"
    here.mkdir()
    assert link.run(f":{elsewhere}/report.txt", str(here)) == 0
    assert (here / "report.txt").read_bytes() == b"report"
    assert link.run("-r", f":{elsewhere}/", str(here / "all")) == 0
    assert (here / "all" / "sub" / "deep.bin").read_bytes() == b"deep"
    # Sending: to a named file, and into a directory that does not exist yet.
    (tmp_path / "up.bin").write_bytes(b"uplink")
    assert link.run(str(tmp_path / "up.bin"), f":{elsewhere}/placed.bin") == 0
    assert link.run(str(tmp_path / "up.bin"), f":{elsewhere}/new/dir/") == 0
    wait_for((elsewhere / "placed.bin").exists)
    wait_for((elsewhere / "new" / "dir" / "up.bin").exists)
    assert (elsewhere / "placed.bin").read_bytes() == b"uplink"
    # Nothing is left behind in the inbox.
    wait_for(
        lambda: not any(p.name.startswith(".anywhere") for p in (link.craft / "inbox").iterdir())
    )
    assert link.run("--rm", f":{elsewhere}/report.txt") == 0
    assert not (elsewhere / "report.txt").exists()


@pytest.mark.parametrize("link", [(True, False), (False, True)], indirect=True)
def test_absolute_paths_need_the_permission_on_both_nodes(
    link: Link, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    secret = tmp_path / "secret.txt"
    secret.write_bytes(b"secret")
    here = tmp_path / "here"
    here.mkdir()
    for argv in ([f":{tmp_path}"], [f":{secret}", str(here)], ["--rm", f":{secret}"]):
        assert link.run(*argv) == 1
        refusal = capsys.readouterr().err
        assert "--allow-anywhere" in refusal or "NOT_PERMITTED" in refusal
    (tmp_path / "up.bin").write_bytes(b"uplink")
    link.run(str(tmp_path / "up.bin"), f":{tmp_path}/placed.bin")
    time.sleep(1.5)
    assert secret.read_bytes() == b"secret" and not (here / "secret.txt").exists()
    assert not (tmp_path / "placed.bin").exists()
    assert not any(p.name.startswith(".anywhere") for p in (link.craft / "inbox").iterdir())


def test_sizes_are_exact_unless_human_readable(
    link: Link, capsys: pytest.CaptureFixture[str]
) -> None:
    assert link.run("-r", ":logs") == 0
    assert "          3,000  logs/a.bin" in capsys.readouterr().out
    assert link.run("-h", "-r", ":logs") == 0
    assert "2.9 KB  logs/a.bin" in capsys.readouterr().out
    # -h is the size option, as in rsync; help is --help.
    with pytest.raises(SystemExit) as stopped:
        link.run("--help")
    assert stopped.value.code == 0
    assert "--human-readable" in capsys.readouterr().out


def test_progress_follows_a_sent_file_to_its_outcome(
    link: Link, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    source = tmp_path / "up.bin"
    source.write_bytes(os.urandom(40_000))
    assert link.run("--progress", "--stats", str(source), ":cmds/") == 0
    out = capsys.readouterr().out
    # Not a terminal: one closing meter line per file, with the time it took.
    assert f"{source} -> :cmds/up.bin" in out
    assert "         40,000 100%" in out and "kB/s" in out and "0:00:0" in out
    assert "Number of files transferred: 1" in out
    assert "Total transferred file size: 40,000 bytes" in out
    # It waited: the file is already there, verified.
    assert (link.craft / "inbox/cmds/up.bin").read_bytes() == source.read_bytes()
    assert link.run("-P", "-h", "--stats", str(source), ":cmds/again.bin") == 0
    out = capsys.readouterr().out
    assert "39.1 KB 100%" in out
    assert "Total transferred file size: 39.1 KB\n" in out  # the unit says it; no "bytes"


def test_wait_follows_a_sent_file_without_a_meter(
    link: Link, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    source = tmp_path / "up.bin"
    source.write_bytes(b"uplink")
    assert link.run("--wait", "-q", str(source), ":plain.bin") == 0
    assert capsys.readouterr().out == ""  # quiet: nothing but errors
    assert (link.craft / "inbox/plain.bin").read_bytes() == b"uplink"


def test_progress_follows_a_fetched_file(
    link: Link, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    assert link.run("--progress", "-v", ":logs/a.bin", str(tmp_path / "got.bin")) == 0
    out = capsys.readouterr().out
    assert f":logs/a.bin -> {tmp_path / 'got.bin'}" in out
    assert "          3,000 100%" in out and "arriving in" in out
    assert (tmp_path / "got.bin").stat().st_size == 3000


def test_a_meter_shows_bytes_percent_rate_and_time_left() -> None:
    from ssync.space_sync.client_cli import Output, duration_text

    assert duration_text(3725) == "1:02:05"
    out = Output(progress=True)
    half = out._meter_text(500_000, 1_000_000, time.monotonic() - 2.0, "")
    assert half.split() == ["500,000", "50%", "250.00kB/s", "0:00:02"]
    human = Output(progress=True, human=True)
    done = human._meter_text(1_000_000, 1_000_000, time.monotonic() - 4.0, "", finished=True)
    assert done.split()[:3] == ["976.6", "KB", "100%"] and done.endswith("0:00:04")
    assert "confirming" in out._meter_text(10, 10, time.monotonic() - 1.0, "confirming")


def test_bwlimit_reads_a_rate_as_rsync_does() -> None:
    import argparse

    from ssync.space_sync.client_cli import rate_limit_bps

    assert rate_limit_bps("100") == 100 * 1024 * 8  # a bare number: KiB per second
    assert rate_limit_bps("2k") == rate_limit_bps("2") == 2 * 1024 * 8
    assert rate_limit_bps("1.5m") == rate_limit_bps("1.5MiB") == int(1.5 * 1024**2 * 8)
    assert rate_limit_bps("1G") == 1024**3 * 8
    assert rate_limit_bps("0") == 0  # no limit
    for bad in ("fast", "-1", "", "10x", "nan"):
        with pytest.raises(argparse.ArgumentTypeError):
            rate_limit_bps(bad)


def test_bwlimit_holds_a_send_and_a_get_to_the_rate(link: Link, tmp_path: Path) -> None:
    # Nodes here send 1000-byte chunks.
    source = tmp_path / "up.bin"
    source.write_bytes(os.urandom(30_000))
    started = time.monotonic()
    assert link.run("--bwlimit", "10", "--wait", "-q", str(source), ":slow/up.bin") == 0
    assert 2.3 < time.monotonic() - started < 10  # 30 chunks at 10 KiB/s: 2.9 s
    assert (link.craft / "inbox/slow/up.bin").read_bytes() == source.read_bytes()
    # A get: the limit travels with the request, and the peer holds itself to it.
    started = time.monotonic()
    assert link.run("--bwlimit", "1", "-q", ":logs/a.bin", str(tmp_path / "got.bin")) == 0
    assert 2.3 < time.monotonic() - started < 10  # 3 chunks at 1 KiB/s: 2.9 s
    assert (tmp_path / "got.bin").stat().st_size == 3000
    # Without the option nothing is held back.
    started = time.monotonic()
    assert link.run("--wait", "-q", str(source), ":fast/up.bin") == 0
    assert time.monotonic() - started < 2


def test_bwlimit_covers_all_the_files_of_one_command(link: Link, tmp_path: Path) -> None:
    for name in ("a.bin", "b.bin"):
        (tmp_path / name).write_bytes(os.urandom(12_000))
    started = time.monotonic()
    sources = [str(tmp_path / "a.bin"), str(tmp_path / "b.bin")]
    assert link.run("--bwlimit", "10", "--wait", "-q", *sources, ":pair/") == 0
    # 24 chunks in all at 10 KiB/s is 2.3 s; each file on a limit of its own, half that.
    assert 1.9 < time.monotonic() - started < 10
    assert (link.craft / "inbox/pair/b.bin").stat().st_size == 12_000


def test_a_pass_is_opened_and_ended_from_the_command_line(
    link: Link, capsys: pytest.CaptureFixture[str]
) -> None:
    assert link.run("pass", "start", "30") == 0
    assert "pass open: 0:00:" in capsys.readouterr().out
    assert link.run("pass") == 0  # its state, changing nothing
    assert "pass open: 0:00:" in capsys.readouterr().out
    assert link.run("pass", "start") == 0
    assert "transmitting until told to stop" in capsys.readouterr().out
    # The craft is still calling, so the ground node goes on answering it.
    assert link.run("pass", "stop") == 0
    assert "answering the peer while it calls" in capsys.readouterr().out
    assert link.run("pass", "start", "30") == 0 and link.run("pass", "end") == 0  # the same
    assert "pass open" not in capsys.readouterr().out.splitlines()[-1]
    assert link.run("-c", "status") == 0
    assert "no pass is open" in capsys.readouterr().out
    assert link.run("pass", "sideways") == 1
    assert "pass start [SECONDS]" in capsys.readouterr().err


def test_bwlimit_is_shared_by_the_files_of_one_get(link: Link, tmp_path: Path) -> None:
    (link.craft / "export" / "logs" / "b.bin").write_bytes(os.urandom(3000))
    started = time.monotonic()
    sources = [":logs/a.bin", ":logs/b.bin"]
    assert link.run("--bwlimit", "2", "-q", *sources, str(tmp_path / "here") + "/") == 0
    # Six chunks at 2 KiB/s is 2.9 s; were each file on a limit of its own, half that.
    assert 2.4 < time.monotonic() - started < 12
    assert (tmp_path / "here" / "b.bin").stat().st_size == 3000


def test_a_pass_length_that_would_never_end_is_refused(
    link: Link, capsys: pytest.CaptureFixture[str]
) -> None:
    assert link.run("pass", "start", "inf") == 1
    assert "up to" in capsys.readouterr().err
    assert link.run("pass") == 0  # and asking for the state still works


def test_a_listing_cannot_send_a_recursive_get_outside_its_destination(
    link: Link,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    # The listing is the peer's word, and may be forged by anyone who can send
    # from its address. Names that are not below what was asked for, or that
    # climb, are not fetched.
    hostile = [
        {"path": "logs/a.bin", "size": 3000},
        {"path": "logsX/etc/cron.d/evil", "size": 1},  # sliced, this is /etc/cron.d/evil
        {"path": "logs/../../evil", "size": 1},
        {"path": "logs//etc/evil", "size": 1},
        {"path": "elsewhere/evil", "size": 1},
    ]
    monkeypatch.setattr(Client, "listing", lambda self, path: hostile)
    here = tmp_path / "here"
    here.mkdir()
    assert link.run("-n", "-r", ":logs/", str(here) + "/") == 0
    planned = capsys.readouterr()
    assert [line for line in planned.out.splitlines() if "would get" in line] == [
        f"would get :logs/a.bin -> {here / 'a.bin'}  3,000"
    ]
    assert planned.err.count("ignoring") == 4
    assert link.run("-r", ":logs/", str(here) + "/") == 0
    assert sorted(p.name for p in here.rglob("*")) == ["a.bin"]
    assert not (tmp_path / "evil").exists()


def test_two_sources_saved_under_one_name_are_refused(
    link: Link, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    (link.craft / "export" / "logs" / "top.txt").write_bytes(b"another top")
    here = tmp_path / "here"
    here.mkdir()
    assert link.run(":top.txt", ":logs/top.txt", str(here) + "/") == 2  # a usage error
    assert "both be saved as top.txt" in capsys.readouterr().err
    assert not list(here.iterdir())


@pytest.mark.parametrize("link", [(True, True)], indirect=True)
def test_a_file_that_cannot_be_placed_is_not_reported_as_delivered(
    link: Link, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    locked = tmp_path / "locked"
    locked.mkdir()
    locked.chmod(0o500)  # the peer cannot write here
    source = tmp_path / "up.bin"
    source.write_bytes(b"uplink")
    try:
        assert link.run("--wait", str(source), f":{locked}/up.bin") == 1
        assert "refused" in capsys.readouterr().err
        assert not (locked / "up.bin").exists()
        # It arrived and verified; it is kept in the inbox, where it can be found.
        held = [p for p in (link.craft / "inbox").rglob("up.bin")]
        assert len(held) == 1 and held[0].read_bytes() == b"uplink"
        # Where it can be written, the same send is confirmed as before.
        assert link.run("--wait", str(source), f":{tmp_path}/open/up.bin") == 0
        assert (tmp_path / "open" / "up.bin").read_bytes() == b"uplink"
    finally:
        locked.chmod(0o700)


@pytest.mark.parametrize("link", [(True, True)], indirect=True)
@pytest.mark.parametrize("inside", [True, False])
def test_absolute_tree_preserves_distinct_logs(link: Link, tmp_path: Path, inside: bool) -> None:
    source = (link.craft / "export" if inside else tmp_path) / "tree"
    for name in ("A", "B"):
        (source / name).mkdir(parents=True)
        (source / name / "log").write_text(name)
    destination = tmp_path / "restored"
    assert link.run("-r", f":{source}/", str(destination)) == 0
    assert [(destination / name / "log").read_text() for name in ("A", "B")] == ["A", "B"]


def test_failed_final_copy_preserves_destination(
    link: Link, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync import storage

    destination = tmp_path / "keep"
    destination.write_bytes(b"previous")

    def fail(source: Path, staged: Path) -> None:
        staged.write_bytes(b"partial")
        raise OSError("full disk")

    monkeypatch.setattr(storage.shutil, "copy2", fail)
    assert link.run(":top.txt", str(destination)) != 0
    assert destination.read_bytes() == b"previous"
    assert not list(tmp_path.glob(".ssync-copy-*"))


def test_waited_push_retains_every_receipt(
    link: Link, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync import node_control

    monkeypatch.setattr(node_control, "_PUSHES_REMEMBERED", 2)
    sources = []
    for name in ("one", "two", "three"):
        source = tmp_path / name
        source.write_text(name)
        sources.append(str(source))
    assert link.run("--wait", *sources, ":batch/") == 0
    assert [(link.craft / "inbox/batch" / Path(path).name).read_text() for path in sources] == [
        "one",
        "two",
        "three",
    ]


def test_get_rejects_replaced_inbox_file_before_local_publication(
    link: Link, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    wait = Client.wait_arrival

    def replace(client: Client, landing: str, *args: object, **kwargs: object) -> bool:
        confirmed = wait(client, landing)
        assert confirmed
        (link.ground / "inbox" / landing).write_bytes(b"new")
        return confirmed

    monkeypatch.setattr(Client, "wait_arrival", replace)
    destination = tmp_path / "saved"
    destination.write_bytes(b"keep")
    assert link.run(":top.txt", str(destination)) != 0
    assert destination.read_bytes() == b"keep"


@pytest.mark.parametrize("dangling", [False, True])
def test_get_to_a_symlink_preserves_the_link_and_updates_its_target(
    link: Link, tmp_path: Path, dangling: bool
) -> None:
    target = tmp_path / "target"
    if not dangling:
        target.write_bytes(b"old")
    alias = tmp_path / "alias"
    alias.symlink_to(target.name)
    assert link.run(":top.txt", str(alias)) == 0
    assert alias.readlink() == Path(target.name)
    assert target.read_bytes() == b"top"


def test_final_copy_reads_the_verified_inode_during_a_directory_swap(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from ssync.space_sync import storage

    inbox, replacement, parked = (tmp_path / name for name in ("in", "new", "old"))
    inbox.mkdir()
    replacement.mkdir()
    source = inbox / "file"
    source.write_bytes(b"verified")
    (replacement / "file").write_bytes(b"unrelated")
    expected = storage.file_identity(source.stat())
    copy = storage.shutil.copy2

    def swap_during_copy(opened: Path, staged: Path) -> None:
        inbox.rename(parked)
        replacement.rename(inbox)
        try:
            copy(opened, staged)
        finally:
            inbox.rename(replacement)
            parked.rename(inbox)

    monkeypatch.setattr(storage.shutil, "copy2", swap_during_copy)
    target = tmp_path / "copy"
    storage.copy_file_atomic(source, target, expected)
    assert target.read_bytes() == b"verified"


@pytest.mark.parametrize("link", [(True, True)], indirect=True)
@pytest.mark.parametrize("take", [False, True])
def test_mixed_absolute_and_relative_fetch_keep_both_versions(
    link: Link, tmp_path: Path, take: bool
) -> None:
    relative = link.craft / "export/logs/a.bin"
    relative.write_bytes(b"relative contents")
    outside = tmp_path / "external/logs"
    outside.mkdir(parents=True)
    absolute = outside / "a.bin"
    absolute.write_bytes(b"absolute contents")
    target = tmp_path / "received"
    flags = ["--remove-source"] if take else []
    assert link.run("-r", *flags, ":logs/a.bin", f":{outside}", str(target)) == 0
    assert (target / "a.bin").read_bytes() == b"relative contents"
    assert (target / "logs/a.bin").read_bytes() == b"absolute contents"
    if take:
        wait_for(lambda: not relative.exists() and not absolute.exists())
    else:
        assert relative.exists() and absolute.exists()


def test_take_refuses_destination_aliases_before_requesting_either_source(
    link: Link, tmp_path: Path
) -> None:
    here = tmp_path / "here"
    here.mkdir()
    (here / "top.txt").symlink_to("a.bin")
    assert link.run("--remove-source", ":top.txt", ":logs/a.bin", str(here)) == 2
    assert (link.craft / "export/top.txt").read_bytes() == b"top"
    assert (link.craft / "export/logs/a.bin").is_file()
    assert not (here / "a.bin").exists()


@pytest.mark.parametrize("in_place", [False, True])
def test_get_detects_same_inode_rewrite_during_publication(
    link: Link, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, in_place: bool
) -> None:
    from ssync.space_sync.storage import ReceiverStorage

    inbox = link.ground / "inbox"
    arrived = inbox / "top.txt"
    original = ReceiverStorage.replace

    def rewrite(
        self: ReceiverStorage, source: str, destination: str, *, destination_internal: bool = False
    ) -> None:
        original(self, source, destination, destination_internal=destination_internal)
        if self.root == inbox and destination == "top.txt":
            # This runs before the receiver can sample its final ctime.
            st = arrived.stat()
            arrived.write_bytes(b"BAD")
            os.utime(arrived, ns=(st.st_atime_ns, st.st_mtime_ns))
            assert arrived.stat().st_ino == st.st_ino

    monkeypatch.setattr(ReceiverStorage, "replace", rewrite)
    target = arrived if in_place else tmp_path / "saved"
    target.write_bytes(b"keep")
    assert link.run(":top.txt", str(target)) != 0
    assert arrived.read_bytes() == b"BAD"
    if not in_place:
        assert target.read_bytes() == b"keep"


def test_recursive_take_refuses_a_file_that_would_be_another_files_parent(
    link: Link, tmp_path: Path
) -> None:
    exported = link.craft / "export"
    (exported / "old").write_bytes(b"file")
    assert link.run("--remove-source", "-r", ":old", ":logs/", str(tmp_path / "copies")) == 2
    assert (exported / "old").read_bytes() == b"file"
    assert (exported / "logs/old/c.bin").is_file()
