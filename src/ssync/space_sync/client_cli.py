"""`ssync`: move files between this node and its peer.

    ssync FILE... :DIR/           send files to the peer
    ssync -r DIR :DIR/            send a directory (DIR/ sends its contents)
    ssync -r :DIR DEST            get a directory
    ssync -n ...                  dry run: show what would happen
    ssync --include '*.txt' --exclude 'tmp/*' ...   choose files by pattern
    ssync :PATH... DEST           get files from the peer
    ssync --remove-source :PATH DEST   take: get, then the peer removes its copy
    ssync :PATH                   list the peer's files
    ssync --rm :PATH...           delete files on the peer
    ssync                         open the interactive prompt (also: ssync term)
    ssync -c "COMMAND"            run one prompt command and exit

A leading colon marks the peer's side; there is one peer, so no host is named.
:PATH is below the peer's outbox (for sending: its inbox). :/PATH is absolute,
anywhere on the peer, and needs --allow-anywhere on both nodes.
Everything goes through the local node (`ssyncd`), which must be running.
Files from the peer arrive in the node's inbox and are then copied to DEST.
"""

from __future__ import annotations

import argparse
import cmd
import fnmatch
import json
import os
import posixpath
import shlex
import shutil
import sys
import time
from dataclasses import dataclass
from pathlib import Path
from typing import Any

from .node_control import ControlError, call, find_control_socket

PROMPT_COMMANDS = (
    "ls [PATH]            list the peer's files",
    "cd [PATH], pwd       move around the peer's files",
    "lcd [DIR], lpwd      move around local files",
    "get PATH [--now]     fetch a file into the inbox",
    "take PATH [--now]    fetch a file; the peer removes it once it has arrived",
    "put FILE [NAME] [--now]   send a local file",
    "rm PATH              delete a file on the peer",
    "queue [--local]      files the peer is sending (or this node is sending)",
    "cancel PATH [--local]     stop a file in flight",
    "status               the node, its link and its transfers",
    "quit",
)


class UsageError(Exception):
    pass


def size_text(value: int) -> str:
    size = float(value)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} GB"


def remote_join(base: str, path: str) -> str:
    """A path on the peer, relative to ``base`` unless it starts with a slash."""
    joined = posixpath.normpath(posixpath.join("/", base, path)).lstrip("/")
    return "" if joined == "." else joined


def remote_path(text: str) -> str:
    """What follows the colon: below the peer's outbox, or absolute with a slash."""
    if text.startswith("/"):
        return posixpath.normpath(text)
    return remote_join("", text)


class Client:
    """One connection's worth of requests to the local node."""

    def __init__(self, control_socket: Path) -> None:
        self.control_socket = control_socket

    def call(self, op: str, **fields: Any) -> dict[str, Any]:
        answer = call(self.control_socket, {"op": op, **fields})
        answer.pop("ok", None)
        return answer

    def listing(self, path: str) -> list[dict[str, Any]]:
        files: list[dict[str, Any]] = self.call("ls", path=path, recursive=True)["files"]
        return files

    def push(self, source: Path, remote: str, *, now: bool = False) -> str:
        """Send a file: into the peer's inbox, or to an absolute path on the peer."""
        where = {"destination": remote} if remote.startswith("/") else {"remote_name": remote}
        answer = self.call("push", source=str(source.resolve()), now=now, **where)
        return str(answer["transfer_id"])

    def fetch(self, path: str, *, now: bool = False, take: bool = False) -> str:
        """Ask for a file; returns where it lands, relative to the inbox."""
        return str(self.call("take" if take else "get", path=path, now=now)["landing"])

    def wait_arrival(self, landing: str, poll_s: float = 0.3) -> bool:
        """Block until the file has arrived; True when it was verified."""
        while True:
            answer = self.call("arrived", path=landing)
            if answer["arrived"]:
                return bool(answer["verified"])
            time.sleep(poll_s)

    def inbox(self) -> Path | None:
        directory = self.call("status")["status"]["inbox_dir"]
        return Path(directory) if directory else None


def fold_listing(files: list[dict[str, Any]], base: str) -> list[tuple[str, int, int]]:
    """One directory level of a recursive listing: (name, size, files inside).

    Directories come first, named with a trailing slash and their total size.
    """
    prefix = f"{base}/" if base else ""
    directories: dict[str, list[int]] = {}
    here: list[tuple[str, int, int]] = []
    for item in files:
        path = str(item["path"])
        if not path.startswith(prefix):
            continue
        rest = path[len(prefix) :]
        size = int(item.get("size", 0))
        head, slash, _ = rest.partition("/")
        if slash:
            entry = directories.setdefault(head, [0, 0])
            entry[0] += size
            entry[1] += 1
        else:
            here.append((rest, size, 0))
    folded = [(f"{name}/", total, count) for name, (total, count) in sorted(directories.items())]
    return folded + sorted(here)


def print_listing(files: list[dict[str, Any]], base: str, *, recursive: bool) -> None:
    if recursive:
        for item in files:
            print(f"{size_text(int(item.get('size', 0))):>10}  {item['path']}")
        return
    for name, size, count in fold_listing(files, base):
        detail = f"  ({count} file{'s' if count != 1 else ''})" if count else ""
        print(f"{size_text(size):>10}  {name}{detail}")


def print_status(status: dict[str, Any]) -> None:
    heard = status["peer_heard_s_ago"]
    print(f"node {status['node_id'][:8]} on port {status['bind_port']}")
    print(
        f"peer {status['peer']}: {status['link']}"
        + (f", heard {heard:.1f} s ago" if heard is not None else ", never heard")
    )
    for name in ("inbox", "outbox"):
        print(f"{name}: {status.get(f'{name}_dir') or 'off'}")
    browsing = status.get("export_dir")
    if browsing != status.get("outbox_dir"):
        print(f"the peer may browse: {browsing or 'nothing'}")
    print(f"sending {len(status['sending'])} file(s), receiving {status['receiving']}")
    for item in status["sending"]:
        done = item["sent_chunks"] * 100 // max(1, item["chunks"])
        print(f"  -> {item['path']}  {size_text(item['size'])}  {done}%")
    counts: dict[str, int] = {}
    for item in status["outbox"]:
        state = item["state"]
        if state == "sent_unconfirmed" and not item.get("finished", True):
            state = "unconfirmed, more passes due"
        counts[state] = counts.get(state, 0) + 1
    if counts:
        print("outbox: " + ", ".join(f"{n} {state}" for state, n in sorted(counts.items())))
    if status["peer_listing_age_s"] is not None:
        print(
            f"peer listing: {status['peer_listing_files']} files, "
            f"{status['peer_listing_age_s']:.0f} s old"
        )


@dataclass(frozen=True)
class Selection:
    """Which files a transfer covers, and whether it only reports them."""

    include: tuple[str, ...] = ()
    exclude: tuple[str, ...] = ()
    dry_run: bool = False

    def wants(self, relative: str) -> bool:
        """With includes, a file must match one; it must match no exclude.

        A pattern is matched against the path below the source and against the
        file's own name, so ``*.txt`` and ``tmp/*`` both do what they look like.
        """
        name = posixpath.basename(relative)

        def matches(pattern: str) -> bool:
            return fnmatch.fnmatch(relative, pattern) or fnmatch.fnmatch(name, pattern)

        if self.include and not any(matches(pattern) for pattern in self.include):
            return False
        return not any(matches(pattern) for pattern in self.exclude)


def local_files(source_text: str, recursive: bool, select: Selection) -> list[tuple[Path, str]]:
    """Files to send for one local source, with the names they take on the peer.

    As with rsync, ``dir`` sends the directory itself (``dir/a``) and ``dir/``
    sends what is in it (``a``). Filters apply to the path below the source.
    """
    source = Path(source_text).expanduser()
    if source.is_dir():
        if not recursive:
            raise UsageError(f"{source} is a directory (use -r)")
        prefix = "" if source_text.endswith("/") or not source.name else f"{source.name}/"
        found = []
        for root, dirs, names in os.walk(source):
            dirs[:] = sorted(d for d in dirs if not d.startswith("."))
            for name in sorted(names):
                full = Path(root) / name
                below = full.relative_to(source).as_posix()
                if not name.startswith(".") and full.is_file() and select.wants(below):
                    found.append((full, prefix + below))
        return found
    if not source.is_file():
        raise UsageError(f"{source} is not a file")
    return [(source, source.name)] if select.wants(source.name) else []


def push_sources(
    client: Client,
    sources: list[str],
    remote: str,
    *,
    recursive: bool,
    now: bool,
    select: Selection,
) -> int:
    """Send local files to ``remote``: a directory when it ends in a slash or is
    empty, or when there is more than one file; otherwise the file's new name."""
    items = [item for source in sources for item in local_files(source, recursive, select)]
    as_directory = remote == "" or remote.endswith("/") or len(items) > 1
    for full, relative in items:
        if remote.startswith("/"):
            name = posixpath.join(remote, relative) if as_directory else remote
        else:
            name = remote_join(remote, relative) if as_directory else remote_join("", remote)
        if select.dry_run:
            print(f"would send {full} -> :{name}")
            continue
        client.push(full, name, now=now)
        print(f"queued {full} -> :{name}")
    return len(items)


def remote_files(
    client: Client, source_text: str, recursive: bool, select: Selection
) -> list[tuple[str, str, int]]:
    """Files to fetch for one source on the peer: (path, local name, size).

    Without ``-r`` the source is one file. With it, a directory is fetched
    whole: ``:dir`` as ``dir/...`` and ``:dir/`` as its contents.
    """
    path = remote_path(source_text)
    if recursive:
        try:
            listed = client.listing(path)
        except ControlError:
            listed = None  # not a directory: fetch it as a file
        if listed is not None:
            name = posixpath.basename(path)
            prefix = "" if source_text.endswith("/") or not name else f"{name}/"
            base = path if path.endswith("/") or not path else f"{path}/"
            found = []
            for item in listed:
                below = str(item["path"])[len(base) :]
                if select.wants(below):
                    found.append((str(item["path"]), prefix + below, int(item.get("size", 0))))
            return found
    name = posixpath.basename(path)
    return [(path, name, -1)] if select.wants(name) else []


def get_sources(
    client: Client,
    sources: list[str],
    destination: Path,
    *,
    recursive: bool,
    now: bool,
    take: bool,
    wait: bool,
    select: Selection,
) -> bool:
    """Fetch files from the peer; with ``wait``, copy each to ``destination``."""
    items = [item for source in sources for item in remote_files(client, source, recursive, select)]
    into_directory = destination.is_dir() or len(items) > 1 or any("/" in n for _, n, _ in items)
    if into_directory and destination.exists() and not destination.is_dir():
        raise UsageError(f"{destination} must be a directory to hold several files")

    def target_for(name: str) -> Path:
        return destination / name if into_directory else destination

    if select.dry_run:
        for path, name, size in items:
            detail = f"  {size_text(size)}" if size >= 0 else ""
            print(f"would {'take' if take else 'get'} :{path} -> {target_for(name)}{detail}")
        return True
    inbox = client.inbox()
    if inbox is None:
        raise ControlError("this node has no inbox, so it cannot receive files")
    landings = [(path, name, client.fetch(path, now=now, take=take)) for path, name, _ in items]
    if not wait:
        for _, _, landing in landings:
            print(f"asked for :{landing}; it will arrive in {inbox / landing}")
        return True
    ok = True
    for path, name, landing in landings:
        print(f"waiting for :{path} (Ctrl-C leaves it arriving in {inbox})", flush=True)
        if not client.wait_arrival(landing):
            print(f"ssync: :{path} arrived but failed its check", file=sys.stderr)
            ok = False
            continue
        arrived = inbox / landing
        target = target_for(name)
        if target.resolve() != arrived.resolve():
            target.parent.mkdir(parents=True, exist_ok=True)
            shutil.copy2(arrived, target)
        print(f"{target}  {size_text(arrived.stat().st_size)}")
    return ok


class Prompt(cmd.Cmd):
    """The interactive prompt: ftp-style commands against the peer."""

    intro = "ssync: type help for commands, quit to leave"

    def __init__(self, client: Client) -> None:
        super().__init__()
        self.client = client
        self.remote_dir = ""
        self.failed = False
        self._names: list[str] = []
        self._set_prompt()

    def _set_prompt(self) -> None:
        self.prompt = f"ssync:/{self.remote_dir}> "

    # Each command reports its own failure and leaves the prompt running.
    def onecmd(self, line: str) -> bool:
        try:
            return bool(super().onecmd(line))
        except (ControlError, UsageError, OSError, ValueError) as exc:
            self.failed = True
            print(f"ssync: {exc}", file=sys.stderr)
            return False

    def emptyline(self) -> bool:
        return False

    def default(self, line: str) -> None:
        raise UsageError(f"unknown command {line.split()[0]!r}; type help")

    @staticmethod
    def _split(line: str, flags: tuple[str, ...] = ()) -> tuple[list[str], set[str]]:
        words = shlex.split(line)
        unknown = [w for w in words if w.startswith("--") and w not in flags]
        if unknown:
            raise UsageError(f"unknown option {unknown[0]}")
        return [w for w in words if not w.startswith("--")], {w for w in words if w in flags}

    def _remote(self, path: str) -> str:
        return remote_join(self.remote_dir, path)

    def _one(self, line: str, what: str, flags: tuple[str, ...] = ()) -> tuple[str, set[str]]:
        words, chosen = self._split(line, flags)
        if len(words) != 1:
            raise UsageError(f"usage: {what}")
        return words[0], chosen

    def do_help(self, arg: str) -> None:
        print("\n".join(f"  {line}" for line in PROMPT_COMMANDS))

    def do_ls(self, line: str) -> None:
        words, chosen = self._split(line, ("--all",))
        if len(words) > 1:
            raise UsageError("usage: ls [PATH] [--all]")
        base = self._remote(words[0] if words else "")
        files = self.client.listing(base)
        self._names = [name for name, _, _ in fold_listing(files, base)]
        print_listing(files, base, recursive="--all" in chosen)

    def do_cd(self, line: str) -> None:
        words, _ = self._split(line)
        if len(words) > 1:
            raise UsageError("usage: cd [PATH]")
        target = self._remote(words[0]) if words else ""
        if target:
            self.client.listing(target)  # refused if there is no such directory
        self.remote_dir = target
        self._names = []
        self._set_prompt()

    def do_pwd(self, line: str) -> None:
        print(f"/{self.remote_dir}")

    def do_lcd(self, line: str) -> None:
        words, _ = self._split(line)
        os.chdir(Path(words[0]).expanduser() if words else Path.home())
        print(Path.cwd())

    def do_lpwd(self, line: str) -> None:
        print(Path.cwd())

    def _fetch(self, line: str, *, take: bool) -> None:
        path, chosen = self._one(line, f"{'take' if take else 'get'} PATH [--now]", ("--now",))
        landing = self.client.fetch(self._remote(path), now="--now" in chosen, take=take)
        inbox = self.client.inbox()
        print(
            f"asked for :{landing}; it will arrive in {inbox / landing if inbox else 'the inbox'}"
        )

    def do_get(self, line: str) -> None:
        self._fetch(line, take=False)

    def do_take(self, line: str) -> None:
        self._fetch(line, take=True)

    def do_put(self, line: str) -> None:
        words, chosen = self._split(line, ("--now",))
        if not 1 <= len(words) <= 2:
            raise UsageError("usage: put FILE [NAME] [--now]")
        source = Path(words[0]).expanduser()
        if not source.is_file():
            raise UsageError(f"{source} is not a file")
        name = self._remote(words[1] if len(words) == 2 else source.name)
        self.client.push(source, name, now="--now" in chosen)
        print(f"queued {source} -> :{name}")

    do_push = do_put

    def do_rm(self, line: str) -> None:
        path, _ = self._one(line, "rm PATH")
        self.client.call("rm", path=self._remote(path))
        print(f"deleted :{self._remote(path)}")

    def do_queue(self, line: str) -> None:
        _, chosen = self._split(line, ("--local",))
        for item in self.client.call("queue", local="--local" in chosen)["files"]:
            print(f"{size_text(int(item.get('size', 0))):>10}  {item['path']}")

    def do_cancel(self, line: str) -> None:
        path, chosen = self._one(line, "cancel PATH [--local]", ("--local",))
        local = "--local" in chosen
        self.client.call("cancel", path=path if local else self._remote(path), local=local)
        print("cancelled")

    def do_status(self, line: str) -> None:
        print_status(self.client.call("status")["status"])

    def do_quit(self, line: str) -> bool:
        return True

    do_exit = do_quit

    def do_EOF(self, line: str) -> bool:  # noqa: N802 - the name cmd looks up for Ctrl-D
        print()
        return True

    def completedefault(self, text: str, line: str, begidx: int, endidx: int) -> list[str]:
        """Complete names on the peer from the last listing of this directory."""
        if not self._names:
            try:
                files = self.client.listing(self.remote_dir)
            except (ControlError, OSError):
                return []
            self._names = [name for name, _, _ in fold_listing(files, self.remote_dir)]
        return [name for name in self._names if name.startswith(text)]


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(
        prog="ssync",
        description=(
            "Move files between this node and its peer. A leading colon marks the "
            "peer's side: ssync FILE :DIR/ sends, ssync :PATH DEST gets, ssync :PATH lists."
        ),
        epilog=(
            "With no arguments, or as `ssync term`, opens an interactive prompt. "
            "Other commands: ssync monitor, ssync lab, ssync bench, ssync config. "
            "The node itself is `ssyncd`."
        ),
    )
    parser.add_argument("paths", nargs="*", help="Sources, then the destination")
    parser.add_argument(
        "-r", "--recursive", action="store_true", help="Send or get whole directories"
    )
    parser.add_argument(
        "-n",
        "--dry-run",
        action="store_true",
        help="Show what would be sent, fetched or deleted, and do nothing",
    )
    parser.add_argument(
        "--include",
        action="append",
        default=[],
        metavar="PATTERN",
        help="Only files matching this glob (repeatable), e.g. '*.txt'",
    )
    parser.add_argument(
        "--exclude",
        action="append",
        default=[],
        metavar="PATTERN",
        help="Skip files matching this glob (repeatable), e.g. 'tmp/*'",
    )
    parser.add_argument("--now", action="store_true", help="Go ahead of everything else")
    parser.add_argument(
        "--remove-source",
        action="store_true",
        help="Take: the peer removes each file once it has arrived here",
    )
    parser.add_argument("--rm", action="store_true", help="Delete the named files on the peer")
    parser.add_argument(
        "--no-wait",
        action="store_true",
        help="When getting, do not wait: leave the files to arrive in the inbox",
    )
    parser.add_argument("-c", "--command", help="Run one prompt command and exit")
    parser.add_argument("--port", type=int, default=9000, help="The local node's port")
    parser.add_argument("--control-socket", type=Path, help="The local node's control socket")
    parser.add_argument("--json", dest="json_output", action="store_true")
    return parser


def run_prompt(client: Client, command: str | None = None) -> int:
    prompt = Prompt(client)
    if command is not None:
        prompt.onecmd(command)
        return 1 if prompt.failed else 0
    try:
        import readline  # noqa: F401 - enables line editing and completion

        readline.set_completer_delims(" \t\n")
    except ImportError:
        pass
    try:
        prompt.cmdloop()
    except KeyboardInterrupt:
        print()
    return 0


def main(argv: list[str]) -> int:
    if argv[:1] == ["term"]:
        argv = argv[1:]
    args = build_parser().parse_args(argv)
    client = Client(args.control_socket or find_control_socket(args.port))
    try:
        return _run(args, client)
    except UsageError as exc:
        print(f"ssync: {exc}", file=sys.stderr)
        return 2
    except ControlError as exc:
        print(f"ssync: {exc}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        print()
        return 130


def _run(args: argparse.Namespace, client: Client) -> int:
    paths: list[str] = args.paths
    if args.command is not None:
        if paths:
            raise UsageError("-c takes the whole command in quotes")
        return run_prompt(client, args.command)
    if not paths:
        return run_prompt(client)
    remote = [path.startswith(":") for path in paths]
    select = Selection(tuple(args.include), tuple(args.exclude), args.dry_run)
    if args.rm:
        if not all(remote):
            raise UsageError("--rm deletes files on the peer; name them as :PATH")
        for path in paths:
            if args.dry_run:
                print(f"would delete {path}")
                continue
            client.call("rm", path=remote_path(path[1:]))
            print(f"deleted {path}")
        return 0
    if len(paths) == 1:
        if not remote[0]:
            raise UsageError("name a destination, such as :DIR/ (or :PATH to list)")
        base = remote_path(paths[0][1:])
        files = client.listing(base)
        if args.json_output:
            print(json.dumps(files))
        else:
            print_listing(files, base, recursive=args.recursive)
        return 0
    sources, destination = paths[:-1], paths[-1]
    if all(remote[:-1]) and not remote[-1]:
        ok = get_sources(
            client,
            [path[1:] for path in sources],
            Path(destination).expanduser(),
            recursive=args.recursive,
            now=args.now,
            take=args.remove_source,
            wait=not args.no_wait,
            select=select,
        )
        return 0 if ok else 1
    if not any(remote[:-1]) and remote[-1]:
        if args.remove_source:
            raise UsageError("--remove-source applies to files taken from the peer")
        sent = push_sources(
            client,
            sources,
            destination[1:],
            recursive=args.recursive,
            now=args.now,
            select=select,
        )
        if not sent:
            print("ssync: nothing to send", file=sys.stderr)
        return 0 if sent else 1
    raise UsageError("give local sources and a :DEST, or :SOURCES and a local destination")
