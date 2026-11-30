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
import math
import os
import posixpath
import shlex
import stat
import sys
import time
import uuid
from collections.abc import Iterator, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any, TypeVar

from .node_control import ControlError, call, find_control_socket
from .node_requests import MAX_RATE_LIMIT_BPS, MIN_RATE_LIMIT_BPS
from .storage import (
    ReceiptDigest,
    check_file_version,
    copy_file_atomic,
    copy_file_atomic_in_dir,
)
from .types import ChecksumType

_T = TypeVar("_T")


def _batched(items: Sequence[_T], size: int) -> Iterator[Sequence[_T]]:
    for start in range(0, len(items), size):
        yield items[start : start + size]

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
    "pass start [SECONDS] | pass stop  let this node transmit unasked, or stop it",
    "quit",
)


class UsageError(Exception):
    pass


class _Stall:
    """Notices when something being waited on has stopped changing."""

    def __init__(self, timeout_s: float) -> None:
        self.timeout_s = timeout_s
        self._seen: object = object()
        self._since = time.monotonic()

    def over(self, state: object) -> bool:
        now = time.monotonic()
        if state != self._seen:
            self._seen, self._since = state, now
        return self.timeout_s > 0 and now - self._since > self.timeout_s


def size_text(value: int) -> str:
    size = float(value)
    for unit in ("B", "KB", "MB", "GB"):
        if size < 1024 or unit == "GB":
            return f"{size:.0f} {unit}" if unit == "B" else f"{size:.1f} {unit}"
        size /= 1024
    return f"{size:.1f} GB"


def exact_text(value: int) -> str:
    return f"{value:,}"


def rate_limit_bps(text: str) -> int:
    """``--bwlimit`` as rsync reads it, in bits per second.

    A number is in units of 1024 bytes per second; a K, M or G suffix names the
    unit instead (``1.5m`` is 1.5 MiB per second). 0 means no limit.
    """
    value = text.strip().lower()
    for unit in ("ib", "b"):  # 1.5m, 1.5mb and 1.5mib are the same rate
        if value[-len(unit) - 1 : -len(unit)] in ("k", "m", "g") and value.endswith(unit):
            value = value[: -len(unit)]
    scale = {"k": 1024, "m": 1024**2, "g": 1024**3}.get(value[-1:], 0)
    try:
        amount = float(value[:-1] if scale else value)
    except ValueError:
        amount = -1.0
    if not (0 <= amount < float("inf")):
        raise argparse.ArgumentTypeError(f"{text!r} is not a rate such as 500, 1.5m or 0")
    scaled = amount * (scale or 1024) * 8
    if scaled > MAX_RATE_LIMIT_BPS:
        raise argparse.ArgumentTypeError("rate exceeds the 64-bit wire limit")
    bps = int(scaled)
    if amount > 0 and bps < MIN_RATE_LIMIT_BPS:
        # Not rounded down to 0, which would mean no limit at all.
        raise argparse.ArgumentTypeError(
            f"{text!r} is below the slowest limit, {MIN_RATE_LIMIT_BPS} bit/s; 0 means no limit"
        )
    return bps


def duration_text(seconds: float) -> str:
    whole = max(0, int(seconds))
    return f"{whole // 3600}:{whole % 3600 // 60:02d}:{whole % 60:02d}"


class Output:
    """What the command prints: file lines, a progress meter, a closing summary.

    The choices follow rsync: sizes are exact bytes unless ``human``, ``progress``
    draws a meter per file, ``verbose`` adds detail, ``quiet`` leaves only errors.
    """

    def __init__(
        self,
        *,
        human: bool = False,
        progress: bool = False,
        verbose: int = 0,
        quiet: bool = False,
        stats: bool = False,
    ) -> None:
        self.human, self.progress, self.verbose = human, progress and not quiet, verbose
        self.quiet, self.stats = quiet, stats
        self.live = sys.stdout.isatty()  # redraw one line; otherwise one line per file
        self.started = time.monotonic()
        self.files = 0
        self.bytes = 0
        self._meter_width = 0

    def size(self, value: int) -> str:
        return size_text(value) if self.human else exact_text(value)

    def amount(self, value: int) -> str:
        """A size for a sentence: ``2.9 MB``, or ``3,000,000 bytes``."""
        return size_text(value) if self.human else f"{exact_text(value)} bytes"

    def rate(self, bytes_per_s: float) -> str:
        if self.human:
            return f"{size_text(int(bytes_per_s))}/s"
        return f"{bytes_per_s / 1000:,.2f}kB/s"

    def line(self, text: str) -> None:
        if not self.quiet:
            print(text, flush=True)

    def detail(self, text: str) -> None:
        if self.verbose and not self.quiet:
            print(text, flush=True)

    def meter(self, done: int, size: int, since: float, note: str = "") -> None:
        """One file's progress: bytes, percent, rate, and time left (or taken)."""
        if not self.progress or not self.live:
            return
        self._draw(self._meter_text(done, size, since, note), end="")

    def meter_done(self, size: int, since: float, note: str = "") -> None:
        """The closing line of a file's meter, with the time it took."""
        if self.progress:
            self._draw(self._meter_text(size, size, since, note, finished=True), end="\n")
        self._meter_width = 0

    def _meter_text(
        self, done: int, size: int, since: float, note: str, finished: bool = False
    ) -> str:
        elapsed = max(time.monotonic() - since, 1e-6)
        speed = done / elapsed
        percent = 100 if size <= 0 else min(100, done * 100 // size)
        if finished:
            clock = duration_text(elapsed)
        elif speed > 0 and size > done:
            clock = duration_text((size - done) / speed)
        else:
            clock = "-:--:--"
        text = f"{self.size(done):>15} {percent:3d}% {self.rate(speed):>12} {clock:>9}"
        return f"{text}  {note}" if note else text

    def _draw(self, text: str, end: str) -> None:
        if self.live:
            padded = text.ljust(self._meter_width)
            self._meter_width = len(text)
            print(f"\r{padded}", end=end, flush=True)
        else:
            print(text, flush=True)

    def count(self, size: int) -> None:
        self.files += 1
        self.bytes += max(0, size)

    def summary(self) -> None:
        if not self.stats or self.quiet:
            return
        elapsed = max(time.monotonic() - self.started, 1e-6)
        print(f"\nNumber of files transferred: {self.files:,}")
        print(f"Total transferred file size: {self.amount(self.bytes)}")
        print(f"Elapsed: {duration_text(elapsed)}  average {self.rate(self.bytes / elapsed)}")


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
        self._limit: dict[str, Any] = {}
        self.arrival_identity: tuple[int, ...] | None = None
        self.arrival_digest: ReceiptDigest | None = None
        self._fetch_ids: dict[str, str] = {}
        # Give up waiting on a file that has made no progress for this long (0: never).
        self.stall_timeout_s = 0.0

    def call(self, op: str, **fields: Any) -> dict[str, Any]:
        answer = call(self.control_socket, {"op": op, **fields})
        answer.pop("ok", None)
        return answer

    def listing(self, path: str) -> list[dict[str, Any]]:
        files: list[dict[str, Any]] = self.call("ls", path=path, recursive=True)["files"]
        return files

    def limit_rate(self, max_rate_bps: int) -> None:
        """Hold every file this client moves from now on to one shared rate."""
        self._limit = (
            {"max_rate_bps": max_rate_bps, "rate_group": os.urandom(8).hex()}
            if max_rate_bps > 0
            else {}
        )

    def push(self, source: Path, remote: str, *, now: bool = False) -> str:
        """Send a file: into the peer's inbox, or to an absolute path on the peer."""
        where = {"destination": remote} if remote.startswith("/") else {"remote_name": remote}
        answer = self.call("push", source=str(source.resolve()), now=now, **where, **self._limit)
        return str(answer["transfer_id"])

    def fetch(
        self, path: str, *, now: bool = False, take: bool = False, save_as: str | None = None
    ) -> str:
        """Ask for a file; returns where it lands, relative to the inbox."""
        fields = {"save_as": save_as} if save_as else {}
        answer = self.call("take" if take else "get", path=path, now=now, **fields, **self._limit)
        landing = str(answer["landing"])
        if "request_id" in answer:
            self._fetch_ids[landing] = answer["request_id"]
        return landing

    def wait_arrival(self, landing: str, out: Output | None = None, poll_s: float = 0.2) -> bool:
        """Block until the file has arrived; True when it was verified."""
        started = time.monotonic()
        size = 0
        stall = _Stall(self.stall_timeout_s)
        while True:
            receipt = {"request_id": self._fetch_ids[landing]} if landing in self._fetch_ids else {}
            answer = self.call("arrived", path=landing, include_identity=True, **receipt)
            if answer["arrived"]:
                size = int(answer.get("size", size))
                if out is not None:
                    out.meter_done(size, started, "" if answer["verified"] else "failed its check")
                self.arrival_identity = tuple(answer["identity"]) if "identity" in answer else None
                self.arrival_digest = (
                    (ChecksumType(answer["checksum_type"]), bytes.fromhex(answer["digest"]))
                    if "digest" in answer
                    else None
                )
                self._fetch_ids.pop(landing, None)
                return bool(answer["verified"])
            if answer.get("withdrawn"):
                raise ControlError(f"the peer stopped sending :{landing}; it will not arrive")
            if out is not None and "size" in answer:
                size = int(answer["size"])
                out.meter(int(answer["bytes"]), size, started)
            if stall.over(answer.get("bytes")):
                raise ControlError(
                    f"nothing more of :{landing} arrived in {self.stall_timeout_s:g} s. "
                    "What arrived is kept, and it carries on if the peer does"
                )
            time.sleep(poll_s)

    def wait_sent(self, transfer_id: str, out: Output, poll_s: float = 0.2) -> tuple[str, str]:
        """Follow a pushed file to its end; returns its outcome and any reason."""
        started = time.monotonic()
        stall = _Stall(self.stall_timeout_s)
        while True:
            answer = self.call("progress", transfer_id=transfer_id)
            size = int(answer["size"])
            if answer["done"]:
                outcome = str(answer["outcome"])
                out.meter_done(size, started, "" if outcome == "verified_complete" else outcome)
                return outcome, str(answer.get("reason") or "")
            if answer.get("queued"):
                note = "queued"
            elif answer.get("waiting"):
                note = "waiting for the node to transmit again"
            else:
                note = "confirming" if answer["first_pass_done"] else ""
            out.meter(int(answer["bytes"]), size, started, note)
            if stall.over((answer["bytes"], answer["first_pass_done"], answer["repaired_chunks"])):
                raise ControlError(
                    f"no progress in {self.stall_timeout_s:g} s. The node goes on trying; "
                    "`ssync -c status` shows where it stands"
                )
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


def print_listing(
    files: list[dict[str, Any]], base: str, *, recursive: bool, human: bool = True
) -> None:
    size = size_text if human else exact_text
    width = 10 if human else 15
    if recursive:
        for item in files:
            print(f"{size(int(item.get('size', 0))):>{width}}  {item['path']}")
        return
    for name, total, count in fold_listing(files, base):
        detail = f"  ({count} file{'s' if count != 1 else ''})" if count else ""
        print(f"{size(total):>{width}}  {name}{detail}")


def pass_line(status: dict[str, Any]) -> str:
    """Whether the node may transmit, in a line; nothing for a node that always may."""
    left = status.get("pass_ends_in_s")
    if left is not None:
        return f"pass open: {duration_text(left)} left"
    if not status.get("holding"):
        return ""
    if status.get("silent"):
        return "silent: no pass is open and the peer is not calling"
    return "no pass is open: answering the peer while it calls"


def print_status(status: dict[str, Any]) -> None:
    heard = status["peer_heard_s_ago"]
    print(f"node {status['node_id'][:8]} on port {status['bind_port']}")
    print(
        f"peer {status['peer']}: {status['link']}"
        + (f", heard {heard:.1f} s ago" if heard is not None else ", never heard")
    )
    line = pass_line(status)
    if line:
        print(line)
    if status.get("ignored_datagrams"):
        print(
            f"ignored {status['ignored_datagrams']:,} packets from other addresses "
            f"(last from {status['ignored_from']}): only the peer is listened to"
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
                try:
                    is_regular = stat.S_ISREG(os.lstat(full).st_mode)
                except OSError:
                    is_regular = False
                if not name.startswith(".") and is_regular and select.wants(below):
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
    out: Output,
    wait: bool = False,
) -> tuple[int, bool]:
    """Send local files to ``remote``: a directory when it ends in a slash or is
    empty, or when there is more than one file; otherwise the file's new name.

    Returns how many files there were and, when waiting, whether every one was
    sent (confirmed by the peer, or sent with nobody there to confirm it).
    """
    items = [item for source in sources for item in local_files(source, recursive, select)]
    as_directory = remote == "" or remote.endswith("/") or len(items) > 1
    planned: list[tuple[Path, str]] = []
    seen_destinations: set[str] = set()
    for full, relative in items:
        if remote.startswith("/"):
            name = posixpath.join(remote, relative) if as_directory else remote
        else:
            name = remote_join(remote, relative) if as_directory else remote_join("", remote)
        if name in seen_destinations:
            raise UsageError(f"two sources would both be sent as :{name}; send them separately")
        seen_destinations.add(name)
        planned.append((full, name))
    ok = True
    for full, name in planned:
        if select.dry_run:
            out.line(f"would send {full} -> :{name}")
            continue
        transfer_id = client.push(full, name, now=now)
        if not wait:
            out.line(f"queued {full} -> :{name}")
            continue
        out.line(f"{full} -> :{name}")
        outcome, reason = client.wait_sent(transfer_id, out)
        if outcome in {"verified_complete", "sent_unconfirmed"}:
            out.count(full.stat().st_size if full.exists() else 0)
        if outcome == "sent_unconfirmed":
            out.detail("  sent; nobody confirmed it")
        elif outcome != "verified_complete":
            ok = False
            why = f" ({reason})" if reason else ""
            print(f"ssync: {full} was not delivered: {outcome}{why}", file=sys.stderr)
    return len(planned), ok


def _stays_below(relative: str) -> bool:
    """Whether a name from a listing is a plain path below where it is put."""
    parts = relative.split("/")
    return bool(relative) and not any(part in ("", ".", "..") for part in parts)


def _has_path_conflict(paths: list[Path]) -> bool:
    """Whether any two paths are identical or one is an ancestor of another."""
    seen: set[Path] = set()
    for path in paths:
        if path in seen:
            return True
        seen.add(path)
    for path in seen:
        for parent in path.parents:
            if parent in seen:
                return True
    return False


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
        except ControlError as exc:
            if exc.result != "not_found":
                raise
            listed = None  # not a directory: fetch it as a file
        if listed is not None:
            name = posixpath.basename(path)
            prefix = "" if source_text.endswith("/") or not name else f"{name}/"
            base = path if path.endswith("/") or not path else f"{path}/"
            found = []
            for item in listed:
                listed_path = str(item["path"])
                below = listed_path[len(base) :]
                # The listing is the peer's word. A name outside what was asked
                # for, or one that would climb out of the destination, is not
                # fetched: it would be written wherever it pointed.
                if not listed_path.startswith(base) or not _stays_below(below):
                    print(f"ssync: ignoring {listed_path!r} in the peer's listing", file=sys.stderr)
                    continue
                if select.wants(below):
                    found.append((listed_path, prefix + below, int(item.get("size", 0))))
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
    out: Output,
) -> bool:
    """Fetch files from the peer; with ``wait``, copy each to ``destination``."""
    items = [item for source in sources for item in remote_files(client, source, recursive, select)]
    into_directory = destination.is_dir() or len(items) > 1 or any("/" in n for _, n, _ in items)
    if into_directory and destination.exists() and not destination.is_dir():
        raise UsageError(f"{destination} must be a directory to hold several files")

    def target_for(name: str) -> Path:
        return destination / name if into_directory else destination

    inside: Path | None = None
    if into_directory:
        inside = destination.resolve()
        resolved_targets: set[Path] = set()
        for _, name, _ in items:
            resolved = target_for(name).resolve()
            if not resolved.is_relative_to(inside):
                raise UsageError(f"{name} would be saved outside {destination}")
            if resolved in resolved_targets:
                raise UsageError(f"two sources would both be saved as {name}; get them separately")
            resolved_targets.add(resolved)
        for target in resolved_targets:
            if target.is_dir():
                raise UsageError(f"cannot save a file over the directory {target}")
            for parent in target.parents:
                if parent in resolved_targets:
                    raise UsageError(f"a file and a directory would both be saved at {parent}")
                if parent == inside:
                    break
                if parent.exists() and not parent.is_dir():
                    raise UsageError(f"cannot create directory {parent}: a file is already there")
    elif items:
        single_target = destination.resolve()
        if single_target.is_dir():
            raise UsageError(f"cannot save a file over the directory {single_target}")
        if single_target.parent.exists() and not single_target.parent.is_dir():
            raise UsageError(
                f"cannot create directory {single_target.parent}: a file is already there"
            )

    if select.dry_run:
        for path, name, size in items:
            detail = f"  {out.size(size)}" if size >= 0 else ""
            out.line(f"would {'take' if take else 'get'} :{path} -> {target_for(name)}{detail}")
        return True
    inbox = client.inbox()
    if inbox is None:
        raise ControlError("this node has no inbox, so it cannot receive files")

    # Plan incoming inbox landings and final targets together before issuing
    # any GET or TAKE so neither inbox paths nor destination copies can collide
    # (exact duplicates, file-vs-directory prefixes, or destination inside inbox).
    inbox_resolved = inbox.resolve()
    planned_save_as: list[str | None] = [
        name if path.startswith("/") else None for path, name, _ in items
    ]
    planned_landings = [
        save_as if save_as is not None else path
        for (path, _, _), save_as in zip(items, planned_save_as)
    ]
    if _has_path_conflict([Path(p) for p in planned_landings]):
        planned_save_as = [name for _, name, _ in items]
        planned_landings = list(planned_save_as)  # type: ignore[arg-type]

    def _landings_conflict_with_targets_or_inbox(landings: list[str]) -> bool:
        resolved_landings = [(inbox_resolved / landing).resolve() for landing in landings]
        if _has_path_conflict(resolved_landings):
            return True
        for arrived_path in resolved_landings:
            if arrived_path.is_dir():
                return True
            for parent in arrived_path.parents:
                if parent == inbox_resolved:
                    break
                if parent.exists() and not parent.is_dir():
                    return True
        if not wait:
            return False
        resolved_finals = [target_for(name).resolve() for _, name, _ in items]
        for idx, final_path in enumerate(resolved_finals):
            for other_idx, arrived_path in enumerate(resolved_landings):
                if idx == other_idx:
                    continue
                if (
                    final_path == arrived_path
                    or final_path in arrived_path.parents
                    or arrived_path in final_path.parents
                ):
                    return True
        return False

    isolated_batch_dir: Path | None = None
    if items and _landings_conflict_with_targets_or_inbox(planned_landings):
        batch_prefix = f"ssync-batch-{uuid.uuid4().hex[:12]}"
        isolated_batch_dir = inbox / batch_prefix
        planned_save_as = [
            f"{batch_prefix}/{idx:06d}/{posixpath.basename(name) or 'file'}"
            for idx, (_, name, _) in enumerate(items)
        ]

    ok = True
    planned_items = [
        (path, name, save_as)
        for (path, name, _), save_as in zip(items, planned_save_as)
    ]

    def queued_files() -> Iterator[tuple[str, str, str]]:
        # Keep several requests in flight, and collect each batch's receipts
        # before a very large directory can age them out of the node's history.
        for batch in _batched(planned_items, 256):
            if not ok:
                break
            requests = [
                (
                    path,
                    name,
                    client.fetch(path, now=now, take=take, save_as=save_as),
                )
                for path, name, save_as in batch
            ]
            yield from requests

    if not wait:
        for _, _, landing in queued_files():
            out.line(f"asked for :{landing}; it will arrive in {inbox / landing}")
        return True
    try:
        for path, name, landing in queued_files():
            target = target_for(name)
            out.line(f":{path} -> {target}")
            out.detail(f"  arriving in {inbox / landing} (Ctrl-C leaves it to arrive there)")
            try:
                if not client.wait_arrival(landing, out):
                    print(f"ssync: :{path} arrived but failed its check", file=sys.stderr)
                    ok = False
                    continue
                arrived = inbox / landing
                if into_directory:
                    assert inside is not None
                    if target.resolve() != arrived.resolve():
                        copy_file_atomic_in_dir(
                            arrived,
                            inside,
                            Path(name).parts,
                            client.arrival_identity,
                            client.arrival_digest,
                        )
                    else:
                        check_file_version(arrived, client.arrival_identity, client.arrival_digest)
                else:
                    resolved_target = target.resolve()
                    if resolved_target != arrived.resolve():
                        resolved_target.parent.mkdir(parents=True, exist_ok=True)
                        copy_file_atomic(
                            arrived,
                            resolved_target,
                            client.arrival_identity,
                            client.arrival_digest,
                        )
                    else:
                        check_file_version(arrived, client.arrival_identity, client.arrival_digest)
                size_bytes = arrived.stat().st_size
                out.count(size_bytes)
                if not out.progress:
                    out.detail(f"  {out.amount(size_bytes)}")
                if isolated_batch_dir is not None:
                    arrived.unlink(missing_ok=True)
                    try:
                        arrived.parent.rmdir()
                    except OSError:
                        pass
            except (ControlError, OSError, ValueError) as exc:
                if not take:
                    raise
                print(f"ssync: :{path} could not be saved: {exc}", file=sys.stderr)
                ok = False
    finally:
        if isolated_batch_dir is not None:
            try:
                isolated_batch_dir.rmdir()
            except OSError:
                pass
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

    def do_pass(self, line: str) -> None:
        """pass start [SECONDS] | pass stop | pass"""
        words = shlex.split(line)
        if not words:
            status = self.client.call("status")["status"]
        elif words[0] == "start" and len(words) <= 2:
            try:
                seconds = float(words[1]) if len(words) == 2 else None
            except ValueError:
                raise UsageError("pass start takes a number of seconds") from None
            status = self.client.call("pass", action="start", seconds=seconds)["status"]
        elif words in (["stop"], ["end"]):
            status = self.client.call("pass", action="stop")["status"]
        else:
            raise UsageError("pass start [SECONDS], pass stop, or pass alone to see its state")
        print(pass_line(status) or "pass open: transmitting until told to stop")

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
        add_help=False,  # -h is --human-readable, as in rsync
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
    parser.add_argument("--help", action="help", help="Show this help and exit")
    parser.add_argument("paths", nargs="*", help="Sources, then the destination")
    parser.add_argument(
        "--progress", action="store_true", help="Show a progress meter for each file"
    )
    parser.add_argument("-P", dest="progress", action="store_true", help="The same as --progress")
    parser.add_argument(
        "-h",
        "--human-readable",
        action="store_true",
        help="Show sizes as 1.2 MB rather than as exact bytes",
    )
    parser.add_argument(
        "-v", "--verbose", action="count", default=0, help="Say more about each file"
    )
    parser.add_argument("-q", "--quiet", action="store_true", help="Print only errors")
    parser.add_argument(
        "--stats", action="store_true", help="Print a summary of what was transferred"
    )
    parser.add_argument(
        "--wait",
        action="store_true",
        help="When sending, wait for each file to finish and report its outcome",
    )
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
        "--timeout",
        type=float,
        default=0.0,
        metavar="SECONDS",
        help="Give up waiting on a file that has made no progress for this long "
        "(default: wait as long as it takes)",
    )
    parser.add_argument(
        "--bwlimit",
        type=rate_limit_bps,
        default=0,
        metavar="RATE",
        help="Move these files no faster than RATE: KiB per second, or with a "
        "suffix as in 1.5m; the node's own cap still applies",
    )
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
        if args.rm:
            raise UsageError("--rm deletes files on the peer; name them as :PATH")
        return run_prompt(client)
    if paths[0] == "pass" and len(paths) <= 3 and not any(p.startswith(":") for p in paths):
        return run_prompt(client, shlex.join(paths))  # ssync pass start, as at the prompt
    remote = [path.startswith(":") for path in paths]
    select = Selection(tuple(args.include), tuple(args.exclude), args.dry_run)
    out = Output(
        human=args.human_readable,
        progress=args.progress,
        verbose=args.verbose,
        quiet=args.quiet,
        stats=args.stats,
    )
    if args.rm:
        if not all(remote):
            raise UsageError("--rm deletes files on the peer; name them as :PATH")
        for path in paths:
            if args.dry_run:
                out.line(f"would delete {path}")
                continue
            client.call("rm", path=remote_path(path[1:]))
            out.line(f"deleted {path}")
        return 0
    if len(paths) == 1:
        if not remote[0]:
            raise UsageError("name a destination, such as :DIR/ (or :PATH to list)")
        base = remote_path(paths[0][1:])
        files = client.listing(base)
        if args.json_output:
            print(json.dumps(files))
        else:
            print_listing(files, base, recursive=args.recursive, human=args.human_readable)
        return 0
    sources, destination = paths[:-1], paths[-1]
    client.limit_rate(args.bwlimit)
    if not math.isfinite(args.timeout) or args.timeout < 0:
        raise UsageError("--timeout is a number of seconds, or 0 to wait as long as it takes")
    client.stall_timeout_s = args.timeout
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
            out=out,
        )
        out.summary()
        return 0 if ok else 1
    if not any(remote[:-1]) and remote[-1]:
        if args.remove_source:
            raise UsageError("--remove-source applies to files taken from the peer")
        # A meter or a summary needs the files followed to their end.
        sent, ok = push_sources(
            client,
            sources,
            destination[1:],
            recursive=args.recursive,
            now=args.now,
            select=select,
            out=out,
            wait=args.wait or args.progress or args.stats,
        )
        if not sent:
            print("ssync: nothing to send", file=sys.stderr)
        out.summary()
        return 0 if sent and ok else 1
    raise UsageError("give local sources and a :DEST, or :SOURCES and a local destination")
