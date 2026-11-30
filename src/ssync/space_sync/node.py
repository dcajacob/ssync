"""The always-on node: one peer, one port, files both ways.

A node runs an endpoint to its single peer and, optionally:

- accepts incoming files into ``inbox_dir``;
- serves LIST and GET from ``export_dir``;
- keeps sending everything in ``outbox_dir`` to the peer (the standing job),
  with no client attached and no return path needed;
- answers local clients on a private control socket (see ``node_control``).

The outbox needs nothing from the peer: on a one-way link each file goes out
once, open loop; when feedback arrives, files are confirmed and repaired.
"""

from __future__ import annotations

import json
import logging
import os
import stat
import threading
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from .endpoint import Endpoint
from .sender import SpaceSyncSender
from .sender_session import SenderSession, TransferHandle, file_identity
from .storage import STATE_DIR, payload_parts
from .types import ReceiverConfig, SenderConfig

LOGGER = logging.getLogger(__name__)

# The longest pass that can be asked for by length.
MAX_PASS_S = 86_400.0

# Outcomes after which a file version is not sent again until it changes.
_FINAL = frozenset({"verified_complete", "cancelled", "refused", "superseded"})
# Sent with nobody confirming: sent again, up to outbox_open_loop_passes.
_UNCONFIRMED = "sent_unconfirmed"


@dataclass
class NodeConfig:
    peer: tuple[str, int]
    bind_host: str = "0.0.0.0"
    bind_port: int = 9000
    inbox_dir: Path | None = None
    outbox_dir: Path | None = None
    # Whether the peer may list the outbox and get files from it.
    allow_browse: bool = True
    # What the peer browses, when it is not the outbox itself.
    export_dir: Path | None = None
    # Where outbox files land on the peer, relative to its incoming directory.
    outbox_remote_prefix: str = ""
    outbox_scan_interval_s: float = 5.0
    # A file modified more recently than this is left for the next scan, so a
    # file still being written is not sent half-done. Writers that can should
    # write to a dot-name and rename; dot-files are never sent.
    outbox_settle_s: float = 2.0
    # A file that ended incomplete is retried after this long.
    outbox_retry_after_s: float = 30.0
    # With no confirmation from the peer (a one-way link), a file is sent this
    # many times in all, under one transfer ID so the receiver keeps every chunk
    # that got through; 0 keeps sending until it is confirmed or changes.
    outbox_open_loop_passes: int = 10
    # Time between passes of the same file.
    outbox_pass_interval_s: float = 30.0
    # Outbox files handed to the sending session at once. Kept well below the
    # session's own limits so a request ("get this now", a listing) always finds
    # room and can go ahead of the queue. The outbox also uses at most half of
    # the session's byte allowance.
    outbox_max_in_flight: int = 16
    # Whether the peer may also delete and take the files it can browse.
    allow_delete: bool = True
    # Whether absolute paths work: the peer may then read any file this node
    # can, and have what it sends moved anywhere this node can write. Both
    # nodes must allow it for either to use it.
    allow_anywhere: bool = False
    auto_list: bool = True
    auto_list_interval_s: float = 60.0
    # Start silent: transmit nothing until a pass is opened (`ssync pass start`)
    # or the peer is heard. Hearing the peer is answered for this long after.
    # Off, the node transmits whenever it has something to send.
    wait_for_pass: bool = True
    contact_linger_s: float = 30.0
    idle_beacon_interval_s: float = 2.0
    sender: SenderConfig = field(default_factory=SenderConfig)
    receiver: ReceiverConfig | None = None


@dataclass
class _OutboxEntry:
    version: tuple[int, int, int, int, int]  # file_identity
    outcome: str = ""
    handle: TransferHandle | None = None
    retry_after_s: float = 0.0
    # Open-loop passes so far, and the identity reused for each of them.
    passes: int = 0
    transfer_id: bytes | None = None
    digest: bytes | None = None
    # Where the first pass of an interrupted file stopped: the next try starts
    # there, not at the beginning, so a file longer than one contact gets through.
    cursor: int = 0


def _absolute(directory: Path | None) -> str | None:
    """A directory as other processes must name it, whatever their own directory."""
    return str(directory.resolve()) if directory else None


class Node:
    def __init__(self, config: NodeConfig) -> None:
        self.config = config
        if config.export_dir is None and config.allow_browse:
            config.export_dir = config.outbox_dir
        receiver = config.receiver
        if receiver is None and config.inbox_dir is not None:
            receiver = ReceiverConfig(
                config.inbox_dir,
                enable_feedback=True,
                monitor_ipc_socket=config.inbox_dir / ".ssync-monitor.sock",
            )
        self.endpoint = Endpoint(
            config.bind_host,
            config.bind_port,
            sender=SpaceSyncSender(config.sender),
            receiver_config=receiver,
            peer=config.peer,
            export_dir=config.export_dir,
            allow_delete=config.allow_delete,
            allow_anywhere=config.allow_anywhere,
            auto_list=config.auto_list and receiver is not None,
            auto_list_interval_s=config.auto_list_interval_s,
            idle_beacon_interval_s=config.idle_beacon_interval_s,
        )
        self.started_s = 0.0
        self._outbox: dict[str, _OutboxEntry] = {}
        self._outbox_lock = threading.Lock()
        self._outbox_listing: list[tuple[str, Path, os.stat_result]] = []
        self._outbox_backlog = False
        # Whether the record of the outbox has changed since it was last saved.
        self._outbox_dirty = False
        # Files dated ahead of the clock: (version, when first seen, monotonic).
        self._future_dated: dict[str, tuple[tuple[int, int, int, int, int], float]] = {}
        self._link_was_two_way = False
        self._stop = threading.Event()
        self._job: threading.Thread | None = None
        if config.outbox_remote_prefix:
            payload_parts(config.outbox_remote_prefix)
        if config.contact_linger_s <= 2 * config.idle_beacon_interval_s:
            # Or a node answering its peer would fall silent between its beacons.
            raise ValueError("contact_linger_s must be more than twice idle_beacon_interval_s")
        self.endpoint.hold = config.wait_for_pass
        self.endpoint.contact_linger_s = config.contact_linger_s
        self.endpoint.owns_transfer = self._in_outbox
        self.endpoint.reap_interval_s = 60.0
        self._pass_lock = threading.RLock()
        self._pass_timer: threading.Timer | None = None
        self._pass_ends_s: float | None = None

    @property
    def state_dir(self) -> Path | None:
        base = self.config.inbox_dir or self.config.outbox_dir
        return base / STATE_DIR if base is not None else None

    def start(self) -> None:
        self.endpoint.start()
        self.started_s = time.time()
        self._load_outbox_state()
        self._stop.clear()
        if self.config.outbox_dir is not None:
            self._job = threading.Thread(target=self._run_outbox, name="ssync-outbox", daemon=True)
            self._job.start()
        LOGGER.info(
            "node start port=%d peer=%s:%d incoming=%s export=%s outbox=%s",
            self.endpoint.bind_port,
            *self.config.peer,
            self.config.inbox_dir,
            self.config.export_dir,
            self.config.outbox_dir,
        )

    def stop(self) -> None:
        self._stop.set()
        with self._pass_lock:
            if self._pass_timer is not None:
                self._pass_timer.cancel()
        self.endpoint.stop()  # cancels live sends, which unblocks the outbox job
        if self._job is not None:
            self._job.join()
            self._job = None
        self._save_outbox_state()

    def __enter__(self) -> Node:
        self.start()
        return self

    def __exit__(self, *exc: object) -> None:
        self.stop()

    def session(self) -> SenderSession:
        peer = self.endpoint.peer
        assert peer is not None
        return self.endpoint.session_for(peer)

    # Passes: when the node may transmit without being asked.

    def start_pass(self, seconds: float | None = None) -> None:
        """Transmit unprompted: beacons, and the outbox whether or not anyone
        answers. With ``seconds`` the pass ends by itself, so a scheduler that
        dies cannot leave the node transmitting."""
        if seconds is not None and not 0 < seconds <= MAX_PASS_S:
            # Also refuses inf and nan: a pass with a length must be sure to end.
            raise ValueError(f"a pass lasts from a moment up to {MAX_PASS_S:g} seconds (a day)")
        with self._pass_lock:
            if self._pass_timer is not None:
                self._pass_timer.cancel()
                self._pass_timer = None
            self._pass_ends_s = None
            if seconds is not None:
                self._pass_ends_s = time.monotonic() + seconds
                timer = threading.Timer(seconds, lambda: self._pass_timed_out(timer))
                timer.daemon = True
                self._pass_timer = timer
                timer.start()
            self.endpoint.set_hold(False)

    def end_pass(self) -> None:
        """Stop transmitting unprompted. The peer is still answered while it is
        heard; once it has been silent for a while the node sends nothing."""
        with self._pass_lock:
            if self._pass_timer is not None:
                self._pass_timer.cancel()
                self._pass_timer = None
            self._pass_ends_s = None
            self.endpoint.set_hold(True)
        self._save_outbox_state()

    def _pass_timed_out(self, timer: threading.Timer) -> None:
        with self._pass_lock:
            if self._pass_timer is timer:  # not replaced by a later pass meanwhile
                LOGGER.info("pass ended: its time is up")
                self.end_pass()

    def _in_outbox(self, handle: TransferHandle) -> bool:
        """Whether the outbox is sending this file, and so will send it again."""
        with self._outbox_lock:
            return any(entry.handle is handle for entry in self._outbox.values())

    # The standing job.

    def _run_outbox(self) -> None:
        while not self._stop.is_set():
            try:
                self._scan_outbox()
            except Exception:  # Keep the standing job alive; the next scan retries.
                LOGGER.exception("outbox scan failed")
            next_walk = time.monotonic() + self.config.outbox_scan_interval_s
            # Between walks of the directory, hand over waiting files as room appears.
            while True:
                remaining = max(0.0, next_walk - time.monotonic())
                if remaining <= 0.0:
                    break
                step = 0.02 if (self._outbox_backlog and not self.endpoint.quiet) else 0.5
                if self._stop.wait(min(step, remaining)):
                    break
                if time.monotonic() >= next_walk:
                    break
                if self._outbox_backlog and not self.endpoint.quiet:
                    room, flying_bytes = self._outbox_room()
                    if room and (
                        flying_bytes == 0
                        or flying_bytes < max(1, self.config.sender.max_live_bytes // 2)
                    ):
                        try:
                            self._scan_outbox(walk=False)
                        except Exception:
                            LOGGER.exception("outbox top-up failed")

    def _outbox_room(self) -> tuple[bool, int]:
        """Whether another outbox file may be handed over, and bytes in flight."""
        with self._outbox_lock:
            flying = [
                e
                for e in self._outbox.values()
                if e.handle is not None and not e.handle.done.is_set()
            ]
        return len(flying) < max(1, self.config.outbox_max_in_flight), sum(
            e.version[2] for e in flying
        )

    def _settled(self, relative: str, info: os.stat_result) -> bool:
        """False while a file may still be being written."""
        settle_ns = int(self.config.outbox_settle_s * 1e9)
        wall = time.time_ns()
        if info.st_mtime_ns <= wall - settle_ns:
            self._future_dated.pop(relative, None)
            return True
        if info.st_mtime_ns <= wall:
            self._future_dated.pop(relative, None)
            return False  # modified just now
        # Dated ahead of the clock (the clock was set back, or the file came from
        # elsewhere): the clock cannot say, so wait until it has stopped changing.
        version = file_identity(info)
        seen = self._future_dated.get(relative)
        if seen is None or seen[0] != version:
            self._future_dated[relative] = (version, time.monotonic())
            return self.config.outbox_settle_s <= 0
        return time.monotonic() - seen[1] >= self.config.outbox_settle_s

    def _link_came_up(self) -> None:
        """Files sent with nobody confirming get a fresh set of passes: the peer
        can now say what it holds, which ends them at once if they arrived."""
        with self._outbox_lock:
            for relative, entry in self._outbox.items():
                if entry.outcome == _UNCONFIRMED and entry.handle is None:
                    if self._finished(entry):
                        LOGGER.info("outbox file %s: offered again, the link is two-way", relative)
                    self._outbox_dirty |= entry.passes != 0
                    entry.passes, entry.retry_after_s = 0, 0.0

    def _outbox_files(self) -> list[tuple[str, Path, os.stat_result]]:
        """Regular files in the outbox, oldest first; links are not followed."""
        root = self.config.outbox_dir
        assert root is not None
        found: list[tuple[str, Path, os.stat_result]] = []
        for directory, dirs, files in os.walk(root, followlinks=False):
            dirs[:] = [d for d in dirs if not d.startswith(".")]
            for name in files:
                if name.startswith("."):
                    continue
                path = Path(directory) / name
                try:
                    info = os.lstat(path)
                except OSError:
                    continue
                if stat.S_ISREG(info.st_mode):
                    found.append((path.relative_to(root).as_posix(), path, info))
        found.sort(key=lambda item: (item[2].st_mtime_ns, item[0]))
        return found

    def _remote_name(self, relative: str) -> str:
        prefix = self.config.outbox_remote_prefix.strip("/")
        return "/".join(payload_parts(f"{prefix}/{relative}" if prefix else relative))

    def _scan_outbox(self, walk: bool = True) -> None:
        """Hand waiting outbox files to the session, oldest first.

        ``walk`` reads the directory again; without it the last listing is used,
        which is how files queued behind the in-flight limit follow on promptly.
        """
        if self.endpoint.quiet:
            # Settle and persist any interrupted or finished handles even while silent.
            self._save_outbox_state()
            return  # silent: nothing is handed over until a pass or the peer
        now = time.monotonic()
        two_way = self.endpoint.link_state() == "two-way"
        if two_way and not self._link_was_two_way:
            self._link_came_up()
        self._link_was_two_way = two_way
        if walk:
            self._outbox_listing = self._outbox_files()
            present = {relative for relative, _, _ in self._outbox_listing}
            with self._outbox_lock:
                for gone in [
                    r
                    for r, e in self._outbox.items()
                    if r not in present and (e.handle is None or e.handle.done.is_set())
                ]:
                    del self._outbox[gone]
                    self._outbox_dirty = True
            for gone in [r for r in self._future_dated if r not in present]:
                del self._future_dated[gone]
        self._outbox_backlog = False
        byte_limit = self.config.sender.max_live_bytes // 2
        # Fewest passes first, so a file that has never gone out is not kept
        # waiting by repeats of the ones ahead of it; oldest first among equals.
        with self._outbox_lock:
            sent = {r: e.passes for r, e in self._outbox.items()}
        for relative, path, info in sorted(
            self._outbox_listing, key=lambda item: sent.get(item[0], 0)
        ):
            if self._stop.is_set():
                return
            if not walk:
                # Between walks this runs many times a second while files wait.
                # One already dealt with is passed by its record alone, or an
                # outbox holding thousands of delivered files would be looked
                # at file by file each time. A change to it is seen at the
                # next walk.
                with self._outbox_lock:
                    known = self._outbox.get(relative)
                    settled = (
                        known is not None
                        and known.handle is None
                        and (self._finished(known) or now < known.retry_after_s)
                    )
                if settled:
                    continue
                try:
                    info = os.lstat(path)  # the listing may be seconds old
                except OSError:
                    continue
                if not stat.S_ISREG(info.st_mode):
                    continue
            if not self._settled(relative, info):
                continue  # still being written, perhaps; wait until it settles
            version = file_identity(info)
            with self._outbox_lock:
                entry = self._outbox.get(relative)
                if entry is not None and entry.version == version:
                    if entry.handle is not None and not entry.handle.done.is_set():
                        continue  # in flight
                    if entry.handle is not None:
                        self._settle(relative, entry)
                    if self._finished(entry) or now < entry.retry_after_s:
                        continue
                else:
                    entry = None  # a new file, or a new version of one
            room, flying_bytes = self._outbox_room()
            if not room or (flying_bytes and flying_bytes + info.st_size > byte_limit):
                self._outbox_backlog = True
                if entry is None or entry.passes == 0:
                    self._release_one_waiting()
                break  # the rest wait their turn, leaving the session room for requests
            # Another try at the same version keeps its identity, so the receiver
            # adds to the chunks it already holds rather than starting over.
            resume = entry if entry is not None and entry.transfer_id is not None else None
            repeat = entry is not None and entry.outcome == _UNCONFIRMED
            # A transfer that ended incomplete while the peer was answering: if it
            # still answers, send it what it asks for, not the whole file again.
            revisit = (
                resume is not None
                and not repeat
                and resume.digest is not None
                and self.endpoint.link_state() == "two-way"
            )
            try:
                handle = self.session().submit(
                    path,
                    remote_name=self._remote_name(relative),
                    transfer_id=resume.transfer_id if resume else None,
                    local_sha256_override=resume.digest if resume else None,
                    send_initial_data=not revisit,
                    start_chunk=resume.cursor if resume and not repeat else 0,
                    fec_parity_pass=entry.passes if repeat and entry is not None else 0,
                )
            except InterruptedError:  # an OSError too, so it must come first
                return  # the node is stopping
            except ValueError as exc:  # e.g. larger than the session allows
                LOGGER.warning("outbox file %s refused: %s", relative, exc)
                with self._outbox_lock:
                    self._outbox[relative] = _OutboxEntry(version, "refused")
                    self._outbox_dirty = True
                continue
            except OSError as exc:
                LOGGER.warning("outbox file %s not sent: %s", relative, exc)
                with self._outbox_lock:
                    self._outbox[relative] = _OutboxEntry(
                        version,
                        "failed",
                        passes=entry.passes if entry is not None else 0,
                        retry_after_s=now + self.config.outbox_retry_after_s,
                        transfer_id=resume.transfer_id if resume is not None else None,
                        digest=resume.digest if resume is not None else None,
                        cursor=resume.cursor if resume is not None else 0,
                    )
                    self._outbox_dirty = True
                continue
            with self._outbox_lock:
                previous = self._outbox.get(relative)
                self._outbox_dirty |= previous is not None and bool(previous.outcome)
                keep_passes = (
                    entry.passes
                    if entry is not None and (repeat or entry.outcome == "interrupted")
                    else 0
                )
                self._outbox[relative] = _OutboxEntry(
                    version,
                    handle=handle,
                    passes=keep_passes,
                    transfer_id=handle.manifest.transfer_id,
                )
        if self._outbox_dirty:
            self._save_outbox_state()

    def _release_one_waiting(self) -> None:
        """Make room for a file that has never gone out.

        When the peer goes quiet the session holds each file for replay, which
        can take minutes. The outbox repeats unconfirmed files itself, so the
        one held longest gives up its place and takes its turn again later.
        """
        with self._outbox_lock:
            flying = [
                e.handle
                for e in self._outbox.values()
                if e.handle is not None and not e.handle.done.is_set()
            ]
        for handle in flying:
            if self.session().release_unconfirmed(handle):
                return

    def _finished(self, entry: _OutboxEntry) -> bool:
        if entry.outcome in _FINAL:
            return True
        limit = self.config.outbox_open_loop_passes
        return entry.outcome == _UNCONFIRMED and limit > 0 and entry.passes >= limit

    def _settle(self, relative: str, entry: _OutboxEntry) -> None:
        assert entry.handle is not None and entry.handle.result is not None
        entry.outcome = entry.handle.result.outcome
        handle = entry.handle
        if entry.outcome == "cancelled" and self._stop.is_set():
            entry.outcome = "interrupted"  # the node stopping is not a cancel: retry
        entry.cursor = 0
        if entry.outcome == "interrupted" and not handle.primary_done.is_set():
            # Stopped during its first pass, by the node stopping or falling
            # silent: the next try carries on from here.
            entry.cursor = (
                handle.resume_from
                if handle.interrupted
                else max(handle.first_chunk, handle.cursor - 1)
            )
        digest = entry.handle.manifest.sha256
        entry.digest = bytes(digest) if digest else None
        entry.handle = None
        self._outbox_dirty = True
        if entry.outcome == _UNCONFIRMED:
            entry.passes += 1
            entry.retry_after_s = time.monotonic() + self.config.outbox_pass_interval_s
        elif entry.outcome == "interrupted":
            entry.retry_after_s = 0.0  # due as soon as the node transmits again
        elif entry.outcome not in _FINAL:
            entry.retry_after_s = time.monotonic() + self.config.outbox_retry_after_s
        LOGGER.info(
            "outbox file %s: %s%s",
            relative,
            entry.outcome,
            f" (pass {entry.passes})" if entry.outcome == _UNCONFIRMED else "",
        )

    def outbox_status(self) -> list[dict[str, Any]]:
        with self._outbox_lock:
            rows = []
            for relative, entry in sorted(self._outbox.items()):
                handle = entry.handle
                if handle is not None and handle.done.is_set():
                    self._settle(relative, entry)
                    handle = None
                rows.append(
                    {
                        "path": relative,
                        "size": entry.version[2],
                        "state": "sending" if handle is not None else entry.outcome or "queued",
                        "passes": entry.passes,
                        "finished": handle is None and self._finished(entry),
                    }
                )
            return rows

    # Outcomes survive a restart: finished files are not sent again, and the
    # rest continue under the same identity, keeping what the peer holds.

    def _state_file(self) -> Path | None:
        state = self.state_dir
        return state / "outbox.json" if state is not None else None

    def _load_outbox_state(self) -> None:
        path = self._state_file()
        if path is None or not path.is_file():
            return
        try:
            raw = json.loads(path.read_text())
        except (OSError, ValueError):
            LOGGER.warning("outbox state unreadable; files will be sent again", exc_info=True)
            return
        if not isinstance(raw, dict):
            LOGGER.warning("outbox state is not a record of files; files will be sent again")
            return
        with self._outbox_lock:
            for relative, item in raw.items():
                try:
                    outcome = item.get("outcome")
                    if not isinstance(outcome, str) or not outcome:
                        continue
                    # Anything else ended early and is retried now, resuming.
                    if "ctime_ns" not in item:
                        # An older record cannot distinguish a preserved-timestamp replacement.
                        self._outbox_dirty = True
                        continue
                    version = (
                        int(item["dev"]),
                        int(item["ino"]),
                        int(item["size"]),
                        int(item["mtime_ns"]),
                        int(item["ctime_ns"]),
                    )
                    self._outbox[relative] = _OutboxEntry(
                        version,
                        outcome,
                        passes=int(item.get("passes", 0)),
                        transfer_id=bytes.fromhex(item["transfer_id"])
                        if item.get("transfer_id")
                        else None,
                        digest=bytes.fromhex(item["digest"]) if item.get("digest") else None,
                        cursor=max(0, int(item.get("cursor", 0))),
                    )
                except (AttributeError, KeyError, TypeError, ValueError):
                    LOGGER.warning(
                        "outbox state for %s unreadable; it will be sent again", relative
                    )

    def _save_outbox_state(self) -> None:
        path = self._state_file()
        if path is None:
            return
        with self._outbox_lock:
            for relative, entry in self._outbox.items():
                if entry.handle is not None and entry.handle.done.is_set():
                    self._settle(relative, entry)
            if not self._outbox_dirty:
                return
            settled = {
                relative: {
                    "size": e.version[2],
                    "mtime_ns": e.version[3],
                    "dev": e.version[0],
                    "ino": e.version[1],
                    "ctime_ns": e.version[4],
                    "outcome": e.outcome,
                    "passes": e.passes,
                    "transfer_id": e.transfer_id.hex() if e.transfer_id else None,
                    "digest": e.digest.hex() if e.digest else None,
                    "cursor": e.cursor,
                }
                for relative, e in self._outbox.items()
                if e.outcome and e.handle is None
            }
            self._outbox_dirty = False
        try:
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            temporary = path.with_suffix(".tmp")
            temporary.write_text(json.dumps(settled))
            temporary.replace(path)
        except OSError:
            with self._outbox_lock:
                self._outbox_dirty = True
            LOGGER.warning("outbox state not saved", exc_info=True)

    # Status for clients.

    def status(self) -> dict[str, Any]:
        endpoint = self.endpoint
        peer = endpoint.peer
        heard = endpoint.peer_heard_s()
        session = endpoint.session_if_open(peer) if peer is not None else None
        sending = [
            {
                "path": h.manifest.file_name,
                "size": h.manifest.file_size,
                "transfer_id": h.manifest.transfer_id.hex(),
                # Every DATA chunk put on the link: first pass, repairs, repeats.
                "sent_data_bytes": (h.primary_chunks + h.repaired_chunks + h.repeated_chunks)
                * h.manifest.chunk_size,
                "sent_chunks": h.cursor,
                "chunks": h.manifest.total_chunks,
                "first_pass_done": h.primary_done.is_set(),
                "priority": h.priority,
            }
            for h in (session.live_handles() if session is not None else [])
        ]
        receiver = endpoint.receiver
        with self._pass_lock:
            pass_ends_s = self._pass_ends_s
        sock = self.endpoint.sock
        peer_listing, peer_listing_at_s = endpoint.peer_listing_snapshot()
        return {
            "node_id": endpoint.sender.node_id.hex(),
            "bind_port": endpoint.bind_port,
            "peer": f"{peer[0]}:{peer[1]}" if peer is not None else None,
            "peer_heard_s_ago": None if heard is None else round(time.monotonic() - heard, 2),
            "link": endpoint.link_state(),
            # Packets dropped for coming from somewhere other than the peer.
            "ignored_datagrams": endpoint.foreign_datagrams,
            "ignored_from": (
                f"{endpoint.foreign_last[0]}:{endpoint.foreign_last[1]}"
                if endpoint.foreign_last is not None
                else None
            ),
            # Silent: sending nothing. Holding: no pass is open, so it transmits
            # only while it hears the peer.
            "silent": endpoint.quiet,
            "holding": endpoint.hold,
            "pass_ends_in_s": (
                None
                if pass_ends_s is None
                else round(max(0.0, pass_ends_s - time.monotonic()), 1)
            ),
            # How this node was set up to send.
            "max_data_rate_bps": self.config.sender.max_data_rate_bps,
            "chunk_size": self.config.sender.chunk_size,
            "dscp": self.config.sender.dscp,
            "wait_for_pass": self.config.wait_for_pass,
            "sending": sending,
            "receiving": receiver.active_transfer_count() if receiver is not None else 0,
            "sent_data_bytes": sock.sent_data_bytes if sock else 0,
            "inbox_dir": _absolute(receiver.config.output_dir) if receiver else None,
            "monitor_ipc_socket": _absolute(receiver.config.monitor_ipc_socket)
            if receiver
            else None,
            "export_dir": _absolute(self.config.export_dir),
            "outbox_dir": _absolute(self.config.outbox_dir),
            "outbox": self.outbox_status() if self.config.outbox_dir else [],
            "peer_listing_files": len(peer_listing or []),
            "peer_listing_age_s": (
                round(time.time() - peer_listing_at_s, 1)
                if peer_listing is not None
                else None
            ),
        }
