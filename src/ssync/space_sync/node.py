"""The always-on node: one peer, one port, files both ways.

A node runs an endpoint to its single peer and, optionally:

- accepts incoming files into ``incoming_dir``;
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
from .sender_session import SenderSession, TransferHandle
from .storage import STATE_DIR, payload_parts
from .types import ReceiverConfig, SenderConfig

LOGGER = logging.getLogger(__name__)

# Outcomes after which a file version is not sent again until it changes.
_FINAL = frozenset({"verified_complete", "cancelled", "refused", "superseded"})
# Sent with nobody confirming: sent again, up to outbox_open_loop_passes.
_UNCONFIRMED = "sent_unconfirmed"


@dataclass
class NodeConfig:
    peer: tuple[str, int]
    bind_host: str = "0.0.0.0"
    bind_port: int = 9000
    incoming_dir: Path | None = None
    export_dir: Path | None = None
    outbox_dir: Path | None = None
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
    auto_list: bool = True
    auto_list_interval_s: float = 60.0
    idle_beacon_interval_s: float = 2.0
    sender: SenderConfig = field(default_factory=SenderConfig)
    receiver: ReceiverConfig | None = None


@dataclass
class _OutboxEntry:
    version: tuple[int, int]  # size, mtime_ns
    outcome: str = ""
    handle: TransferHandle | None = None
    retry_after_s: float = 0.0
    # Open-loop passes so far, and the identity reused for each of them.
    passes: int = 0
    transfer_id: bytes | None = None
    digest: bytes | None = None


class Node:
    def __init__(self, config: NodeConfig) -> None:
        self.config = config
        receiver = config.receiver
        if receiver is None and config.incoming_dir is not None:
            receiver = ReceiverConfig(
                config.incoming_dir,
                enable_feedback=True,
                monitor_ipc_socket=config.incoming_dir / ".ssync-monitor.sock",
            )
        self.endpoint = Endpoint(
            config.bind_host,
            config.bind_port,
            sender=SpaceSyncSender(config.sender),
            receiver_config=receiver,
            peer=config.peer,
            export_dir=config.export_dir,
            auto_list=config.auto_list and receiver is not None,
            auto_list_interval_s=config.auto_list_interval_s,
            idle_beacon_interval_s=config.idle_beacon_interval_s,
        )
        self.started_s = 0.0
        self._outbox: dict[str, _OutboxEntry] = {}
        self._outbox_lock = threading.Lock()
        self._stop = threading.Event()
        self._job: threading.Thread | None = None

    @property
    def state_dir(self) -> Path | None:
        incoming = self.config.incoming_dir
        return incoming / STATE_DIR if incoming is not None else None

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
            self.config.incoming_dir,
            self.config.export_dir,
            self.config.outbox_dir,
        )

    def stop(self) -> None:
        self._stop.set()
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

    # The standing job.

    def _run_outbox(self) -> None:
        while not self._stop.is_set():
            try:
                self._scan_outbox()
            except Exception:  # Keep the standing job alive; the next scan retries.
                LOGGER.exception("outbox scan failed")
            self._stop.wait(self.config.outbox_scan_interval_s)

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

    def _scan_outbox(self) -> None:
        now = time.monotonic()
        files = self._outbox_files()
        present = {relative for relative, _, _ in files}
        with self._outbox_lock:
            for gone in [
                r for r, e in self._outbox.items() if r not in present and e.handle is None
            ]:
                del self._outbox[gone]
        settled_before = time.time_ns() - int(self.config.outbox_settle_s * 1e9)
        for relative, path, info in files:
            if self._stop.is_set():
                return
            if info.st_mtime_ns > settled_before:
                continue  # still being written, perhaps; wait until it settles
            version = (info.st_size, info.st_mtime_ns)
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
            repeat = entry is not None and entry.outcome == _UNCONFIRMED
            try:
                handle = self.session().submit(
                    path,
                    remote_name=self._remote_name(relative),
                    # Another pass of the same version: same identity, so the
                    # receiver adds to the chunks it already holds.
                    transfer_id=entry.transfer_id if repeat and entry else None,
                    local_sha256_override=entry.digest if repeat and entry else None,
                )
            except InterruptedError:  # an OSError too, so it must come first
                return  # the node is stopping
            except ValueError as exc:  # e.g. larger than the session allows
                LOGGER.warning("outbox file %s refused: %s", relative, exc)
                with self._outbox_lock:
                    self._outbox[relative] = _OutboxEntry(version, "refused")
                continue
            except OSError as exc:
                LOGGER.warning("outbox file %s not sent: %s", relative, exc)
                with self._outbox_lock:
                    self._outbox[relative] = _OutboxEntry(
                        version, "failed", retry_after_s=now + self.config.outbox_retry_after_s
                    )
                continue
            with self._outbox_lock:
                self._outbox[relative] = _OutboxEntry(
                    version,
                    handle=handle,
                    passes=entry.passes if repeat and entry else 0,
                    transfer_id=handle.manifest.transfer_id,
                )
        self._save_outbox_state()

    def _finished(self, entry: _OutboxEntry) -> bool:
        if entry.outcome in _FINAL:
            return True
        limit = self.config.outbox_open_loop_passes
        return entry.outcome == _UNCONFIRMED and limit > 0 and entry.passes >= limit

    def _settle(self, relative: str, entry: _OutboxEntry) -> None:
        assert entry.handle is not None and entry.handle.result is not None
        entry.outcome = entry.handle.result.outcome
        digest = entry.handle.manifest.sha256
        entry.digest = digest if len(digest) == 32 else None
        entry.handle = None
        if entry.outcome == _UNCONFIRMED:
            entry.passes += 1
            entry.retry_after_s = time.monotonic() + self.config.outbox_pass_interval_s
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
                        "size": entry.version[0],
                        "state": "sending" if handle is not None else entry.outcome or "queued",
                        "passes": entry.passes,
                        "finished": handle is None and self._finished(entry),
                    }
                )
            return rows

    # Outcomes survive a restart: finished files are not sent again, and an
    # unconfirmed one continues its passes under the same identity.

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
        with self._outbox_lock:
            for relative, item in raw.items():
                outcome = item.get("outcome")
                if outcome not in _FINAL and outcome != _UNCONFIRMED:
                    continue
                version = (int(item["size"]), int(item["mtime_ns"]))
                self._outbox[relative] = _OutboxEntry(
                    version,
                    outcome,
                    passes=int(item.get("passes", 0)),
                    transfer_id=bytes.fromhex(item["transfer_id"])
                    if item.get("transfer_id")
                    else None,
                    digest=bytes.fromhex(item["digest"]) if item.get("digest") else None,
                )

    def _save_outbox_state(self) -> None:
        path = self._state_file()
        if path is None:
            return
        with self._outbox_lock:
            settled = {
                relative: {
                    "size": e.version[0],
                    "mtime_ns": e.version[1],
                    "outcome": e.outcome,
                    "passes": e.passes,
                    "transfer_id": e.transfer_id.hex() if e.transfer_id else None,
                    "digest": e.digest.hex() if e.digest else None,
                }
                for relative, e in self._outbox.items()
                if e.outcome in _FINAL or e.outcome == _UNCONFIRMED
            }
        try:
            path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
            temporary = path.with_suffix(".tmp")
            temporary.write_text(json.dumps(settled))
            temporary.replace(path)
        except OSError:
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
                "sent_chunks": h.cursor,
                "chunks": h.manifest.total_chunks,
                "first_pass_done": h.primary_done.is_set(),
                "priority": h.priority,
            }
            for h in (session.live_handles() if session is not None else [])
        ]
        receiver = endpoint.receiver
        return {
            "node_id": endpoint.sender.node_id.hex(),
            "bind_port": endpoint.bind_port,
            "peer": f"{peer[0]}:{peer[1]}" if peer is not None else None,
            "peer_heard_s_ago": None if heard is None else round(time.monotonic() - heard, 2),
            "link": endpoint.link_state(),
            "sending": sending,
            "receiving": receiver.active_transfer_count() if receiver is not None else 0,
            "incoming_dir": str(self.config.incoming_dir) if self.config.incoming_dir else None,
            "export_dir": str(self.config.export_dir) if self.config.export_dir else None,
            "outbox_dir": str(self.config.outbox_dir) if self.config.outbox_dir else None,
            "outbox": self.outbox_status() if self.config.outbox_dir else [],
            "peer_listing_files": len(endpoint.peer_listing or []),
            "peer_listing_age_s": (
                round(time.time() - endpoint.peer_listing_at_s, 1)
                if endpoint.peer_listing is not None
                else None
            ),
        }
