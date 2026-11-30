from __future__ import annotations

import json
import math
import os
import socket
import stat
import time
from collections import deque
from dataclasses import dataclass
from decimal import Decimal, InvalidOperation
from pathlib import Path
from typing import Any

from rich.text import Text
from textual import events, on
from textual.app import App, ComposeResult
from textual.binding import Binding
from textual.containers import Horizontal, Vertical, VerticalScroll
from textual.message import Message
from textual.screen import ModalScreen
from textual.widgets import Button, ContentSwitcher, DataTable, Input, Static, Tab, Tabs

from .chunk_bitmap import ChunkPage, chunk_page, render_chunk_bitmap
from .claim import bind_unix_socket, claim_path
from .node_requests import MAX_RATE_LIMIT_BPS, MIN_RATE_LIMIT_BPS
from .output_dir import (
    clear_acknowledged_at,
    clear_acknowledgment_signature,
    clear_request_path,
    write_clear_request,
)
from .storage import STATE_DIR, payload_parts, unix_socket_path_problem
from .types import ContentKind, MetadataType

_RATE_WINDOW_S = 3.0
_DETAIL_MAP_WIDTH = 96
_COMPLETED_SCAN_ACTIVE_INTERVAL_S = 5.0
_COMPLETED_SCAN_IDLE_INTERVAL_S = 15.0
_MODE_FEEDBACK_STICKY_S = 30.0
_BEACON_LINK_STATE_FEEDBACK_THRESHOLD_MS = 5000
_MODE_MIN_SWITCH_DWELL_S = 2.0
_BEACON_FLASH_WINDOW_S = 0.6
_IPC_RETRY_INTERVAL_S = 2.0
_IPC_MAX_EVENTS_PER_REFRESH = 512
_REPLAY_CURSOR_IDLE_S = 1.0
_MANUAL_SELECTION_HOLD_S = 10.0
_RETIRED_BACKFILL_CACHE_SIZE = 1024
_PENDING_CLEAR_TERMINAL_LIMIT = 4096
_FILE_COLUMN_WIDTH = 40
_FILE_SCROLL_GAP = 6
_FILE_SCROLL_STEP_S = 0.2
_STATUS_MESSAGE_TTL_S = 6.0
_DEFAULT_PASS_S = 600.0
_RATE_PRESETS_BPS = (1_000_000, 10_000_000, 100_000_000)

_NAMES_IN_A_DIALOG = 3
# Above this many peer files, the monitor stops checking which are already here.
_LOCAL_COPY_CHECK_LIMIT = 2000
_KEYS_HELP = """\
1  2  3     Transfers, Files, Link
Up  Down    Move in a list (also k and j on Transfers)
Space       Tick or untick a file
Enter       Get the file under the cursor
g           Get the chosen files ahead of everything else
c           Cancel the incoming file
r           Reset counters
x           Clear received files
q           Quit
Esc         Close a dialog"""
_NODE_POLL_INTERVAL_S = 2.0
_FINISHED_LIMIT = 50
_FINISHED_ROWS = 5
_CHUNK_MAP_CSS = """
    #chunk-map-controls { height: 1; margin-top: 1; }
    #chunk-map-controls Button { height: 1; min-height: 1; min-width: 9;
                                width: auto; padding: 0; margin-right: 1; }
    #chunk-map-controls #chunks-follow { width: 16; min-width: 16; }
"""


@dataclass(slots=True)
class TransferSnapshot:
    transfer_id_hex: str
    file_name: str
    file_size: int
    total_chunks: int
    chunk_size: int
    received_chunks: int
    range_count: int
    received_ranges: list[tuple[int, int]]
    stream_cursor_chunk: int
    last_beacon_tx_s: float = 0.0
    last_beacon_rx_s: float = 0.0
    last_sender_peer_age_ms: int = 0xFFFFFFFF
    backfill_chunks: int = 0
    fec_recovered_chunks: int = 0
    repair_window_batches: int = 0
    repair_window_chunks: int = 0
    repair_window_rtt_s: float = 0
    adaptive_repair_window: bool = False
    repair_retry_timeout_s: float = 0
    adaptive_repair_timeout: bool = False
    eligible_frontier: int = -1
    shared_repair_pending: int = 0
    arrival_cursor_chunk: int = -1
    last_arrival_s: float = 0.0
    completed_replay: bool = False

    @property
    def progress_ratio(self) -> float:
        if self.total_chunks <= 0:
            return 0.0
        return min(1.0, self.received_chunks / float(self.total_chunks))


@dataclass(slots=True)
class FinishedTransfer:
    """An incoming file that reached a terminal state while the monitor ran."""

    transfer_id_hex: str
    file_name: str
    file_size: int
    state: str
    finished_s: float
    elapsed_s: float | None = None
    new_bytes: int = 0
    missing_chunks: int = 0

    @property
    def average_bps(self) -> float | None:
        if self.elapsed_s is None or self.elapsed_s <= 0 or self.new_bytes <= 0:
            return None
        return self.new_bytes * 8 / self.elapsed_s


def _finished_transfer_from_event(event: dict[str, object]) -> FinishedTransfer | None:
    """Read a terminal event; one without a file name (an older receiver) or
    for a listing reply is not a delivered file and gives nothing."""
    transfer_id = str(event.get("transfer_id_hex", ""))
    file_name = event.get("file_name")
    if (
        event.get("type") != "transfer_terminal"
        or not transfer_id
        or not isinstance(file_name, str)
        or not file_name
        or event.get("reply") is True
    ):
        return None
    file_size = max(0, _safe_int(event.get("file_size", 0)))
    missing = 0
    ranges = event.get("missing_ranges", [])
    for item in ranges if isinstance(ranges, list) else []:
        if isinstance(item, list) and len(item) == 2:
            missing += max(0, _safe_int(item[1]) - _safe_int(item[0]))
    return FinishedTransfer(
        transfer_id_hex=transfer_id,
        file_name=file_name,
        file_size=file_size,
        state=str(event.get("state", "")),
        finished_s=_safe_float(event.get("ts_s", 0.0)),
        elapsed_s=_safe_float(event["elapsed_s"]) if "elapsed_s" in event else None,
        new_bytes=min(
            file_size,
            max(0, _safe_int(event.get("new_chunks", 0)) * _safe_int(event.get("chunk_size", 0))),
        ),
        missing_chunks=missing,
    )


def _record_finished_transfer(finished: deque[FinishedTransfer], entry: FinishedTransfer) -> None:
    """Put ``entry`` first. A transfer has one row: a later ending replaces
    its earlier one (a retry reuses the ID), and a repeated notice changes nothing."""
    for existing in finished:
        if existing.transfer_id_hex == entry.transfer_id_hex:
            if existing.finished_s >= entry.finished_s:
                return
            finished.remove(existing)
            break
    finished.appendleft(entry)


def _outgoing_rate_bps(
    previous: tuple[float, dict[str, int]] | None, current: tuple[float, dict[str, int]]
) -> float | None:
    """DATA rate this node is sending at, from two polls of its per-file byte
    counters; None until there are two polls to compare."""
    if previous is None or current[0] <= previous[0]:
        return None
    sent = sum(max(0, total - previous[1].get(key, 0)) for key, total in current[1].items())
    return sent * 8 / (current[0] - previous[0])


def _estimate_transfer_mode(snapshot: TransferSnapshot) -> tuple[str, str]:
    if snapshot.total_chunks <= 0:
        return ("EMPTY", "grey58")
    if snapshot.range_count <= 1:
        if snapshot.progress_ratio >= 0.999:
            return ("COMPLETE", "green")
        return ("NO-FEEDBACK", "yellow")
    frontier_chunks = max(0, snapshot.stream_cursor_chunk + 1)
    if snapshot.received_chunks > frontier_chunks:
        # Backfill behind the forward cursor generally implies repair flow activity.
        return ("FEEDBACK", "magenta")
    return ("NO-FEEDBACK", "yellow")


def _estimate_overall_mode(
    snapshots: list[TransferSnapshot],
) -> tuple[str, str]:
    if not snapshots:
        return ("IDLE", "grey58")
    now_s = time.monotonic()
    for snapshot in snapshots:
        if snapshot.last_beacon_rx_s <= 0:
            continue
        if (now_s - snapshot.last_beacon_rx_s) > _BEACON_FLASH_WINDOW_S * 5:
            continue
        if snapshot.last_sender_peer_age_ms < _BEACON_LINK_STATE_FEEDBACK_THRESHOLD_MS:
            return ("FEEDBACK", "magenta")
    if any(_estimate_transfer_mode(snapshot)[0] == "FEEDBACK" for snapshot in snapshots):
        return ("FEEDBACK", "magenta")
    return ("NO-FEEDBACK", "yellow")


def _stabilize_overall_mode(
    *,
    displayed_mode: tuple[str, str],
    candidate_mode: tuple[str, str],
    now_s: float,
    displayed_since_s: float,
    last_feedback_seen_s: float,
) -> tuple[tuple[str, str], float, float]:
    candidate_label, _candidate_style = candidate_mode
    current_label, _current_style = displayed_mode
    if candidate_label == "FEEDBACK":
        return candidate_mode, now_s, now_s
    if now_s - last_feedback_seen_s < _MODE_FEEDBACK_STICKY_S:
        return ("FEEDBACK", "magenta"), displayed_since_s, last_feedback_seen_s
    if candidate_label == current_label:
        return displayed_mode, displayed_since_s, last_feedback_seen_s
    if now_s - displayed_since_s < _MODE_MIN_SWITCH_DWELL_S:
        return displayed_mode, displayed_since_s, last_feedback_seen_s
    return candidate_mode, now_s, last_feedback_seen_s


def _safe_int(value: object, default: int = 0) -> int:
    if isinstance(value, bool):
        return default
    if isinstance(value, int):
        return value
    if isinstance(value, float):
        return int(value) if math.isfinite(value) else default
    if isinstance(value, str):
        try:
            return int(value)
        except ValueError:
            return default
    return default


def _safe_float(value: object, default: float = 0.0) -> float:
    if isinstance(value, bool):
        return default
    if isinstance(value, (int, float)):
        result = float(value)
        return result if math.isfinite(result) else default
    if isinstance(value, str):
        try:
            result = float(value)
            return result if math.isfinite(result) else default
        except ValueError:
            return default
    return default


def _is_listing_reply(manifest: dict[str, object]) -> bool:
    """Whether a journalled transfer is a listing that answers one of this
    node's requests, which the receiver keeps privately, not a delivered file."""
    metadata = manifest.get("metadata")
    kind = metadata.get(str(int(MetadataType.CONTENT_KIND))) if isinstance(metadata, dict) else None
    if not isinstance(kind, str):
        return False
    try:
        raw = bytes.fromhex(kind)
    except ValueError:
        return False
    return bool(raw) and raw[0] != int(ContentKind.FILE)


def _read_transfer_snapshots(output_dir: Path) -> list[TransferSnapshot]:
    journal_path = output_dir / STATE_DIR / "journal.json"
    if not journal_path.exists():
        journal_path = output_dir / ".ssync-journal.json"  # read-only legacy display
    if not journal_path.exists():
        return []
    try:
        raw = json.loads(journal_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError):
        return []
    if not isinstance(raw, dict):
        return []
    transfers = raw.get("transfers", [])
    if not isinstance(transfers, list):
        return []
    snapshots: list[TransferSnapshot] = []
    for transfer in transfers:
        if not isinstance(transfer, dict) or transfer.get("finalizing"):
            continue
        manifest = transfer.get("manifest", {})
        if not isinstance(manifest, dict) or _is_listing_reply(manifest):
            continue
        received_ranges_raw = transfer.get("received_ranges", [])
        if not isinstance(received_ranges_raw, list):
            received_ranges_raw = []
        received_chunks = 0
        range_count = 0
        received_ranges: list[tuple[int, int]] = []
        highest_seen_end = 0
        for item in received_ranges_raw:
            if not isinstance(item, list) or len(item) != 2:
                continue
            start = _safe_int(item[0])
            end = _safe_int(item[1])
            if end <= start:
                continue
            received_chunks += end - start
            range_count += 1
            received_ranges.append((start, end))
            if end > highest_seen_end:
                highest_seen_end = end
        snapshots.append(
            TransferSnapshot(
                transfer_id_hex=str(transfer.get("transfer_id_hex", "")),
                file_name=str(manifest.get("file_name", "")),
                file_size=_safe_int(manifest.get("file_size", 0)),
                total_chunks=_safe_int(manifest.get("total_chunks", 0)),
                chunk_size=_safe_int(manifest.get("chunk_size", 0)),
                received_chunks=received_chunks,
                range_count=range_count,
                received_ranges=received_ranges,
                stream_cursor_chunk=max(
                    0,
                    min(
                        _safe_int(
                            transfer.get(
                                "highest_chunk_seen",
                                transfer.get("last_chunk_seen", highest_seen_end - 1),
                            )
                        ),
                        max(0, _safe_int(manifest.get("total_chunks", 0)) - 1),
                    ),
                ),
                last_beacon_tx_s=_safe_float(transfer.get("last_beacon_tx_s", 0.0)),
                last_beacon_rx_s=_safe_float(transfer.get("last_beacon_rx_s", 0.0)),
                last_sender_peer_age_ms=_safe_int(
                    transfer.get("last_sender_peer_age_ms", 0xFFFFFFFF)
                ),
                backfill_chunks=_safe_int(transfer.get("backfill_chunks", 0)),
                repair_window_batches=_safe_int(transfer.get("repair_window_batches", 0)),
                repair_window_chunks=_safe_int(transfer.get("repair_window_chunks", 0)),
                repair_window_rtt_s=_safe_float(transfer.get("repair_window_rtt_s", 0)),
                adaptive_repair_window=bool(transfer.get("adaptive_repair_window", False)),
                repair_retry_timeout_s=_safe_float(transfer.get("repair_retry_timeout_s", 0)),
                adaptive_repair_timeout=bool(transfer.get("adaptive_repair_timeout", False)),
                eligible_frontier=_safe_int(transfer.get("eligible_frontier", -1)),
                shared_repair_pending=_safe_int(transfer.get("shared_repair_pending", 0)),
                arrival_cursor_chunk=_safe_int(transfer.get("last_chunk_seen", -1)),
                last_arrival_s=_safe_float(transfer.get("last_arrival_s", 0.0)),
            )
        )
    snapshots.sort(key=lambda item: (item.file_name, item.transfer_id_hex))
    return snapshots


def _drain_monitor_ipc_events(
    sock: socket.socket | None,
    *,
    max_events: int = _IPC_MAX_EVENTS_PER_REFRESH,
) -> list[dict[str, object]]:
    if sock is None:
        return []
    events: list[dict[str, object]] = []
    for _ in range(max(1, max_events)):
        try:
            payload = sock.recv(65535)
        except (BlockingIOError, TimeoutError):
            break
        except OSError:
            break
        if not payload:
            break
        try:
            event = json.loads(payload.decode("utf-8"))
        except (UnicodeDecodeError, json.JSONDecodeError):
            continue
        if isinstance(event, dict):
            events.append(event)
    return events


def _merge_monitor_ipc_events(
    snapshots: list[TransferSnapshot],
    events: list[dict[str, object]],
) -> list[TransferSnapshot]:
    if not events:
        return snapshots
    by_id = {snapshot.transfer_id_hex: snapshot for snapshot in snapshots}
    for event in events:
        event_type = str(event.get("type", ""))
        transfer_id_hex = str(event.get("transfer_id_hex", ""))
        if not transfer_id_hex:
            continue
        current = by_id.get(transfer_id_hex)
        if event_type == "transfer_terminal":
            by_id.pop(transfer_id_hex, None)
            continue
        if event_type in {"beacon_tx", "beacon_rx"}:
            if current is None:
                continue
            ts_s = _safe_float(event.get("ts_s", 0.0))
            if event_type == "beacon_tx":
                current.last_beacon_tx_s = max(current.last_beacon_tx_s, ts_s)
            else:
                current.last_beacon_rx_s = max(current.last_beacon_rx_s, ts_s)
            continue
        if event_type != "transfer_update" or event.get("reply") is True:
            continue
        if current is None:
            current = TransferSnapshot(
                transfer_id_hex=transfer_id_hex,
                file_name=str(event.get("file_name", "")),
                file_size=_safe_int(event.get("file_size", 0)),
                total_chunks=_safe_int(event.get("total_chunks", 0)),
                chunk_size=_safe_int(event.get("chunk_size", 0)),
                received_chunks=_safe_int(event.get("received_chunks", 0)),
                range_count=_safe_int(event.get("range_count", 0)),
                received_ranges=[],
                stream_cursor_chunk=_safe_int(event.get("stream_cursor_chunk", 0)),
                last_beacon_tx_s=_safe_float(event.get("last_beacon_tx_s", 0.0)),
                last_beacon_rx_s=_safe_float(event.get("last_beacon_rx_s", 0.0)),
                last_sender_peer_age_ms=_safe_int(event.get("last_sender_peer_age_ms", 0xFFFFFFFF)),
                backfill_chunks=_safe_int(event.get("backfill_chunks", 0)),
                fec_recovered_chunks=_safe_int(event.get("fec_recovered_chunks", 0)),
                repair_window_batches=_safe_int(event.get("repair_window_batches", 0)),
                repair_window_chunks=_safe_int(event.get("repair_window_chunks", 0)),
                repair_window_rtt_s=_safe_float(event.get("repair_window_rtt_s", 0)),
                adaptive_repair_window=bool(event.get("adaptive_repair_window", False)),
                repair_retry_timeout_s=_safe_float(event.get("repair_retry_timeout_s", 0)),
                adaptive_repair_timeout=bool(event.get("adaptive_repair_timeout", False)),
                eligible_frontier=_safe_int(event.get("eligible_frontier", -1)),
                shared_repair_pending=_safe_int(event.get("shared_repair_pending", 0)),
                arrival_cursor_chunk=_safe_int(event.get("arrival_cursor_chunk", -1)),
                last_arrival_s=_safe_float(event.get("last_arrival_s", 0.0)),
            )
            by_id[transfer_id_hex] = current
            continue
        arrival_s = _safe_float(event.get("last_arrival_s", 0.0))
        if "last_arrival_s" in event and arrival_s < current.last_arrival_s:
            continue  # The journal already includes a newer packet.
        current.file_name = str(event.get("file_name", current.file_name))
        current.file_size = _safe_int(event.get("file_size", current.file_size))
        current.total_chunks = _safe_int(event.get("total_chunks", current.total_chunks))
        current.chunk_size = _safe_int(event.get("chunk_size", current.chunk_size))
        current.received_chunks = _safe_int(event.get("received_chunks", current.received_chunks))
        current.range_count = _safe_int(event.get("range_count", current.range_count))
        current.stream_cursor_chunk = _safe_int(
            event.get("stream_cursor_chunk", current.stream_cursor_chunk)
        )
        if "arrival_cursor_chunk" in event:
            current.arrival_cursor_chunk = _safe_int(event["arrival_cursor_chunk"])
            current.last_arrival_s = arrival_s
        current.last_beacon_tx_s = _safe_float(
            event.get("last_beacon_tx_s", current.last_beacon_tx_s)
        )
        current.last_beacon_rx_s = _safe_float(
            event.get("last_beacon_rx_s", current.last_beacon_rx_s)
        )
        current.last_sender_peer_age_ms = _safe_int(
            event.get("last_sender_peer_age_ms", current.last_sender_peer_age_ms)
        )
        current.backfill_chunks = _safe_int(event.get("backfill_chunks", current.backfill_chunks))
        current.fec_recovered_chunks = _safe_int(
            event.get("fec_recovered_chunks", current.fec_recovered_chunks)
        )
        current.eligible_frontier = _safe_int(
            event.get("eligible_frontier", current.eligible_frontier)
        )
        current.shared_repair_pending = _safe_int(
            event.get("shared_repair_pending", current.shared_repair_pending)
        )
        current.repair_window_batches = _safe_int(
            event.get("repair_window_batches", current.repair_window_batches)
        )
        current.repair_window_chunks = _safe_int(
            event.get("repair_window_chunks", current.repair_window_chunks)
        )
        current.repair_window_rtt_s = _safe_float(
            event.get("repair_window_rtt_s", current.repair_window_rtt_s)
        )
        current.adaptive_repair_window = bool(
            event.get("adaptive_repair_window", current.adaptive_repair_window)
        )
        current.repair_retry_timeout_s = _safe_float(
            event.get("repair_retry_timeout_s", current.repair_retry_timeout_s)
        )
        current.adaptive_repair_timeout = bool(
            event.get("adaptive_repair_timeout", current.adaptive_repair_timeout)
        )
    merged = list(by_id.values())
    merged.sort(key=lambda item: (item.file_name, item.transfer_id_hex))
    return merged


def _count_completed_files(output_dir: Path) -> tuple[int, int]:
    count = 0
    total_size = 0
    pending_dirs = [output_dir]
    while pending_dirs:
        current_dir = pending_dirs.pop()
        try:
            entries = list(os.scandir(current_dir))
        except OSError:
            continue
        for entry in entries:
            try:
                payload_parts(entry.name)
            except ValueError:
                continue
            try:
                if entry.is_dir(follow_symlinks=False):
                    pending_dirs.append(Path(entry.path))
                    continue
                if not entry.is_file(follow_symlinks=False):
                    continue
                stat_result = entry.stat(follow_symlinks=False)
            except OSError:
                continue
            total_size += stat_result.st_size
            count += 1
    return count, total_size


def _repair_window_label(snapshot: TransferSnapshot) -> str:
    mode = "Auto" if snapshot.adaptive_repair_window else "Fixed"
    retry_mode = "auto" if snapshot.adaptive_repair_timeout else "fixed"
    shared = (
        f" · shared {snapshot.shared_repair_pending:,}/{snapshot.repair_window_chunks:,}"
        f" · eligible < {snapshot.eligible_frontier:,}"
        if snapshot.eligible_frontier >= 0
        else ""
    )
    return (
        f"Repair window: {mode} · {snapshot.repair_window_batches} batches / "
        f"{snapshot.repair_window_chunks:,} chunks · "
        f"RTT budget {snapshot.repair_window_rtt_s * 1000:.0f}ms · "
        f"retry {retry_mode} {snapshot.repair_retry_timeout_s * 1000:.0f}ms{shared}"
    )


def _format_bytes(size_bytes: int) -> str:
    if size_bytes >= 1024**3:
        return f"{size_bytes / (1024**3):.2f} GiB"
    if size_bytes >= 1024**2:
        return f"{size_bytes / (1024**2):.2f} MiB"
    if size_bytes >= 1024:
        return f"{size_bytes / 1024:.2f} KiB"
    return f"{size_bytes} B"


def _format_bps(rate_bps: float) -> str:
    if rate_bps >= 1_000_000_000:
        return f"{rate_bps / 1_000_000_000:.2f} Gbps"
    if rate_bps >= 1_000_000:
        return f"{rate_bps / 1_000_000:.2f} Mbps"
    if rate_bps >= 1_000:
        return f"{rate_bps / 1_000:.2f} Kbps"
    return f"{rate_bps:.0f} bps"


def _format_duration(seconds: float) -> str:
    if seconds < 60:
        return f"{seconds:.1f} s"
    minutes, rest = divmod(int(seconds), 60)
    if minutes < 60:
        return f"{minutes}m {rest:02d}s"
    return f"{minutes // 60}h {minutes % 60:02d}m"


def _format_age(seconds: float) -> str:
    seconds = max(0.0, seconds)
    if seconds < 60:
        return f"{seconds:.0f} s ago"
    if seconds < 3600:
        return f"{seconds / 60:.0f} min ago"
    return f"{seconds / 3600:.1f} h ago"


def _finished_result(entry: FinishedTransfer) -> tuple[str, str]:
    if entry.state == "COMPLETE":
        return ("verified", "green")
    if entry.state == "HASH_MISMATCH":
        return ("hash mismatch", "bold red")
    if entry.state == "INCOMPLETE" and entry.missing_chunks:
        return (f"incomplete, {entry.missing_chunks:,} missing", "yellow")
    return (entry.state.lower().replace("_", " ") or "ended", "yellow")


_FINISHED_COLUMNS = (("File", 40), ("Size", 12), ("Result", 28), ("Took", 10), ("Avg rate", 14))


def _finished_transfers_text(
    finished: deque[FinishedTransfer], *, now_s: float, rows: int = _FINISHED_ROWS
) -> Text:
    if not finished:
        return Text("Nothing has finished since this monitor started.", style="grey62")
    text = Text(no_wrap=True)
    for label, width in _FINISHED_COLUMNS:
        text.append(f"{label:<{width}}", style="bold grey70")
    text.append("Finished", style="bold grey70")
    for entry in list(finished)[: max(1, rows)]:
        name_width = _FINISHED_COLUMNS[0][1] - 2
        name = entry.file_name
        if len(name) > name_width:
            name = "…" + name[-(name_width - 1) :]  # the end tells files apart
        result, style = _finished_result(entry)
        rate = entry.average_bps
        text.append("\n")
        for (_label, width), (value, value_style) in zip(
            _FINISHED_COLUMNS,
            [
                (name, ""),
                (_format_bytes(entry.file_size), ""),
                (result, style),
                ("—" if entry.elapsed_s is None else _format_duration(entry.elapsed_s), ""),
                ("—" if rate is None else _format_bps(rate), "cyan"),
            ],
            strict=True,
        ):
            text.append(f"{value:<{width}}", style=value_style)
        text.append(_format_age(now_s - entry.finished_s), style="grey62")
    return text


def _progress_bar(width: int, ratio: float) -> Text:
    width = max(8, width)
    clamped = max(0.0, min(1.0, ratio))
    filled = int(clamped * width)
    text = Text("[")
    text.append("█" * filled, style="green")
    text.append("░" * (width - filled), style="grey50")
    text.append("]")
    return text


def _position_meter(start: int, stop: int, total: int, width: int = 24) -> Text:
    """A short bar marking which slice of the file the chunk map is showing."""
    total = max(1, total)
    first = min(width - 1, max(0, start) * width // total)
    last = max(first + 1, min(width, -(-max(start + 1, stop) * width // total)))
    text = Text("[", style="grey70")
    text.append("─" * first, style="grey42")
    text.append("█" * (last - first), style="cyan")
    text.append("─" * (width - last), style="grey42")
    text.append(f"] {min(100, max(0, stop) * 100 // total):3d}% of file", style="grey70")
    return text


def _autoselect_active_transfer_index(
    snapshots: list[TransferSnapshot],
    *,
    selected_index: int,
    activity_bytes: dict[str, int],
    throughput_bps: dict[str, float],
) -> int:
    if not snapshots:
        return 0
    clamped_selected = max(0, min(selected_index, len(snapshots) - 1))
    best_activity_index = -1
    best_activity_key = (0, 0.0, 0)
    for index, snapshot in enumerate(snapshots):
        activity = max(0, activity_bytes.get(snapshot.transfer_id_hex, 0))
        throughput = max(0.0, throughput_bps.get(snapshot.transfer_id_hex, 0.0))
        tie_breaker = snapshot.received_chunks
        key = (activity, throughput, tie_breaker)
        if key > best_activity_key:
            best_activity_key = key
            best_activity_index = index
    if best_activity_index >= 0 and best_activity_key[0] > 0:
        return best_activity_index
    best_rate_index = -1
    best_rate_key = (0.0, 0)
    for index, snapshot in enumerate(snapshots):
        throughput = max(0.0, throughput_bps.get(snapshot.transfer_id_hex, 0.0))
        rate_key = (throughput, snapshot.received_chunks)
        if rate_key > best_rate_key:
            best_rate_key = rate_key
            best_rate_index = index
    if best_rate_index >= 0 and best_rate_key[0] > 0.0:
        return best_rate_index
    return clamped_selected


def _autoselect_new_transfer_index(
    snapshots: list[TransferSnapshot],
    *,
    selected_index: int,
    new_transfer_ids: set[str],
    activity_bytes: dict[str, int],
    throughput_bps: dict[str, float],
) -> int:
    if not snapshots:
        return 0
    clamped_selected = max(0, min(selected_index, len(snapshots) - 1))
    if not new_transfer_ids:
        return clamped_selected
    best_new_index = -1
    best_new_key = (0, 0.0, 0, "")
    for index, snapshot in enumerate(snapshots):
        if snapshot.transfer_id_hex not in new_transfer_ids:
            continue
        activity = max(0, activity_bytes.get(snapshot.transfer_id_hex, 0))
        throughput = max(0.0, throughput_bps.get(snapshot.transfer_id_hex, 0.0))
        key = (
            activity,
            throughput,
            snapshot.received_chunks,
            snapshot.transfer_id_hex,
        )
        if key > best_new_key:
            best_new_key = key
            best_new_index = index
    if best_new_index >= 0:
        return best_new_index
    return clamped_selected


def _format_transfer_file_name(
    file_name: str,
    *,
    highlighted: bool,
    now_s: float,
    width: int = _FILE_COLUMN_WIDTH,
) -> Text:
    value = file_name or "<unknown>"
    if width <= 0 or len(value) <= width or not highlighted:
        return Text(value, no_wrap=True)
    scroll_text = value + (" " * _FILE_SCROLL_GAP)
    offset = int(now_s / _FILE_SCROLL_STEP_S) % len(scroll_text)
    visible = (scroll_text + scroll_text)[offset : offset + width]
    return Text(visible, no_wrap=True)


_SCREEN_FOCUS = {"transfers": "#transfers", "files": "#peer-files", "link": "#pass-600"}


def _node_errors() -> tuple[type[Exception], ...]:
    """What a request to the node can fail with."""
    from .node_control import ControlError

    return (ControlError, OSError, ValueError)


def _has_copy(inbox: Path, path: str, size: int) -> bool:
    """Whether a peer file of this size is already in the inbox under its name."""
    try:
        return inbox.joinpath(*payload_parts(path)).stat().st_size == size
    except (OSError, ValueError):
        return False


def _socket_is_abandoned(path: Path) -> bool:
    """Whether a socket file is one a monitor left behind when it died."""
    try:
        with socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM) as probe:
            probe.connect(str(path))
    except ConnectionRefusedError:
        return True  # a socket nobody holds open
    except OSError:
        return False
    return False


def _remove_socket(path: Path, identity: os.stat_result) -> None:
    # Configured parents such as /var/run can be symlinks. The leaf itself
    # must still match the socket we bound or verified as abandoned.
    with claim_path(path.parent.resolve() / path.name, identity) as remove:
        if remove is not None:
            remove()


def _open_monitor_ipc_socket(
    path: Path | None,
) -> tuple[socket.socket | None, os.stat_result | None, str | None]:
    """The socket, its bound directory entry, or why live updates are unavailable."""
    if path is None:
        return None, None, None
    problem = unix_socket_path_problem(path)
    if problem is not None:
        return None, None, f"the monitor's {problem}; use a shorter directory"
    try:
        path.parent.mkdir(parents=True, exist_ok=True)
        try:
            previous = path.lstat()
        except FileNotFoundError:
            previous = None
        if previous is not None and stat.S_ISSOCK(previous.st_mode) and _socket_is_abandoned(path):
            _remove_socket(path, previous)
        if path.exists() or path.is_symlink():
            return None, None, f"another monitor is open on this directory ({path.name} is in use)"
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        try:
            owned = bind_unix_socket(sock, path, mode=0o600)
            sock.setblocking(False)
        except OSError:
            sock.close()
            raise
        return sock, owned, None
    except OSError as exc:
        return None, None, f"{path.name} could not be opened ({exc.strerror or exc})"


def _format_countdown(seconds: float) -> str:
    whole = max(0, int(seconds + 0.5))
    hours, rest = divmod(whole, 3600)
    minutes, secs = divmod(rest, 60)
    return f"{hours}:{minutes:02d}:{secs:02d}" if hours else f"{minutes}:{secs:02d}"


def _pass_state(status: dict[str, object], *, elapsed_s: float = 0.0) -> tuple[str, str, bool]:
    """How a node's pass stands: the words, their style, and whether one is open.

    ``elapsed_s`` is how old ``status`` is, so the time left counts down
    between polls."""
    if not status.get("holding"):
        left = status.get("pass_ends_in_s")
        if isinstance(left, (int, float)) and not isinstance(left, bool):
            return (f"pass open, {_format_countdown(left - elapsed_s)} left", "bold green", True)
        return ("pass open until stopped", "bold green", True)
    if status.get("silent"):
        return ("silent, no pass", "yellow", False)
    return ("answering the peer, no pass", "cyan", False)


_LINK_WORDS = {"two-way": "two-way", "receiving only": "receiving only", "silent": "peer not heard"}
_LINK_STYLES = {"two-way": "bold green", "receiving only": "yellow"}


def _node_details(status: dict[str, object]) -> Text:
    """What the Link screen says about this node, a row per fact."""
    heard = status.get("peer_heard_s_ago")
    peer = str(status.get("peer") or "not set")
    if isinstance(heard, (int, float)):
        peer += f", heard {_format_age(heard)}"
    rows = [("Peer", peer), ("Link", _LINK_WORDS.get(str(status.get("link")), "unknown"))]
    cap = status.get("max_data_rate_bps")
    if isinstance(cap, int):
        rows.append(("Data rate cap", _format_bps(cap) if cap else "none"))
    chunk = status.get("chunk_size")
    if isinstance(chunk, int):
        rows.append(("Chunk size", f"{chunk:,} bytes"))
    dscp = status.get("dscp")
    if isinstance(dscp, int):
        rows.append(("Packets marked", f"DSCP {dscp}" if dscp else "not marked"))
    if "wait_for_pass" in status:
        waits = "waits for a pass" if status["wait_for_pass"] else "transmits at once"
        rows.append(("When started", waits))
    for label, key in (("Inbox", "inbox_dir"), ("Outbox", "outbox_dir")):
        rows.append((label, str(status.get(key) or "off")))
    ignored = _safe_int(status.get("ignored_datagrams", 0))
    if ignored:
        rows.append(("Ignored packets", f"{ignored:,}, last from {status.get('ignored_from')}"))
    text = Text()
    for index, (label, value) in enumerate(rows):
        text.append(("\n" if index else "") + f"{label:<16}", style="grey62")
        text.append(value)
    return text


def _selection_label(entries: list[dict[str, object]]) -> str:
    """What a file action is about to act on, in a few words."""
    if not entries:
        return "No file chosen"
    if len(entries) == 1:
        return str(entries[0].get("path", ""))
    total = sum(max(0, _safe_int(entry.get("size", 0))) for entry in entries)
    return f"{len(entries)} files, {_format_bytes(total)}"


def _names_for_dialog(entries: list[dict[str, object]]) -> list[str]:
    names = [str(entry.get("path", "")) for entry in entries]
    if len(names) <= _NAMES_IN_A_DIALOG + 1:
        return names
    return [*names[:_NAMES_IN_A_DIALOG], f"and {len(names) - _NAMES_IN_A_DIALOG} more"]


def _parse_rate_mbps(raw: str) -> int | None:
    """A rate typed in Mbit/s, as bits per second; None if it is not usable."""
    try:
        rate = Decimal(raw.strip())
    except InvalidOperation:
        return None
    if not rate.is_finite() or not (
        Decimal(MIN_RATE_LIMIT_BPS).scaleb(-6) <= rate <= Decimal(MAX_RATE_LIMIT_BPS).scaleb(-6)
    ):
        return None
    return int(rate * 1_000_000)


class ConfirmDialog(ModalScreen[bool]):
    """A question with two answers. With no ``confirm``, a notice to close."""

    BINDINGS = [Binding("escape", "dismiss(False)", "Close", show=False)]

    def __init__(
        self, heading: str, lines: list[str], *, confirm: str | None = None, cancel: str = "Cancel"
    ) -> None:
        super().__init__()
        self.heading = heading
        self.lines = lines
        self.confirm = confirm
        self.cancel = cancel

    def compose(self) -> ComposeResult:
        with Vertical(classes="dialog"):
            yield Static(self.heading, classes="dialog-title", markup=False)
            if self.lines:
                yield Static("\n".join(self.lines), classes="dialog-body", markup=False)
            with Horizontal(classes="dialog-buttons"):
                # The safe answer comes first and has the focus.
                yield Button(self.cancel, id="no", compact=True)
                if self.confirm is not None:
                    yield Button(self.confirm, id="yes", variant="error", compact=True)

    def on_mount(self) -> None:
        self.query_one("#no", Button).focus()

    @on(Button.Pressed)
    def answered(self, event: Button.Pressed) -> None:
        event.stop()
        self.dismiss(event.button.id == "yes")

    def on_click(self, event: events.Click) -> None:
        if event.widget is self:  # outside the box
            self.dismiss(False)


class RateDialog(ModalScreen[int | None]):
    """Pick a rate limit: one click on a preset, or type one. Gives bit/s."""

    BINDINGS = [Binding("escape", "dismiss(None)", "Cancel", show=False)]

    def __init__(self, heading: str, note: str) -> None:
        super().__init__()
        self.heading = heading
        self.note = note

    def compose(self) -> ComposeResult:
        with Vertical(classes="dialog"):
            yield Static(self.heading, classes="dialog-title", markup=False)
            yield Static(self.note, classes="dialog-body", markup=False)
            with Horizontal(classes="dialog-buttons"):
                for rate in _RATE_PRESETS_BPS:
                    yield Button(f"{rate // 1_000_000} Mbit/s", id=f"rate-{rate}", compact=True)
            with Horizontal(classes="dialog-buttons"):
                yield Input(placeholder="25", id="rate-other", compact=True)
                yield Static("Mbit/s", id="rate-unit")
                yield Button("Use this rate", id="rate-go", compact=True)
            yield Static("", id="rate-error", markup=False)
            with Horizontal(classes="dialog-buttons"):
                yield Button("Cancel", id="no", compact=True)

    def on_mount(self) -> None:
        self.query_one("#no", Button).focus()

    def _typed(self) -> None:
        rate = _parse_rate_mbps(self.query_one("#rate-other", Input).value)
        if rate is None:
            self.query_one("#rate-error", Static).update("Enter a rate in Mbit/s, 0.001 or more")
            return
        self.dismiss(rate)

    @on(Input.Changed)
    def edited(self) -> None:
        self.query_one("#rate-error", Static).update("")

    @on(Input.Submitted)
    def submitted(self, event: Input.Submitted) -> None:
        event.stop()
        self._typed()

    @on(Button.Pressed)
    def pressed(self, event: Button.Pressed) -> None:
        event.stop()
        name = event.button.id or ""
        if name == "rate-go":
            self._typed()
        elif name.startswith("rate-"):
            self.dismiss(int(name.removeprefix("rate-")))
        else:
            self.dismiss(None)

    def on_click(self, event: events.Click) -> None:
        if event.widget is self:
            self.dismiss(None)


class MenuDialog(ModalScreen[str | None]):
    """A short drop-down menu; gives the name of the item picked."""

    BINDINGS = [Binding("escape", "dismiss(None)", "Close", show=False)]

    def __init__(self, items: list[tuple[str, str]]) -> None:
        super().__init__()
        self.items = items

    def compose(self) -> ComposeResult:
        with Vertical(classes="dialog menu"):
            for name, label in self.items:
                yield Button(label, id=f"menu-{name}", compact=True)

    @on(Button.Pressed)
    def picked(self, event: Button.Pressed) -> None:
        event.stop()
        self.dismiss((event.button.id or "").removeprefix("menu-"))

    def on_click(self, event: events.Click) -> None:
        if event.widget is self:
            self.dismiss(None)


class FileTable(DataTable[Text]):
    """A list of files with a tick box on each row.

    Clicking a name chooses that file alone; clicking its box adds it to, or
    takes it out of, the chosen files; shift-click ticks everything from the
    row the cursor was on. A double click (or Enter) asks for the default action.
    """

    BINDINGS = [
        Binding("enter", "choose", "Default action", show=False),
        Binding("space", "tick", "Tick", show=False),
    ]
    peer_context: str | None = None

    class Picked(Message):
        def __init__(
            self,
            table: FileTable,
            row: int,
            *,
            box: bool = False,
            extend_from: int | None = None,
            twice: bool = False,
        ) -> None:
            super().__init__()
            self.table = table
            self.peer_context = table.peer_context
            self.path = table.ordered_rows[row].key.value
            self.box = box
            self.range_paths = None
            if extend_from is not None:
                first, last = sorted((max(0, extend_from), row))
                self.range_paths = {item.key.value for item in table.ordered_rows[first : last + 1]}
            self.twice = twice

        @property
        def control(self) -> FileTable:
            return self.table

    async def _on_click(self, event: events.Click) -> None:
        meta = event.style.meta
        row, column = meta.get("row"), meta.get("column")
        before = self.cursor_row
        picked = None
        if isinstance(row, int) and 0 <= row < self.row_count:
            picked = self.Picked(
                self,
                row,
                box=column == 0,
                extend_from=before if event.shift else None,
                twice=event.chain >= 2,
            )
        await super()._on_click(event)
        if picked is not None:
            self.post_message(picked)

    def action_choose(self) -> None:
        if self.row_count:
            self.post_message(self.Picked(self, self.cursor_row, twice=True))

    def action_tick(self) -> None:
        if self.row_count:
            self.post_message(self.Picked(self, self.cursor_row, box=True))


class MonitorApp(App[int]):
    """The monitor: incoming transfers, the peer's files, and the link, one
    screen each, with a line above them that always shows how the link stands."""

    TITLE = "Space Sync Receiver Monitor"
    ENABLE_COMMAND_PALETTE = False
    # Rows the widgets around the chunk bitmap take, so it fills what is left.
    DETAIL_CHROME_ROWS = 34
    # The most rows the chunk bitmap takes: a strip here, a panel in the lab.
    CHUNK_MAP_ROWS = 6
    CSS = (
        _CHUNK_MAP_CSS
        + """
    Screen { layout: vertical; }
    #topbar { height: 2; }
    #tabs { width: 1fr; }
    #more { width: auto; min-width: 8; height: 1; min-height: 1; padding: 0 1; margin: 0 1; }
    #link-row { height: auto; max-height: 2; padding: 0 1; }
    #linkbar { width: 1fr; height: auto; max-height: 2; }
    #pass-toggle { width: 14; height: 1; min-height: 1; padding: 0 1; }
    #screens { height: 1fr; }
    #dashboard { height: 1fr; }
    #summary { height: auto; border: round $primary; padding: 0 1; }
    #transfers { height: 9; border: round $secondary; }
    #detail { height: auto; min-height: 7; border: round $accent; padding: 0 1; }
    #finished { height: 8; border: round $warning; padding: 0 1; }
    #status { height: 1; padding: 0 1; }
    #peer-files { height: 1fr; border: round $success; }
    .actions { height: 1; padding: 0 1; }
    .actions Button, #pass-buttons Button { width: auto; min-width: 8; height: 1;
        min-height: 1; padding: 0 1; margin-right: 1; }
    .target { width: auto; max-width: 45%; height: 1; margin-right: 2; color: $text-muted; }
    #peer-target { height: 1; padding: 0 1; color: $text-muted; }
    #screen-link { padding: 0 1; }
    #pass-state { height: auto; margin-top: 1; }
    #pass-buttons { height: 1; margin: 1 0; }
    #link-info { height: auto; border: round $primary; padding: 0 1; }
    ConfirmDialog, RateDialog { align: center middle; }
    MenuDialog { align: right top; }
    .dialog { width: 66; max-width: 95%; height: auto; border: round $accent;
        background: $surface; padding: 1 2; }
    .dialog.menu { width: 24; padding: 0 1; margin: 2 1 0 0; }
    .dialog.menu Button { width: 100%; height: 1; min-height: 1; padding: 0 1; }
    .dialog-title { height: auto; text-style: bold; }
    .dialog-body { height: auto; margin-top: 1; color: $text-muted; }
    .dialog-buttons { height: 1; margin-top: 1; }
    .dialog-buttons Button { width: auto; min-width: 10; height: 1; min-height: 1;
        padding: 0 1; margin-right: 2; }
    #rate-other { width: 12; }
    #rate-unit { width: auto; height: 1; margin: 0 2 0 1; }
    #rate-error { height: 1; color: $error; }
    """
    )
    # Shortcuts for what the screen's buttons do. They are not advertised, and
    # none has priority, so a dialog's own keys and a text field come first.
    BINDINGS = [
        Binding("q", "quit", "Quit", show=False),
        Binding("r", "reset_counters", "Reset counters", show=False),
        Binding("x", "clear_received", "Clear received dir", show=False),
        Binding("g", "get_now", "Get peer file now", show=False),
        Binding("c", "cancel_incoming", "Cancel incoming file", show=False),
        Binding("up,k", "select_transfer(-1)", "Previous", show=False),
        Binding("down,j", "select_transfer(1)", "Next", show=False),
        Binding("1", "show_screen('transfers')", "Transfers", show=False),
        Binding("2", "show_screen('files')", "Files", show=False),
        Binding("3", "show_screen('link')", "Link", show=False),
    ]

    def __init__(
        self,
        output_dir: Path,
        refresh_interval_s: float = 0.2,
        monitor_ipc_socket: Path | None = None,
        control_socket: Path | None = None,
        *,
        follow_node_inbox: bool = False,
        follow_node_ipc: bool = False,
    ) -> None:
        """With ``control_socket`` (a running node's), the monitor also shows the
        peer's files and the link, and can act on both: get, take and delete
        files, cancel an incoming one, and open or stop a pass."""
        super().__init__()
        self.output_dir: Path | None = output_dir
        self.control_socket = control_socket
        self.follow_node_inbox = follow_node_inbox
        self.follow_node_ipc = follow_node_ipc
        self.peer_files: list[dict[str, object]] = []
        # Paths of the peer files that are ticked.
        self.peer_selected: set[str] = set()
        self._peer_drawn: list[tuple[str, int, bool, bool]] = []
        self.node_status: dict[str, object] | None = None
        self._listing_context: str | None = None
        self._poll_number = 0
        self._last_applied_poll = 0
        self.node_error: str | None = None
        self._status_at_s = 0.0
        self._shown: dict[str, Text] = {}
        self.refresh_interval_s = max(0.1, refresh_interval_s)
        self.monitor_ipc_socket = monitor_ipc_socket
        self.ipc_sock: socket.socket | None = None
        self._ipc_identity: os.stat_result | None = None
        # Why live updates are not arriving, when they are not.
        self.ipc_problem: str | None = None
        self._ipc_retry_s = 0.0
        # Beacons on the link itself, whether or not a file is moving.
        self.link_beacon_tx_s = 0.0
        self.link_beacon_rx_s = 0.0
        self.transfer_history: dict[str, deque[tuple[float, int]]] = {}
        self.throughput_bps: dict[str, float] = {}
        self.finished: deque[FinishedTransfer] = deque(maxlen=_FINISHED_LIMIT)
        self.outgoing_bps: float | None = None
        self._outgoing_sample: tuple[float, dict[str, int]] | None = None
        self.completed_count = 0
        self.completed_size = 0
        self.last_completed_scan_s = 0.0
        self.selected_index = 0
        self.snapshots: list[TransferSnapshot] = []
        self._completed_replays: dict[str, TransferSnapshot] = {}
        self.chunk_map_page: ChunkPage | None = None
        self.chunk_map_anchor = 0
        self.chunk_map_follow = True
        self.chunk_map_transfer_id: str | None = None
        self.previous_active_ids: set[str] = set()
        self._last_arrival_by_id: dict[str, float] = {}
        self._arrival_seen_s: dict[str, float] = {}
        self._manual_selection_until_s = 0.0
        self.last_backfill_by_id: dict[str, int] = {}
        self.backfill_baseline_by_id: dict[str, int] = {}
        self.retired_backfill_by_id: dict[str, int] = {}
        self._pending_clear_terminal_events: deque[dict[str, object]] = deque(
            maxlen=_PENDING_CLEAR_TERMINAL_LIMIT
        )
        self._clear_requested_s = 0.0
        self._initial_clear_ack_signature = clear_acknowledgment_signature(output_dir)
        self._last_clear_ack_s = clear_acknowledged_at(output_dir)
        self.cumulative_repairs: int = 0
        self.displayed_mode: tuple[str, str] = ("IDLE", "grey58")
        self.displayed_mode_since_s = time.monotonic()
        self.last_feedback_seen_s = float("-inf")
        self.status_message: tuple[str, str] | None = None
        self.status_message_until_s = 0.0

    def compose(self) -> ComposeResult:
        node = self.control_socket is not None
        with Horizontal(id="topbar"):
            yield Tabs(
                Tab("Transfers", id="tab-transfers"),
                *([Tab("Files", id="tab-files"), Tab("Link", id="tab-link")] if node else []),
                id="tabs",
            )
            yield Button("More ▾", id="more", compact=True)
        with Horizontal(id="link-row"):
            yield Static(id="linkbar", markup=False)
            if node:
                yield Button("Start pass", id="pass-toggle", compact=True)
        with ContentSwitcher(initial="screen-transfers", id="screens"):
            with Vertical(id="screen-transfers"):
                with VerticalScroll(id="dashboard"):
                    yield Static(id="summary", markup=False)
                    yield DataTable(id="transfers", cursor_type="row", zebra_stripes=True)
                    yield self.chunk_map_controls()
                    yield Static(id="detail", markup=False)
                    yield Static(id="finished", markup=False)
                if node:
                    with Horizontal(classes="actions"):
                        yield Static(id="transfer-target", classes="target", markup=False)
                        yield Button(
                            "Cancel",
                            id="cancel-incoming",
                            compact=True,
                            tooltip="The peer stops sending this file; what arrived is dropped",
                        )
            if node:
                with Vertical(id="screen-files"):
                    yield FileTable(id="peer-files", cursor_type="row", zebra_stripes=True)
                    # On a line of its own: six buttons fill an 80-column terminal.
                    yield Static(id="peer-target", markup=False)
                    with Horizontal(classes="actions"):
                        yield Button("Get", id="peer-get", compact=True)
                        yield Button(
                            "Get now",
                            id="peer-get-now",
                            compact=True,
                            tooltip="Ahead of everything else the peer is sending",
                        )
                        yield Button(
                            "Take…",
                            id="peer-take",
                            compact=True,
                            tooltip="Get it; the peer removes its copy once it has arrived",
                        )
                        yield Button("Limit rate…", id="peer-limit", compact=True)
                        yield Button("Delete…", id="peer-delete", compact=True)
                        yield Button("Refresh list", id="peer-refresh", compact=True)
                with VerticalScroll(id="screen-link"):
                    yield Static(id="pass-state", markup=False)
                    with Horizontal(id="pass-buttons"):
                        yield Button("5 min", id="pass-300", compact=True)
                        yield Button("10 min", id="pass-600", compact=True)
                        yield Button("Until stopped", id="pass-open", compact=True)
                        yield Button("Stop now", id="pass-stop", compact=True)
                    yield Static(id="link-info", markup=False)
        yield Static(id="status", markup=False)

    def on_mount(self) -> None:
        if self.output_dir is not None:
            self.output_dir.mkdir(parents=True, exist_ok=True)
        self._open_ipc()
        table = self.query_one("#transfers", DataTable)
        table.border_title = "Incoming files"
        for label, width in [
            ("File", 40),
            ("ID", 10),
            ("Progress", 22),
            ("Chunks", 24),
            ("New data", 14),
            ("Ranges", 8),
        ]:
            table.add_column(label, key=label, width=width)
        self.query_one("#detail", Static).border_title = "Chunks · one pixel per chunk"
        # A dashboard built on this one (the lab) may lay out no such panel.
        for panel in self.query("#finished"):
            panel.border_title = "Recently finished · newest first"
        if self.control_socket is not None:
            peer_table = self.query_one("#peer-files", FileTable)
            peer_table.border_title = "Peer files · click a name, or tick several"
            peer_table.add_column("", key="Box", width=1)
            peer_table.add_column("File", key="File", width=60)
            peer_table.add_column("Size", key="Size", width=12)
            peer_table.add_column("Here", key="Here", width=9)
            self.query_one("#link-info", Static).border_title = "This node"
            self.poll_node()
            self.set_interval(_NODE_POLL_INTERVAL_S, self.poll_node)
        table.focus()
        self.refresh_transfers()
        self.set_interval(self.refresh_interval_s, self.refresh_transfers)

    # The three screens.

    def _screen_name(self) -> str:
        for switcher in self.query("#screens").results(ContentSwitcher):
            return (switcher.current or "").removeprefix("screen-")
        return "transfers"  # a dashboard built on this one, with a single screen

    @on(Tabs.TabActivated, "#tabs")
    def screen_chosen(self, event: Tabs.TabActivated) -> None:
        name = (event.tab.id or "").removeprefix("tab-")
        self.query_one("#screens", ContentSwitcher).current = f"screen-{name}"
        self.query_one(_SCREEN_FOCUS[name]).focus()
        if name == "transfers":
            self.call_after_refresh(self.update_detail)  # it had no width while hidden

    def action_show_screen(self, name: str) -> None:
        if self.query(f"#tab-{name}"):
            self.query_one("#tabs", Tabs).active = f"tab-{name}"

    def check_action(self, action: str, parameters: tuple[object, ...]) -> bool | None:
        if action == "select_transfer":
            return self._screen_name() == "transfers"  # elsewhere the arrows move in a list
        return True

    @on(Button.Pressed, "#more")
    def more_pressed(self, event: Button.Pressed) -> None:
        event.stop()
        self.push_screen(
            MenuDialog(
                [
                    ("reset", "Reset counters"),
                    ("clear", "Clear received…"),
                    ("keys", "Keys"),
                    ("quit", "Quit"),
                ]
            ),
            self._menu_picked,
        )

    def _menu_picked(self, name: str | None) -> None:
        if name == "reset":
            self.action_reset_counters()
        elif name == "clear":
            self.action_clear_received()
        elif name == "keys":
            self.push_screen(ConfirmDialog("Keys", [_KEYS_HELP], cancel="Close"))
        elif name == "quit":
            self.exit(0)

    def on_unmount(self) -> None:
        self.close_ipc()

    def _open_ipc(self) -> None:
        self.ipc_sock, self._ipc_identity, self.ipc_problem = _open_monitor_ipc_socket(
            self.monitor_ipc_socket
        )
        self._ipc_retry_s = time.monotonic() + _IPC_RETRY_INTERVAL_S

    def close_ipc(self) -> None:
        if self.ipc_sock is not None:
            if self.monitor_ipc_socket is not None and self._ipc_identity is not None:
                try:
                    _remove_socket(self.monitor_ipc_socket, self._ipc_identity)
                except OSError:
                    pass
            self.ipc_sock.close()
            self.ipc_sock = None
            self._ipc_identity = None

    def refresh_transfers(self) -> None:
        if not self.is_running:
            return
        now = time.monotonic()
        selected_id = (
            self.snapshots[self.selected_index].transfer_id_hex if self.snapshots else None
        )
        if self.ipc_sock is None and self.ipc_problem is not None and now >= self._ipc_retry_s:
            self._open_ipc()  # e.g. the other monitor has closed since
        events = _drain_monitor_ipc_events(self.ipc_sock)
        for event in events:
            if event.get("type") == "beacon_tx":
                self.link_beacon_tx_s = max(
                    self.link_beacon_tx_s, _safe_float(event.get("ts_s", 0.0))
                )
            elif event.get("type") == "beacon_rx":
                self.link_beacon_rx_s = max(
                    self.link_beacon_rx_s, _safe_float(event.get("ts_s", 0.0))
                )
        if self.output_dir is None:
            if self.status_message is not None and now >= self.status_message_until_s:
                self.status_message = None
            self.update_dashboard()
            return
        acknowledged_at = clear_acknowledged_at(self.output_dir)
        if (
            not self._last_clear_ack_s
            and acknowledged_at
            and clear_acknowledgment_signature(self.output_dir) == self._initial_clear_ack_signature
        ):
            # A legacy acknowledgment has no boot identity. If it was already
            # present at startup, a later clock change cannot make it a new clear.
            acknowledged_at = 0.0
        if acknowledged_at > self._last_clear_ack_s:
            self._reset_transfer_metrics(preserve_pending_clear_events=True)
            self._last_clear_ack_s = acknowledged_at
        if clear_request_path(self.output_dir).exists() or (
            self._clear_requested_s and acknowledged_at < self._clear_requested_s
        ):
            # Active progress is recoverable from the committed journal, but a
            # transfer can finish after physical clear while its ack retries.
            # Keep its terminal total until the final generation's cutoff is known.
            self._pending_clear_terminal_events.extend(
                event for event in events if event.get("type") == "transfer_terminal"
            )
            if self.status_message is not None and now >= self.status_message_until_s:
                self.status_message = None
            self.update_dashboard()
            return
        self._clear_requested_s = 0.0
        events = [*self._pending_clear_terminal_events, *events]
        self._pending_clear_terminal_events.clear()
        previous_by_id = {snapshot.transfer_id_hex: snapshot for snapshot in self.snapshots}
        self.snapshots = _read_transfer_snapshots(self.output_dir)
        if self._last_clear_ack_s:
            events = [
                event
                for event in events
                if _safe_float(event.get("ts_s", 0.0)) > self._last_clear_ack_s
            ]
        # The last DATA update is throttled, and finalizing transfers leave the
        # active journal before hashing finishes. Preserve terminal totals even
        # if this transfer has already retired (or completed between refreshes).
        for event in events:
            if event.get("type") == "transfer_terminal" and event.get("state") == "COMPLETE":
                self.last_completed_scan_s = 0
            finished = _finished_transfer_from_event(event)
            if finished is not None:
                _record_finished_transfer(self.finished, finished)
            transfer_id = str(event.get("transfer_id_hex", ""))
            if (
                event.get("type") != "transfer_terminal"
                or not transfer_id
                or "backfill_chunks" not in event
            ):
                continue
            raw = max(0, _safe_int(event["backfill_chunks"]))
            if transfer_id in self.retired_backfill_by_id:
                previous = self.retired_backfill_by_id[transfer_id]
                self.cumulative_repairs += max(0, raw - previous)
                self.retired_backfill_by_id[transfer_id] = max(raw, previous)
            else:
                self.last_backfill_by_id[transfer_id] = max(
                    raw, self.last_backfill_by_id.get(transfer_id, 0)
                )
        self.snapshots = _merge_monitor_ipc_events(
            self.snapshots,
            events,
        )
        activity_bytes: dict[str, int] = {}
        scan_interval_s = (
            _COMPLETED_SCAN_ACTIVE_INTERVAL_S if self.snapshots else _COMPLETED_SCAN_IDLE_INTERVAL_S
        )
        if self.last_completed_scan_s <= 0 or now - self.last_completed_scan_s >= scan_interval_s:
            self.completed_count, self.completed_size = _count_completed_files(self.output_dir)
            self.last_completed_scan_s = now
        if self.snapshots:
            self.selected_index = max(0, min(self.selected_index, len(self.snapshots) - 1))
        else:
            self.selected_index = 0
        active_ids = {snapshot.transfer_id_hex for snapshot in self.snapshots}
        for snapshot in self.snapshots:
            old = previous_by_id.get(snapshot.transfer_id_hex)
            if old is not None and old.last_arrival_s > snapshot.last_arrival_s:
                snapshot.arrival_cursor_chunk = old.arrival_cursor_chunk
                snapshot.last_arrival_s = old.last_arrival_s
            if snapshot.transfer_id_hex in self.retired_backfill_by_id:
                # A journal read can temporarily fail; don't count an active
                # transfer's previously retired backfills a second time.
                self.backfill_baseline_by_id[snapshot.transfer_id_hex] = max(
                    self.backfill_baseline_by_id.get(snapshot.transfer_id_hex, 0),
                    self.retired_backfill_by_id.pop(snapshot.transfer_id_hex),
                )
            sample = (
                now,
                snapshot.received_chunks * snapshot.chunk_size,
            )
            history = self.transfer_history.setdefault(snapshot.transfer_id_hex, deque())
            latest_bytes = history[-1][1] if history else None
            history.append(sample)
            if latest_bytes is not None:
                delta = sample[1] - latest_bytes
                if delta > 0:
                    activity_bytes[snapshot.transfer_id_hex] = delta
            cutoff = now - _RATE_WINDOW_S
            while len(history) > 2 and history[0][0] < cutoff:
                history.popleft()
            if len(history) >= 2:
                oldest_time_s, oldest_bytes = history[0]
                newest_time_s, newest_bytes = history[-1]
                delta_s = newest_time_s - oldest_time_s
                delta_bytes = newest_bytes - oldest_bytes
                self.throughput_bps[snapshot.transfer_id_hex] = 0.0
                if delta_s > 0 and delta_bytes > 0:
                    self.throughput_bps[snapshot.transfer_id_hex] = (delta_bytes * 8) / delta_s
        stale_ids = (self.transfer_history.keys() | self.last_backfill_by_id.keys()) - active_ids
        for stale_id in stale_ids:
            self.transfer_history.pop(stale_id, None)
            self.throughput_bps.pop(stale_id, None)
            raw = self.last_backfill_by_id.pop(stale_id, 0)
            baseline = self.backfill_baseline_by_id.pop(stale_id, 0)
            self.cumulative_repairs += max(0, raw - baseline)
            self.retired_backfill_by_id[stale_id] = raw
            if len(self.retired_backfill_by_id) > _RETIRED_BACKFILL_CACHE_SIZE:
                self.retired_backfill_by_id.pop(next(iter(self.retired_backfill_by_id)))
        for snapshot in self.snapshots:
            self.last_backfill_by_id[snapshot.transfer_id_hex] = snapshot.backfill_chunks
        new_active_ids = active_ids - self.previous_active_ids
        if new_active_ids:
            index = _autoselect_new_transfer_index(
                self.snapshots,
                selected_index=self.selected_index,
                new_transfer_ids=new_active_ids,
                activity_bytes=activity_bytes,
                throughput_bps=self.throughput_bps,
            )
            selected_id = self.snapshots[index].transfer_id_hex
        fallback_id = (
            self.snapshots[self.selected_index].transfer_id_hex if self.snapshots else None
        )
        self.previous_active_ids = active_ids
        candidate_mode = _estimate_overall_mode(self.snapshots)
        (
            self.displayed_mode,
            self.displayed_mode_since_s,
            self.last_feedback_seen_s,
        ) = _stabilize_overall_mode(
            displayed_mode=self.displayed_mode,
            candidate_mode=candidate_mode,
            now_s=now,
            displayed_since_s=self.displayed_mode_since_s,
            last_feedback_seen_s=self.last_feedback_seen_s,
        )

        self._update_completed_replays(events, now)
        selected_id = self._follow_resumed_arrivals(selected_id or fallback_id, now)
        indices = {snapshot.transfer_id_hex: index for index, snapshot in enumerate(self.snapshots)}
        self.selected_index = indices.get(selected_id or "", indices.get(fallback_id or "", 0))
        if self.status_message is not None and now >= self.status_message_until_s:
            self.status_message = None
        self.update_dashboard()

    def _follow_resumed_arrivals(self, selected_id: str | None, now: float) -> str | None:
        """Move the selection to a file whose DATA resumed while the shown one is idle.

        A repeat pass reuses its transfer ID, so no new row announces it. The
        selection stays put while its own cursor is moving, and for a short
        hold after the operator picks a row.
        """
        arriving: list[TransferSnapshot] = []
        for snapshot in self.snapshots:
            if snapshot.last_arrival_s <= 0:
                continue
            previous = self._last_arrival_by_id.get(snapshot.transfer_id_hex)
            if previous is not None and snapshot.last_arrival_s <= previous:
                continue
            self._arrival_seen_s[snapshot.transfer_id_hex] = now
            # A row seen for the first time is new work, which has its own
            # selection rule; only a replayed verified file arrives as a repeat.
            if previous is not None or snapshot.completed_replay:
                arriving.append(snapshot)
        self._last_arrival_by_id = {s.transfer_id_hex: s.last_arrival_s for s in self.snapshots}
        self._arrival_seen_s = {
            tid: seen
            for tid, seen in self._arrival_seen_s.items()
            if tid in self._last_arrival_by_id
        }
        if not arriving or now < self._manual_selection_until_s:
            return selected_id
        shown_seen_s = self._arrival_seen_s.get(selected_id or "", float("-inf"))
        if now - shown_seen_s <= _REPLAY_CURSOR_IDLE_S:
            return selected_id
        return max(arriving, key=lambda snapshot: snapshot.last_arrival_s).transfer_id_hex

    def _update_completed_replays(self, events: list[dict[str, object]], now: float) -> None:
        for event in events:
            if event.get("type") != "completed_arrival":
                continue
            transfer_id = str(event.get("transfer_id_hex", ""))
            total = _safe_int(event.get("total_chunks", 0))
            cursor = _safe_int(event.get("arrival_cursor_chunk", -1))
            arrival_s = _safe_float(event.get("ts_s", 0.0))
            if transfer_id and 0 <= cursor < total and arrival_s > 0:
                self._completed_replays[transfer_id] = TransferSnapshot(
                    transfer_id_hex=transfer_id,
                    file_name=str(event.get("file_name", "")),
                    file_size=_safe_int(event.get("file_size", 0)),
                    total_chunks=total,
                    chunk_size=_safe_int(event.get("chunk_size", 0)),
                    received_chunks=total,
                    range_count=1,
                    received_ranges=[(0, total)],
                    stream_cursor_chunk=total - 1,
                    arrival_cursor_chunk=cursor,
                    last_arrival_s=arrival_s,
                    completed_replay=True,
                )
        self._completed_replays = {
            tid: snapshot
            for tid, snapshot in self._completed_replays.items()
            if now - snapshot.last_arrival_s <= _REPLAY_CURSOR_IDLE_S
        }
        if self._completed_replays:
            active = {snapshot.transfer_id_hex for snapshot in self.snapshots}
            self.snapshots.extend(
                snapshot for tid, snapshot in self._completed_replays.items() if tid not in active
            )
            self.snapshots.sort(key=lambda snapshot: (snapshot.file_name, snapshot.transfer_id_hex))

    def action_select_transfer(self, delta: int) -> None:
        self._manual_selection_until_s = time.monotonic() + _MANUAL_SELECTION_HOLD_S
        self.selected_index = max(0, min(self.selected_index + delta, len(self.snapshots) - 1))
        self.update_dashboard()

    def on_data_table_row_highlighted(self, event: DataTable.RowHighlighted) -> None:
        if isinstance(event.data_table, FileTable):
            self._update_peer_target()
            return
        # Resolve the stable row key, since queued events can outlive a refresh.
        for index, snapshot in enumerate(self.snapshots):
            if snapshot.transfer_id_hex == event.row_key.value:
                if index != self.selected_index:
                    self._manual_selection_until_s = time.monotonic() + _MANUAL_SELECTION_HOLD_S
                    self.selected_index = index
                    self.update_dashboard()
                break

    def action_reset_counters(self) -> None:
        self.cumulative_repairs = 0
        self.backfill_baseline_by_id = {
            s.transfer_id_hex: s.backfill_chunks for s in self.snapshots if not s.completed_replay
        }
        self.last_backfill_by_id = dict(self.backfill_baseline_by_id)
        self.status_message = ("Counters reset", "cyan")
        self.status_message_until_s = time.monotonic() + _STATUS_MESSAGE_TTL_S
        self.update_dashboard()

    # A running node, through its control socket. Calls run on worker threads
    # so a slow link never freezes the screen.

    def _call(self, request: dict[str, object], timeout: float = 30.0) -> dict[str, Any]:
        from .node_control import call

        assert self.control_socket is not None
        return call(self.control_socket, dict(request), timeout=timeout)

    def poll_node(self) -> None:
        self._poll_number += 1
        number = self._poll_number
        self.run_worker(
            lambda: self._fetch_node(number), thread=True, exclusive=True, group="node-poll"
        )

    def _fetch_node(self, number: int) -> None:
        try:
            reply = self._call({"op": "status", "with_listing": True}, timeout=5)
            files = reply.get("files")
            if files is None:  # A local daemon predating the combined snapshot.
                files = self._call({"op": "ls", "cached": True}, timeout=5)["files"]
        except _node_errors() as exc:
            self.call_from_thread(self._show_node, None, [], str(exc), number)
            return
        self.call_from_thread(self._show_node, reply["status"], files, None, number)

    def _show_node(
        self,
        status: dict[str, object] | None,
        files: list[dict[str, object]],
        error: str | None,
        number: int | None = None,
    ) -> None:
        if number is not None:
            if number < self._last_applied_poll:
                return
            self._last_applied_poll = number
        context = status.get("peer_context") if status else None
        if context != self._listing_context:
            self.peer_selected.clear()
        self._listing_context = context if isinstance(context, str) else None
        self.node_status = status
        self.node_error = error
        inbox = self._inbox_dir()
        if status is not None and self.follow_node_inbox:
            if inbox != self.output_dir:
                self.output_dir = inbox
                self._reset_transfer_metrics()
                self._clear_requested_s = 0.0
                self._last_clear_ack_s = clear_acknowledged_at(inbox) if inbox else 0.0
                self._initial_clear_ack_signature = (
                    clear_acknowledgment_signature(inbox) if inbox else None
                )
                self.link_beacon_rx_s = self.link_beacon_tx_s = 0.0
                self._outgoing_sample = None
            if self.follow_node_ipc:
                configured = status.get("monitor_ipc_socket")
                ipc = None
                if inbox is not None:
                    ipc = (
                        Path(configured)
                        if isinstance(configured, str) and configured
                        else inbox / ".ssync-monitor.sock"
                    )
                if ipc != self.monitor_ipc_socket:
                    self.close_ipc()
                    self.monitor_ipc_socket = ipc
                    self._open_ipc()
        self._status_at_s = time.monotonic()
        self._update_outgoing_rate(status)
        self.update_link()
        if error is None:
            self._show_listing(files)

    def _show_listing(self, files: list[dict[str, object]]) -> None:
        # Deduplicate remote-supplied paths so malformed listings cannot raise DuplicateKey.
        deduped: list[dict[str, object]] = []
        seen_paths: set[str] = set()
        for entry in files:
            path = str(entry.get("path", ""))
            if path in seen_paths:
                continue
            seen_paths.add(path)
            deduped.append(entry)
        files = deduped
        table = self.query_one("#peer-files", FileTable)
        table.peer_context = self._listing_context
        age = self.node_status.get("peer_listing_age_s") if self.node_status else None
        table.border_subtitle = (
            f"{len(files)} files · listed {_format_age(age)}"
            if isinstance(age, (int, float))
            else "no listing yet"
        )
        paths = [str(entry.get("path", "")) for entry in files]
        if paths != [str(entry.get("path", "")) for entry in self.peer_files]:
            row = table.cursor_row
            if 0 <= row < len(self.peer_files):
                selected = str(self.peer_files[row].get("path", ""))
                if selected in paths:
                    row = paths.index(selected)
            table.clear()
            for path in paths:
                table.add_row(Text(), Text(), Text(), Text(), key=path)
            if paths:
                table.move_cursor(row=min(max(row, 0), len(paths) - 1))
            self.peer_selected &= set(paths)
            self._peer_drawn = []
        self.peer_files = files
        self._draw_peer_rows()

    def _inbox_dir(self) -> Path | None:
        inbox = self.node_status.get("inbox_dir") if self.node_status else None
        return Path(inbox) if isinstance(inbox, str) and inbox else None

    def _draw_peer_rows(self) -> None:
        table = self.query_one("#peer-files", FileTable)
        inbox = self._inbox_dir()
        if len(self.peer_files) > _LOCAL_COPY_CHECK_LIMIT:
            inbox = None
        drawn: list[tuple[str, int, bool, bool]] = []
        for entry in self.peer_files:
            path = str(entry.get("path", ""))
            size = max(0, _safe_int(entry.get("size", 0)))
            here = inbox is not None and _has_copy(inbox, path, size)
            drawn.append((path, size, path in self.peer_selected, here))
        before = {row[0]: row for row in self._peer_drawn}
        for row in drawn:
            path, size, ticked, here = row
            if before.get(path) == row:
                continue
            box = Text("☑", style="bold green") if ticked else Text("☐", style="grey50")
            table.update_cell(path, "Box", box)
            table.update_cell(path, "File", Text(path, style="bold" if ticked else ""))
            table.update_cell(path, "Size", Text(_format_bytes(size)))
            table.update_cell(path, "Here", Text("in inbox" if here else "", style="green"))
        self._peer_drawn = drawn
        self._update_peer_target()

    def _peer_targets(self) -> list[dict[str, object]]:
        """What a file action acts on: the ticked files, or with none ticked
        the one under the cursor."""
        ticked = [
            entry for entry in self.peer_files if str(entry.get("path", "")) in self.peer_selected
        ]
        if ticked or not self.peer_files:
            return ticked
        row = self.query_one("#peer-files", FileTable).cursor_row
        return [self.peer_files[row]] if 0 <= row < len(self.peer_files) else []

    def _update_peer_target(self) -> None:
        for label in self.query("#peer-target").results(Static):
            self._show(label, Text(_selection_label(self._peer_targets()) + ":"))

    def _show(self, widget: Static, text: Text) -> None:
        """Update a line only when it changed, since each update lays out again."""
        key = widget.id or ""
        if self._shown.get(key) != text:
            self._shown[key] = text
            widget.update(text)

    @on(FileTable.Picked, "#peer-files")
    def peer_picked(self, event: FileTable.Picked) -> None:
        if event.peer_context != self._listing_context:
            return
        entries = {str(entry.get("path", "")): entry for entry in self.peer_files}
        if event.path is None or event.path not in entries:
            return
        if event.range_paths is not None:
            self.peer_selected.update(entries.keys() & event.range_paths)
        elif event.box:
            self.peer_selected ^= {event.path}
        else:
            self.peer_selected.clear()
        self._draw_peer_rows()
        if event.twice and not event.box and event.range_paths is None:
            self._peer_request("get", [entries[event.path]])

    @on(Button.Pressed, "#screen-files .actions Button")
    def peer_button_pressed(self, event: Button.Pressed) -> None:
        event.stop()
        name = (event.button.id or "").removeprefix("peer-")
        if name == "refresh":
            self._refresh_listing()
            return
        entries = self._peer_targets()
        if not entries:
            self._message("Choose a file first", "yellow")
            return
        what = _selection_label(entries)
        names = _names_for_dialog(entries)
        if name == "get":
            self._peer_request("get", entries)
        elif name == "get-now":
            self._peer_request("get", entries, now=True)
        elif name == "take":
            context = self._listing_context
            self.push_screen(
                ConfirmDialog(
                    f"Take {what}?",
                    [*names, "", "The peer removes each file once it has arrived here."],
                    confirm="Take",
                ),
                lambda yes: (
                    self._peer_request("take", entries, confirmed_context=context) if yes else None
                ),
            )
        elif name == "limit":
            self.push_screen(
                RateDialog(
                    f"Get {what} no faster than",
                    "The peer holds back to this rate. Several files share it.",
                ),
                lambda rate: self._peer_request("get", entries, rate_bps=rate) if rate else None,
            )
        elif name == "delete":
            context = self._listing_context
            self.push_screen(
                ConfirmDialog(
                    f"Delete {what} on the peer?",
                    [*names, "", "This can’t be undone."],
                    confirm="Delete",
                    cancel="Keep",
                ),
                lambda yes: (
                    self._peer_request("rm", entries, confirmed_context=context) if yes else None
                ),
            )

    def _peer_request(
        self,
        op: str,
        entries: list[dict[str, object]],
        *,
        now: bool = False,
        rate_bps: int = 0,
        confirmed_context: str | None = None,
    ) -> None:
        """Ask the node to get, take or delete (``rm``) each of ``entries``."""
        paths = [str(entry.get("path", "")) for entry in entries]
        what = paths[0] if len(paths) == 1 else f"{len(paths)} files"
        extra: dict[str, object] = {}
        if op in {"take", "rm"}:
            if confirmed_context is None:
                self._message(
                    "This action needs a running node that supports peer confirmation.", "bold red"
                )
                return
            if confirmed_context != self._listing_context:
                self._message("The selected peer changed. Choose the files again.", "bold red")
                return
            extra["expected_peer_context"] = confirmed_context
        if op != "rm":
            extra["now"] = now
        if rate_bps:
            # One label, so the files share the limit instead of each having it.
            extra |= {"max_rate_bps": rate_bps, "rate_group": os.urandom(8).hex()}
        self.peer_selected.difference_update(paths)
        self._draw_peer_rows()
        self.run_worker(lambda: self._send_peer_requests(op, paths, extra, what), thread=True)

    def _send_peer_requests(
        self, op: str, paths: list[str], extra: dict[str, object], what: str
    ) -> None:
        from .node_control import ControlError

        failed: list[tuple[str, str]] = []
        asked = 0
        for path in paths:
            try:
                command = f"confirmed_{op}" if op in {"take", "rm"} else op
                self._call({"op": command, "path": path, **extra})
            except _node_errors() as exc:
                failed.append((path, str(exc)))
                if not isinstance(exc, ControlError) or exc.result not in {
                    "not_found",
                    "not_permitted",
                    "too_large",
                    "bad_request",
                    "busy",
                }:
                    break  # The node or link failed. The remaining requests need it too.
            else:
                asked += 1
        files: list[dict[str, object]] | None = None
        if op == "rm" and asked:
            try:
                files = self._call(
                    {"op": "ls", "path": "", "recursive": True, **extra}, timeout=40
                )["files"]
            except _node_errors():
                pass
        verb = {"get": "Get", "take": "Take", "rm": "Delete"}[op]
        if not asked:
            text, style = f"{verb} failed: {failed[0][1]}", "bold red"
        else:
            if op == "rm":
                text = f"Deleted {what} on the peer"
            elif op == "take":
                text = f"Taking {what} from the peer"
            else:
                text = f"Asked the peer for {what}"
                if extra.get("now"):
                    text += ", ahead of everything else"
                if extra.get("max_rate_bps"):
                    text += f", at up to {_format_bps(_safe_int(extra['max_rate_bps']))}"
            style = "bold green"
            if failed:
                text = f"{verb}: {asked} of {len(paths)} files; {failed[0][0]}: {failed[0][1]}"
                style = "bold yellow"
        self.call_from_thread(
            self._peer_requests_done, text, style, files, extra.get("expected_peer_context")
        )

    def _peer_requests_done(
        self, text: str, style: str, files: list[dict[str, object]] | None, context: object = None
    ) -> None:
        if files is not None and context == self._listing_context:
            self._show_listing(files)
        else:
            self._draw_peer_rows()
        self._message(text, style)

    def _refresh_listing(self) -> None:
        context = self._listing_context
        self._message("Asking the peer for its file list…", "cyan")

        def work() -> None:
            try:
                request: dict[str, object] = {"op": "ls", "path": "", "recursive": True}
                if context is not None:
                    request["expected_peer_context"] = context
                files = self._call(request, timeout=40)["files"]
            except _node_errors() as exc:
                self.call_from_thread(self._message, f"List not refreshed: {exc}", "bold red")
                return
            self.call_from_thread(self._listing_refreshed, files, context)

        self.run_worker(work, thread=True)

    def _listing_refreshed(self, files: list[dict[str, object]], context: str | None) -> None:
        if context != self._listing_context:
            return
        if self.node_status is not None:
            self.node_status["peer_listing_age_s"] = 0.0
        self._show_listing(files)
        self._message(f"The peer has {len(files)} files", "bold green")

    def _update_outgoing_rate(self, status: dict[str, object] | None) -> None:
        sending = status.get("sending") if status is not None else None
        totals: dict[str, int] = {}
        for item in sending if isinstance(sending, list) else []:
            if not isinstance(item, dict) or "sent_data_bytes" not in item:
                sending = None  # a node from before it reported byte counters
                break
            key = str(item.get("transfer_id") or item.get("path", ""))
            totals[key] = max(0, _safe_int(item["sent_data_bytes"]))
        if not isinstance(sending, list):
            self._outgoing_sample = None
            self.outgoing_bps = None
            return
        if status is not None and isinstance(status.get("sent_data_bytes"), int):
            totals = {"total": _safe_int(status["sent_data_bytes"])}
        sample = (time.monotonic(), totals)
        self.outgoing_bps = _outgoing_rate_bps(self._outgoing_sample, sample)
        self._outgoing_sample = sample

    # Passes.

    @on(Button.Pressed, "#pass-toggle")
    def pass_toggle_pressed(self, event: Button.Pressed) -> None:
        event.stop()
        if self.node_status is not None and _pass_state(self.node_status)[2]:
            self._pass("stop")
        else:
            self._pass("start", _DEFAULT_PASS_S)

    @on(Button.Pressed, "#pass-buttons Button")
    def pass_button_pressed(self, event: Button.Pressed) -> None:
        event.stop()
        name = (event.button.id or "").removeprefix("pass-")
        if name == "stop":
            self._pass("stop")
        elif name == "open":
            self._pass("start")
        else:
            self._pass("start", float(name))

    def _pass(self, action: str, seconds: float | None = None) -> None:
        request: dict[str, object] = {"op": "pass", "action": action}
        if seconds is not None:
            request["seconds"] = seconds
        if action == "stop":
            done = "Pass stopped. A file half sent carries on at the next pass"
        elif seconds is None:
            done = "Pass open until stopped"
        else:
            done = f"Pass open for {_format_countdown(seconds)}"

        def work() -> None:
            try:
                status = self._call(request)["status"]
            except _node_errors() as exc:
                self.call_from_thread(self._message, f"Pass not changed: {exc}", "bold red")
                return
            self.call_from_thread(self._pass_changed, status, done)

        self.run_worker(work, thread=True)

    def _pass_changed(self, status: dict[str, object], done: str) -> None:
        if "peer_context" not in status and self.node_status and "peer_context" in self.node_status:
            status = {**status, "peer_context": self.node_status["peer_context"]}
        self.node_status = status
        self.node_error = None
        self._status_at_s = time.monotonic()
        self._message(done, "bold green")

    def update_link(self) -> None:
        """The line that is always on screen, and the Link screen."""
        bars = list(self.query("#linkbar").results(Static))
        if not bars:
            return  # a dashboard built on this one, with its own summary
        status = self.node_status
        line = Text()
        pass_open = False
        if self.control_socket is None:
            line.append(f"no node attached · watching {self.output_dir}", style="grey62")
        elif status is None:
            if self.node_error is None:
                line.append("asking the node…", style="grey62")
            else:
                line.append(f"node unreachable: {self.node_error}", style="bold red")
        else:
            link = str(status.get("link", ""))
            line.append("● ", style=_LINK_STYLES.get(link, "grey50"))
            line.append(_LINK_WORDS.get(link, link))
            line.append(f" · peer {status.get('peer') or 'not set'} · ", style="grey62")
            words, style, pass_open = _pass_state(
                status, elapsed_s=time.monotonic() - self._status_at_s
            )
            line.append(words, style=style)
        rates = self._rate_summary()
        cap = status.get("max_data_rate_bps") if status is not None else None
        if isinstance(cap, int):
            rates.append(f" · cap {_format_bps(cap) if cap else 'none'}", style="grey62")
        # On a narrow terminal the rates take a second row, whole.
        width = bars[0].size.width
        fits = not width or len(line.plain) + 3 + len(rates.plain) <= width
        line.append("   " if fits else "\n")
        line.append(rates)
        self._show(bars[0], line)
        for toggle in self.query("#pass-toggle").results(Button):
            toggle.disabled = status is None
            label = "Stop pass" if pass_open else "Start pass"
            if str(toggle.label) != label:
                toggle.label = label
        if not self.query("#pass-state"):
            return
        if status is None:
            self._show(self.query_one("#pass-state", Static), Text("Pass state unavailable"))
            self._show(
                self.query_one("#link-info", Static), Text(self.node_error or "Waiting for node")
            )
            return
        words, style, _open = _pass_state(status, elapsed_s=time.monotonic() - self._status_at_s)
        state = Text(words[0].upper() + words[1:], style=style)
        state.append(
            "\nThe node transmits unasked only while a pass is open."
            " It always answers a peer that calls.",
            style="grey62",
        )
        self._show(self.query_one("#pass-state", Static), state)
        self._show(self.query_one("#link-info", Static), _node_details(status))

    def _node_action(self, request: dict[str, object], done: str) -> None:
        try:
            self._call(request)
        except _node_errors() as exc:
            self.call_from_thread(self._message, f"{done.split(' ')[0]} failed: {exc}", "bold red")
        else:
            self.call_from_thread(self._message, done, "bold green")

    def _message(self, text: str, style: str) -> None:
        self.status_message = (text, style)
        self.status_message_until_s = time.monotonic() + _STATUS_MESSAGE_TTL_S
        self.update_dashboard()

    def action_get_now(self) -> None:
        if self.control_socket is None:
            self._message("Get needs a running node (ssyncd)", "yellow")
            return
        entries = self._peer_targets()
        if not entries:
            self._message("No peer file chosen", "yellow")
            return
        self._peer_request("get", entries, now=True)

    @on(Button.Pressed, "#cancel-incoming")
    def cancel_pressed(self, event: Button.Pressed) -> None:
        event.stop()
        self.action_cancel_incoming()

    def action_cancel_incoming(self) -> None:
        if self.control_socket is None:
            self._message("Cancel needs a running node (ssyncd)", "yellow")
            return
        if not self.snapshots:
            self._message("No incoming file to cancel", "yellow")
            return
        path = self.snapshots[self.selected_index].file_name
        request: dict[str, object] = {"op": "cancel", "path": path}
        self.run_worker(
            lambda: self._node_action(request, f"Cancelled {path} on the peer"), thread=True
        )

    def action_clear_received(self) -> None:
        target = self.output_dir
        if target is None:
            self._message("This node has no inbox to clear", "yellow")
            return
        self.push_screen(
            ConfirmDialog(
                f"Clear everything received in {self.output_dir}?",
                [
                    "Every file that has arrived, and every file still arriving, is removed.",
                    "This can’t be undone.",
                ],
                confirm="Clear",
                cancel="Keep",
            ),
            lambda yes: self.clear_received(target) if yes else None,
        )

    def clear_received(self, target: Path | None = None) -> None:
        """Ask the running receiver to empty the received directory."""
        now = time.monotonic()
        try:
            if self.output_dir is None:
                raise ValueError("this node has no inbox to clear")
            if target is not None and target != self.output_dir:
                raise ValueError("the selected inbox changed; confirm the new directory")
            if self.follow_node_inbox:
                self._call({"op": "clear_inbox", "expected": str(self.output_dir)}, timeout=3)
            else:
                write_clear_request(self.output_dir)
        except _node_errors() as exc:
            self.status_message = (f"Clear failed: {exc}", "bold red")
        else:
            self._clear_requested_s = now
            self._reset_transfer_metrics()
            self.status_message = (
                "Clear requested; the running receiver will process it",
                "bold green",
            )
        self.status_message_until_s = now + _STATUS_MESSAGE_TTL_S
        self.update_dashboard()

    def _reset_transfer_metrics(self, *, preserve_pending_clear_events: bool = False) -> None:
        self.transfer_history.clear()
        self.throughput_bps.clear()
        self.finished.clear()
        self.snapshots = []
        self._completed_replays.clear()
        self.previous_active_ids.clear()
        self._last_arrival_by_id.clear()
        self._arrival_seen_s.clear()
        self._manual_selection_until_s = 0.0
        self.last_backfill_by_id.clear()
        self.backfill_baseline_by_id.clear()
        self.retired_backfill_by_id.clear()
        if not preserve_pending_clear_events:
            self._pending_clear_terminal_events.clear()
        self.cumulative_repairs = 0
        self.completed_count = 0
        self.completed_size = 0
        self.last_completed_scan_s = 0.0
        self.selected_index = 0

    @property
    def active_count(self) -> int:
        return sum(not snapshot.completed_replay for snapshot in self.snapshots)

    @property
    def incoming_bps(self) -> float:
        """New file data arriving now, over every active transfer."""
        return sum(
            self.throughput_bps.get(snapshot.transfer_id_hex, 0.0)
            for snapshot in self.snapshots
            if not snapshot.completed_replay
        )

    def _rate_summary(self) -> Text:
        incoming = self.incoming_bps
        text = Text("in ", style="grey62")
        text.append(_format_bps(incoming), style="bold cyan" if incoming > 0 else "grey50")
        if self.outgoing_bps is not None:
            text.append(" · out ", style="grey62")
            text.append(
                _format_bps(self.outgoing_bps),
                style="bold green" if self.outgoing_bps > 0 else "grey50",
            )
        return text

    def update_dashboard(self) -> None:
        summary = Text()
        summary.append("active=", style="bold")
        summary.append(str(self.active_count), style="cyan")
        summary.append("  completed_files=", style="bold")
        summary.append(str(self.completed_count), style="cyan")
        summary.append("  completed_bytes=", style="bold")
        summary.append(_format_bytes(self.completed_size), style="cyan")
        _baselines = self.backfill_baseline_by_id or {}
        active_backfill = sum(
            max(0, s.backfill_chunks - _baselines.get(s.transfer_id_hex, 0)) for s in self.snapshots
        )
        total_backfill = self.cumulative_repairs + active_backfill
        if total_backfill > 0 or self.cumulative_repairs > 0:
            summary.append("  backfills(session)=", style="bold")
            summary.append(str(total_backfill), style="red")
            if self.cumulative_repairs > 0 and active_backfill > 0:
                summary.append(
                    f" (file={active_backfill} prev={self.cumulative_repairs})", style="grey70"
                )
        summary.append("  mode=", style="bold")
        summary.append(self.displayed_mode[0], style=self.displayed_mode[1])
        now_s = time.monotonic()
        beacon_rx_active = any(
            heard > 0 and (now_s - heard) <= _BEACON_FLASH_WINDOW_S
            for heard in (self.link_beacon_rx_s, *(s.last_beacon_rx_s for s in self.snapshots))
        )
        beacon_tx_active = any(
            sent > 0 and (now_s - sent) <= _BEACON_FLASH_WINDOW_S
            for sent in (self.link_beacon_tx_s, *(s.last_beacon_tx_s for s in self.snapshots))
        )
        beacon_summary = Text("beacons: ", style="grey62")
        beacon_summary.append("S->R ", style="grey62")
        beacon_summary.append("●", style="bold green" if beacon_rx_active else "grey35")
        beacon_summary.append("   ", style="grey62")
        beacon_summary.append("R->S ", style="grey62")
        beacon_summary.append("●", style="bold cyan" if beacon_tx_active else "grey35")

        inbox_line = (
            f"received into {self.output_dir}" if self.output_dir else "No inbox configured"
        )
        header = Text(inbox_line + "\n", style="grey70")
        header.append(summary)
        header.append("\n")
        header.append(beacon_summary)
        if self.ipc_problem is not None:
            header.append(
                f"\nlive updates off: {self.ipc_problem}. Progress comes from the "
                "journal only: no beacon lights, no finished list.",
                style="bold yellow",
            )
        if self.snapshots:
            selected = self.snapshots[self.selected_index]
            if selected.repair_window_chunks:
                header.append("\n" + _repair_window_label(selected), style="grey70")
        self.query_one("#summary", Static).update(header)
        self.update_link()
        message, style = self.status_message or ("", "")
        self.query_one("#status", Static).update(Text(message, style=style))
        for label in self.query("#transfer-target").results(Static):
            chosen = self.snapshots[self.selected_index].file_name if self.snapshots else ""
            self._show(label, Text(f"{chosen}:" if chosen else "No incoming file"))
        for panel in self.query("#finished").results(Static):
            panel.update(_finished_transfers_text(self.finished, now_s=now_s))
            panel.border_subtitle = (
                f"{len(self.finished)} since monitor start" if self.finished else ""
            )

        table = self.query_one("#transfers", DataTable)
        ids = [snapshot.transfer_id_hex for snapshot in self.snapshots]
        existing_ids = [key.value for key in table.rows]
        # Keep rows in place for normal refreshes, preserving focus and scroll position.
        if ids != existing_ids:
            with table.prevent(DataTable.RowHighlighted):
                table.clear()
                for transfer_id in ids:
                    table.add_row(*([""] * 6), key=transfer_id)
        table.border_subtitle = f"{self.active_count} active"
        for index, snapshot in enumerate(self.snapshots):
            cells = [
                _format_transfer_file_name(
                    snapshot.file_name, highlighted=index == self.selected_index, now_s=now_s
                ),
                Text(snapshot.transfer_id_hex[:8]),
                Text("Verified repeat", style="green")
                if snapshot.completed_replay
                else _progress_bar(20, snapshot.progress_ratio),
                Text(
                    f"{snapshot.received_chunks}/{snapshot.total_chunks} "
                    f"({snapshot.progress_ratio * 100:5.1f}%)"
                ),
                Text(_format_bps(self.throughput_bps.get(snapshot.transfer_id_hex, 0.0))),
                Text(str(snapshot.range_count)),
            ]
            for column, value in zip(table.columns, cells, strict=True):
                table.update_cell(snapshot.transfer_id_hex, column, value)
        with table.prevent(DataTable.RowHighlighted):
            table.move_cursor(row=self.selected_index)
        self.update_detail()

    def on_resize(self) -> None:
        if self.query("#detail"):
            self.call_after_refresh(self.update_detail)

    def chunk_map_controls(self) -> Horizontal:
        return Horizontal(
            Button("◀ Earlier", id="chunks-prev", compact=True),
            Button("Later ▶", id="chunks-next", compact=True),
            Button(
                "Following",
                id="chunks-follow",
                variant="primary",
                compact=True,
                tooltip="Follow the arrival cursor, including chunks already received",
            ),
            id="chunk-map-controls",
        )

    @on(Button.Pressed, "#chunks-prev")
    @on(Button.Pressed, "#chunks-next")
    @on(Button.Pressed, "#chunks-follow")
    def chunk_map_button_pressed(self, event: Button.Pressed) -> None:
        event.stop()
        if event.button.id == "chunks-follow":
            if self.chunk_map_follow and self.chunk_map_page is not None:
                self.chunk_map_anchor = self.chunk_map_page.start
            self.chunk_map_follow = not self.chunk_map_follow
        elif self.chunk_map_page is not None and self.snapshots:
            delta = -1 if event.button.id == "chunks-prev" else 1
            self.chunk_map_anchor = max(
                0,
                min(
                    self.snapshots[self.selected_index].total_chunks - 1,
                    self.chunk_map_page.start + delta * self.chunk_map_page.capacity,
                ),
            )
            self.chunk_map_follow = False
        self.update_detail()

    def update_chunk_map_controls(self) -> None:
        page = self.chunk_map_page
        self.query_one("#chunks-prev", Button).disabled = page is None or page.number <= 1
        self.query_one("#chunks-next", Button).disabled = page is None or page.number >= page.count
        follow = self.query_one("#chunks-follow", Button)
        follow.disabled = page is None or page.count == 0
        follow.label = "Following" if self.chunk_map_follow else "Follow cursor"
        follow.variant = "primary" if self.chunk_map_follow else "default"

    def update_detail(self) -> None:
        detail = self.query_one("#detail", Static)
        if not self.snapshots:
            self.chunk_map_page = None
            self.chunk_map_transfer_id = None
            self.update_chunk_map_controls()
            detail.update(Text("No active transfer selected.", style="grey62"))
            return
        selected = self.snapshots[self.selected_index]
        if selected.transfer_id_hex != self.chunk_map_transfer_id:
            self.chunk_map_transfer_id = selected.transfer_id_hex
            self.chunk_map_anchor = 0
            self.chunk_map_follow = True
        width = max(1, detail.content_size.width or _DETAIL_MAP_WIDTH)
        chrome = self.DETAIL_CHROME_ROWS + (2 if self.ipc_problem is not None else 0)
        height = max(4, min(self.CHUNK_MAP_ROWS, self.size.height - chrome))
        cursor = (
            selected.arrival_cursor_chunk
            if selected.arrival_cursor_chunk >= 0
            else selected.stream_cursor_chunk
        )
        if self.chunk_map_follow:
            # IPC progress can precede the journal's exact positions. Don't
            # follow that newer counter onto a page with no recorded data yet.
            frontier = max((stop for _, stop in selected.received_ranges), default=0)
            anchor = min(cursor, max(0, frontier - 1))
        else:
            anchor = self.chunk_map_anchor
        page = chunk_page(selected.total_chunks, width, height, anchor)
        self.chunk_map_page = page
        self.update_chunk_map_controls()
        text = Text(selected.file_name or "<unknown>", style="bold")
        text.append(f"  id={selected.transfer_id_hex[:8]}  ", style="grey70")
        text.append(
            f"{selected.received_chunks}/{selected.total_chunks} chunks  "
            f"{selected.progress_ratio * 100:5.1f}%",
            style="cyan",
        )
        if selected.completed_replay:
            text.append(" · verified repeat", style="green")
        repairs = max(
            0,
            selected.backfill_chunks
            - self.backfill_baseline_by_id.get(selected.transfer_id_hex, 0),
        )
        if repairs:
            text.append(f"  backfills={repairs}", style="cyan")
        if selected.fec_recovered_chunks:
            text.append(f"  fec_recovered={selected.fec_recovered_chunks}", style="green")
        if page.count:
            text.append("\n")
            text.append(_position_meter(page.start, page.stop, selected.total_chunks))
            text.append(
                f" · {'following cursor' if self.chunk_map_follow else 'view held'}\n",
                style="grey70",
            )
        else:
            text.append("\n")
        if selected.received_chunks and not selected.received_ranges:
            text.append("Loading chunk positions from receiver…", style="grey62")
        else:
            text.append(
                render_chunk_bitmap(
                    total_chunks=selected.total_chunks,
                    received_ranges=selected.received_ranges,
                    last_arrival=cursor,
                    anchor=page.start,
                    width=width,
                    height=height,
                )
            )
        text.append(
            "\nOne pixel = one chunk. Read left to right, then down (indexes start at 0).\n",
            style="grey62",
        )
        text.append("▀ received  ", style="green")
        text.append("▀ missing  ", style="red")
        text.append("▀", style="grey23")
        text.append(" not reached yet  ", style="grey62")
        text.append("▀ last arrival", style="cyan")
        detail.update(text)


def run_monitor_tui(
    output_dir: Path,
    refresh_interval_s: float,
    monitor_ipc_socket: Path | None = None,
    control_socket: Path | None = None,
    *,
    follow_node_inbox: bool = False,
    follow_node_ipc: bool = False,
) -> int:
    app = MonitorApp(
        output_dir,
        refresh_interval_s,
        monitor_ipc_socket,
        control_socket,
        follow_node_inbox=follow_node_inbox,
        follow_node_ipc=follow_node_ipc,
    )
    try:
        return app.run() or 0
    finally:
        app.close_ipc()
