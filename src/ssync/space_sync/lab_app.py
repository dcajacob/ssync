"""Single-screen Textual control panel for the local link lab."""

from __future__ import annotations

import json
import os
import re
import shlex
import time
from pathlib import Path
from typing import Any

from rich.text import Text
from textual import on
from textual.app import ComposeResult
from textual.binding import Binding
from textual.containers import Grid, Horizontal, Vertical, VerticalScroll
from textual.widgets import Button, DataTable, Footer, Header, Input, Label, RichLog, Select, Static

from .fec import FEC_PRESET_LABELS, FEC_PRESETS, parse_fec_spec
from .lab import PROFILES, LabConfig, _profile_name, _request, _write_json, ground_request
from .lab_link import validate_change
from .lab_pacing import link_rate_bps
from .lab_payloads import PAYLOADS
from .monitor import _CHUNK_MAP_CSS, MonitorApp, _format_bps, _format_bytes, _repair_window_label

_UNITS = [
    ("bit/s", "bit"),
    ("kbit/s", "kbit"),
    ("Mbit/s", "mbit"),
    ("Gbit/s", "gbit"),
    ("Tbit/s", "tbit"),
]
_PROFILE_LABELS = {
    "clean": "Clean",
    "leo_nominal": "LEO nominal",
    "leo_stressed": "LEO stressed",
    "leo_harsh": "LEO harsh (feedback)",
    "open_loop_harsh": "Open-loop harsh",
    "custom": "Custom (edited)",
}
_FORWARD_COUNTER = re.compile(r"^qdisc netem (\S+)[^\n]*\n\s*Sent (\d+) bytes\b", re.MULTILINE)


def _json(path: Path) -> dict[str, Any]:
    try:
        data = json.loads(path.read_text())
    except (FileNotFoundError, json.JSONDecodeError):
        return {}
    return data if isinstance(data, dict) else {}


def _form_values(options: list[str]) -> tuple[str, str, str, str, str, str]:
    def value(key: str, default: str) -> str:
        index = options.index(key) + 1 if key in options else len(options)
        return options[index] if index < len(options) else default

    rate = re.fullmatch(r"([\d.]+)([kmgt]?bit)", value("rate", ""), re.IGNORECASE)

    def milliseconds(raw: str) -> str:
        match = re.fullmatch(r"([\d.]+)(ns|us|ms|s)?", raw)
        if not match:
            return "0"
        number = (
            float(match[1]) * {"ns": 0.000001, "us": 0.001, "ms": 1, "s": 1000, None: 1}[match[2]]
        )
        return f"{number:g}"

    loss = value("loss", "0%")
    corrupt = value("corrupt", "0%")
    jitter_index = options.index("delay") + 2 if "delay" in options else len(options)
    jitter = options[jitter_index] if jitter_index < len(options) else "0ms"
    return (
        rate[1] if rate else "",
        rate[2].lower() if rate else "mbit",
        milliseconds(value("delay", "0ms")),
        loss.rstrip("%") if re.fullmatch(r"[\d.]+%?", loss) else "",
        milliseconds(jitter),
        corrupt.rstrip("%") if re.fullmatch(r"[\d.]+%?", corrupt) else "",
    )


class LabApp(MonitorApp, inherit_bindings=False):
    TITLE = "Space Sync · Link Lab"
    DETAIL_CHROME_ROWS = 23  # no finished panel or rate line here
    CHUNK_MAP_ROWS = 18  # the lab is for looking at holes, so its map is a panel
    BINDINGS = [
        Binding("f5", "send_trial", "Send one", priority=True),
        Binding("f4", "focus_link", "Link", priority=True),
        Binding("f6", "focus_payload", "Payload", priority=True),
        Binding("f7", "toggle_cycle", "Cycle", priority=True),
        Binding("f8", "cancel_transfer", "Cancel", priority=True),
        Binding("f9", "get_now", "Get file", priority=True),
        Binding("f10", "refresh_listing", "Refresh files", priority=True),
        Binding("f11", "reset_test", "Reset test", priority=True),
        Binding("f12,ctrl+q,ctrl+c", "quit_lab", "Quit lab", priority=True),
    ]
    CSS = (
        _CHUNK_MAP_CSS
        + """
    Screen { layout: vertical; }
    Button { height: 1; min-height: 1; min-width: 10; padding: 0; }
    #toolbar { height: 1; padding: 0 1; }
    #toolbar Button { margin-right: 1; }
    #trial-state { width: 1fr; content-align: left middle; }
    #workspace { height: 1fr; min-height: 8; }
    #monitor-column { width: 3fr; min-width: 32; padding: 0 1; }
    #link-controls { width: 2fr; min-width: 42; padding: 0 1; }
    #summary { height: auto; border: round $primary; padding: 0 1; }
    #transfers { height: 8; border: round $secondary; }
    #detail { height: auto; min-height: 7; border: round $accent; padding: 0 1; }
    #status { height: auto; }
    #peer-files { height: 8; border: round $success; }
    #payload-label { height: 1; }
    #payload-select { width: 1fr; margin-bottom: 1; }
    #cycle-controls { height: 2; margin-bottom: 1; }
    #cycle-toggle { width: 14; min-width: 14; margin-right: 1; }
    #cycle-status { width: 1fr; height: 2; content-align: left middle; }
    .direction-card { height: auto; border: round $primary; padding: 0 1; margin-bottom: 1; }
    .card-title { height: 1; text-style: bold; color: $text; }
    .link-fields { layout: grid; grid-size: 3; grid-columns: 1fr 11 1fr;
                   grid-rows: 1 1 1 1; grid-gutter: 0 1; height: 4; }
    .link-fields Label { height: 1; width: 1fr; }
    .link-fields Input, .link-fields Select { width: 1fr; }
    .apply-link { width: auto; height: 1; margin-top: 1; }
    .effective { height: auto; min-height: 1; color: $text-muted; }
    #outage-label { height: 1; }
    #outage-buttons { layout: grid; grid-size: 2; grid-columns: 1fr 1fr;
                      grid-rows: 1 1; grid-gutter: 0 1; height: 2; }
    #outage-buttons Button { width: auto; min-width: 10; }
    #link-mode { height: auto; margin-bottom: 1; text-style: bold; }
    #profile-label { height: 1; }
    #profile-controls { height: 1; margin-bottom: 1; }
    #profile-select { width: 1fr; margin-right: 1; }
    #apply-profile { width: 16; min-width: 16; }
    #fec-label { height: 1; }
    #fec-controls { height: 1; margin-bottom: 1; }
    #fec-select { width: 1fr; margin-right: 1; }
    #apply-fec { width: 16; min-width: 16; }
    #control-feedback { height: auto; min-height: 2; padding: 0 1; }
    #event-logs { height: 10; min-height: 5; padding: 0 1; }
    .log-box { width: 1fr; border: round $secondary; }
    #sender-output, #receiver-output { height: 1fr; }
    #results-location { height: 1; color: $text-muted; padding: 0 1; }
    """
    )

    def __init__(self, config: LabConfig) -> None:
        super().__init__(config.root / "received", 0.2, Path(config.ipc_socket))
        self.config = config
        self.root = config.root
        self._offsets = {"sender": 0, "receiver": 0}
        self._pending: dict[str, tuple[str | None, float]] = {}
        self._send_pending: set[str] = set()
        self._both_pending: set[str] = set()
        self._effective = {"down": _form_values(config.down), "up": _form_values(config.up)}
        self._profile_effective = _profile_name(config.down, config.up, config.profile)
        self._fec_effective = parse_fec_spec(getattr(config, "fec", "none")).name
        self._reset_seq = 0
        self._last_finished_trial = 0
        self._cycle_enabled = False
        self._stopping = False
        self._forward_sample: tuple[float, str, int] | None = None
        self._downlink_bps: float | None = None
        self._spacecraft_files: list[dict[str, Any]] = []
        self._ground_pending: dict[str, str] = {}
        self._next_ground_poll_s = 0.0

    def compose(self) -> ComposeResult:
        yield Header()
        with Horizontal(id="toolbar"):
            yield Button(
                "Send one",
                id="send-trial",
                variant="success",
                tooltip="Send the selected payload once (F5)",
                compact=True,
            )
            yield Button(
                "Cancel",
                id="stop-transfer",
                variant="warning",
                tooltip=(
                    "Cancel the active single transfer; keeps received files "
                    "and link settings (F8)"
                ),
                compact=True,
                disabled=True,
            )
            yield Button(
                "Reset test",
                id="reset-test",
                tooltip=(
                    "Stop transfers, delete received files, clear ledger & zero counters; "
                    "keeps link profile and FEC (F11)"
                ),
                compact=True,
            )
            yield Button(
                "Quit lab",
                id="stop-lab",
                variant="error",
                tooltip="Stop all workers and close the lab (F12 / Ctrl-Q)",
                compact=True,
            )
            yield Static("Receiver ready", id="trial-state", markup=False)
        with Horizontal(id="workspace"):
            with VerticalScroll(id="monitor-column"):
                startup = f"Startup · {Path(self.config.source).name}"
                startup_size = _json(self.root / "source.json").get("size")
                if isinstance(startup_size, int):
                    startup += f" ({_format_bytes(startup_size)})"
                yield Label("Payload · next trial", id="payload-label")
                yield Select(
                    [
                        (startup, "startup"),
                        *((f"Random · {label}", key) for key, (label, _) in PAYLOADS.items()),
                        ("Random size each trial", "random"),
                        ("Nested folders · 5 files", "nested"),
                    ],
                    value="startup",
                    allow_blank=False,
                    id="payload-select",
                    compact=True,
                )
                with Horizontal(id="cycle-controls"):
                    yield Button(
                        "Start cycle",
                        id="cycle-toggle",
                        variant="success",
                        tooltip="Repeat all six file sizes and the nested-folder test; F7 toggles",
                        compact=True,
                    )
                    yield Static("Cycle stopped", id="cycle-status", markup=False)
                yield Static(id="summary", markup=False)
                yield DataTable(id="transfers", cursor_type="row", zebra_stripes=True)
                yield self.chunk_map_controls()
                yield Static(id="detail", markup=False)
                yield Static(id="status", markup=False)
                if self.config.node_mode:
                    yield DataTable(id="peer-files", cursor_type="row", zebra_stripes=True)
                yield Button(
                    "Zero backfills",
                    id="reset-counters",
                    tooltip=(
                        "Zero only the backfill counter; use Reset test in the toolbar "
                        "to wipe received files, ledger, and all counters"
                    ),
                    compact=True,
                )
            with VerticalScroll(id="link-controls"):
                yield Static("Link active", id="link-mode", markup=False)
                yield Label("Link profile · sets both directions & feedback", id="profile-label")
                with Horizontal(id="profile-controls"):
                    yield Select(
                        [(_PROFILE_LABELS[name], name) for name in (*PROFILES, "custom")],
                        value=self._profile_effective,
                        allow_blank=False,
                        id="profile-select",
                        compact=True,
                    )
                    yield Button(
                        "Apply profile",
                        id="apply-profile",
                        variant="primary",
                        tooltip="Replace both forms with this profile while the transfer continues",
                        compact=True,
                    )
                fec_options: list[tuple[str, str]] = [
                    (label, FEC_PRESETS[key].name) for key, label in FEC_PRESET_LABELS
                ]
                if all(value != self._fec_effective for _, value in fec_options):
                    fec_options.append((f"Custom · {self._fec_effective}", self._fec_effective))
                yield Label("Protocol FEC · applies to next transfer", id="fec-label")
                with Horizontal(id="fec-controls"):
                    yield Select(
                        fec_options,
                        value=self._fec_effective,
                        allow_blank=False,
                        id="fec-select",
                        compact=True,
                    )
                    yield Button(
                        "Apply FEC",
                        id="apply-fec",
                        variant="primary",
                        tooltip=(
                            "Set packet-level FEC for subsequent transfers "
                            "(useful for small antennas and open-loop links)"
                        ),
                        compact=True,
                    )
                for side, title in (
                    ("down", "Forward · sender → receiver"),
                    ("up", "Return · receiver → sender"),
                ):
                    rate, unit, delay, loss, jitter, corrupt = self._effective[side]
                    with Vertical(classes="direction-card"):
                        yield Static(title, classes="card-title", markup=False)
                        with Grid(classes="link-fields"):
                            for label in ("Rate", "Unit", "Delay ms"):
                                yield Label(label)
                            yield Input(
                                rate,
                                type="number",
                                placeholder="Keep",
                                valid_empty=True,
                                id=f"{side}-rate",
                                tooltip="Link bandwidth; received payload rate excludes headers",
                                compact=True,
                            )
                            yield Select(
                                _UNITS,
                                value=unit,
                                allow_blank=False,
                                id=f"{side}-unit",
                                compact=True,
                            )
                            yield Input(
                                delay,
                                type="number",
                                valid_empty=True,
                                id=f"{side}-delay",
                                tooltip="One-way delay in milliseconds",
                                compact=True,
                            )
                            for label in ("Loss %", "Jitter ms", "Corrupt %"):
                                yield Label(label)
                            yield Input(
                                loss,
                                type="number",
                                placeholder="Keep",
                                valid_empty=True,
                                id=f"{side}-loss",
                                tooltip="Random packet loss, 0–100%",
                                compact=True,
                            )
                            yield Input(
                                jitter,
                                type="number",
                                valid_empty=True,
                                id=f"{side}-jitter",
                                tooltip="Delay variation; 0 disables jitter and its distribution",
                                compact=True,
                            )
                            yield Input(
                                corrupt,
                                type="number",
                                valid_empty=True,
                                id=f"{side}-corrupt",
                                tooltip="Packet corruption, 0–100%; independent of packet loss",
                                compact=True,
                            )
                        yield Button(
                            f"Apply {'forward' if side == 'down' else 'return'}",
                            id=f"apply-{side}",
                            variant="primary",
                            classes="apply-link",
                            compact=True,
                        )
                        yield Static(id=f"{side}-effective", classes="effective", markup=False)
                yield Label("Outages & link defaults", id="outage-label")
                with Grid(id="outage-buttons"):
                    yield Button(
                        "Cut both",
                        id="blackout",
                        variant="warning",
                        tooltip="Simulate blackout: drop 100% of packets in both directions",
                        compact=True,
                    )
                    yield Button(
                        "Cut return",
                        id="uplink-off",
                        variant="warning",
                        tooltip=(
                            "Simulate return-link outage: "
                            "drop 100% of receiver → sender feedback"
                        ),
                        compact=True,
                    )
                    yield Button(
                        "Resume link",
                        id="restore",
                        variant="success",
                        tooltip="End outage and restore your current edited link settings",
                        compact=True,
                    )
                    yield Button(
                        "Startup link",
                        id="reset-link",
                        tooltip=(
                            "Revert link impairments back to startup defaults "
                            "(does not clear received files or test ledger)"
                        ),
                        compact=True,
                    )
                yield Static(
                    "For a clean link, set Loss, Jitter and Corrupt to 0 on both forms. "
                    "Delay is one-way.",
                    id="control-feedback",
                    markup=False,
                )
        with Horizontal(id="event-logs"):
            with Vertical(classes="log-box", id="sender-box"):
                yield RichLog(id="sender-output", max_lines=500, min_width=1, wrap=True)
            with Vertical(classes="log-box", id="receiver-box"):
                yield RichLog(id="receiver-output", max_lines=500, min_width=1, wrap=True)
        yield Static(f"Results: {self.root}", id="results-location", markup=False)
        yield Footer()

    def on_ready(self) -> None:
        self.query_one("#sender-box").border_title = "Sender log"
        self.query_one("#receiver-box").border_title = "Receiver log"
        table = self.query_one("#transfers", DataTable)
        table.clear(columns=True)
        for label, width in (
            ("File", 22),
            ("ID", 8),
            ("Progress", 18),
            ("Chunks", 18),
            ("New data", 12),
            ("Ranges", 6),
        ):
            table.add_column(label, key=label, width=width)
        table.border_title = "Transfers · select to inspect holes"
        if self.config.node_mode:
            files = self.query_one("#peer-files", DataTable)
            files.add_column("Spacecraft file", key="File", width=34)
            files.add_column("Size", key="Size", width=10)
            files.border_title = "Spacecraft files · F9 get now · F10 refresh"
            files.border_subtitle = "waiting for the link"
        self.update_dashboard()
        self._update_source_title(_json(self.root / "source.json"))
        self.query_one("#send-trial", Button).focus()
        self.poll_lab()
        self.set_interval(0.2, self.poll_lab)
        _write_json(self.root / "dashboard-ready.json", {"pid": os.getpid()})

    def _update_source_title(self, source: dict[str, Any]) -> None:
        name = Path(str(source.get("path", self.config.source))).name
        size = source.get("size")
        if isinstance(size, int):
            name += f" ({_format_bytes(size)})"
        if source.get("kind") == "directory":
            name += f" · {len(source['files'])} files"
        pacing = (
            f"sender cap {_format_bps(self.config.rate_bps)}"
            if self.config.rate_bps
            else "sender follows downlink"
        )
        self.sub_title = f"{name} · {pacing}"

    def on_unmount(self) -> None:
        if not (self.root / "stopped.json").exists():
            try:
                _request(self.root, "stop")
            except OSError:
                pass
        _write_json(self.root / "dashboard-closed.json", {"return_code": self.return_code})

    def update_dashboard(self) -> None:
        super().update_dashboard()
        active_repairs = sum(
            max(0, s.backfill_chunks - self.backfill_baseline_by_id.get(s.transfer_id_hex, 0))
            for s in self.snapshots
        )
        link = _json(self.root / "link.json")
        downlink_bps = self._sample_downlink(link)
        downlink = _format_bps(downlink_bps) if downlink_bps is not None else "—"
        new_data = _format_bps(sum(self.throughput_bps.values()))
        text = Text("RECEIVER  ", style="bold")
        text.append(f"{self.active_count} active · {self.completed_count} files received\n")
        text.append(
            f"{_format_bytes(self.completed_size)} verified · "
            f"{self.cumulative_repairs + active_repairs} backfills (session)\n",
            style="cyan",
        )
        text.append(f"Downlink traffic {downlink} · New data {new_data}\n", style="cyan")
        mode = self.displayed_mode[0]
        session = _json(self.root / "sender-state.json")
        if not link.get("feedback", self.config.effective_feedback):
            mode = "OPEN LOOP"
        elif session.get("uplink_mode") == "uplink_lost":
            mode = "OPEN LOOP (uplink lost)"
        text.append(
            f"Mode: {('Receiving' if mode == 'IDLE' else mode)}",
            style=self.displayed_mode[1] if self.snapshots else "grey62",
        )
        if self.snapshots:
            selected = self.snapshots[self.selected_index]
            if selected.repair_window_chunks:
                text.append("\n" + _repair_window_label(selected), style="grey70")
        self.query_one("#summary", Static).update(text)

    def _sample_downlink(self, link: dict[str, Any]) -> float | None:
        # Netem's byte counter includes repeat traffic and continues after the
        # receiver has finished every file and retired the transfer rows.
        timestamp = link.get("time")
        counter = _FORWARD_COUNTER.search(str(link.get("forward", "")))
        if not isinstance(timestamp, (int, float)) or counter is None:
            self._forward_sample = None
            self._downlink_bps = None
            return None
        sample = (float(timestamp), counter[1], int(counter[2]))
        previous = self._forward_sample
        if sample == previous:
            return self._downlink_bps
        self._forward_sample = sample
        self._downlink_bps = None
        if previous is not None:
            elapsed = sample[0] - previous[0]
            byte_delta = sample[2] - previous[2]
            if sample[1] == previous[1] and elapsed > 0 and byte_delta >= 0:
                self._downlink_bps = byte_delta * 8 / elapsed
        return self._downlink_bps

    def _fields(self, side: str) -> tuple[str, str, str, str, str, str]:
        unit = self.query_one(f"#{side}-unit", Select).value
        return (
            self.query_one(f"#{side}-rate", Input).value,
            str(unit),
            self.query_one(f"#{side}-delay", Input).value,
            self.query_one(f"#{side}-loss", Input).value,
            self.query_one(f"#{side}-jitter", Input).value,
            self.query_one(f"#{side}-corrupt", Input).value,
        )

    def _set_fields(self, side: str, values: tuple[str, str, str, str, str, str]) -> None:
        self._effective[side] = values
        rate, unit, delay, loss, jitter, corrupt = values
        self.query_one(f"#{side}-rate", Input).value = rate
        self.query_one(f"#{side}-unit", Select).value = unit
        self.query_one(f"#{side}-delay", Input).value = delay
        self.query_one(f"#{side}-loss", Input).value = loss
        self.query_one(f"#{side}-jitter", Input).value = jitter
        self.query_one(f"#{side}-corrupt", Input).value = corrupt

    def _disable_side(self, side: str, disabled: bool) -> None:
        for field in ("rate", "unit", "delay", "loss", "jitter", "corrupt"):
            self.query_one(f"#{side}-{field}").disabled = disabled
        self.query_one(f"#apply-{side}", Button).disabled = disabled

    def _feedback(self, message: str, success: bool = True) -> None:
        self.query_one("#control-feedback", Static).update(
            Text(message, style="bright_green" if success else "bold red")
        )

    def _sync_link_controls(self) -> None:
        busy = bool(self._both_pending) or self._stopping
        for side in ("down", "up"):
            self._disable_side(side, busy or any(s == side for s, _ in self._pending.values()))
        controls_pending = bool(self._pending.keys() - self._send_pending)
        self.query_one("#profile-select", Select).disabled = controls_pending or self._stopping
        self.query_one("#payload-select", Select).disabled = (
            bool(self._pending) or self._stopping or self._cycle_enabled
        )
        self.query_one("#cycle-toggle", Button).disabled = bool(self._pending) or self._stopping
        selection = self.query_one("#profile-select", Select).value
        self.query_one("#apply-profile", Button).disabled = (
            controls_pending or self._stopping or selection not in PROFILES
        )
        self.query_one("#fec-select", Select).disabled = controls_pending or self._stopping
        self.query_one("#apply-fec", Button).disabled = controls_pending or self._stopping
        self.query_one("#reset-test", Button).disabled = controls_pending or self._stopping
        for name in ("blackout", "uplink-off", "restore", "reset-link"):
            self.query_one(f"#{name}", Button).disabled = busy

    @on(Select.Changed, "#profile-select")
    def profile_selected(self) -> None:
        self._sync_link_controls()

    def _submit(self, action: str, side: str | None = None, **options: Any) -> None:
        request_id = _request(self.root, action, **options)
        self._pending[request_id] = (side, time.monotonic())
        if action == "send":
            self._send_pending.add(request_id)
        if action in {"reset", "profile"}:
            self._both_pending.add(request_id)
        self._sync_link_controls()
        self._feedback(
            {
                "send": "Preparing test file…",
                "cycle-start": "Starting cycle…",
                "cycle-stop": "Stopping cycle and cancelling active transfers…",
                "cancel-transfers": "Cancelling active transfer…",
                "reset-test": "Resetting test (clearing files, ledger & counters)…",
            }.get(action, "Applying…")
        )

    def action_send_trial(self) -> None:
        button = self.query_one("#send-trial", Button)
        if not button.disabled and not self._stopping and not self._cycle_enabled:
            button.disabled = True
            self._submit("send", payload=str(self.query_one("#payload-select", Select).value))

    def action_cancel_transfer(self) -> None:
        button = self.query_one("#stop-transfer", Button)
        if not button.disabled and not self._stopping:
            button.disabled = True
            self._submit("cancel-transfers")

    def action_reset_test(self) -> None:
        button = self.query_one("#reset-test", Button)
        if not button.disabled and not self._stopping:
            button.disabled = True
            self._clear_requested_s = time.monotonic()
            self._reset_local_ledger()
            self._submit("reset-test")

    def _update_completed_replays(self, events: list[dict[str, object]], now: float) -> None:
        # In the lab, keep the active Transfers table strictly for in-flight
        # transfers rather than flashing transient "Verified repeat" rows
        # between files when tail-redundancy or open-loop repeat packets arrive.
        self._completed_replays.clear()

    def _reset_local_ledger(self) -> None:
        self._reset_transfer_metrics()
        self._last_finished_trial = 0
        self._forward_sample = None
        self._downlink_bps = None
        self.backfill_baseline_by_id.clear()
        self.last_backfill_by_id.clear()
        self.last_completed_scan_s = 0.0
        self.refresh_transfers()

    # The ground node: the spacecraft's files, and asking for one now.

    def _poll_ground(self) -> None:
        for request_id, label in list(self._ground_pending.items()):
            answer = _json(self.root / "ground-responses" / f"{request_id}.json")
            if not answer:
                continue
            del self._ground_pending[request_id]
            if answer.get("ok"):
                self._feedback(label)
            else:
                self._feedback(f"Spacecraft refused: {answer.get('error')}", False)
        now = time.monotonic()
        if now < self._next_ground_poll_s:
            return
        self._next_ground_poll_s = now + 1.0
        table = self.query_one("#peer-files", DataTable)
        node = _json(self.root / "ground-node.json")
        listing = _json(self.root / "peer-listing.json")
        age = (
            f"listing {time.time() - float(listing['time']):.0f} s old"
            if isinstance(listing.get("time"), (int, float))
            else "no listing yet"
        )
        table.border_subtitle = f"link {node.get('link', 'starting')} · {age}"
        files = listing.get("files")
        if not isinstance(files, list) or files == self._spacecraft_files:
            return
        row = table.cursor_row
        if 0 <= row < len(self._spacecraft_files):
            selected = self._spacecraft_files[row].get("path")
            row = next((i for i, entry in enumerate(files) if entry.get("path") == selected), row)
        self._spacecraft_files = files
        table.clear()
        for entry in files:
            table.add_row(
                str(entry.get("path", "")),
                _format_bytes(int(entry.get("size", 0))),
                key=str(entry.get("path", "")),
            )
        if files:
            table.move_cursor(row=min(max(row, 0), len(files) - 1))

    def action_get_now(self) -> None:
        if not self.config.node_mode:
            self._feedback("Get now needs node mode (the lab started with --no-nodes)", False)
            return
        table = self.query_one("#peer-files", DataTable)
        if not self._spacecraft_files or table.cursor_row < 0:
            self._feedback("No spacecraft file selected; F10 refreshes the list", False)
            return
        path = str(self._spacecraft_files[table.cursor_row]["path"])
        request_id = ground_request(self.root, "get", path=path, now=True)
        self._ground_pending[request_id] = f"Spacecraft is sending {path} now → requested/{path}"
        self._feedback(f"Asking the spacecraft for {path} now…")

    def action_refresh_listing(self) -> None:
        if not self.config.node_mode:
            self._feedback("The spacecraft listing needs node mode", False)
            return
        request_id = ground_request(self.root, "list")
        self._ground_pending[request_id] = "Spacecraft file list refreshed"
        self._next_ground_poll_s = 0.0
        self._feedback("Asking the spacecraft for its file list…")

    def action_focus_link(self) -> None:
        self.query_one("#down-rate", Input).focus()

    def action_focus_payload(self) -> None:
        self.query_one("#payload-select", Select).focus()

    def action_toggle_cycle(self) -> None:
        if not self.query_one("#cycle-toggle", Button).disabled and not self._stopping:
            self._submit("cycle-stop" if self._cycle_enabled else "cycle-start")

    def action_quit_lab(self) -> None:
        if not self._stopping:
            self._stopping = True
            self.query_one("#send-trial", Button).disabled = True
            self._submit("stop")
            self._feedback("Stopping the lab…")

    @on(Button.Pressed)
    def button_pressed(self, event: Button.Pressed) -> None:
        name = event.button.id
        if name == "send-trial":
            self.action_send_trial()
        elif name == "stop-transfer":
            self.action_cancel_transfer()
        elif name == "reset-test":
            self.action_reset_test()
        elif name == "stop-lab":
            self.action_quit_lab()
        elif name == "reset-counters":
            self.action_reset_counters()
        elif name == "cycle-toggle":
            self.action_toggle_cycle()
        elif name == "apply-profile":
            profile = self.query_one("#profile-select", Select).value
            if isinstance(profile, str) and profile in PROFILES:
                self._submit("profile", profile=profile)
        elif name == "apply-fec":
            fec_value = self.query_one("#fec-select", Select).value
            if isinstance(fec_value, str):
                self._submit("fec", fec=fec_value)
        elif name in {"apply-down", "apply-up"}:
            side = name.removeprefix("apply-")
            fields = self._fields(side)
            previous = self._effective[side]
            changes = {}
            if fields[:2] != previous[:2] and fields[0]:
                changes["rate"] = fields[0] + fields[1]
            for key, unit, value, old in zip(
                ("delay", "loss", "jitter", "corrupt"),
                ("ms", "%", "ms", "%"),
                fields[2:],
                previous[2:],
                strict=True,
            ):
                if value and value != old:
                    changes[key] = value + unit
            if not changes:
                self._feedback("No link settings changed")
                return
            try:
                _, changes = validate_change(side, changes)
            except ValueError as exc:
                self._feedback(str(exc), False)
                return
            self._submit("configure", side, direction=side, changes=changes)
        elif name in {"blackout", "uplink-off", "restore", "reset-link"}:
            self._submit("reset" if name == "reset-link" else name)

    def _poll_responses(self) -> None:
        manual_preparing = bool(_json(self.root / "lab-status.json").get("manual_preparing"))
        for request_id, (side, started) in list(self._pending.items()):
            response = _json(self.root / "control-responses" / f"{request_id}.json")
            if not response and (
                time.monotonic() - started < 10
                or (request_id in self._send_pending and manual_preparing)
            ):
                continue
            self._pending.pop(request_id)
            self._send_pending.discard(request_id)
            if side:
                if response.get("success"):
                    self._set_fields(side, _form_values(response[side]))
            if request_id in self._both_pending:
                self._both_pending.remove(request_id)
                if response.get("success"):
                    for direction in ("down", "up"):
                        self._set_fields(direction, _form_values(response[direction]))
                    profile = _profile_name(
                        response["down"], response["up"], response.get("profile")
                    )
                    self.query_one("#profile-select", Select).value = profile
                    self._profile_effective = profile
            self._feedback(
                str(response.get("message", "No response from the lab")),
                bool(response.get("success")),
            )
        self._sync_link_controls()

    def poll_lab(self) -> None:
        if not self.is_running:
            return
        self._poll_responses()
        if self.config.node_mode:
            self._poll_ground()
        state = _json(self.root / "lab-status.json")
        remote_reset_seq = int(state.get("reset_seq", 0) or 0)
        if remote_reset_seq > self._reset_seq:
            self._reset_seq = remote_reset_seq
            self._reset_local_ledger()
        if isinstance(state.get("source"), dict):
            self._update_source_title(state["source"])
        running = bool(state.get("primary_running", state.get("sender_running")))
        cycle = state.get("cycle", {})
        session = state.get("session", {})
        outage_replay = cycle.get("outage_replay", False) and not running
        waiting_for_uplink = cycle.get("waiting_for_uplink", outage_replay) and not running
        self._cycle_enabled = bool(cycle.get("enabled"))
        cycle_button = self.query_one("#cycle-toggle", Button)
        cycle_button.label = "Stop cycle" if self._cycle_enabled else "Start cycle"
        cycle_button.variant = "warning" if self._cycle_enabled else "success"
        cycle_button.tooltip = (
            "Stop the cycle and cancel all active transfers; keep the lab running"
            if self._cycle_enabled
            else "Send all six file sizes and the nested-folder test "
            "(stops once confirmed in bidirectional mode; repeats in unidirectional mode)"
        )
        active = cycle.get("active")
        if self._cycle_enabled:
            if running and (not active or active.get("run") != cycle.get("run")):
                cycle_text = "Cycle queued · waiting for current trial"
            elif waiting_for_uplink:
                due = session.get("repeat_due_in_s") if outage_replay else None
                if due is None:
                    cycle_text = "Waiting for uplink"
                elif due > 0:
                    cycle_text = f"Current pass sent · replay in {due:.0f}s"
                else:
                    cycle_text = "Replaying current pass"
            elif cycle.get("confirming_pass"):
                sent_pass = max(1, int(cycle.get("next_pass", 2)) - 1)
                cycle_text = f"Pass {sent_pass} sent · confirming transfers"
            else:
                info = active or {
                    "pass": cycle.get("next_pass", 1),
                    "step": cycle.get("next_step", 1),
                }
                payload = (
                    state.get("source", {}).get("payload", "")
                    if active
                    else cycle.get("next_payload", "")
                )
                label = PAYLOADS[payload][0] if payload in PAYLOADS else "Nested folders"
                cycle_text = (
                    f"Pass {info['pass']} · {info['step']}/{cycle.get('steps', 7)} · {label}"
                )
                if active and payload in {*PAYLOADS, "nested"}:
                    self.query_one("#payload-select", Select).value = payload
        else:
            cycle_text = (
                "Cancelling transfers"
                if state.get("cancelling")
                else "Cycle complete"
                if cycle.get("finished")
                else "Cycle stopped"
            )
        if cycle.get("completed", 0):
            cycle_text += f"\n{cycle.get('passed', 0)} passed · {cycle.get('failed', 0)} failed"
        if cycle.get("cancelled"):
            cycle_text += f" · {cycle['cancelled']} cancelled"
        if cycle.get("already_received"):
            cycle_text += f" · {cycle['already_received']} already received"
        self.query_one("#cycle-status", Static).update(
            Text(
                cycle_text,
                style=(
                    "bold red"
                    if cycle.get("failed") or cycle.get("error")
                    else "yellow"
                    if self._cycle_enabled
                    else "green"
                    if cycle.get("finished")
                    else "grey62"
                ),
            )
        )
        if cycle.get("error"):
            self._feedback(str(cycle["error"]), False)
        finished_trial = int(state.get("trial", 0))
        result_arrived = (
            not running
            and state.get("last_success") is not None
            and finished_trial != self._last_finished_trial
        )
        waiting_send = any(side is None for side, _ in self._pending.values())
        manual_preparing = bool(state.get("manual_preparing"))
        waiting_control = any(
            side is None and request_id not in self._send_pending
            for request_id, (side, _) in self._pending.items()
        )
        send_button = self.query_one("#send-trial", Button)
        send_disabled = (
            running
            or self._cycle_enabled
            or self._stopping
            or waiting_send
            or manual_preparing
            or state.get("cancelling", False)
            or not state.get("session", {}).get("admission_available", True)
        )
        if result_arrived or (send_button.disabled and not send_disabled):
            self.last_completed_scan_s = 0
            self.refresh_transfers()
        if result_arrived:
            self._last_finished_trial = finished_trial
        send_button.disabled = send_disabled
        self.query_one("#stop-transfer", Button).disabled = (
            not (
                state.get("sender_running", False)
                or state.get("verifying_trials", 0)
                or manual_preparing
            )
            or (self._cycle_enabled and not manual_preparing)
            or self._stopping
            or bool(state.get("cancelling"))
            or waiting_control
            or (waiting_send and not manual_preparing)
        )
        self.query_one("#stop-transfer", Button).tooltip = "Cancel active manual transfers (F8)"
        self._sync_link_controls()
        if state.get("cancelling"):
            text = "Cancelling active transfers…"
        elif manual_preparing:
            text = "Preparing startup file… · receiver running"
        elif running:
            text = f"Sending trial {state.get('trial', '')} · receiver running"
            if state.get("timeout_s"):
                label = " (auto)" if state.get("timeout_auto") else ""
                text += f" · {state['timeout_s']:.0f}s limit{label}"
        elif state.get("inflight_trials", 0):
            text = (
                f"{state['inflight_trials']} trial(s) awaiting confirmation"
                if outage_replay
                else f"{state['inflight_trials']} trial(s) repairing · primary ready"
            )
        elif state.get("preparing_payload") and self._cycle_enabled:
            text = f"Preparing {state['preparing_payload']} · receiver ready"
        elif state.get("verifying_trials", 0):
            text = f"Verifying {state['verifying_trials']} trial(s) · primary ready"
        elif state.get("trial", 0):
            label = (
                "Cancelled"
                if state.get("last_cancelled")
                else "Already received"
                if state.get("last_already_received")
                else "Verified"
                if state.get("last_success")
                else "Failed"
            )
            text = f"Trial {state['trial']}: {label} · receiver ready"
        else:
            text = "Ready · receiver running"
        if session:
            policy = session.get("repair_policy", "priority")
            share = f" {session.get('repair_share', 0.1):.0%}" if policy == "weighted" else ""
            pending = "awaiting confirmation" if outage_replay else "repairing"
            text += (
                f" · {policy}{share} · {session.get('repairing_files', 0)} {pending}"
                f" · queue {session.get('oldest_request_s', 0):.1f}s"
                f" · DATA {session.get('primary_chunks', 0)}/"
                f"{session.get('repair_chunks', 0)} new/repair"
            )
            fec_name = str(state.get("fec") or session.get("fec") or "none")
            fec_sent = int(session.get("fec_packets_sent", 0) or 0)
            if fec_name != "none" or fec_sent:
                text += f" · FEC {fec_name} ({fec_sent} parity)"
        if state.get("fec"):
            live_fec = parse_fec_spec(state["fec"]).name
            fec_selector = self.query_one("#fec-select", Select)
            if fec_selector.value == self._fec_effective:
                fec_selector.value = live_fec
            self._fec_effective = live_fec
        if session.get("uplink_mode") == "uplink_lost":
            due = session.get("repeat_due_in_s", 0) or 0
            text += (
                f" · uplink lost · replay in {due:.0f}s"
                if due > 0
                else " · uplink lost · replaying"
            )
            text += f" · {session.get('repeated_chunks', 0)} repeated chunks"
        self.query_one("#trial-state", Static).update(text)
        link = _json(self.root / "link.json")
        mode = str(link.get("mode", "restore"))
        profile = _profile_name(
            link.get("down_netem", self.config.down),
            link.get("up_netem", self.config.up),
            link.get("profile", self.config.profile),
        )
        if link.get("profile") in _PROFILE_LABELS:
            profile = link["profile"]
        selector = self.query_one("#profile-select", Select)
        if selector.value == self._profile_effective:
            selector.value = profile
        self._profile_effective = profile
        self.query_one("#link-mode", Static).update(
            {
                "blackout": "Both directions OFF",
                "uplink-off": "Return link OFF",
                "custom": "Link active · custom settings",
                "stopped": "Link stopped",
            }.get(mode, "Link active")
            + f" · profile: {_PROFILE_LABELS[profile]}"
        )
        self.query_one("#blackout", Button).variant = "error" if mode == "blackout" else "warning"
        self.query_one("#uplink-off", Button).variant = (
            "error" if mode in {"blackout", "uplink-off"} else "warning"
        )
        for side in ("down", "up"):
            options = link.get(f"{side}_netem", getattr(self.config, side))
            values = _form_values(options)
            # Compare edits to the settings actually displayed when editing began.
            if self._fields(side) == self._effective[side]:
                self._set_fields(side, values)
            offline = mode == "blackout" or (mode == "uplink-off" and side == "up")
            effective = f"{'Saved' if offline else 'Live'} netem: {shlex.join(options)}"
            if side == "down" and self.config.rate_bps > 0:
                rate = link_rate_bps(options)
                if rate == 0 or rate > self.config.rate_bps:
                    effective += (
                        f"\nExplicit sender cap: {_format_bps(self.config.rate_bps)} payload."
                    )
            self.query_one(f"#{side}-effective", Static).update(effective)
            path = self.root / f"{('sender' if side == 'down' else 'receiver')}.log"
            role = "sender" if side == "down" else "receiver"
            if path.exists():
                with path.open() as stream:
                    if path.stat().st_size < self._offsets[role]:
                        self._offsets[role] = 0
                    stream.seek(self._offsets[role])
                    content = stream.read(65536)
                    self._offsets[role] = stream.tell()
                if content:
                    self.query_one(f"#{role}-output", RichLog).write(content.rstrip())
        _write_json(
            self.root / "dashboard.json",
            {
                "pid": os.getpid(),
                "time": time.time(),
                "sender_running": running,
                "completed": self.completed_count,
                "ipc_bound": self.ipc_sock is not None,
                "mode": mode,
            },
        )
        if (self.root / "stopped.json").exists():
            self.exit(0)


def run_dashboard(config: LabConfig) -> int:
    app = LabApp(config)
    try:
        result = app.run()
        return app.return_code or result or 0
    finally:
        app.close_ipc()
