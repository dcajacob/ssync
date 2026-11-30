# Changelog

## v0.1.0 (2026-11-29) — Experimental Pre-release

### Highlights

- **Two-way node architecture (`ssyncd` + `ssync`):** `ssyncd` runs as an
  always-on node at each end of a direct UDP link with `outbox/` (sent
  automatically) and `inbox/` (received from the peer). `ssync` is its
  rsync-style client (`ssync FILE :DIR/`, `ssync :PATH DEST`, `ssync :PATH`,
  `--remove-source`, `--rm`, `-r`, `-n`, `--include`/`--exclude`, `-hP`,
  `--stats`, `--bwlimit`, and an interactive prompt via `ssync` or `ssync -c`).
- **Pass-gated transmission:** Nodes start silent by default and transmit only
  while a pass is open (`ssync pass start [SECONDS]` / `ssync pass stop`) or
  while answering a calling peer. Files interrupted when a pass ends resume
  from where they stopped on the next pass. Use `--no-wait-for-pass` for
  always-on links.
- **Version 2 wire protocol:** Replaces version 1 (rejected) with six frame
  types (`METADATA`, `DATA`, `REQUEST`, `STATUS`, optional `FEC`, `BEACON`),
  selectable whole-file checksums (`sha256`, `crc32`, `none`), hash-while-sending,
  per-block CRC-32 targeted repair, `FETCH_STATUS` / `FETCH_BINDING`,
  `RATE_LIMIT`, and optional absolute paths (`--allow-anywhere` on both nodes).
- **Optional protocol-level packet FEC (`--fec` / `fec`):** Pure-Python
  systematic Cauchy Reed-Solomon over GF(2^8) (`light`, `medium`, `heavy`,
  `extreme`, or custom `rs:K+M`) and single-parity `xor` (`xor:K`), incremental
  redundancy across open-loop passes, bounded receiver parity buffers, live FEC
  preset switching, and one-click `Reset test` (`F11`) in `ssync lab`.
- **Mouse-driven terminal monitor (`ssync monitor`):** Three screens
  (Transfers, Files, Link) under a persistent link/rate/pass header, with
  chunk-map inspection, peer-bound confirmation dialogs for Take/Delete, and
  keyboard shortcuts.
- **Rootless local link lab (`ssync lab`) & tooling:** Real `tc/netem` link
  impairment lab with live bandwidth/delay/jitter/loss/outage controls,
  `ssync bench`, `ssync config`, systemd/supervisord packaging, and a Wireshark
  Lua dissector (`tools/wireshark/ssync.lua`).

### Transport, reliability & hardening

- Streaming repairs with bounded adaptive repair pipelines, priority/weighted
  DATA scheduling, DiffServ packet marking (`--dscp`, default `le`), and
  automatic open-loop replay during return-path outages.
- Outbox durability across restarts (including send-only `--no-inbox` nodes)
  and pass endings, plus resumable receiver state under `.ssync-state/` with
  atomic publication and file-identity/digest verification.
- Safe `TAKE` removal using Linux read leases and private claim staging,
  symlink-safe `O_NOFOLLOW` publication and export handling, peer-identity
  binding on destructive confirmations, and race-free Unix control/monitor
  socket creation.
- Per-command rate limits (`--bwlimit`), arbitrary batch sizes with background
  queuing, stall timeouts (`--timeout`), and clean recovery after sender-writer
  crashes or transient socket errors.

### Breaking changes & removals

- Removed legacy standalone commands (`ssync send`, `ssync receive`,
  `ssync server`, `ssync node`, and the receive-only `ssyncd`), legacy config
  sections (`[send]`, `[receive]`, `[sync]`, `[server]`), and built-in
  fault-injection flags (replaced by `ssync lab`). Config files now use
  `[node]`, `[monitor]`, and `[global]`.
- `completed` means receiver-confirmed completion; open-loop sends end as
  `sent_unconfirmed` (`completed = false`, exit 0).
- `ssyncd` binds `0.0.0.0:9000` by default; set `--bind-host` / `bind_host` to
  restrict it to a private interface.

### Known limits

- Linux only: Python 3.9–3.15 for nodes and the CLI (`space` profile, zero
  third-party runtime dependencies), and Python 3.11–3.15 for the monitor and
  local link lab (`ground` profile).
- Experimental: no built-in authentication, encryption, congestion control,
  or flight qualification (optional protocol-level packet FEC is available via
  `--fec` / `fec`). Process-restart recovery is tested; power-loss
  durability is not claimed.
