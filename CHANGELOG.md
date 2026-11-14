# Changelog

## Unreleased — announcement-readiness candidate

- One command set built on nodes. `ssyncd` is now the node (it replaces the
  receive-only daemon and `ssync node run`), and `ssync` is its client:
  `ssync FILE :DIR/` sends, `ssync :PATH DEST` gets, `ssync :PATH` lists,
  `--remove-source` takes, `--rm` deletes, and `ssync` alone (or `ssync term`)
  opens an ftp-style prompt; `ssync -c "COMMAND"` runs one prompt command. A
  leading colon marks the peer's side.
- `ssync` transfers take `--include` and `--exclude` patterns and `-n`
  (`--dry-run`), and `-r` gets a directory from the peer as well as sending
  one. A trailing slash on a source directory means its contents, as in rsync.
- A node stays silent between passes. It now starts sending nothing, not even
  beacons, until `ssync pass start [SECONDS]` opens a pass (`ssync pass stop`
  ends it early) or until its peer opens one and calls, which it always
  answers. A file cut short when the node falls silent is not cancelled: it
  goes again when the node next transmits, under the same transfer ID and from
  where it stopped, so a file longer than one pass gets through over several. `--no-wait-for-pass` (`wait_for_pass = false`) restores a node
  that transmits whenever it has something to send.
- A file sent to an absolute path that cannot be put there ends as refused,
  where it used to be reported as delivered. Placing it no longer holds up the
  node: a rename where it can be, and any copy done outside the receiver's lock.
- Any number of files can be sent or fetched in one command. Those beyond what
  a session holds wait in the node (`queued`), on workers of their own, with
  places kept free for listings and urgent files; they used to make the client
  time out and leave the rest unsent, or stall listings.
- `ssync --timeout SECONDS` gives up waiting on a file that makes no progress,
  and a get the peer has stopped sending ends with an error.
- A sender still offering a file its receiver has dropped is told so and ends.
- A running node lets go of finished transfers instead of keeping every one.
- Dot-names in the outbox are no longer listed to the peer or fetchable by it.
- The client refuses a control socket in a `/tmp` directory that is not a
  private directory of its own user.
- Packets from an address other than the peer's are logged once per address
  and counted in `ssync -c status`.
- What a node owes its rate budget for control frames is at most a second of
  the link, and an outbox holding thousands of delivered files is no longer
  examined file by file many times a second.
- A socket error while sending (a route or interface briefly gone) no longer
  stops a node sending for good: the files in flight end as `network_error` and
  are retried, and the session carries on. A session whose writer dies of
  anything else is replaced.
- A get or take that would land under the name of a different file already
  being sent is told "not yet" instead of joining that transfer; a take used
  to remove its own file once the other had been confirmed, unsent.
- `ssync -r :dir/ DEST` ignores names in the peer's listing that are not below
  what was asked for or that would climb out of DEST, which a forged listing
  could use to write elsewhere. Two sources that would be saved under one name
  are refused.
- `ssync lab --mtu N` sets the simulated link's MTU, for measuring ssync with
  packets larger than Ethernet's.
- An outbox file interrupted during its first pass, by the node stopping or
  falling silent, carries on from where it stopped instead of from the start.
- A node marks every packet it sends with the DiffServ class LE (bulk, gives
  way to other traffic), so a queue that sorts by class lets an interactive
  session through during a transfer. `--dscp` (`dscp`) chooses another class
  or `none`.
- `ssync --bwlimit=RATE` holds the files of one command to a rate (KiB per
  second, or `1.5m`), whether they are sent or fetched: a get carries the limit
  to the peer in the new RATE_LIMIT request field. The node's own cap still
  applies, and other queued files go ahead while a limited one waits.
- `ssync` has rsync's output options: `--progress` (`-P`) draws a meter per
  file with bytes, percent, rate and time left, `-h` shows human-readable sizes
  (exact bytes otherwise; help is `--help`), plus `-v`, `-q` and `--stats`. A
  send with `--progress`, `--stats` or `--wait` follows each file to its end
  and reports its outcome in the exit status.
- A node needs only `--peer`: `inbox/` and `outbox/` are created under
  `~/ssync` (`--root`, `$SSYNC_ROOT`), so one node's outbox flows to the other's
  inbox. The outbox is also what the peer browses: `--allow-browse` and
  `--allow-delete` (both on) say what it may do there. `--incoming` is now
  `--inbox`, and the peer's port defaults to 9000. There is no separate export
  directory.
- `--allow-anywhere` (off by default) makes absolute paths work, as in
  `ssync :/var/log/syslog .` and `ssync patch.bin :/opt/app/`, reaching any
  file the peer's node can read or write. Both nodes must allow it. A file
  sent to an absolute path is verified in the inbox and then moved into place.
- DELETE and TAKE requests now work. A take removes the file only after the
  requester has confirmed its copy and only if the file has not changed. A node
  refuses both with `--no-allow-delete`.
- Removed: `ssync send`, `ssync receive`, `ssync server`, the receive-only
  `ssyncd`, the `ssync SRC host:path` sync and its `[send]`, `[receive]`,
  `[sync]` and `[server]` config sections, and the fault-injection options
  (use the lab's netem link). Config files now have `[node]`, `[monitor]` and
  `[global]`. Scripts that drove the removed commands are gone, as is the
  traffic-emulation guide the lab replaced.
- Shorten the README to an overview and move its detail into a documentation
  set under `docs/` (getting started, installation, nodes, sending, outcomes,
  recovery, development). The same pages build as a Sphinx site, with a
  `.readthedocs.yaml` for Read the Docs.
- Wire format version 2 (version 1 is rejected): add a REQUEST frame with
  request tokens and result codes, and name the checksum algorithm and digest
  size in METADATA. File-info queries now use REQUEST instead of a METADATA
  frame with a magic filename. DELETE and TAKE are reserved and refused.
- Harden the node: an error while handling one datagram no longer stops its
  receive loop; stopping no longer hangs while a request waits for a sending
  slot; a send-only node refuses uploads at once; failed automatic listings back
  off; the outbox skips files modified in the last 2 s (`outbox_settle_s`),
  forgets deleted files, and does not retry a file too large to send.
- Fix the outbox on real links: files whose open-loop passes ran out while
  nobody was listening are offered again when the link becomes two-way; the
  outbox hands the session at most 16 files (and half its byte allowance) at a
  time, so "get now", listings and `push --now` go ahead of a long queue instead
  of waiting for a slot; a file dated ahead of the clock is sent once it stops
  changing; a damaged outbox record no longer stops the node; a client that may
  not use the control socket gets a plain error.
- `ssync bench` keeps its receive measurement to about 256 MB of temporary
  files at a time and takes `--scratch-dir`; a node refuses a control-socket
  directory owned by another user; an unresolvable peer name is a plain error
  (exit 1) instead of a traceback.
- Monitor: the header shows the current data rate (new file data arriving,
  and DATA going out when attached to a node with `--node-port`), and a
  "Recently finished" panel keeps each file that ended while the monitor was
  open with its result, duration and average rate. Listing replies, which
  answer this node's own requests, are no longer shown as transfers. The beacon
  lights now follow the link's own beacons, so they blink on an idle link too.
  When the monitor's live-update socket cannot be opened it says why in the
  header, takes over a socket a dead monitor left behind, and picks the socket
  up when another monitor closes. A socket path too long for a Unix socket is
  named as such by the monitor, the receiver's log and `ssyncd`.
- Listings no longer starve behind file data. A listing reply always goes ahead
  of files (one asked for "now" also goes ahead of an automatic refresh), where
  an automatic refresh used to queue behind every file already being sent and
  time out. A listing its requester gave up on is dropped at both ends, and one
  left partly received is dropped at restart, instead of staying counted as an
  incoming transfer for a day.
- `max_data_rate_bps` is now met: a sender held back by the pacer is credited
  for late wake-ups (up to 10 ms), which used to be discarded and left the
  rate about 12 % under a 20 Mbit/s cap and 36 % under a 100 Mbit/s one. Credit
  saved while nothing is being sent is still limited to one chunk.
- A sender sizes its socket send buffer from `max_data_rate_bps`: about 20 ms
  of data, at most 4 MB (with no cap, 4 MB), and never less than the kernel
  default. With that default (about 90 packets on Linux) a fast link was held
  well below its rate: over Wi-Fi a node sent at about 300 Mbit/s where the
  same link carries twice that. A slow link keeps the small default, so little
  is queued ahead of a control frame.
- `ssync :PATH DEST` works from any directory when the node was started with a
  relative `--root`; the node now reports its inbox and outbox as full paths.
- Fix problems found running two nodes over the netem lab link: after a 20 s
  outage mid-file, a 40 MiB outbox file never completed (each retry hit the
  64-round repair limit and started again from nothing under a new transfer
  ID). Nodes now repair without a round limit by default
  (`--max-repair-rounds`), and outbox retries resume under the same transfer
  ID, sending only what the peer asks for; a node stopping no longer marks its
  outbox files cancelled. A file cancelled by its sender is now dropped by the
  receiver: the sender sends a new result code, CANCELLED (8), where before the
  receiver kept asking for the whole file over the uplink.
- Keep the outbox moving when the peer goes quiet: a file that has never been
  sent now goes ahead of repeat passes of earlier files, and when every outbox
  slot is held by a file waiting to be replayed, the one held longest ends as
  sent-unconfirmed so the next file can go out; it is repeated later under the
  same transfer ID.
- For testing, an open-loop send can repeat: `--open-loop-passes N` (0 repeats
  until interrupted) sends each file again under the same transfer ID. In the lab
  an open-loop trial now repeats until the receiver has the whole payload or the
  trial times out (`--no-open-loop-repeat` restores one pass); cycles are
  unchanged. The default outside the lab is still one pass.
- A digest the caller already has is reused for any checksum type, not only
  SHA-256.
- Repeat unconfirmed outbox files: on a one-way link a node sends each file up
  to `--open-loop-passes` times (10), `--pass-interval-s` apart, under one
  transfer ID so the receiver accumulates chunks across passes; progress
  survives a restart.
- Run the lab's two sides as nodes by default (`--no-nodes` restores the separate
  workers): one port each, node beacons, uplink, and requests over the impaired
  link. The dashboard lists the spacecraft's files and fetches one now (F9).
- An automatic listing refresh no longer pre-empts the files going down; only a
  listing asked for "now" (an operator's `ls`) does. A file with nothing left to
  send is never held back by a higher-priority one.
- Add systemd units (single and templated, `Type=notify`, hardened) and a
  supervisord program for `ssync node`, with sysusers/tmpfiles snippets and an
  example `/etc/ssync/node.toml`. `ssync node run --config FILE` reads one
  explicit file; `--control-group` lets a group use the control socket; exit
  status 1 means retry and 2 means a configuration error.
- Add `ssync node`: an always-on node for one end of a direct link, with an
  incoming directory, an export directory, and an outbox that is streamed to
  the peer with no client attached. Local clients drive it over a private
  control socket (`ssync node status | ls | get | cancel | queue | push`), and
  `ssync monitor --node-port` shows the peer's files with get-now and cancel.
- Make the whole-file checksum selectable (`--checksum-type sha256|crc32|none`).
  Hash files while sending them so the first byte leaves at once (`--hash-first`
  restores hashing beforehand). Send per-block CRC-32s so a failed whole-file
  check resends only the damaged blocks. Add `ssync bench` to measure hashing
  and packet speed on target hardware.
- Beacon the peer every two seconds on an idle link.
- Add requests between linked nodes: list the peer's export directory, get a
  file from it (optionally "now", pre-empting the file in progress, which
  then resumes), cancel a file the peer is sending, and see the peer's send
  queue. Listings travel as verified transfers. Once a link is two-way a node
  can fetch its peer's listing automatically. A node drops datagrams from
  anyone but its configured peer.
- Add a node endpoint that sends and receives files over one UDP port, so two
  nodes can exchange files in both directions at once. Feedback for incoming
  files is charged to the outgoing rate budget, so it goes ahead of file data.
- BEACON now describes the node: a persistent node ID, capability flags, peer
  age and the number of files being sent.
- Refuse transfers with a reason (not permitted, too large, busy, superseded)
  instead of dropping them silently; senders end refused transfers at once
  with outcome `refused` or `superseded`.

- Keep receive cost flat as received ranges fragment: look up duplicates by
  bisection, check completeness from the received count, build each repair
  window from only the lowest holes, and save a large journal less often.
- Report a failed socket send as `network_error`, and an unexpected sender
  session error as `failed`; both were reported as `source_changed`. Print the
  outcome in the `ssync send` text line.

- Bound outage replay: a file starts at most one replay pass per
  `--uplink-repeat-after-s` and `--uplink-max-repeat-passes` (default 3) passes per
  outage, then ends as `sent_unconfirmed`. A send to a receiver that stops
  answering no longer runs, and retransmits, forever. 0 keeps unlimited replay.
- Let a changed file replace an incomplete transfer of its older version on the
  receiver: at once when its source time is newer, otherwise after the older
  transfer has been idle for `transfer_inactivity_timeout_s`. Previously the new
  version was ignored for up to `incomplete_retention_s` (24 hours).

- Reuse transfer IDs and receiver paths across open-loop cycle passes so chunks
  accumulate. Prepare upcoming payloads and verify received files in the background
  to remove waits between sends.

- Make the lab's Open-loop harsh profile disable feedback at both endpoints;
  add LEO harsh for the same impairments with feedback and live mode switching.
- Keep original DATA flowing on uplink loss and replay unconfirmed retained files
  after a prolonged outage, with peer-wide detection and recovery hysteresis.

- Make Stop cycle cancel all active trials and background repairs. Add Stop transfer
  (F8) for manual work, release receiver repair credit, reject late packets, and
  retain completed files and the running lab. Track cancellations separately from failures.

- Stream repairs alongside original DATA and across file boundaries through one
  persistent, paced sender session. Add bounded priority and deterministic 5%/10%
  byte-weighted comparison policies, retaining the legacy switch.
- Age optional primary progress metadata before requesting holes; share repair
  credit, RTT estimates, feedback serialization and emission budgets across files.
- Overlap lab trials after primary EOF, preserve independent terminal verification,
  and expose primary/repair activity, queue age and shared credit in the dashboard.

- Remove exponential backoff from ground repair requests; de-duplicate whole
  queued/active requests on the sender and retain completed requests for 1 s.
  Keep genuine loss retryable and do not charge duplicate requests to repair budgets.

- Adapt repair retries to measured response delay and variation, retime pending
  holes with return-queue protection, and show the current timeout in the TUI.
- Scale the repair window from bandwidth and feedback delay, with live lab link
  hints, receiver measurements, a bounded window, and a TUI window readout.
- Keep feedback packets and emission bursts small as the window grows; retain
  fixed-window comparison switches and allow for slow feedback serialization.
- Keep destination reservations through batch repair result accounting; retire
  queued work from a different source before replacing the same destination.
- Commit hash-mismatch results before deleting staging, and retain retryable
  state across terminal journal failures and receiver restarts.
- Bound congested metadata retries by feedback/confirmation deadlines; interrupt
  forward pacing when a receiver terminal status arrives without losing its outcome.
- Run checksum queries in the bounded verification worker, preserve correlation,
  and reject stale file snapshots after clear or replacement.
- Transfer files with pre-epoch mtimes without unsigned-field encoding failures;
  omit unrepresentable optional mtimes and avoid unsafe timestamp-only skips.
- Preserve top-level symlink names, exclude the configured sync state and temporary
  files from payload plans, and count valid hidden payloads in monitor totals.
- Pipeline bounded, non-overlapping repair requests, retire batches by exact
  received chunk indexes, and repeat only remaining holes at the adaptive retry interval. Keep
  pipelined STATUS payloads within 1,200 bytes and retain a serial comparison mode.
- Allow 64 repair rounds by default to account for packetized feedback while
  preserving explicit repair-round and time limits.
- Await active batch repairs before reporting success, retain queued work during
  worker shutdown, and share per-destination DATA pacing across forward/repair sends.
- Wait for terminal confirmation after the last allowed repair round, with a
  bounded confirmation phase and cancellable paced repair deadlines.
- Retry transient finalization preparation failures; hash staging and uncached
  existing files outside the receive lock while preserving clear/publication ordering.
- Preserve the configured live monitor socket when clearing received payloads,
  including sockets nested inside the output directory.
- Add `ssync lab`: rootless two-network tc/netem testing with a unified Textual
  dashboard, transfer monitoring, sender/receiver logs, editable link forms, and
  outage controls. Optional tmux/tab layouts and headless trials are supported.
- Acknowledge live bandwidth, one-way delay, and packet-loss changes; retain
  effective settings, control history, file-hash verification, and run artifacts.
- Coordinate lab startup and cleanup; the default dashboard needs no tmux.
- Expose independent jitter and corruption controls and all active netem options;
  distinguish pending data from holes and label cumulative backfills accurately.
- Default `ssync lab` to the clean profile; LEO impairments require explicit selection.
- Switch both link directions between profiles from the dashboard during a transfer;
  synchronize forms, retain outages, and clear previous netem impairments on Clean.
- Follow live downlink bandwidth with automatic sender pacing instead of a fixed
  4 Mb/s default cap; account for headers, expose explicit caps, and record rate changes.
- Select random payloads from 1 KiB to 256 MiB or a nested-folder trial in the
  dashboard; cache generated data and verify each trial's file paths and hashes.
- Repeat all payload sizes and the nested-folder test until stopped, with cycle
  progress, per-trial verification, live link controls, and graceful cycle stopping.
- Retry cancellable DATA/repair sends under delayed-link queue pressure; skip
  congested optional control sends and scale default trial budgets to slow links.
- Compact lab buttons, inputs, and selectors to single rows and reduce Apply
  button widths while retaining mouse and keyboard controls.
- Preserve final backfill counts when transfers finish between monitor updates,
  including delayed completion events and counter resets.
- Replace grouped hole-map cells with one colored pixel per DATA chunk;
  page through large files or follow the latest arrival without changing scale.

- Isolate receiver control/recovery state in `.ssync-state/`; reject reserved
  payload names and use directory-relative no-follow filesystem operations.
- Verify existing-file hashes, preserve pending finalization through process
  interruption, validate DATA lengths, and prevent duplicate overwrites.
- Bound receiver admission/retention, reject same-path concurrent transfers,
  enforce a single writer per root, and surface startup/worker failures.
- Replay buffered data across resumed transfer IDs; contain malformed control
  frames and iterate bounded repair ranges.
- Distinguish verified completion from unconfirmed open-loop transmission; wait
  for empty-file feedback, stop on early terminal status, and fail unreadable
  batches rather than silently reporting success.
- Require relevant STATUS for automatic repair discovery; beacons are liveness only.
- Use consistent 1200-byte payload defaults and loopback daemon binding; make
  checkout tuning opt-in through `ssync.example.toml`.
- Repair profile selection, return-traffic capture, emulation hash validation,
  lab ownership checks, and configurable Python/Rust test paths.
- Include documented build files in source archives, modernize MIT metadata,
  and expand source/installed-package checks.

### Compatibility notes

`completed` now means receiver-confirmed completion. Open-loop success uses
`outcome=sent_unconfirmed` and `completed=false`, while retaining exit 0 for a
successful local transmission. Automation must inspect `outcome`/entry `status`.
The daemon binds loopback unless explicitly configured otherwise. Active state
moves to `.ssync-state/`; legacy validated journals are imported. Receiver-side
clearing is local and coordinated; the old received-file clear marker is ignored.

### Remaining deployment limits

Linux only; no built-in authentication, encryption, congestion control, FEC, or
flight qualification. Process-restart recovery is tested; power-loss durability
and real-link performance are not claimed. Review the release checklist before
announcing or publishing artifacts.
