# Space Sync (`ssync`)

Space Sync is an **experimental UDP file-transfer tool for controlled asymmetric
and intermittent networks**. It supports open-loop sending without a return
path, sparse feedback-assisted repair, receiver restart recovery, and an optional
local transfer monitor. It is intended for protocol experimentation and testing,
not flight-qualified or production-critical delivery.

The transport has no third-party runtime dependencies. The optional ground
profile adds Textual for the monitor. Both profiles include `ssync` and `ssyncd` and
can send or receive. The supported runtime is **Linux, Python 3.13 or 3.14**.

There is no built-in authentication, encryption, congestion control, or FEC.
Use a private, access-controlled network or authenticated encapsulation; do not
expose the receiver directly to the public Internet. SHA-256 checks file bytes;
it does not authenticate a peer. Keep the receiver root private to its service
user, and use a directory containing only data managed by ssync.

## Try a verified transfer

From a checkout of this repository, install into an isolated environment:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install '.[ground]'
mkdir -p demo-output
chmod 700 demo-output
```

In one terminal, start the receiver (loopback is the default):

```bash
.venv/bin/ssyncd --root-dir ./demo-output --bind-port 9000
```

In a second terminal, create a sample and transfer it with simulated loss:

```bash
.venv/bin/python -c 'from pathlib import Path; Path("example.bin").write_bytes(b"space-sync-demo" * 8192)'
.venv/bin/ssync send ./example.bin --dest-host 127.0.0.1 --dest-port 9000 \
  --feedback --chunk-size 1200 --max-data-rate-bps 1000000 \
  --drop-every-nth-data 5 --json
sha256sum example.bin demo-output/example.bin
cmp example.bin demo-output/example.bin
```

Expect `"outcome": "verified_complete"`, `"completed": true`, and identical
hashes. Stop the receiver with Ctrl-C. To inspect transfers while it is running:

```bash
.venv/bin/ssync monitor --output-dir ./demo-output
```

The Textual monitor supports Up/Down or j/k to select a transfer, r to reset
repair counters, x twice within three seconds to request a receiver clear, and
q to quit. The transfer table scrolls, and the chunk bitmap adapts to the terminal.
Each pixel represents one DATA chunk; Earlier/Later page through large files,
and Follow latest returns to the most recent arrival.
The header shows the current data rate: new file data arriving, and DATA going
out when the monitor is attached to a node. Files that end while the monitor is
open stay in the Recently finished panel with their result, duration, and
average rate.

On a second host, explicitly bind the receiver to an address on the controlled
network and use that address as `--dest-host`. UDP return traffic uses the sender's
advertised ephemeral reply port; account for it in network policy and captures.

## Local link lab

From a checkout, start everything with:

```bash
uv run ssync lab
```

Streaming repairs keep missing chunks moving alongside new files. The lab cycle
starts its next payload after the previous first pass, while older trials finish
repairs and verification. Use `--no-streaming-repairs` for the legacy comparison,
or `--repair-policy weighted --repair-share .05` for a 5% repair share. See
[streaming repairs](docs/streaming-repairs.md) for scheduling and budget details.

The Textual dashboard shows transfer progress, the chunk bitmap, sender/receiver
logs, and live link controls in one terminal. It uses real Linux `tc/netem`
between two isolated networks:

```bash
ssync lab
ssync lab ./example.bin --profile leo_stressed
```

No sudo is required on hosts that allow unprivileged user/network namespaces.
Ubuntu's restricted namespace policy may require the documented
[one-time lab permission](docs/local-lab.md#ubuntus-one-time-namespace-permission).
The lab sets up the networks and receiver automatically. Click **Send trial** to
send. Edit bandwidth, delay, jitter, packet loss, and corruption for either
direction and click its **Apply** button; **Both off**, **Return off**, **Restore**, and **Reset link**
buttons control outages and recovery while the transfer runs. Each trial
verifies SHA-256 and saves settings, logs, and results in `artifacts/lab-*/`.
The ground extra supplies Textual; tmux is not needed for the default dashboard.
F4 focuses link controls, F5 sends a trial, and F12 stops the lab. The earlier
layouts remain available with `--layout tmux` or `--layout tabs`.

The default `clean` profile has no added delay, jitter, loss, or corruption.
Use the dashboard's **Profile** selector and **Apply profile** to switch both
directions live, or choose `--profile leo_nominal` at startup. In that profile,
loss, corruption, and jitter are independent settings; setting loss to zero
leaves the other two active.

Sender pacing follows the selected downlink bandwidth, including live changes.
Use `--rate-bps` only when you want a separate sender payload cap. The receiver
shows useful file throughput, which excludes headers and repair overhead.
Repair retries adapt to measured response delay and jitter; the TUI shows the
current timeout. Ground requests repeat without exponential backoff; the sender
de-duplicates identical queued, active, and recently serviced requests.
Use `--no-adaptive-repair-timeout` for a fixed-floor comparison.

The **Payload** selector (F6) offers random files from 1 KiB to 256 MiB, a random
size each trial, and a nested-folder test with five files. Pick a payload and
press F5 to send it. Files are generated on demand; each trial records verification
of its selected bytes and paths.

Click **Start cycle** or press **F7** to loop through all six sizes and the nested
folder test until stopped. Open-loop repeats fill holes in the original transfer,
and verification runs while the next payload sends. Link controls remain live. **Stop cycle** cancels all active transfers and stops automatic sends.
**Stop transfer** (F8) cancels active manual work. Both keep the lab running;
**Stop lab** exits the lab. Every trial retains its
verification result and cycle position.

Trial time limits adapt to payload size and link speed by default. Use
`--timeout SECONDS` for a fixed limit.

For an automated run without tabs:

```bash
ssync lab --headless --profile leo_stressed --size-mib 1
```

See [local and two-laptop testing](docs/local-lab.md) for custom burst-loss
patterns, controls, cleanup, and matching tests over a physical network.

## Choose space or ground installation

```bash
python3 -m pip install '.[space]'   # no third-party runtime dependencies
python3 -m pip install '.[ground]'  # adds Textual for the monitor
```

A plain install is minimal, like `space`. Running the monitor without Textual reports
how to install the ground extra. The project does not yet designate a public
package-index release channel. Use a reviewed checkout or the exact artifact
from an announced release; do not infer package-index ownership from the name.

Build with Make and uv:

```bash
make wheel
make wheel DIST_DIR=artifacts/dist BUILD_FLAGS=--offline
```

The offline build needs cached build dependencies. The wheel and source archive
are placed in the chosen directory; the wheel is built through the source
archive. To install a local wheel without an index:

```bash
python3 -m pip install --no-index './dist/ssync-0.1.0-py3-none-any.whl[space]'
```

Ground installs additionally need Textual and its dependencies, either from an index
or a prepared local wheelhouse. Make and uv are not needed on the target host.

## Send files and directories

```bash
ssync ./example.bin 127.0.0.1:incoming/example.bin --feedback
ssync -r ./payloads 127.0.0.1:missions/pass-001/ --feedback
ssync -n -r ./payloads 127.0.0.1:missions/pass-001/
ssync -r --include '*.txt' --exclude 'tmp/*' ./payloads 127.0.0.1:incoming/
ssync -r --skip-unchanged --checksum ./payloads 127.0.0.1:incoming/ --feedback
```

`host:path` is UDP addressing, **not SSH**. The legacy `user@host:path` spelling
ignores `user`; it supplies neither login nor authentication. Paths are relative
to the receiver root. Existing destination files are atomically replaced after
verification. Two transfers cannot own one destination path at once. Different
content replaces an unfinished transfer when its source time is newer, or once
that transfer has been idle for the receiver's inactivity timeout (10 s);
otherwise it is ignored until the active transfer finishes.

The syntax is rsync-like; this is not an rsync replacement. It does not implement
remote deletion, delta/block comparison, ownership/permission preservation,
symlink preservation, or empty-directory creation. Recursive sending follows
source file symlinks to their contents but does not recurse into symlinked
directories. Receiver path traversal and symlink following are rejected.

By default the sender discovers feedback only from a valid matching transfer
STATUS from the destination host. Beacons indicate liveness, not repair support.
Use `--feedback` or `--no-feedback` for reproducible behavior.

Open-loop directory sync repeats the file set for ten rounds by default. Use
`--open-loop-max-rounds 1` for one pass or `0` for continuous sending. A local
`.ssync-open-loop-state.json` tracks ordering/retransmission counts. Repetition
improves the chance of delivery but cannot prove the receiver got the bytes.
For testing, `ssync send --no-feedback --open-loop-passes N` sends each file `N`
times under one transfer ID (`0` repeats until interrupted), so a receiver can
complete a file from several lossy passes.

Sync excludes its configured state file and its temporary write file from payload
selection, including when the source is the current directory.

## Run a node on each end of a link

A node is the always-on side of a direct link: one spacecraft and one ground
station, each running `ssync node run` with the other as its peer. Each uses one
UDP port for files in both directions.

```bash
ssync node run --peer ground.example:9000 --incoming /data/uplink --export /data/store --outbox /data/downlink --max-data-rate-bps 200000000
```

```bash
ssync node run --peer craft.example:9000 --incoming /data/downlink
```

- `--outbox` is the default behaviour: everything in it is sent to the peer,
  oldest first, with no client attached and no return path needed. With no
  confirmation (a one-way link), each file is sent again every
  `--pass-interval-s` (30 s), up to `--open-loop-passes` (10) times, under one
  transfer ID so each pass fills the holes the last one left. When the link
  becomes two-way, unconfirmed files are offered again, so files sent while
  nobody was listening are not lost. A confirmed file is sent again only when
  it changes. A file that ends incomplete, or is interrupted by the node
  stopping, is retried under the same transfer ID, so the peer keeps what it
  has; while the peer is answering, a retry sends only what it asks for.
- A node keeps repairing a file for as long as the peer asks for chunks
  (`--max-repair-rounds`, default 0: no limit), so a long outage mid-file is
  recovered in one go rather than in a series of retries.
- `--incoming` accepts files from the peer; without it the node only sends.
- `--export` lets the peer list and fetch files; without it those requests are
  refused. Only the configured peer is listened to.
- Once the link is two-way, a node fetches its peer's listing automatically.

From either end, talk to the local node:

```bash
ssync node status
ssync node ls logs
ssync node get logs/pass-0042.bin --now
ssync node push command.bin --as cmds/command.bin
```

`get --now` pre-empts whatever the peer is sending, which then resumes where it
stopped. `ssync node cancel PATH` stops a file the peer is sending, and
`ssync node queue` shows what it has in flight. On the ground,
`ssync monitor --output-dir /data/downlink --node-port 9000` adds the peer's file
list to the monitor: `g` gets the selected file now, `c` cancels the selected
incoming file. Settings can also go in a `[node]` config section.

To run a node as a system service under systemd or supervisord, see
[Running a node as a service](docs/deployment.md#running-a-node-as-a-service).

The `send`, `receive`, `ssyncd` and sync commands still work as before, without
a node.

## Outcomes and automation

`--json` reports an explicit per-transfer `outcome`:

| Outcome | Meaning |
|---|---|
| `verified_complete` | Matching receiver terminal confirmation received |
| `sent_unconfirmed` | Local open-loop transmission finished; remote delivery is unknown |
| `incomplete` | Feedback timed out or transfer work remains |
| `hash_mismatch` | Receiver reported an integrity failure |
| `refused` | Receiver will not take the file; `reason` says why (`not_permitted`, `too_large`) |
| `superseded` | A newer version of the same path replaced this transfer on the receiver |
| `source_changed` | Source file changed or became unreadable during the send |
| `network_error` | Local socket refused the send (interface down, destination not permitted) |
| `failed` | Local file operation failed in a sync batch, or the sender stopped on an internal error |
| `cancelled` | Transfer interrupted |

`completed` is true only for verified transfer completion. Exit 0 means the
requested local operation succeeded (including **unconfirmed** open-loop sending
or a dry run); exit 1 means an incomplete/failed batch; exit 2 indicates invalid
arguments/configuration or a command error; interruption returns 130 for sending.
A receiver startup failure returns nonzero. A batch summary's `success` describes
the requested operation, not universal remote delivery. Skipped unchanged and
dry-run entries have their own `status`; inspect that before inferring delivery.
Batch summaries wait for active repair work to finish or stop; queued or running
repairs cannot silently disappear from incomplete counts.

`--max-data-rate-bps` caps aggregate DATA payload bits sent to each destination
by the command, including simultaneous forward traffic and repairs. It excludes
protocol/network headers and control packets. Idle credit is limited to one
DATA chunk; time a sender loses to a late wake-up is made up, to at most 10 ms
of data at once. Reaching a repair-round limit stops further repairs but still allows
a bounded wait for receiver confirmation, subject to the overall feedback time limit.

Each file is checked end to end with SHA-256 by default. `--checksum-type crc32`
or `none` trades that for less CPU; `none` trusts the link's own integrity.
Files are hashed while they are sent, so the first byte leaves at once;
`--hash-first` hashes before sending instead, which lets a receiver that
already has the file confirm it before any data moves. A file over 4 MiB also
carries per-block CRCs, so a failed check resends only the damaged blocks.
Run `ssync bench` on the target machine to see how fast it hashes and moves
packets at your chunk size.

Do not modify source files while they are being sent. `--checksum` performs
content-based unchanged detection; size/mtime-only skip decisions are heuristic.
Receiver `COMPLETE` short-circuiting always requires a content hash or a verified
cache entry whose inode, size, mtime, and ctime remain unchanged.
The wire format uses unsigned timestamps. Source mtimes outside that range are
omitted, so file bytes still transfer but that optional timestamp is not preserved.
File-info replies use zero for unavailable mtimes; timestamp-only unchanged checks
always resend those files. `--checksum` can still identify unchanged content.

## Recovery and limits

Payloads and internal state have separate namespaces. The reserved
`.ssync-state/` directory holds the journal, staging files, administrative clear
request, and receiver lock. Names beginning `.ssync` and internal staging names
cannot be received as payloads, including in subdirectories.

Incomplete and finalizing transfers remain journaled. Complete bytes are hashed
and atomically published while staging is retained through the journal commit.
A restart can resume full or partial transfers, including after transfer-ID
changes. Recovery covers process interruption, **not a power-loss durability
guarantee**. Legacy root-level journals/parts are imported with path validation;
retain a backup before upgrading and remove old migrated artifacts only while
the receiver is stopped. No legacy root-level clear marker is consumed.

Only one receiver can own a root. Default admission limits are 64 active
transfers, 8 GiB per file, and 32 GiB aggregate active staging allocation.
Incomplete transfers expire after 24 hours without activity. Set the corresponding
`--max-*` and `--incomplete-retention-s` options for the intended contact schedule.
Published files are not covered by staging quotas; operators manage total disk
capacity and retention. `--keep-part-files-on-complete` retains debug hard links
and can consume storage; do not modify those files independently.

The monitor's double-confirm clear command queues a local request for the running
receiver. It no longer deletes files independently. If the receiver is stopped,
the request is applied when it next starts. This deliberately clears **all payloads**
in the root; use a dedicated directory. An existing monitor socket is not replaced
by a second monitor. Remove a stale socket only after verifying no monitor owns it.
Clearing payloads preserves the configured live monitor socket and its updates.

## Configuration, diagnostics, and testing

Configuration loads from `~/.config/ssync/config.toml`, then `~/.ssync.toml`, then
`./.ssync.toml`; CLI arguments take precedence. The checked-in
[ssync.example.toml](ssync.example.toml) is opt-in and does not silently tune a
checkout. Start with the same defaults from source or an installed wheel:
1200-byte DATA payloads, loopback binding, and no sender rate cap unless specified.
Use explicit pacing for a real link; packet size must fit the actual path MTU.

```bash
ssync --version
ssync config send
ssync config server
uv sync --locked --dev
uv run --locked ruff check .
uv run --locked mypy
uv run --locked pytest -q
uv run --locked python scripts/run_loopback_tests.py
```

See the [configuration reference](docs/configuration.md),
[implementation protocol specification](docs/draft-space-sync-transport-00.md),
[deployment guide](docs/deployment.md), and [contributing guide](CONTRIBUTING.md).
For troubleshooting, check bind errors, effective configuration, file permissions,
MTU/rate, and both UDP directions before changing repair timing.

[Traffic emulation](docs/traffic-emulation.md) and
[packet capture](docs/tcpdump-debugging.md) tools support disposable Linux labs.
They are not evidence of actual flight performance. Record revision, conditions,
receiver hashes, repeated trials, and resource measurements for published results.

The lab's `open_loop_harsh` profile disables feedback; `leo_harsh` keeps feedback
under the same impairments. On a feedback-enabled link, losing the uplink keeps
new DATA moving and triggers replay of unconfirmed files after 30 seconds of
silence, up to three spaced passes per file by default. See [uplink handling](docs/streaming-repairs.md#uplink-loss-and-open-loop-replay).

## License

[MIT](LICENSE), copyright 2026 Dan CaJacob.
