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
q to quit. The transfer table scrolls, and the hole map adapts to the terminal.

On a second host, explicitly bind the receiver to an address on the controlled
network and use that address as `--dest-host`. UDP return traffic uses the sender's
advertised ephemeral reply port; account for it in network policy and captures.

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
verification. Concurrent transfers to the same destination path are rejected
until the active transfer finishes.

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

## Outcomes and automation

`--json` reports an explicit per-transfer `outcome`:

| Outcome | Meaning |
|---|---|
| `verified_complete` | Matching receiver terminal confirmation received |
| `sent_unconfirmed` | Local open-loop transmission finished; remote delivery is unknown |
| `incomplete` | Feedback timed out or transfer work remains |
| `hash_mismatch` | Receiver reported an integrity failure |
| `failed` | Local file operation failed in a sync batch |
| `cancelled` | Transfer interrupted |

`completed` is true only for verified transfer completion. Exit 0 means the
requested local operation succeeded (including **unconfirmed** open-loop sending
or a dry run); exit 1 means an incomplete/failed batch; exit 2 indicates invalid
arguments/configuration or a command error; interruption returns 130 for sending.
A receiver startup failure returns nonzero. A batch summary's `success` describes
the requested operation, not universal remote delivery. Skipped unchanged and
dry-run entries have their own `status`; inspect that before inferring delivery.

Do not modify source files while they are being sent. `--checksum` performs
content-based unchanged detection; size/mtime-only skip decisions are heuristic.
Receiver `COMPLETE` short-circuiting always requires a content hash or a verified
cache entry whose inode, size, mtime, and ctime remain unchanged.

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

## License

[MIT](LICENSE), copyright 2026 Dan CaJacob.
