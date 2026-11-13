# Send files and directories

The one-shot commands send to a receiver (`ssyncd`) without running a node.

```bash
ssync ./example.bin 127.0.0.1:incoming/example.bin --feedback
ssync -r ./payloads 127.0.0.1:missions/pass-001/ --feedback
ssync -n -r ./payloads 127.0.0.1:missions/pass-001/
ssync -r --include '*.txt' --exclude 'tmp/*' ./payloads 127.0.0.1:incoming/
ssync -r --skip-unchanged --checksum ./payloads 127.0.0.1:incoming/ --feedback
```

## Destinations

`host:path` is UDP addressing, **not SSH**. The legacy `user@host:path` spelling
ignores `user`; it supplies neither login nor authentication. Paths are relative
to the receiver root.

An existing destination file is replaced atomically after verification. Two
transfers cannot own one destination path at once. Different content replaces an
unfinished transfer when its source time is newer, or once that transfer has
been idle for the receiver's inactivity timeout (10 s); otherwise it is ignored
until the active transfer finishes.

## What the rsync-like syntax does not do

The syntax resembles rsync; this is not an rsync replacement. It does not
implement:

- remote deletion
- delta or block comparison
- ownership or permission preservation
- symlink preservation
- empty-directory creation

Recursive sending follows source file symlinks to their contents but does not
recurse into symlinked directories. The receiver rejects path traversal and does
not follow symlinks.

## Feedback or open loop

By default the sender discovers feedback only from a valid matching transfer
STATUS from the destination host. Beacons indicate liveness, not repair support.
Use `--feedback` or `--no-feedback` for reproducible behaviour.

Open-loop directory sync repeats the file set for ten rounds by default. Use
`--open-loop-max-rounds 1` for one pass or `0` for continuous sending. A local
`.ssync-open-loop-state.json` tracks ordering and retransmission counts.
Repetition improves the chance of delivery but cannot prove the receiver got the
bytes. Sync excludes its state file and its temporary write file from the
payload, including when the source is the current directory.

For testing, `ssync send --no-feedback --open-loop-passes N` sends each file `N`
times under one transfer ID (`0` repeats until interrupted), so a receiver can
complete a file from several lossy passes.

On a feedback-enabled link, losing the return path keeps new DATA moving and
replays unconfirmed files after 30 seconds of silence, up to three spaced passes
per file by default. See [uplink handling](streaming-repairs.md#uplink-loss-and-open-loop-replay).

## Rate, packet size and checksums

`--max-data-rate-bps` caps the DATA payload bits sent to each destination by the
command, counting new data and repairs together. It excludes protocol and
network headers and control packets. Idle credit is limited to one DATA chunk.
The default DATA payload is 1200 bytes; the packet must fit the path MTU.

Each file is checked end to end with SHA-256 by default.

| Option | Effect |
|---|---|
| `--checksum-type crc32` | Cheaper check |
| `--checksum-type none` | No whole-file check; trusts the link's own integrity |
| `--hash-first` | Hash before sending instead of while sending. The first byte waits, but a receiver that already has the file confirms it before any data moves |

A file over 4 MiB also carries per-block CRCs, so a failed check resends only
the damaged blocks. Run `ssync bench` on the target machine to see how fast it
hashes and moves packets at your chunk size.

Do not modify source files while they are being sent. `--checksum` detects
unchanged files by content; skipping on size and mtime alone is a heuristic.
