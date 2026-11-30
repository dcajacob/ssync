# Streaming repairs

Streaming mode uses one sender session per destination. Its feedback reader stays
active while a single paced DATA writer sends original chunks and repairs.
A file's first pass can finish while that file still has repairs or checksum
verification outstanding. The next file may start at that point.

```sh
uv run ssync lab --streaming-repairs
uv run ssync lab --streaming-repairs --profile leo_harsh
uv run ssync lab --streaming-repairs --repair-policy weighted --repair-share .05
uv run ssync lab --streaming-repairs --repair-policy weighted --repair-share .10
uv run ssync lab --no-streaming-repairs  # comparison with the older sender
```

The node daemon (`ssyncd`) always uses streaming sessions. The receiver only
applies streaming rules when it receives a valid progress TLV (`PRIMARY_FRONTIER`),
so older senders retain their existing behavior. The version 2 wire format uses
six frame types (`METADATA`, `DATA`, `REQUEST`, `STATUS`, optional `FEC`, `BEACON`).

## DATA scheduling

The default priority policy serves at most 16 repair chunks while original DATA
is ready, then guarantees one original chunk. Repair contexts rotate after each
16-chunk quantum. Neither an idle repair queue nor an idle original queue wastes
the other class's capacity.

Weighted mode uses deterministic byte accounting. A share of `.05` reserves 5%
for repairs while both classes are ready; `.10` reserves 10%. Accounting includes
DATA framing and the lab's Ethernet/IPv4/UDP overhead (74 bytes per DATA chunk).
Unused share is not banked. Weighted mode is useful for comparison when strict
repair priority could delay a large new file.

Identical whole requests remain claimed from admission until their last repair
chunk is sent, including time spent queued or waiting between scheduling quanta.
A one-second recent-request cache starts at service completion. Partial,
cancelled, or failed service releases the claim. Different requests may overlap;
there is no sender per-chunk deduplication table.

## Safe progress and shared return capacity

`PRIMARY_FRONTIER` metadata (type 5) contains exactly one network-order unsigned
32-bit exclusive original cursor. Zero advertises streaming support. The total
chunk count advertises the end of the original pass. Empty files naturally have
zero chunks; a recovery-only pass advertises the total immediately.

The sender piggybacks progress on normal periodic metadata (10 seconds by
default). It sends urgent metadata at natural EOF and repeats that metadata at
`feedback_wait_s` while the transfer is awaiting confirmation. EOF is never
published because of cancellation or an exception.

The receiver requests holes only behind progress that has aged for 500 ms. It
samples the higher of observed DATA progress and advertised progress on its
50 ms timer. Repeated or regressive advertisements do not restart that timer.
A pause does not expose the unsent tail. An EOF marker or an out-of-order final
chunk does not bypass the grace period. A fully received file proceeds to
checksum verification immediately.

Files from one sender host share adaptive repair-window credit, measured delay,
and the virtual return-link serialization queue. Reply ports remain independent
routing details. Admission can refill a partially free window. Each peer emits
at most eight repair STATUS packets per 50 ms tick, each at most 1200 bytes.
Retries use the measured delay without exponential backoff. Other return control
frames are included in serialization estimates. Waiting contexts receive matching
liveness control on a 20-second schedule. A file still receiving its original
pass uses a two-second heartbeat, with a shared peer cap of four beacons per second.

## Lifetime and budgets

Sessions admit up to 64 live files and 32 GiB of aggregate file sizes, with up to
1024 queued whole repair requests per destination. Admission waits while the
writer continues ready work. A remote path has one live owner. Source device,
inode, size, mtime and ctime are checked before deferred reads. A failed source
check ends that context, preventing repairs from reading a replacement file.

A transfer has independent first-pass and terminal handles. `SendResult.completed`
requires receiver confirmation; open-loop sends use `sent_unconfirmed`.
Terminal results are collected before batch summaries or file resources close.
The existing receiver journals continue to support resumption. Sender sessions
are not durable across process restarts.

In streaming mode the built-in primary time and total-round budgets are unlimited.
Explicit CLI/TOML values remain hard limits across primary and repair phases. A
repair deadline is measured from the first original DATA attempt and never cuts
short the original pass. Round limits count logical requests, once on first
successful service, rather than scheduling slices or duplicate requests.

`max_repair_rounds` separately limits requests that first start after EOF (`0`
/ unlimited in `ssyncd`, `64` in `SenderConfig`, `256` in the lab). At a round limit an already started request may finish;
a hard time deadline or cancellation stops it. A bounded confirmation wait follows
round exhaustion. A transfer waiting after EOF also has a 60-second silence limit,
reset only by its own matching feedback or DATA service. This silence limit is
suspended during automatic uplink-loss operation; explicit time/round budgets
and cancellation still apply.

## Uplink loss and open-loop replay

Feedback health is shared by the destination session. Valid matching receiver
STATUS or BEACON traffic from any live/recent transfer refreshes it. After five
seconds of silence, originals continue and queued repairs are released. After
30 seconds of silence, unconfirmed retained files repeat using their original
transfer IDs, rotating in 16-chunk quanta whenever no new originals are ready.
The receiver's existing chunk map de-duplicates replay DATA. Sources remain
version-checked and count against the same 64-file/32-GiB session limits.

Replay is spaced and bounded. A file starts at most one replay pass per
`--uplink-repeat-after-s`, and at most `--uplink-max-repeat-passes` (3) passes
per outage. One interval after its last pass starts, a still unconfirmed file
ends as `sent_unconfirmed`; an empty file ends when replay first becomes due.
With the defaults, a small file sent to a receiver that never answers ends after
about two minutes. A limit of 0 retains and replays files until feedback
recovers, the transfer is cancelled, or an explicit time budget expires. The lab
uses 0 so cycles can hold files across long outages.

A transient return packet does not re-enable repairs. Matching uplink traffic
must span a two-second recovery hold without another five-second silence.
COMPLETE and HASH_MISMATCH are terminal immediately. Replays stop when feedback
recovers, and the per-outage pass count starts again at the next outage. No
per-chunk sender retry ledger or exponential backoff is added.

`--uplink-loss-timeout-s` (5), `--uplink-repeat-after-s` (30), and
`--uplink-recovery-hold-s` (2) are available on `ssync lab` (and via
`SenderConfig` alongside `uplink_max_repeat_passes` (3) and
`adaptive_feedback`). The repeat threshold must be at least the loss threshold.
`--no-adaptive-feedback` disables this session policy in the lab; the legacy
sender remains a comparison implementation.

Explicit `--no-feedback` or the lab's `open_loop_harsh` profile performs one
unconfirmed pass with tail redundancy. It does not activate automatic outage
replay. `leo_harsh` provides identical link impairments with feedback enabled.

Streaming synchronization does not automatically reopen incomplete files. Explicit
revisit flags request bounded fallback after all live contexts have drained.
Providing only a per-pass round count implies two passes; an explicit zero pass
count wins. Fallback retains hard time/round budgets and source/path ownership.

## Lab cycles

The streaming lab keeps one sender worker alive across trials. A nested-directory
trial finishes its primary phase after all five source files' first passes. The
cycle can then admit its next payload while older trials repair or verify. It
prepares upcoming payloads during transmission and does not wait for receiver
hash checks or impose a delay between passes.

In an explicit open-loop cycle, later passes send the same bytes under the same
transfer ID and receiver path for each unchanged file. The receiver combines
coverage across passes. Each pass still has its own trial result. Returning to
feedback can repair a retained open-loop transfer before subsequent independent
feedback trials. Starting a new cycle gives the payloads new identities.

`sender-NNN.json` and `result-NNN.json` are terminal records. They can appear out of
order. `primary-NNN.json` records first-pass completion and is not a success result.
The dashboard distinguishes primary activity from repairing files and shows the
policy, queue age, and original/repair DATA counters.

**Stop cycle** stops automatic admission and cancels all active trials, including
background repairs. **Stop transfer** (F8) cancels active manual transfers.
The sender releases its files and the receiver stops repair requests and rejects
delayed packets for cancelled trials. Published files and trial results remain.
Both controls keep the lab running; **Stop lab** exits it. With the cycle stopped, **Send trial** is available
when the primary slot is free, even if earlier trials are still repairing.

## Qualification

Historical campaigns using the label `open_loop_harsh` before the protocol-mode
fix exercised **feedback-enabled** harsh conditions, now named `leo_harsh`.
Those archived measurements do not qualify true open-loop operation.

`scripts/qualify_streaming_repairs.py` runs real network namespaces and netem,
using the installed rootless lab helper. It compares legacy, priority, weighted
5%, and weighted 10% over clean, nominal LEO, stressed LEO and harsh profiles.
Each case sends the six random file sizes plus the nested tree. The script saves
input hashes, DATA traces, receiver invariant events and final SHA-256 results
under `artifacts/streaming-qualification-*`.

Utilization while original DATA is ready is assessed separately from sparse
repair tails. A short tail with only one eligible missing chunk cannot fill the
link with useful DATA. Gross utilization alone is insufficient: repeated DATA,
feedback overhead, repair queue age and verified goodput must be considered too.
