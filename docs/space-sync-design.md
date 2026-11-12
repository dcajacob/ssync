# Space Sync Design Note (Initial Prototype)

## Intent

Space Sync (`ssync`) is a UDP-based transport prototype for mission-specific links with
strong asymmetry and intermittent connectivity. The first capability target is reliable
file delivery with two operating styles:

- open-loop delivery where no return link is assumed
- sparse-feedback repair when a low-rate or delayed return path is available

The prototype is intentionally simple and extensible, not production complete.

The throughput goal is to keep the DATA link full whenever useful transfer or
repair work is available. A lossy return link should not introduce exponentially
growing pauses in ground repair requests. The receiver repeats bounded requests
at its adaptive cadence; the sender de-duplicates identical queued, active, and
recently serviced requests while continuing to service different requests.

## Core Architecture

The transport uses compact binary frames over UDP with a fixed common header and
frame-specific payloads.

### Frame Types

- `METADATA` (`MANIFEST` legacy alias): transfer identity and file metadata
- `DATA`: indexed file chunk
- `STATUS`: receiver summary (`INCOMPLETE`, `COMPLETE`, `HASH_MISMATCH`) and missing ranges
- `BEACON`: optional availability keepalive

### Transfer Model

1. Sender emits `METADATA` one or more times for robustness.
2. Sender emits sequential `DATA` chunks (fixed chunk size).
3. Receiver emits `STATUS(INCOMPLETE)` with missing ranges as needed.
4. Sender retransmits requested ranges as `DATA`.
5. Receiver validates full-file SHA-256 and reports final `STATUS`.

## Why This Fits Asymmetric LEO Links

- No mandatory ACK stream: forward delivery can proceed without uplink.
- Feedback is sparse and range-based: suitable for constrained return capacity.
- Deferred repair is explicit: missing chunks can be repaired in a later contact.
- Chunk-indexed transfer state enables partial progress and deterministic requests.

## Extensibility Hooks

- `MANIFEST`/`METADATA` supports TLV metadata for mission/application-specific fields.
- New frame types can be added without replacing base framing.
- Current chunk-based logic can be extended with optional parity/FEC blocks.
- File mode lays groundwork for stream mode in future revisions.

## Integrity and Reliability Choices

- Reliability primitive: chunk-indexed retransmission.
- Integrity primitive: whole-file SHA-256 verification.
- Current status model avoids per-packet ACK chatter.
- Duplicate and out-of-order data chunks are tolerated.
- Receiver may buffer bounded data before metadata arrival and replay it once metadata is known.
- Feedback mode sender behavior is timer-bounded (`feedback_wait_s`,
  `max_feedback_idle_timeouts`, `max_repair_rounds`) with explicit incomplete
  terminal outcome when no terminal status is received.
- During feedback waits, sender retries `METADATA` on relevant idle windows
  to recover from lost control context in impaired links.
- Sender periodically re-emits `METADATA` during transfer (default every 10s)
  to improve late-join and beginning-of-transfer loss recovery.

## Assumptions

- Links are private/dedicated and fairness with public Internet traffic is out of scope.
- Prototype runs over IPv4 UDP in local tests.
- Receiver transfer state is persisted under the reserved `.ssync-state/` directory so
  incomplete transfers can resume after receiver restart.
- Receiver also emits live local monitor events via Unix datagram IPC
  (`.ssync-monitor.sock` under the receiver root by default). Monitor uses this
  for low-latency updates and beacon strobes, while journal remains bootstrap/fallback.
- Monitor IPC is intentionally local-only; deployments on shared hosts should keep
  receiver roots private so socket path visibility follows directory permissions.
- Receiver treats monitor IPC as best-effort telemetry only: transfer correctness
  does not depend on IPC availability, and journal polling remains the fallback path.
- Receiver attempts stale monitor socket cleanup on send failures associated with
  dead Unix datagram endpoints so monitor restarts can re-bind cleanly.
- One active sender destination per transfer in the current implementation.
- Receiver can correlate repeated logical transfers by manifest signature to continue
  filling existing partial files across changing transfer IDs.

## Operational Timing and Resource Bounds

- Auto-feedback idle demotion defaults to `60s` without uplink activity.
- Sync revisit worker checks queued incomplete transfers every `50ms` while feedback
  is active.
- Sync checksum prefetch runs in one bounded background worker (single concurrent
  hash), validates `(path, size, mtime_ns)` before use, and caps send-side wait for
  an in-flight prefetch result to about `0.2s` before inline fallback.

## Intentionally Deferred

- Congestion control and adaptive rate control
- FEC/parity transport
- Cryptographic authentication and encryption
- Durable sender-side transfer ledgers and cross-contact scheduling
- Prioritization, deletion/housekeeping controls
- Stream transport semantics

## Near-Term Next Steps

1. Measure pipeline utilization and improve post-metadata convergence under severe
   impairment through feedback cadence and repair scheduling.
2. Add explicit contact/session identifiers and policy-based scheduling.
3. Add optional FEC blocks and hybrid retransmit+FEC strategies.
4. Add authenticated control frames and key management hooks.
5. Add richer delivery telemetry (delivery quality, RTT, repair efficiency).
6. Expand operational validation for monitor IPC partial-failure paths (missing or
   stale sockets, transient send errors) and checksum-prefetch effectiveness under
   large trees.


## Announcement-readiness implementation

The current protocol and supported guarantees are specified in
[draft-space-sync-transport-00.md](draft-space-sync-transport-00.md). Open-loop
transmission reports sent-unconfirmed, and automatic repair discovery requires
a matching STATUS rather than a beacon. Pending finalization remains journaled.
Recovery covers process interruption, not power-loss durability.
