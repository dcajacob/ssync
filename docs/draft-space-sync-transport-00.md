# Space Sync protocol v1 — implementation specification

Author: Dan CaJacob. Updated September 2026. Experimental, Linux reference
implementation. This is a project design/specification document, **not a claim
of IETF submission, standardization, or IANA assignment**. Port 9000 is a local
default, not an assigned service port. Future incompatible changes require a new
wire version. Independent vectors live in `tests/test_protocol_vectors.py`.

## Encapsulation and common header

One frame occupies one IPv4 UDP datagram. All integers are unsigned, network
byte order. Packet size must fit the deployed path MTU; maximum wire capacity
is not a recommended packet size. The default DATA payload is 1200 bytes.

| Offset | Bytes | Field |
|---|---:|---|
| 0 | 2 | Magic `SS` (`53 53`) |
| 2 | 1 | Version `1` |
| 3 | 1 | Type: METADATA=1, DATA=2, STATUS=4, BEACON=10 |
| 4 | 1 | Flags, zero when sending |
| 5 | 1 | Reserved, zero when sending |
| 6 | 4 | Payload byte count |
| 10 | variable | Payload |

Discard short headers, invalid magic/version, or inconsistent lengths. Ignore
unknown frame types. Flags/reserved bytes are currently ignored on reception.
No legacy FIN, REPAIR_REQUEST, or TRANSFER_COMPLETE frame is implemented.

## METADATA (type 1)

| Bytes | Field |
|---:|---|
| 16 | Transfer ID |
| 8 | File size |
| 4 | Chunk size |
| 4 | Total chunks |
| 32 | SHA-256 |
| 2 | UTF-8 filename length |
| variable | UTF-8 filename (1–4096 bytes) |
| 2 | Total TLV byte count |
| variable | TLVs |

A TLV is an 8-bit type, 16-bit byte count, and exactly that many value bytes.
Unknown TLVs are retained/ignored semantically. Repeated TLV keys decode with
the last value winning. Total metadata and the complete frame must fit one UDP
datagram; individual 16-bit length limits do not guarantee that.

Chunk size must be positive and total chunks must equal
`(file_size + chunk_size - 1) // chunk_size` (zero for an empty file).
The reference receiver additionally caps chunk size at 65475 bytes, validates
configured file/allocation/transfer limits, and applies path/storage admission.
The maximum represents IPv4 UDP capacity minus SSYNC header and DATA fields;
ordinary operation should stay well below it and within path MTU.

| TLV | Meaning |
|---:|---|
| 1 | Mission tag, application-defined bytes |
| 2 | User note, application-defined bytes |
| 3 | Optional source mtime, 8-byte unsigned nanoseconds |
| 4 | Sender reply UDP port, 2 bytes; nonzero overrides source port |
| 5 | Optional streaming primary frontier, 4-byte unsigned exclusive original cursor |
| 100 | File-info query path, UTF-8 |
| 101 | File-info checksum requested; first byte nonzero means yes |
| 102 | File-info query token; response echo limited to 255 bytes |

A valid primary frontier is in `0..total_chunks`. Initial zero advertises
streaming support; `total_chunks` advertises natural original-pass EOF (including
zero for empty files). Progress is mutable metadata and does not change transfer
identity. Receivers ignore malformed/out-of-range values. New receivers retain
legacy quiet/end behavior for senders without the TLV. In streaming mode only
progress aged by the receiver's 500 ms reorder grace becomes repair-eligible;
quiet periods never expose an unadvertised tail. EOF metadata repeats until a
terminal outcome or a budget/cancellation limit. See [Streaming repairs](streaming-repairs.md)
for session scheduling and shared per-peer request budgets.

A query uses filename `__status_query__` with TLV 100; it is answered through
STATUS kind 1 and does not create a transfer. The reply is sent to the querying
source address. Queries obey the same payload path boundary as writes.
Checksum queries run in bounded worker work so whole-file hashing does not block
DATA reception. Source mtimes outside the unsigned range are omitted rather than
preventing byte delivery.

Matching transfer identity is `(file_size, chunk_size, sha256, file_name)`.
Conflicting metadata for an active transfer ID is ignored. Matching identity
under a fresh ID can resume coverage and replay DATA buffered for that ID.
A different active identity cannot own the same final path concurrently. It
supersedes an incomplete transfer when it carries a newer source mtime, or when
that transfer has been idle for the receiver's inactivity timeout; the superseded
ID is tombstoned and its staged data discarded. A fully received transfer is
never superseded.

`TransferMetadata` and codec wrappers are Python naming aliases. They do not add
legacy wire frame types or a capability-negotiation protocol.

## DATA (type 2)

| Bytes | Field |
|---:|---|
| 16 | Transfer ID |
| 4 | Chunk index |
| 2 | Payload length |
| variable | Chunk payload |

Chunk index must be below total chunks. Each chunk must have exactly
`min(chunk_size, file_size - chunk_index * chunk_size)` bytes. Validate before
writing or changing coverage. First valid accepted bytes win; duplicate chunks
do not overwrite them. Full-file SHA-256 remains the final integrity check.
Unknown-transfer DATA may enter the bounded, expiring pre-metadata buffer; it
is validated against the manifest before replay. This is deliberate buffering,
not permission to publish unknown or unverified data.

## STATUS (type 4)

| Bytes | Field |
|---:|---|
| 16 | Transfer ID |
| 1 | Kind: TRANSFER=0, FILE_INFO_RESPONSE=1 |
| 1 | State |
| 2 | Range count |
| variable | Kind-specific tail |

States are INCOMPLETE=0, COMPLETE=1, HASH_MISMATCH=2, PENDING_METADATA=3,
KEEPALIVE=4. The last two are reserved enum values, not implemented recovery
flows. Unknown kinds/states are discarded by the reference sender.

For kind 0, the tail is exactly `range_count` pairs of 32-bit start/end indexes.
Ranges are half-open `[start,end)`, with start < end. At most 2048 ranges are
accepted. Senders merge/clamp to the file and service bounded bursts without
materializing an arbitrary index list. COMPLETE means the receiver verified
and published the file, including the content-verified existing-file shortcut.
HASH_MISMATCH is terminal failure. INCOMPLETE requests missing chunks.

For kind 1, range count is zero and the tail is:

| Bytes | Field |
|---:|---|
| 1 | Token length |
| variable | Echoed token |
| 1 | Exists flag |
| 1 | Has-SHA-256 flag |
| 8 | File size |
| 8 | Unsigned mtime in nanoseconds; zero also means unavailable |
| 32 | SHA-256, or zero bytes when absent |
| 2 | UTF-8 path length |
| variable | UTF-8 path |

A requester matches token and path and applies its own unchanged policy.
Size/mtime-only skip policy is heuristic and separate from verified transfer
completion. Paths, response lengths, and tokens are bounded before encoding.
The reference sender does not make a timestamp-only skip decision when the reply
mtime is zero; this includes files timestamped exactly at the Unix epoch. A
checksum comparison can still skip them safely.

## BEACON (type 10)

| Bytes | Field |
|---:|---|
| 1 | Role: SENDER=1, RECEIVER=2 |
| 16 | Transfer ID |
| 4 | Peer-beacon age in milliseconds |

`0xffffffff` means never observed; measured ages saturate below that value.
The decoder also accepts the legacy 17-byte payload without age. Encoders emit
the modern 21-byte payload. Beacons are liveness telemetry, not repair-capability
or delivery signals. Only relevant matching STATUS enables automatic repair.

## Transfer lifecycle and outcomes

1. Send repeated METADATA, then DATA. Periodically repeat metadata for late joins.
2. Feedback-enabled receivers request bounded missing ranges through INCOMPLETE.
3. Sender services repairs; early COMPLETE/HASH_MISMATCH stops forward sending.
4. Receiver retains received coverage and a finalizing journal record, hashes
   complete staging bytes, publishes atomically, then commits completion.
5. In feedback mode, sender requires matching COMPLETE, including empty files.
   Timeout/repair budget exhaustion means incomplete. Malformed frames are ignored.
6. In open-loop mode, local transmission can finish without remote confirmation:
   `sent_unconfirmed`, never proof of received bytes.

The sender's reply port may differ from its transmitting port. Receiver response
source ports may also differ from its listening port. Source-host and transfer
matching is not cryptographic authentication. Network policy/proxies must retain
both flows. Default feedback idle demotion is 60 seconds; explicit feedback mode
uses its configured wait/idle/repair budgets. Filesystem operation and transport
errors are surfaced rather than converted into successful skipped files.

## Storage, recovery, and security boundary

Paths must be relative, reject `..`, NULs, reserved internal names, and symlink
traversal. Files are accessed relative to opened directories with no-follow
semantics. The service root is private to its owner; untrusted local renaming of
directories is outside the supported deployment boundary.

Private control/staging/journal files occupy `.ssync-state/`, which remote payloads
cannot address. A root lock permits one writer. Incomplete transfers have admission
and retention limits. Finalizing transfers remain recoverable across process
interruption; this is not a power-loss durability guarantee. Whole-file hashes
are not peer authentication; spoofing, replay, and confidentiality require an
external authenticated channel. Congestion control and FEC remain future work.
