# Space Sync protocol v2 — implementation specification

Author: Dan CaJacob. Updated November 2026. Experimental, Linux reference
implementation. This is a project design/specification document, **not a claim
of IETF submission, standardization, or IANA assignment**. Port 9000 is a local
default, not an assigned service port. Future incompatible changes require a new
wire version. Independent vectors live in `tests/test_protocol_vectors.py`.

Version 2 adds the REQUEST frame and result codes, names the checksum
algorithm in METADATA, and moves the file-info query off its METADATA disguise.
Version 1 was never released; it is rejected, with no compatibility mode.
BEACON describes a node rather than a transfer, and a node can carry files in
both directions over one UDP port. The first deployment is a direct link
between two nodes, such as one spacecraft and one ground station.

Space Sync is inspired in part by **Saratoga**, the UDP-based space
file-transfer protocol originally developed at Surrey Satellite Technology Ltd
(SSTL) and documented in
[`draft-wood-tsvwg-saratoga`](https://datatracker.ietf.org/doc/draft-wood-tsvwg-saratoga/)
(Lloyd Wood et al.). Space Sync v2 is an independent protocol and is not
wire-compatible with Saratoga.

## Encapsulation and common header

One frame occupies one IPv4 UDP datagram. All integers are unsigned, network
byte order. Packet size must fit the deployed path MTU; maximum wire capacity
is not a recommended packet size. The default DATA payload is 1200 bytes.

| Offset | Bytes | Field |
|---|---:|---|
| 0 | 2 | Magic `SS` (`53 53`) |
| 2 | 1 | Version `2` |
| 3 | 1 | Type: METADATA=1, DATA=2, REQUEST=3, STATUS=4, FEC=5, BEACON=10 |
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
| 1 | Checksum type: NONE=0, CRC-32=1, SHA-256=2 |
| 1 | Digest size: the type's size (0, 4 or 32), or 0 while the sender is still hashing |
| variable | Whole-file digest |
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
| 6 | In reply to: the 16-byte token of the REQUEST this transfer answers |
| 7 | Content kind, one byte: FILE=0, DIRECTORY_LISTING=1, QUEUE_LISTING=2; absent means FILE |
| 8 | Block size for block CRCs, 4-byte count of chunks per block |
| 9 | Block CRCs: 4-byte first block index, then a 4-byte CRC-32 per block |
| 10 | Optional absolute destination path (UTF-8) when both nodes permit `--allow-anywhere` |
| 11 | Optional packet-level `FEC_SCHEME` (4 bytes: `scheme`, `data_shards`, `parity_shards`, `0`) |

The whole-file digest is SHA-256 by default; CRC-32 (zlib, big-endian) and none
are selectable. With none, the receiver checks only that every chunk arrived,
and never takes an existing same-size file in place of the transfer.

A sender may hash while it sends. Its METADATA then carries a zero-length digest
until the original pass ends, and the EOF METADATA carries the digest. A
receiver holding a pending digest takes the digest from a later METADATA for the
same transfer ID, when nothing else differs, and does not finalize until it has
it. A sender that must state the digest up front (a revisit without an original
pass, or a precomputed digest) does so in every METADATA.

Block CRCs locate damage; they never decide integrity. A sender splits the file
into blocks of whole chunks (4 MiB by default) and computes a CRC-32 per block
during its original pass. After that pass it sends them in TLV 9 pages, each
METADATA no larger than a DATA frame: every page once, then one page with each
later METADATA. A receiver whose whole-file digest does not match, and which
holds every block's CRC, recomputes them, forgets only the blocks that differ
and requests them again through normal repair, then verifies the file again. It
gives up after three rounds, or when every block matches, and reports
HASH_MISMATCH. Block CRCs are not kept across a receiver restart.

A valid primary frontier is in `0..total_chunks`. Initial zero advertises
streaming support; `total_chunks` advertises natural original-pass EOF (including
zero for empty files). Progress is mutable metadata and does not change transfer
identity. Receivers ignore malformed/out-of-range values. New receivers retain
legacy quiet/end behavior for senders without the TLV. In streaming mode only
progress aged by the receiver's 500 ms reorder grace becomes repair-eligible;
quiet periods never expose an unadvertised tail. EOF metadata repeats until a
terminal outcome or a budget/cancellation limit. See [Streaming repairs](streaming-repairs.md)
for session scheduling and shared per-peer request budgets.

Source mtimes outside the unsigned range are omitted rather than preventing
byte delivery.

Matching transfer identity is `(file_size, chunk_size, checksum type, digest,
file_name)`. While the digest is pending or checksum-free transport is in use,
only the same transfer ID can resume coverage. A fresh ID can reuse staged
chunks once the manifests identify the same content by digest.
Conflicting metadata for an active transfer ID is ignored. Matching identity
under a fresh ID can resume coverage and replay DATA buffered for that ID.
A different active identity cannot own the same final path concurrently. It
supersedes an incomplete transfer when it carries a newer source mtime, or when
that transfer has been idle for the receiver's inactivity timeout; the superseded
ID is tombstoned and its staged data discarded. A completed bitmap still
awaiting its final digest can yield to a new transfer with the same source
mtime. The new transfer receives its own DATA and verifies its own digest.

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
do not overwrite them. The whole-file digest remains the final integrity check.
Unknown-transfer DATA may enter the bounded, expiring pre-metadata buffer; it
is validated against the manifest before replay. This is deliberate buffering,
not permission to publish unknown or unverified data.

## FEC (type 5)

Optional systematic packet-level erasure parity. Space and RF links normally
already carry one or more physical- or link-layer FEC codes (such as CCSDS LDPC,
Turbo, Reed-Solomon, or DVB-S2(X)), so packet-level `FEC` is off by default
and acts as an optional outer erasure-coding layer for burst fades or open-loop
passes where residual frame erasures survive lower-layer decoding. Original
`DATA` frames are unchanged so receivers that do not implement FEC ignore `FEC`
frames cleanly.
`METADATA` may advertise the sender's FEC configuration in TLV tag 11
(`FEC_SCHEME`, 4 bytes: `scheme`, `data_shards`, `parity_shards`, `0`).

| Bytes | Field |
|---:|---|
| 16 | Transfer ID |
| 4 | Block start chunk index (`uint32`) |
| 1 | Scheme (`1 = RS_GF256` Cauchy Reed-Solomon over GF(2^8), `2 = XOR`) |
| 1 | `block_k` — data chunks in this block (`1..255`, handles short tail blocks) |
| 1 | `parity_index` (`0` for `XOR`; `0..255 - block_k` for `RS_GF256`) |
| 2 | Payload length (must equal `chunk_size`) |
| variable | Parity bytes |

Each chunk in `[block_start_chunk, block_start_chunk + block_k)` is zero-padded
to `chunk_size` when computing or recovering parity, and trimmed to the exact
chunk length when written. For `RS_GF256`, GF(2^8) uses primitive polynomial
`0x11D` with Cauchy coefficients `C[r, j] = inv((block_k + r) ^ j)`. Across
multiple open-loop passes, a sender may advance `parity_index` modulo
`256 - block_k` to provide incremental redundancy. Recovered chunks remain
subject to whole-file digest verification.

## REQUEST (type 3)

| Bytes | Field |
|---:|---|
| 16 | Token, chosen at random by the requester |
| 1 | Operation |
| 1 | Flags: bit 0 = NOW (pre-empt current work), bit 1 = WANT_BINDING (return transfer ID on FETCH_STATUS) |
| 2 | Field byte count |
| variable | Fields, encoded as METADATA TLVs |

| Op | Name | Fields | Answer | Status |
|---:|---|---|---|---|
| 1 | FILE_INFO | PATH, INCLUDE_CHECKSUM | STATUS kind 1 | implemented |
| 2 | LIST | PATH, RECURSIVE, PATTERN | ACCEPTED, then a listing transfer | implemented |
| 3 | GET | PATH, SAVE_AS, RATE_LIMIT; flag NOW | ACCEPTED, then the file | implemented |
| 4 | CANCEL | TRANSFER_ID or PATH | STATUS kind 2 | implemented |
| 5 | QUEUE_INFO | none | ACCEPTED, then a listing transfer | implemented |
| 6 | DELETE | PATH | STATUS kind 2 | implemented |
| 7 | TAKE | PATH, SAVE_AS, RATE_LIMIT; flag NOW | ACCEPTED, then the file | implemented |
| 8 | FETCH_STATUS | TRANSFER_ID holding the original GET or TAKE token | STATUS kind 2 or negotiated kind 3 | implemented |

A waiting client can query a previously accepted fetch when it sees no new
file data. The responder returns ACCEPTED while queued or after successful
handover, NOT_FOUND for a missing source or expired record, and NOT_PERMITTED
for other handover failures. This query can be repeated without resending or
removing the file. Older nodes answer NOT_SUPPORTED and the client continues
waiting for the transfer.

A requester that sets flag bit 1 (WANT_BINDING) on FETCH_STATUS accepts
STATUS kind 3 (FETCH_BINDING). Its header ID is the probe token, its state
and range count are zero, and its 16-byte body is the file transfer ID.
This also identifies an existing transfer joined by GET or TAKE. A terminal
refusal is returned as the original result code in kind 2. A pending probe
keeps its token across local polls so delayed replies can be collected.

A requester can prefix SAVE_AS with `ssync-fetch-<32 hex digits>/` using its
own request token. A responder supporting bindings strips that exact prefix
and can join a matching live transfer. Earlier v2 responders send a separate
transfer under the unique wire name. The requester strips the prefix for
publication when the transfer's IN_REPLY_TO matches, which correlates the
received file even when the responder cannot report a binding.

Field tags: PATH=1 (UTF-8), INCLUDE_CHECKSUM=2 (first byte nonzero means yes),
RECURSIVE=3, PATTERN=4, SAVE_AS=5, TRANSFER_ID=6, RATE_LIMIT=7.

RATE_LIMIT asks the responder to send the file no faster than a given rate:
eight bytes of bits per second (big-endian, nonzero), then an optional label of
up to 16 bytes. Files requested with the same label by the same peer share the
one limit, so a requester fetching several files is held to it as a whole. The
limit applies to file data and is in addition to the responder's own cap. A
malformed field is answered BAD_REQUEST; a responder that does not know the
field ignores it and sends at its own rate.

Every decodable request gets an answer under its token: the operation's
answer, or a STATUS kind 2 result. Unknown operations are answered
NOT_SUPPORTED, so an old peer is distinguishable from a lost request.

DELETE removes one regular file inside the responder's export; the answer is
ACCEPTED once it is gone. TAKE is a GET after which the responder removes the
file, but only once the requester's receiver has confirmed it complete and
only if the file has not changed meanwhile; an unconfirmed take leaves the file
in place. A responder configured not to allow removal answers both
NOT_PERMITTED. Neither operation acts on directories, on paths outside the
export, or through symbolic links. The protocol has no authentication, so these
operations rely on the link itself being trusted.
Undecodable requests are discarded and counted. Answers go to the request's
source address.

Requests are single datagrams on a lossy link, so the requester repeats a
request until it sees an answer carrying its token, or its wait expires. The
reference sender repeats FILE_INFO `manifest_repeats` times within its feedback
wait; a BUSY answer keeps it waiting, and any other refusal ends the query.
FILE_INFO is idempotent, so repeats need no de-duplication; operations that
start work will be de-duplicated by token on the responder.

FILE_INFO obeys the same payload path boundary as writes; a path outside it is
reported as not existing. A checksum query runs on a bounded worker so hashing
does not block DATA reception; when that queue is full the answer is BUSY.

LIST, GET, TAKE and DELETE are served from a node's export directory (in the
reference node, its outbox); a node without one answers NOT_SUPPORTED. Paths
are relative to it, `..` and `.ssync` names are rejected, and no path component
may be a symbolic link; anything else is NOT_FOUND. A GET for a file over the
sender's limits is TOO_LARGE.

A PATH beginning with `/` is absolute on the responder instead. A responder
that does not permit absolute paths answers NOT_PERMITTED; one that does
serves any regular file or directory it can read, and lists such a directory
with full paths. A GET or TAKE of an absolute path is saved under the file's
own name unless SAVE_AS says otherwise.

A sender may ask for a file to be placed at an absolute path on the receiver
with the METADATA field DESTINATION (type 10, UTF-8; a trailing `/` means "in
this directory, under the file's own name"). A receiver that does not permit
that answers the transfer with a STATUS kind 2 result NOT_PERMITTED and ignores
it. One that does receives and verifies the file as usual, then moves it to
the destination, creating missing directories. If the move fails, the receiver
answers with a STATUS kind 2 result NOT_PERMITTED instead of COMPLETE, and to
later METADATA for that transfer likewise. The reference node requires its
own permission before asking for either, so both ends must enable it.

A receiver that has dropped a transfer for good answers further METADATA under
its ID with NOT_PERMITTED, so a sender still offering it ends.

A listing is JSON lines, one object per regular file, sorted by path:
`{"path": ..., "size": ..., "mtime_ns": ...}`. A queue listing has one object
per file the answering node is sending to the requester: `transfer_id`, `path`,
`size`, `chunks`, `sent` (first-pass cursor), `first_pass_done` and `priority`.
Both travel as ordinary transfers with IN_REPLY_TO and CONTENT_KIND set, ahead
of other files, so they are repaired and verified like any file. A receiver
accepts such a transfer only while a request with that token is waiting for it,
keeps it out of its published files, and refuses any other with NOT_PERMITTED.
A GET answer is the file itself, with IN_REPLY_TO set. A requester can prefix
SAVE_AS with `ssync-fetch-<token>/`, using the 32 hexadecimal digits of its
request token. Updated peers remove that prefix from the landing name. An
older v2 responder sends the file under the literal SAVE_AS name, which keeps
its reply distinct from an automatic transfer already in flight. The receiving
node strips the prefix only when it matches the reply token.

A listing requested with NOW also goes ahead of other listings. A requester
that stops waiting drops what it holds of the listing and answers
its transfer ID with NOT_PERMITTED, as it does any later METADATA for it, so
the responder stops sending. A partly received listing is not kept across a
restart of the requester.

GET without NOW queues the file behind the node's current work. With NOW it
pre-empts the file in progress, which keeps its position and resumes
afterwards; a later NOW goes ahead of an earlier one. A GET for a file already
being sent only changes its priority.

A responder remembers the tokens it has answered and repeats the same answer
for a repeated request, without doing the work again. Requests are advisory: a
node's own queue runs unchanged when none arrive.

## STATUS (type 4)

| Bytes | Field |
|---:|---|
| 16 | Transfer ID |
| 1 | Kind: TRANSFER=0, FILE_INFO_RESPONSE=1, RESULT=2, FETCH_BINDING=3 |
| 1 | State, or a result code for kind 2 |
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

For kind 1, the ID field is the FILE_INFO request's token, range count is
zero, and the tail is:

| Bytes | Field |
|---:|---|
| 1 | Exists flag |
| 1 | Has-SHA-256 flag |
| 8 | File size |
| 8 | Unsigned mtime in nanoseconds; `0` or `0xffffffffffffffff` means unavailable |
| 32 | SHA-256, or zero bytes when absent |
| 2 | UTF-8 path length |
| variable | UTF-8 path |

A requester matches the token and path and applies its own unchanged policy.
Size/mtime-only skip policy is heuristic and separate from verified transfer
completion. Paths, response lengths, and tokens are bounded before encoding.
The reference sender does not make a timestamp-only skip decision when the reply
mtime is zero; this includes files timestamped exactly at the Unix epoch. A
checksum comparison can still skip them safely.

For kind 2, range count is zero and there is no tail. The ID field is either a
request token (the answer to a request) or a transfer ID (the receiver's answer
to that transfer's METADATA). The state byte is a result code:

| Code | Name | Meaning |
|---:|---|---|
| 0 | ACCEPTED | Request accepted; for LIST/GET a transfer follows |
| 1 | NOT_FOUND | No such path |
| 2 | NOT_PERMITTED | Path outside what this node serves or accepts |
| 3 | NOT_SUPPORTED | Unknown or reserved operation, or one this node does not serve |
| 4 | BUSY | Not now: path owned by another transfer, or a limit is full |
| 5 | TOO_LARGE | Over this node's file or format limits |
| 6 | BAD_REQUEST | Required fields missing or malformed |
| 7 | SUPERSEDED | Replaced by a newer version of the same path |
| 8 | CANCELLED | Sender to receiver: this transfer was cancelled and will not be sent |

A feedback-enabled receiver refuses a transfer with NOT_PERMITTED (unsafe
path), TOO_LARGE (over its admission limits) or BUSY (path owned, or active
transfer limits full) instead of discarding it silently. When a newer version
supersedes a partial transfer, the old transfer's sender is sent SUPERSEDED,
and its late METADATA repeats are answered the same way. Receivers without
feedback send nothing. A sender ends a transfer on any refusal except BUSY,
which only means not yet.

A FETCH_STATUS query also returns CANCELLED if the sending node has abandoned
the requested delivery following a terminal local failure. A transfer scheduled
to resume in a later pass remains pending.

CANCELLED travels the other way. A sender that cancels a transfer on purpose
sends it, keyed by the transfer ID, three times at once, and again (at most once
a second) in answer to feedback for that transfer. The receiver drops the
transfer and its staged chunks and remembers the ID so late frames do not
recreate it. A sender that stops (shuts down, or gives up after its limits)
does not send CANCELLED, so the receiver keeps what it holds for a resume.

## BEACON (type 10)

| Bytes | Field |
|---:|---|
| 16 | Node ID |
| 2 | Capabilities |
| 4 | Peer-beacon age in milliseconds |
| 2 | Files this node is currently sending |

A beacon describes the node, not a transfer. The node ID is random, persisted in
the node's private state directory, and stays the same across restarts; a node
that both sends and receives uses one ID for both. Capability flags:
RECEIVES=0x01 (accepts incoming files), FEEDBACK=0x02 (sends repair and
completion STATUS), SENDS=0x04, SERVES_REQUESTS=0x08 (has an export directory
and answers LIST and GET), CALLING=0x10 (transmitting on its own account, not
merely answering).

A node may stay silent, sending nothing, until it is told to transmit or until
it hears a beacon with CALLING set. It then transmits as usual until no such
beacon has been heard for a while (30 seconds in this implementation). A node
that is transmitting only because it heard its peer leaves CALLING clear, so
two such nodes do not keep each other transmitting.

Peer-beacon age is the time since this node last heard a beacon from the host it
is addressing; `0xffffffff` means never, and measured ages saturate below it.

A receiver treats a peer's beacon as liveness for every unfinished transfer from
that host. A sender treats it as evidence that the return path works, which
drives uplink-loss detection and recovery; it does not count as progress for any
one transfer, which only STATUS provides, and it never enables repair. A node
ignores a beacon carrying its own node ID.

## Nodes and ports

A node is configured with one peer. With the peer lock, on by default, it drops
datagrams from any other address.

A node beacons its peer every two seconds by default, whether or not files are
moving, so either end can tell that an idle link is up. The interval must stay
below the five-second window used to judge that the link works both ways.

While a link comes up, a node answers a peer's beacon immediately when it had
not heard that peer for five seconds, or when the peer's beacon says it has not
heard this node; both ends then know within one round trip that the link works
both ways. A node that advertises SERVES_REQUESTS can then be listed
automatically by its peer, and the listing refreshed on a timer.

A node endpoint owns one UDP socket. It routes STATUS to the sender side for
that peer, METADATA, DATA and REQUEST to the receiver side, and a peer's BEACON
to both; both sides transmit from the same socket. A peer therefore sees one
address for the node whichever way a file moves, and a sender on an endpoint
omits the reply-port TLV. When the node's outgoing DATA to a peer is rate
capped, each control frame the node sends that peer is charged to the same
budget: control goes at once, later DATA waits, and the link stays within its
cap. A sender or receiver used on its own, outside a node, keeps separate
sockets and the reply-port TLV.

## Transfer lifecycle and outcomes

1. Send repeated METADATA, then DATA. Periodically repeat metadata for late joins.
2. Feedback-enabled receivers request bounded missing ranges through INCOMPLETE.
3. Sender services repairs; early COMPLETE/HASH_MISMATCH stops forward sending.
4. Receiver retains received coverage and a finalizing journal record, hashes
   complete staging bytes, publishes atomically, then commits completion.
5. In feedback mode, sender requires matching COMPLETE, including empty files.
   Timeout/repair budget exhaustion means incomplete. A refusal ends the
   transfer as `refused` or `superseded`. Malformed frames are ignored.
6. In open-loop mode, local transmission can finish without remote confirmation:
   `sent_unconfirmed`, never proof of received bytes.

A standalone sender's reply port may differ from its transmitting port, and a
standalone receiver's response source port may differ from its listening port;
nodes on an endpoint use one port for everything. Source-host and transfer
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
and retention limits. Finalizing transfers remain recoverable across process interruption; this is
not a power-loss durability guarantee. Whole-file hashes are not peer
authentication; authentication, anti-replay protection, and confidentiality are
expected to be provided by wrapping Space Sync in link-layer security (such as
CCSDS SDLS or a link encryptor), IPsec, or both. Congestion control remains
future work.
