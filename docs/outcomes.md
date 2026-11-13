# Transfer outcomes

Every transfer ends with a named outcome. A node logs it, and `ssync -c status`
shows it for each outbox file.

| Outcome | Meaning |
|---|---|
| `verified_complete` | The receiver confirmed the file and its checksum |
| `sent_unconfirmed` | Sent with nobody confirming; delivery is unknown. An outbox file is sent again until its passes run out |
| `incomplete` | Feedback stopped or work remains; an outbox file is retried under the same transfer ID |
| `interrupted` | The node stopped while the file was in flight; it resumes after a restart |
| `hash_mismatch` | The receiver reported an integrity failure |
| `refused` | The receiver will not take the file (`not_permitted`, `too_large`) |
| `superseded` | A newer version of the same path replaced this transfer on the receiver |
| `source_changed` | The source file changed or became unreadable during the send |
| `network_error` | The local socket refused the send (interface down, destination not permitted) |
| `cancelled` | Stopped on purpose; the receiver drops what it had |
| `failed` | A local file operation failed, or the sender stopped on an internal error |

Only `verified_complete` means the peer has the file. Repetition on a one-way
link improves the chance of delivery but cannot prove it.

## What a receiver does with an existing file

An existing destination file is replaced atomically after verification. Two
transfers cannot own one destination path at once. Different content replaces
an unfinished transfer when its source time is newer, or once that transfer has
been idle for the receiver's inactivity timeout (10 s); otherwise it is ignored
until the active transfer finishes.

Source file symlinks are followed to their contents. The receiver rejects path
traversal and does not follow symlinks. Do not modify source files while they
are being sent.

## Timestamps

The wire format uses unsigned timestamps. A source mtime outside that range is
omitted: the file bytes still transfer, but that timestamp is not preserved.

For exit codes, see [the node](nodes.md#exit-status) and
[the client](client.md#exit-status).
