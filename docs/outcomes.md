# Outcomes and exit codes

## Outcomes

`--json` reports an explicit `outcome` for each transfer:

| Outcome | Meaning |
|---|---|
| `verified_complete` | The receiver confirmed the file and its checksum |
| `sent_unconfirmed` | Open-loop sending finished locally; delivery is unknown |
| `incomplete` | Feedback timed out or transfer work remains |
| `hash_mismatch` | The receiver reported an integrity failure |
| `refused` | The receiver will not take the file; `reason` says why (`not_permitted`, `too_large`) |
| `superseded` | A newer version of the same path replaced this transfer on the receiver |
| `source_changed` | The source file changed or became unreadable during the send |
| `network_error` | The local socket refused the send (interface down, destination not permitted) |
| `failed` | A local file operation failed in a sync batch, or the sender stopped on an internal error |
| `cancelled` | The transfer was interrupted |

`completed` is true only for `verified_complete`.

## Exit codes

| Code | Meaning |
|---|---|
| 0 | The requested local operation succeeded. This includes **unconfirmed** open-loop sending and a dry run |
| 1 | An incomplete or failed batch |
| 2 | Invalid arguments or configuration, or a command error |
| 130 | Sending was interrupted |

A receiver that fails to start returns nonzero.

## Reading a batch summary

A batch summary's `success` describes the requested operation, not delivery to
the receiver. Skipped unchanged and dry-run entries have their own `status`;
inspect that before inferring delivery. A summary waits for active repair work
to finish or stop, so queued or running repairs are counted as incomplete rather
than dropped.

Reaching a repair-round limit stops further repairs but still allows a bounded
wait for receiver confirmation, within the overall feedback time limit.

## Timestamps and unchanged checks

A receiver reports a file as already complete only from a content hash, or from
a verified cache entry whose inode, size, mtime and ctime are unchanged.

The wire format uses unsigned timestamps. A source mtime outside that range is
omitted: the file bytes still transfer, but that timestamp is not preserved.
File-info replies use zero for an unavailable mtime, and timestamp-only
unchanged checks always resend those files. `--checksum` can still identify
unchanged content.
