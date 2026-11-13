# Recovery and limits

## Where the receiver keeps its state

Payloads and internal state have separate namespaces. The reserved
`.ssync-state/` directory holds the journal, staging files, the administrative
clear request and the receiver lock. Names beginning `.ssync`, and internal
staging names, cannot be received as payloads, including in subdirectories.

Keep the receiver root private to its service user, and use a directory that
holds only data managed by ssync.

## Restart and resume

Incomplete and finalizing transfers remain journaled. Complete bytes are hashed
and published atomically, and staging is retained until the journal commit. A
restart can resume full or partial transfers, including after the transfer ID
changes.

Recovery covers a process being interrupted. It is **not a power-loss durability
guarantee**.

Legacy root-level journals and part files are imported with path validation.
Keep a backup before upgrading, and remove old migrated artifacts only while the
receiver is stopped. No legacy root-level clear marker is consumed.

## Limits

Only one receiver can own a root. The defaults are:

| Limit | Default |
|---|---|
| Active transfers | 64 |
| Size per file | 8 GiB |
| Total active staging | 32 GiB |
| Incomplete transfer kept without activity | 24 hours |

Set the corresponding `--max-*` and `--incomplete-retention-s` options for your
contact schedule. Published files are not covered by the staging quotas; you
manage total disk capacity and retention. `--keep-part-files-on-complete` keeps
debug hard links and can consume storage; do not modify those files
independently.

## Clearing the receiver from the monitor

The monitor's double-confirm clear command queues a local request for the
running receiver; the monitor does not delete files itself. If the receiver is
stopped, the request is applied when it next starts. It clears **all payloads**
in the root, so use a dedicated directory. The live monitor socket and its
updates are preserved.

A second monitor does not replace an existing monitor socket. Remove a stale
socket only after checking that no monitor owns it.
