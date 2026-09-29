# Experimental deployment

Run as an unprivileged dedicated user with a receiver root owned by that user
and mode 0700. Other local users must not be able to replace/rename directories
in that tree. Choose a root containing only ssync-managed payloads. Use an
access-controlled network or authenticated encapsulation; source-IP matching and
transfer IDs are not authentication.

`ssyncd` binds 127.0.0.1 by default. Specify `--bind-host` for an intended private
interface. Senders use separate ephemeral sockets for outgoing DATA and incoming
replies; receivers may also use an ephemeral reply-source socket. Firewall and
capture rules must include both directions rather than only port 9000.

Start with `--chunk-size 1200` and an explicit `--max-data-rate-bps` appropriate
to the dedicated link. Packet size is payload plus 32 bytes of SSYNC overhead,
plus UDP/IP/encapsulation overhead. Avoid fragmentation. The rate cap counts DATA
payload bytes, including repairs, rather than exact physical-link utilization.
There is no congestion controller; shared/public networks are outside this scope.

Set maximum file size, active transfers, aggregate staging bytes, and incomplete
retention for the workload. These do not limit published files or debug retained
parts; use operating-system disk quotas and monitor free space. Set retention
longer than the intended interval between contacts. Maintain a backup for
important data; a successful incoming transfer replaces an existing final file.

The receiver obtains an exclusive root lock and fails startup if the port or
root is already owned. Supervisors should restart on nonzero exit and capture
stderr. A fatal essential-worker failure stops the service; per-transfer
publication failures retain recovery state for retry. The service's private
state directory must stay on the same filesystem as payloads for atomic
publication. Cross-filesystem mounted subdirectories are not supported targets.

On upgrade, stop the receiver and back up the entire root. The new receiver reads
legacy root-level `.ssync-journal.json` only when its new journal does not exist,
validates referenced paths, and imports staging files. Old artifacts are retained
for rollback; remove them offline after verifying recovery. Do not copy a journal
without its corresponding staging files. Unknown/damaged records are not trusted.

Recovery is designed for process termination/restart. It is not a guarantee
against power loss or filesystem/hardware corruption. `.ssync-state/journal.json`
includes pending finalization until verified publication commits. Tests exercise
interruption and injected hash/rename/journal failures; validate on the target
filesystem before operational use.
