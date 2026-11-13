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

## Running a node as a service

`ssync node run` is meant to run under a supervisor, the way `rsync --daemon`
runs under its distribution's systemd unit. Files for both are in
[`packaging/`](https://github.com/dcajacob/ssync/tree/master/packaging):

| File | Install as |
|---|---|
| `systemd/ssync-node.service` | `/etc/systemd/system/ssync-node.service` |
| `systemd/ssync-node@.service` | `/etc/systemd/system/ssync-node@.service`, one node per `/etc/ssync/NAME.toml` |
| `systemd/ssync.sysusers.conf` | `/usr/lib/sysusers.d/ssync.conf` (creates the `ssync` user) |
| `systemd/ssync.tmpfiles.conf` | `/usr/lib/tmpfiles.d/ssync.conf` (only needed without systemd units) |
| `supervisor/ssync-node.conf` | `/etc/supervisor/conf.d/ssync-node.conf` |
| `node.example.toml` | `/etc/ssync/node.toml`, then edit `peer` and the directories |

With systemd:

```bash
sudo install -D -m 0644 packaging/systemd/ssync.sysusers.conf /usr/lib/sysusers.d/ssync.conf
```

```bash
sudo systemd-sysusers
```

```bash
sudo install -D -m 0640 -g ssync packaging/node.example.toml /etc/ssync/node.toml
```

```bash
sudo install -m 0644 packaging/systemd/ssync-node.service /etc/systemd/system/
```

```bash
sudo systemctl daemon-reload && sudo systemctl enable --now ssync-node
```

`ExecStart` assumes `/usr/local/bin/ssync`; change it if ssync is installed in a
virtual environment. `ssync node run --config FILE` reads only that file, so the
service does not pick up a user's `~/.ssync.toml`.

What the units do:

- **Readiness:** `Type=notify`. The node reports ready once its UDP port and
  control socket are open, so `systemctl start` returns only then, and units
  ordered after it start afterwards.
- **Restarts:** exit status 1 is a failure worth retrying (a worker died, the
  port was briefly taken) and is restarted after 5 s. Exit status 2 is a
  configuration error, which a restart cannot fix, so it is not retried
  (`RestartPreventExitStatus=2`). A stop on request exits 0. The supervisord
  program uses the same codes (`exitcodes=0,2`, `autorestart=unexpected`).
- **Where it can write:** `ProtectSystem=strict` leaves only `/var/lib/ssync`
  (`StateDirectory=`) and `/run/ssync` writable. Put `incoming`, `outbox` and
  `export` under `/var/lib/ssync`, or add `ReadWritePaths=` for each directory
  elsewhere.
- **Logs:** the node logs to standard error, which goes to the journal
  (`journalctl -u ssync-node`) or supervisord's log file.

The control socket is `/run/ssync/node-PORT.sock`. Client commands look there
when the user has no node of their own, so on the service host `ssync node
status` works for root and for members of `control_group` (the example config
sets it to `ssync`; add operators with `usermod -aG ssync NAME`). Without
`control_group`, only the `ssync` user can use the socket.

UDP buffers larger than the kernel's default cap need
`net.core.rmem_max`/`wmem_max` raised (for example in `/etc/sysctl.d/`); the
receiver logs a warning when it gets less than it asked for.
