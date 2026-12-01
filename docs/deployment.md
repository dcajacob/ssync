# Experimental deployment

Run the node as an unprivileged dedicated user, with a root directory owned by
that user and mode 0700. Other local users must not be able to replace or rename
directories in that tree. Use an access-controlled network or authenticated
encapsulation — link-layer security (such as CCSDS SDLS or a link encryptor),
IPsec, or both; source-address matching and transfer IDs are not authentication.
The peer can read the outbox and, unless `allow_delete = false`, delete files in
it. Leave `allow_anywhere` off unless the link is trusted as far as a shell.

`ssyncd` binds every interface by default; set `--bind-host` to the intended
private interface. A node uses one UDP port (9000 by default) for both
directions, so firewall rules need that port open both ways between the peers.

Start with `--chunk-size 1200` and an explicit `--max-data-rate-bps` appropriate
to the dedicated link. Packet size is payload plus 32 bytes of SSYNC overhead,
plus UDP/IP/encapsulation overhead. Avoid fragmentation. The rate cap counts DATA
payload bytes, including repairs, rather than exact physical-link utilization.
There is no congestion controller; shared/public networks are outside this scope.

The inbox has built-in limits on file size, active transfers and staging bytes
(see [Recovery and limits](recovery.md)). They do not limit published files; use
operating-system disk quotas and monitor free space. Keep a backup of important
data: a successful incoming transfer replaces an existing file of the same name.

The receiver obtains an exclusive root lock and fails startup if the port or
root is already owned. Supervisors should restart on nonzero exit and capture
stderr. A fatal essential-worker failure stops the service; per-transfer
publication failures retain recovery state for retry. The service's private
state directory must stay on the same filesystem as payloads for atomic
publication. Cross-filesystem mounted subdirectories are not supported targets.

Before upgrading, stop the node and back up its root directory. Recovery is
designed for process termination/restart, not power loss or filesystem/hardware
corruption; see [Recovery and limits](recovery.md) for journal and staging
details.

## Running a node as a service

`ssyncd` is meant to run under a supervisor, the way `rsync --daemon`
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
sudo systemd-sysusers
sudo install -D -m 0640 -g ssync packaging/node.example.toml /etc/ssync/node.toml
sudo install -m 0644 packaging/systemd/ssync-node.service /etc/systemd/system/
sudo systemctl daemon-reload && sudo systemctl enable --now ssync-node
```

`ExecStart` assumes `/usr/local/bin/ssyncd`; change it if ssync is installed in a
virtual environment. `ssyncd --config FILE` reads only that file, so the
service does not pick up a user's `~/.ssync.toml`.

A node started this way is silent until a pass is opened: have whatever knows
the pass schedule run `ssync pass start SECONDS`, or set `wait_for_pass = false`
in the config. See [staying silent between passes](nodes.md#staying-silent-between-passes).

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
  (`StateDirectory=`) and `/run/ssync` writable. Each instance uses its assigned `STATE_DIRECTORY`
  for its inbox and outbox. An explicit root elsewhere also needs a matching
  `ReadWritePaths=` entry.
- **Logs:** the node logs to standard error, which goes to the journal
  (`journalctl -u ssync-node`) or supervisord's log file.

The control socket is `/run/ssync/node-PORT.sock`. The `ssync` command looks
there when the user has no node of their own, so on the service host `ssync -c
status` works for root and for members of `control_group` (the example config
sets it to `ssync`; add operators with `usermod -aG ssync NAME`). Without
`control_group`, only the `ssync` user can use the socket. A directory created by the node
records its identity in `.ssync-control-directory`, so enabling a control
group on restart grants that group traversal. For an existing administrator-owned
directory, give the group traversal on the socket path and its parents.

Note the boundary of `control_group` under the hardened systemd unit:

- Socket-only commands (`ssync -c status`, `ssync :`, `ssync pass start|stop`,
  `ssync --rm`, and `ssync --no-wait :path .`) work for any member of `ssync`.
- `inbox/` (`0700`) and received files (`0600`) remain private to the `ssync`
  service user, and `ProtectHome=yes` / `PrivateTmp=yes` hide operator home
  directories and `/tmp` from the daemon. Run `ssync :path DEST`, `ssync monitor`,
  and local pushes as the `ssync` user (for example `sudo -u ssync ssync ...`),
  or stage files in a directory readable by `ssync`.
- Because the unit drops all capabilities (`CapabilityBoundingSet=`), `control_group`
  must be a group the `ssync` user belongs to (default `ssync`; add
  `SupplementaryGroups=` if you use another group).

UDP buffers larger than the kernel's default cap need
`net.core.rmem_max`/`wmem_max` raised (for example in `/etc/sysctl.d/`); the
receiver logs a warning when it gets less than it asked for.

## Sharing the link with interactive traffic

ssync has no congestion control: it sends at its rate cap whether or not
anything else wants the link. An SSH session opened during a transfer waits in
the same queue as the file data, and on a slow link with a deep buffer that
wait is what makes the session feel unusable.

The fix is a managed queue on each node's sending interface. It lets ssync have
the whole link when nothing else is using it, and makes room the moment
something else is. ssync needs no setting changed for this beyond its rate cap.

### What the queue does

Three things work together:

| Piece | What it does |
|---|---|
| Shaping just under the link's rate | Makes the queue form on the host. If the host sends faster than the radio or modem behind it, the queue builds inside that device instead, where nothing can reorder it. |
| A queue per flow | Serves a light flow, such as an SSH session, ahead of a heavy one. This needs no marking. |
| The bulk mark on ssync's packets | Makes ssync give way to other *heavy* traffic, such as another file copy, instead of splitting the link with it. |

Every packet a node sends carries the DiffServ class LE ("lower effort", code
point 1, RFC 8622), the class for bulk traffic. The mark does nothing by
itself; a queue that sorts by class acts on it. `--dscp cs1` uses the older
bulk class and `--dscp none` leaves packets unmarked.

### Setting it up

A queue governs only what its own machine sends, so do this on **both** nodes.
The two directions of a link often differ in rate; give each end its own.

1. Find the interface that faces the peer. `dev` in the output names it:

   ```bash
   ip route get PEER_ADDRESS
   ```

2. Put `cake` on it, shaped a little under the rate the link really carries in
   that direction:

   ```bash
   sudo tc qdisc replace dev IFACE root cake bandwidth 20mbit diffserv4
   ```

3. Set the node's own cap at or just under that rate, so ssync does not push
   more than the queue will take. The cap counts file data only, so leave
   about a tenth for packet headers: with a 20 Mbit/s queue, 18 Mbit/s.

   ```bash
   ssyncd --peer PEER_ADDRESS --max-data-rate-bps 18000000
   ```

4. Check it. During a transfer, ssync's packets are counted in the `Bulk`
   column, and `drops` there should stay at zero while ssync is alone:

   ```bash
   tc -s qdisc show dev IFACE
   ```

To remove the queue and go back to the system default:

```bash
sudo tc qdisc del dev IFACE root
```

The queue lasts until the next reboot, or until the interface is re-created.
To keep it, run the `tc qdisc replace` command from whatever brings the
interface up. If the link's rate changes, shape to the lowest rate it drops
to, or change the queue's rate when the link's changes.

### What to expect

Measured on Ubuntu 26.04 with a 20 Mbit/s `cake` queue on the sending node and
the node's cap at 18 Mbit/s. The queue was on one node only, so these figures
are for the direction that node sends in.

An ordinary TCP upload started beside an ssync send:

| ssync's packets | ssync alone | During the upload | After it stops |
|---|---|---|---|
| Marked bulk (the default) | 16.7 Mbit/s | TCP 16.3 Mbit/s; ssync the rest | 17.9 Mbit/s |
| Unmarked (`--dscp none`) | 17.7 Mbit/s | TCP 8.7 Mbit/s; the two share | 17.9 Mbit/s |

An interactive SSH session during an ssync send stayed responsive whether or
not ssync was marked: the delay to echo a keystroke had a median of 12 to 22 ms
and a worst case of 39 ms, against 7.5 ms on the idle link.

What giving way costs. ssync does not slow down by itself: a full queue blocks
its socket, and the queue drops what waits too long, which ssync then repairs.
Every file still arrives intact.

| Situation | Dropped by the queue | Chunks repaired |
|---|---|---|
| ssync alone, cap just under the queue's rate | none | none |
| ssync giving way to the TCP upload | 4.9 % | 5.5 % |
| ssync alone, cap far above the queue's rate | 11.8 % | 15.5 % |

### Other queues, and none

`cake` is one choice. Most Linux distributions default to `fq_codel`, which
also keeps a queue per flow and so protects an SSH session, but it ignores
DiffServ classes and is not shaped: it helps only when the host's interface is
itself the slowest point. A discipline that does not know DiffServ classes
needs one rule matching code point 1 to treat ssync as bulk.

Where the queue cannot be controlled at all, set `max_data_rate_bps` a little
under the link's rate. The headroom is then always reserved, in use or not.
