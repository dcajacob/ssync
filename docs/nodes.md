# The node: `ssyncd`

A node is the always-on end of a direct link: one spacecraft and one ground
station, each running `ssyncd` with the other as its peer. Each uses one UDP
port for files in both directions.

```bash
ssyncd --peer ground.example
```

That is a complete setup. The peer's port defaults to 9000.

A node starts silent. It transmits once a pass is opened on it (`ssync pass
start`) or once its peer opens one and calls, so on a link where one end calls
first, only that end needs the command. See
[staying silent between passes](#staying-silent-between-passes).

## The two directories

With nothing else configured, a node keeps two directories under its root
(`~/ssync`, or `--root DIR`, or `$SSYNC_ROOT`):

| Directory | What happens to it |
|---|---|
| `outbox/` | Every file here is sent to the peer, oldest first. Needs no client and no return path. |
| `inbox/` | Files from the peer land here. |

So by default, whatever is put in one node's outbox arrives in the other's
inbox. Each directory can be put somewhere else or switched off:

```bash
ssyncd --peer ground.example --outbox /data/downlink --no-inbox
```

| Option | Effect |
|---|---|
| `--inbox DIR`, `--outbox DIR` | Use this directory instead of the one under the root |
| `--no-inbox` | Send only; files from the peer are refused |
| `--no-outbox` | Send nothing unprompted |
| `--outbox-prefix DIR` | Put outbox files under this directory in the peer's inbox |

## What the peer may do

The outbox is also what the peer sees when it browses this node with
[`ssync`](client.md).

| Option | Default | The peer may |
|---|---|---|
| `--allow-browse` | on | List the outbox and get files from it, including ones already sent |
| `--allow-delete` | on | Delete and take outbox files. A deleted file also leaves the send queue |
| `--allow-anywhere` | **off** | Use absolute paths: read any file this node's user can read, and have files it sends placed anywhere that user can write |

Turn the first two off with `--no-allow-browse` and `--no-allow-delete`.

`--allow-anywhere` only works when **both** nodes have it: a node refuses to
ask for an absolute path unless it allows them itself, and refuses to serve one
unless it allows them. Deleting through an absolute path also needs
`--allow-delete`.

```{warning}
There is no authentication. Anything that can send datagrams from the peer's
address has whatever the peer is allowed. With `--allow-anywhere` that is the
reach of a shell as the node's user: enable it only on a link you trust that
far, and run the node as an unprivileged user.
```

Only the configured peer is listened to. Packets from any other address or
port are dropped; the first from each is logged, and `ssync -c status` shows
how many there have been and where the last came from, which is how a peer
behind address translation shows up. The peer's name is looked up once, when
the node starts, and only IPv4 is used. Once the link is two-way, a node
fetches its peer's file listing automatically.

Names starting with a dot are a writer's staging area: they are not sent from
the outbox, not listed to the peer, and cannot be fetched by it.

## How the outbox behaves

- **No return path:** each file is sent again every `--pass-interval-s` (30 s),
  up to `--open-loop-passes` (10) times. Every pass uses the same transfer ID, so
  each one fills the holes the last one left.
- **Link becomes two-way:** files that were sent with nobody confirming are
  offered again, so files sent while nobody was listening are not lost.
- **Confirmed files:** sent again only when they change.
- **Incomplete or interrupted files:** retried under the same transfer ID, so
  the peer keeps what it has. A file stopped during its first pass, by the node
  stopping or falling silent, carries on from where it stopped. One whose first
  pass was over sends only what the peer asks for, while the peer is answering.
- **Long outages:** a node keeps repairing a file for as long as the peer asks
  for chunks (`--max-repair-rounds`, default 0: no limit).
- **Peer goes quiet:** a file that has never been sent goes ahead of repeat
  passes of earlier files.
- **Files still being written:** a file is sent once it has been unchanged for
  two seconds. Names starting with a dot are never sent, so a writer can use a
  dot-name and rename when done.

## Staying silent between passes

A node starts silent: it sends nothing at all, not even beacons, until one of
two things happens.

- **A pass is opened by command.** The node then transmits unasked: it beacons,
  and sends its outbox whether or not anyone answers. Whatever knows the pass
  schedule runs the command:

  ```bash
  ssync pass start 600     # transmit for the next ten minutes
  ssync pass stop          # or stop now, before the time is up
  ssync pass               # show the state, changing nothing
  ```

  Give `pass start` a length where you can: the pass then ends by itself, so a
  scheduler that fails cannot leave the node transmitting. Without one it lasts
  until `pass stop`.

- **The peer calls.** A node always answers a peer that has a pass open, with
  or without a pass of its own: the peer's beacon wakes it, and it then behaves
  as usual (confirming what it receives, answering requests, sending its
  outbox) until 30 seconds after the last such beacon. So when one end opens a
  pass, the other needs no command.

Two nodes that are both waiting never start by themselves: one of them has to
be given `ssync pass start`. When that pass stops, the node that opened it
falls silent at once and the other within 30 seconds. A node that is only
answering does not count as calling, so the two do not keep each other awake.

A silent node still listens, and still receives files sent to it blind.

When a node falls silent with a file half sent, the file is not cancelled. The
peer is told nothing and keeps what it holds, and the file goes again when the
node next transmits, under the same transfer ID and from where it stopped. So a
file that needs more link time than one pass gets through over several. This
holds for outbox files, for files sent with `ssync FILE :DIR/`, and for files
the peer is fetching; `ssync --progress` shows such a file as waiting for the
node to transmit again. A listing cut short is simply asked for again.

Commands that need the peer (`ssync FILE :DIR/`, a get, a listing) are refused
while the node is silent.

### Turning it off

`--no-wait-for-pass` (`wait_for_pass = false`) makes a node transmit whenever
it has something to send, beaconing from the moment it starts. That suits a
bench test or a link that is always up. To keep such a node quiet between contacts, stop and start `ssyncd` itself:
the outbox queue and how far each outbox file had got are kept across a
restart (under `inbox/.ssync-state/`, or `outbox/.ssync-state/` on a send-only
`--no-inbox` node). One-off files queued with `ssync FILE :DIR/` are not kept
across a daemon restart.

`ssync pass start` and `pass stop` work on any node; the option only decides
how the node starts, and a restart returns it to that state. A pass given a
length lasts at most a day.

```{note}
"Pass" here is a contact with the peer. `--open-loop-passes` is something
else: how many times a file is sent when nobody confirms it.
```

With no authentication, anything that can send a beacon from the peer's
address wakes a silent node, as it can already do everything else the peer may.
A peer running a version of ssync from before this feature never wakes one.

## Link settings

| Option | Default | Effect |
|---|---|---|
| `--max-data-rate-bps N` | 0 (no cap) | Cap on file data sent to the peer, counting repairs. Set it for a real link. |
| `--chunk-size N` | 1200 | File bytes per packet. The packet must fit the path MTU. ssync's cost is mostly per packet, so on a fast link a larger MTU and chunk raise the ceiling; see [how fast ssync itself can go](local-lab.md#how-fast-ssync-itself-can-go). |
| `--checksum-type` | `sha256` | `crc32` is cheaper; `none` trusts the link's own integrity |
| `--hash-first` | off | Hash before sending instead of while sending: the first byte waits, but a peer that already has the file confirms it before any data moves |

A file over 4 MiB also carries per-block CRCs, so a failed check resends only
the damaged blocks. Run `ssync bench` on the target machine to see how fast it
hashes and moves packets at your chunk size.

## Settings in a file

Every option can go in a `[node]` section of a
[configuration file](configuration.md). To run a node under systemd or
supervisord, see [Running a node as a service](deployment.md#running-a-node-as-a-service).

## Exit status

| Code | Meaning |
|---|---|
| 0 | Stopped on request |
| 1 | Failed; worth restarting (port in use, peer name not resolving yet) |
| 2 | Misconfigured; restarting will not help |

To move files by hand, see [Moving files with ssync](client.md).
