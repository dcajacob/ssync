# Run a node on each end of a link

A node is the always-on side of a direct link: one spacecraft and one ground
station, each running `ssync node run` with the other as its peer. Each uses one
UDP port for files in both directions.

On the spacecraft:

```bash
ssync node run --peer ground.example:9000 --incoming /data/uplink --export /data/store --outbox /data/downlink --max-data-rate-bps 200000000
```

On the ground:

```bash
ssync node run --peer craft.example:9000 --incoming /data/downlink
```

## What each option does

| Option | Effect |
|---|---|
| `--outbox DIR` | Send everything in `DIR` to the peer, oldest first. Needs no client and no return path. |
| `--incoming DIR` | Accept files from the peer. Without it the node only sends. |
| `--export DIR` | Let the peer list and fetch files under `DIR`. Without it those requests are refused. |
| `--peer HOST:PORT` | The one peer this node talks to. Datagrams from anyone else are ignored. |

Once the link is two-way, a node fetches its peer's file listing automatically.

## How the outbox behaves

- **No return path:** each file is sent again every `--pass-interval-s` (30 s),
  up to `--open-loop-passes` (10) times. Every pass uses the same transfer ID, so
  each one fills the holes the last one left.
- **Link becomes two-way:** files that were sent with nobody confirming are
  offered again, so files sent while nobody was listening are not lost.
- **Confirmed files:** sent again only when they change.
- **Incomplete or interrupted files:** retried under the same transfer ID, so
  the peer keeps what it has. While the peer is answering, a retry sends only
  what it asks for.
- **Long outages:** a node keeps repairing a file for as long as the peer asks
  for chunks (`--max-repair-rounds`, default 0: no limit), so an outage in the
  middle of a file is recovered in one go.
- **Peer goes quiet:** a file that has never been sent goes ahead of repeat
  passes of earlier files.

## Talk to the local node

From either end:

```bash
ssync node status
ssync node ls logs
ssync node get logs/pass-0042.bin --now
ssync node push command.bin --as cmds/command.bin
ssync node queue
ssync node cancel logs/pass-0042.bin
```

- `get --now` pre-empts whatever the peer is sending. The interrupted file
  resumes where it stopped.
- `cancel` stops a file the peer is sending; the receiver drops what it had.
- `queue` shows what the peer has in flight.

On the ground, the monitor can show the peer's files as well:

```bash
ssync monitor --output-dir /data/downlink --node-port 9000
```

Press `g` to get the selected file now and `c` to cancel the selected incoming
file.

Settings can also go in a `[node]` section of the
[configuration file](configuration.md). To run a node under systemd or
supervisord, see [Running a node as a service](deployment.md#running-a-node-as-a-service).

The one-shot `send`, `receive`, `ssyncd` and sync commands work without a node;
see [Send files and directories](sending.md).
