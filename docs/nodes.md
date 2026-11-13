# The node: `ssyncd`

A node is the always-on end of a direct link: one spacecraft and one ground
station, each running `ssyncd` with the other as its peer. Each uses one UDP
port for files in both directions.

```bash
ssyncd --peer ground.example
```

That is a complete setup. The peer's port defaults to 9000.

## The three directories

With nothing else configured, a node keeps three directories under its root
(`~/ssync`, or `--root DIR`, or `$SSYNC_ROOT`):

| Directory | What happens to it |
|---|---|
| `outbox/` | Every file here is sent to the peer, oldest first. Needs no client and no return path. |
| `inbox/` | Files from the peer land here. |
| `export/` | Nothing is sent from here unprompted. The peer may list it, and get, take and delete files in it. |

So by default, whatever is put in one node's outbox arrives in the other's
inbox.

Each directory can be put somewhere else or switched off:

```bash
ssyncd --peer ground.example --outbox /data/downlink --export /data/store --no-inbox
```

| Option | Effect |
|---|---|
| `--inbox DIR`, `--outbox DIR`, `--export DIR` | Use this directory instead of the one under the root |
| `--no-inbox` | Send only; files from the peer are refused |
| `--no-outbox` | Send nothing unprompted |
| `--no-export` | Refuse the peer's list, get, take and delete requests |
| `--no-allow-delete` | Let the peer list and get, but refuse delete and take |
| `--outbox-prefix DIR` | Put outbox files under this directory in the peer's inbox |

```{warning}
There is no authentication. Anything that can send datagrams from the peer's
address can read the export and, unless `--no-allow-delete` is set, delete
files in it. Run nodes only on a private, access-controlled link.
```

Only the configured peer is listened to. Once the link is two-way, a node
fetches its peer's file listing automatically.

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
  for chunks (`--max-repair-rounds`, default 0: no limit).
- **Peer goes quiet:** a file that has never been sent goes ahead of repeat
  passes of earlier files.
- **Files still being written:** a file is sent once it has been unchanged for
  two seconds. Names starting with a dot are never sent, so a writer can use a
  dot-name and rename when done.

## Link settings

| Option | Default | Effect |
|---|---|---|
| `--max-data-rate-bps N` | 0 (no cap) | Cap on file data sent to the peer, counting repairs. Set it for a real link. |
| `--chunk-size N` | 1200 | File bytes per packet. The packet must fit the path MTU. |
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
