# The node: `ssyncd`

A node is the always-on end of a direct link: one spacecraft and one ground
station, each running `ssyncd` with the other as its peer. Each uses one UDP
port for files in both directions.

```bash
ssyncd --peer ground.example
```

That is a complete setup. The peer's port defaults to 9000.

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
