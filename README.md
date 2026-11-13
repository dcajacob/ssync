# Space Sync (`ssync`)

Space Sync is an **experimental UDP file-transfer tool for asymmetric and
intermittent links**, such as one spacecraft and one ground station.

- **Sends with no return path.** Files go out open-loop and can be repeated, so
  a receiver completes them from several lossy passes.
- **Repairs when it can.** With even a slow return path, the receiver asks for
  the chunks it is missing while new data keeps flowing.
- **Survives outages and restarts.** Transfers resume where they stopped.
- **Works both ways.** A node on each end sends its outbox, and either side can
  list, fetch, prioritise or cancel files on the other.
- **No runtime dependencies** for the transport. The optional ground profile
  adds a terminal monitor.

It runs on **Linux with Python 3.13 or 3.14**.

> **Experimental, and not secure on its own.** There is no authentication,
> encryption, congestion control or FEC. Use it only on a private,
> access-controlled network; never expose it to the public Internet. It is not
> flight-qualified. See [SECURITY.md](SECURITY.md).

## Try it

From a checkout:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install '.[ground]'
mkdir -p demo-output && chmod 700 demo-output
```

Start a receiver in one terminal:

```bash
.venv/bin/ssyncd --root-dir ./demo-output --bind-port 9000
```

Send a file from another, dropping every fifth packet on purpose:

```bash
.venv/bin/python -c 'from pathlib import Path; Path("example.bin").write_bytes(b"space-sync-demo" * 8192)'
.venv/bin/ssync send ./example.bin --dest-host 127.0.0.1 --dest-port 9000 \
  --feedback --max-data-rate-bps 1000000 --drop-every-nth-data 5 --json
cmp example.bin demo-output/example.bin
```

Expect `"outcome": "verified_complete"`. The
[getting started guide](docs/getting-started.md) walks through this and the
monitor.

## Run a node on each end

A node is the always-on side of a link. Each end uses one UDP port for files in
both directions.

```bash
# spacecraft: send the outbox, accept uploads, let the ground browse the store
ssync node run --peer ground.example:9000 --outbox /data/downlink \
  --incoming /data/uplink --export /data/store

# ground: receive
ssync node run --peer craft.example:9000 --incoming /data/downlink
```

Then, from either end:

```bash
ssync node ls logs                          # list the peer's files
ssync node get logs/pass-0042.bin --now     # fetch one ahead of the queue
ssync node push command.bin                 # send a file up
ssync node cancel logs/pass-0042.bin
```

See [running nodes](docs/nodes.md).

## Test on a simulated link

```bash
uv run ssync lab
```

The lab runs both ends on one machine across a real `tc/netem` link, with live
controls for bandwidth, delay, loss and outages, and verifies every transfer.
No sudo is needed on most hosts. See [the local link lab](docs/local-lab.md).

## Documentation

| | |
|---|---|
| [Getting started](docs/getting-started.md) | Install and a first verified transfer |
| [Installation](docs/installation.md) | Space and ground profiles, building a wheel |
| [Running nodes](docs/nodes.md) | The always-on mode and its client commands |
| [Sending files and directories](docs/sending.md) | One-shot commands, open loop, checksums |
| [Outcomes and exit codes](docs/outcomes.md) | What `--json` and exit codes mean |
| [Recovery and limits](docs/recovery.md) | Restart behaviour, quotas, clearing |
| [Configuration](docs/configuration.md) | Every option and its default |
| [Deployment](docs/deployment.md) | Running as a service |
| [Protocol specification](docs/draft-space-sync-transport-00.md) | The version 2 wire format |
| [Development](docs/development.md) | Running the checks, troubleshooting |

The same pages build into a site for Read the Docs; see
[docs/index.md](docs/index.md).

## Contributing and license

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [changelog](CHANGELOG.md).
[MIT](LICENSE), copyright 2026 Dan CaJacob.
