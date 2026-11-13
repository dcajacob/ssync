# Getting started

This page takes you from a checkout to a verified transfer on one machine, in
about five minutes. You need Linux and Python 3.13 or 3.14.

## Install

From a checkout of the repository, install into an isolated environment:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install '.[ground]'
mkdir -p demo-output
chmod 700 demo-output
```

The `ground` extra adds the monitor. See [Installation](installation.md) for the
dependency-free `space` profile and for building a wheel.

## Send a file through simulated loss

In one terminal, start the receiver. It listens on loopback by default:

```bash
.venv/bin/ssyncd --root-dir ./demo-output --bind-port 9000
```

In a second terminal, create a sample file and send it, dropping every fifth
DATA packet on purpose:

```bash
.venv/bin/python -c 'from pathlib import Path; Path("example.bin").write_bytes(b"space-sync-demo" * 8192)'
.venv/bin/ssync send ./example.bin --dest-host 127.0.0.1 --dest-port 9000 \
  --feedback --chunk-size 1200 --max-data-rate-bps 1000000 \
  --drop-every-nth-data 5 --json
sha256sum example.bin demo-output/example.bin
cmp example.bin demo-output/example.bin
```

Expect `"outcome": "verified_complete"`, `"completed": true`, and identical
hashes. Stop the receiver with Ctrl-C.

## Watch transfers

While the receiver is running, open the monitor:

```bash
.venv/bin/ssync monitor --output-dir ./demo-output
```

| Key | Action |
|---|---|
| Up/Down or j/k | Select a transfer |
| r | Reset repair counters |
| x, twice within three seconds | Ask the receiver to clear its directory |
| q | Quit |

The chunk map shows one pixel per DATA chunk and adapts to the terminal.
**Earlier** and **Later** page through large files, and **Follow latest** returns
to the most recent arrival.

## Use two hosts

On a second host, bind the receiver to an address on your controlled network
with `--bind-host`, and use that address as `--dest-host`. Return traffic goes to
the sender's advertised reply port, which is chosen by the system; allow for it
in firewall rules and packet captures.

## Next steps

- [Run a node on each end of a link](nodes.md): the always-on mode, with
  requests in both directions.
- [Try the local link lab](local-lab.md): delay, loss and outages on one machine.
- [Send files and directories](sending.md) with the one-shot commands.
