# Space Sync (`ssync`)

Space Sync is an **experimental UDP file-transfer tool for asymmetric and
intermittent links**, such as one spacecraft and one ground station.

- **Sends with no return path.** Files go out open-loop and are repeated, so a
  receiver completes them from several lossy passes.
- **Repairs when it can.** With even a slow return path, the receiver asks for
  the chunks it is missing while new data keeps flowing.
- **Survives outages and restarts.** Transfers resume where they stopped.
- **Works both ways.** A node on each end sends its outbox, and either side can
  list, fetch, prioritise, take or delete files on the other.
- **No runtime dependencies** for the transport. The optional ground profile
  adds a terminal monitor.
- **1 Gbps+ capable.** Sustained ~1.06 Gbps over standard Ethernet MTU
  (1440 B chunks, 923 Mbps at the 1200 B default) and 3–4+ Gbps with
  jumbo/large frames (8940 B–32 KB) in two-process local loopback tests with
  SHA-256 verification; run `ssync bench` to measure your target hardware.

It runs on **Linux** with **Python 3.9–3.15** for nodes and the CLI (`space`
profile, zero dependencies), and **Python 3.11–3.15** for the monitor and local
lab (`ground` profile).

> **Experimental, and not secure on its own.** There is no built-in
> authentication, encryption, or congestion control. ssync is intended to be
> wrapped by link-layer security (such as CCSDS SDLS or a link encryptor),
> network-layer security (IPsec or another authenticated tunnel), or both, on a
> private, access-controlled network — never expose it to the public Internet.
> Space/RF links usually already include one or more physical/link-layer FEC
> layers, so protocol-level packet FEC (`--fec`) is off by default and acts as an
> optional outer erasure-coding layer for open-loop passes or residual frame
> erasures. A peer can read a node's outbox and, by default, delete files in it.
> It is not flight-qualified. See [SECURITY.md](SECURITY.md).

## How it works

Run a node, `ssyncd`, at each end of the link. Each node manages an `outbox/`
and `inbox/` and talks to its local `ssync` client over a private Unix socket:

```text
  craft (ssyncd)                         ground (ssyncd)
   outbox/ ─────────── UDP ───────────►   inbox/
   inbox/  ◄────────── UDP ────────────   outbox/
                                             ▲
                                       ssync / ssync monitor
```

```bash
ssyncd --peer ground.example      # on the spacecraft
ssyncd --peer craft.example       # on the ground
```

A node starts silent. It transmits once a pass is opened on it, or once its
peer opens one and calls:

```bash
ssync pass start 600              # on the ground, as the pass begins
```

Each node keeps two directories under `~/ssync`:

| Directory | What happens to it |
|---|---|
| `outbox/` | Every file here is sent to the peer, with nothing asked |
| `inbox/` | Files from the peer land here |

So a file dropped in one node's outbox arrives in the other's inbox. The
`ssync` command does the rest, in the style of rsync. A leading colon means "on
the peer": `:path` is in the peer's outbox when fetching and its inbox when
sending.

```bash
ssync :                                  # list the peer's files
ssync :logs/pass-0042.bin .              # get one
ssync --now :logs/pass-0042.bin .        # ...ahead of everything else
ssync command.bin :cmds/                 # send a file
ssync --remove-source :logs/old.bin .    # take: get it, the peer then removes it
ssync --rm :logs/old.bin                 # delete on the peer
ssync -n -r --exclude '*.tmp' ./d :up/   # dry run of a filtered directory send
ssync -hP big.bin :up/                   # with a progress meter, as in rsync
ssync                                    # an interactive prompt: ls, cd, get, put, ...
```

With `--allow-anywhere` on **both** nodes, an absolute path reaches any file on
the peer: `ssync :/var/log/syslog .` or `ssync patch.bin :/opt/app/`.

## Try it

From a checkout:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install '.[ground]'
export PATH="$PWD/.venv/bin:$PATH"
```

Start two nodes on loopback, each in its own terminal:

```bash
ssyncd --peer 127.0.0.1:9001 --bind-host 127.0.0.1 --bind-port 9000 --root ./craft
ssyncd --peer 127.0.0.1:9000 --bind-host 127.0.0.1 --bind-port 9001 --root ./ground
```

Then, in a third, open a pass on the ground node (the other wakes when it hears
it) and put a file in the spacecraft's outbox:

```bash
ssync --port 9001 pass start
head -c 2000000 /dev/urandom > craft/outbox/pass-001.bin
sleep 8
cmp craft/outbox/pass-001.bin ground/inbox/pass-001.bin && echo delivered
ssync monitor --node-port 9001    # optional: watch live transfers and browse the peer
```

The [getting started guide](docs/getting-started.md) continues from here.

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
| [Getting started](docs/getting-started.md) | Two nodes on one machine, step by step |
| [Installation](docs/installation.md) | Space and ground profiles, building a wheel |
| [The node](docs/nodes.md) | `ssyncd`: directories, the outbox, link settings |
| [Moving files](docs/client.md) | `ssync`: every form of the command, and the prompt |
| [The monitor](docs/monitor.md) | `ssync monitor`: watching transfers and acting on peer files |
| [Transfer outcomes](docs/outcomes.md) | What each outcome means |
| [Recovery and limits](docs/recovery.md) | Restart behaviour, quotas, clearing |
| [Configuration](docs/configuration.md) | Every setting and its default |
| [Deployment](docs/deployment.md) | Running as a service; sharing the link with SSH and other traffic |
| [Protocol specification](docs/draft-space-sync-transport-00.md) | The version 2 wire format |
| [Wireshark dissector](docs/wireshark.md) | Decoding version 2 packets in Wireshark and `tshark` |
| [Development](docs/development.md) | Running the checks, troubleshooting |

The same pages build into a site for Read the Docs; see
[docs/index.md](docs/index.md).

## Background and inspiration

Space Sync grew out of rebuilding similar reliable-UDP file-transfer protocols
across multiple space missions and wanting a single open-source implementation
anyone can inspect and reuse. Its design is inspired in part by **Saratoga**,
the UDP-based space file-transfer protocol originally developed at Surrey
Satellite Technology Ltd (SSTL) and documented in
[`draft-wood-tsvwg-saratoga`](https://datatracker.ietf.org/doc/draft-wood-tsvwg-saratoga/)
(Lloyd Wood et al.). Space Sync v2 defines its own independent wire format and
is not wire-compatible with Saratoga.

## Contributing and license

See [CONTRIBUTING.md](CONTRIBUTING.md) and the [changelog](CHANGELOG.md).
[MIT](LICENSE), copyright 2026 Dan CaJacob.
