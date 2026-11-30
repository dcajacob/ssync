# The monitor: `ssync monitor`

The monitor is a terminal screen for the node on the same machine. It shows
what is arriving, what the peer has, and how the link stands, and its buttons
do what the [`ssync`](client.md) commands do. It is made for a mouse: every
action is a button, and the keys are shortcuts for them.

```bash
ssync monitor
```

It finds the node by its port, 9000 unless `--node-port N` says otherwise, and
watches that node's inbox (`--output-dir DIR` for another directory, `--config
FILE` for an explicit TOML file). It requires Python 3.11–3.15 and the `ground`
extra; see [Installation](installation.md).

With no node selected or detected, the Transfers screen watches the default
inbox or the directory given with `--output-dir`. If you explicitly select an
unreachable node or a node with no inbox, supply `--output-dir` to choose the
directory to watch and clear.

## The link line

One line stays at the top of every screen:

```text
● two-way · peer 10.0.0.161:9000 · pass open, 9:12 left   in 0 bps · out 412 Mbps · cap 1.00 Gbps   [Stop pass]
```

| Part | Meaning |
|---|---|
| `two-way`, `receiving only`, `peer not heard` | Whether the peer is heard, and whether it hears this node |
| `pass open, 9:12 left` | This node is transmitting unasked, for that much longer |
| `answering the peer, no pass` | No pass is open here, but the peer called and is being answered |
| `silent, no pass` | The node is sending nothing |
| `in`, `out` | File data arriving and leaving now |
| `cap` | The node's `max_data_rate_bps` |

The button at the end opens a ten-minute pass, or stops the one that is open.
See [staying silent between passes](nodes.md#staying-silent-between-passes).

## Transfers

The files arriving now, a strip of chunks for the one selected, and the files
that finished while the monitor was open, with their result, duration and
average rate. In the strip a pixel is a chunk: received, missing, not reached
yet, or the last to arrive. **Earlier**, **Later** and **Following** move along
a file too long for the strip.

**Cancel** asks the peer to stop sending the selected file; what had arrived is
dropped.

## Files

The peer's files, as the node last listed them. **Refresh list** asks the peer
again. A file marked `in inbox` is already here at that size.

| To choose | Do this |
|---|---|
| One file | Click its name |
| Several | Click the box on each, or shift-click to tick a range |
| Nothing ticked | The buttons act on the row under the cursor |

| Button | Effect |
|---|---|
| **Get** | Ask the peer for the chosen files. A double click on a file does the same |
| **Get now** | The same, ahead of everything else the peer is sending |
| **Take…** | Get them; the peer removes each once it has arrived. Asks first |
| **Limit rate…** | Get them no faster than a rate you pick. The files share the limit |
| **Delete…** | Delete them on the peer. Asks first |

Fetched files arrive in the node's inbox. These buttons need the node to be
transmitting: on a silent node they report that, and **Start pass** fixes it.
Take and Delete bind each confirmation to the local daemon and its selected
peer. If the daemon restarts or changes peers, choose the files again. These
two actions require a local daemon that supports peer confirmation.

## Link

The pass, with buttons to open one for five minutes, for ten, or until
stopped, and to stop it. Below that, how the node was started: its peer, data
rate cap, chunk size, packet marking and directories. The cap and the chunk
size are set when `ssyncd` starts; see [link settings](nodes.md#link-settings).

## The More menu

| Item | Effect |
|---|---|
| **Reset counters** | Start the backfill count again from zero |
| **Clear received…** | Remove every received file, finished or not. Asks first; see [recovery](recovery.md#clearing-the-receiver-from-the-monitor) |
| **Keys** | List the shortcuts |
| **Quit** | Leave the monitor. The node carries on |

## Keys

| Key | Effect |
|---|---|
| `1`, `2`, `3` | Transfers, Files, Link |
| Up, Down | Move in a list (`k` and `j` too, on Transfers) |
| Space | Tick or untick a file |
| Enter | Get the file under the cursor |
| `g` | Get the chosen files now |
| `c` | Cancel the incoming file |
| `r` | Reset counters |
| `x` | Clear received files (asks first) |
| `q` | Quit |
| Esc | Close a dialog |

If the monitor cannot open its live-update socket it says why on the Transfers
screen, and shows progress from the node's journal alone.
