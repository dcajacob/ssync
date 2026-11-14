# Getting started

This page takes you from a checkout to files moving both ways between two
nodes on one machine, in about five minutes. You need Linux and Python 3.13 or
3.14.

## Install

From a checkout of the repository, install into an isolated environment:

```bash
python3 -m venv .venv
.venv/bin/python -m pip install '.[ground]'
export PATH="$PWD/.venv/bin:$PATH"
```

The `ground` extra adds the monitor. See [Installation](installation.md) for the
dependency-free `space` profile and for building a wheel.

## Start two nodes

A node (`ssyncd`) runs at each end of a link. Here both run on loopback, each
with its own root directory and port, and each naming the other as its peer.

In one terminal, the "spacecraft":

```bash
ssyncd --peer 127.0.0.1:9001 --bind-host 127.0.0.1 --bind-port 9000 --root ./craft
```

In a second terminal, the "ground station":

```bash
ssyncd --peer 127.0.0.1:9000 --bind-host 127.0.0.1 --bind-port 9001 --root ./ground
```

Each node creates `inbox/` and `outbox/` under its root and prints where they
are.

## Open a pass

Both nodes start silent: neither sends anything until a pass is opened on it
or it hears the other. In a third terminal, open one on the ground node:

```bash
ssync --port 9001 pass start
```

The ground node now beacons, and the spacecraft node wakes as soon as it hears
it. `ssync --port 9001 pass stop` ends the pass; see
[staying silent between passes](nodes.md#staying-silent-between-passes).

## Let the outbox flow

Anything put in a node's outbox is sent to the peer's inbox, with nothing
asked:

```bash
head -c 2000000 /dev/urandom > craft/outbox/pass-001.bin
sleep 5
cmp craft/outbox/pass-001.bin ground/inbox/pass-001.bin && echo delivered
```

A file is picked up once it has stopped changing for two seconds.

## Browse and fetch

The `ssync` command talks to a local node. A leading colon means "on the peer".
These talk to the ground node, on port 9001:

```bash
ssync --port 9001 :                     # list the peer's outbox
ssync --port 9001 :pass-001.bin ./again.bin   # get a file from it again
echo hello > command.txt
ssync --port 9001 command.txt :cmds/    # send a file up
ls craft/inbox/cmds
```

Or open the interactive prompt and work from there:

```bash
ssync --port 9001
```

```text
ssync:/> ls
ssync:/> get pass-001.bin
ssync:/> status
ssync:/> quit
```

With the default port (9000) on a real host, `--port` is not needed.

## Watch transfers

```bash
ssync monitor --output-dir ./ground/inbox --node-port 9001
```

The monitor shows incoming transfers with a chunk map, and the peer's files.
Press `g` to get the selected peer file and `q` to quit. Its header shows the
current data rate in each direction, and files that end while it is open stay
listed in the Recently finished panel with their result, duration and average
rate. If it cannot open its live-update socket it says why in the header.

## Next steps

- [The node](nodes.md): directories, the outbox, and what each option does.
- [Moving files with ssync](client.md): every form of the command.
- [The local link lab](local-lab.md): delay, loss and outages on one machine.
