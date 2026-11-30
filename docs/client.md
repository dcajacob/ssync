# Moving files with `ssync`

The `ssync` command talks to the node running on the same machine
([`ssyncd`](nodes.md)). There is one peer, so no host is named: **a leading
colon means "on the peer"**.

| Written as | Means |
|---|---|
| `:logs/a.bin` as a source | `logs/a.bin` in the peer's outbox |
| `:cmds/` as a destination | `cmds/` in the peer's inbox |
| `:/var/log/syslog` | That absolute path on the peer. Needs `--allow-anywhere` on both nodes |

## One-off transfers

| Command | Effect |
|---|---|
| `ssync report.bin :cmds/` | Send a file into a directory on the peer |
| `ssync report.bin :cmds/new-name.bin` | Send it under another name |
| `ssync -r ./payloads :pass-001/` | Send a directory, as `pass-001/payloads/...` |
| `ssync -r ./payloads/ :pass-001/` | Send what is in it, as `pass-001/...` |
| `ssync :logs/pass-0042.bin .` | Get a file from the peer |
| `ssync :a.bin :b.bin ./here/` | Get several |
| `ssync -r :logs ./here/` | Get a directory, as `here/logs/...` (`:logs/` for its contents) |
| `ssync --now :logs/pass-0042.bin .` | Get it ahead of everything else |
| `ssync --bwlimit=500 big.bin :cmds/` | Send or get no faster than 500 KiB per second |
| `ssync --remove-source :logs/old.bin .` | Take: get it, and the peer removes its copy once it has arrived |
| `ssync :logs` | List one directory level |
| `ssync -r :logs` | List everything beneath it |
| `ssync --rm :logs/old.bin` | Delete on the peer |
| `ssync pass start 600` | Open a pass: let this node transmit unasked for ten minutes (`ssync pass stop` ends it early) |

### Watching progress

The output options follow rsync:

| Option | Effect |
|---|---|
| `--progress`, `-P` | Show a meter for each file: bytes, percent, rate, and time left |
| `-h`, `--human-readable` | Show sizes as `2.9 MB`; without it they are exact bytes, `3,000,000` |
| `-v`, `--verbose` | Say more about each file |
| `-q`, `--quiet` | Print only errors |
| `--stats` | Print a summary at the end: files, total size, time and average rate |
| `--wait` | When sending, wait for each file to finish and report its outcome, without a meter |
| `--timeout SECONDS` | Give up waiting on a file that has made no progress for this long. The transfer itself goes on in the node. Default: wait as long as it takes |

```text
$ ssync -hP up.bin :cmds/
up.bin -> :cmds/up.bin
         1.6 MB  66%   730.5 KB/s   0:00:01
```

The meter redraws in place on a terminal. When output goes to a file or a
pipe, each file gets one closing line with the time it took.

Sending normally returns as soon as the node has queued the file. With
`--progress`, `--stats` or `--wait` the command follows each file to its end
instead, and exits 1 if any was refused or left incomplete. After the last byte
is sent the meter says `confirming` until the peer has verified the file. On a
one-way link nobody confirms, and the file ends as sent but unconfirmed, which
counts as success.

A node holds only so many files in flight at once. Any number can be sent in
one command: the rest wait in the node, shown as `queued`, and the command does
not wait for room unless it was asked to follow them. A get that the peer has
stopped sending ends with an error. If the peer loses a queued source before
it can start a GET or TAKE, a peer supporting `FETCH_STATUS` reports the
failure to the waiting client. With an older peer, `--timeout SECONDS` bounds
the wait.

Because `-h` is the size option, help is `ssync --help`.

### Limiting the rate

`--bwlimit=RATE` holds the files of one command to a rate, as in rsync. A bare
number is in KiB per second; a suffix names the unit instead, so `--bwlimit=1.5m`
is 1.5 MiB per second. `0` means no limit.

```bash
ssync --bwlimit=500 big.bin :cmds/        # sending: this node holds back
ssync --bwlimit=1.5m -r :logs ./here/     # getting: the peer holds back
```

The limit covers all the files the command moves, together, and counts file
data only. It can lower the rate but not raise it: the sending node's own cap
(`max_data_rate_bps`) still applies. While a limited file waits for its next
packet, other files on that node go ahead, repairs included, so a slow transfer
does not leave the link idle. The lowest limit is 1 kbit/s. A get for a file
the peer is already sending does not change that transfer's rate, and a peer
running an older ssync ignores the limit on a get and sends at its own rate.

### Choosing files, and trying it first

| Option | Effect |
|---|---|
| `-n`, `--dry-run` | Show what would be sent, fetched or deleted, and do nothing |
| `--include PATTERN` | Only files matching this glob; repeatable |
| `--exclude PATTERN` | Skip files matching this glob; repeatable |

```bash
ssync -n -r --include '*.txt' --exclude 'tmp/*' ./payloads :pass-001/
ssync -n -r :logs ./here/
ssync -n --rm :logs/old.bin
```

With any `--include`, a file must match one of them; it must match no
`--exclude`. A pattern is tried against the path below the source directory and
against the file's own name, so `*.txt` and `tmp/*` both do what they look
like. As with rsync, a trailing slash on a source directory means "what is in
it" and none means "the directory itself". Files and directories whose names
start with a dot are never sent.

A local name that could be mistaken for a tool (`lab`, `monitor`, `bench`,
`config`, `term`) is written `./lab`.

### Where files go

- **Sent files** land in the peer's inbox, under the path you gave.
- **Fetched files** arrive in this node's inbox, because the node receives
  them, and are then copied to the destination you named. With `--no-wait` the
  command returns at once and leaves the file to arrive in the inbox.
- `--now` pre-empts whatever is being sent. The interrupted file resumes where
  it stopped.
- The peer serves a relative `:PATH` from its outbox and refuses anything that
  would leave it. It refuses `--rm` and `--remove-source` if it was started
  with `--no-allow-delete`, and everything here if started with
  `--no-allow-browse`.

### Recovering an interrupted TAKE

After delivery the sending node checks the identity of the file the peer received.
It briefly takes a Linux read lease and moves the matching directory entry into
a private sibling directory before removing it. An open writer, a changed source,
or a filesystem that cannot grant the lease leaves the source in place.

If the node stops during cleanup, or another publisher reuses the source name
during recovery, inspect the hidden directory named `.ssync-claim-*` beside
the source. A retained entry keeps its original basename. Compare it with any
current publication before restoring it. The node logs a restore conflict and
excludes these private entries from browsing.

### Anywhere on the peer

With `--allow-anywhere` on both nodes, a path starting with a slash names any
file on the peer:

```bash
ssync :/var/log/syslog .              # get a file from anywhere
ssync -r :/data/archive/2026/ ./old/  # or a directory
ssync patch.bin :/opt/app/            # put a file anywhere
ssync --rm :/tmp/scratch.bin
```

A file sent to an absolute path arrives in the peer's inbox first and is moved
into place once it has been verified, so a partial file never appears at the
destination. Missing directories are created. If it cannot be put there (the
peer's user may not write to that directory, say), the send ends as refused,
not as delivered, and the file stays in a holding directory in the peer's
inbox. The interactive prompt works within the outbox only.

Sending returns as soon as the node has queued the file, unless you ask to
[watch it](#watching-progress).

## The interactive prompt

`ssync` with no arguments (or `ssync term`) opens a prompt, in the style of an
ftp client:

```text
ssync:/> ls
   3.0 KB  logs/  (2 files)
     3 B   top.txt
ssync:/> cd logs
ssync:/logs> get pass-0042.bin --now
ssync:/logs> put ~/command.bin
ssync:/logs> quit
```

| Command | Effect |
|---|---|
| `ls [PATH] [--all]` | List the peer's files; `--all` descends |
| `cd [PATH]`, `pwd` | Move around the peer's files |
| `lcd [DIR]`, `lpwd` | Move around local files |
| `get PATH [--now]` | Fetch a file into the inbox |
| `take PATH [--now]` | Fetch a file; the peer removes it once it has arrived |
| `put FILE [NAME] [--now]` | Send a local file |
| `rm PATH` | Delete a file on the peer |
| `pass start [SECONDS]`, `pass stop` | Let this node transmit unasked, or stop it; see [staying silent between passes](nodes.md#staying-silent-between-passes) |
| `queue [--local]` | Files the peer is sending, or this node is sending |
| `cancel PATH [--local]` | Stop a file in flight; the receiver drops what it had |
| `status` | The node, its link and its transfers |
| `quit` | Leave |

Tab completes names on the peer. In the prompt, `get` and `take` return at once
and the file arrives in the inbox.

`ssync -c "COMMAND"` runs one prompt command and exits, which suits scripts:

```bash
ssync -c status
ssync -c "queue --local"
ssync -c "cancel logs/pass-0042.bin"
```

## Finding the node

`ssync` finds the local node by its port, 9000 unless `--port N` says
otherwise, or by `--control-socket PATH`. Only the node's own user can use it,
unless the node was started with `--control-group`.

## Exit status

| Code | Meaning |
|---|---|
| 0 | Done, or queued |
| 1 | The node or the peer refused, or no node is running |
| 2 | The arguments do not describe a transfer |
| 130 | Interrupted |

## Other tools

[`ssync monitor`](monitor.md) (transfers, the peer's files and the link on
screen), [`ssync lab`](local-lab.md) (a simulated link),
`ssync bench` (hashing and packet speed on this machine) and `ssync config`
(the node's effective settings).
