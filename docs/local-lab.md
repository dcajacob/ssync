# Local link lab and two-laptop tests

`ssync lab` starts a local test environment with real UDP traffic crossing a
virtual Ethernet cable between **two separate Linux network namespaces**. A
private user namespace supplies the capabilities needed by `ip` and `tc` inside
the lab. It does not modify the host's interfaces, routes, or traffic shaping.
The kernel releases the temporary networks when their processes exit.

## Start the lab

Install the ground profile into a Python 3.13/3.14 environment, and install your
distribution's `iproute2` and `util-linux` tools if needed. Textual is included
in the ground profile and the checkout's default development dependencies.

The default is **one Textual dashboard** with the transfer monitor and hole map,
sender and receiver logs, and graphical link controls. It does not need tmux.
Running from a terminal uses that terminal. When launched without a terminal,
it opens one desktop window (Ptyxis, GNOME Terminal, or Konsole).

```bash
ssync lab
ssync lab ./my-payload.bin --profile leo_stressed
ssync lab --size-mib 32 --rate-bps 2000000
```

From a development checkout, run:

```bash
uv run ssync lab
```

uv uses the project's Python version and environment automatically. The default
development dependencies already include the monitor, so no extra flags are
needed. To use pip instead, prepare a dedicated environment once:

```bash
python3 -m venv .venv-lab
.venv-lab/bin/python -m pip install '.[ground]'
.venv-lab/bin/ssync lab
```

### Ubuntu's one-time namespace permission

Ubuntu may restrict user namespaces for ordinary terminal processes even when
they work inside a desktop application with an existing AppArmor permission.
`uid_map: Operation not permitted` is one way that restriction appears. The lab
checks namespace access before creating payloads or opening the dashboard and reports the
one-time setup command:

```bash
sudo python3 scripts/install_lab_apparmor.py
uv run ssync lab
```

The installer creates a root-owned, **non-setuid** helper at
`/usr/local/libexec/ssync-lab-netns` and an AppArmor profile at
`/etc/apparmor.d/ssync-lab-netns`. The profile grants user namespace permission to
that helper and its lab children using Ubuntu's documented per-application
policy model. It does not grant host root privileges, modify the terminal/Python
profiles, or disable the system-wide restriction. Administrator approval is
required once to install the system policy; ordinary runs need no sudo.

Preview the policy compilation without installing, or remove this setup later:

```bash
python3 scripts/install_lab_apparmor.py --check
sudo python3 scripts/install_lab_apparmor.py --remove
```

The installed helper executes the distribution's `/usr/bin/unshare`, so updates
to that system tool continue to apply. Existing unrelated files at the install
paths are preserved; failed installation restores the previous managed files.

The dashboard appears after the receiver is ready, with compact single-row
buttons, inputs, and selectors. Use the mouse, Tab/Shift-Tab,
or the shortcuts shown in the footer:

| Control | Behavior |
|---|---|
| Send trial / F5 | Send the selected payload to a fresh trial directory; disabled while sending |
| Payload selector / F6 | Choose the startup file, a generated random file size, a random size each trial, or the nested-folder test |
| Stop transfer / F8 | Cancel active manual transfers and background repairs; keep the lab running |
| Get file now / F9 | Node mode: ask the spacecraft for the selected file in **Spacecraft files**, ahead of everything it is sending |
| Refresh / F10 | Node mode: ask the spacecraft for its file list now |
| Start cycle / Stop cycle / F7 | Repeat all six sizes and the nested-folder test; stop cancels all active transfers |
| Transfer table | Select a file to inspect its progress and hole map |
| Profile selector / Apply profile | Replace both directions with Clean, LEO nominal, LEO stressed, or Open-loop harsh without restarting workers |
| Forward / Return forms | Edit bandwidth and its unit, one-way delay, jitter, loss, and corruption |
| Apply forward / Apply return | Apply that form immediately; errors appear inline and successful updates are acknowledged |
| Both off / Return off | Disable both directions or just the feedback path |
| Restore | Bring the link back with the latest edited settings |
| Reset link | Restore startup link settings and reset the forms |
| Reset backfill counter | Reset the session's late/retransmitted-chunk counter without changing files or link settings |
| Stop lab / F12 / Ctrl-Q | Stop transport workers and close the dashboard |

F4 focuses the forward bandwidth field. Text inputs retain unsaved edits during
background refresh. The live settings below each form show the last applied
configuration, including any advanced netem options; disabled directions label
them as saved settings for restoration. Jitter and packet corruption have
separate controls: setting Loss to zero does not turn either of them off.
The logs remain visible and scroll independently.

Choose a preset in the **Profile** selector above the direction forms, then click
**Apply profile**. Both forms update after the lab acknowledges the change, even
while a transfer is running. This replaces manual settings and unsaved form edits.
The current profile is shown next to the link status; applied manual edits show
**Custom (edited)**. Choosing a preset alone does not change the link.
Profile changes affect subsequent traffic; existing holes still need to recover,
and the session backfill counter keeps its history until reset.

Applying a profile preserves a current **Both off** or **Return off** outage.
Use **Restore** to enable the disabled direction with the selected settings.
**Reset link** always returns to the lab's original startup settings.

The **Payload · next trial** selector offers random files of **1 KiB, 64 KiB,
1 MiB, 16 MiB, 64 MiB, and 256 MiB**, plus **Random size each trial** and
**Nested folders · 5 files**. Choose a payload, then click **Send trial** or press
F5. You can choose the next payload while a transfer runs. The header shows the
file or folder being sent, its size, and the file count for a folder.

Random files are generated on demand and cached in the lab's `payloads/`
directory. Repeating a size reuses those bytes for comparisons. The startup
file remains available in the selector, including a file supplied on the command
line or a demo sized with `--size-mib`. The startup demo contains fresh random
bytes as well. The default trial budget scales with payload size and the selected
downlink bandwidth, and grows if a running trial's link is slowed. Use an
explicit `--timeout SECONDS` when you want a fixed limit.

The nested-folder test includes a root file, files at several subfolder depths,
and an empty file. A single trial sends all five files with their relative paths.
Verification checks each file's SHA-256 and the complete path/size/hash manifest,
and reports unexpected files. Per-file results are retained with the trial.

Click **Start cycle** or press **F7** to repeatedly send **1 KiB → 64 KiB →
1 MiB → 16 MiB → 64 MiB → 256 MiB → Nested folders**, then start again at
1 KiB. The lab prepares the next payload while the current one sends. It starts
the next pass as soon as the sender is ready, while verification runs in the
background. The dashboard shows the pass, step, and passed/failed trial counts.

In open loop, each repeat of an unchanged payload uses the original transfer IDs
and destination directory. The receiver keeps its existing chunks, so each pass
can fill holes left by earlier passes. This applies to each file in the nested
tree. A separate result is still recorded for every pass, based on the receiver's
accumulated coverage when it is verified. Starting a new cycle or changing the
source starts a fresh transaction. Ordinary feedback trials use separate
transactions; returning to feedback can finish a retained open-loop transfer.

Link settings and profiles remain editable during a cycle. **Stop cycle** or F7
cancels all active transfers and stops automatic sends. **Stop transfer** or F8
cancels manual work while keeping the receiver and link controls running. **Stop lab**
or Ctrl-C exits the lab. Starting again begins a new cycle at 1 KiB. Starting a
cycle during a manual trial queues it after that trial. Failed transfers are
recorded and the sequence continues; a payload-preparation error stops the cycle
and displays its reason. Trial results and received files remain in the lab's
artifacts directory. Single-trial sends and payload selection are available
after stopping the cycle.

The chunk bitmap shows **one colored pixel per actual DATA chunk**, with two
independently colored pixels stacked in each terminal character. Pixels run
left to right, then down: green is received, red is a missing chunk behind
received data, dark grey is data the stream has not reached, and cyan marks
the latest arrival. There are no grouped or partially filled cells, so larger
files do not change what a pixel means.

Large files span multiple pages. **Earlier** and **Later** hold the page you
choose while the transfer continues. **Following** keeps the latest arrival
in view; click it to hold the current page, or **Follow latest** to resume.
The bitmap lists its visible chunk indexes (starting at zero) and page number.
A temporary hole may be a delayed or reordered packet. The session's **backfills**
counter counts chunks arriving behind later chunks, including reordered arrivals
and retransmissions across trials; it is not a packet-loss counter. Actual sender
retransmissions are recorded per trial in `sender-NNN.json` and `result-NNN.json`.

Feedback uses an adaptive pipeline of outstanding chunks per transfer. It starts
with eight small batches when the link is unknown, then targets 1.5 times the
payload bandwidth × feedback round-trip budget, including a 50 ms scheduling
allowance. The window ranges from one to 64 batches. Each batch covers different missing chunks;
receiving unrelated data does not acknowledge it. Received chunks immediately
free capacity for new requests, while lost
requests and partially received batches repeat only their remaining holes at
the adaptive retry interval, without exponential backoff. STATUS payloads stay
at or below 1,200 bytes, including when holes are scattered, to avoid fragmenting feedback packets on the lab's 1,500-byte link.
Both original DATA and repair DATA share the sender's pacing budget. This is a
bounded window. Individual STATUS packets remain small as the window grows.

The lab reads the acknowledged live bandwidth, delay, jitter, return bandwidth,
and explicit sender cap, so rate and profile edits resize the window during a
transfer. It accounts for the return path's capacity and the encoded feedback
cost. Ordinary receivers estimate bandwidth from the forward stream and delay
from the first DATA response to a request, excluding ambiguous retransmissions.
The TUI shows the current window, feedback RTT budget, and base retry timeout.
A slow return channel and the final few missing chunks can still limit effective
downlink throughput.

Repair retry timing also adapts by default. The receiver measures the first DATA
response to each batch that has not been retransmitted, then uses smoothed delay
plus four times its variation. The UDP repair timer has a 100 ms minimum and a
50 ms scheduling margin; slow chunk transmission and the live lab RTT budget can
raise that minimum. Before a usable sample arrives, the configured 1.5 s timeout
remains the fallback. Existing requests adopt updated timing without resetting
their timer origins. Return-queue allowances remain in effect, and actual
progress restarts a batch's timer so a draining response is
not repeatedly requested. When return bandwidth is known, estimated feedback
queueing is accounted for separately so a large initial request burst does not
inflate retries for the sparse tail. That queue estimate drains with time even
when feedback is lost, and follows live return-rate changes. These estimates
are per transfer.

The ground receiver keeps repeating unanswered requests without increasing their
interval after loss. The space sender de-duplicates identical whole requests,
including interleaved copies already queued, active, or recently completed.
Different missing-range requests remain eligible immediately; there is no
per-chunk de-duplication state. The recent-request window is configurable through
`repair_duplicate_suppression_s` (default 1 s, previously 0.2 s) and starts when
service finishes, so copies queued during a slow send do not immediately replay
it. Failed, partial, or cancelled service remains retryable. The recent cache is
bounded to 1,024 requests per transfer. Skipped duplicates do not consume repair
rounds; useful DATA continues to share the configured sender pacing budget.

Run `uv run ssync lab --no-adaptive-repair-timeout` to compare with the previous
fixed timeout floor while keeping the adaptive window. Standalone receivers and
`ssyncd` accept the same advanced option. This timer is independent of the sender's
overall transfer deadline and feedback idle timeout.

Run `uv run ssync lab --no-adaptive-repair-window` for the fixed eight-batch
comparison. This changes window sizing, not packet sizes or the link profile.

The lab uses this pipeline by default. Standalone receivers expose the advanced
`--repair-pipeline-batches` initial/fixed setting (1–64); `1` selects the previous serial repair
scheduler for comparison. `receiver-ready.json` records the lab receiver settings.
Standalone receivers also support `--no-adaptive-repair-window` and the hard
`--repair-pipeline-max-batches` cap.
The default sender repair-round allowance is 64 to accommodate the smaller
feedback packets; explicit limits remain authoritative. The lab retains its
existing allowance of 256 rounds per trial.

The default demo is 16 MiB with 1200-byte DATA chunks. Sender pacing follows
the live downlink bandwidth by default, including profile changes. A source
file can be supplied instead. Do not change it during a trial. Sender and
receiver use the same transport engines as ordinary `ssync`, with explicit,
recorded lab settings; personal `.ssync.toml` files do not change these settings.
The sender and receiver are supervised processes; closing the dashboard stops
both. Full settings, logs, and results remain in the saved files, whose location
is shown at the bottom of the dashboard. The header shows the source file and
whether sender pacing follows the downlink or has an explicit cap; the status
bar reports ready, sending, or verified/failed.

Stop lab, F12, Ctrl-Q, Ctrl-C, or closing the terminal display stops all network
workers. Results remain on disk.
Interrupting a run returns 130; headless success returns 0, failed verification
or timeout returns 1, and setup/argument errors return 2. A sender still active
at shutdown is recorded as `interrupted_trial` in `stopped.json`.

The earlier layouts are available explicitly with `ssync lab --layout tmux`
(requires tmux) and `ssync lab --layout tabs`. The `--terminal` option selects
the desktop terminal used when a new window or tabs are needed.

## Node mode

By default each side of the lab runs as a node, as `ssyncd` would on a
real link: one UDP port per side for files in both directions, node beacons,
and requests. The spacecraft (transmit namespace) exports the lab's payload
cache (`payloads/`) and accepts uplinked files into `uplinked/`; the ground
(receive namespace) receives trials into `received/` and lists the spacecraft
automatically once the link is two-way.

The dashboard's **Spacecraft files** panel shows that listing and the link
state (`two-way`, `receiving only` or `silent`). F9 asks for the selected file
now, pre-empting whatever is going down; it arrives under
`received/requested/`, apart from trial directories. F10 refreshes the list.
Both go through the impaired link, so listing and fetching are tested under the
same loss, delay and outages as trials. Run a few trials or a cycle first to
fill the payload cache with files to fetch.

`--no-nodes` runs the previous separate sender and receiver workers instead,
for comparing results with earlier runs. The same profiles give the same
outcomes and repair counts in both modes. In node mode, beacons cross the link
from the start, so the link counters show traffic before the first trial.

Files the ground node writes for inspection: `ground-node.json` (link state),
`peer-listing.json` (the latest listing), and `ground-requests/` with
`ground-responses/` (dashboard requests and their answers).

## Profiles and error patterns

### Change a running link

In the Forward form, for example, set Rate to `2`, Unit to `Mbit/s`, Delay to
`100`, and Loss to `2`, then click **Apply forward**. This applies 2 Mbit/s,
100 ms one-way delay, and 2% random loss while the current transfer continues.
The Return form controls receiver → sender traffic independently.

The forms accept bit/s units using the unit selector; delay and jitter are in
milliseconds; loss and corruption are percentages from 0% to 100%. A blank field
keeps its current setting. Jitter set to zero also removes its distribution;
changing only the delay retains jitter. A loss update selects random loss
instead of an earlier advanced loss model. Advanced model fields are left blank
so applying other settings preserves them. Errors appear inline without stopping
the transfer; the live labels update only after backend acknowledgement.

The default `clean` profile provides a baseline with no added delay, jitter,
loss, or corruption: just run `uv run ssync lab`, then adjust bandwidth and
fixed delay as desired. In an already running `leo_nominal` lab,
set **Loss**, **Jitter**, and **Corrupt** to `0` in **both** forms and apply each
direction. This retains bandwidth and fixed delay while disabling those three
impairments. Custom duplication or reordering options remain visible in the
live settings and require a suitable startup override to remove.

Changes apply immediately using `tc qdisc change`, keeping the transport
processes and current transfer running. They can affect queued packets. Settings
edited while a direction is blacked out are saved for restoration; **Restore**
brings the link back with those edits. **Reset link** restores startup settings.
All control actions and their results are recorded in `events.jsonl`; current
effective settings and qdisc statistics are in `link.json`.

The sender follows the selected downlink bandwidth, updating during a transfer.
There is no separate default 4 Mb/s cap. Pacing accounts for packet headers;
the receiver shows useful file throughput, so headers, repairs, CPU, and disk
limits can make the measured value lower than the link's bandwidth ceiling.

For a controlled source limit, pass an optional payload cap such as
`uv run ssync lab --rate-bps 4000000`. The forward form shows that explicit cap
when it limits traffic. `--rate-bps 0` uses automatic pacing, the default.
Both the header and saved sender results identify the pacing mode; results
include the live rate changes used by the sender.

In the optional tmux/tab layouts, the Link pane retains its `e` editor with
commands such as `down rate 2mbit delay 100ms loss 2%` and
`up rate 128kbit delay 300ms loss 5%`. To disable the LEO profile's impairments,
use `down loss 0 jitter 0 corrupt 0` and `up loss 0 jitter 0 corrupt 0`.

### Set startup conditions

`clean` is the default, with 50 Mbit/s links and no added delay, jitter, loss,
or corruption. `leo_nominal`, `leo_stressed`, `leo_harsh`, and `open_loop_harsh` are also
available with `--profile` at startup or the dashboard's live profile selector.
These are synthetic test conditions,
not measured radio channels. `leo_nominal` includes 10 ms / 25 ms forward/return
jitter and 0.01% / 0.03% corruption in addition to packet loss; all are shown in
the dashboard.
`open_loop_harsh` disables feedback and repairs at both endpoints, including
receiver beacons. Each manual trial repeats its files, under the same transfer
IDs, until the receiver has the whole payload or the trial times out: the
supervisor sees the received files and tells the sender to stop, since nothing
on the link can. Start the lab with `--no-open-loop-repeat` to send one pass with
bounded tail redundancy instead; loss can then leave the file incomplete. A cycle
sends one pass per contact and continues the same transfer on later passes. The
`--no-streaming-repairs` comparison sender also sends one pass. `leo_harsh` uses the same impairments with feedback enabled.
Applying either profile changes protocol mode during an active transfer without
restarting the workers. Clean and LEO profiles restore feedback unless the lab
was started with `--no-feedback`, which overrides every profile.

For a feedback-enabled link, **Return off** simulates an uplink outage. The sender
keeps sending new DATA, treats five seconds without matching peer control as
uplink loss, and starts replaying retained unconfirmed files only after 30 seconds
of silence. The disposable veth peers use permanent neighbour entries so
losing return ARP traffic cannot disable the forward link. New originals take
precedence over full-file replay. Restored uplink
activity must remain stable for two seconds before repairs resume; a COMPLETE
confirmation can finish its file immediately. Replays use the same transfer IDs
so the receiver de-duplicates received chunks. The dashboard shows uplink loss,
the replay countdown and repeated chunks.

During an outage, a cycle sends the rest of its current pass. The sender then
replays the retained transfers until feedback recovers and the cycle can start
its next pass.

Use `--uplink-loss-timeout-s`, `--uplink-repeat-after-s`, and
`--uplink-recovery-hold-s` to adjust these intervals, or `--no-adaptive-feedback`
for the older behavior. Automatic trial budgets extend during a detected outage;
an explicit `--timeout` remains a hard limit.
The LEO/harsh rate, delay, jitter, loss, and corruption values match the older
namespace scripts, but this lab uses netem's rate control rather than their HTB
hierarchy. Inspect the recorded qdiscs when comparing results.

Forward means sender → receiver; return means receiver → sender. Both directions
are shaped, including feedback on its ephemeral reply port. Each direction can
be overridden with ordinary netem arguments:

```bash
ssync lab --profile clean \
  --down-netem 'rate 10mbit delay 80ms 10ms loss gemodel 1% 50% 80% 0.1%' \
  --up-netem 'rate 128kbit delay 300ms loss 2%' \
  --seed 42
```

This supports netem's loss models, duplication, corruption, reordering, delay
distributions, and other options supported by the installed kernel/iproute2.
`--seed` controls the forward PRNG; the return seed is one higher. Repeating a
seed does not make OS scheduling, timing, or the full transfer deterministic.
Startup creates the qdiscs; live edits, profile changes, and outage controls
change those existing qdiscs. `events.jsonl` records the changes and selected
profiles; `link.json` and the sampled history include the current profile.
Queue limit is 10,000 packets unless
overridden in the quoted netem options. The virtual link MTU is 1500; chunk-size
validation accounts for IPv4, UDP, and ssync DATA framing overhead.

Some kernels/distributions restrict unprivileged namespaces. On Ubuntu, use the
app-specific setup above. Other denials must be resolved through the machine's
supported namespace policy. The ordinary lab command does not invoke sudo,
change system policy, or fall back to unshaped traffic.
`netem corrupt` acts on packets rather than modeling RF bit errors, coding, or
modem behavior. Kernel timers and shared CPU scheduling limit timing accuracy.

## Automated trials and artifacts

```bash
ssync lab --headless --profile clean --size-mib 1
ssync lab --headless ./payload.bin --profile leo_stressed --timeout 180
ssync lab --headless --profile clean --no-feedback --size-mib 1
```

`--headless` starts one transfer automatically, verifies the destination, and
cleans up. It does not need tmux, Textual, or a desktop terminal. `--no-feedback` sends
open-loop and repeats until the receiver has the payload. Its sender outcome
remains `sent_unconfirmed`; the separate lab result verifies the receiver's
bytes. With `--no-open-loop-repeat` it sends one pass, and loss may leave an
incomplete file, which correctly fails the lab check. Set a timeout large enough for the payload,
pacing, and intended outages. The default automatic limit (`--timeout 0`) is at
least 180 seconds, with additional time for larger files or slower links. It
allows twice the estimated paced transmission duration plus 60 seconds for
recovery, and does not shrink when a running trial's bandwidth increases.
An explicit positive `--timeout` remains a fixed per-trial limit. The active
limit appears in the dashboard and is recorded in each trial's result.

Outputs go to a new private `artifacts/lab-*` directory, or a **new** directory
specified with `--output-dir`. Existing directories are rejected. Files include:

- `config.json`, `source.json`, `revision.json`: requested link settings, source
  SHA-256/size, Git revision, code fingerprints, and Python/kernel versions.
- `network.json`, `receiver-ready.json`: distinct namespace IDs, interfaces,
  addresses/MTU, and effective receiver settings.
- `receiver.log`, `sender.log`, `supervisor.log`: component output.
- `sender-NNN.json`, `result-NNN.json`: effective sender settings, outcome,
  repair counts, elapsed time, and independent receiver SHA-256 verification.
- `trial-NNN-source.json`: the selected file or folder manifest, sizes, and
  expected hashes for that trial; folder results include every file's check.
  Automatic trials also record the cycle run, pass, and step in their source
  manifests and results. Open-loop repeats record the original `receiver_prefix`
  and per-file IDs. Streaming sender results include monotonic primary start and
  finish times for measuring handoffs.
- `payloads/`: generated random files and the nested test tree, created on demand.
- `link.json`, `link-history.jsonl`, `events.jsonl`: current/final qdisc statistics,
  sampled history, and live setting/outage actions and results (events exist when used).
- `link-control.json`, `control-responses/`: the latest control acknowledgement
  and individual acknowledgements for submitted controls.
- `lab-status.json`, `dashboard.json`: transport/cycle status and the dashboard heartbeat.
- `monitor.json`: last desktop monitor status, including its IPC binding.
- `tmux.json`: the private session socket and the role of each pane.
- `received/trial-NNN/`: published payloads; `stopped.json`: shutdown status.

This is a protocol/recovery lab, not evidence of radio or flight qualification.
Repeat trials and retain actual qdisc conditions alongside any performance result.

## How fast ssync itself can go

The lab runs both ends on one machine, so with the link opened up it measures
ssync and not a network. `--mtu` sets the simulated link's MTU, and
`--chunk-size` may then be as large as fits it (MTU minus 60 bytes):

```bash
ssync lab --headless --size-mib 1024 --down-netem "rate 10gbit" --up-netem "rate 10gbit" \
  --mtu 9000 --chunk-size 8940
```

ssync's cost is mostly per packet, so the chunk size sets its ceiling. One
1 GiB file on one laptop (16 cores, Python 3.13), verified each time:

| MTU | Chunk | 1 Gbit/s link | 10 Gbit/s link |
|---:|---:|---|---|
| 1500 | 1200 | 616 Mbit/s, 8.9 % repaired | 647 Mbit/s |
| 1500 | 1440 | 690 Mbit/s, 10.9 % repaired | |
| 9000 | 8940 | 823 Mbit/s, 13.1 % repaired | 2.6 Gbit/s, 3.3 % repaired |
| 32000 | 31940 | 956 Mbit/s | 3.7 Gbit/s, 4.5 % repaired |
| 65535 | 65475 | 955 Mbit/s | 4.8 Gbit/s, 6.2 % repaired |

At Ethernet's packet size the limit is about 70,000 packets a second, some
650 Mbit/s, whatever the link offers. A link that carries larger packets
lifts it in proportion until hashing and copying take over. These are single
runs on one machine: expect other figures elsewhere, and measure your own.

## Repeat on two laptops

Install the same reviewed ssync revision on both computers, on a private
network where each can reach the other. The commands below use a 1200-byte
chunk and a 4 Mb/s cap, matching `ssync lab --rate-bps 4000000`. Replace the
addresses with the laptops' own.

On laptop A:

```bash
ssyncd --peer LAPTOP_B_IP --bind-host LAPTOP_A_IP --root ./laptop-test \
  --chunk-size 1200 --max-data-rate-bps 4000000 --no-wait-for-pass
```

On laptop B:

```bash
ssyncd --peer LAPTOP_A_IP --bind-host LAPTOP_B_IP --root ./laptop-test \
  --chunk-size 1200 --max-data-rate-bps 4000000 --no-wait-for-pass
```

On laptop A, send the same source bytes as a local trial by putting them in the
outbox:

```bash
cp ./payload.bin laptop-test/outbox/
sha256sum payload.bin
ssync -c status
```

On laptop B, watch with `ssync monitor --output-dir ./laptop-test/inbox`, then
compare `sha256sum laptop-test/inbox/payload.bin`. Record the revision, the
effective settings (`ssync config`), payload size and network connection type
for comparison. LAN transfers include the physical network's conditions; they
do not inherit local netem shaping. Each node uses UDP port 9000 in both
directions, so that port must be allowed both ways. Swapping the laptops' roles
is a useful check for machine-specific behaviour.

The local command automates the one-computer lab. It does not yet deploy to or
remotely orchestrate the second laptop.

## Streaming repairs and overlapping trials

Streaming mode is the default. The lab keeps one sender session alive, inserts
ready repairs into the paced DATA stream, and starts the next cycle payload after
primary EOF while older trials finish. **Stop cycle** cancels all admitted transfers and stops repeating.
**Stop transfer** (F8) cancels active manual transfers; **Stop lab** exits the lab. Terminal JSON records may finish out of order.

Use `--no-streaming-repairs` for the older phase-based behavior. Compare repair
policies with `--repair-policy weighted --repair-share .05` or `.10`; the default
priority policy guarantees original progress after each 16 repair chunks.
Streaming files share one peer repair window. The monitor shows shared pending
credit and the mature exclusive frontier; the sender status shows primary/repair
DATA counts and queue age. See [streaming repairs](streaming-repairs.md).
