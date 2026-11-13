# Debugging Space Sync with tcpdump

This guide shows how to capture and inspect Space Sync UDP traffic with `tcpdump`.

## Why use tcpdump

Use packet captures when you need to verify:

- sender packets are actually leaving the host
- receiver replies (feedback/repair) are present or missing
- packet rate/order during open-loop or feedback transfers
- whether problems are application-level or network-level

## Prerequisites

- `tcpdump` installed
- permission to capture packets (root, `sudo`, or Linux capabilities)
- Space Sync environment available (`uv sync --dev`)

## Manual capture workflow

Start two nodes on loopback, as in [Getting started](getting-started.md): one
on port 9000 with `--root ./craft`, one on port 9001 with `--root ./ground`.

Start the capture:

```bash
sudo tcpdump -i lo -nn -s 0 -U -w ./ssync-loopback.pcap "udp and (port 9000 or port 9001)"
```

Then move a file, for example through the outbox:

```bash
head -c 2000000 /dev/urandom > craft/outbox/capture-me.bin
```

Stop capture with `Ctrl-C` in Terminal B.

Namespace lab capture (when using `ns_tx`/`ns_rx`):

```bash
sudo ip netns exec ns_tx tcpdump -i veth_tx -nn -s 0 -U -w ./ssync-ns-tx.pcap "udp and host 10.23.0.1 and host 10.23.0.2"
sudo ip netns exec ns_rx tcpdump -i veth_rx -nn -s 0 -U -w ./ssync-ns-rx.pcap "udp and host 10.23.0.1 and host 10.23.0.2"
```

## Inspecting the capture

Basic packet list:

```bash
tcpdump -nn -r ./ssync-loopback.pcap
```

Show payload bytes:

```bash
tcpdump -nn -X -r ./ssync-loopback.pcap
```

Count packets:

```bash
tcpdump -nn -r ./ssync-loopback.pcap 2>/dev/null | wc -l
```

Decode the frames by name (frame type, transfer ID, chunk index, missing
ranges) with the Wireshark dissector; see [Decoding captures with Wireshark](wireshark.md):

```bash
tshark -X lua_script:tools/wireshark/ssync.lua -r ./ssync-loopback.pcap
```

Direction hints:

```bash
tcpdump -nn -r ./ssync-loopback.pcap "dst port 9000"   # sender -> receiver
tcpdump -nn -r ./ssync-loopback.pcap "not dst port 9000"   # receiver -> sender
```

## Captures with loss, delay and outages

The [local link lab](local-lab.md) runs both ends across a real `tc/netem` link
and can record what crosses it. Use it when you need to see how the protocol
behaves under impairment, not on a clean loopback.

## Common issues

- `tcpdump: permission denied`
  - Run with `sudo`, or grant capture capabilities to `tcpdump`.
- No packets captured
  - Wrong interface (for loopback use `lo` on Linux).
  - Wrong port filter.
  - Sender/receiver not actually running.
- Only one direction captured
  - The other node may not be running, or is not hearing this one.
  - Check each node's `--peer` and `--bind-port`, and local firewall rules.
- A file never completes
  - Capture both directions and check whether the receiver emits
    `STATUS(INCOMPLETE)` with missing ranges, then a terminal `STATUS(COMPLETE)`.
  - `ssync -c status` on each end shows the link state and what is in flight.

A node uses one UDP port for both directions, so a capture filtered on the two
nodes' ports sees everything between them.
