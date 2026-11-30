# Decoding captures with Wireshark

The repository includes a Wireshark dissector for the version 2 wire protocol,
[`tools/wireshark/ssync.lua`](https://github.com/dcajacob/ssync/blob/master/tools/wireshark/ssync.lua).
It names every field of METADATA, DATA, FEC, REQUEST, STATUS and BEACON frames in
Wireshark and `tshark`, and gives each packet a one-line summary:

```text
METADATA 00010203 name=images/pass-042.bin size=3000 chunks=3 digest=SHA256
DATA 00010203 chunk 5 (1200 bytes)
FEC 00010203 RS_GF256 block=32 (k=16) parity=2 (1200 bytes)
STATUS 00010203 INCOMPLETE missing 12 chunks in 2 ranges: 1-2,10-19
REQUEST f0f1f2f3 GET NOW path=logs/today.txt
STATUS f0f1f2f3 RESULT NOT_FOUND
BEACON node 11223344 caps=RECEIVES|FEEDBACK|SENDS peer_age=1500ms sending=2
```

The eight hex digits are the start of the transfer ID, request token or node ID.
See [the protocol specification](draft-space-sync-transport-00.md) for what the
fields mean, and [Debugging with tcpdump](tcpdump-debugging.md) for how to take
a capture.

## Install

The dissector is one Lua file and needs a Wireshark built with Lua, which the
packaged builds are. It was tested with Wireshark 4.6.

For one run, load it from the checkout:

```bash
tshark -X lua_script:tools/wireshark/ssync.lua -r ./ssync-loopback.pcap
wireshark -X lua_script:tools/wireshark/ssync.lua ./ssync-loopback.pcap
```

To have it always loaded, copy it into your personal Lua plugins folder. On
Linux:

```bash
mkdir -p ~/.local/lib/wireshark/plugins
cp tools/wireshark/ssync.lua ~/.local/lib/wireshark/plugins/
```

On other systems, **Help > About Wireshark > Folders** shows the folder as
*Personal Lua Plugins*. Restart Wireshark, or press Ctrl+Shift+L to reload Lua
plugins. Do not also pass `-X lua_script:` once the file is installed, or the
protocol is registered twice.

## Which packets are decoded

- UDP port 9000, the default node port. Change it under **Preferences >
  Protocols > SSYNC**, or with `-o ssync.udp_port:9010`.
- Any other UDP port, when the datagram starts with the `SS` magic and its
  length matches the header. This catches nodes running on non-default ports.
  Turn it off with `-o ssync.heuristic:FALSE`.
- Any port you choose: right-click a packet, **Decode As...**, and pick SSYNC,
  or use `-d udp.port==9010,ssync`.

Only version 2 is decoded. A frame of any other version is marked *Unsupported
Space Sync version* and left undecoded. Frames whose lengths do not add up, and
unknown frame types, are flagged in the same way a node would discard or ignore
them.

## Examples with tshark

The commands below assume the dissector is installed; otherwise add
`-X lua_script:tools/wireshark/ssync.lua` to each.

One line per packet:

```bash
tshark -r ./ssync-loopback.pcap -Y ssync
```

Every field of the repair requests:

```bash
tshark -r ./ssync-loopback.pcap -V -Y "ssync.status.range_count > 0"
```

Everything about one transfer. Use the ID from a packet summary or from the
logs:

```bash
tshark -r ./ssync-loopback.pcap -Y "ssync.transfer_id[0:4] == 00:01:02:03"
```

A request and its answers, by token:

```bash
tshark -r ./ssync-loopback.pcap -Y "ssync.token[0:4] == f0:f1:f2:f3"
```

Which chunks were sent, and how often, as a table:

```bash
tshark -r ./ssync-loopback.pcap -Y "ssync.type == 2" -T fields -e frame.time_relative -e ssync.data.chunk_index
```

FEC parity packets:

```bash
tshark -r ./ssync-loopback.pcap -Y "ssync.type == 5"
```

Refusals and cancellations:

```bash
tshark -r ./ssync-loopback.pcap -Y "ssync.status.kind == 2 && ssync.status.result != 0"
```

Frames a node would have dropped:

```bash
tshark -r ./ssync-loopback.pcap -Y "ssync.unsupported_version || ssync.bad_length || ssync.malformed"
```

Live, on the loopback interface:

```bash
sudo tshark -i lo -f "udp" -Y ssync
```

## Field names

Filters and `-e` columns use these names. `tshark -G fields | grep ssync` lists
them all.

| Frame | Fields |
|---|---|
| Header | `ssync.version`, `ssync.type`, `ssync.flags`, `ssync.payload_length` |
| Shared | `ssync.transfer_id`, `ssync.token` |
| METADATA | `ssync.metadata.file_name`, `.file_size`, `.chunk_size`, `.total_chunks`, `.checksum_type`, `.digest`, `.digest_pending`, and one per tagged field: `.mission_tag`, `.user_note`, `.source_mtime_ns`, `.reply_port`, `.primary_frontier`, `.in_reply_to`, `.content_kind`, `.block_chunks`, `.block_crc`, `.destination`, `.fec.scheme`, `.fec.data_shards`, `.fec.parity_shards` |
| DATA | `ssync.data.chunk_index`, `.length`, `.payload` |
| FEC | `ssync.fec.block_start_chunk`, `.scheme`, `.block_k`, `.parity_index`, `.length`, `.payload` |
| REQUEST | `ssync.request.op`, `.flags.now`, `.flags.want_binding`, `.path`, `.include_checksum`, `.recursive`, `.pattern`, `.save_as`, `.rate_limit_bps`, `.rate_limit_group` |
| STATUS | `ssync.status.kind`, `.state`, `.result`, `.range_count`, `.range.start`, `.range.end`, `.missing_chunks`, and `ssync.status.file_info.*` |
| BEACON | `ssync.beacon.node_id`, `.capabilities`, `.capabilities.calling`, `.peer_age_ms`, `.sending_transfers` |

A STATUS of kind REQUEST_RESULT carries either a request token or a transfer
ID, and the frame does not say which, so it matches both `ssync.token` and
`ssync.transfer_id`. The token in a METADATA frame's IN_REPLY_TO field also
matches `ssync.token`, so a token filter shows a request, its result and the
transfer that answers it.

## Check the dissector

`tests/test_wireshark_dissector.py` writes a capture with the project's own
encoders, reads it back through `tshark` and compares the decoded fields. It is
skipped when `tshark` is not installed.

```bash
uv run pytest -q tests/test_wireshark_dissector.py
```
