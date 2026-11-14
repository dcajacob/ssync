# Configuration reference

Settings come from, in rising order of precedence:

1. built-in defaults;
2. `~/.config/ssync/config.toml`, then `~/.ssync.toml`, then `./.ssync.toml`;
3. command-line options.

A service names exactly one file instead: `ssyncd --config /etc/ssync/node.toml`
reads only that file. `ssync config` prints the node's effective settings.
Unknown sections and keys are errors, so a typo is not silently ignored.

See [`ssync.example.toml`](https://github.com/dcajacob/ssync/blob/master/ssync.example.toml)
for a commented starting point.

## [node]

The node, `ssyncd`. Each key is also a command-line option
(`max_data_rate_bps` is `--max-data-rate-bps`).

| Key | Default | Meaning |
|---|---|---|
| `peer` | none (required) | The node at the other end: `HOST` or `HOST:PORT` |
| `bind_host` | `"0.0.0.0"` | Address to listen on |
| `bind_port` | `9000` | UDP port, used in both directions |
| `root` | `~/ssync`, or `$SSYNC_ROOT` | Directory holding the two below |
| `inbox` | `ROOT/inbox` | Files from the peer land here; `false` to refuse them |
| `outbox` | `ROOT/outbox` | Every file here is sent to the peer; `false` for none |
| `outbox_prefix` | `""` | Directory in the peer's inbox for outbox files |
| `allow_browse` | `true` | Whether the peer may list the outbox and get files from it |
| `allow_delete` | `true` | Whether the peer may also delete and take those files |
| `allow_anywhere` | `false` | Whether absolute paths work; both nodes must allow it |
| `max_data_rate_bps` | `0` | Cap on file data sent, in bits per second; 0 is no cap |
| `dscp` | `"le"` | DiffServ class on every packet sent: `"le"` (bulk), `"cs1"`, `"none"`, or a number from 0 to 63. See [sharing the link](deployment.md#sharing-the-link-with-interactive-traffic) |
| `chunk_size` | `1200` | File bytes per packet |
| `checksum_type` | `"sha256"` | Or `"crc32"`, `"none"` |
| `hash_first` | `false` | Hash each file before sending rather than while sending |
| `open_loop_passes` | `10` | Times to send an outbox file nobody confirms; 0 is until confirmed |
| `pass_interval_s` | `30.0` | Wait between those passes |
| `max_repair_rounds` | `0` | Give up repairing a file after this many requests; 0 is never |
| `auto_list` | `true` | Fetch the peer's listing once the link is two-way |
| `wait_for_pass` | `true` | Start silent: transmit nothing until `ssync pass start`, or until the peer calls. `false` transmits whenever there is something to send. See [staying silent between passes](nodes.md#staying-silent-between-passes) |
| `control_socket` | per user and port | Where the `ssync` client reaches the node |
| `control_group` | none | Group allowed to use the control socket besides its owner |

## [monitor]

`ssync monitor`.

| Key | Default | Meaning |
|---|---|---|
| `output_dir` | `~/ssync/inbox` | The node's inbox |
| `node_port` | `9000` when a node is running there | The node to show and act on the peer's files |
| `control_socket` | from `node_port` | The node's control socket |
| `refresh_interval_s` | `0.5` | Refresh interval |

## [global]

| Key | Default | Meaning |
|---|---|---|
| `log_level` | `"INFO"` for the node | `CRITICAL`, `ERROR`, `WARNING`, `INFO` or `DEBUG` |
