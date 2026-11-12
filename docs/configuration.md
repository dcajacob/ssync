# Configuration reference

CLI arguments override TOML. Config files load from `~/.config/ssync/config.toml`, `~/.ssync.toml`, then `./.ssync.toml`. The example file is opt-in. These are effective built-in defaults; use `ssync config COMMAND` to inspect local overrides.

## [send]

| Option | Default |
|---|---|
| `beacon_interval_s` | `1.0` |
| `chunk_size` | `1200` |
| `dest_host` | `"127.0.0.1"` |
| `dest_port` | `9000` |
| `drop_every_nth_data` | `0` |
| `drop_rate` | `0.0` |
| `feedback` | `null` |
| `feedback_wait_s` | `2.0` |
| `initial_pass_repair_max_chunks_per_burst` | `16` |
| `inter_packet_delay_s` | `0.0` |
| `json_output` | `false` |
| `log_level` | `"WARNING"` |
| `manifest_repeats` | `null` |
| `max_data_rate_bps` | `0` |
| `max_feedback_idle_timeouts` | `2` |
| `max_repair_rounds` | `32` |
| `midstream_repair_max_chunks_per_poll` | `512` |
| `midstream_repair_max_rounds_per_poll` | `1` |
| `periodic_metadata_every_n_chunks` | `0` |
| `periodic_metadata_interval_s` | `10.0` |
| `primary_feedback_max_rounds` | `0` |
| `primary_feedback_max_seconds` | `0.0` |
| `repair_duplicate_suppression_s` | `0.2` |
| `repair_queue_max_pending_requests` | `1024` |
| `repair_worker_max_chunks_per_burst` | `256` |
| `repair_worker_poll_interval_s` | `0.01` |
| `revisit_incomplete_passes` | `2` |
| `revisit_max_rounds_per_pass` | `8` |

## [receive]

| Option | Default |
|---|---|
| `adaptive_leading_hole_boost` | `true` |
| `beacon_interval_s` | `1.0` |
| `bind_host` | `"127.0.0.1"` |
| `bind_port` | `9000` |
| `feedback` | `false` |
| `forward_stream_quiet_s` | `0.5` |
| `incomplete_retention_s` | `86400.0` |
| `journal_flush_interval_s` | `0.5` |
| `keep_part_files_on_complete` | `false` |
| `leading_hole_boost_multiplier` | `4` |
| `leading_hole_max_repair_chunks_per_request` | `2048` |
| `leading_hole_min_span_chunks` | `2048` |
| `leading_hole_start_threshold_chunks` | `512` |
| `log_level` | `"WARNING"` |
| `max_active_allocation_bytes` | `34359738368` |
| `max_active_transfers` | `64` |
| `max_file_size_bytes` | `8589934592` |
| `max_repair_chunks_per_request` | `256` |
| `monitor_ipc_socket` | `null` |
| `output_dir` | `"received"` |
| `periodic_repair_min_seen_chunks` | `32` |
| `periodic_repair_request_s` | `0.5` |
| `pre_metadata_max_pending_bytes` | `8388608` |
| `pre_metadata_max_pending_bytes_per_transfer` | `524288` |
| `pre_metadata_max_pending_transfers` | `128` |
| `pre_metadata_ttl_s` | `30.0` |
| `repair_request_cooldown_s` | `0.2` |
| `repair_request_inflight_timeout_s` | `1.5` |
| `socket_rcvbuf_bytes` | `8388608` |
| `status_repeat` | `3` |
| `transfer_inactivity_timeout_s` | `10.0` |

## [sync]

| Option | Default |
|---|---|
| `beacon_interval_s` | `1.0` |
| `checksum` | `false` |
| `chunk_size` | `1200` |
| `delete` | `false` |
| `dest_port` | `9000` |
| `destinations` | `[]` |
| `drop_every_nth_data` | `0` |
| `drop_rate` | `0.0` |
| `dry_run` | `false` |
| `exclude` | `[]` |
| `feedback` | `null` |
| `feedback_wait_s` | `2.0` |
| `include` | `[]` |
| `initial_pass_repair_max_chunks_per_burst` | `16` |
| `inter_packet_delay_s` | `0.0` |
| `json_output` | `false` |
| `log_level` | `"WARNING"` |
| `manifest_repeats` | `null` |
| `max_data_rate_bps` | `0` |
| `max_feedback_idle_timeouts` | `2` |
| `max_repair_rounds` | `32` |
| `midstream_repair_max_chunks_per_poll` | `512` |
| `midstream_repair_max_rounds_per_poll` | `1` |
| `open_loop_max_rounds` | `10` |
| `periodic_metadata_every_n_chunks` | `0` |
| `periodic_metadata_interval_s` | `10.0` |
| `primary_feedback_max_rounds` | `64` |
| `primary_feedback_max_seconds` | `8.0` |
| `recursive` | `false` |
| `repair_duplicate_suppression_s` | `0.2` |
| `repair_queue_max_pending_requests` | `1024` |
| `repair_worker_max_chunks_per_burst` | `256` |
| `repair_worker_poll_interval_s` | `0.01` |
| `revisit_incomplete_passes` | `2` |
| `revisit_max_rounds_per_pass` | `8` |
| `skip_unchanged` | `false` |
| `state_file` | `".ssync-open-loop-state.json"` |
| `verbose` | `0` |

## [server]

| Option | Default |
|---|---|
| `adaptive_leading_hole_boost` | `true` |
| `beacon_interval_s` | `1.0` |
| `bind_host` | `"127.0.0.1"` |
| `bind_port` | `9000` |
| `feedback` | `true` |
| `forward_stream_quiet_s` | `0.5` |
| `incomplete_retention_s` | `86400.0` |
| `journal_flush_interval_s` | `0.5` |
| `keep_part_files_on_complete` | `false` |
| `leading_hole_boost_multiplier` | `4` |
| `leading_hole_max_repair_chunks_per_request` | `2048` |
| `leading_hole_min_span_chunks` | `2048` |
| `leading_hole_start_threshold_chunks` | `512` |
| `log_level` | `"WARNING"` |
| `max_active_allocation_bytes` | `34359738368` |
| `max_active_transfers` | `64` |
| `max_file_size_bytes` | `8589934592` |
| `max_repair_chunks_per_request` | `256` |
| `monitor_ipc_socket` | `null` |
| `periodic_repair_min_seen_chunks` | `32` |
| `periodic_repair_request_s` | `0.5` |
| `pre_metadata_max_pending_bytes` | `8388608` |
| `pre_metadata_max_pending_bytes_per_transfer` | `524288` |
| `pre_metadata_max_pending_transfers` | `128` |
| `pre_metadata_ttl_s` | `30.0` |
| `repair_request_cooldown_s` | `0.2` |
| `repair_request_inflight_timeout_s` | `1.5` |
| `root_dir` | `"received"` |
| `socket_rcvbuf_bytes` | `8388608` |
| `status_repeat` | `3` |
| `transfer_inactivity_timeout_s` | `10.0` |

## [node]

Settings for `ssync node run`; client commands use `bind_port` (or
`control_socket`) to find the node.

| Option | Default |
|---|---|
| `peer` | required, `"HOST:PORT"` |
| `bind_host` | `"0.0.0.0"` |
| `bind_port` | `9000` |
| `incoming` | none: the node accepts no files |
| `export` | none: LIST and GET are refused |
| `outbox` | none: no standing job |
| `outbox_prefix` | `""` |
| `open_loop_passes` | `10` (0: until confirmed) |
| `max_repair_rounds` | `0` (no limit: repair while the peer asks) |
| `pass_interval_s` | `30.0` |
| `max_data_rate_bps` | `0` |
| `chunk_size` | `1200` |
| `checksum_type` | `"sha256"` |
| `hash_first` | `false` |
| `auto_list` | `true` |
| `control_socket` | `$XDG_RUNTIME_DIR/ssync/node-PORT.sock` |

## [monitor]

| Option | Default |
|---|---|
| `log_level` | `"WARNING"` |
| `monitor_ipc_socket` | `null` |
| `output_dir` | `"received"` |
| `refresh_interval_s` | `0.5` |
| `node_port` | `null` |
| `control_socket` | `null` |

Receiver file, active-transfer, allocation, and retention limits must be positive. Sender chunk size is 1–65475 bytes, but must also fit the actual path MTU. Feedback waits and metadata repeats must be positive. A DATA rate cap of zero means unpaced; choose explicit pacing for the link.
