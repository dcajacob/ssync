# Changelog

## Unreleased — announcement-readiness candidate

- Isolate receiver control/recovery state in `.ssync-state/`; reject reserved
  payload names and use directory-relative no-follow filesystem operations.
- Verify existing-file hashes, preserve pending finalization through process
  interruption, validate DATA lengths, and prevent duplicate overwrites.
- Bound receiver admission/retention, reject same-path concurrent transfers,
  enforce a single writer per root, and surface startup/worker failures.
- Replay buffered data across resumed transfer IDs; contain malformed control
  frames and iterate bounded repair ranges.
- Distinguish verified completion from unconfirmed open-loop transmission; wait
  for empty-file feedback, stop on early terminal status, and fail unreadable
  batches rather than silently reporting success.
- Require relevant STATUS for automatic repair discovery; beacons are liveness only.
- Use consistent 1200-byte payload defaults and loopback daemon binding; make
  checkout tuning opt-in through `ssync.example.toml`.
- Repair profile selection, return-traffic capture, emulation hash validation,
  lab ownership checks, and configurable Python/Rust test paths.
- Include documented build files in source archives, modernize MIT metadata,
  and expand source/installed-package checks.

### Compatibility notes

`completed` now means receiver-confirmed completion. Open-loop success uses
`outcome=sent_unconfirmed` and `completed=false`, while retaining exit 0 for a
successful local transmission. Automation must inspect `outcome`/entry `status`.
The daemon binds loopback unless explicitly configured otherwise. Active state
moves to `.ssync-state/`; legacy validated journals are imported. Receiver-side
clearing is local and coordinated; the old received-file clear marker is ignored.

### Remaining deployment limits

Linux only; no built-in authentication, encryption, congestion control, FEC, or
flight qualification. Process-restart recovery is tested; power-loss durability
and real-link performance are not claimed. Review the release checklist before
announcing or publishing artifacts.
