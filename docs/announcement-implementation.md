# Announcement-readiness implementation

Branch: `codex/announcement-readiness`, based on `e6af6e7`.

This is the implementation companion to the preserved
[original review](announcement-readiness-2026-09-28.md). The candidate is intended
for an experimental public announcement. Publishing and target-network
qualification remain separate release gates.

| Review action | Implemented change | Verification |
|---|---|---|
| A01: control namespace | Private `.ssync-state` directory; reserved payload components rejected; local clear requests coordinated by the receiver | Reserved-name and queued-clear regression tests |
| A02: filesystem containment | Directory-relative no-follow open, query, staging, and publication operations | Existing and replaced parent symlinks, staging symlink tests |
| A03: content verification | Existing-file SHA-256 validation and identity/change-sensitive cache | Same-size/mtime wrong-content and cache invalidation tests |
| A04: finalization recovery | Pending publication stays journaled; staging survives until journal commit; retry on I/O failure; validated legacy migration | Interrupted finalization, hash/rename/journal failure, disabled-inactivity recovery, legacy migration tests |
| A05: truthful outcomes | Explicit verified/unconfirmed/incomplete/hash/failure/cancelled outcomes; empty files require feedback; unreadable batches fail; cancellation returns 130 | Sender/CLI tests, permission failure and between-file cancellation tests |
| A06: feedback handling | Matching transfer STATUS required for automatic feedback; probe packets retained; early terminal status halts forward work; repair workers stopped before closing their source | Beacon rejection, early COMPLETE/HASH, malformed STATUS, interruptible repair-rate tests |
| A07: DATA validation | Exact chunk lengths and source matching; first accepted duplicate wins | Empty/short/oversized/out-of-range and conflicting duplicate tests |
| A08: bounded input | Safe control decoding; lazy clipped repair ranges and burst limits; active/file/staging quotas; pending DATA limits; incomplete retention | Malformed query/STATUS, huge ranges, empty-source repair budget, quota/retention tests |
| A09: actual readiness | Bind before reporting startup; exclusive root lock; essential-worker failure propagation | Busy-port and duplicate-root tests; installed CLI startup-failure checks |
| A10: resumed-ID buffer | Replay pending DATA when matching a previous transfer signature | New-ID resume regression |
| A11: predictable defaults | 1200-byte payload and loopback daemon defaults; opt-in example config; type-checked config and effective-config command; documented deployment boundary | Parser/config tests and generated configuration reference |
| A12: build/CI contract | Clean lint/types; Python 3.13/3.14 CI; locked development environment; complete sdist; installed CLI smoke gate; modern license metadata | Full suites, extracted-sdist suite, wheel profile checks |
| A13: trustworthy harness | Profile-before-default parsing, explicit overrides, endpoint capture, hash verification, namespace ownership guards, configurable interop paths and split-port proxy | Profile/override tests and shell syntax checks; real netem and Rust execution remain unrun |
| A14: first-use documentation | Reproducible paced loss-repair trial, profile installs, outcome semantics, compatibility and scope limits | Installed CLI loss-repair/hash trial and command review |
| A15: wire contract | Draft rewritten around actual v1 byte layout and implementation status | Independent literal-byte vectors for metadata, DATA, STATUS and BEACON |
| A16: release surface | Changelog, contribution/security guidance, issue templates, package links/platform policy, ignored local histories, explicit deployment target | Candidate source/artifact inspection; external settings and release remain pending |

## Compatibility changes

- `completed` now means receiver-confirmed completion. An open-loop local success
  reports `sent_unconfirmed` with `completed=false` and exit 0.
- Default DATA payload size is 1200 bytes. `ssyncd` binds loopback unless configured.
- `.ssync.toml` is replaced by an opt-in `ssync.example.toml`. Existing local
  overrides still apply; inspect them with `ssync config COMMAND`.
- Receiver state moves into `.ssync-state`. Stop the old receiver and back up its
  root before upgrading. Validated legacy journals are imported; old artifacts
  remain available for rollback.
- Receiver roots require a single writer and trusted local directory ownership.
  Reserved internal filenames cannot be received as payloads.

## Validation results

- Python 3.13.7: **206 passed** from the extracted final sdist (61.97 seconds).
- Python 3.14.4: **206 passed** from the source checkout (62.45 seconds).
- Ruff passes; Mypy passes for all 24 checked source/test files.
- Wheel built through the sdist; isolated space and ground installs pass the
  installed CLI loss-repair, content-hash, and busy-port failure checks.
- The space profile has no Rich dependency; the ground monitor imports successfully.
- The README rate-limited loss-repair settings pass against the installed CLI.
- Modified shell scripts pass syntax checks; effective profile/override tests pass.
- Remote GitHub CI has not run on this local branch.

## Limits and remaining release work

The local suite and package checks do not establish satellite-link performance,
power-loss durability, independent-implementation interoperability, or protection
against authenticated-peer impersonation: the protocol has no authentication.
Root-level netem experiments and the Rust harness have not been run for this
candidate. No new performance or interoperability claim should accompany it.

The historical report's P2 architecture, observability, FEC, authentication,
congestion-control, and target-system soak work remains on the roadmap.
The [release checklist](release-checklist.md) distinguishes completed local checks
from remote CI, security-reporting settings, tagging, and artifact publication.
