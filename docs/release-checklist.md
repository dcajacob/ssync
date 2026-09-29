# Announcement checklist

Implementation work is on `codex/announcement-readiness`. The historical
[readiness report](announcement-readiness-2026-09-28.md) remains an immutable review
of `e6af6e7`, not the current status of fixes.

## Candidate gates

- [x] Review the final diff; identify this candidate with `git rev-parse HEAD` on the implementation branch.
- [x] Lint, types, full tests, independent protocol vectors, and safety/recovery tests pass (206 tests on Python 3.13 and 3.14).
- [ ] CI passes on Linux/Python 3.13 and 3.14 for the exact candidate.
- [x] Build the wheel through an sdist; run extracted-source tests and isolated space/ground installs.
- [x] Run `scripts/smoke_installed.py` with both installed profiles.
- [x] Verify the README paced loss-repair settings from a temporary directory using a fresh installed wheel; hashes and startup-failure exit codes pass.
- [x] Explicitly record that real netem/Rust interop runs are unperformed; no corresponding performance/interoperability claims.

## Publication steps (separate from implementation)

- [ ] Select/tag the release version; align package version and release notes.
- [ ] Build release artifacts from the exact tracked candidate; exclude local history/review evidence.
- [ ] Attach wheel, sdist, SHA-256 checksums, and known limitations to a GitHub release.
- [ ] Set repository description: “Experimental UDP file transfer for asymmetric and intermittent links.”
- [ ] Set suitable topics: `udp`, `file-transfer`, `satellite-communications`, `python`.
- [ ] Enable and verify a private vulnerability-reporting route; update SECURITY.md if needed.
- [ ] Verify all install/release links. Do not claim a package-index channel until ownership is checked.
- [ ] Announce the exact tested release as experimental; link the demo, limitations, and issue route.

P2 roadmap work (large refactors, flight/soak validation, FEC, congestion control,
built-in authentication) is intentionally not a claim of this candidate.
