# ssync public-announcement readiness review

**Reviewed:** September 28, 2026 (America/Denver)  
**Revision:** `e6af6e7f0d3f485a847292fa2f84d265945c3274`, local `master` and live GitHub `master`  
**Recommendation:** Hold a broad “ready to use” announcement until the safety, integrity, and reporting blockers below are fixed. A subsequent announcement should position ssync as an experimental transport for controlled networks, with explicit limitations and reproducible demonstrations.

This is a review and action report, not an implementation. No existing tracked project files were edited. The review report and evidence archive are new deliverables; existing untracked Aider files were left alone. Earlier review notes were used as leads, and findings below were checked against current code or reproduced anew.

## Executive assessment

The project has a useful, coherent core: a dependency-free transport runtime, optional Rich monitoring, compact binary framing, open-loop and feedback-assisted operation, receiver journals, and a substantial test suite. A freshly built and installed wheel successfully delivered a file with every fifth forward DATA chunk intentionally dropped; 24 chunks were repaired and the final SHA-256 matched.

The main obstacle is trustworthy behavior around the edges of that core. Incoming file names can reach local control mechanisms, filesystem containment is incomplete, completion can be reported without verified bytes, and recovery state can disappear before publication finishes. These are important even for a prototype because users will try the quick start with real files.

Public presentation also needs attention. The repository is already public, has no description, homepage, topics, or GitHub releases, and its latest default-branch CI run is red. The README accurately calls the project a prototype, but some stronger claims and protocol details do not match the implementation.

**Priority meanings:** P0 = resolve before actively encouraging public use; P1 = first announced release gate or explicit scope reduction; P2 = valuable follow-up. These are release priorities, not CVSS ratings. Effort labels are relative: small = localized change, medium = coordinated change with regression tests, large = state-machine or lifecycle work.

## Verification performed

| Check | Current result | Interpretation |
|---|---|---|
| Full pytest suite, first run | 158 passed, 1 failed in 70.54 s | No green baseline |
| Full suite with explicit localhost permission | 157 passed, 2 failed in 78.35 s | Additional timing-sensitive open-loop failure |
| Isolated finding reproductions | 16 passed | These tests assert **undesirable behavior**; passing confirms defects, not correctness |
| Ruff | 14 errors | Current CI lint gate fails |
| Mypy | 2 errors | Receiver socket argument and argparse action override |
| Offline wheel and sdist build | Succeeded using cached build dependencies | Initial restricted-cache failure was environmental, not a project defect |
| Fresh offline `space` wheel install | Succeeded; only pip and ssync installed | No Rich or other third-party runtime packages required |
| Installed `ssync` / `ssyncd` help | Both succeeded | Entry points work outside the checkout |
| Installed CLI feedback/loss transfer | Exit 0, 123 chunks, 24 repaired, matching SHA-256 | Positive functional smoke test, not a throughput benchmark |
| Installed daemon, port already occupied | Process remained alive, printed listening banner, exited 0 after SIGTERM | Startup failure is not propagated |
| Extracted sdist build-target tests | 4 failed | `Makefile` missing from source archive |
| Shell scripts | All passed `bash -n` | Syntax only; privileged networking scripts were not executed |
| Live GitHub checks | Latest master CI failed at Ruff; Mypy and Pytest skipped | Profile installation jobs passed on that run |

The two full-suite failures were `test_receiver_hides_fully_received_no_feedback_transfer_from_active_journal` and, in the second run, `test_open_loop_tail_redundancy_recovers_dropped_last_chunk`. Both failed on `result.completed is True` after feedback idle timeout. Both failed again in the focused rerun (2 failed in 9.19 s); see the evidence archive.

Live evidence: [repository](https://github.com/dcajacob/ssync), [CI run for the reviewed commit](https://github.com/dcajacob/ssync/actions/runs/33339925117). GitHub metadata and default-branch SHA were queried directly during this review. Remote release listing was empty; no local tags were present.

## P0: protect files and make completion truthful

### A01. Separate receiver control files from received payloads — medium

**Evidence:** [receiver.py:314](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/receiver.py#L314), [receiver.py:1353](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/receiver.py#L1353), [output_dir.py:23](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/output_dir.py#L23). Delivering a normal transfer named `.ssync-clear-request.json` creates the marker consumed by the maintenance loop. Its contents are not checked. The isolated reproduction delivered `{}` and then verified that an unrelated received file was deleted.

**Impact:** Any peer able to deliver a file to the receiver can trigger clearing of the entire configured output directory. Other internal names, including the journal and staging paths, share the same payload namespace.

**Action:** Put administrative control and recovery state outside the payload namespace; reject reserved names and prefixes at every path entry point. Make clearing an explicitly local administrative operation coordinated with active writers and finalization. A denylist alone is a weaker long-term boundary.

**Acceptance:** Transferring every reserved control/state filename is rejected without deleting or modifying unrelated files. Clearing during active transfer and finalization has a deterministic, tested outcome.

### A02. Enforce containment through filesystem operations — medium/large

**Evidence:** `_safe_destination_path`, [receiver.py:590](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/receiver.py#L590), only rejects absolute paths and `..`. The reproduction created an existing parent symlink under the receiver root, delivered `link/escaped.bin`, and verified publication outside the root. The same path helper also serves file-info queries.

**Action:** Define a symlink policy and enforce it during opening, staging, queries, and final publication, using directory-relative/no-follow operations where supported. A one-time resolved-path check is insufficient against replacement between check and use. Run the service with access limited to its intended data area.

**Acceptance:** Existing and concurrently replaced parent symlinks cannot redirect reads, hashing, or writes outside the root. Include a pre-existing staging-file symlink and a final-path collision in regression coverage.

### A03. Require content verification before `COMPLETE` — medium

**Evidence:** `_is_matching_completed_file`, [receiver.py:547–585](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/receiver.py#L547-L585), accepts equal size plus source mtime without comparing the file hash. The reproduction used different bytes of equal length and matching mtime; the function returned true. This feeds the `STATUS(COMPLETE)` short circuit. The README says this shortcut is “hash-matching.”

**Action:** Keep metadata-based “probably unchanged” decisions distinct from integrity-verified completion. Hash the existing file or use a cache whose invalidation has a clearly defined trust boundary. Do not promote metadata equality into proof of delivery.

**Acceptance:** Wrong same-size/same-mtime bytes never cause verified completion. Correct existing files still avoid retransmission after actual verification. Tests cover external file modification and cache invalidation.

### A04. Persist finalization until verified publication is recoverable — large

**Evidence:** `_queue_finalization`, [receiver.py:1007–1023](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/receiver.py#L1007-L1023), sets `finalized=True` and flushes the journal before queued hash/publication work; `_save_journal_locked`, [receiver.py:1396](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/receiver.py#L1396), excludes finalized transfers. With a deliberately pending worker, the reproduction left a complete `.part` file and no journal entry; a new receiver restored no transfer.

**Action:** Model a durable `FINALIZING` state. Retain recovery information until hashing and atomic publication succeed. Define shutdown behavior for queued work and exception behavior for hashing, rename, and timestamps. Specify whether the guarantee covers process crashes or also power loss; if the latter, implement and test data/journal/directory durability ordering.

**Acceptance:** Restart at each point between last chunk, hash, rename, timestamp, and journal update recovers to a valid final file or resumable transfer. Disk and rename failures preserve recoverable state and do not permanently kill the worker.

## P1: release correctness and operational readiness

### A05. Make success, failure, and unconfirmed transmission distinct — medium

**Evidence:** [sender.py:475–487](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/sender.py#L475-L487) returns `completed=True` for empty files even in forced feedback mode without waiting for a response. The reproduction used a silent local UDP sink. [cli.py:1942–1949](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/cli.py#L1942-L1949) counts a permission failure as skipped; the reproduction obtained exit 0 and JSON `success=true` with zero files sent. The open-loop path at [sender.py:731](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/sender.py#L731) also reports completion based on local transmission/drop bookkeeping rather than receiver confirmation.

**Action:** Define result states such as sent-unconfirmed, verified-complete, incomplete, failed, and cancelled. Require terminal receiver confirmation for feedback-mode empty files. Treat unreadable source files and traversal failures as failures in the batch summary and exit status. Cover interruption between files as well as during a file.

**Acceptance:** Empty files with no receiver time out as unconfirmed/incomplete; permission-denied batches return nonzero and identify affected files; open-loop JSON cannot be mistaken for verified delivery. Document the exit-code and JSON contract.

### A06. Fix automatic feedback discovery and early terminal handling — medium

**Evidence:** `_probe_uplink_packets`, [sender.py:265–287](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/sender.py#L265-L287), sets `saw_uplink` before parsing; any received datagram can promote the sender. A receiver sends beacons even when repair feedback is disabled. The failing E2E tests demonstrate the resulting completion problem. Separately, the parallel receive pump observes `COMPLETE`, but the forward loop does not inspect that terminal state until it stops its workers. A local peer that immediately sent COMPLETE still received at least all 128 forward chunks in the reproduction.

**Action:** Separate liveness from feedback capability. Validate endpoint, transfer identity, and the signal used to enable repair; do not consume relevant STATUS information solely as a probe. Share terminal state with forward sending, repair, and tail paths so they all stop promptly. Review `HASH_MISMATCH` and cancellation through the same mechanism.

**Acceptance:** Beacons, garbage, stale IDs, and unrelated datagrams never enable repair by themselves. A feedback-disabled receiver does not make the default sender fail. COMPLETE/HASH_MISMATCH stops new DATA promptly in every sending mode.

### A07. Validate DATA shape before writing; define duplicates — medium

**Evidence:** `_accept_data`, [receiver.py:617–675](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/receiver.py#L617-L675), checks total-file bounds but not expected per-chunk length, and writes before checking whether the chunk was already received. Reproductions confirmed a one-byte short chunk counts as received, an oversized chunk crosses into the next chunk, and conflicting duplicate bytes overwrite accepted bytes.

**Impact:** A final SHA-256 often detects the eventual damage, but correct coverage tracking and repair are already compromised; final hash failure is not equivalent to safe input handling.

**Action:** Require exact chunk length, including the final partial chunk, before writes. Ignore identical duplicates and reject or explicitly resolve conflicting duplicates without damaging accepted coverage. Apply the same validation to buffered pre-metadata DATA.

**Acceptance:** Short, zero-length, oversized, overlapping, duplicate, and out-of-range DATA cannot corrupt accepted state. A good transfer still completes after malformed packets are discarded.

### A08. Contain malformed frames and enforce resource bounds — medium/large

**Evidence:** Sender `decode_status` calls at [sender.py:331](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/sender.py#L331), `844`, and `1188` are outside the surrounding frame-decode error handler; a malformed STATUS escaped the drain path in a reproduction. A validly encoded file-info query with a 256-byte token caused `encode_status` to raise through the receiver packet handler. Repair ranges are expanded into a list before file bounds checking at [sender.py:1126](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/sender.py#L1126); a two-chunk transfer expanded 100,000 requested indexes. The post-forward feedback path passes ranges directly to this function.

Static inspection additionally found that valid METADATA creates staging/mapped-file state without overall active-transfer or aggregate staging limits. The pre-metadata limits do not bound these admitted transfers, and stale incomplete transfers are retained indefinitely. These resource concerns were not tested by exhausting memory or disk.

**Action:** Catch expected decoding/validation failures at packet boundaries, validate request/response field sizes consistently, clamp ranges before lazy bounded iteration, and add admission/retention limits for active transfers and staging bytes. Reject impossible file/chunk dimensions before filesystem work. Record rejected-packet and quota counters without flooding logs.

**Acceptance:** A malformed frame does not kill a receive worker or the service. Huge repair endpoints consume bounded work. Invalid or over-limit manifests do not allocate large resources. Valid traffic continues after each rejection.

### A09. Make daemon health match actual readiness — medium

**Evidence:** [receiver.py:126–186](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/receiver.py#L126-L186) starts the receive thread before socket binding finishes; `run()` binds at line 227. [cli.py:1030–1044](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/cli.py#L1030-L1044) prints its banner and waits for a signal without checking receive-thread health. The installed CLI remained alive and printed “listening” when its port was occupied. An injected filesystem error also escaped the metadata handler; finalization has no outer worker exception boundary.

**Action:** Bind and initialize synchronously, or wait for an explicit readiness/error handshake. Fail startup with a nonzero exit. Supervise essential workers and propagate fatal failures to the service process; contain recoverable per-transfer I/O errors. Add a single-writer guard for a receiver root.

**Acceptance:** Port conflict, permission denial, unwritable journal, and failed publication produce accurate status and bounded shutdown. The process must not advertise health after its data receiver has died.

### A10. Replay pre-metadata data when resuming under a new ID — small/medium

**Evidence:** The signature-resume branch of `_prepare_transfer`, [receiver.py:361–387](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/receiver.py#L361-L387), returns before `_pop_pre_metadata_buffer_locked`. The reproduction accepted the first chunk under an old ID, buffered the missing chunk under a new ID, then supplied matching metadata; the chunk stayed buffered and coverage remained incomplete.

**Action:** Route both new-transfer and signature-resume paths through the same buffered replay/finalization step, preserving collision and validation rules.

**Acceptance:** Changing transfer IDs with reordered DATA/METADATA resumes without unnecessary retransmission and without stranded buffers.

### A11. Choose predictable first-run defaults and a deployment boundary — medium

**Evidence:** Library chunk size is 4096 ([types.py:15](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/types.py#L15)); the automatically loaded checkout `.ssync.toml` sets 8900 with no pacing. The two environments therefore behave differently by working directory. Both payload sizes exceed a 1500-byte IP packet budget once UDP and SSYNC headers are included. `ssyncd` defaults to `0.0.0.0` ([cli.py:512](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/cli.py#L512)), while authentication, encryption, and congestion control are absent by design.

**Action:** Rename the checked-in tuning file to an opt-in example and publish effective defaults. Use a conservative documented packet size for the quick start, explicit pacing, and explicit feedback mode in examples. A 1200-byte DATA payload worked in this review’s smoke test, but is not proof of suitability for every tunnel/path. Prefer a loopback first-run daemon or require explicit selection of a nonlocal bind address. Document authenticated network encapsulation/source filtering for deployed use, receiver directory permissions, overwrite behavior, and storage quotas.

**Acceptance:** Following the example from a checkout and an installed wheel produces the same documented behavior. Nonlocal exposure is deliberate. Tests exercise the documented target MTU and pacing; no public-Internet or flight-readiness claim is implied.

### A12. Restore green, meaningful CI and complete source packaging — small/medium

**Evidence:** Current Ruff and Mypy failures are in the archived logs. Live master CI stopped at Ruff. The sdist contains `tests/test_makefile.py` but omits `Makefile`, so all four extracted-source build-target tests fail. License metadata emits setuptools deprecation warnings, although the wheel includes the MIT license and installs correctly.

**Action:** Fix all current gates; ensure test failures reflect corrected product behavior rather than weakening assertions. Some existing tests explicitly expect empty-file immediate success or finalizing transfers to disappear from the journal, so their contracts need review alongside fixes. Include the documented build files in the sdist and test the extracted archive. Use locked development dependencies in CI; add installed-CLI behavior tests and a declared Python/platform matrix. Modernize licensing metadata with a compatible build-backend requirement.

**Acceptance:** The announced commit passes lint, types, source tests, extracted-sdist tests, and fresh minimal/ground installations. A clean machine can follow the documented build path. The CI badge, if added, links to a genuinely passing default-branch run.

### A13. Fix the impairment harness before citing its results — small/medium

**Evidence:** [scripts/apply_tc_profile.sh:161–162](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/scripts/apply_tc_profile.sh#L161-L162) applies defaults before parsing `--profile`. With no PROFILE environment override, `--profile leo_stressed` printed the stressed name but used nominal 50mbit/0.2% downlink settings in a harmless stubbed-command reproduction. Environment-selected profiles can work; the defect specifically affects command-line selection and scripts that depend on it, including escalation stages.

The capture scripts filter on UDP port 9000, while the receiver send worker uses a separate unbound socket and the sender advertises a separate reply port. Therefore those filters can omit return traffic. `run_emulated_scenario.sh` records outputs but does not verify final file hashes. Setup/teardown also delete fixed namespace names; run them only in a disposable lab until ownership checks exist.

**Action:** Resolve profile selection before defaults and then apply explicit overrides. Assert the actual qdisc configuration. Capture both endpoints/flows, require final hash verification, and retain logs and measured conditions. Make Python/Rust paths configurable ([scripts/test_python_rust_interop.py:30–33](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/scripts/test_python_rust_interop.py#L30-L33)) and validate the split reply-port flow through its proxy before claiming interoperability under loss.

**Acceptance:** Tests check effective values for every profile, override, and escalation stage. A demo fails on wrong bytes or false completion. Published results include revision, payload size, MTU, pacing, loss/delay conditions, repeats, elapsed time, repair overhead, CPU/memory, and receiver hash.

## P1: make the public promise understandable

### A14. Refresh the README around a reproducible five-minute trial — small

Keep the prototype label and dependency-light design. Put audience, intended network, and limitations near the top, followed by a copy/paste trial that creates its own input file, installs a pinned release, starts the receiver, sends with explicit settings, verifies the result, and stops the receiver. The current quick start assumes `example.bin` already exists and starts with feedback-disabled receive plus automatic send discovery.

Explain that `host:path` is UDP syntax, not SSH: `_parse_destination` discards `user@`, so this neither authenticates as that user nor opens a secure session. “Rsync-like” should describe syntax only; list unsupported deletion, permissions/ownership preservation, symlink semantics, empty-directory behavior, and delta/block comparison rather than implying full rsync compatibility. Add a configuration reference instead of directing readers to the Python allowlist. Include exact overwrite/resume and open-loop outcome semantics, troubleshooting, `--version`, and an effective-configuration diagnostic.

### A15. Reconcile the protocol draft with the wire and public status — medium

The current draft omits the 32-bit peer-age field in modern BEACONs ([frames.py:31](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/frames.py#L31)), omits REPLY_PORT and file-info TLVs from its registry, and leaves file-info response serialization underspecified. It says unknown-transfer DATA must be discarded in section 7.3 but permits buffering in section 10. The architecture roadmap still describes compatibility aliases/control frames that are not all present in the current enum.

Publish a versioned implementation specification with byte-accurate layouts and independent golden vectors, including malformed cases. Distinguish implemented behavior from proposed behavior. Either substantiate the draft’s “submitted” IETF boilerplate with a real submission reference or label it an internal IETF-style design draft; the repository alone does not establish submission. Replace the placeholder author and revisit the September 2026 expiry. This review did not verify external standards submission.

### A16. Prepare a small, credible release and contributor surface — small/medium

Before announcing, add a concise GitHub description and relevant topics, a tagged release with tested wheel/sdist assets and checksums, release notes with known limitations, and a clear support/issue route. Decide whether installation will be from a release asset, a pinned Git revision, or a package index. Do not imply an official package-index channel until ownership and publication are verified; package-index ownership was outside this review.

Add `CONTRIBUTING.md`, a private vulnerability-reporting route in `SECURITY.md`, and lightweight bug/feature templates. Add repository/documentation/issues URLs to package metadata and an explicit supported OS/Python policy. Linux/Python 3.13.7 was tested here; other versions/platforms were not. The MIT license is already present—no license replacement is needed.

Build release artifacts from tracked source rather than the entire working directory. Aider histories/caches are currently untracked and not ignored; keep them out of public source bundles. The tracked interop harness and Makefile contain machine-specific paths/host defaults. The limited tracked-file hygiene inspection is not a comprehensive credential or history audit.

**Suggested announcement claim after the gates pass:** “Space Sync is an experimental Python UDP file-transfer tool for controlled asymmetric and intermittent links, with open-loop sending, feedback-assisted repair, and optional local monitoring. We are seeking testers and protocol feedback.” Support it with a small verified demonstration. Do not claim production reliability, flight qualification, universal rsync compatibility, or superior link performance without corresponding evidence.

## P2: work that can remain on the roadmap

- **Refactor after correctness:** `cli.py` (~2,149 lines), `receiver.py` (~1,681), and `sender.py` (~1,240) combine argument handling, state transitions, I/O, workers, and reporting. Extract stable result/state contracts and testable components incrementally; a wholesale rewrite is unnecessary before an experimental announcement.
- **Long-running operation:** soak-test many small files, journal growth, completed-history retention, disconnect/reconnect, same-path concurrent transfers, slow disks, and cancellation. Measure resource ceilings before claiming unattended service readiness.
- **Monitor lifecycle:** `_open_monitor_ipc_socket` unconditionally unlinks an existing configured path ([monitor.py:784–800](https://github.com/dcajacob/ssync/blob/e6af6e7f0d3f485a847292fa2f84d265945c3274/src/ssync/space_sync/monitor.py#L784-L800)); guard file type and active ownership. Coordinate the monitor’s direct clearing with the receiver instead of two independent deletion paths. Existing monitor tests cover useful rendering and IPC behaviors, but no interactive terminal session was exercised here.
- **Protocol evolution:** FEC, built-in authentication, congestion control, contact scheduling, and durable sender ledgers can remain deferred for a narrowly scoped controlled-network prototype. They become requirements if the announced deployment promise expands.
- **Performance and comparisons:** fix the harness, establish a baseline under stated link conditions, then compare with alternatives on the same workload. Loopback success or one “stable” trial is not a space-link performance claim.

## Recommended execution sequence and release gate

| Step | Work | Exit evidence |
|---|---|---|
| 1. Freeze candidate scope | Choose experimental positioning and a release branch based on current master | Explicit capability/support list and immutable candidate SHA |
| 2. Protect data | A01–A04 | Safety/integrity tests assert correct behavior; finalization crash tests pass |
| 3. Correct runtime outcomes | A05–A10 | Reliable completion, malformed-input resilience, healthy daemon startup, resume tests |
| 4. Make first use reliable | A11–A13 | Consistent defaults, green CI, source/wheel installation, verified impairment demo |
| 5. Publish the contract | A14–A16 | Reviewed README/spec, tagged artifacts, release notes, support/security routes |
| 6. Announce exact tested release | Re-run the gates against the final candidate, then publish | Links and claims refer to that candidate; no known data-safety blocker remains |

Existing local branches `ssync-hardening-plan` (`e6c1bd4`) and `jane/auto-feedback-status-only` (`1cf587c`) may contain useful work. They are not validated fixes in this review. Their trees predate or omit some current installation-profile work; reuse selected changes against current master and retain current packaging/license features. Do not replace the release tree wholesale based on branch names.

A complete first release does not require every P2 idea. It does require safe file handling, truthful outcomes, recoverable finalization, an accurate operating boundary, a green baseline, and a demo new users can reproduce.

## Evidence and limits

The accompanying `announcement-review-evidence-2026-09-28.zip` contains the isolated reproduction source, logs, installed runtime checks, archive contents, and reproduction instructions. All destructive checks used disposable temporary directories; no remote receiver was targeted. No fixes, commits, pushes, releases, issue submissions, or external notifications were made.

Reviewed areas include framing/metadata/ranges, sender/receiver state transitions and workers, journal and output management, CLI/config/results, monitoring, tests, packaging, CI, scripts, design/specification, and public repository metadata. Validation ran on the local Linux/Python 3.13.7 environment. It did not include privileged netem execution, actual satellite/radio hardware, real power-loss injection, long-duration soak tests, cross-platform validation, a full independent Rust compatibility campaign, or a comprehensive security audit. Static concerns and untested release gates are explicitly separated from reproduced defects above.
