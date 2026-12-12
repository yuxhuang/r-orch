# Tiered verification checks — plan

## PR414 current-merge resolver — 2026-11-27 (draft; #405)

Records what draft PR 414 (head `ca534eda0a4d2f40b664c589f1bf3f1947798ff8`,
base `22e1ff29b9281c16bb0c5fc22326372a8a827d78`, one commit, five files) built,
against the [PR414 amendment in the spec](../specs/2026-11-14-tiered-checks.md).
The tiers, the folded suite and the required check names are untouched.

| Step | Change | Check |
|---|---|---|
| 1 | `scripts/ci/pr_merge_preflight.sh` becomes a resolver under one `timeout --signal=KILL` re-exec of at most 120 seconds. It validates live identity through the API, reads the target tip, head ref and advertised merge ref, uses the event merge when it already has the ordered pair, and otherwise fetches the advertised merge by SHA at depth 2 and polls within the deadline. Spec P1–P8. | `python3 -I scripts/ci/test_pr_merge_preflight.py`: 38 passed on the reviewed head (real Git remotes and shallow clones: delayed publication, base/head/target motion, hung fetch and `ls-remote`, failed lookups, parent mismatch, missing outputs, push and schedule) |
| 2 | `.github/workflows/ci.yml`: `preflight` gets `pull-requests: read` beside `contents: read`, a five-minute ceiling and a second output `base`; `PR_HEAD_SHA` and the token enter its step environment. `changes`, `check` and `test` require both outputs and check out the same merge SHA. `PR_BASE` becomes the verified first parent. Spec P9, C1–C4. | `cargo test --locked -p xtask --test ci_workflow`: 11 passed, including the fail-closed classification truth table that runs the real `check` admission step |
| 3 | `docs/RUNBOOK.md`: the `preflight` troubleshooting row, the paragraph on the preflight and the recovery and current-parent/tree procedure. Spec Q1. | Read against the script: every first error line in the recovery table is a string the script prints |

### Recovery contract (as written in the RUNBOOK)

| Situation | Recovery |
|---|---|
| Lookup failure (API, `ls-remote` or fetch failed; malformed or duplicate ref) | Re-run all jobs of the same run |
| Delayed publication (deadline expired while the merge was stale or unpublished) | Wait, re-run all jobs; if it expires again after several minutes, obtain a fresh event |
| Changed head, target, repository, number or state (`fresh event required`) | A rerun cannot succeed. Push a commit (changed head: delta review and fresh CI) or close and reopen the PR (same head). Retargeting alone starts no run |

Re-run **all** jobs, because GitHub keeps the outputs of jobs that are not re-run
from the earlier attempt: re-running only a failed `test` would reuse the earlier
preflight's merge and base.

### Qualification of a landing (verification, not a CI step)

1. Read the run's `verified merge=… tree=… base=… head=…` line, or `git show`
   the tested merge fetched by SHA.
2. First parent equals the current `origin/main`; second parent equals the
   reviewed head; tree equals `git merge-tree --write-tree origin/main <head>`.
3. `mergeStateStatus` is `CLEAN`; `closingIssuesReferences` equals the issues the
   description closes (PR 414: `#405` only).
4. Only `main` moved: keep the head review and rerun CI on the new merge. A
   changed head: delta review and fresh CI.

In the 2026-11-27 PR 414 review, `main` was `7a2fb42e955f2d07dbd06fa5c344c0f022fde005`
and `git merge-tree --write-tree` gave tree `3d749e820bd75002d5a87602a13ee046a2dad298`.
Run 45949276424 took the fast path and tested merge
`b9a9d2f88f69ecd534757390bdc04babd1aab0a6` on the older parent `22e1ff29`, tree
`8aaae2c0a88a93fcfe9b9940991704128b3013c6`. Qualification against the newer
`main` required a fresh run.

**2026-12-12 follow-up.** For #415, P5 increases the pause between polling
iterations from 1 second to a maximum of 5 seconds within the 120-second
deadline. Decision A retains P8 for release 1.1. The first failed API lookup,
ref lookup or fetch immediately refuses preflight, including during polling.
The lookup-failure recovery above applies.

The lower #416 commit contains the closed-PR and wrong-base-repository refusal
fixtures and the exact preflight permissions assertion. T27 still requires the
first genuine hosted stale-event recovery. Record the hosted run ID, the resolved
merge's ordered parents and its tree.

## PR4 nextest adoption — 2026-11-24 (divergence from this plan)

The owner reversed the deferral of 2026-11-17 and adopted cargo-nextest, pinned
to 0.9.152, as the only suite runner. The decision, the amended bar
(5 consecutive green runs on one Linux host instead of 20 per platform) and the
design are [ADR 0022](../decisions/0022-adopt-cargo-nextest.md). Three details of
this plan's PR 4 sketch below are **not** what was built, and the ADR is the
record for each:

- doc-tests stay inside the `test` step rather than becoming a tenth step, so
  the nine step names, the `qualifying` rules and the receipts are unchanged.
  The step runs `cargo nextest run` once per pass of the split (ADR 0022
  decision 4b: everything, then the one binary that needs the host to itself
  with its own tests still in parallel) and `cargo test --doc`, and judges them
  as one inventory.
- the executed set comes from nextest's `libtest-json-plus` stream rather than
  a JUnit report, with the expected set from `cargo nextest list` as the plan
  says — taken once and unfiltered, with the union of both passes judged
  against it. The stream is experimental, which is acceptable only because the
  gate refuses any version but the pin.
- `--retries 0` and `--no-tests fail` are passed on the command line as the plan
  asks, and `retries = 0` is also in `.config/nextest.toml`.

The plan's open question — whether nextest applies cargo's `[env]` to the test
processes it starts — is answered yes, and `xtask/tests/ambient_env.rs` asserts
it from inside a test process so the answer cannot regress silently.

## PR3 configured hosted lease amendment — 2026-11-17 (before code)

The lead's approved node J start resolves open item 19(b) for CI: replace the
historical section 7 command using `--no-lease` with the normal configured
exclusive lease, bounded `--lease-wait 5` and `--host-label github-hosted-linux`.
The existing lifecycle refuses `--no-lease`; there is no target/marker bypass.
The [PR3 supplement](2026-11-17-pr3-ci.md) records the implementation sequence,
separate-runner and partial-evidence limits. The PR3 assessment resolves retention
with the additive receipt interface in ADR0016, locally integrated before CI
implementation. Producer success and receipt integrity remain separate; only
verified redacted exports are uploaded. Cache registry/git dependencies only,
never targets/state/raw/export/cold paths. Keep the existing 30-minute suite
ceiling provisionally; headroom and TV50–55/cache/native evidence remain pending.
The monitor must validate latest exact-head PR attempt and prior main suite plus
ambient before stacked merges; the private owner procedure includes these guards.
Historical amendment text below is retained; no goal acceptance or policy-rule
transition is marked complete. Owner alone applies the reviewed rules split.

## PR85 witness correction — 2026-11-17 (before code)

Follow [the narrow correction plan](2026-11-17-pr85-witness-correction.md).
Preserve the failed published head and native artifacts; no acceptance retry.

## PR2 lease-probe continuation — 2026-11-16 (before source)

Preserve 756bfe90 and every earlier failed receipt. The metadata-boundary
regressions reach their intended refusal but their final lease-exec probe omits
the required purpose. Add only a fixed inert `selection-mismatch-close-check`
purpose; keep zero wait, `/usr/bin/true`, exit0 and all existing assertions.
Audit newly added xtask invocations against definitions and installed help before
workloads. This usage2 defect is not contention or historical NM1 recurrence.

Complete the outstanding bounded correction receipts at committed source: build,
pre-map, focused fixed controls and deliberate reverted mutants, real unfiltered
witness/product inventory, creation-mode controls under022, direct pr/full and
cold negatives, existing Linux-container TV61/TV62/RS1 discriminator, final
fmt-check/clippy/crate-graph and complete xtask execution/inventory. No parser,
policy, lifecycle, timeout or assertion relaxation. All17 first-PATH blockers,
private creation APIs, existing host turnstile/lease close-only and child reap
requirements remain. Stop on the first unexpected failure and retain its actual
channels/status/source; never retry unchanged. Prior build/map do not qualify
this head. Original independent reviewers and lead admission retain authority;
native acceptance remains held. FS1/D45/option3 remain accepted, not fixed.

## PR2 correction continuation — 2026-11-16 (before implementation)

Continue the retained reproduction commit; no history rewrite. Accept original
S-PR2-1, F-1/F-2 and P-L1/P-L2; no prior receipt is reclassified. Bind the
existing bounded content snapshot before selection, after metadata and against
the admitted use before any workload. Refuse changes loudly without publication.
Use an explicit selection-metadata trigger/call trace and unchanged judge input;
the omitted-package discriminator must fail independently of witness handling.
Run the witness target unfiltered; require all rows ok and the named witness once,
separately from nonzero selected tests. Retain an extra-test/filter mutant.
Publish fixture executables by atomic rename, avoiding replacement of identical
bytes; TV61/TV62/RS1 assertions and bounds stay unchanged.

Accept draft observations: create private captures with creation APIs under022,
cover run/export/steps/record/inventory plus named helpers, and retain default-mode
mutants. Reap the mode-test child before assertions. Accept SRE O-1: surface failed
owned cleanup in the result without changing signal authority or lifecycle policy.
Document the engine/infra source-scanner gap (no new coupling), correct the step
matrix and add direct pr exclusivity/cold shared-lease negatives. SRE bootstrap
mutation F-3 stays a carried minor. FS1/D45/option3 stay accepted, not fixed.

Verification is bounded: exact17 first-PATH blockers verified by set and resolution
before each workload; private resource-only pin1.99.1, host turnstile/lease close-only,
short distinct socket preflight, explicit0700/0600 and normal child022. Predeclare
fixed and reverted mutants separately. Real unfiltered witness/product inventory,
focused controls, build/fmt/clippy/crate-graph and complete scoped xtask map/run/
inventory only; bounded existing Linux container discriminator is not native
acceptance. No full selected workspace fast/native suite or timing. Unexpected
failure stops; preserve actual source maps, merged bytes and statuses. Independent
reviews and native acceptance remain held at the next immutable freeze.

## PR2 reviewed corrections — 2026-11-16 (bounded implementation plan)

Start at reviewed `45577c9d0466eb94e0219eb075d8c7fe7f90a327`, preserving that
freeze. This amendment precedes code. Native acceptance and push remain held.

1. S-PR2-1: reuse bounded native content capture before and after selection,
   require equality, then require the admitted use baseline to match before any
   suite command. Deterministic metadata-return saves in docs-only and omitted
   package fixtures must refuse; reverted identity checks must fail the controls.
2. SRE F-1: run the existing witness target unfiltered; require all rows ok and
   exactly one named environment witness. Keep selected-suite nonzero independent.
   Plant extra witness-target tests; restored-filter mutant must fail. Retain an
   actual real-target map/run/product-inventory check without parser changes.
3. SRE F-2: avoid identical executable replacement in the bootstrap shim and
   otherwise publish a complete private temporary executable by rename. Preserve
   TV61/TV62/RS1 refusal and ordering assertions; use the existing bounded Linux
   container discriminator (never native acceptance).
4. P-L1/P-L2: create report/export directories and named fixture capture parents
   0700, capture streams 0600, explicitly at creation under workload umask022.
   Add mode assertions and reverted/default-mode controls; no global077 or
   workload/reap/deadline changes, and no retrospective privacy closure.
5. Code F-1: disclose orch-engine and infra source scanners as hidden coupling
   limitations; no new selection policy. Code F-2: correct build/witness matrix.
   Code F-3/SRE F-4: pin Rust pr/exclusive refusal and direct cold shared-lease
   boundary negatives without weakening existing checks. SRE F-3 bootstrap state
   mutation remains a carried minor, not permission to redesign lifetime.
6. Retain distinct intentional old/mutant failures and exact source/body ledgers.
   Freeze committed source, then fmt, clippy, crate-graph, explicit xtask build,
   actual pre-map, complete scoped xtask package and unchanged product inventory.
   No full workspace suite/timing. Stop unexpected failures; diagnose and report
   before any changed-input continuation. Original reviewers decide closure.

## PR2 execution — 2026-11-16 (implementation, acceptance pending)

Pinned base `1603c67a3160901ce857f5877a03d227b980e6d9`. Consume only selector
`a2b388062aaaea38c4b5ae7ca78b65dc532d9811` and bootstrap
`dcb3364201f8a49937524d69df81ce79d9518fa7` unchanged. This section precedes runner
code and controls this integration; older dated statuses remain historical.

1. Add black-box fast plans/usage, actual selected/docs-only miniatures and D40
   empty/changed-marker controls before implementing dispatch. Keep full/pr commands.
2. Reuse the delivered selector interface. Retain and print its mode, base, sorted
   packages and each quoted reason. Fast uses shared host admission and the existing
   exclusive warm marker; cold admission still requires exclusive host authority.
3. Bootstrap fast (including options before the tier, skipping option values)
   also requests shared admission, releases its turnstile after
   admission, and keeps the separate per-worktree bootstrap marker exclusive.
   External live exclusive inheritance remains valid. Never unlock a shared OFD.
4. Fast runs fmt, workspace clippy and crate graph first; then selected build/map/
   tests under the existing sentinel/shims/witness/inventory. The preparatory build
   is explicit (D40), including current CLI before infra path execution. Docs-only
   runs fmt/clippy/crate graph/build and zero suite tests. No advisories in fast.
5. Add deterministic real-fast TV61/62 and same-target RS1 controls. Observe owned
   shared holder, exclusive turnstile ownership and later shared requester; do not
   infer ordering from sleeps. Extend shared warm lifecycle controls; preserve cold
   exclusive refusal. Replace only the stage-specific fast-unavailable assertion.
6. Run targeted red/green controls then complete xtask, fmt, workspace clippy and
   crate graph with private homes/targets under a single host lease. Keep exact
   failures, source/body ledgers and commands. No full workspace suite/gate/timing.
7. Update developer docs/spec/changelog, freeze a clean local commit and hand off
   for independent reviews and later native/pre-PR acceptance; no push or PR here.

The selected-package path explicitly runs only xtask's std-only environment
witness when xtask is outside the selection. Its separate map/inventory must
contain exactly that one passed test; the selected suite must independently be
nonzero. The selector package list is unchanged. Docs-only has neither witness
nor suite tests. This closes the otherwise missing witness for CLI/infra closure.

Fast never qualifies as merge/release evidence (even with --evidence). Partial fast
parts are refused; --warm remains full-only. Full/pr behavior, CI and rules do not
transition. Historical option3 ACCEPTED NOT FIXED, FS1, D45, manual cargo-clean,
M2 and other limitations remain. Native Linux D40/shared controls, isolated real
concurrent_index, full acceptance/inventory and idle timings remain later work.

The assembled PR exceeds the 3000-line guideline because the delivered fail-closed
selector and its independently authored adversarial tables are inseparable from
the first usable fast runner; its two leaf commits remain separately reviewable.
No source unrelated to that boundary is imported.

## NM1 prospective isolation, stage diagnostics and capture modes (2026-11-16)

The bounded C3/C1/DMS-1 correction follows independent review of the preceding
integration. S1 is independently closed on that delta; M2-message is closed
within its helper. Broad workspace M2/raw confirmation and native acceptance
remain open. Historical NM1 stage, holder and mechanism remain UNESTABLISHED
(turnstile is inferred only); original failed evidence is immutable. A measured
host mechanism includes transient descriptor retention by both posix_spawn and
fork. It supports a prospective mitigation, not historical attribution.

- C3 uses the existing isolated description-owner dispatch for
  `shared_lease_coexists_and_excludes_exclusive`, preserving its entire original
  assertion suffix and all zero waits. The child must still report exactly one
  passed test. Update only the existing two explanatory comments to include both
  spawn mechanisms; add no retry, wait or global serialization.
- C1 carries `admission-turnstile`, `lease-shared` or `lease-exclusive` through
  Contended and holder-diagnostic enrichment. Display adds `stage=<label>` while
  preserving the existing refusal wording, error class/downcast, exit 75,
  sanitization, deadlines, admission order and close-only lock semantics. Known
  turnstile and exclusive-lease holders distinguish both requested modes; a
  swapped-stage-label mutant must fail. No holder census is added.
- DMS-1 creates the shutdown capture directory with explicit 0700 permissions
  using the existing tempfile Builder API. The existing capture fixture asserts
  directory 0700 and regular, single-link 0600 streams under umask 022; removing
  creation permissions must fail. No global umask mutation, capture/reap wiring
  or deadline changes. Earlier reports claimed 0700 but measured 0755; private
  ancestors and 0600 files mean this discrepancy is not content-disclosure proof.
- Verify one changed-source xtask package, orch-infra lib plus spawn_gate,
  affected all-target check/clippy, fmt, crate-graph and explicit xtask build.
  Resolve the isolated exact name once with `--list --exact`; retain assertion
  suffix hashes. Use pre-run separate-channel JSON maps and original live logs
  from a private external Cargo cwd, absolute identities and unchanged inventory.
  Freeze clean source before workloads and preserve negative statuses/evidence.

Prospective interpretation: green is consistent with mitigation, not history;
isolated turnstile recurrence challenges the explanation; lease-stage recurrence
challenges fixture invariants. No unchanged retry is authorized. This correction
is scoped readiness only, subject to original security and SRE delta review.
ADR 0015 remains PROPOSED. Option3 ACCEPTED NOT FIXED, distinct FS1/D45/manual
removal risks, RC18 not prerequisite, historical C-N1 unknown/current mitigation,
R4/R11/idle/nextest/slow tests/PR2–6, both check/test and owner-only merges/rules
remain. Exporter, inventory parser, manifests, lockfiles and rules stay unchanged.

## Duplicate-member export and message-capture integration (2026-11-16)

This bounded amendment integrates the delivered exporter and M2-message leaves.
It supersedes the older storage/message exclusion below only for the shutdown
helper described here. Original failed evidence remains immutable. Implementation
readiness is distinct from independent S1/M2 review and native acceptance; ADR
0015 remains proposed.

- S1 inspection must visit every decoded object member, including duplicate
  plain names and Unicode-equal names, before any lossy map conversion. The
  existing serde public visitor retains an ordered vector of member pairs.
  Strings, keys, arrays and every member value reach recursive inspection;
  scalar leaves need no further decoding. Semantic inspection refusal propagates
  outside malformed-candidate handling, so a valid but unsafe fragment cannot be
  skipped as malformed. Benign duplicates remain exportable.
- Depth remains 128 and the shared per-input budget remains 128 MiB of charged
  candidate/decoded bytes and nodes, with candidate suffixes charged before parse.
  These are finite inspection budgets, not aggregate OS memory or wall bounds.
  Prepare and inspect every entry and structural string before creating the
  destination. Preserve short/non-UTF8 refusal, failed-suite status, nonqualification,
  public judge, manifest and source predicates; unknown secrets remain out of scope.
- Dependency wiring is only `serde.workspace = true` in xtask plus its matching
  existing serde lock edge. No package, library version, checksum or feature
  policy changes. The six added export regressions and two test-only helpers
  change no existing test body or assertion.
- M2-message captures both shutdown-test child streams to exclusive private
  regular files before spawn. Success emits nothing; failure retains complete
  labelled streams after actual reap, including unexpected-panic retention.
  Keep the external lock from before spawn through observed child exit, the
  readiness marker, SIGTERM, successful status, exactly-one-test summary and
  original 5-second readiness / 1-second shutdown deadlines. Capture/framing,
  real failure, live-child kill/reap and cleanup controls remain required.
- NM1 is unresolved: historical lock stage, holder and mechanism are
  UNESTABLISHED. The known-turnstile discriminator proves an alternative error
  mechanism, not historical attribution. Production lease code and the original
  shared-coexistence test remain byte-identical. A scoped green cannot diagnose
  or close the original Cargo101. NM3 closes invocation setup only. Historical
  C-N1 cause remains UNESTABLISHED; current isolation is mitigation only.

Combined verification runs the locked full xtask package once, orch-infra lib
and spawn_gate once, an explicit xtask build, affected all-target clippy, fmt and
crate graph. Collect maps before suites, raw JSON stdout separate from stderr,
from a private external Cargo cwd with canonical absolute manifest/target/Running
identities. Use unchanged product inventory on original live scoped logs; parsing
success never overrides Cargo failure. No full native acceptance run is authorized.
Retain cumulative107/21/later exact body/helper/minor ledgers and all original
failures. The actual union must enumerate added/changed bodies without removals,
weaker assertions, longer timeouts, suite serialization or retry-to-green.

Independent original S1 and M2/NM1 assessments consume the frozen combined source.
Other writers, M2-b/M2-c, n10–n13 and inherited minors remain disclosed, not closed.
Option3 is ACCEPTED NOT FIXED; FS1, interim D45 (revisit with storage changes) and
manual marker/cargo-clean removal stay distinct. RC18 is not a prerequisite.
R4 literal-base, complete R11, idle timing, nextest qualification or explicitly
approved fallback, slow tests and PR2–6 remain due. Both check/test and owner-only
merges/rules stand. No new risk acceptance or native/PR/goal clearance follows.

## Bounded native-test and export correction integration (2026-11-16)

This amendment carries the authorized MN1/LN1, MN3, C-N1-S, n7 and S1
corrections from the failed completed-head acceptance. Earlier results below
remain historical; their failed raw streams and incomplete verdicts are retained.
Scoped implementation checks do not replace changed-source native acceptance or
independent security and reliability assessment. ADR 0015 stays proposed.

- MN1/LN1: the shared test capture uses the existing gated diagnostic runtime.
  The spawn guard, its exception counts and all serving scheduler behavior stay
  unchanged. Capture retains both streams, actual status, cleanup/reap completion,
  exactly one passed test and the private-HOME audit.
- MN3: the hostile-environment test helper captures both child streams into
  exclusive private files. Its existing 60-second deadline, canaries and scenario
  assertions stay. It waits the owned child, requires exactly one passed and zero
  failed/ignored tests, and retains complete labelled failure diagnostics/files.
  Concurrent-output, zero-match and kill/reap/label controls remain required.
- C-N1-S: the twelve remaining paused Rig sibling scenarios receive the existing
  process-capture guard. Their timing, counts and event assertions stay exact.
  Historical C-N1 eligible-launch assertion/cause remains UNESTABLISHED; paused
  storage-retry dependency is measured, a cross-test holder is inferred, and
  isolation is current mitigation only. Feature-off tests share one private
  crate-root capture module under cfg(test); the feature-on facade is unchanged.
- n7: isolated_description_owner requires actual success and the final summary
  of exactly one passed, zero failed and zero ignored. A zero-match child exiting
  zero must be rejected. Existing lock assertions are unchanged.
- S1: after literal/escaped substitution, inspect JSON object, array and string
  fragments after arbitrary diagnostic text, recursively including decoded keys
  and values. A surviving known sensitive value refuses before export-directory
  creation. Depth remains 128; one per-input allowance of four maximum-log
  lengths (128 MiB charged bytes/nodes) covers decoded data and candidate suffixes
  charged before parsing, including malformed overlaps. Exhaustion refuses.
  Benign nested text remains exportable, and ordinary redacted exports, failed
  suite status, manifest/judge/source predicates and nonqualification stay intact.
  Private local records remain unredacted; unknown secrets remain outside scope.

MN2 changes the future ordinary capture recipe, not inventory parsing: use a
private external cwd, canonical absolute manifest and target paths, and separate
raw map stdout from Cargo stderr. Before the next full ordinary capture, a small
real Cargo capture must show raw absolute Running headers matching the original
JSON map and an actual unchanged-product inventory result. Keep unknown-path and
zero-executed-test negatives. Never transform old logs, recollect their maps or
broaden parsing to obtain acceptance; original ordinary inventory1 stays failed.

Additional static diagnostic writers in storage/message, index_cross_process and
failure-only child-output assertions remain outside this correction. No
workspace-wide M2/capture closure is claimed. Retain cumulative body/helper/minor
ledgers and enumerate every changed or added identity, with no removed tests,
weaker assertion or increased timeout. Combined verification covers the full
xtask package, infra spawn_gate, affected daemon feature-on/off targets, fmt,
workspace all-target clippy and crate graph. No full workspace suite or third
legacy baseline runs in this integration wave, and failures are never retried
unchanged to obtain green.

Option3 direct-writer/legacy overlap is ACCEPTED NOT FIXED. FS1, interim D45
(revisit with storage changes) and manual marker/cargo-clean removal remain
distinct; RC18 is not a prerequisite. R4 literal-base comparison, complete R11,
changed-source Mac folded/ordinary and native Linux PR acceptance, idle targets,
nextest qualification or explicitly approved fallback, slow-test work and PR2–6
remain due. Existing check/test and owner-only merges/rules stand. No PR or goal
acceptance follows from this amendment.

## Bounded Linux test completion (2026-11-16)

The preceding consolidated snapshot is incomplete: native Linux feature-off
units reported one failed wake case and one unfinished follow-up case before
owned-child cancellation, three daemon warnings escaped capture, and the xtask
stream contained 460 complete rows against 465 summary passes. Five unrecognised
rows are not five failed tests. The wake root cause is initially unestablished;
no flake or scheduler diagnosis is inferred from those observations.

A bounded native probe reproduced the in-flight stall at a context write.
A second diagnostic observed its index lock already free while the write stayed
pending; advancing only one millisecond let the write finish. This identifies
a paused-clock storage-retry dependency. Cross-test fork inheritance is the
source-based explanation for transient lock contention, not a directly observed
historical holder. The earlier eligible-launch assertion text was lost and its
exact cause remains unestablished. The two lock-sensitive wake scenarios receive
the existing private-process boundary; original timing and event assertions stay
unchanged. No diagnostic clock step is retained in their corrected bodies.

This continuation changes tests and test helpers only. Diagnose the wake rig's
clock, events and await ordering with bounded causal probes before correction.
Retain the 499/500 ms launch boundary, 60 s fallback distinction, attempt count,
in-flight tick, exactly one follow-up and no third tick. Use existing safe seams;
no longer wait, sleep, serialisation, ignored test or production scheduler change.
Attribute the legacy warning to its actual body before adding capture, and add
the existing capture to the Linux-only foreign-reservation body. Preserve child
status, cleanup and full diagnostics, including the private-HOME audit.

Route intentional fixture-retention diagnostics and unit-tier output through
libtest capture or a private test process. Retain unresolved and panicking scratch
with its complete reason and path. Never delete an unresolved target or suppress
production diagnostics. The inventory implementation and integration regression
file remain byte-identical, including all twelve framing cases. Original raw
negative/reverted controls must still name the actual failed outer test while
all complete outer rows reconcile; no transcript rewriting or parser expansion.

After correction freeze source and run one complete native xtask package on each
host, all thirteen affected CLI/daemon binaries, complete feature-off daemon
units, original-stream product-inventory audits, fmt, relevant all-target clippy,
crate graph and advisories. Arrange absolute executable-map/header paths before
Linux execution. Preserve the five prior correction controls, cumulative body,
helper and minor ledgers, exact commands/status/source identities and failures.
No full workspace acceptance suite runs here. A new defect is diagnosed and
reported without an unchanged package retry. Readiness requires every scoped
obligation; independent security and final native acceptance remain outstanding.

Option3 recovery overlap remains accepted, not fixed. FS1, interim D45 and manual
marker removal remain separate; RC18 is not a precondition. Existing check/test
rules, owner-only merges and all R4/R11/timing/nextest/PR2–6 obligations stand.

## Consolidated diagnostic and isolation completion (2026-11-16)

This authorized completion addresses the remaining narrow integration defects.
The previous integration snapshot and its failures remain historical evidence;
no scoped result supplies PR acceptance or closes independent security findings.

- Busy-lease diagnostics use a fallible stderr write and preserve exit 75 even
  when stderr is closed. The remaining lease last-close unit scenario receives
  the existing process ownership boundary, with all immediate inode and lock
  assertions retained and normal parallel test execution unchanged.
- Capture the daemon diagnostic subscriber unit scenario through the existing
  test-only capture mechanism, also when the testing feature is disabled.
  Production diagnostics and Cargo manifests remain unchanged.
- Both test capture helpers label every child diagnostic line before reporting
  failure. Child libtest headings remain diagnostic data; the unchanged product
  inventory must name the failed outer test and the suite must still fail.
  Retain complete child output, actual status, and all twelve existing inventory
  regression bodies; verify real red/fixed streams and reverted-render mutants.
- Audit the capture helper's private HOME before cleanup. Any entry or audit
  error fails with the child diagnostics retained. Planted HOME writers and AI
  blocker invocations must fail; no newly discovered writer is exempted.
- Record and compare the actual child.wait status exactly in the interrupted
  output-holder fixture. A nonzero status containing zero must be rejected.
  Only a retained-inode last-close lock grant authorizes subsequent target reuse;
  neither PID absence nor output EOF establishes cessation.

Verification requires exact-source complete xtask package checks on native Mac
and Linux, all thirteen affected CLI/daemon binaries and their outer streams,
feature-off daemon units, meaningful red/fixed/mutant controls, fmt, relevant
all-target clippy and crate graph checks. Use canonical private scratch and
normal workload umask under the existing turnstile then cooperative lease.
No full workspace suite runs in this completion. Final native measurements and
independent security disposition remain assigned acceptance work. The owner’s
option3 overlap is accepted, not fixed; FS1, interim D45 and manual-removal risks
remain separate. RC18 is not reinstated as a precondition. Existing rules and
owner-only merges stand; no release or PR authority is added.


## Whole-gate repair integration (2026-11-16)

This operative correction carries S1/M1/M2/L3 from the whole-gate assessment;
older implementation results below remain dated historical evidence. It grants
no PR clearance and changes no requirement or stage in PR2–6. Existing check/test
requirements and owner-only merges and rule application stand.

- M1: cancellation does not discard an earlier capture/reap failure. The real
  native finish path applies the same 250ms post-reap EOF deadline after a handled
  signal. An unresolved collector retains marker and target and cannot publish
  a record or remove a cold target. Clean cancellation before command creation
  starts no work. Native last-close fixtures isolate the marker-owning scenario
  in its own process while keeping original wait, exclusion and reset assertions;
  unrelated concurrent spawns can otherwise inherit a description before exec.
- S1: known nonempty sensitive values are redacted in literal, JSON-string and
  diagnostic-escaped output before export hashing. Recursively decoded JSON
  keys/values, including JSON text inside another log wrapper, must contain no
  surviving value. Shorter-than-four-byte or non-UTF8 sensitive values, decoding
  or nesting budget exhaustion, and unredactable manifest collisions explicitly
  refuse before export creation. No partial shareable bundle is left. Private
  local records remain unredacted; unknown secrets are outside this protection.
- m7: the witness checks the unchanged names-only removal record and every
  actually removed environment name. Required deliberately restored values are
  not marked removed. This detects Cargo-home/cwd-ancestor `[env]` reintroduction;
  arbitrary runners and separately reconfigured descendants remain unqualified.
  Repository-cwd static-step exposure and ambient Git identity inputs remain
  distinct disclosed conditions.
- M2: test-only process capture isolates permitted direct OS diagnostic writers
  before outer libtest framing, preserving the scenario, real exit/assertions and
  failure streams. The inventory parser stays fail-closed with all twelve
  ordinary-framing regression identities. The remaining uncaptured daemon
  diagnostics unit test is an implementation blocker, not an accepted rate.
- L3: after successful native Cargo reap and tooling-source recheck, the wrapper
  copies its owned regular executable through a no-follow descriptor into an
  exclusive private single-link executable, flushes/synchronizes it, rechecks
  source/locks/input identity, and publishes it before the completed stamp.
  Cargo's legitimate executable/deps aliases remain untouched. The judge's
  strict single-link, owner, path and matching-stamp predicates stay unchanged;
  arbitrary linked stamps/executables and direct unstamped runs do not qualify.
  Namespace publication retains the interim D45 checked-path/by-name race.

Implementation remains INCOMPLETE while busy-lease closed-stderr handling, the
remaining lease last-close fixture and the direct daemon diagnostic unit writer
need their existing owners' scope disposition. Scoped checks do not supply
changed-head full-workspace Mac/Linux acceptance. All failures remain retained;
no test is removed or weakened and no retry-to-green is authorized.

RC18's matrix is replaced **as a precondition** by the owner's option3 decision,
not universally proved. Any earlier instruction below to keep production recovery
Unsupported until RC18, or to give commands marker stdin, describes superseded
implementation history. Current commands get the extra descriptor and preserve
normal stdin; free same-inode marker recovery under the configured lease is
implemented. Finite native propagation/reset/last-close and mutation evidence
remains required. Option3 direct-writer/legacy-use overlap is accepted **not
fixed**; FS1 escaped/indirect descendants, D45 interim mutation races (revisit
with the storage backend), and manual marker/cargo-clean removal are separate.
Never remove an unresolved target to obtain a passing run.

R4 literal-base legacy comparison, actual R11 by-name/doc reconciliation,
changed-head green Linux and Mac acceptance, idle targets, nextest qualification
or approved sequential fallback, later slow-test work and PR2–6 remain due.


## Ordinary result framing repair (2026-11-15)

Recognize two bounded application-output frames in the original merged stream:
a numeric `orchestry X.Y.Z` version announcement occupying the status position,
followed by an exact, unindented terminal on the immediately next physical line;
and a terminal followed by the complete indented daemon stderr omission warning.
These are syntax rules, independent of test names, not arbitrary status prefixes
or a search for a later `ok`. Unknown status/chatter shapes still refuse.

Keep at most one pending named result, only outside nested helper intervals.
Its next line must be a complete terminal, without appended chatter; any blank,
other test, notice, helper, failure/header/summary boundary or EOF refuses.
Orphan standalone terminals refuse. Preserve FAILED and ignored statuses/reasons,
all existing complete grammars, summary/count/exit reconciliation, exact mapped
identities, duplicate/zero/filter/nested protections and failed-suite judgment.
Captured failure output remains data and cannot complete a pending result.
This parser cannot authenticate deliberately forged stdout; unsupported framing
fails conservatively. No input rewriting, schema, tool allowlist or test change
outside parser regression coverage is authorized.

Acceptance: regressions copied from both original raw shapes fail with the old
parser; focused positive/adversarial controls and prior inventory/evidence tests
pass. Replay both unmodified 7318-identity transcripts and historical 7278/1/7
using original executable maps; compare every named status and doc identity.
Preserve original ordinary helper1 and historical Cargo101/gate failure.
Replay is not final-head real-suite or whole-gate/platform acceptance.

## Real libtest inventory repair (2026-11-15)

Standard `test NAME has been running for over 60 seconds` is nonterminal:
require its named terminal result in the same completed group. A notice cannot
supply an executed test or relax count/status reconciliation.

Recognize nested successful single-test filtered helpers only with balanced
one-test announcements and summaries whose filtered complement matches the
outer announcement. Every excluded child observation must be a same-name,
same-status redundant row, occur between a paired child announcement/summary,
and leave exactly one outer row per identity. Match redundant observations in
chronological order; refuse if that conservative assignment cannot reconcile
the transcript. Arbitrary duplicates, conflicting statuses, missing child rows,
unbalanced helpers and unsupported nested shapes refuse. Child attribution may
be interchangeable; the resulting outer name/status inventory must be unique.
No test-name allowlist or arbitrary deduplication is introduced.

Rustdoc can emit multiple complete result groups beneath one mapped Doc-tests
header. Reconcile each group separately; retain the doc target until the next
executable header and reject duplicate identities across its groups. Incomplete
groups, ambiguous targets and process-exit disagreement still refuse. Consistent
failed input may parse, but Cargo 101 and the failed suite remain failed.

Acceptance is scoped: minimal red-first and adversarial inline fixtures, the
existing unit/inventory/evidence checks, and exact retained real log/map replay
must reconstruct 7278 passed / 1 failed / 7 ignored (docs 19/0/1). No real suite
rerun, schema change, whole-gate, Mac/Linux, R4/R11, nextest or PR acceptance is
implied. Preserve the failed source run and all newly observed failures.


### Parser repair sequence — tsk_zyVACyG

1. Preserve exact 70b54dc inputs and read actual failed log/map and predecessor
   artifacts; amend this contract before tests or implementation.
2. Add minimal notice, concurrent/earlier-outer helper and split-doc regressions;
   retain red failures at the unchanged production parser.
3. Implement bounded reconciliation within inventory.rs and correct only the
   obsolete main help sentence; preserve every independent test source.
4. Run scoped checks and reverted-fix discriminators under the ordinary lease,
   private resource view and umask022. Commit only the four owned paths.
5. Replay retained log/map with the committed product helper; preserve actual
   Cargo101 and hand the exact SHA/evidence to the existing independent owner.

### Scoped implementation sequence — tsk_zYynHBB

1. Amend this plan, the existing spec and ADR 0015 before code; preserve input
   5569773609852af146935ca3b92252816e88aca4 in a new isolated worktree.
2. Change the inline native free-marker recovery positive and Runner descriptor /
   normal-stdin oracle first; observe failures against the old production path.
3. In target.rs duplicate the marker description as a File and clear FD_CLOEXEC
   only on that duplicate. In steps.rs hold it across spawn, then drop it on both
   outcomes; leave command stdin untouched. Enable the native free-marker policy.
4. Adapt only owned inline qualification helpers to discover the marker by inode,
   retain native lifecycle and all three mutants, characterize direct-close risk,
   and add native build-script/compiler/test/child descriptor observations.
5. Freeze a local SHA; run pinned build, scoped clippy, fmt, graph and full xtask
   tests once at that head with private HOME/config/shims and normal umask 022,
   serialized by turnstile then lease. Retain all names/counts and actual failures.
6. Hand exact source/evidence and descriptor discovery/lifecycle seams to the
   independent integration owner; leave their eight test files unchanged.

## Owner-authorized inherited-descriptor recovery (2026-11-15)

The owner chose escalation option 3: “3. i'll accept the risk.” This section
controls conflicting recovery, standard-input and RC18 precondition statements
below, which are retained as historical design and evidence. It authorizes this
bounded implementation; it does not mark ADR 0015 accepted or clear whole-gate
review or runtime acceptance.

A direct command receives an extra descriptor duplicated from the marker's
locked open file description. Only that temporary duplicate has close-on-exec
cleared, using existing safe nix APIs; it is kept through spawn and closed in the
parent immediately afterward, including spawn failure. The original marker and
lease descriptors retain close-on-exec. Never explicitly unlock a shared marker.
The Runner preserves the command's normal configured stdin; the marker is never
substituted for it. No fixed descriptor number or environment token is required.

Under the configured exclusive cooperative lease, an unchanged same-inode marker
whose lock is granted permits native unfinished-use reset and rebuild (including
cold admission). Busy markers refuse before target mutation. Identity, structural,
invalid-record, source capture, publication, canary, actual exit/reap and lease
checks remain. Free lock means no holder of that open description, not cessation
of every writer or identification of a prior use. No prior-use state, format,
allowlist, custodian, fixture exception, dependency or unsafe code is introduced.

Three owner-accepted risks remain distinct: (1) FS1/D41 escaped or indirect
writers; (2) D45's interim checked-path/by-name mutation race, to revisit when the
storage backend changes; (3) direct-writer/legacy-use recovery overlap: a directly
started process, including one from the old stdin implementation, can close the
description and remain a live writer during reset. The third counterexample is
accepted, not fixed. Manual marker removal or cargo clean during unresolved use
is a separate disclosed, unprevented residual; operators must preserve such
targets. None of these is universal descendant protection.

RC18's command/platform/filesystem matrix is replaced **as a precondition** for
recovery. Its old evidence and failures stay historical. Real native verification
still requires descriptor propagation to Cargo/rustc/build scripts/tests/children
where observable, normal stdin, actual holder kill, live exclusion, explicit
release, independently observed exit/last-close, successful native reset/rebuild,
and post-use lock lifetime. The no-inheritance, shared unlock after handover, and
per-process-lock mutants must remain discriminating. Finite observations never
prove arbitrary descendants. The independent test owner corrects obsolete fd0
integration premises while preserving recovery positives and every other oracle.

Mac/Linux measurements, R4 same-commit ordinary/folded comparison, R11 identities,
counts/doc-tests/stdin effects, final-head green native Linux, nextest qualification
with sequential fallback, whole-gate security/reliability review and later PR
acceptance all remain due. Old 392/1 at 5569773 is historical, not changed-source
verification. No retry-to-green, third legacy baseline, push or PR is authorized.


status: active
owner: orchestrator
date: 2026-11-14
spec: [../specs/2026-11-14-tiered-checks.md](../specs/2026-11-14-tiered-checks.md)
decision record: [ADR 0013](../decisions/0013-tiered-verification-gates.md) (accepted at revision 2); [ADR 0014](../decisions/0014-gate-target-recovery-and-selection-coupling.md) (accepted, with the lifecycle clarification of the seventh amendment) is its partial successor: it supersedes named clauses of decisions 30 and 31 and qualifies decisions 14, 15, 17 and 21. The owner's relaxation of ADR 0014's cessation rule on 2026-11-15 is recorded in [ADR 0015](../decisions/0015-cooperative-gate-target-recovery.md), which is proposed: its decision D41 is the owner's and is binding, and the implementation contract derived from it (D42–D47) is proposed, pending review (eighth and ninth amendments)
design revision: v2 (reconciled with the design challenge), plus the staging amendments of section 12, the decision reconciliation of ADR 0014, its correction (sixth amendment) and its acceptance with the lifecycle clarification (seventh amendment) and the owner's amendment of the cessation rule with its proposed implementation contract (eighth amendment), corrected after its reviews and moved to ADR 0015 (ninth amendment)

Changes from v1: ADR decisions D25–D31 and alternatives A19–A22; findings F14–F16; sections 3, 4, 5, 7 and 8 follow those decisions; new section 11 (the interface the builders share); new vectors TV17–TV19, TV38, TV47 and TV55, and a third case in TV15; the comparison procedure for R4 in the test plan; open items 2 and 5 updated, 7–11 added. No requirement, task id or existing vector number changed.

Staging amendments (after the seam commit F0): new section 12 records which obligations are required in PR 1 and which in PR 2, the order in which the host runs the work, and what is still held. Sections 2, 6, 8 and the task and status tables carry short pointers to it; the notes of TV61–TV64 and TV72 and the "Verify" wording of tasks C and H are corrected. Requirement, vector and task ids are unchanged.

Second staging amendment (after the C repair and the G and H validation): section 11 gains the provisioning and verifier-exit clarification for task C; section 12 gains the verification-state ledger, the refreshed status of C, G and H, and the obligations that stay open (target-path comparison, the sampler seam, the signal and lifecycle hold, and the broader D31 coupling). The status and task tables and the TV38 and TV68 notes are corrected. Requirement, vector and task ids are unchanged, and no requirement is relaxed.

Third staging amendment (after the security and resilience delta reviews of the repaired C): section 12 records the review dispositions, the safety holds K-1 to K-4 on recovery, the holder identity K-5, the unchosen numeric grace of RS5, the limit of scratch retention, and the future owners of the decision reconciliation and of the runtime. These are holds and obligations, not an implemented recovery and not a change to an accepted decision. Short pointers are added at the warm-record text of section 4, the TV15, TV63 and TV64 rows, the status table and the open items. Requirement, vector and task ids are unchanged, and no requirement is relaxed.

Fourth staging amendment (after the source corrections of C at `373ea896c3d6149fa5c9c43fc12f22228d57033c`): the stale wording that called N1, SR-10 and G-1 pending is replaced by their status, accepted by a static reading only, with all eleven new controls and every mutation unrun and not compiled as of this amendment. Section 12 states that cold-target removal after a handled interrupt (TV64) also needs independently established cessation of the target's writers, as warm reset, reuse and publication already do. The status table, the TV64 row and open items 13 and 14 carry the pointer. Requirement, vector and task ids are unchanged, and no requirement is relaxed.

Fifth amendment (decision reconciliation, by the architect; changes from the fourth): [ADR 0014](../decisions/0014-gate-target-recovery-and-selection-coupling.md), proposed, supersedes named clauses of ADR 0013 decisions 30 and 31 and qualifies decisions 14, 15 and 21. Its decisions are cited here as D32–D40. The operative text that still prescribed the superseded behaviour is corrected in place: section 4 (the warm record and the target table), section 5 (the coupling trigger and the build order), section 6 (the holder and the cold target on interrupt), rows I1 and I5 of section 9, the reset reasons of section 11, rows RS2 and RS5 and the ordering paragraph of section 12, and the vectors TV15, TV38, TV63 and TV64. Section 12 gains the fifth-amendment record: the recovery cases RC1–RC10, the edits that the frozen test and selector sources will need (listed, not made and not authorized), the runtime prerequisites of task F, the current evidence for the eleven filesystem controls of C, and the limit of what this reconciliation achieves. The records of the first four amendments are kept as written; where one of their sentences is no longer current, a pointer says so. The requirements map, the task and status tables, "Docs to update" and open items 12–18 follow. Requirement, vector and task ids are unchanged; no requirement or lifecycle case is relaxed; no numeric grace is chosen. This amendment does not make the gate workable on a macOS host where all agents share one account (section 12).

Sixth amendment (correction of the fifth, by the architect; changes from the fifth): the security and resilience reviewers each passed the fifth amendment with conditions, and the lead ruled on every point. This amendment makes those corrections and nothing else. ADR 0014 is corrected to its revision 2 and stays proposed. ADR 0013's status line now says `accepted` at revision 2, which is what the lead's records already held; its body is unchanged. Corrected in place: the target table and the recovery paragraph of section 4; the interrupt paragraph of section 6; the qualification sentence of section 7; the `target:` values, the reset reasons and a new kept-target paragraph in section 11; rows RS2, RS3 and RS5, the build-order case and the fifth-amendment record of section 12 (RC2, RC6, RC7 and RC8 changed, RC11–RC13 added; C6 changed, C8 and C9 added; P4, P5 and P7 rewritten); the notes of TV13 and TV64; the requirements map; status rows A and C; open items 15–17. Section 12 gains the sixth-amendment record, which also gives the reason for this further review round. The five earlier header paragraphs above are kept as written. Where the fifth says that ADR 0014 "supersedes" or "qualifies" a decision, read "is proposed to": nothing in ADR 0013 is superseded until ADR 0014 is accepted, and ADR 0014 would also qualify decision 17. Requirement, vector and task ids are unchanged; no requirement, vector or lifecycle case is relaxed; no number is chosen; no runtime hold is lifted.

Seventh amendment (acceptance synchronization, by the architect; changes from the sixth): the same security and resilience reviewers re-checked the sixth amendment at its exact commit, each passed it with conditions, and the lead ruled on every remaining point. The lead accepted ADR 0014 at its revision 2 only together with one binding clarification of the warm trace, which this amendment carries word for word (section 12, seventh-amendment record). This amendment is mechanical: it makes that clarification, the two minor corrections of the resilience re-check and the status of the two records agree across the documents, and nothing else. Changed in place: the two header lines above; the first paragraph of "Design"; the `pr`, `fast` row of the target table in section 4; in section 12 the paragraph after the recovery cases, P5 and a pointer at the held-work entry for D; the notes of TV14 and TV15; status rows A, C and D; open items 12, 14 and 16. ADR 0014's status is now `accepted`; ADR 0013's status line and the decision index name the partial supersession; ADR 0013's body is unchanged. Section 12 gains the seventh-amendment record, which also gives the reason for this round and the owner's decision on the baseline measurement of task D. The six earlier header paragraphs above and the records of the earlier amendments are kept as written: where they say that ADR 0014 is proposed, or that D is blocked for want of a reviewed supervisor, they describe the state at their time, and the seventh-amendment record gives the current one. Requirement, vector and task ids are unchanged; no requirement, vector or lifecycle case is relaxed; no mechanism or provenance is designed; no number is chosen; no runtime hold of the folded gate is lifted.

Eighth amendment (the owner relaxes the cessation rule, by the architect; changes from the seventh): the lead asked the owner what should happen with the rule that a gate-owned target may be reused, reset or removed only after proof that every process of its previous use has stopped, because the folded gate could not be built under it on a macOS host where all agents share one account. The owner answered “relax it”. ADR 0014 carries the answer as its revision 3: D41 is the owner's decision and is binding; D42–D47 are the implementation contract derived from it and are **proposed**, pending the check of the exact commit by the same security and resilience reviewers and the lead's ruling. No builder implements a target operation before that ruling. The independent provenance registry (P5 as the sixth amendment wrote it) and the observation of every descendant (P1) are no longer prerequisites; a preliminary model of the registry is kept outside this plan, unintegrated, with its findings open. Changed in place, each by an appended sentence that begins “Eighth amendment”: the two header lines above; the first paragraph of “Design”; the target table and the two paragraphs after it in section 4; the holder and interrupt paragraphs of section 6; the qualification sentence of section 7; rows I1 and I5 of section 9; the reset reasons and the kept-target paragraph of section 11; rows RS1, RS2, RS3 and RS5, the ordering paragraph and the held-work entries for F and F-SIGNAL-SEAM in section 12; the notes of TV13, TV14, TV15, TV63 and TV64; the requirements map; status rows A, C, D and F; “Docs to update”; open items 14–17, with items 19–21 added. Section 12 gains the eighth-amendment record, with the state table, the recovery cases as they now stand (RC14–RC18 added), the map of every earlier obligation, the protections that are kept and the next build slice. The seven earlier header paragraphs above and the records of the earlier amendments are kept as written: where they say that a target operation needs independently established cessation, P1 or P5, they describe the contract before the owner's decision, and the eighth-amendment record gives the current one. Requirement, vector and task ids are unchanged. The owner's decision removes the cessation requirement and nothing else: no test, no review and no other decision of the owner is waived, no number is chosen, and nothing was built, run, probed, signalled or measured for this amendment.

Ninth amendment (correction of the eighth, by the architect; changes from the eighth): the security and resilience reviewers each passed the eighth amendment with conditions at its exact commit, and the lead ruled on every point. This amendment makes those corrections and nothing else. The decision index asks for a new record when an accepted decision changes, so D41–D47 move, with their numbers, from a “revision 3” of ADR 0014 into [ADR 0015](../decisions/0015-cooperative-gate-target-recovery.md), which is proposed; D41, the owner's decision, stays binding. ADR 0014 is restored to the text accepted on 2026-11-14; only its status line, ADR 0013's status line and the decision index point to ADR 0015. Where the eighth-amendment header paragraph above says “ADR 0014 … revision 3”, read “ADR 0015”. Corrected in place: the two header lines above; the first paragraph of “Design”; the eighth-amendment record of section 12 (its mechanism paragraph, the state table and the paragraph after it, the endings, RC14 and RC16–RC18, the obligation map, the slice table and the limits; RC19–RC23, the rows SR-8 and SR-9 and the edit C10 are added); the requirements map. Added as a sentence that begins “Ninth amendment”: the target table and the two paragraphs after it in section 4; the holder and interrupt paragraphs of section 6; the qualification sentence and the CI paragraph of section 7; row I5 of section 9; the reset reasons and the kept-target paragraph of section 11; rows RS1, RS2, RS3, RS5 and RS7 and the ordering paragraph of section 12; the notes of TV15 and TV63; status rows A, C and F; “Docs to update”; open items 16 and 19–21, with items 22 and 23 added. Section 12 gains the ninth-amendment record, with the disposition of every finding, the lead's rulings on the points the eighth amendment had left open, the conflicts that stay open, and the reason for this further round. The corrections are: the state files inside the structural boundary; a marker lock that belongs to the open file description and is closed, never unlocked; the identity of the locked marker checked at admission; a defined complete record and an order of synchronization; source identities captured again at the finish; a stated outcome for a failed publication or deletion; the configured lease required, so that a run without it is refused before it changes anything, and an inherited lease checked again at the finish; and the disclosure that `cargo clean` is the ordinary case only when no command of an earlier use is still running. Requirement, vector and task ids are unchanged. No mechanism is added, no number is chosen, no requirement, vector or protection is relaxed, and nothing was built, run, probed, signalled or measured for this amendment. It clears no runtime hold.

## Integrated production defect repair (2026-11-15)

Historical implementation result; current capability and RC18 supersession are
defined by the owner-authorized recovery and whole-gate repair sections above.

Bounded native-recovery continuation starts at independent C head
`9c73b6e50d7b017e67bd65795c54ee483175e912`. Before any capability is enabled,
exercise real fixed commands through the production `NativeTarget`/`Runner`
holder, kill that holder, verify next-admission exclusion for the live direct
command, then observe actual exit/last-close and native reset. Cover command
lifetimes, exact tools/platform/filesystem, setuid-`ps` observation limits, and
three production-path discriminators: dropped inheritance, explicit shared-
description unlock with a resistant direct command, and per-process record-lock
replacement. Test-only seams may expose the production path but may not supply
recovery authority. Unknown combinations remain unsupported. If the mechanism
cannot meet the contract, retain the red positive and provide a concrete
counterexample and the minimum decision needed, rather than count unsupported
recovery as delivery. The original seven C files remain byte-identical.

The preceding repair started at independent C head
`608113814a64fdc12fd07141f14a3daf6efc4fce`.
The seven existing C test files stay byte-for-byte unchanged. This amendment adds
no contract relaxation and does not replace the original failed evidence.

| Repair | Required behavior and verification |
|---|---|
| RC18 unfinished use | Enumerate the actual fixed direct commands, tool versions, platform and filesystem; exercise actual marker inheritance, holder KILL, live-direct-process exclusion and last-close recovery, with discriminators. Enable only combinations supported by that evidence. Neither a platform allowlist, simulation policy, free lease, PID census nor EOF grants recovery. If qualification is incomplete, keep Unsupported and the real red recovery positive, and provide an explicit command qualification ledger. |
| Closed terminal | Fallible terminal output must not panic or bypass retained report/export/cleanup. Preserve handled TERM exit 143 and actual direct-child reap even when both terminal pipes are closed. Other terminal I/O errors remain failures, with their cause retained when possible. |
| Causal fault path | Preserve the causal structural error and offending `warm.record.tmp` path through lifecycle validation and retained/redacted diagnostics. Refuse the link without touching the outside canary. Keep the separate private regular-temporary publication-collision control. |
| Lease units | Retain public `--lease-wait <min>` default 30 minutes: approved plan section 1, CLI parsing and tier/bootstrap multiplication by 60 agree. The dated F3 proposed D47 table's seconds were stale; no numeric policy changes. |

Run the three exact C reproducers, qualification positive/negative controls, then
freeze a clean local SHA and run the full xtask package at that exact head plus
build, scoped clippy, fmt and crate-graph. Record identities/counts, commands,
statuses, source hashes and every changed/added test body. No full workspace or
benchmark acceptance is supplied by these checks. Whole-gate reviews, Mac/Linux
measurements, same-commit R4/R11, RC18 Linux, final-head Linux and nextest remain
due. D45's interim same-account check-to-mutation race (revisit when storage
changes), FS1 escaped descendants, and manual marker removal are distinct risks.


Repair outcome before freeze: terminal EPIPE and causal temporary-path corrections
pass the unchanged C reproducers. The added transient-link control also fails
against the predecessor runner, then passes restored. `gate_recovery.rs` exercises
19 real direct-command forms per filesystem on native macOS, on the worktree and
scratch filesystems: Git version/inventory/deleted/hash, rustc identity/version,
Cargo version/build/map/test/clippy/fmt/run-crate-graph, cargo-deny version/check,
ps, load/boot sysctl and notifyutil. The observed kernel lock is busy after the
primitive holder's KILL while the direct process is live, and granted after its
last close. Dropped-stdin and explicit-unlock discriminators grant the lock while
the command is live. These observations are **partial RC18**, not a successful
native recovery/reset: the holder is a primitive test fixture, individual
observations do not qualify complete command lifetimes, and direct stdin
inspection of macOS setuid `ps` is unavailable. The real C native-gate reset
positive remains red. Production `NativeTarget::begin` therefore still uses
Unsupported; no simulation policy or platform-name allowlist is promoted.
Linux, other tool sets/filesystems and native last-close reset remain unqualified.
The external handoff contains exact tool/filesystem identities and the incomplete
qualification ledger; none of these scoped controls is whole-workspace acceptance.


### Native-recovery continuation result (2026-11-15; incomplete)

The first private-tool view incorrectly canonicalized Cargo/rustc proxy links to
Rustup itself. The later tool-output audit exposed this; its native Rust-command
claims are withdrawn, with all raw results retained. The corrected fixture
resolves actual installed pinned backend binaries through a private resource-only
view, verifies native Cargo/rustc version output before the matrix, and requires
a new exact-head package run. This corrects the fixture, not the red recovery
positive; no capability was enabled by the invalid observations.

The explicit-unlock discriminator is applied only after the actual child has
inherited the locked description, acknowledged TERM resistance and remained
live beyond the grace. The earlier before-spawn unlock characterized an already
unlocked handover; it did not exercise release across existing sharers. Its raw
results remain partial and are superseded by this corrected control.

The continuation adds test-only access to the real `NativeTarget::begin`,
`NativeUse::run` and `Runner` start/drive path. Production recovery policy stays
unchanged. On the measured Mac/APFS devices, the 19 fixed real command forms
remain excluded after holder KILL while output backpressure keeps the direct
command live; real native admission refuses, the marker inode and artifact stay
unchanged, and exit/last-close are subsequently observed. The three production-
holder discriminators detect dropped stdin, explicit shared-description unlock
with a TERM-resistant direct child alive beyond the grace, and per-process
record-lock replacement (probed with the same record-lock API). Samples and
setuid-`ps` observation failures are retained; these finite workloads do not
prove arbitrary command inputs, future tool versions or unmeasured filesystems.
Successful native reset remains unmet and the unchanged C positive remains red.

A new concrete counterexample prevents enabling a capability based only on the
current tools/platform/filesystem: a previously admitted cargo-named tool closes
its marker stdin, ignores TERM, and stays live after the real production holder
is killed. Replacing that tool outside the source tree with native pinned Cargo
leaves the current tool combination native, the unchanged marker lock free, and
the earlier direct process live. The marker contains only unvalidated purpose/PID
diagnostics; it does not bind the prior use to a qualified tool set. Neither that
PID nor a current-tool check supplies the missing authority. The existing warm
record has already been invalidated. This is not the owner-accepted D45 namespace
race or FS1 escaped-descendant residual: the gate's own direct command is live.

No capability, diagnostic authority, format/protocol change or acceptance waiver
is introduced. The minimum new decision is whether to authorize authoritative
prior-use qualification/cutover state and launch enforcement (including refusal
of unknown prior uses), and permit the independent test owner to replace the
synthetic-cargo recovery fixture with an equally strong real-Cargo lifecycle.
Without that decision, the unchanged synthetic positive and a tool-specific
production qualification cannot both establish safe supported recovery. The
lead must adjudicate the counterexample before dependent implementation; the
existing independent verifier consumes these artifacts without another unchanged
probe loop. All other acceptance and risk disclosures above remain in force.

## Owner D45 native mutation amendment (2026-11-15)

The owner answered: “make a note in your report and relax it for now. because we
are going to change the storage backend in the future”. This supersedes the earlier
D45 checked-inode/ancestry-pinning requirement and the historical native-unavailable
status below. Under the configured cooperative lease, native admission, creation,
reset, cleanup and publication use safe descriptor-relative no-follow operations,
checking effective owner, device, type, private state-file modes and constant target
boundaries, then deleting or renaming by name. Neither checked-inode atomicity nor
pinning a directory's ancestry is required. Existing execution and dependency
amendments remain in force; no unsafe code, new dependency or version change.

**Owner-accepted interim risk, not resolved protection:** a process racing the last
check and deletion/rename can redirect that operation to a different user-owned
file. Revisit this relaxation when the storage backend changes; this work does not
design that backend. The three native interleaving characterizations remain tests
of this limitation, not protection passes. D41/FS1 escaped-descendant risk and the
cargo-clean/manual-marker-removal residual are separate and remain disclosed.

The native repair supplies a lifecycle API; final tier/bootstrap/report integration
belongs to the integration owner. Recovery of an existing marker remains conditional
on RC18 command/platform/filesystem evidence; D45 relaxation does not qualify it.
Measured Mac/Linux acceptance, R4/R11 names/counts, final-head Linux, nextest
qualification and whole-gate reviews remain due. Historical incomplete statuses
below describe their dated slices, not a continuing D45 execution prohibition.

The native repair now provides `native_admission` returning an inspected
`NativeTarget`, `NativeTarget::begin` acquiring/protecting the marker and deciding
reuse/reset, and consuming `NativeUse::run` to own direct commands through reap,
source-at-finish capture and warm publication or cold removal/keep. The caller
must retain the target and lease and route all direct commands through the supplied
runner. The callback's judged result and the target's publication result are
separate; failed compilation can finish a use without passing its step. A failed
runner, interruption, lost lease/marker or failed publication retains the marker
and target and does not qualify. Every state step revalidates the configured lease.
Invalidation occurs after the decision and before destructive reset, so a failed
reset leaves no reusable old record. Removal is failure-defined with the existing
inspection budgets; filesystem syscalls have no hard time guarantee.

Native controls exercise creation, stale/corrupt-record reset, warm reuse, cold
removal/keep, link canaries, failed publication and inherited lock last-close.
Recovery I/O after an unfinished use is tested with an explicitly injected policy
observation. Production `begin` still refuses any pre-existing marker until the
complete RC18 command/platform/filesystem matrix is qualified. A cargo observation
and hermetic child controls do not qualify git, rustc, all static commands, Linux
or every filesystem. This is a recovery-evidence condition, not the superseded
D45 mutation-capability refusal. Whole-tier integration/acceptance remains separate.

## Folded whole-run integration amendment (2026-11-15)

This amendment supersedes the dated F4/F5 unavailable-dispatch/bootstrap status
below; it does not rewrite historical evidence or change an acceptance row.
The native lifecycle is wired to cold `full`, warm `pr`, and the `--part`
dispatch. `full --warm` uses the developer target, is explicitly not a gate,
and never qualifies. `fast` and hosted-CI `--no-lease` reconciliation remain
later-PR work. No rules, toolchain, dependency versions or package versions are changed.
The release owner enables only the existing pinned nix hostname feature for its
safe read-only hostname API, so exports can redact this datum without starting
an unowned helper process. Export refuses if that privacy datum is unavailable.

D27 bootstrap uses the fixed `target/gate-xtask`, a completed judge-id stamp,
and content identities of tracked and nonignored untracked tooling inputs.
Missing/changed identities reset the bootstrap target; the stamp is removed
before every incremental build and published only after successful direct-child
reap and a matching second identity. The wrapper uses Python's existing standard
library and the configured turnstile/lease plus a persistent bootstrap kernel
lock. It does not remove a lock or delete a target from a signal/exit trap.
A killed bootstrap leaves no completed stamp; its Cargo child inherits the
bootstrap lock through stdin. The wrapper also accepts a live inherited machine
lease using the same bounded record/kernel-exclusive/challenge checks as Rust;
invalid, missing or stale capabilities fall back to normal acquisition. One
CLI-minute admission deadline covers turnstile plus lease, contention exits 75,
and bootstrap target-lock contention is an immediate refusal. No diagnostic PID
or record text alone grants authority. Accepted challenge streams explicitly use
blocking mode with the existing one-second read/write timeout: on macOS they can
inherit the listener's nonblocking mode and otherwise reject a valid client before
its bytes arrive. Delayed and fragmented challenges exercise the real holder;
invalid capabilities still grant nothing. Bootstrap and Rust source-name support differ:
the bootstrap encodes Git-quoted path bytes losslessly, while Rust judge capture
explicitly refuses unsupported control/non-UTF8 names. Such a run cannot qualify.

The whole-run producer reserves an IN PROGRESS report before admission, retains
step logs/inventory/environment names/tool versions and real command statuses,
and atomically publishes the final result. It keeps the ten latest completed,
validated run directories, preserving pending and unknown entries. The complete
marker denotes report completion, never a passed suite. A consistent inventory
helper may return zero with failed rows; the actual suite's exit and those rows
still fail the test step. Partial exports are nonqualifying and return 3 when
otherwise passing. A clean real full/pr run must establish all predicate fields,
the exact judge/commit/tree, pinned tools, default live lease and finished target.
A direct invocation without a matching stamp at the fixed bootstrap executable
path remains nonqualifying even if every check passes.

A run-wide sticky listener stays alive through reporting. After a handled signal,
only a finish-only path may run, and only after actual directly owned child reap;
it rechecks marker/lease and captures source identities before publication or
cold cleanup. The INTERRUPTED verdict and actual signal wait status remain.
No suite command resumes after cancellation. Unreaped children, output-collection
failure, lease/marker loss or failed publication keep the target and cannot
qualify. This narrows the native repair amendment's conservative all-interrupt
retention to the accepted D44/D45 finished-use rule. Tracked source deletions
are captured through Git's explicit deleted inventory and invalidate older sets;
a disappearing untracked source still fails capture.

Contention sampling occurs at start/end and every 15 seconds while the command
runner is driven. Probes own/reap their direct children, inherit the same marker
open description, and never acquire signalling authority from process metadata.
The sampler excludes the gate's process-parent closure, records maximum load,
and preserves unavailable query data. macOS reads the unprivileged thermal
pressure notification state; Linux discloses the unsupported portable query.
These observations establish no idle threshold or timing acceptance by themselves.
Probe statuses are retained separately from primary step indices; an unreaped
probe poisons the whole use, including handled-interrupt finish, and keeps the
target. Optional query failure is measurement data only after real probe reap.
The public judge content identity is preserved by export redaction; secret tokens,
session values and unknown gate-control values remain redacted.

D45 remains owner-accepted interim checked-path/by-name mutation risk, to revisit
when storage changes; it is not resolved. FS1 escaped descendants and manual
cargo-clean/marker removal remain separate residuals. Existing-marker production recovery uses the owner-authorized free same-inode
marker policy above; RC18 is replaced as a precondition, not universally proved. Historical launch findings remain owner-set-aside preconditions.
The unchanged seven C files are independent reproducers; fixture/contract
mismatches must be named for their owner, never silently edited here. Whole-gate
reviews, final-head Linux, Mac/Linux timings, R4/R11 names/counts and nextest's
qualification (or sequential fallback) remain due. No miniature is a workspace
acceptance run and no PR is authorized by this amendment.

## Normal development execution amendment (2026-11-15)

The owner chose normal development execution: ordinary pinned-toolchain cargo
build/test in an isolated worktree under the cooperative machine lease. Earlier
static-only, controller, execution-contract and per-slice launch-review holds are
historical and superseded as execution preconditions. Their findings remain
**owner-set-aside as preconditions**, not resolved or proven. No special runner or
launch clearance is required. One security and one reliability review examine the
complete folded gate before PR 1; implementation slices are built and tested as
they go. Product correctness, hermetic tests, nonzero counts and all acceptance
criteria remain required. D41/FS1 remains owner-accepted risk.

F1 has scoped retained evidence; F2's direct-command/publication primitives have
scoped evidence, but native D45 admission/reset/removal remains incomplete at this
amendment. The continuation uses the existing resolved nix version through safe
APIs, only necessary features, with unsafe_code=forbid and no dependency upgrades.
F2 native repair precedes F3 signals/teardown, F4/F5 integration, C integration
tests and the artifact checkpoint. No per-slice review or controller loop is a
dependency. Native RC18 recovery evidence is command/platform/filesystem scoped;
unsupported capability refuses explicitly.

No third legacy Mac baseline, push, PR, merge, live rule change, release, tag or
version bump is authorized in this implementation wave. Final Linux evidence,
folded comparison/names/counts, native results, timings and whole-gate reviews
remain due. AGENTS.md and live rules remain unchanged.

## F3 signal and teardown implementation (2026-11-15)

The proposed D47 bounds are now recorded as one set in
[ADR 0015, F3 implementation proposal](../decisions/0015-cooperative-gate-target-recovery.md#f3-implementation-proposal-2026-11-15):
2s forwarded-signal grace, 3s KILL/reap (not reset by Drop), zero marker-lock wait,
existing 30-minute default machine-lease wait (the original F3 seconds label was stale), 250ms post-reap capture EOF drain and a
nominal 10ms poll interval. Blocking filesystem/spawn/process syscalls have no hard
elapsed-time guarantee. Publication is failure-defined; native deletion has no
supported operation while D45 admission is unavailable. These values can be used
in ordinary development tests now and require the final whole-gate reliability
and security assessment before PR 1, not per-slice approval.

F3 owns only unreaped directly started children; it never creates/signals a process
group. Real status retention, no-record/kept outcomes on interruption or lost
lease/marker, KILL escalation and finite capture drainage need live hermetic
controls, including closed-output HUP and a descendant-held pipe. A fixture's
self-expiry or EOF is not teardown evidence. D41 does not waive directly started
child handling. Existing inherited-holder-loss control is updated to keep its
command live and require its real SIGTERM status rather than race a release file
against loss detection. No existing test is removed.

Native F2 admission/reset/cold deletion remains incomplete; independent F3 controls
cannot establish integrated native lifecycle success. The legacy wrapper is
unwired. F5 must replace its unconditional deletion and EXIT/INT/TERM traps, keep
a run-wide cancellation listener through reporting and integrate the candidate
publication cancellation checks once the native boundary is decided. No whole-gate,
Linux, timing, equivalence, PR or completion claim is made by this amendment.

## F4/F5 development status (2026-11-15)

F4/F5 is **incomplete**. The independent folded runner/report/inventory/witness,
hermetic checks and evidence helpers are implemented and exercised with private
cargo fixtures. Production `full` and `pr` still refuse at the real native D45
boundary before any suite/build, target deletion or publication. Their `--plan`
commands and helper subcommands are available; no successful tier is claimed.
F3's native integration limitation carries forward. No acceptance row or complete
PR1 readiness is inferred from miniature tests. The next C task must exercise the
actual CLI and preserve the native refusal as a blocker of positive lifecycle
cases, rather than modify the guard or accept refusal as a positive protection.

`xtask/gate.sh` no longer deletes a target at startup or from any EXIT/INT/TERM
handler. Its interim bootstrap compiles a fresh judge in a new private directory
under `target/gate-xtask` each time. This deliberately leaves D27 stamp reuse and
ten-run retention incomplete; no live target is deleted and no existing binary
is trusted. A source identity is carried and rechecked before admission. The old
gate at the base SHA remains the comparison reference; this branch cannot yet
replace it. The trade-off is extra build/disk cost, not a timing claim.

F4's fixed refusal includes `REFUSED:`, the absolute marker, `marker diagnostics
(unvalidated):` (or `unavailable`), a read-only inspection hint, the warning not to
remove `target/` with `cargo clean` or by hand while an earlier process lives, and
`qualifying: no:` with its reason. Kept outcomes retain `target: kept (<reason>)`.
Diagnostic pids are never process or deletion authority. Child exits are retained
independently from judged checks: a hygiene or inventory failure can have child
exit 0; a failed suite keeps its actual 101. Unknown exit stays `unknown`.
Capture is 32 MiB per merged log; export is at most 32 files / 64 MiB and refuses
an oversize/unreadable/non-UTF8 input. Metadata snapshots retain depth 4/count 5000
and never label partial coverage `unchanged`. Evidence is an integrity record,
not authentication of a malicious producer or a scrubber for unknown secrets.

The source capture is set/inode/size/mtime checked, not an atomic source snapshot;
links and submodules are refused. A same-account concurrent replacement or
same-size rewrite with restored timestamps remains a limitation. Marker stdin
must match across R4/R11 comparisons or the difference must be diagnosed. Complete
RC18 command/platform/filesystem coverage, native Mac/Linux lifecycle and folded
runs, R4/R11 names/counts/differences, measured R12, C controls, independent final
security/reliability review, final-head Linux and owner merge remain due. No
selector/CI/nextest/rule change, third legacy baseline, push or PR is made here.


## Goal

A builder gets a verdict on a change in minutes (`fast`), a pull request is gated by one full suite run (`pr`), and a goal or release is gated by one cold, folded run (`full`), with every protection of today's gate still in force and shown to fail when it should.

## Non-goals

Those of the spec. In addition: no change to what a tier's static steps check (`fmt`, `clippy`, `crate-graph`, `cargo-deny` keep their commands); no general test-runner abstraction beyond the two runners named here; no link checker or other new documentation check.

## Context

The owner approved the plan at tier Mid, stance 0.5, and answered the five open questions; the answers are in the spec's amendments table. The owner merges every pull request. No release, tag or version bump.

Precondition, checked before planning: the previous goal is achieved with no open pull request; `main` is at caefbadaf1f00c6fc9092acd1e01fcf26f894321 and its CI run 43624044255 passed.

Findings that shape the design. Each was read in the code at the base commit unless marked otherwise.

- F1. `xtask/gate.sh` runs the suite three times. The sentinel run and the shim run discard the suite's output and status. Folding must surface those results.
- F2. Nothing counts executed tests. The script's comment on zero tests describes an incident; no check implements it.
- F3. `real-home` reports “left alone” when `~/.orchestry` existed before the run, and compares nothing.
- F4. The required CI checks are `check` and `test`, enforced by ruleset 25285267 on the default branch and on `release/**`, with no bypass actor. Classic branch protection is not the enforcement source. A workflow that is skipped as a whole leaves a required check pending; a job skipped by its own condition is reported as satisfied (GitHub's documented behaviour; to be shown on a real pull request, TV50).
- F5. Every crate depends on `orch-domain`, and `orch-cli` depends on every other crate. A change low in the graph selects most of the workspace. The five-minute target is measured on declared workloads, not promised for every change.
- F6. The timing figures in the owner's request are historical inputs. Nothing in this plan is a measurement.
- F7. An intermittent daemon-harness failure is known and undiagnosed (see the spec). Its original CI evidence is read before any diagnosis.
- F8. `.cargo/config.toml` `[env]` applies to `cargo run`. A gate started through cargo inherits `ORCHESTRY_GLOBAL_CONFIG_PATH`, which is exactly the redirect that once hid a writer from the sentinel check.
- F9. Production code falls back to the account database when `HOME` is unset. A child started with a cleared environment writes to the real home. Only `real-home` can see that.
- F10. Markdown under `crates/` is embedded in code with `include_str!`. `fixtures/` and `skills/` are read by tests of several crates. `docs/ARCHITECTURE.md` is read by `cargo xtask crate-graph` and by `xtask/tests/client_boundary.rs`. `.github/workflows/ci.yml` is read by a test in `xtask/src/linux.rs`.
- F11. `xtask` has no library target. A test in `xtask/tests/` reaches it only through the built binary. One test already builds with a nested cargo (`crates/orch-cli/tests/daemon_skew_two_binaries.rs`), so the folded run must keep cargo usable from inside a test.
- F12. The code reads `ORCH_SOCKET`, `ORCH_PROJECT_ROOT`, `ORCH_AGENT_ID` and `ORCH_TASK_ID`, which every agent session sets, and opt-in test variables such as `ORCH_BLESS_FIXTURES` and `ORCH_STRESS_SECS`. An inherited one changes what a gate run proves: a blessing run rewrites the fixtures it should compare.
- F13. `std::fs::File` locking is available on the pinned toolchain (checked with a throwaway program on macOS). Unverified: the same on Linux, expected from the standard library's documentation.
- F14. Some tests read opt-in variables from the environment. `crates/orch-cli/tests/token_eco_support/mod.rs` skips the old-reader half when `ORCH_T1_OLD_BIN` is unset and fails instead when `ORCH_T1_REQUIRE_OLD` is set; `fixtures/token-eco/matrix/run-matrix.sh` exports both. Removing every `ORCH_*` variable would remove the guard together with the opt-in (D26).
- F15. `xtask` depends on `anyhow`, `clap` and `serde_json` only: no workspace crate and no hash crate. Content identities are therefore git blob ids from `git hash-object`, which the gate needs git for anyway.
- F16. `crates/orch-infra/tests/concurrent_index.rs` starts the `orch` binary from `$CARGO_TARGET_DIR/debug/`. `orch-infra` does not depend on `orch-cli`, so the dependency graph alone does not select that test for an `orch-cli` change (D31). This binary-path coupling does not inventory source-scanning guards; see the known gap below.

## Design

The lasting choices are the numbered decisions of [ADR 0013](../decisions/0013-tiered-verification-gates.md), cited here as D1–D31, and of [ADR 0014](../decisions/0014-gate-target-recovery-and-selection-coupling.md) (accepted, with the lifecycle clarification of the seventh amendment), cited as D32–D40. Where ADR 0014 supersedes a clause of D30 or D31, this plan follows ADR 0014 and the lead's rulings that it carries (section 12). This section says how they are built. Eighth amendment, as corrected by the ninth: [ADR 0015](../decisions/0015-cooperative-gate-target-recovery.md), which is proposed, holds D41–D47. D41, the owner's decision, binds; D42–D47 are proposed. Where this plan makes an operation on a target depend on D32–D36, D38, P1 or P5, D41–D47 govern once the lead has ruled on them (section 12, eighth- and ninth-amendment records).

### 1. Command line

```
./xtask/gate.sh [TIER] [OPTIONS]            TIER: full (default) | pr | fast
  --plan                 print tier, steps, target and lease mode; run nothing
  --part suite|static    run one group of steps; the result is marked partial (pr and full)
  --base <rev>           fast: compare against the merge base with <rev> (default origin/main)
  --evidence <dir>       copy the redacted run record to <dir>; exit 3 if it does not qualify
  --host-label <text>    label recorded in the evidence in place of the host name
  --lease-wait <min>     how long to wait for the lease (default 30; 0 tries once)
  --no-lease <reason>    run without the lease; recorded, and the run cannot qualify
  --keep                 full: leave target/gate in place
  --warm                 full: legacy; the developer's own target, result marked "not a gate"

cargo xtask gate select --base <rev> [--format text|json|github]
                        [--changed-from <file> --metadata-from <file>]    (fixture inputs for tests)
cargo xtask gate inventory --log <file> --executables <file> [--exit <n>] [--out <file>]
cargo xtask gate evidence verify <dir> --commit <sha>
cargo xtask gate lease status
cargo xtask gate lease exec --purpose <text> [--lease-wait <min>] -- <command>...
```

Steps, in order. `full` and `pr` keep today's order and names so that results stay comparable.

| Step | Group | `full` | `pr` | `fast`, packages or all | `fast`, documentation only |
|---|---|---|---|---|---|
| `build` | suite | yes | yes | selected all-targets, before map/test | yes |
| `environment-witness` | suite | in test | in test | unfiltered xtask witness target, only when xtask unselected; before build | — |
| `test` | suite | whole workspace | whole workspace | selected packages | — |
| `doc-test` (from PR 4, if nextest is adopted) | suite | yes | yes | selected packages | — |
| `clippy` | static | yes | yes | yes | yes |
| `fmt` | static | yes | yes | yes (first) | yes |
| `advisories` | static | required | required | — | — |
| `crate-graph` | static | yes | yes | yes | yes (the documentation check) |
| `home-hygiene` | suite | yes | yes | yes | — |
| `no-real-cli` | suite | yes | yes | yes | — |
| `real-home` | suite | last | last | last | — |

The table gains a wall-time column per step and a total. `fast` runs its cheap steps first. Until nextest is adopted, doc-tests run inside `test`, as today, and are listed separately in the inventory.

### 2. What each pull request exposes

| PR | Exposed after it merges | Not yet |
|---|---|---|
| 1 | `gate.sh` starts the Rust gate. Tiers `full` (default) and `pr`. Folded suite, judged. `--plan`, `--part`, `--evidence`, `--keep`, legacy `--warm`. `gate inventory`, `gate evidence verify`, `gate lease` (exclusive and inherited holders). Per-step time. A single writer per warm target, tested through the entries PR 1 has (section 12). | `fast` answers “not available yet” with exit 2, so there is no shared-lease requester and TV61, TV62 and the shared-fast case of RS1 are not executable (section 12). `gate select` exists only as the stub that selects everything. CI is unchanged. |
| 2 | `fast`, `gate select`, the local documentation-only path, and the D31 coupling correction (section 12). `fast` is the first real shared-lease requester, so TV61, TV62 and the shared-fast case of RS1 are required and executed here (section 12). | CI still runs its current commands. |
| 3 | CI: selector job, `check` as anchor, `test` runs `pr --part suite`, documentation-only mode, everything on a push to `main`, and the `ambient` job on a push to `main` (D25). | The rule on `main` changes only when the owner applies it afterwards. |
| 4, only if nextest qualifies | `test` uses nextest; `doc-test` becomes its own step; serial groups. | — |
| 5 | Slow tests shortened, one slice per pull request. | — |
| 6 | AGENTS.md, README and the gate's comments describe the tiers and the rules; the fate of `--warm`. | — |

The default tier is `full` in PR 1 and stays `full` (D2). There is no later switch of the default.

When a tier becomes valid evidence:

- `full` in its folded form replaces the three-run gate only after PR 1's comparison (R4), its negative cases and its independent reviews pass. Until then the reference is the script at the base commit.
- `pr` on a developer host or on `<linux-host>` is merge evidence for `main` only after PR 3, the reviewed evidence procedure and the owner's rule change. Before that, GitHub's `check` and `test` are the merge evidence and both stay required.
- `fast` is never merge evidence.
- nextest results count only after the qualification of PR 4.

No tier certifies the pull request that introduces it.

### 3. The folded suite run (D7–D13)

Per run the gate creates one disposable root under the temporary directory, with a sentinel `home/`, an empty `cwd/` outside the workspace, `shims/` and `witness/`. It is removed at the end; on failure the listing of what appeared in `home/` and the shim log are copied to the run directory first.

Environment of the suite process: started from the gate's own environment, then `HOME` = sentinel, `PATH` = shims first, `CARGO_HOME` and `RUSTUP_HOME` explicit (default: under the real home, captured before anything moves), `RUSTUP_TOOLCHAIN` = the channel in `rust-toolchain.toml`, `CARGO_TARGET_DIR` = the tier's target, the witness variable set, and the removals of D8 as amended by D26. The names removed are printed; values are not.

Inherited variables (D26) are checked in the preflight, before the lease is taken and before any step runs. The session list is one constant in `hermetic.rs`; the `[env]` keys are read from `.cargo/config.toml`. Any other `ORCH_*` or `ORCHESTRY_*` name refuses the run and is listed. The refusal message names the way out: unset the variable, or run the opt-in test directly with cargo.

Shims: one constant list (`claude`, `codex`, `cursor`, `cursor-agent`, `agent`, `opencode`, `pi`, `grok`, `agy`). Each shim appends its name and arguments (truncated) to a log outside the sentinel and exits 127. A test ties the list to the adapters' default binary names, so an adapter cannot be added without a shim (should).

The run itself, sequential runner (PR 1). Both commands run from the outside `cwd/` and name the workspace with `--manifest-path`:

1. `cargo test --workspace --no-run --message-format=json` in that environment. This compiles and yields the map from each test executable to its package, target and kind.
2. `cargo test --workspace --no-fail-fast` in the same environment. Output and status are kept.
3. The inventory parser reads the log and the map. It produces one row per test (`kind`, `package`, `target`, `test`, `status`; an ignored test is a row with status `ignored`, so platform differences show by name) and checks D9: no failure, at least one test executed, every executable of the map present with a completed result line, counts equal to the result lines, status and inventory in agreement. Text inside a `failures:` section is not parsed as results.
4. The witness record is checked against the environment (D10).

`home-hygiene` then lists the sentinel (anything but `.cargo` and `.rustup` fails), `no-real-cli` reads the shim log, and both report “not evaluated” as a failure when the witness is absent (D11). Neither sees a child that a test starts with a cleared environment and a `PATH` or `HOME` of its own (D29).

The parser reads one original log. Unsupported child-output framing or unreconciled counts fail as “inconsistent inventory”; the ordinary-framing amendment above defines the two additionally supported bounded frames. False failures are diagnosed, never rerun away.

For a selected run (`fast`), the witness target is run first by itself in the same environment, because a package selection may not include `xtask`.

With nextest (PR 4) only steps 1–3 change: the expected set comes from `cargo nextest list`, the executed set from its JUnit report, they must be equal, and the gate passes `--retries 0` and `--no-tests fail` explicitly, so the design does not rest on nextest's defaults. Unverified until the pilot: that nextest reads cargo's `[env]` only from the working directory. The witness detects the opposite on every run.

`real-home` (D13, D28): the snapshot covers `~/.orchestry` to depth 4 and at most 5,000 entries. It walks level by level, each directory in name order, and records a symbolic link as an entry without following it. A complete comparison with no difference reads `unchanged (N entries)`. One cut short by a bound reads `no difference in N entries compared; partial: <bound reached>` and sets `real-home-coverage: partial` in the result. The two bounds are constants; changing them is a design change.

### 4. Targets and stale artifacts (D14–D16)

| Tier | `CARGO_TARGET_DIR` | Prepared how |
|---|---|---|
| `full` | `target/gate` | deleted, then built; deleted at exit unless `--keep`; refuses under 12 GB free. Each deletion needs established cessation of the writers of an earlier gate use (D32, D36); without it the target is left and the run says so. A `target/gate` that exists at the start is deleted only on the affirmative provenance of D33; without it the run is refused, which is every such start until P5 exists (sixth amendment). Eighth amendment (D41, D44–D46): the condition on each deletion is now that the use is finished (D42), or, for a target left by an earlier use, that the run holds the lease and the lock of the use marker. A `target/gate` that exists at the start is deleted on that condition, whatever its history; it is not refused for want of provenance. Ninth amendment (D42, D45): a run started without the configured lease is refused before it deletes anything, and the structural check covers the state files as well |
| `pr`, `fast` | `target/gate-warm` | checked against its record; reset when untrusted. A reset or a reuse needs established cessation of the previous use's writers (D32); without it the run refuses. A target has unknown history, and is refused as well, when the provenance that its lifecycle state requires is missing, unreadable, corrupt, incomplete or unresolved (D33, sixth amendment). Seventh amendment: the marker and the completed record are a lifecycle trace. In a completed state D35 has removed the marker on purpose, so that absence is not missing provenance and the two files are not required at once; a use without a completed record is unfinished, not never-used. Neither file by itself proves cessation or authorizes a reset or a reuse, and relying on the trace waits for P5's review and P1's observation (section 12). Eighth amendment (D41–D46): a reuse needs no marker and a complete record that matches (D43); everything else is a reset, including a missing or damaged record, and a reset needs the lease, the lock of the use marker and the structural check of D45, not an observation of every writer. The refusals that remain are a marker whose lock is not granted and a failed structural check. Ninth amendment (D42, D43): a complete record is one that cannot be a truncated one and that covers the exact set of source files. A run started without the configured lease is refused. Where the recovery after the death of a holder has not been shown, a marker found at admission is refused whether or not its lock is granted |
| `full --warm` | the developer's target | untouched; result marked “not a gate” |
| building `xtask` itself | `target/gate-xtask` | by `gate.sh`: deleted when the judge identity differs from its stamp (D27) |

The warm record holds the canonical worktree root, the toolchain identity, the end time of the last build and, for every tracked and untracked source file, a content identity. `target/gate-warm` must be a real directory inside the worktree; a symbolic link is refused. The record is written around a build (D30 as amended by D35). The marker and the identities are written before the first building command. The record is written, and the marker removed, only when the cessation of every writer of this use has been independently established (D32, D33). That is the condition after a successful build, after a failed compilation and after an interrupt the gate handled alike; the return of the last building command, the exit of the gate's direct children, end of file on a channel or the end of a bounded wait is not that condition. The end time in the record is taken when cessation is established. Where it is not established, no record is written and the marker stays (D34). Eighth amendment (D42, D44): “the cessation of every writer has been independently established” is replaced by “the use is finished”: the holder has reaped every process it started directly, holds the lease and holds the lock of its use marker. The exit of the gate's directly started processes is therefore the condition, together with the lease; end of file on a channel and the end of a bounded wait still are not. The marker is the use marker of D43, created and locked before the target is examined; the earlier record is removed before the first building command; the record is written by temporary file and rename, and the marker is removed after it. Ninth amendment (D43, D44): the holder never unlocks the marker's lock; it closes its descriptor. The marker and its directory are synchronized to stable storage before the target is changed, and the temporary file, the rename and the directory before the marker is removed. The source identities are captured before the first building command and again at the finish; if they differ, no record is published and the next run resets.

A run that finds a marker at its start does not reset the target by itself. It refuses, changes nothing and says why, unless the cessation of the earlier use's writers is independently established; only then does it reset, with `reset: previous build did not finish`. The same precondition applies to every other reset and to reuse. A missing recorded process id, the marker's state, an expired wait or an operator's acknowledgement does not meet it (D33, D34). There is no automatic recovery after a hard kill and none after a normal finish that left its writers unresolved; recovery stays refused until cessation is established. Sixth amendment (D35): this is the rule for every use that ended without established cessation, whether by a normal finish, a failed compilation, a handled interrupt or the death of the holder. No record was completed for it, so once its cessation is established the next run resets, and it never reports `reused`. A warm target that exists with neither marker nor record, or with either of them unreadable, corrupt or incomplete, has unknown history: that is not a reset with `no record` or `record unreadable` but a refusal, unless the provenance of D33 is affirmatively established (section 11). The earlier wording of this paragraph (a marker "resets the target"; the record written "after the last" command) is superseded with the clauses of D30 it restated. Eighth amendment (D42, D46): a run that finds a marker acquires its lock under the lease. While the lock is not granted it refuses and changes nothing, as this paragraph says, also after a wait, with a process id gone or on an acknowledgement. Once the lock is granted it resets, with `reset: previous build did not finish`: the kernel then shows that no process still holds the description that the earlier gate gave to the processes it started. A warm target with neither marker nor record, or with a record that is unreadable, corrupt or incomplete, is reset with `no record` or `record unreadable` and is not refused; it is never reused. The sentence above that there is no automatic recovery after a hard kill is superseded to that extent. Ninth amendment (D42, D43, D46): that reset is available only where the recovery has been shown for the platform, the kind of filesystem and the commands (RC18); elsewhere a marker found at admission is refused, whether or not its lock is granted. The refusal names the marker's path and says that `target/` must not be removed while a process that holds the marker is alive: after such a removal the next run cannot see that process and builds beside it (RC14).

A content identity is the git blob id of the file's content (`git hash-object`, paths passed on standard input, never through a shell). For a clean tree it equals the id in the commit's tree, which is what lets `gate evidence verify` recompute an identity from a commit.

The bootstrap in `gate.sh` (D27), in order: change to the repository root; compute the judge identity as the blob id of the sorted list of `<blob id> <path>` lines for the files of D27; if `target/gate-xtask/judge-id` is missing or differs, delete `target/gate-xtask`; remove the stamp; `cargo build -p xtask` with `CARGO_TARGET_DIR=target/gate-xtask` (an inherited value is ignored); write the stamp; start `target/gate-xtask/debug/xtask gate` with the caller's arguments and `XTASK_GATE_JUDGE_ID` set. This is all the shell does. `cargo xtask gate …` still works for the helper subcommands and for development; a tier started that way has no judge identity and cannot qualify.

### 5. Selection (D19–D20)

`gate select` reads the changes with `git diff --name-status -z -M` against the merge base, plus `git ls-files --others --exclude-standard -z`, and the graph with `cargo metadata --no-deps --format-version 1`. All subprocesses take arguments as a list. The two `--…-from` options replace both sources with files, which is how the table test runs without git or cargo.

Output (`--format json`): `schema`, `mode` (`docs-only`, `packages` or `all`), `packages` (sorted), `base`, and `reasons`, one per path: `path`, `class` (`doc`, `crate`, `global`, `coupled`, `unknown`, `error`), `selects`, `why`. `--format github` writes `mode` and `packages` as job outputs. The command exits 0 for every classification, including errors (which select everything); only a usage error exits 2.

`fast` names every selected package with `-p`; mode `all` runs the workspace. A binary that a selected test starts by path must be built from the same tree before that test starts, and the gate sets that order itself (D40): it first completes a build that brings the binary up to date in the tier's target, and starts a test process only after that build succeeded. The order is not inferred from how cargo schedules one invocation, and a binary already present in a warm target is not trusted. This holds for every tier that runs such a test, the workspace runs of `pr` and `full` included. Section 3's two commands (`--no-run`, then the run) are an order the gate sets; that the first of them builds the `orch` binary for a `-p` selection is an assumption until the two-marker probe of section 12 shows it. If it does not, task I adds an explicit build of the binary before the tests. The exact commands are the implementation's.

The coupling table is maintained by hand and has two rows today. A document row: `docs/ARCHITECTURE.md` selects `xtask`. A package row (D39, F16): after the normal reverse-dependency closure, a selection that contains `orch-cli` and not `orch-infra` also selects `orch-infra`. The row therefore fires for a change in `orch-cli` and for a change in any crate that `orch-cli` depends on and `orch-infra` does not. A package row adds the coupled package only, not that package's dependents, and adds its own reason with class `coupled`, so a path can have more than one reason. A change in `orch-infra` itself selects it and its dependents through the normal closure, with no `coupled` reason. The table is the known gap of selection: a document that a test reads, or a binary that another package's test starts, that is not in the table is caught by `pr`, not by `fast`.

The selector frozen at G fires the package row only for a change in `orch-cli` itself, which is the superseded trigger of D31. Changing it to the trigger above, the added TV38 case and the build-order evidence are PR 2 work (section 12); the frozen G and H are not edited by this plan.

### 6. Lease and contention (D21–D22)

Lock file: `/tmp/r-orch-gate.lease`, created with mode 0600 and never through a symbolic link. A file owned by another account is refused with a message. A second file is the turnstile that keeps an exclusive waiter from starving. `XTASK_GATE_LEASE_DIR` moves both files; the gate's own tests always set it, so a nested gate inside the suite never touches the host lease. A run that used it cannot qualify.

`gate lease exec` holds the exclusive lease around any command, for timing series and qualification. It passes a token to its children; a gate that finds its token in the holder record proceeds and records `lease: inherited`. Obligation RS7 (section 12) limits this: the holder record is a diagnostic, so the token counts only while the exclusive lock is still held by a live holder; if a non-blocking lock attempt succeeds, the holder is gone and the gate must take the lease normally.

Contention is sampled every 15 seconds: the one-minute load average (`/proc/loadavg` on Linux, `sysctl -n vm.loadavg` on macOS) and the count of `cargo`, `rustc`, `rustdoc`, `clippy-driver` and `cargo-nextest` processes that do not descend from the gate (`ps -axo pid=,ppid=,comm=`). The result records the maxima and `foreign-build-activity: yes|no|unavailable`. The load threshold that makes a timing sample “idle” is the performance engineer's, declared before measuring.

The holder of the lease is the process the caller started, which may have replaced itself by `exec`; it alone owns the lock's file descriptor, no descendant inherits it and no helper keeps it after the holder is killed (D37; section 12, K-5). Eighth amendment (D43): the lock of the use marker is a different descriptor. The holder hands an open description of it to every process it starts directly, on purpose; the lease's descriptor is still handed to none. Ninth amendment (D42, D43): that description bears on safety, because a later run is admitted only when no process holds it. The holder never unlocks it and ends its own hold only by closing. The target lifecycle needs the configured lease: a run started with `--no-lease` is refused before it creates a marker or changes a target, and a run that inherited the lease checks the inherited holder again at its finish (RS7).

On interrupt the gate stops its own children, releases the lease and writes `INTERRUPTED`. Obligation INV-T (section 12) bounds every wait the gate performs, including this one; the bound has no number yet (D38). It removes the cold target only when the cessation of the target's writers has been independently established (D32, D36). Otherwise it leaves `target/gate` in place, writes no warm record, lists what survived or could not be attributed, and says that the target was kept and why: the result carries `target: kept (<reason>)` and `qualifying: no` with that reason (D34, section 11). A handled signal, the exit of the direct children and the end of the bounded wait do not authorize the removal. Eighth amendment (D45, D46): the gate stops the processes it started directly, through its own handles or through a process group it created for one of them while that process is unreaped, and signals nothing else. When each of them has been reaped within the bound, the use is finished: the cold target is removed and the warm record is published. When one has not exited at the end of the bound, the target is left, the marker stays and the result says `target: kept (<reason>)`. A descendant that the gate did not start itself is neither awaited nor reported; that is the risk the owner accepted (D41). Ninth amendment (D45): a process group is signalled only while its leader, the directly started process, has not been reaped. An escalation to the group therefore comes before the leader is reaped, and the reaping ends that authority.

### 7. Evidence, CI and the rules change (D17, D23; R14, R15)

A qualifying `<linux-host>` run is `./xtask/gate.sh pr --evidence <dir> --host-label <label>` in a clean dedicated checkout of the exact final PR head. The evidence directory holds the result (with `judge-source-id` and `real-home-coverage`), every step log, the inventory, the lock-file digest, the tool versions, the names of the environment variables that were set or removed, and a digest manifest. The pull request links a durable copy and states the manifest's digest. Before the owner merges, a reviewer runs `gate evidence verify <dir> --commit <PR head>` in a clone that has that commit, and compares the inventory with the previous accepted one by name. The command also recomputes the judge identity from the commit and rejects evidence whose `judge-source-id` is absent or different (D27). A moved or dirty tree, a missing tool, log or inventory, an unexplained failure or a lost lease cannot qualify. A run that kept its target because the cessation of its writers was unresolved cannot qualify either, in any tier (D34). Eighth amendment: since D41 that is a run whose own use was not finished when it ended (D46). Ninth amendment: that includes a run in which an operation on the target or on its state failed after the target was changed, and a run whose inherited lease holder was gone at the finish (D44, D46). Secrets are not copied.

GitHub's PR CI keeps running: tier `pr` once for code, the documentation checks only for a documentation-only change. When qualifying `<linux-host>` evidence exists the GitHub suite result is supplemental; when `<linux-host>` is offline, busy or cannot be verified, the one green GitHub run at the final head is the evidence, and nobody waits for the worker. If the Mac is unavailable, the report says “macOS not run, Mac unavailable”. A failure anywhere is kept and diagnosed; a green run on another platform does not erase it. Pushes to `main` keep the complete run. Measurements on real Linux CI remain acceptance evidence.

CI shape (PR 3): job `changes` runs `gate select --format github`; on a push to `main` the mode is forced to `all`, and the weekly schedule runs `check` alone as today. `check` has `if: always()`, fails first if `changes` did not succeed, then runs either the documentation checks or today's static commands (the pinned `cargo-deny` action stays). `test` is skipped by its job condition in documentation-only mode and otherwise runs `./xtask/gate.sh pr --part suite --no-lease "github-hosted runner"`. The checkout fetches enough history for the merge base; a missing base selects everything. Permissions stay read-only and credentials are not persisted. The test in `xtask/src/linux.rs` that mirrors `ci.yml` changes in the same pull request. Ninth amendment (D42): as proposed, the target lifecycle refuses a run that was started with `--no-lease`, so this CI command cannot use a gate target as it is written here. How the hosted job obtains one is an open obligation of PR 3 (open item 19). The approved CI direction is not withdrawn, and this plan does not resolve the conflict.

Job `ambient` (D25): runs only on a push to `main`; same setup steps as today's `test` job (toolchain, cache, tmux); then `cargo test --workspace --no-fail-fast` from the repository root, with no gate wrapper. It is never named `check` or `test` and is not added to any rule. Which directories the cache action saves once `target/gate-warm` and `target/gate-xtask` exist, and what that costs in cache size and save time, is decided and measured in PR 3.

Rules change. The ruleset is shared by `main` and `release/**`, so removing `test` from it would also drop it from `release/**`. The change is therefore a split: one rule set for `main` requiring `check`, one for `release/**` requiring `check` and `test`, everything else identical, or an equivalent reviewed configuration. The exact configuration and its rollback (the saved current ruleset) are prepared for review with PR 3. The owner applies it; the lead reads the live rules back (TV54). No agent changes a rule, merges as administrator or reports a synthetic status. Price, accepted by the owner: GitHub no longer blocks a merge to `main` on a failing suite; the owner and the reviewer check the linked evidence before every merge.

### 8. Module seams and ownership

```
xtask/gate.sh                      bootstrap only                        release engineer
xtask/src/main.rs                  registry: `Gate`, `mod gate`, `mod gate_selection`    release engineer
xtask/src/gate.rs                  arguments, dispatch, `mod` lines for gate/**          release engineer
xtask/src/gate/tier.rs             the step table (D1), parts
xtask/src/gate/steps.rs            run a step: time, log, three states, summaries
xtask/src/gate/hermetic.rs         disposable root, environment, shims, witness check
xtask/src/gate/suite.rs            the two runners (an enum, not a trait), verdict of `test`
xtask/src/gate/inventory.rs        log parser and consistency rules (pure)
xtask/src/gate/target.rs           cold and warm targets, free-space check, warm record
xtask/src/gate/real_home.rs        snapshot and comparison
xtask/src/gate/lease.rs            lock, turnstile, holder record, `lease exec`
xtask/src/gate/contention.rs       sampler
xtask/src/gate/report.rs           table, result file, run directory, evidence copy and verify
xtask/src/gate_selection.rs        the selector's whole public surface    selector builder
xtask/src/gate_selection/**        classify, graph, git                   selector builder
xtask/tests/gate_tiers.rs          TV70–TV76                              test engineer (PR 1)
xtask/tests/gate_protections.rs    TV1–TV6, TV12–TV18                     test engineer (PR 1)
xtask/tests/gate_bootstrap.rs      TV19                                   test engineer (PR 1)
xtask/tests/gate_inventory.rs      TV7–TV11                               test engineer (PR 1)
xtask/tests/gate_evidence.rs       TV40–TV47                              test engineer (PR 1)
xtask/tests/gate_lease.rs          TV60–TV68                              test engineer (PR 1)
xtask/tests/gate_witness.rs        the witness test (D10)                 test engineer (PR 1)
xtask/tests/gate_selection.rs      TV20–TV38                              second test engineer (PR 2)
```

Everything under `xtask/src/gate/**` belongs to the release engineer's tasks. Cargo discovers each file in `xtask/tests/` by itself, so no test file needs a manifest edit. `xtask/Cargo.toml`, `Cargo.toml` and `Cargo.lock` do not change in PR 1–3: the design uses only `std`, `clap`, `serde_json` and `anyhow`, which `xtask` already has.

The one coupling between the selector and the gate is this surface of `gate_selection.rs`; nothing else is used from outside:

```rust
pub struct SelectArgs { /* --base, --format, --changed-from, --metadata-from */ }
pub enum Mode { DocsOnly, Packages, All }
pub struct Reason { pub path: String, pub class: Class, pub selects: String, pub why: String }
pub struct Selection { pub mode: Mode, pub packages: Vec<String>, pub base: Option<String>, pub reasons: Vec<Reason> }
pub fn select(changes: &[Change], metadata_json: &str) -> Selection;      // pure; an error becomes Mode::All
pub fn select_from_git(repo: &Path, base: &str) -> Selection;             // git and cargo by argument list
pub fn run_cli(repo: &Path, args: SelectArgs) -> anyhow::Result<()>;      // `gate select`
```

How three builders work in disjoint paths without touching the registry (the order the host runs them in is section 12):

- **Seam first (task F0, the architect's addition; needs the lead's ruling).** Before the tests and the selector start, the release engineer lands one small commit on the PR 1 branch: the `Gate` entry in `main.rs`, `gate.rs` with the argument types and every tier answering “not available yet” (exit 2), and `gate_selection.rs` as a stub with the surface above that selects everything and says so in its reason. It changes no behaviour of the existing commands. From then on the registry files belong to the release engineer alone, and `gate_selection.rs` to the selector builder alone.
- The gate tests (test engineer) and the selection tests (second test engineer) are black-box: they run the built `xtask` binary. They compile against F0 and fail until the implementation exists, which is the failing test first.
- The selector builder replaces the stub file and adds files under `gate_selection/`. Unit tests are inline. No registry edit is needed, because the stub already declared the module and the subcommand.
- **Fallback if F0 is not adopted:** the tests still compile without it (they only spawn the binary). The selector builder applies the two registry lines locally without committing them, states that in the handoff, and the release engineer adds them at integration (task I).

How the gate tests stay cheap and hermetic: each case builds a miniature workspace in a temporary directory (one crate with no dependencies, a copy of the toolchain pin, the witness test) and runs the real `xtask` binary with that directory as the working directory, `--part suite`, a temporary directory as its `HOME` (the “real home” of that run), explicit `CARGO_HOME` and `RUSTUP_HOME`, and its own `XTASK_GATE_LEASE_DIR`. Every case starts the binary with a cleared environment plus an explicit list, so nothing of an outer gate or an agent session leaks in. No case touches the developer's home, the host lease or a real agent CLI, also when the suite itself runs under an outer gate. The inventory and selection cases use files only; the evidence-verification cases use files and a temporary git repository; none of them starts cargo. The bootstrap case (TV19) copies `gate.sh` into a miniature workspace whose `xtask` package is a stand-in that prints a constant from its source and the judge identity it was given. Budget: the new test files together stay under 90 seconds on the Mac; the measured figure goes in the PR 1 report.

A complete `full` or `pr` with every step passing cannot be produced on a miniature workspace (`crate-graph` needs the real one). That wording is covered by the real runs of PR 1.

### 9. Incident ledger

Every comment in `xtask/gate.sh` that records an incident or a reason, and what happens to it. “Kept” means the behaviour is carried over unchanged.

| # | `gate.sh` lines | What the comment protects | In the new gate | Vector |
|---|---|---|---|---|
| I1 | 5–10 | A shared target across worktrees ran another branch's binaries | Kept for `full` (cold). Warm tiers: gate-owned target, inherited `CARGO_TARGET_DIR` ignored, warm record published only at established cessation (D14, D15, D30 as amended by D32–D36, D3). The gate's own binary: content-checked directory (D27). Eighth amendment: the warm record is published when the use is finished (D42, D44) | TV13–TV15, TV19 |
| I2 | 16–18 | The summary table prints whatever happens | Kept; also on `ENV-LIMITED`, refusal and interrupt | TV73, TV75 |
| I3 | 35–45 | Refuse a cold run under 12 GB free; portable `df` | Kept | TV75 |
| I4 | 47–49 | Cold target inside `target/`: ignored by git, same filesystem, no second top-level target | Kept; `gate-warm` and `gate-runs` follow the same rule | — |
| I5 | 52–61 | Cold target removed on failure and interrupt; `--keep` | Kept, with a precondition the script never had: the removal needs established cessation of the target's writers (D32, D36). Without it the target is left and the result says so; a target removed under a live writer could be recreated and read as fresh. Eighth amendment: the precondition is that the use is finished (D42): the processes the gate started have exited and it holds the lease. The script never proved more than that. Ninth amendment: the script's unconditional deletion at the start and its handler for EXIT, INT and TERM are both removed when F replaces them (F3, F5), whether or not the holder is started by `exec`; no wrapper deletes a target while a command of the holder is running. This is a future code obligation; the script is not edited now | TV64 |
| I6 | 69–70, 146–149 | A failing step's log was deleted; two investigations lost | Strengthened: every step's log is kept per run (D18) | TV2 |
| I7 | 74–86, 383–389 | Never run, running and finished were indistinguishable | Kept; adds `REFUSED` and `INTERRUPTED` (D18) | TV64, TV75 |
| I8 | 84–107 | Verdict without its commit; `HEAD` moved mid-run | Kept; adds dirty state at start and end, and qualification (D17) | TV43 |
| I9 | 126–130 | The table should say “1559 passed”, not “ok” | Kept; counts now come from the inventory | TV73 |
| I10 | 164–167 | cargo-deny prints four verdicts on one line | Kept | — |
| I11 | 174–176 | Name the failing tests, not only count them | Kept; names from the inventory | TV2 |
| I12 | 199–200 | `fmt --check` prints a diff; count files | Kept | — |
| I13 | 212–219 | Real `cursor` and `opencode` wrote several directories into `HOME`; anything appearing is a finding | Kept (D12); `XDG_*_HOME` removed so those writes land in the sentinel (D8) | TV3 |
| I14 | 221–223 | `.cargo` and `.rustup` are cargo's own | Kept, with its limit stated (D12) | TV1 |
| I15 | 225–228 | Run inside the workspace, `[env]` hid a writer | Kept: outside working directory. New exposure through `cargo run` closed by removal and witness (D8, D10; F8) | TV3, TV12 |
| I16 | 228–230, 241 | A moved `HOME` hid the toolchain: zero tests, reported clean | Now implemented, not only described: status judged, executed count, witness, “not evaluated” (D9–D11). `RUSTUP_TOOLCHAIN` stays explicit | TV5, TV6 |
| I17 | 260–267 | A test ran `claude --help`, `cursor-agent --list-models` and read the real `~/.codex` | Kept, with its limit stated (D29); `CODEX_HOME` removed (D8) | TV4 |
| I18 | 269–273 | A shim names the caller; an empty `PATH` cannot. Suite result ignored in that run | Shim kept. The ignored result is the fold: now judged (D7); fallout handled by R4 | TV2, TV4 |
| I19 | 275–277 | Bash dynamic scope mislabelled a table row | Gone with the port to Rust | TV73 |
| I20 | 317–339 | The real home must be as found; captured before `HOME` moves | Strengthened to a comparison that says how much it covered (D13, D28; F3, F9) | TV16, TV18 |
| I21 | 341–345 | Warn when the tree is dirty | Kept; a dirty tree cannot qualify (D17) | TV43 |
| I22 | 347–351 | Skip advisories when cargo-deny is absent, so a fresh clone can run the gate | Changed on the approved plan's word: `ENV-LIMITED`, never green. `fast` needs no extra tool (D4) | TV76 |
| I23 | 371 | `real-home` last, so it covers every step | Kept | TV16 |
| I24 | 13, 62–65 | `--warm` is fast and not a gate | Kept as legacy (D16) | TV72 |

### 10. Alternatives rejected

A1–A10 and A19–A22 are in the ADR. Design-level ones:

- A11. Include the selector's source in the test crate with `#[path]`. Changes how nested modules resolve and compiles the code twice under different lint exposure.
- A12. Give `xtask` a library target so tests can call functions. Adds a second registry file that every builder would touch.
- A13. Parse only the `test result:` lines, as today. Cannot name tests or notice a binary that never reported.
- A14. Skip a second `cargo test --no-run` pass and take executables from the `Running` lines. Two packages with the same test file name would collide.
- A15. Compare the real home by content hash. Reads files the gate has no reason to read.
- A16. Extend `real-home` to agent CLI directories. They change constantly on a host that runs agents; the step would always fail.
- A17. Use the lease for ordinary `cargo` commands through a wrapper. Not enforceable, and the owner chose measured and gating runs only.
- A18. Run static steps in parallel with the suite. Saves time and contaminates every timing.

### 11. The interface the builders share

The tests are written before the implementation and by other people, so the names below are fixed here. Anything not listed is the implementer's choice, and a test must not assert it.

Variables the gate defines:

| Variable | Set by | Meaning |
|---|---|---|
| `XTASK_GATE_WITNESS_DIR` | the gate, for the suite | the witness test writes `witness.txt` there; unset, it does nothing and passes |
| `XTASK_GATE_JUDGE_ID` | `gate.sh` | the judge identity (D27) |
| `XTASK_GATE_LEASE_DIR` | tests | directory of the lease files; a run that used it cannot qualify |
| `XTASK_GATE_LEASE_TOKEN` | `gate lease exec`, for its children | the holder's token |

`witness.txt` is lines of `key=value`: `schema=1`, `home=<HOME as the test sees it>`, `global_config_redirect=set|unset`, `path_first=<first PATH entry>`, and one `orch_var=<NAME>` per `ORCH_*` or `ORCHESTRY_*` variable present. The witness test uses `std` only, so the gate tests plant the same source file in a miniature workspace.

Lease files, in `/tmp` or in `XTASK_GATE_LEASE_DIR`: `r-orch-gate.lease` (the lock), `r-orch-gate.turnstile`, `r-orch-gate.holder` (diagnostic record).

`target/gate-result.txt` keeps its existing lines (`verdict:`, `commit:`, `tree:`, `dirty:`, `moved:`, `mode:`, `started:`, `finished:`, then the table). The value of `verdict:` starts with one of `IN PROGRESS`, `PASSED`, `FAILED`, `ENV-LIMITED`, `REFUSED`, `INTERRUPTED`; a complete tier appends ` (tier <name>)`, a partial run appends ` (part <name>)`. Added lines:

| Line | Values |
|---|---|
| `tier:` | `fast`, `pr`, `full` |
| `part:` | `suite`, `static`, or `-` for a complete tier |
| `run-dir:` | path of this run's directory under `target/gate-runs/` |
| `target:` | `cold`, `reused`, `reset: <reason>`, `kept (<reason>)`, or `developer (not a gate)` |
| `lease:` | `exclusive`, `shared`, `inherited`, `none: <reason>`, `lost` |
| `foreign-build-activity:` | `yes`, `no`, `unavailable` |
| `real-home-coverage:` | `complete`, `partial`, or `-` when the step did not run |
| `judge-source-id:` | the identity, or `absent` |
| `qualifying:` | `yes`, or `no: <reasons>` |

Reset reasons: `no record`, `record unreadable`, `another worktree`, `toolchain changed`, `content changed without a newer modification time`, `previous build did not finish`. A reason says why a reset is due. The reset is carried out, and the reason reported, only when the cessation of the previous use's writers is established (D32); otherwise the run is refused. Whether an existing target has a previous use is decided by affirmative provenance, not by the absence of a known gate use (D33; sixth amendment, which withdraws the earlier wording "whose content no gate use is known to have produced"). A target that is affirmatively established never to have been used by a gate, and that holds a closed controlled plant (TV13), has no previous use: D14 and D15 apply to it as before, and `reset: no record` is reported as before. A target whose last gate use is closed by established cessation is a separate case, under D32; no marker, token or record establishes that cessation by itself. A target that exists and whose history is missing, unreadable, corrupt, incomplete or otherwise unresolved is refused, warm or cold: `no record` and `record unreadable` say why a reset would be due and are not provenance. The absence of a marker, a directory that was absent or recreated, the cooperative lease, a missing process id and an operator's acknowledgement establish no provenance. Until the durable provenance of P5 exists and is reviewed, never-used status cannot be established, so a `target/gate` that exists at the start of `full` is refused and TV13's deletion is unmet (section 12). A target that does not exist is created and reported as before; its absence is not provenance. `previous build did not finish` is therefore reported only after that cessation was established, never for a marker alone (D35). The wording of the refusal for unresolved writers is not fixed here; the frozen C tests match `warm target in use`, a reason and the writer's process id for the cases they have (section 12, RS1 and RS2), and any further fixed substring is added with C's next owned edit. Eighth amendment (D43, D45, D46): a reason is reported, and the reset carried out, when the run holds the lease and the lock of the use marker and the structural check passes. A target whose history is missing, unreadable, corrupt or incomplete is reset with `no record` or `record unreadable`; it is not refused, and it is never reused. A `target/gate` that exists at the start of `full` is deleted. `previous build did not finish` is reported when a marker was found and its lock was granted. The refusals that remain are a marker whose lock is not granted (the frozen C tests match `warm target in use` for it) and a failed structural check. The process ids that such a refusal prints come from the marker and are a diagnostic only. Ninth amendment (D42, D45, D46): three more refusals remain: a run started without the configured lease; a marker where the recovery after the death of a holder is not shown; and a state file that is not a regular file of the gate's account. The refusal for a marker names its absolute path, gives the marker's diagnostics as not validated or as `unavailable`, says that the target is in use or that an earlier use did not finish, gives a read-only hint for finding the processes that hold the file, and says not to remove `target/` while one of them is alive. The fixed strings are P7's.

Kept target (sixth amendment; D34). A run that ends with the cessation of its writers unresolved writes `target: kept (<reason>)` and `qualifying: no: <reasons>`, where the reasons include the unresolved cessation. Both are shown in the summary of every tier, `fast` included. Step verdicts that were observed may stand in the table; they never make the run qualifying. A later run that is refused because of that earlier use names the earlier run's identity and end time where validated diagnostics supply them, and says `unavailable` where they do not; it invents no identity, takes no marker as authority and does not count the disclosure as cessation. The value of `verdict:` and the exit status of a run that kept its target, the fixed text of `<reason>`, and whether the start-of-run value of `target:` is shown beside `kept` are not fixed here: they are task F's interface obligation, reviewed before C asserts them. Eighth amendment (D46): a target is kept when the run's own use was not finished: a directly started process had not exited when the teardown bound ended, the lease was lost, or the marker's path no longer named the file the holder had locked. A normal finish and a failed compilation with every directly started process reaped do not keep the target. Ninth amendment (D44, D46): a target is also kept, and the run does not qualify, when an operation on the target or on its state failed after the target was changed, or when the holder of an inherited lease was gone at the finish.

Step details that tests match by substring: `no test executed`, `not evaluated`, `inconsistent inventory`, `incomplete inventory`, `witness missing`, `witness mismatch`, `not available yet`, `not a gate`, `unchanged`, `partial`, `created`. A refusal prints `REFUSED:` and its reason; for D26 the reason starts with `inherited variable` and lists the names.

Inventory file: one line per test, tab-separated `kind`, `package`, `target`, `test`, `status`, sorted bytewise. `kind` is cargo's target kind (`lib`, `bin`, `test`, `example`, `bench`) or `doc`. `status` is `ok`, `failed` or `ignored`. For `gate inventory`, `--executables` takes the JSON lines that `cargo test --no-run --message-format=json` prints; the command exits 0 when the log is accepted and 1 with the reason otherwise.

Evidence directory: `result.txt`, `steps/` (one log per step), `inventory.tsv`, `environment.txt` (names only), `tools.txt`, and `MANIFEST`, which lists `<blob id>  <path>` for every other file, sorted by path. The digest a pull request states is the blob id of `MANIFEST`. Blob ids detect a file changed after the fact; like the rest of the evidence they do not resist a producer who rewrites it (ADR, Consequences).

Selection output is the JSON of section 5 with `schema` 1.

**C resources and helper exits.** The miniature tests of task C discover the already installed pinned toolchain and the native `rustup` from the invoking Cargo, tool-home and `PATH` locations, then provision private, credential-free Cargo and Rustup homes and proxy-first tool `PATH`s for their children. A missing exported `CARGO_HOME` or `RUSTUP_HOME` is resolved from the invoking tool location or the pre-sentinel `HOME` convention; an explicit resource override is authoritative and is never replaced by a fallback. No `GATE_CONTRACT_RESOURCES` variable is required, and the gate neither sets nor advertises one. The tests do not install anything, copy host configuration or credentials, extend the evidence allowlist, or bypass the empty-`RUSTUP_HOME` test (TV6) by calling the toolchain directly. A failure to discover or provision resources is reported as a failure, never skipped. Task C owns the fixture implementation and the default-workflow and TV6 tests; task F owns the propagation of D8. The seven names that `environment.txt` may record as set stay `HOME`, `PATH`, `CARGO_HOME`, `RUSTUP_HOME`, `RUSTUP_TOOLCHAIN`, `CARGO_TARGET_DIR` and `XTASK_GATE_WITNESS_DIR`; controls that a test applies to its own private children are not part of that record.

`gate evidence verify` exits 0 when it accepts the evidence, 1 with the reason when it rejects the evidence or the expected-commit inputs (corrupt, incomplete, unreadable or nonqualifying), and 2 on a command-line usage error. A nonqualifying export is a rejection (1) for the verifier; exit 3 belongs to a producer run or export that succeeded but does not qualify. Verification takes no lease and runs no tier. A diagnostic names the rejected file, field, step or predicate: a mutated step status names that step and `status`, a mutated step exit names that step and `exit`, and a moved head may be named `head-end` or `moved`. No other exact wording is fixed. This clarifies a point the earlier text left open (this section states exits only for `gate inventory`). F0's exit 2 `not available yet` is dispatch evidence at the seam, not the rejection oracle.

### 12. Staging amendments after the seam commit

This section records decisions taken after the design froze at v2 and F0 was committed. It does not remove or relax a requirement, a decision of the ADR or a vector; it adds stage and detail to TV61–TV64 and TV72, corrects two "Verify" cells, and says when each obligation is executed and in what order the host runs the work. Every row is an obligation. Nothing here says that a protection works, that a tier is valid evidence or that any timing is met; those are shown only by executed tests and real runs.

**F0, the state of the seam.** F0 is one local commit, `12c263bc8e43df6bdf05efa770876ccd6eabc199` (tree `07df11a462b7259eb7f23dc2225dff1d7a4ad847`), whose parent is the frozen v2 design `e96803e50c2815100e96ee55b439f392b0b5d2b4`. It adds three files and 353 lines: `xtask/src/main.rs` (+9), `xtask/src/gate.rs` (+178) and `xtask/src/gate_selection.rs` (+166). It is not in a pull request.

- Implemented: the `gate` subcommand with the argument shapes of section 1; the selector types and signatures of section 8 (`Change`, `Class`, `Mode`, `Format`, `SelectArgs`, `Reason`, `Selection`); `gate inventory --exit` as an `i32` that defaults to 0; the trailing `lease exec` argument vector, which is never started; no shared-lease flag.
- Behaviour: every tier, `--plan`, `gate inventory`, `gate evidence verify` and `gate lease …` print `not available yet` and exit 2. `gate select` prints the schema-1 result with mode `all`, no packages and one `error` reason, and reads no fixture file. `--help` exits 0 and says which tier is the merge condition and which is the default.
- Targeted verification, run by F0's producer and retained, not repeated by anyone else: `cargo test -p xtask` (64 unit and 28 `client_boundary` tests passed, none failed or ignored), `cargo xtask crate-graph`, `cargo fmt --all --check`, and 18 checks of the built binary's exit codes. A reviewer then compared the committed bytes with the handoff statically.
- Not run: clippy, any gate, any CI run, the full workspace suite, a measurement. F0 is not F and certifies nothing.
- Synthetic fixture for the evidence tests: the F0 handoff supplies a field grammar and a recipe that builds a complete, explicitly synthetic evidence bundle and a miniature repository. It is a test input. It is never evidence of a real qualifying run and never replaces the real run of PR 1.

**Where the vectors stand against F0.** Against F0, every test that expects success is red because the command answers exit 2, and the selector's per-path reasons are red because the stub gives one `error` reason. That red result shows the tests compile and the seam answers; it does not show that any planted negative reaches its own oracle. Two results are therefore recorded separately: the F0 red result, and, once F exists, the exact planted-failure reason of each negative case together with its matching positive control. A generic non-zero exit never counts as protection evidence. A positive control must return 0 before its negatives count (TV40; TV47's matching case). No test is ignored or weakened to turn it green.

**Staged to PR 2: TV61, TV62 and the shared-fast case of RS1.**

- Why: in PR 1 `fast` is unavailable (section 2), `gate lease exec` takes the exclusive lease, and no shared acquisition command is specified. A fixture that holds a shared kernel lock itself would test the kernel, not the gate's admission and fairness. No `--shared` flag is added to fill the gap.
- Required in PR 2, with `fast` as the real shared requester: TV61 (two shared requesters both acquire), TV62 (a shared holder, a queued exclusive waiter and a new shared requester, each observed through a handshake; the newcomer runs only after the exclusive waiter completes) and RS1's concurrent warm-target case with two `fast` runs. A sleep, a fixture's own shared lock, an ignored test or a waiver does not satisfy them. PR 2 is not accepted without them.
- Required in PR 1 regardless: the warm and cold target is protected by a single writer, tested through the entries PR 1 has (exclusive and inherited holders). The test must make two requests contend on the same target in a way the host lease does not serialize; two requests that the host lease alone orders prove nothing about the target lock.
- This is a staging decision, not a waiver. The frozen spec and ADR are not rewritten; where their wording lets TV61 or TV62 read as PR 1 work, this section governs the order.
- The gate's TV63 (the holder is killed and the lease is free at once) and a measurement supervisor's guardian that keeps a lease through its own teardown are different contracts. Neither stands in for the other.

**Obligations of PR 1, from the resilience, security and release readiness checks.** Test files are those of task C; the implementation is task F's. Each case uses a disposable miniature workspace, a private home and lease directory, fake commands and short bounds, and never the real home, the host lease or a real agent CLI.

| Id | Obligation | Required test |
|---|---|---|
| RS1 | A warm target has one writer. A second run waits or refuses (`warm target in use`) and never resets the target under the first. The per-target lock lives outside `target/gate-warm` and is held from marker to record. Eighth amendment: the per-target lock is the lock of the use marker (D43). Ninth amendment (D43, D44): the lock belongs to the open file description and is ended only by closing. After it is granted the holder checks that the marker's path still names the locked file, and refuses if it does not. A run that waited on a marker which was then removed and created again does not proceed beside the holder of the new file (RC19) | Two runs contend on one target (PR 1: through the available entries; the shared-fast case is PR 2, above) |
| RS2 | A hard-killed gate may leave build processes writing into its target. The next run does not delete or reuse a warm or cold target while the previous process tree lives; it refuses and names the process ids (sending no signal) or waits for a bounded time. Fifth amendment (K-3, D34): a wait that ends without independently established cessation ends in the same refusal, with the target unchanged; the recorded process ids being gone after the wait is not enough. Sixth amendment (D33, D36): the next run does not need to know of that tree to refuse. An existing target whose history is unknown is refused, and for the cold target that is every `target/gate` present at the start of `full` until P5 exists (RC11). Eighth amendment (D42, D46): the next run refuses while the lock of the use marker is not granted, which is while a process that the killed gate started directly still holds its description; it prints the marker's process ids as a diagnostic and signals nothing. Once the lock is granted it resets or deletes. The clause of the sixth amendment that every existing target of unknown history is refused is superseded (RC11). Ninth amendment (D42, D43): the reset after the grant needs the recovery to be shown there (RC18). A `target/` that an operator removes while such a process is alive is not seen by the next run; that is the disclosed residual of RC14 | SIGKILL the gate during a warm build and during a `full` build with a live child, then start the next run |
| RS3 | The warm record is written to a temporary file and renamed, before the marker is removed. A truncated record reads as `record unreadable`; a file missing from the record counts as changed. Sixth amendment (D33): `record unreadable` is the reason a reset would be due; the reset is carried out only on affirmative provenance, and a target with an unreadable, truncated or incomplete record is refused without it (RC11). Eighth amendment (D43, D44): the order stands. A truncated, unreadable or incomplete record leads to a reset and never to a reuse; it is not refused. A holder that dies after the rename and before the marker is removed leaves the marker, and the next run resets (RC16). Ninth amendment (D43, D44): a record is complete only if it cannot be a truncated one and covers the exact set of source files (RC20). The temporary file, the rename and the directory are synchronized before the marker is removed. A failed publication is reported, publishes nothing and leaves the marker (RC22) | A fault after the record and before the marker is removed; a truncated record; a missing entry |
| RS5, INV-T | Every wait the gate performs is bounded: the lease wait, the wait for children after a signal, and the wait for the build tree to finish. On INT, TERM or HUP the whole attributable descendant set is stopped within a bounded grace period, including `setsid` and `process_group(0)` members and a child that ignores TERM (escalated to KILL). The result is `INTERRUPTED`, listing survivors, never `PASSED`; no warm record is written while a build process survives; the lease is released. Fifth amendment (D32, D35, D36, D38): no warm record is written and no target is removed unless cessation is independently established, which is more than no known build process surviving; the grace period has no number yet. Sixth amendment (D38): the bounds of this row and of D34 are listed under P4, and none of them has a value. Eighth amendment (D45–D47): the set that is stopped and awaited is the processes the gate started directly, a TERM-ignoring one included (escalated to KILL through the gate's handle), and the process groups the gate created for them. A `setsid` member or any other descendant the gate did not start is not required to be stopped or shown stopped (D41). No warm record is written while a directly started process has not been reaped. The bounds are those of D47. Ninth amendment (D45, D47): a group is signalled only before its leader is reaped. The obligation also covers the wait for the marker's lock at admission (SR-8). The removal of a target and the publication are named work that needs a bound or a recorded decision | TV64 plus a TERM-ignoring child and a `setsid` grandchild. Eighth amendment: the `setsid` grandchild is no longer required to be stopped (C1 as restated in the eighth-amendment record) |
| RS6 | TV63 is meaningful only if the holder has live descendants when it dies and they do not keep the lease. | TV63 with live descendants |
| RS7 | `lease: inherited` counts only while a live holder holds the exclusive lock and the token matches. A stale holder record, or a token carried by an orphaned child, grants nothing; the gate takes the lease normally. Ninth amendment (D42): the same check is made again at the finish of a use. If the holder is gone then, the use is not finished, no record is published and the run does not qualify (RC23). | `lease exec` killed while its child gate holds the token (also TV67) |
| RS4, RS8, RS10 | Retained follow-ups, not part of PR 1 acceptance: an edit during the build that is reverted with an old modification time resets the next run (RS4); `lease exec` with a detached descendant delays or reports release (RS8); an orphaned test binary counts as foreign build activity (RS10). | Named when taken up |
| RS9 | Verified on each real host before anything relies on the lease: on Linux two sessions resolve the same device and inode for the lease file (no per-service private `/tmp`); on macOS the `/tmp` symlink's parent is not refused while a symbolic link as the lock file still is (TV66). | A check on each host |
| ENV-REFUSE | TV17 extended: each old-reader opt-in alone and together, the blessing, stress and index knobs, an unknown name and an empty value refuse before the lease and the suite, and a secret canary never appears in output or evidence; all session names together proceed; an invalid-UTF-8 name is refused where the OS allows it. | TV17 and extensions |
| JUDGE-PATHS | The judge identity is the same from working files and from the commit, for names with spaces, tabs, newlines, quotes, backslashes, a leading dash and non-UTF-8 bytes; added, deleted, renamed, tracked-but-ignored and untracked inputs change it; a hashing or enumeration failure never gives a trusted stamp. No path reaches a shell. | TV19 and TV47 extended |
| JUDGE-OWNERSHIP, BOOT-OWNER | Symbolic links at `target`, `target/gate-xtask` or the stamp, special files and an inherited target are refused before any deletion or build, with an outside canary untouched; two bootstraps in one worktree do not interleave deletion and execution. | TV19 extended |
| BOOT-PATH, BOOT-INT, BOOT-RACE | The hostile-name identity above; a build that fails, receives INT or TERM, or is killed before the stamp is published leaves no trusted stamp; a source change during the build cannot publish a stamp for different bytes. | Named cases of TV19 |
| EVIDENCE-INTEGRITY | Changed exported bytes, an absent or wrong judge identity, malformed, duplicate or traversing manifest paths, symbolic-link entries, and missing or extra files are rejected before any entry is followed. | TV41, TV47 and extensions |
| EVIDENCE-REDACTION | Canaries for a password, a prompt, a token and path strings (also in escaped forms) are absent from the exported copy, which is redacted before it is hashed. | TV17, TV46 |
| LEASE-FILES | The no-follow, mode and ownership checks apply to the lock, the turnstile and the holder record. A foreign-owned file is a refusal, never unlinked and never replaced by another lease. TV66's foreign-owner case needs a disposable ownership fixture or a reviewed boundary seam; an unprivileged test cannot create one, and a permission error is not a refusal. It is not silently skipped. | TV60, TV63, TV65–TV67 |

The ordering these obligations imply for the warm target (D30 as amended by D35): take the per-target lock; write the marker; capture the identities; build; establish, within a bounded wait, that every writer of this use has ceased (D33: by the observation of the reviewed boundary, not by a list of process ids, end of file or the wait itself); take the end time; write the record by temporary file and rename; remove the marker; release the lock. If cessation is not established when the wait ends, no record is written, the marker stays and the target is not touched again (D34). If the marker cannot be written, nothing builds. The earlier wording of this step, "wait, bounded, until no process of the build tree is alive", is replaced: a gate cannot conclude that from the processes it can see. Eighth amendment: the order is that of D44. “Establish that every writer of this use has ceased” is replaced by “reap every directly started process, with the lease and the marker's lock held”. Ninth amendment: D44 also says what is synchronized to stable storage before the target is changed and before the marker is removed, and that the lock is closed and never unlocked.

An internal suite deadline is optional. If one is added it can only fail the run (`FAIL: suite deadline exceeded`), never pass it and never mark it `ENV-LIMITED`, and it is a safety cap, not a timing waiver.

**Evidence-fixture rules.** TV41 corrupts a log and leaves the manifest stale on purpose. Every other semantic case (TV42–TV45, TV47) starts from a fresh copy of the positive, changes one condition, and regenerates every affected manifest entry and the manifest's digest, while the independently supplied expected commit, source identity and judge identity stay correct unless one of them is the subject of the case. Wrong digest or wrong commit cannot stand in for the judge case, and the reverse. Several rows of TV43–TV45 need one case per field. The `status` and `exit` fields of a step are changed separately when a case claims to test one of them. For inherited-lease cases the inherited positive is established first. TV46 uses an actual otherwise-successful partial miniature run, never the synthetic bundle.

**Inventory and ordering cases that are required in addition to TV7–TV11.**

- `merged_child_output_cannot_inflate_passing_inventory`: one real passing test, a child-written `test forged … ok` line outside a `failures:` block, summary `1 passed`, exit 0: rejected as `inconsistent inventory`; the clean control is accepted.
- `split_result_line_cannot_be_accepted_as_complete_inventory`: a real result line split by child bytes, summary intact: rejected as `inconsistent inventory`. A mapped executable without its completed summary is rejected separately as `incomplete inventory`. Fake lines inside a `failures:` block stay ignored (TV11).
- `selected_packages_build_current_cli_before_infra_path_exec` (D31 as amended by D40; corrected by the sixth amendment): a disposable two-package workspace named `orch-cli` and `orch-infra` with no dependency between them; the CLI has an `orch` binary and an integration-test target, and the infra test runs `target/debug/orch` and asserts a source marker. The evidence is the order of commands that the gate itself sets for a selection of both packages (D40, H2): run on an empty target and again after the marker changes, that sequence starts the current binary both times, on macOS and on native Linux. A pass of one hand-written cargo invocation naming both packages with `-p` does not show what the gate does and is not this obligation; the earlier wording that prescribed it is withdrawn. The selector table proves neither build order nor binary freshness. The real `concurrent_index` test is run in isolation later, against the integrated selection. Both are due; neither has run, and this amendment launches no probe.
- R4: every test whose outcome differs between the ordinary and the folded run is diagnosed by running it alone in both environments; failures are kept; a later green never replaces the first red.
- The aggregate cost of the new test files stays inside the budget of section 8 and is measured, not assumed.

**Daemon-harness test.** The intermittent `daemon_harness_hermetic` failure (F7) has a hypothesis, not a reproduction or a fix: a deterministic `request.cancel` fence while the held spawn stays parked, rather than an expectation of a successful response during teardown. A test-only repair is a recommended follow-up. It keeps the scratch-lifetime, cleanup and `StopIncomplete` assertions and the original failure evidence, and is not a speedup or a passing baseline.

**Order of work on the host.** One heavy build, test or probe per host at a time, so the pre-implementation wave is a pipeline whose ordering is a host-resource exclusion, not a data dependency.

1. Author, in parallel and in disjoint paths, each in its own worktree and branch from F0: C (the seven test files of section 8), G (`xtask/src/gate_selection.rs` and `xtask/src/gate_selection/**`), H (`xtask/tests/gate_selection.rs`) and this plan. Authors use static checks only: no cargo, build, test or probe. Their handoffs are provisional and are not executable readiness.
2. Validate, one after another: C, then G, then H. Each owner may repair only its own scope while validating, keeps every failed attempt and freezes its final commit. Every worktree has its own target; none is shared. Validation is bounded, targeted work, not a measurement. If a fixture cannot be run without an uncontained process tree, validation stops and says so.
3. Review frozen commits: C's code review follows C's validation and may overlap G's and H's validation; the G and H review follows both and includes this plan. Reviewers run no builds or probes in this wave; they read the retained execution evidence and name any further check that is needed.
4. F-SIGNAL-SEAM runs after H's validation. Security and resilience then review the frozen C, G and H sources and the probe's bytes and evidence. A checkpoint reads the actual verdicts, commit identities and validation records, not task statuses, and then schedules only concrete fixes or rechecks. An edit after validation is a new identity and gets a delta review.

**Held work.** The following are not ready, and listing them is not a promise of when they will be.

- **D, the measured baseline (task D).** Seventh amendment: this entry gives the earlier condition; the owner has since released D as a simple measurement without such a supervisor, and the seventh-amendment record below gives the current state. It waits for a measurement-only supervisor that has been reviewed independently: a lease bridge on the gate's lock path, containment that also reaches detached and re-parented processes (unknown attribution is an incomplete teardown and no measurement, and no unrelated process is ever signalled), a termination ladder, loss of the supervisor, resource stops, a telemetry list declared before measuring (thermal pressure is required, and no required item is relaxed after a failure), durable logs, and a dry run on each platform used. The first candidate was reviewed by release engineering, security and resilience and was blocked by each; its ownership, lease and containment defects are open. No baseline measurement, full suite, gate or benchmark has run. Native Linux access, durable evidence transfer and routing are unassigned. An ordinary CI result does not stand in for native macOS acceptance; the report names which platform did not run.
- **F, the folded gate.** It waits for C's executable red evidence in both phases above, the actual baseline of D, the applicable challenge dispositions and F-SIGNAL-SEAM. Eighth amendment: see the eighth-amendment record below for what F now waits for.
- **F-SIGNAL-SEAM.** Rust's `std` has no safe signal-handler registration, so INT and TERM handling, a lease that outlives its direct holder until teardown, and stopping the whole owned tree are not delivered by Drop guards or `Child::kill`. A no-manifest mechanism is acceptable only if a bounded disposable probe, with private fixtures and independent cleanup, shows direct-holder INT and TERM, the lease's lifetime through teardown and teardown of the whole owned tree. Failing to show that is a valid block, not permission for a dependency or an unsafe workaround; a manifest or dependency exception needs an explicit, recorded scope decision. Section 8's statement that `xtask/Cargo.toml` does not change stands until such a decision exists. Eighth amendment: “stopping the whole owned tree” is no longer part of this seam; the processes to stop are those the gate started directly (D45). The seam is still open (P2).

**Amendments after the C repair and the G and H validation.** Like the rest of this section, every item is a stage record or an obligation. None says that a protection works, that a selector is accepted, that a tier is valid evidence or that any timing is met. No requirement, vector or decision of the ADR is removed or relaxed. No independent acceptance of C, G or H exists.

*Verification states.* Four results have been conflated in earlier wording and are kept apart from here on. A result of one state never stands in for another.

| State | What it is | Where it stands |
|---|---|---|
| F0 unavailable | A test run against the seam: every tier answers exit 2 `not available yet`, and the selector stub gives one `error` reason. It shows that the tests compile and dispatch, and nothing about any protection | Task C as first frozen (`f057a481a9d442e0189b33a099fa97e1a9c2d411`): a staged sweep of 93 executions, 15 pass and 78 fail, as recorded by its producer. Task H (`6c518360cb09dbc29751c3a3c269a2c148d183c7`): 34 outer tests, 1 pass and 33 fail. Retained; not repeated for the repaired C |
| Fixture control | A control of a test's own helper (raw output capture, Cargo argument recognition, installed-tool provisioning, the witness test) or a mutant of that helper | Repaired C (`412523136b3e5ab4b8efdb7146747637f28ae5fe`, tree `94bde8f0913ff16b9e053a1f8e035c7031797789`), on macOS only: 35 passes (five fixture behaviours, compiled into each of the seven test binaries); one default-provisioning control with `CARGO_HOME` and `RUSTUP_HOME` removed, passing; one explicit empty `RUSTUP_HOME` control, failing by design with no fallback; three fixture mutants, each failing as intended. These show the helpers behave. None shows a gate protection |
| Held scenario | A scenario that is not launched, or not credited, because the boundary needed to run or observe it safely does not exist | The five lifecycle scenarios of task C; the TV68 sampler cases; the proof that a manifest path is not opened before it is validated; every native Linux run; the Homebrew wrapper, `HOME/.rustup` and `CARGO_HOME/bin/rustup` branches of the provisioning discovery and the folded (D8) invocation of it |
| Implemented-F positive and mutation | A matching positive that returns 0, then one planted failure that fails for its own stated reason, against the implemented gate | None exists, because F is held. Every protection of sections 3 to 7 still needs it |

The repaired C has 119 tests by enumeration on macOS (15 bootstrap, 24 evidence, 15 inventory, 18 lease, 28 protections, 14 tiers, 5 witness); that is a list, not an execution.

*Status of C, G and H.* This replaces the earlier "authored, not executed" wording.

- **C.** The repaired commit above changes only the seven files of task C (+878/−234). The original reviewer's static delta review found the source repairs for the will-break and false-green defects in place: the mandatory resource variable is gone, the false green of the boot-interrupt case is fixed, the evidence-path, size and NUL vectors are isolated for regular files, and the attribution requirements are tightened. Open after that review, and not closed by it: the stop observation and survivor authority of INV-T (held); the open-before-validate proof; the Mac layouts and native Linux runs named above; the new target-path defect below; and TV68. The security and resilience delta reviews of the repaired commit have since reported; their dispositions are in the third amendment below. C is not accepted.
- **G** (`fddb1281e1b51ccfca721c84d6fe1edcd6ffff0f`, tree `da141cd84332915385e15dbb7873e2f6947072ad`, five selector files). Its producer's targeted run: 17 inline tests pass; with the selector body reverted to the F0 stub the same tests compile and 6 fail; 70 child commands (57 selector invocations, 54 exiting 0 and 3 exiting 2 as designed) met their expected assertions; `clippy`, `rustfmt` and `crate-graph` on its scope passed. These are runtime assertions of a producer, not R5 or R6 acceptance.
- **H** (`6c518360cb09dbc29751c3a3c269a2c148d183c7`, tree `8bf9c0cf67eea19e8c5db9014730c245e15e8732`, one file, 34 outer tests). Against F0, 1 passes (the half-pair usage case) and 33 fail: 19 on the mode, 6 on a missing path or class, 1 on the GitHub output, 7 because the stub's unavailable reason is rejected. H does not treat the stub's select-everything answer as a pass, so the earlier statement that the select-everything rows pass against the stub is wrong and is corrected in the task table. Loop cases stop at their first failed assertion; later sub-cases have not run.
- **Due for G and H, none run:** H against G (macOS and native Linux); a real-Cargo miniature with a member-to-member path dependency, which is the only way the path-dependency branch of the graph reader executes, and one real `gate select` on a single-crate diff of this repository; the two-marker `selected_packages_build_current_cli_before_infra_path_exec` probe on both platforms; the real `concurrent_index` test in isolation against the integrated selection; and a cleanup in H's fixtures that cannot panic, in H's next edit. Selection, review of the frozen commits and integration are still separate steps; none of the above is accepted.

*N1: the selected target is compared by identity, not by spelling.* Section 4 specifies `CARGO_TARGET_DIR` as `target/gate-warm` or `target/gate`, relative, and an absolute spelling is as legitimate (on macOS a temporary directory may be reached through a symbolic link). The repaired C compares the exact string that the boundary reports with one canonical path, so a correct F that sets the relative value fails before any single-writer assertion. A correction is due in C before PR 1: resolve the reported value against the gate child's working directory, then compare filesystem identity or canonical paths, with an owned-directory positive control and a negative control. F is not required to emit an absolute canonical spelling. The corrected C returns to the original reviewer. The correction is in C `373ea896c3d6149fa5c9c43fc12f22228d57033c` and is accepted by a static reading only: its eight target controls are authored and have not been compiled or run, and the canonicalisation is a metadata-only observation (see the disposition below), not confinement before resolution. (That was the state at the fourth amendment. The eight controls have run since; see the fifth amendment below.)

*TV68 and the `ps` and load observations.* Plan §6 names the commands and observations of the sampler. It does not define an interception interface: an implementation may call absolute tools, and C may not assume that a `PATH` stub is taken. The TV68 cases that inject a foreign `cargo` process or an unavailable load reading through `PATH` stubs are therefore not contractual. Comments in the test source that call them conditional do not stop them from running in every default `cargo test`; they are unmet, not skipped. Before PR 1, the owners of C and F replace the assumption with behaviour that the contract fixes, internal fault tests of F's parser and sampler (including Git error propagation, `ps` output and error parsing, and the load reading on each OS: `sysctl` failure on macOS, `/proc/loadavg` on Linux), plus a native observation, and keep the independent negative controls. No ignored test, availability-only pass, public hook or allowlist extension is accepted in their place.

*Signal, lifecycle and cleanup: the hold stands.* F-SIGNAL-SEAM and the five lifecycle scenarios stay held for these reasons, which no change so far removes.

- Ownership and signal authority (review id FS1) have not been established: a descendant can fork, create a new session and be re-parented between observations, and a process id seen once is not an identity that a later signal may rely on. Unknown ownership cannot authorize a signal, a removal, reset or reuse of a target, a completed D30 record, or a claim of whole-tree teardown.
- End of file on a fixture's channel is not death and not cleanup authority (review id FS2). A fixture needs an independently reviewed lifecycle and cleanup boundary and stronger survivor observations before the five scenarios launch. Self-bounded workers and end of file may help a diagnosis; they do not certify INV-T, TV63 or TV64.
- RS5 and INV-T stay as written in the table above.
- Disclosing a residual process and resetting the same target (the resilience reviewer's proposal, SR-4) is not adopted as closure. A disclosure does not stop a writer, and resetting a target does not stop that writer from writing into the reset tree. This is a hold on operations that cannot be proved safe, not a new fencing scheme. A viable boundary and its acceptance by the specialist reviewers are still required. No dedicated account, privilege, launchd job, kernel containment or speculative replacement is authorized here.
- Three things are different and none stands in for another. TV63 (RS6): the actual sole holder of the gate's lease is killed with SIGKILL while it has live descendants, and the kernel releases the lease at once. INV-T and TV64 (RS5): a handled INT, TERM or HUP meets the bounded teardown and publication contract. The measurement guardian of the held baseline task (D) holds a lease through its own teardown, which is another contract. A helper must not quietly change which process is the holder, and the guardian's retention substitutes for neither. The runtime owner and topology are unresolved and held. This plan invents no runtime.

*D31, broader coupling (pending, PR 2).* The selector as frozen at G adds `orch-infra` only when `orch-cli` itself changed. A change in a crate that `orch-cli` depends on (for example the daemon, the engine, the client, the protocol or the terminal interface) selects `orch-cli` through the normal closure and does not select `orch-infra`, so `fast` would skip `concurrent_index`, whose subject is the daemon behind the `orch` binary it starts. The lead's decision is the broader intent: after the normal closure, if the selection contains `orch-cli` and not `orch-infra`, add `orch-infra` with a `coupled` reason and do not add its dependents. The case where `orch-infra` itself changes (its normal closure, with no `coupled` reason) and the exclusion of the extra dependent sentinel stay. TV38 gains a case for a crate that `orch-cli` depends on and `orch-infra` does not: `orch-cli` and `orch-infra` are selected, the second with a `coupled` reason. This is a decision about a correction that is still to be written and tested; neither G nor H implements or tests it now, and nothing here says the proposed change works. ADR 0013 decision 31 is narrower than this intent. Its text is not rewritten by this plan. A properly owned successor or amendment ADR must reconcile the two before or together with the implementation. The code change, the TV38 extension and the real-Cargo miniature are PR 2 obligations. (That record now exists as ADR 0014 D39 and D40, proposed; see the fifth amendment below.)

*Third amendment: the delta reviews of the repaired C, the recovery holds and the holder.* Like the rest of this section, every item is a stage record, a hold or an obligation. None is an implemented recovery, none changes an accepted decision of the ADR, a requirement or a vector, and none says that a protection works. No runtime, recovery mechanism or account is chosen here.

*Review dispositions at the repaired commit (`412523136b3e5ab4b8efdb7146747637f28ae5fe`).*

- **Security.** The hardening of the installed-tool discovery and of the fixture helpers is accepted as a static reading of the scoped delta only; no new exploitable defect was found in it. The block on FS2 remains: end of file on a channel or the direct child's reaping is not proof that its descendants have ceased, and the safe removal of scratch after a normal finish is unproved. FS1 and the earlier security findings S1–S5 also stand.
- **Resilience.** SR-1 (an expired worker no longer passes TV64), SR-3 (the gate-tier lease descriptor and a specific refusal) and SR-6 (nested runs are cleaned up through their own, unreaped handle) are met by a static reading of the source only. The lifecycle scenarios did not run, so none of the three has runtime credit. SR-2 (publication ordering), SR-4, SR-5 (end of file taken as exit before recovery), SR-7 (teardown independent of logging) and SR-8 stay held or unmet.
- **Source corrections in C `373ea896c3d6149fa5c9c43fc12f22228d57033c` (tree `c0345bb568699b62cdc513e04b5812da0a022faf`, parent `412523136b3e5ab4b8efdb7146747637f28ae5fe`): accepted by a static reading only.** The commit changes `xtask/tests/gate_lease.rs` and `xtask/tests/gate_witness.rs` and nothing else. The original code, security and resilience reviewers each read it; none ran anything. The eight selected-target controls (`gate_lease`) and the three scratch-retention controls (`gate_witness`) are authored; compilation and the discriminating mutation of each are not done as of this amendment, so nothing here is runtime evidence.
  - N1 (above): the selected target is compared by identity, not by spelling. Security accepts the canonicalisation as metadata-only: it can traverse external metadata before the final equality check and gives no content-read, enumeration, creation, mutation or cleanup authority over a reported path. It is not confinement before resolution, and no protection against a race by the same account is claimed.
  - SR-10: the resistant fixture worker no longer cleans up its detached leaf on an interrupt, so the TV64 interrupt rows cannot pass unless F stops a detached descendant, as the TERM and HUP rows already require. The discrimination can be shown only by the held lifecycle scenario. The filesystem controls cannot exercise it, so it has no safe executable control before the lifecycle seam exists.
  - G-1: the fixture retains its scratch while a test is unwinding or when an unresolved-child marker exists, and says so on standard error. Retention preserves evidence only. After a normal finish the scratch is still deleted without independent observation that any writer has ceased, which is FS2 and stays a block. It does not show that any writer is dead.

*Recovery holds K-1 to K-4.* These are holds on operations whose safety is not proved. They do not adopt a recovery mechanism, and they are not rewrites of D30.

| Id | Hold |
|---|---|
| K-1 | A handled interrupt alone does not authorize a completed D30 record, reuse of the target or removal of the cold target (see the cold-target paragraph below). Reuse stays conditional on independently established cessation of the writers and on the existing source-identity checks. TV64's expectation of `target: reused` on the `pr` tier cannot count as acceptance without that prerequisite. It is not weakened into a claim about the attributable set only, and it is not rewritten here. Resolving it operationally and reconciling D30 is a blocker before PR 1 |
| K-2 | A surviving marker, or the absence of the recorded process id, does not authorize resetting, removing or reusing the same target after the holder has died. No automatic recovery is released while ownership is unknown. A fresh-path quarantine, an operator acknowledgement, a dedicated account or any other recovery is neither adopted nor ruled out. The automatic-reset text of D30 and the recovery test (`reset: previous build did not finish`) need an owned reconciliation before implementation. (Corrected by the fifth amendment: an operator's acknowledgement alone does not establish cessation and authorizes nothing, D33; the reconciliation is D34 and D35) |
| K-3 | A bounded wait is not by itself acceptance. When the wait expires with live or unresolved writers, the run refuses and does not change the target. The absence of a recorded process id after the wait is not enough; authority that the writers have ceased remains the prerequisite. C's deliberately failing branch for the missing observation stays until a reviewed interface supplies it |
| K-4 | The hold covers normal completion where a surviving writer remains unresolved. A blanket exemption for a normal finish is rejected, because it would contradict the block on FS2. This does not say that every run under a shared account is impossible, and it does not require certifying arbitrary foreign activity. It restates that direct reaping or end of file is not proof of descendant cessation for the owned-work scenarios. F's boundary and D30's normal-completion behaviour are unproved |

*K-5, the holder of the lease.* The holder of the gate lease is the process the caller starts, which may have been replaced by `exec`, and it is the sole owner of the lease's file descriptor. No helper silently keeps that descriptor after the actual holder is killed with SIGKILL. A helper that outlives the holder must not change the target: the next run may already hold the lease. A signal from such a helper needs authority from a handle it has itself not reaped. TV63, the graceful INV-T teardown and a measurement guardian remain three distinct contracts.

*Cold-target removal under unresolved writers (TV64).* The removal of the cold target `target/gate` after a handled interrupt is a mutation of the target, like a warm reset, reuse or publication, and it falls under K-1 to K-4 in the same way. It is not authorized by any of: an interrupt that was handled, end of file on a channel, the absence of a recorded process id, the direct reaping of the child, a surviving or absent marker, or the arrival of a bounded wait. Each of those is evidence at most; none establishes that the writers have ceased. Authority for the removal is the independently established cessation of every writer of the target, by a means the reviewed contract names (K-3, K-4 and FS2). Where that is not established, the run refuses and does not remove, reset, reuse or publish the target, and says why. Leaving the cold target in place in that case does not break this hold; a cold target removed under a live writer, which the writer may then recreate so that the next cold run begins on a tree it believes is fresh, would break the rule that nothing passes on a stale artifact. This paragraph restates the hold. It does not choose how cessation is established, does not change the C oracle for TV64, and does not rewrite D30; the proper reconciliation of D30 by a successor or amendment decision (K-1 to K-4, the architect as named owner) includes this case. (It is D36 of ADR 0014, proposed.)

*RS5, the numeric grace, is unmet.* The plan says only "a bounded grace period", and no number is chosen here. The constants in C are fixture budgets, not a product limit, and no value is taken from them. Before PR 1 the future original owner of F and the release (see below) supplies a concrete supported value, the reviewers assess it, and C's observation and self-expiry budgets are derived from it, not the reverse. Every bound is an idle or per-stage bound. None is, or implies, a limit on the total lifetime of a worker or a run.

*Retained scratch.* Scratch directories that match `/tmp/gate-contract-*` are kept evidence; nothing removes them automatically. A future runbook must describe them and give cleanup guidance only after cessation of every writer has been independently established. This plan gives no cleanup command, and none was run.

*Future owners.* The architect is the named future owner of the reconciliation of D30 and D31 with ADR 0013, by a successor or amendment decision. The original owner of F and the release is the named owner of runtime feasibility and of the numeric RS5 grace. These are named responsibilities. No task was dispatched for either, and no feasibility is claimed. (The reconciliation has since been written as ADR 0014, proposed; the runtime feasibility and the numeric grace are still open. See the fifth amendment below.)

*Unchanged and unresolved.*

- C-HELP: F0's `--help` text still omits the merge condition (TV70). C-USAGE: `pr --warm` is answered with exit 2 `not available yet` and does not name `--warm` (TV72). Both are defects of the production code, owned by task F. The C tests that show them stay red until F; none is weakened.
- The intermittent `daemon_harness_hermetic` failure (F7) is unresolved. The retained triage contrasts an assertion that accepts only success with a legitimate diagnostic cancellation; the exact historical interleaving is not proved. No fix, new reproduction, load attribution or speedup is claimed.
- D (the measured baseline) stays blocked and F stays held: no measurement-only supervisor has passed review, no bridge is reused, and the actual baseline, the folded gate and the signal seam are not ready. No acceptance, timing or equivalence claim is made.
- `check` and `test` both stay required until the owner applies, and the lead verifies, the reviewed main-only change. The owner merges every pull request.

*Fifth amendment: D30 and D31 reconciled with the rulings (ADR 0014, proposed).* The holds above stopped the builders from implementing what the lead had ruled out, while section 4, section 6 and ADR 0013 still prescribed it. This amendment removes that contradiction. It carries rulings that were already made; it adds no mechanism, chooses no runtime and relaxes no requirement, vector or lifecycle case. Nothing was built, run, probed or measured for it. ADR 0014 is proposed: it awaits the independent security and resilience reviews of its exact commit and the lead's decision. Until then K-1 to K-5 and the broader coupling keep binding as the lead's rulings, and a rejection of ADR 0014 would not release them.

| Ruling | ADR 0014 | Operative text corrected |
|---|---|---|
| K-1: a handled interrupt authorizes no completed record, no reuse and no cold removal | D32, D35, D36 | sections 4 and 6; I5; TV64 |
| K-2: a marker or a missing process id authorizes no reset after the holder died; an operator's acknowledgement is not cessation | D33, D34, D35 | section 4; the reset reasons of section 11; TV15 |
| K-3: a bounded wait that ends without proof refuses and changes nothing | D34 | RS2, RS5 and the ordering paragraph above |
| K-4: no exemption for a normal finish; a failed compilation is covered as well | D32 | section 4; RC1–RC4 below |
| K-5: the holder is the process the caller started; no helper keeps the lease | D37 | section 6; TV63 |
| Cold-target removal is a change of the target (fourth amendment) | D36 | sections 4 and 6; I5; TV64 |
| The grace period of RS5 has no number | D38 | section 6; RS5 |
| Broader coupling: a selected `orch-cli` selects `orch-infra` | D39 | section 5; TV38 |
| The binary a test starts by path is built from the same tree first, in an order the gate sets | D40 | section 5 |

*Why recovery stays refused.* A wait can show that time passed and that the processes the gate could see are gone. A descendant that was re-parented is not among them, so the end of the wait leaves the question open, and an open question is treated as a live writer (D34). If the gate reset or reused the target then, a late write would land in a tree that the next record describes as clean. The outcome of an exhausted wait is therefore the refusal, and it is still the refusal on the next run and the one after: elapsed time, a process id that is gone, the state of the marker and a person's acknowledgement add no observation of the writers. The same reasoning holds at a normal finish. A passing suite says that the tests passed. It does not say that every process a test or a build script started has exited. So the gate publishes no record and removes no cold target at a normal finish either, unless cessation is established. This does not say that every run under a shared account leaves writers behind, and it does not ask the gate to certify other work of the account. It says that the gate may not assume that its own descendants are gone.

*Recovery cases RC1–RC10.* They add detail to TV13–TV15, TV63, TV64, RS2 and RS5. No vector number changes and no existing case is removed. "Established" means by the observation of D33; the other column entries are what happened, not proof. In every refused case the target's content and the marker are unchanged afterwards and no signal went to a process the gate could not attribute.

| Id | The earlier use ended by | Cessation of its writers | Must |
|---|---|---|---|
| RC1 | a normal finish | established | Warm: the record is published with the end time taken at that moment and the marker is removed; the next run on unchanged source reports `reused`. `full`: `target/gate` is removed |
| RC2 | a normal finish | not established: a descendant is unresolved | No record; the marker stays; `target/gate` is left; the result shows `target: kept (<reason>)` and `qualifying: no` with that reason, in every tier. The next run on that target is refused, and so is each later one, until cessation is established (then RC8) |
| RC3 | a failed compilation | established | The record is published; the next run on the same source reports `reused` |
| RC4 | a failed compilation | not established | As RC2 |
| RC5 | a handled INT, TERM or HUP, each | established within the grace period | `INTERRUPTED`; the lease is released; the warm record is published, or `target/gate` is removed; the next `pr` run reports `reused` |
| RC6 | a handled INT, TERM or HUP, each | not established: a TERM-resistant or detached descendant is unresolved when the wait ends | `INTERRUPTED`, the survivors and the unattributed listed; the lease is released; no record; `target/gate` is left; the result shows `target: kept (<reason>)` and `qualifying: no`; the next run is refused, and so is each later one, until cessation is established (then RC8) |
| RC7 | SIGKILL of the holder, with live descendants | not established | The lease is free at once (TV63). The next run is refused with a reason, not with exit 75; it names what it observed, and the earlier run's identity and end time where validated diagnostics supply them, otherwise `unavailable`. Each later run is refused until cessation is established (then RC8) |
| RC8 | any ending without established cessation, and so without a completed record: RC2, RC4, RC6 or RC7 | established afterwards, by D33's means | Warm: the next run resets, with `reset: previous build did not finish`. Cold: the next `full` run removes `target/gate` and builds from nothing. Never `reused`. Until then every later run is refused (RC9, RC10) |
| RC9 | any of the above, cessation not established, and then each of these alone: the bounded wait runs out; the recorded process id is no longer present; every channel is at end of file; the direct child was reaped; an operator acknowledges | still not established | Refused each time |
| RC10 | as RC9, and the refused run is started again, several times and after a delay | still not established | Refused each time; a refusal never decays into a reset or a reuse |
| RC11 | (no ending is known) an existing target whose history is unknown, each alone: a warm target with neither marker nor record; a record that is unreadable, truncated or corrupt; a marker or record that is incomplete; a `target/gate` present at the start of `full` with no reviewed provenance, after `--keep`, after a killed run or of unknown origin | cannot be known | Refused at the start (`REFUSED`, exit 1). Nothing is deleted, reset, reused, built or signalled. Not `reset: no record`, not `reset: record unreadable`, not `cold` |
| RC12 | (no gate use) an existing target affirmatively established never to have been used by a gate: the closed controlled plant of TV13 | no previous use | D14 and D15 as before: the cold plant is deleted and `full` fails on the failing test (TV13); a warm one reports `reset: no record`. Unmet until the provenance of P5 exists; not passing and not waived |
| RC13 | as RC11, and then each of these alone: the directory was absent earlier or was recreated; no marker is present; the lease is free; a recorded process id is no longer present; an operator acknowledges | still unknown | Refused each time |

The cases with "established" cannot be executed before a reviewed observation exists (prerequisite P1 below) and before P5's review of the trace (prerequisite P5 below). Seventh amendment: both are needed, for the reuse of RC1, RC3 and RC5, for RC8 and for the resets of TV14 and TV15. So they are held with the other lifecycle scenarios. They stay required. A gate that refuses in every case meets RC2, RC4, RC6, RC7, RC9 and RC10 and fails RC1, RC3, RC5 and RC8, and with them TV14, TV15, TV64, R3 and R12: PR 1 is not accepted on refusals alone. Sixth amendment: RC8 is generalized and RC11–RC13 are added by it; RC1, RC3 and RC5, where cessation is established before the record is completed, are unchanged. A gate that refuses in every case also meets RC11 and RC13 and fails RC12, and with it TV13. RC2, RC4 and RC6 hold in `fast`, `pr` and `full` alike: a run that kept its target qualifies in none of them. No vector number changes and no existing case is removed.

*Edits the frozen sources will need.* They are listed so that the reviewers and the owners can check them against the decisions. None is made here and none is authorized here: C stays frozen at `373ea896c3d6149fa5c9c43fc12f22228d57033c`, G at `fddb1281e1b51ccfca721c84d6fe1edcd6ffff0f` and H at `6c518360cb09dbc29751c3a3c269a2c148d183c7`. Each edit gives its file a new identity and a delta review by the original reviewers. No expected protection is removed by any of them.

- C1, `gate_lease.rs`, `direct_holder_int_term_hup_stop_term_resistant_and_detached_descendants` (TV64). The `full` rows assert that `target/gate` is gone after `INTERRUPTED`, and the `pr` rows assert `target: reused` on the next run. The test's own observation before those assertions is end of file on two channels, which is not cessation. The positive expectation (RC5) must rest on the reviewed observation, and the negative (RC6) is missing.
- C2, `gate_lease.rs`, `unfinished_warm_build_resets_after_owned_orphan_writer_has_exited` (TV15, third case). It kills the holder, takes end of file and expects `reset: previous build did not finish`. The reset (RC8) needs established cessation; the refusal for a marker without it (RC7) and the cases of RC9 are missing.
- C3, `gate_lease.rs`, `warm_and_cold_orphan_writers_are_not_reset_under_after_direct_holder_kill` (RS2). Its branch for the bounded wait fails on purpose because the outcome was undefined. D34 defines it: a refusal with the target unchanged, also when the recorded process id is gone after the wait. The oracle for that branch can now be written. The cold tier's expected reason, `build`, is weak.
- C4, `gate_protections.rs`, `failed_compile_allows_recovery_and_reuse_of_unchanged_source`. Its expected values stand (RC3). Its premise, "no live writer", is assumed by the test and must come from the reviewed observation; the negative (RC4) is missing.
- C5, new cases for a normal finish (RC1 and RC2) and for RC10. None exists.
- C6, the budgets. C's 30-second deadlines are re-derived once every bound of P4 has a supported, reviewed value (D38): not from the grace period alone, and not before (sixth amendment).
- C7, `killed_holder_releases_kernel_lease_while_descendant_with_token_is_still_live` (TV63). No expected value changes; D37 is what it already checks from outside. A case that a helper keeping the descriptor fails the test is added if F introduces any helper.
- C8 (sixth amendment), new cases for a kept target, in the tier and evidence tests. A run that ends with unresolved cessation shows `target: kept (<reason>)` and `qualifying: no` with that reason in `fast`, `pr` and `full`; `--evidence` on it exits 3; `gate evidence verify` rejects a bundle whose result shows a kept target, whatever its `qualifying:` line says (the negative controls of the verifier); a later refusal names the earlier run's identity and end time from validated diagnostics or says `unavailable`. None exists. They wait for F's interface for the verdict and the fixed substrings (P7).
- C9 (sixth amendment), new cases for unknown history (RC11 and RC13) and for the never-used plant (RC12). None exists. TV13's existing test stays as it is; its positive depends on P5.
- G1, the selector: the package row fires on the selection after the normal closure (D39), not on a changed path of `orch-cli`.
- H1, `gate_selection.rs`: the two existing TV38 cases stay; the indirect case is added, with a member that `orch-cli` depends on and `orch-infra` does not, and with the sentinel that depends on `orch-infra` staying unselected.
- H2, `selected_packages_build_current_cli_before_infra_path_exec`: the probe runs the order that the gate actually sets (D40), on macOS and on native Linux. A pass of one hand-written cargo invocation would not show what the gate does.

*Runtime prerequisites of task F.* Named, with their owners; none is designed, chosen or started here.

- P1, the observation of D33: a reviewed way to know which processes belong to a use, including descendants that left the group, started a session or were re-parented, and to know that they have ceased; with authority to stop them that does not rest on a process id checked earlier. Owner: the original owner of F and the release. Acceptance: the security reviewer (FS1, FS2) and the resilience reviewer. None exists for a macOS host where all agents share one account.
- P2, the signal seam: handling of INT, TERM and HUP by the actual holder without a manifest change, or a recorded scope decision that permits one (F-SIGNAL-SEAM above).
- P3, a holder topology that meets D37 and TV63.
- P4, the numeric bounds (D38; rewritten by the sixth amendment). It is a set, not one number: (a) the grace period of a handled INT, TERM or HUP; (b) the wait for the gate's children after a signal (RS5); (c) the wait for cessation at the end of a run, before a publication or a removal (D34, D35; RS5's "wait for the build tree to finish"); (d) the wait for cessation at the start of a run that found an earlier use (RS2, D34). The wait for the lease has its own existing value (D21, `--lease-wait`) and is not in the set. The original owner of F and the release says whether (a) to (d) are distinct bounds or one shared bound, and supplies every supported value with its justification, once P1 has a workable route. The independent reviewers assess the whole set before any budget of C is derived from it (C6). No number is chosen here, and none of the four has a value.
- P5, durable provenance of a target (rewritten by the sixth amendment; its wording on the warm trace clarified by the seventh). It is load-bearing and it is not implemented. A later run must be able to know, affirmatively and durably, which case of D33 an existing target is in: no gate use ever began in it; a use began and reached established cessation; or a use began and did not. It goes with the atomic record of RS3 and the ordering above. The marker and the record of D30 and D35 are the designed trace for the warm target. Seventh amendment (the lead's clarification, quoted in full below): they form a lifecycle trace, and the valid provenance that is required depends on the lifecycle state. In a completed state D35 has removed the unfinished marker on purpose, after independently established cessation and the publication of the completed record; that intentional absence is not, by itself, missing or corrupt provenance, and the completed state does not require both files at once. An unfinished state is not classified as never-used merely because it has no completed record. Provenance that the applicable state requires and that is missing, unreadable, corrupt, incomplete or unresolved refuses, for the warm and for the cold target. Neither a marker nor a completed record, by presence, absence or well-formed content, independently proves cessation or authorizes recovery. The cold target has no equivalent in ADR 0013 and needs one, so that the next run recognizes a killed or a kept `full` run (RS2) and can still delete a target that only a plain cargo command produced (TV13). Until P5 exists and is reviewed: a `target/gate` that exists at the start of `full` is refused; TV13's deletion is unmet; a warm target whose provenance required for its lifecycle state is missing, unreadable, corrupt, incomplete or unresolved is refused; and no case described as established is executed, because reliance on the trace is subject to P5's independent review and to P1's accepted observation, both. A token never establishes cessation; that stays the observation of P1. Whether a later run may rely on a record as read is part of P5's review, and the open security finding on recovery contents used as authority is not closed by this plan. A directory that was absent or recreated, a missing marker, the cooperative lease, a missing process id and an operator's acknowledgement establish no provenance. Owner: the original owner of F and the release. Acceptance: the security and resilience reviewers, on a frozen design and then on its implementation, before any runtime work that depends on it. No token, file or mechanism is chosen here. The gate cannot detect a marker or a history changed by hand; no document offers that as a recovery.
- P6, teardown that does not depend on logging, publication ordering observed with a live writer, and no recovery taken from end of file (resilience findings SR-7, SR-2 and SR-5).
- P7, the presentation of a run whose steps passed and whose cessation was not established (rewritten by the sixth amendment). The floor is decided by the lead and carried in D34: such a run does not qualify as builder, merge, goal or release evidence in any tier; its result carries `qualifying: no` with that reason and `target: kept (<reason>)`; step results that were observed may be shown and cannot make a qualifying overall success. Still open, as F's bounded interface obligation: the value of the overall verdict and the exit status of such a run, and the fixed substrings. The verifier's negative controls are due (C8).
- The earlier prerequisites are unchanged: the measured baseline of D, the TV68 observation seam, and the implemented-F positives and mutations for every protection.

*Current evidence for C (this replaces "unrun" for eleven controls only).* The eleven filesystem controls of C `373ea896c3d6149fa5c9c43fc12f22228d57033c` have been executed on native macOS, after the fourth amendment, and the lead accepted the result within its boundary. They are the eight selected-target controls of `gate_lease` and the three scratch-retention controls of `gate_witness`. They start no child process. Each was run by its exact name in three states: the original source, where it passed; its own single mutation, where it failed with exit 101 and its own expected error; and the restored source, where it passed again. That is 33 single-test runs on 12 builds made by calling the compiler directly, without cargo's test runner and without the default suite. The original security and release reviewers cleared the exact commands before they ran. The record is in the lead's goal record, not in this repository. What it shows: the target-identity helper (N1) and the scratch-retention helper (G-1) behave as their controls say. What it does not show: any behaviour of the gate, a clippy or CI result, a timing, or anything about a process. SR-10 has no executed control and stays a static reading. Every lifecycle scenario, every signal case and every case of RC1–RC10 is unrun. The normal-drop control deletes a tree that never had a writer; it does not close FS2. C is not accepted.

*What this amendment achieves, and its limit.* The documents no longer tell the builders to publish, reset, reuse or remove a target on evidence the lead has ruled insufficient, and the selector's intended coupling and build order are stated. That is a correction of the contract. It is not a workable gate. On a macOS host where all agents share one account there is no reviewed observation for D33 today (the feasibility check of the signal seam stopped on exactly that, and the first measurement supervisor was blocked for it). Without one, a gate that follows these decisions refuses every publication, reuse, reset and removal there, which fails the cases listed under RC above. F and D therefore stay blocked, and this plan does not present that state as passing. The one remaining prerequisite that unblocks the recovery contract is P1, accepted by the security and resilience reviewers; P2 to P7 follow it. (Corrected by the sixth amendment: P5 does not merely follow P1. It is load-bearing by itself for every later recovery and for every start-of-run deletion of an existing cold target; see below.) Whether native Linux offers such an observation has not been evaluated here. A fresh target path instead of a reset and a dedicated account for gate runs are neither adopted nor ruled out, and neither was evaluated.

*Sixth amendment: the fifth corrected after its delta reviews (ADR 0014 revision 2, still proposed).* The security and resilience reviewers read the fifth amendment at its exact commit. Each passed it with conditions, and the lead ruled on every point. This amendment makes those corrections and nothing else. It adds no mechanism, designs no provenance, chooses no number and relaxes no requirement, vector or lifecycle case. Nothing was built, run, probed, signalled or measured for it. It corrects documents; it clears no runtime hold.

| Finding (review id) | Correction | Where |
|---|---|---|
| CD1 (security), R-1 (resilience): "no gate use is known" classified an unresolved target as a plain-cargo plant | Affirmative provenance. Three cases: never used by a gate (established), a previous use closed by established cessation (a separate case; no token proves it), and unknown history, which is refused for the warm and the cold target | ADR 0014 D33, D34, D36, A31; section 4; the reset reasons of section 11; RS2, RS3; RC11–RC13; C9; the TV13 note |
| R-1, the dependency on P5 | P5 is load-bearing and unimplemented. Until it exists, an existing cold target is refused at the start of `full` and TV13's deletion is unmet. The sentence that the decisions did not depend on it is withdrawn | ADR 0014 "What this record does not do"; P5 |
| R-2: no case for cessation established after a non-kill ending | RC8 covers every ending without established cessation: once it is established the next run resets or removes, and never reports `reused`; until then every later run is refused. RC1, RC3 and RC5 are unchanged | ADR 0014 D35, D36; section 4; RC2, RC6, RC7, RC8 |
| R-3: only one bound was named | The four bounds are listed; the owner of F and the release states their relationship and values after a workable P1 route; review precedes C's budgets. No number | ADR 0014 D38; RS5; P4; C6; open item 15 |
| Q1, the qualification of a run with unresolved cessation | Decided floor: not qualifying in any tier, `qualifying: no` with the reason. The overall verdict and exit status stay F's interface obligation | ADR 0014 D34, A32, the decision 17 row; sections 6, 7 and 11; P7; C8; the spec's note for R14 |
| R-4: the kept target must be visible | `target: kept (<reason>)` in the summary of every tier; a later refusal names the earlier run from validated diagnostics or says `unavailable`. No new telemetry or alert is commissioned | ADR 0014 D34; section 11; RC2, RC6, RC7; C8 |
| Q2, the status of the two records | ADR 0013 is accepted at revision 2 under the lead's binding rulings; its status line is corrected and its body is unchanged. ADR 0014 stays proposed; the index, both headers and the spec describe a proposed partial supersession | ADR 0013 status line; ADR 0014 header and table preamble; the decision index; the spec header and note; status row A; open item 16 |
| The build-order test still prescribed one cargo invocation | The obligation is evidence from the order of commands the gate actually sets, on an empty target and after the marker changes, on macOS and native Linux, plus the isolated `concurrent_index` run. No probe is launched | the build-order case of this section (above) |

Points of the fifth amendment that the reviewers and the lead accepted as written: the end time of the warm record is taken when cessation is established; no combination of the insufficient signals of D33 establishes cessation, which does not exclude a distinct observation that is independently reviewed; the cold target has no durable trace (now P5 above); D40 holds for every tier that runs a path-coupled test; a refusal at the start of a run is `REFUSED` with exit 1, distinct from lease contention (exit 75) and from the result of a run that ended.

*Why a further review round runs.* The design had its challenge and its rebuttal, and the fifth amendment had its delta reviews. The lead decided on one more bounded round, and its reason is recorded here as the process rules ask. The delta reviews found a blocking defect that names what it breaks: the exception for content "no gate use is known to have produced" contradicts D34's rule that unknown ownership is a live writer, and it lets `full` delete a cold target under a possibly live writer, which fails R3 (TV13 against RS2). They also found the completeness and status defects in the table above. The round is limited to the same two reviewers re-checking the conditioned lines of this amendment at its exact commit, and any regression it introduced. It is not a new design round, it re-reviews no unchanged text, and it does not accept ADR 0014 by finishing: the lead records the acceptance or the rejection.

*State of the two records.* ADR 0013 is accepted at revision 2 and is the design baseline; where the lead's later rulings (K-1 to K-5, the broader coupling, and the rulings in the table above) differ from its decisions 30 and 31, the rulings bind the builders now. ADR 0014 is proposed. Where this plan calls a clause of D30 or D31 "superseded", that means overridden for the builders by those rulings today, and superseded in the decision record only when ADR 0014 is accepted. At that point only the clauses named in ADR 0014's table are marked superseded or qualified, and the rest of ADR 0013 stands.

*What stays as it was.* Every hold of this section: FS1 and FS2, the earlier security findings on the measurement supervisor, the signal and lifecycle hold, D blocked and F held, TV68, the native and integration runs, and every acceptance and timing requirement. P1 has no candidate on a macOS host where all agents share one account. P2, P3 and P6 are unimplemented, P4 has no value and P5 has no design. C, G and H stay frozen at the commits named above; C1–C9, G1, H1 and H2 are listed, not made and not authorized. The eleven filesystem controls keep exactly the credit recorded above and no more. R3, R12 and every recovery and selection vector stay in force as written; the cases this amendment marks unmet are unmet, not waived.

*Seventh amendment: ADR 0014 accepted with a lifecycle clarification; the documents synchronized.* The same security and resilience reviewers re-checked the sixth amendment at its exact commit. Each passed it with conditions, and the corrections of the table above are closed as documentation. The lead then ruled on every remaining point and accepted ADR 0014. This amendment carries that ruling into the documents and does nothing else. It adds no mechanism, designs neither P1 nor P5, chooses no number and relaxes no requirement, vector or lifecycle case. Nothing was built, run, probed, signalled or measured for it.

*The clarification.* The security re-check found one contradiction in the sixth amendment's own words (review id CC1, low severity). P5 and D33 said that the warm trace covers a target only while both files are present, readable and complete, and the target table called a target with a missing marker a target of unknown history. D35 removes the marker when it publishes the completed record. Read literally, every use that closed correctly would have lost its trace at that moment, and the next run would have been refused where RC1, RC3 and RC5 require `reused`; keeping the marker to satisfy the sentence would have contradicted D35. The lead closed the finding with this binding text, quoted word for word:

> The marker and completed record form a lifecycle trace; the required valid provenance depends on the lifecycle state. In a completed state, D35 intentionally removes the unfinished marker after independently established cessation and completed-record publication. That intentional absence is not, by itself, missing or corrupt provenance, and the completed state does not require both files simultaneously. An unfinished state is not classified as never-used merely because it has no completed record. Missing, unreadable, corrupt, incomplete or unresolved provenance required for the applicable state refuses for both warm and cold targets. Neither a marker nor a completed record, by presence, absence or well-formed content, independently proves cessation or authorizes recovery. Reliance on the trace remains subject to P5's independent review and P1's accepted observation. P5 is unimplemented.
>
> All cases described as established, including RC1/3/5 reuse, RC8, TV14 and TV15 resets, require both P1 and P5's review of the trace before execution.

It is carried into ADR 0014 (decision 33 and the prerequisite paragraph of "What this record does not do"), the `pr`, `fast` row of the target table in section 4, the paragraph after the recovery cases, P5, and the notes of TV14 and TV15. It makes neither file an authority: replacing "both" by a permission to trust one of them is the remedy that the security reviewer named as insufficient, and it is not taken. It does not say which content makes the provenance of a state valid; that is P5's design, which does not exist.

| Point (review id) | Disposition | Where |
|---|---|---|
| CC1 (security, low): the warm trace required the marker and the record at once | Closed by the lead's clarification, carried into the operative text | ADR 0014 D33 and its prerequisite paragraph; the target table of section 4; P5 |
| X-1: D17 joins the qualified decisions | Accepted | no text changed |
| X-2: RC11–RC13, C8, C9, A31, A32 and `target: kept (<reason>)` | Accepted as listed obligations; listing authorizes nothing | no text changed |
| X-3: a directory that was absent or recreated is no provenance | Accepted | no text changed |
| X-4: the warm marker and record as the designed trace, reliance behind P5's review | Modified: a lifecycle trace, the required provenance depending on the state; reliance stays behind P5's review and P1's observation | as CC1 |
| X-5: missing or damaged warm history is refused | Modified: missing means missing for the applicable state. The fail-closed rule stands: a truncated or unreadable record without affirmative provenance is still refused (RS3, RC11) | as CC1 |
| X-6: the original owner of F and the release owns P5 | Accepted; the lead may route the work otherwise | no text changed |
| X-7: the fifth-amendment header is kept as written | Accepted | no text changed |
| n-1 (resilience, minor): the sentence that gates the "established" cases named only P1 | Accepted and binding: both P1 and P5's review of the trace | the paragraph after the recovery cases; the notes of TV14 and TV15 |
| n-2 (resilience, minor): status row C said RC1–RC10 | Corrected to RC1–RC13 | status row C |
| O-1 (resilience, observation): until P5 exists an existing `target/gate` blocks `full`, with no documented recovery | Recorded as a cost of the implementation that raises P5's priority. A fresh target path is not an approved recovery and stays unevaluated | no text changed |

*State of the two records, now.* ADR 0014 is accepted: its revision 2 together with the clarification above. Its text without the clarification was not accepted. It supersedes the clauses of D30 and D31 that its table names, and it qualifies D14, D15, D17 and D21; no word of those four is replaced, and everything else in ADR 0013 stands. ADR 0013's status line and the decision index say so, and ADR 0013's body is unchanged. The paragraph "State of the two records" of the sixth amendment describes the state before the acceptance. The acceptance is of the design; a departure from the lead's ruling needs a new ruling, not a reading of this text.

*Recovery cases.* RC1–RC13 are all unrun as lifecycle cases. Where the fifth-amendment record says RC1–RC10 (its heading for the cases and its paragraph on the evidence for C), RC11–RC13 of the sixth amendment are meant as well.

*The baseline measurement of D and the folded gate F are now in different states.*

- D, the simple measurement. The owner decided that a simple measurement is enough for the baseline. What is released is one cold sample of the unchanged earlier gate script at the baseline commit of `main`, in a fresh worktree and target with a disposable home, under the cooperative host lease, with the load and the other processes of the machine recorded. A disturbed or failed sample is kept and marked, and nothing is run again to obtain a clean number. No containment supervisor is used, no process outside the measurement is signalled or killed, and no lock is taken over. The result is a best-effort timing on a shared machine. It is not an isolated measurement, not a nextest qualification, and not evidence for any behaviour of the folded gate. The rest of task D (further samples, the attribution of the slow binaries, any Linux workload) is not released by this. The decision replaces the condition that the staging amendments set for D, a reviewed measurement-only supervisor. It is the owner's decision on the scope of that measurement, not the overruling of a finding.
- The first measurement supervisor is not used. The findings of its release, security and resilience reviewers are valid and open. They are no longer prerequisites of D's simple measurement, and they apply again to any later proposal that uses such a supervisor.
- F, the folded gate, stays blocked, and so does every folded run. The release of D lifts none of F's prerequisites: FS1 and FS2, F-SIGNAL-SEAM, P1 to P7, TV68, C's executable evidence, and the implemented-F positives and mutations. A recorded baseline would meet only "the actual baseline of D" among them.

*Why this round runs.* The design had its challenge and its rebuttal, the fifth amendment its delta reviews and the sixth its re-check. The lead decided on one more round, and its reason is recorded here as the process rules ask. The reason is narrow. The lead's acceptance holds only for revision 2 together with the clarification, so the status of the record and the clarified text have to land in one change; a record marked `accepted` whose words on the warm trace contradict its own decision 35 would send the builders of F to an impossible contract, and an accepted record still marked `proposed` would send them to the superseded clauses of D30. The round is this mechanical synchronization and one check of its exact commit by the original security reviewer, limited to three questions: whether the clarification is carried faithfully, whether the status statements agree, and whether P1 and P5 are left unweakened. It is not a design round and it re-reviews no unchanged text. The resilience reviewer does not run again, because the lead's ruling and the two minor corrections settle that reviewer's remaining conditions.

*What stays as it was.* Every hold of the folded gate: FS1 and FS2; F and F-SIGNAL-SEAM; the signal and lifecycle scenarios; TV68; the four bounds of P4, none of which has a value; P1, which has no candidate on a macOS host where all agents share one account; P5, which has no design; P2, P3, P6 and the open part of P7; the native macOS and Linux runs and the integration evidence; the implemented-F positives and mutations; folded equivalence, suite names and counts, the timing targets and the nextest qualification. C, G and H stay frozen at the commits named above; C1–C9, G1, H1 and H2 are listed, not made and not authorized. The eleven filesystem controls keep exactly the credit recorded above and no more, and SR-10 remains a static reading. No measured target has been reached and the goal is not accepted.

*Eighth amendment: the owner relaxes the cessation rule (ADR 0015; D41 binding, D42–D47 proposed), as corrected by the ninth amendment.* Like the rest of this section, every item is a decision record, an obligation or a hold. None says that a protection works. Nothing was built, run, probed, signalled or measured for it. This record is the corrected text: where the ninth amendment changed a sentence or a row, the ninth-amendment record below names the finding.

*The decision.* The lead put to the owner what should happen with the rule of D32–D38, under which the folded gate could not be built on a macOS host where all agents share one account. The owner's words, verbatim: “relax it”. Recorded with the answer: a use of a target counts as finished when the processes the gate itself started have exited and the gate holds the cooperative machine lease; proof that escaped, detached or re-parented descendants have stopped is not required, on any platform. This is D41. It overrides the clauses of D32–D38 and of P1 that demand independently established cessation, and it overrules the security finding FS1 as a block on the folded gate. FS1 is an accepted risk. It is not resolved, repaired or passing, and no document may say so. The cost the owner accepted: a process that the gate did not start itself, left behind by a test or a build script, can write into a target that a later run trusts, and nothing detects it. The decision waives nothing else: no test, no review of the folded gate, and none of the owner's other decisions (the spec's amendments table).

*What binds, and what is proposed.* D41 binds from 2026-11-15. D42–D47 are the smallest contract the architect derived from it on the lead's direction: local freshness state, a marker and an atomic record; no independent registry; a missing or damaged record never authorizes a reuse; a reset only of a structurally checked, gate-owned path under the relaxed rule. They are proposed. The same security and resilience reviewers check the exact commit, in particular the authority to reset (D45), the reading of the death of the holder (D42) and the recovery after `cargo clean` (RC14), and the lead rules. They read the eighth amendment and passed it with conditions; the corrections are in this text, and the same reviewers check the corrected commit before the lead rules. Those reviewers assess the contract inside the boundary the owner set: a finding that asks for proof about every descendant is answered by D41, and every other finding binds as before. Until the lead has ruled, no builder implements an operation on a target.

*The mechanism, in one paragraph.* The lifecycle needs the configured cooperative lease; a run started without it is refused before it creates or changes anything (D42). For each target the gate keeps a use marker and, for the warm target, a completed record, in a gate-owned directory inside `target/` and outside both targets (D43). The marker exists while a use is unfinished and carries a kernel lock that belongs to the open file description. The holder takes that lock before it touches the target, checks that the marker's path still names the file it locked, and hands an open description of the lock to every process it starts directly. It never unlocks the lock; it only closes its own descriptor. A use is finished when the holder has reaped those processes and still holds the lease and the lock (D42); then, if the source did not change during the build, it publishes the record and removes the marker (D44). If the holder dies, the marker stays and its lock stays held for as long as a process holds the description: a command the holder started directly, or a descendant that inherited it. The next run, under the lease, tries that lock: not granted means refused and nothing changed; granted means reset, where that recovery has been shown (RC18). No process id, no listing of processes, no elapsed time and no lease by itself stands in for that lock.

*State table.* What a run does at admission, after it has the lease in its tier's mode (without it: the lease's own wait and exit 75, D21). A run started with `--no-lease` is refused before admission, and no row applies to it (D42). “Lock” is the lock of the use marker. The structural check of D45 comes first in every row; if it fails, the run is `REFUSED` with exit 1 and nothing is deleted (RC17). It covers the state files as well as the directories. After the lock is granted the holder checks that the marker's path still names the locked file, and refuses if it does not (RC19).

| State | Marker | Lock | Record (warm) | Target directory | The run | `target:` |
|---|---|---|---|---|---|---|
| S1 | absent | new marker, granted | complete; root, toolchain and files match (D43) | present | builds in it | `reused` |
| S2 | absent | new marker, granted | complete; another root, another toolchain, or a file changed without a newer modification time | present | deletes it and builds from nothing | `reset: another worktree`, `reset: toolchain changed`, `reset: content changed without a newer modification time` |
| S3 | absent | new marker, granted | missing | present | deletes it and builds from nothing | `reset: no record` |
| S4 | absent | new marker, granted | unreadable, truncated, corrupt or incomplete | present | deletes it and builds from nothing | `reset: record unreadable` |
| S5 | absent | new marker, granted | any or none | absent (also after `cargo clean`; RC14 says when that is the ordinary case) | creates it and builds from nothing | `reset: no record` for the warm target, as today; `cold` for the cold one |
| S6 | present | granted: no process holds the earlier description | any | present, absent or partly created | deletes what is there and builds from nothing; never reuses | `reset: previous build did not finish` |
| S7 | present | not granted | any | any | `REFUSED`, exit 1, not 75; the marker's path, its diagnostics marked as not validated, and the statement not to remove `target/` while a process holds the marker (D46); no signal; nothing changed; the same on every later run | none; the earlier result stands |
| S8 (cold) | absent, or present with the lock granted | granted | none | present, from `--keep`, a killed run, a plain cargo command or unknown | deletes it and builds from nothing | `cold` |
| S9 (cold) | present | not granted | none | any | as S7 | none |

In S1–S6 and S8 the earlier record is removed, and the state directory synchronized, before the first building command (D44, step 4). A leftover temporary file of an interrupted publication is removed after admission, if it is a regular file of the gate's account, and is never read as a record; anything else at that name is a failure of the structural check. S6 is available only where RC18 has been shown for the platform, the kind of filesystem and the commands (D42, D43). Where it has not, a marker found at admission is refused as in S7, whether or not its lock is granted. The only way out there is the operator's: to make sure that no process of the earlier use is still running, and only then to remove `target/` (then S5). The gate cannot check that, and the refusal says not to remove `target/` while such a process is alive.

*Endings.* D46 has the table. In short: a normal finish and a failed compilation finish the use when every directly started process is reaped; the exit status gives the verdict and not the finish. A handled INT, TERM or HUP finishes the use if those processes exit within the bound, and otherwise keeps the target. The death of the holder, by SIGKILL or by any signal it does not handle, finishes nothing: the marker stays and the next run is S6, S7 or S9. What survives the death of the holder is the marker, its lock in the hands of the processes still running, and the target as it was; the kernel has freed the lease, and no helper holds it (D37). What is no longer proved, at any ending, is that a descendant the gate did not start has stopped. Three more endings keep the target and do not qualify: the lease was lost, or the holder of an inherited lease was gone at the finish; an operation on the target or on its state failed after the target was changed; and the marker's path no longer named the locked file. A source file that changed between the capture before the first building command and the capture at the finish does not keep the target: the use is finished, no record is published, and the next run resets.

*The recovery cases as they now stand.* RC1–RC13 keep their numbers and their rows above are kept as written. This table says what each one requires since D41. RC14–RC18 were added by the eighth amendment and RC19–RC23 by the ninth. “Finished” is D42. All are unrun.

| Id | Since the eighth amendment | Class |
|---|---|---|
| RC1 | Stands. “Established” is read as “the use is finished”. Warm: record published, marker removed, next run on unchanged source `reused`. `full`: `target/gate` removed | retained |
| RC2 | A normal finish with every directly started process reaped is a finished use; the outcome is RC1, also when a descendant survived. The kept target of this row is withdrawn for that case (D41). It remains for a run whose own use is not finished: the lease was lost, or the marker no longer named the locked file | changed by the owner's decision |
| RC3 | Stands, as RC1 | retained |
| RC4 | As RC2 | changed by the owner's decision |
| RC5 | Stands. “Established within the grace period” is read as “every directly started process reaped within the bound” | retained |
| RC6 | Applies when a directly started process has not exited at the end of the bound, a TERM-ignoring one after its KILL included. A detached descendant no longer brings this row about. Then as written: `INTERRUPTED`, those processes named, lease released, no record, `target/gate` left, `target: kept (<reason>)`, `qualifying: no`; the next run is S7 or S9 until the lock is granted, then RC8 | changed by the owner's decision |
| RC7 | Stands with the new observation: the lease is free at once (TV63); the next run is refused (exit 1, not 75) while the lock of the marker is not granted, names the marker's diagnostics and signals nothing; then RC8 | retained, observation changed |
| RC8 | Stands. “Established afterwards” is read as “a later run holds the lease and is granted the lock of that marker”. Warm: `reset: previous build did not finish`. Cold: removed and built from nothing. Never `reused` | retained, observation changed |
| RC9 | Stands for a marker whose lock is not granted, with each of these alone: the wait runs out; the recorded process id is gone; every channel is at end of file; the lease is free; an operator acknowledges. The entry “the direct child was reaped” is withdrawn: after the death of the holder nobody the gate knows reaps, and for a living holder the reaping is the finish | retained |
| RC10 | Stands: refused each time while the lock is not granted; a refusal never decays into a reset or a reuse | retained |
| RC11 | The refusal is withdrawn. A target of unknown history is reset or, for the cold target, deleted (S3, S4, S8), under the lease, the lock and the structural check. It is never reused. That missing or damaged metadata authorizes no reuse stands | changed by the owner's decision |
| RC12 | Merged into RC11: the plant of TV13 is deleted like any other existing `target/gate`, with no provenance. TV13's expected result stands and becomes executable | superseded provider-only obligation |
| RC13 | The refusal is withdrawn with RC11's. What stands: none of the listed facts (a directory absent earlier or recreated, no marker, a free lease, a missing process id, an acknowledgement) leads to a reuse | superseded provider-only obligation |
| RC14 (new) | `cargo clean`, or a removal by hand, took `target/` with the state; or took the state and left a target; or took a target and left the state. The three are, in that order: S5; S3 for the warm target and S8 for the cold one; S5, or S6 or S7 when the state that was left holds a marker. No case is refused for want of a history, none is reused, and none needs a repair outside the gate. The first two are the ordinary case only when no directly started process of an earlier use was running when the removal happened. The gate cannot establish that once its marker is gone. After the death of a holder, with a command it started still running, a removal of `target/` or of the state makes the next run S5 or S3, and that run builds beside the command. That is a residual of this contract. It is distinct from the risk of D41, because the process was started directly, and it is not accepted as an extension of D41; the removal is no proof that the process exited. It is disclosed, and the refusal of S7 and S9 says not to remove `target/` while a process holds the marker. A case that shows the residual is a characterization, labelled as such, and no protection | new; disposition of the registry model's finding on `cargo clean`; corrected by the ninth amendment (CR-1) |
| RC15 (new) | The holder dies after the marker exists and before or while the target directory is created. The next run is S6: it creates or resets, with `reset: previous build did not finish`. No identity of the directory is recorded before it exists | new; disposition of the registry model's finding on creation |
| RC16 (new) | The holder dies after the record was renamed into place and before the marker was removed; and, separately, while the temporary file was being written. The next run is S6 in both: reset, never `reused`; the temporary file is never read as a record. The same holds at every point of D44's order of synchronization, for a death and for a loss of power: after the marker was synchronized, the state on disk is a marker, or no marker and no record, or no marker and a complete record that was synchronized before the marker was removed. It is never a record of an earlier tree without a marker | new; RS3; extended by the ninth amendment (CR-4) |
| RC17 (new) | `target/`, the state directory or the target is a symbolic link, a special file, owned by another account or on another filesystem, each alone: `REFUSED`, exit 1; nothing is deleted or built; a canary outside the target is untouched (also TV15, second case). The same for the state files, each alone: the marker's name is a symbolic link to a canary outside; the record's name is a FIFO or another special file; the name of a publication's temporary file already exists as a symbolic link to a canary outside. Each is refused at its own check, without blocking, with the canary unchanged and the name not opened for writing, not truncated and not replaced. A refusal for another reason, a parse error for example, does not count as this case | new; D45; extended by the ninth amendment (CS-1) |
| RC18 (new) | For each command the gate starts directly, as the real command on each platform and on each kind of filesystem that is to be supported (`cargo` in the first place): the holder is killed while the command runs. The next run is refused until that command has exited and is admitted after it. Three discriminating mutations, each of which must make its case fail: a holder that does not hand the description to its commands (the next run would reset while the command still runs); a holder that unlocks the marker explicitly when it keeps the target, with a directly started process that ignores TERM and outlives the bound (the next run would reset instead of being refused); and a per-process record lock in place of a lock of the open file description. A kind of filesystem that is not shown, or that the gate cannot determine, is the unsupported case: a marker found at admission is refused | new; the limit stated in D42; extended by the ninth amendment (CR-2) |
| RC19 (new) | The identity of the locked marker at admission. A run opens the marker of a use that is just finishing; that use removes the marker and closes; the run is then granted the lock of a file that the path no longer names. It is refused, changes nothing and does not reset. In the same way a run that waited on a marker which was removed and then created again by another holder does not proceed beside that holder. The case needs no process | new; D44, step 1 (CR-3) |
| RC20 (new) | The completeness of the record. A record cut off at any byte; a record longer than the read limit; a record that lacks an entry for a source file that exists and whose modification time is not later than the recorded end time; a record that lists a file that no longer exists. None is reused. The first two are `reset: record unreadable`; the others reset as a file whose identity differs | new; D43 (CR-4) |
| RC21 (new) | A source file changes after the capture before the first building command and before the capture at the finish, also when it is changed back afterwards with an old modification time. No record is published for that build, and the next warm run resets and is never `reused`. The frozen test for a source that changes during the build keeps its expected result; RS4 stays a follow-up | new; D44, steps 5–7 (CR-5) |
| RC22 (new) | An operation on the target or on its state fails: the temporary file cannot be written, synchronized or renamed; the directory cannot be synchronized; a target cannot be deleted. The run stops and names the operation and the path. It repeats nothing in a loop, publishes no record, uses no earlier record and leaves the marker. After the target was changed the result shows `target: kept (<reason>)` and `qualifying: no`, and the next run is S6 or S7 | new; D44 (CR-6) |
| RC23 (new) | The lease. A run started with `--no-lease` is refused before admission: no marker, no reset, no build, no record. A run under `lease exec` whose holder is killed during the run is not finished at its end: the marker and the target are left, no record is published, and the result shows `qualifying: no` | new; D42 (CR-7) |

A gate that refuses in every case meets RC7, RC9, RC10 and RC17 and fails RC1, RC3, RC5, RC8, RC11 and RC14–RC16, and with them TV13–TV15 and TV64; a gate that resets in every case fails RC1, RC3, RC5, RC7, RC9 and RC10. PR 1 is accepted on neither.

*Map of the earlier obligations.* Each is retained, changed by the owner's decision, superseded as an obligation that only the registry needed, or still unmet. “Unmet” means required and not yet implemented, reviewed or run.

| Obligation | Since the eighth amendment | Reason |
|---|---|---|
| FS1 (security: ownership and signal authority) | Accepted by the owner as a risk; no longer a block on the folded gate. Not resolved. Its rule on signals is retained in D45: no signal to a process the gate cannot attribute | D41 |
| FS2 (security: end of file or the reaping of a direct child is no proof about descendants; scratch after a normal finish) | For the gate's operations on a target its premise is superseded to the extent of D41: the gate no longer has to know about descendants. Retained: end of file on a channel is still not the exit of a directly started process (that is the reaped status, or for a later run the marker's lock). Retained for the fixtures and not waived: every process a fixture starts is attributed to it, a fixture deletes no scratch that a live process it knows of still uses, it signals nothing it did not start and has not reaped, and unrelated processes are safe. The five lifecycle scenarios stay unlaunched until C's fixture change has been reviewed | D41; the fixtures are not the gate |
| The findings on the first measurement supervisor (S1–S5 and the release and resilience findings) | Unchanged: valid for that supervisor, which is not used | not affected |
| P1, the observation of every descendant | Withdrawn as a prerequisite. It was not implemented and is not claimed | D41 |
| P2, the signal seam | Retained, open: INT, TERM and HUP handled by the actual holder without a manifest change, or a recorded scope decision. The safety of a target no longer depends on it (D47); `INTERRUPTED`, the release of the lease by the holder and TV64 do | still unmet |
| P3, the holder topology | Retained (D37, TV63). Added: the description of the marker's lock goes to the processes the gate starts directly; the lease's descriptor goes to none. The holder closes that description and never unlocks it (D43) | still unmet |
| P4, the bounds | Changed to the three of D47. No value. The owner of F and the release supplies them; the reviewers assess the set; C6 follows. Ninth amendment: the removal of a target and the publication are named work in the same inventory. Each gets a proposed bound or a recorded decision that it can only be defined by its failure, assessed before any launch; a removal that cannot fit a supported bound returns for a decision | still unmet |
| P5, the durable provenance | Superseded as a registry with a provider, sealed observations, generations and tombstones. Replaced by the local state of D43–D45, which is designed in ADR 0015 and needs the security and resilience review of that design and then of its implementation, before any runtime work relies on it | D41; lead's direction |
| P6 (resilience SR-7, SR-2, SR-5) | Retained: teardown does not depend on logging; no record is published while a directly started process is unreaped, shown with a live one; no recovery is taken from end of file | still unmet |
| P7, the presentation of a kept target | Retained for the kept target of D46. Open as before: the overall verdict, the exit status and the fixed text, for the kept target and for the refusal of S7 and S9. The strings the release owner proposed under the earlier contract speak of unresolved writer cessation and need restating. The content floor of the marker's refusal is decided (D46); its strings are not | still unmet |
| K-1 | Changed: a handled interrupt after which every directly started process was reaped within the bound finishes the use, and then the record, the reuse and the cold removal follow | D41 |
| K-2 | Changed: a marker whose lock is granted under the lease authorizes the reset. A missing process id and an operator's acknowledgement still authorize nothing | D41, D42 |
| K-3 | Retained: a bounded wait that ends without the lock ends in a refusal with the target unchanged | D44 |
| K-4 | Changed: a normal finish with every directly started process reaped finishes the use | D41 |
| K-5 | Retained (D37) | — |
| RS1 | Retained; the lock is the marker's; the identity check at admission is added (RC19) | D43, D44 |
| RS2 | Retained for the processes the killed gate started directly; the refusal for every target of unknown history is withdrawn. A `target/` removed under such a process is the disclosed residual of RC14 | D42, D43, D46 |
| RS3 | Retained; a damaged record resets instead of refusing. What a complete record is, and the order of synchronization, are defined (RC16, RC20) | D43, D44 |
| RS5, INV-T | Retained for the gate's waits and for the processes it started directly; a detached descendant is no longer in the set | D41, D45 |
| RS6, RS9 | Retained unchanged | — |
| RS7 | Retained, and extended to the finish of a use (RC23) | D42 |
| RS4, RS8, RS10 | Retained follow-ups. The second capture of the source identities in D44 leaves RS4 possible and does not replace it | — |
| SR-1, SR-3, SR-6 (resilience, C) | Unchanged: met by a static reading, no runtime credit | — |
| SR-8 (resilience, C: the bounded-wait obligation is exercised only for the wait after a signal; an interrupt sent to the process group and a lease wait with a positive bound are not) | Retained, still unmet. Since D47 it also covers the wait for the marker's lock at admission. A reviewer's suggestion for monitoring is not a supported value of the gate | D47 |
| SR-9 (resilience, H: a cleanup in H's tests can abort the whole test binary) | Retained with the owner of H, for H's next edit. Not affected by D41–D47 | — |
| SR-4 (disclose a residual process and reset) | The lead had not adopted it. D41 now accepts the residual for a process the gate did not start, without a disclosure. For a process the gate started directly the reset still waits for the lock | D41 |
| SR-10 (the interrupt fixture) | Changed: TV64 no longer requires F to stop a detached descendant. The fixture must still bound and attribute its own leaf | D41 |
| C1, TV64 | The positive rests on the reaping of the directly started processes. The rows that expect a detached descendant to be stopped are restated: the gate does not have to stop it. The negative is RC6: a directly started process that does not exit within the bound | still unmet; edit listed |
| C2, TV15 third case | The expected value stands. Its premise is the marker's lock being granted after the worker exited. The refusal while the worker lives (RC7) and the cases of RC9 are added | still unmet; edit listed |
| C3, RS2 | The oracle is the refusal while the lock is not granted. The process id it matches is a diagnostic from the marker, so it can be matched only if the fixture's writer is a process the gate started directly; C's owner settles that. The cold tier's reason is fixed with P7 | still unmet; edit listed |
| C4, failed compilation | The expected values stand (RC3). The negative RC4 is withdrawn with RC4's change | changed |
| C5 | A case for RC1 and one for RC10. The case for RC2 is restated to the lost lease and the lost marker | still unmet; edit listed |
| C6, the budgets | Derived from the three bounds of D47 once they have reviewed values | still unmet |
| C7, TV63 | No expected value changes. Added: a control that the lease is free at once while the marker's lock is still held by a live directly started process | still unmet; edit listed |
| C8, the kept target | Narrowed to the cases of D46: a directly started process not exited at the bound, a lost lease or an inherited holder gone at the finish, a lost marker, a failed operation on the target | still unmet; edit listed |
| C9 | Restated: cases for S2–S6 and S8 and for RC14–RC23. TV13's existing test stays as it is, expected values and setup: its plain cargo command has returned before the gate starts, and no enrollment of the plant is needed | still unmet; edit listed |
| C10 (new) | The frozen test for the single writer of a target starts both of its runs with `--no-lease`. Under D42 as proposed both would be refused before admission, and the test could no longer show what it is for. The protection it checks stands: a second run never resets, and never builds in, a target that a first run holds. How its two runs are to hold a configured lease without excluding each other at the lease is for the owner of C and the reviewers; a lease directory of its own for each run, through the variable the tests already set, is one candidate. It is not decided here | still unmet; edit listed; its premise conflicts with D42 until it is restated |
| TV68, N1, G-1 | Unchanged: TV68 unmet; N1 and G-1 keep the credit of their eleven filesystem controls and no more | not affected |
| The registry model's open findings: the required record lost to `cargo clean`; the target's identity bound before the directory exists; the missing write-order clause; the unsupported boundary transitions; the missing isolated negatives and mutants; the predicted formatting failure; the absent controller and mutant bytes | Obligations of that model only. It is kept as it was frozen, unintegrated and unvalidated, and none of its findings is repaired, closed or waived. They apply again to any proposal that revives it. What they were about has a disposition in this contract without the model: RC14 for `cargo clean`, RC15 for creation, D44's order for the write order | superseded provider-only obligation |
| Earlier rulings on the registry design that still say something here | Retained: a successor that finds a record published and the marker still present resets and does not finish the publication (RC16); the holder checks that the marker's path still names the file it locked before it changes the target (D42); the holder's handling of a closed pipe or a terminal signal must not abort its teardown, with the closed-pipe case during a HUP teardown as a required case; elapsed time, retries, process ids, end of file and acknowledgements are not inputs of a decision; a cold removal that cannot fit the bounds returns to the owner; retained fixture scratch is bounded. Changed: the earlier ruling that a target lock is close-on-exec and kept from every payload was made for that design; D43 hands the marker's description to the commands on purpose, and the lease's descriptor stays excluded. That description bears on safety: it is what keeps a later run out, so its identity, its lifetime and its release are reviewed (RC18). Superseded: enrollment of the TV13 plant; a relocation validated by the registry (a record that names another root resets, as before) | — |

*Protections that are kept.* The owner's decision touches none of these, and each still needs its matching positive and its planted negative against the implemented gate: the judged folded suite (TV2); a write into `HOME` (TV3); an exec of a shimmed CLI (TV4); no test executed (TV5, TV6); the witness (TV12); the planted stale artifact in the cold and in the warm target (TV13, TV14); the limits of `real-home` (TV16, TV18); the inherited variables (TV17); the judge identity (TV19); the inventory rules; the evidence rules; the lease (TV60–TV67); per-step wall time (TV73); the comparison of the ordinary with the folded run and the diagnosis of every difference (R4); the equality of executed tests by name and count (R11); the measured timings (R12); the evidence on macOS and on native Linux; and the nextest qualification (R8). TV13 stays a real stale artifact with a failing test behind it. It no longer needs an invented external provider to be allowed to delete the plant.

*The next build slice of PR 1.* For the lead to turn into tasks after ruling on D42–D47; nothing here is a task or an authorization to run anything. The owner is the original owner of F and the release. The registry model is not imported.

| Step | What | Files | Before it may be executed |
|---|---|---|---|
| F1 | The target state: the state directory, the use marker and its lock, the record (write by temporary file and rename, read, every way of being damaged), the structural check, and the decision of the state table as a function from the observed state to one action. Inline tests that start no process: every row S1–S9, RC14–RC17 with the state-file cases, RC19, RC20, the record's damage cases, a symbolic link and a canary outside the target. The record's encoding carries the definition of a complete record, and the calls follow D44's order of synchronization, before these tests are frozen | `xtask/src/gate/target.rs` (new); the `mod` line in `xtask/src/gate.rs`. No manifest, no dependency, no `unsafe`, no wiring of a tier: every tier still answers `not available yet` | The exact commit frozen; a static review by the original security and resilience reviewers, of the actual opens and modes, the bounded reads and the limits of the encoding, the rename, the synchronization calls and the identity of the lock; the exact commands and their private target and temporary directories cleared by the lead |
| F2 | The holder and the exits: the lease and its descriptor (D37); starting a command with the marker's description; waiting and the exit status as the step's verdict; the finish (D42) and the publication (D44); the lease as a precondition, the refusal of `--no-lease` before admission and the check of an inherited holder at the finish (RC23); closing and never unlocking the marker; the two captures of the source identities (RC21); the outcome of a failed operation (RC22) | `xtask/src/gate/lease.rs`, `xtask/src/gate/steps.rs` (new); `xtask/src/gate/target.rs` | As F1, and the fixture controls below reviewed first. RC7, RC8 and RC18 need a process the holder started and a killed holder; RC18 with its three mutations, per platform and per kind of filesystem |
| F3 | The signal seam (P2) and the teardown: the mechanism for INT, TERM and HUP, or the recorded scope decision; the three bounds of D47 proposed as one set with their justification; the proposed bound, or the recorded decision, for the removal of a target and for the publication (D47); a group signalled only before its leader is reaped (D45); the removal of the script's unconditional deletion at the start and of its handler for EXIT, INT and TERM | to be named with the mechanism; `xtask/gate.sh`, for the removal of the legacy deletion and handler in this step or in F5, whether or not the holder is started by `exec` | The mechanism reviewed; the bounds assessed by the reviewers before C6 |
| F4 | The interface of the kept target and of the refusals (P7), with the content floor of D46 for the marker's refusal | `xtask/src/gate/report.rs` (new) | Reviewed before C asserts any string |
| C′ | The edits C1–C10 as restated above, by the owner of C | the seven files of task C | After F4; a delta review by the original reviewers; C is frozen until then |
| F5 | The rest of F as sections 3, 7 and 8 describe it: the hermetic root, the suite, the inventory, `real-home`, the report and the evidence. If F3 did not, this step removes the script's unconditional deletion and its handler: no wrapper deletes a target while a command of the holder is running | the remaining files of `xtask/src/gate/**`, `xtask/gate.sh` | The plan's existing conditions |

Fixture controls for F2 and for C′, required before a case that starts a process is launched: the test starts every fixture process itself and keeps its handle; each fixture process ends by itself, on a closed pipe or after a bound of its own; it is stopped only through that handle and never by a process id or a group id read from elsewhere; every directory is private to the case, with its own lease directory, home and target; scratch is removed only after every fixture process has been reaped and is retained while a test unwinds; no case touches the real home, the host lease or a real agent CLI. A case that would leave a process behind on purpose, to show the risk of D41, is a characterization and not a protection: it is not required, and if a reviewer asks for it, its leaf is bounded by itself.

No value is chosen for any bound, and none is taken from a test's deadline. A design that the reviewers accept clears no code that does not exist yet: each step above has its own review of its exact bytes and its own decision to run.

*Limits that stay, and what is unverified.* The gate and its operator share one account: a marker or a record changed by hand, and a `target/` removed while a use is running, are not detected. In particular, a `target/` removed while a command of a killed gate is still running leaves the next run with no marker to refuse on, and it builds beside that command (RC14). That is disclosed and steered against, not prevented. The lease is cooperative: a plain `cargo` command in a gate-owned target is not excluded. Unverified, and to be shown by RC18 before recovery after the death of the holder is relied on: that the real `cargo` on macOS and on Linux keeps an inherited descriptor until it exits; that the standard library's file lock on the pinned toolchain is held by the open description on both platforms, so that it survives the holder in a process that inherited it; that the lock is released only by an explicit unlock or by the last close of the description; that the filesystem under the worktree gives a lock of that kind and not a per-process one; and which calls synchronize a file and a directory to stable storage on each platform without a new dependency. A known route that needs no dependency and no `unsafe` is to give the lock's description to a command as a standard stream it does not use; whether F takes it is F's choice. It is unverified in this project. If F takes it, the suite's commands see a different standard stream than in an ordinary run; that is disclosed in the evidence, and the comparison of R4 and R11 uses the same stream on both sides or diagnoses the difference.

*What stays as it was.* F is not built. The folded gate has not run. C, G and H stay frozen at the commits named above. TV68, the native macOS and Linux runs, the integration evidence, the implemented-F positives and mutations, folded equivalence, the names and counts, the timing targets and the nextest qualification are all due. The signal seam is open and no bound has a value. No measured target has been reached and the goal is not accepted.

*Ninth amendment: the eighth corrected after its reviews; D41–D47 moved to ADR 0015 (proposed).* The security and resilience reviewers read the eighth amendment at its exact commit. Each passed it with conditions, and the lead ruled on every point. This amendment makes those corrections and nothing else. It adds no mechanism, chooses no number and relaxes no requirement, vector or protection. Nothing was built, run, probed, signalled or measured for it. It corrects documents. It clears no runtime hold, and no row below says that a condition is met by an implementation: each says what the contract now requires and what evidence is still due.

*The form.* The decision index does not let an accepted decision be rewritten; it asks for a new record. The eighth amendment had written D41–D47 into ADR 0014 as a “revision 3”, because it was limited to the existing files, and had left the form to the lead. The lead ruled for the index's rule. D41–D47 now stand in [ADR 0015](../decisions/0015-cooperative-gate-target-recovery.md), which is proposed, with their numbers, with alternatives A33–A39 and with the table of what they change in ADR 0014. ADR 0014 is the text accepted on 2026-11-14 again; its status line says that the owner's decision overrides its cessation clauses and points to ADR 0015. ADR 0013's status line and the index point there as well, and ADR 0013's body is unchanged. D41 is the owner's decision and binds whatever the status of ADR 0015. D42–D47 are the proposed implementation contract. The whole record is not marked accepted because D41 binds.

*The findings and their corrections.* “Accepted” means that the correction was made as the reviewer asked and the lead ruled. “Modified” says how it differs.

| Finding (review id) | Disposition | Correction | Where |
|---|---|---|---|
| CS-1 (security, medium): the structural check covered three directories and not the state files, so a link, a FIFO or a planted temporary file at a state file's name could lead outside the boundary or block | Accepted | The marker, the record and a publication's temporary file are each absent or a regular file of the gate's account with permissions for that account only. None is opened through a link; the check does not block on a special file; the marker and every temporary file are created exclusively; no existing state file is truncated through its path; every read is bounded. Anything else at such a name refuses. A record with damaged content still resets. A marker with damaged content is not replaced and its lock is not bypassed. The calls and the limits are for the source review of F1 | ADR 0015 D45, D43; RC17; the spec's security checklist; slice F1 |
| CS-2 (security, low): the table of superseded clauses kept the fifth sentence of the lead's clarification, which refuses on missing provenance, against the reset that D43 requires | Accepted | The first four sentences stand. The fifth is superseded by D43–D46. The sixth stands, and with it the rule that no metadata is evidence that a directly started process has exited. “A finished use has a record” is said for the warm target only; a finished use of the cold target leaves none | ADR 0015 “What this changes in ADR 0014”, D43 |
| CR-1 (resilience, major): after the death of a holder, `cargo clean` under a command it had started turns a refusal into an admission, and the text invited that removal | Accepted, as the reviewer's first option | The marker stays inside `target/`. RC14, the limit of D42 and the consequences say that a removed `target/` is the ordinary case only when no directly started process of an earlier use was running. The gate cannot establish that after its marker is gone. The case is a residual distinct from the risk of D41, not a proof of exit and not an accepted extension of D41. The refusal steers away from the removal. Nothing says that `cargo clean` is always safe. A marker outside `target/` is not adopted (ADR 0015, A40) | ADR 0015 D42, D43, D46, Consequences, A40; RC14; the state table; open item 23 |
| CR-2 (resilience, major): a lock that the holder unlocks explicitly is freed for every process that shares it, and a per-process lock is not inherited at all | Accepted | The lock belongs to the open file description and is never a per-process record lock. The holder never unlocks it, on any path; it closes its descriptor, after removing the marker on the finished path. The lock is relied on only where it has been shown to behave so, per platform and kind of filesystem; elsewhere a marker found at admission is refused. Nothing claims that the pinned toolchain's file lock or the real `cargo` meets this before RC18. RC18 gains the mutations “explicit unlock when the target is kept” and “per-process lock” beside “no hand-over” | ADR 0015 Context, D43, D44 step 8; RC18; slice F2 |
| CR-3 (resilience, minor): the identity of the locked marker was checked at the finish and not at admission | Accepted; of the two remedies offered, refusal | After the lock is granted and before the target is examined or changed, the holder checks that the marker's path still names the locked file. If not, the run is refused and changes nothing. There is no retry in the same run (ADR 0015, A43) | ADR 0015 D44 step 1; RC19; RS1; slice F1 |
| CR-4 (resilience, minor): “parses completely” did not exclude a truncated record that still parses, and no order of synchronization was given | Accepted, with one modification | A complete record is one whose encoding makes any truncation detectable. It covers the exact set of source files. Modified: the reviewer's “the sets are equal” is applied through the existing comparison. A file that exists and is not listed is a file whose identity differs, so it withholds the reuse unless its modification time is later than the recorded end time, as for any changed file; a listed file that no longer exists always withholds it. The order: the marker and its directory are synchronized before the target is changed; the removal of the earlier record is synchronized before the first building command; the temporary file, the rename and the directory are synchronized before the marker is removed. No power-loss case is exempt. The encoding, its limits and the calls that synchronize are for F1 and its review | ADR 0015 D43, D44; RC16, RC20; RS3 |
| CR-5 (resilience, minor): it was not said when the source identities are taken | Accepted | They are captured before the first building command and again at the finish. If they differ in a file or in the set, no record is published, the marker is removed and the next run resets. The frozen test for a source that changes during the build keeps its expected result, and RS4 stays a follow-up | ADR 0015 D44 steps 5–7, D46; RC21 |
| CR-6 (resilience, minor): a failed publication, synchronization, invalidation or deletion had no stated outcome | Accepted | The run stops and names the operation and the path. It repeats nothing in a loop, publishes no record, uses no earlier record and leaves the marker. Before the target was changed it is a refusal; after, `target: kept (<reason>)` and `qualifying: no`, and a target that was partly deleted may stay so. The removal of a target and the publication are named in the inventory of bounded work: each gets a proposed bound or a recorded decision, assessed before any launch. A removal that cannot fit a supported bound returns for a decision. No number is stated, and nothing claims a hard bound around a blocking filesystem call | ADR 0015 D44, D46, D47; RC22; P4 |
| CR-7 (resilience, minor), with the open point on `--no-lease` | Modified, to the security reviewer's conservative reading | The lifecycle needs the configured lease, held by the run or inherited from a validated live holder. A run started with `--no-lease` is refused before it changes anything: no marker, no reset, no build, no record, no qualification. The resilience reviewer's suggestion that such a run may reset and build on the marker's lock alone is not adopted: that it would not qualify does not meet the owner's lease condition (ADR 0015, A41). An inherited holder is checked again at the finish; if it is gone, the marker and the target stay, no record is published and the run does not qualify | ADR 0015 D42, D46, A41; RC23; RS7; sections 6 and 7; open item 19 |
| CR-8 (resilience, minor, with one preference) | Accepted for the wording and the comparison; the preference is not adopted | A killed gate blocks its worktree while any process holds the description, a descendant that inherited it included; the sentence that named only directly started processes is corrected. If the description travels as a standard stream, that is disclosed and the comparison of R4 and R11 accounts for it; the route is unverified. The lease's descriptor stays excluded. The optional probe that reports a descendant which still holds the description is not adopted (ADR 0015, A42). The eighth amendment's handoff had called the description “no authority”; the contract now says that it bears on safety | ADR 0015 D43, Consequences, “What this record does not do”, A42; the limits paragraph above |
| CR-9 (resilience, minor): the refusal for a held marker must be usable | Accepted | The content floor: the absolute path of the marker; its diagnostics as not validated, or `unavailable`; that the target is in use or that an earlier use did not finish; a read-only hint for finding the processes that hold the file; and that `target/` must not be removed while one of them is alive. A listing of processes or of open files is a diagnostic. It gives the gate no authority to signal or to reset, and an empty listing proves no exit. The strings are P7's | ADR 0015 D46; section 11; slice F4 |
| CR-10 (resilience, minor): SR-8 and SR-9 had no row | Accepted | Both rows are added to the obligation map. SR-8 also covers the wait for the marker's lock at admission. SR-9 stays with the owner of H. Monitoring suggestions of a review are not supported values | the obligation map |
| CR-11 (resilience, minor): the script's deletion at the start and its handler for EXIT, INT and TERM | Accepted, as a future obligation | F3 or F5 removes both, whether or not the holder is started by `exec`. No wrapper deletes a target while a command of the holder is running. No script is edited by this amendment | row I5 of section 9; slices F3 and F5; ADR 0015 Consequences |
| CR-12 (resilience, minor), with the open point on signalling a group | Accepted, within the bound the security reviewer set | A signal goes to the holder's own unreaped directly started process, or to a group the holder created for one while its leader is unreaped. An escalation to the group precedes the reaping of the leader, and the reaping ends the authority. The source has to make a signal to a group with a reaped leader impossible, or use the direct handle only. No authority comes from an inherited descriptor, a file or a listing | ADR 0015 D45; section 6; RS5 |

*The points the eighth amendment left to the lead.*

| Point | Ruling | Where |
|---|---|---|
| Y-1, the form of the amendment | A successor record, ADR 0015, with D41–D47 kept as identifiers. ADR 0014's accepted body is restored | “The form” above |
| Y-2, `--no-lease` | With CR-7: refused before the lifecycle changes anything. The hosted CI direction is an open obligation of PR 3 | ADR 0015 D42; open item 19 |
| Y-3, the marker's description is inherited on purpose | Accepted as a candidate, under the conditions of CR-2 and the evidence of RC18. The lease's descriptor stays excluded | ADR 0015 D43 |
| Y-4, recovery after the death of the holder is conditional | Stands. It is supported only on evidence from the real commands, platforms and filesystems; without it, a marker is refused | ADR 0015 D42, D43; RC18 |
| Y-5, a signal to a group | With CR-12 | ADR 0015 D45 |
| Y-6, the base run of R4 | R4 stays required and unfulfilled. No third sample of the unchanged script, no repetition and no launch. The indicative timing does not waive the comparison, and no comparator is made from failed, disturbed samples | open item 20 |
| Y-7, the timing statement in status row D | Kept as it is, as a reference to the record that was checked independently. It makes no new measured claim | status row D |
| Y-8, the two clauses of the spec's security checklist | Kept, with the requirements of CS-1 added and RC17 named as their acceptance check | the spec |

*Conflicts that stay open.* They are listed so that no later reader takes them for settled.

- The lease and the hosted CI job. Section 1 offers `--no-lease` and section 7 starts the hosted job with it. D42 as proposed refuses such a run. The owner approved that CI direction, and it is not withdrawn. PR 3 has to reconcile the two, with review (open item 19).
- The frozen single-writer test of C starts both of its runs with `--no-lease` (edit C10, open item 22). The test is not edited, and its protection stands.
- `cargo clean` under a command that a killed gate left running (RC14). It is disclosed and steered against. It is not prevented, and it is not part of what the owner accepted with D41.
- Recovery after the death of a holder rests on behaviour of the lock and of the real commands that nobody has shown in this project (RC18). Until it is shown for a platform and a kind of filesystem, a killed gate leaves its worktree refused there until the operator removes `target/`.
- The base run that R4 compares against (open item 20).
- The preliminary registry model is kept as it was frozen. Its findings are open and are not repaired here. That this contract has no required history, and binds no identity of a directory before the directory exists, avoids two of them by construction. It closes none of them for that model.

*Why a further review round runs.* The eighth amendment had its two delta reviews. The lead decided on one more bounded round, and its reason is recorded here as the process rules ask. The reviews found three defects that each name what they break. The state files were outside the fixed boundary under which nothing is opened or deleted through a link (CS-1). The table of superseded clauses kept a refusal that contradicts the safe reset (CS-2). A lock that an explicit unlock can release breaks the rule that a target changes only after the directly started processes have exited (CR-2). These are exact defects of the contract and not speculative improvements. The round is limited to this one correction, to the same two reviewers on its exact commit, and to one checkpoint of the lead. The reviewers check the named conditions, the references that follow from them and the placement of the new record. For each condition they say whether the text of the contract closes it and what evidence from source and controls is still due. It is not a new design round and it does not open the way to further broad revisions of the design. The seam commit exists; no walking skeleton is executed while these conditions are open. Finishing the reviews does not accept ADR 0015: the lead records the acceptance or the rejection.

*What stays as it was.* D41 and the risk the owner accepted with it: the security finding on ownership and signal authority is an accepted risk and is not resolved. F is not built and no slice of it is released. The folded gate has not run. C, G and H stay frozen. P2, the bounds, P7, the fixtures of C, RC1–RC23, TV68, the native and integration runs, R4, the names and counts, the timing targets and the nextest qualification are all due. No third sample of the unchanged script is taken, and the figure in status row D stays an indicative, failed, disturbed, single sample. The goal is not accepted.

**Rules and merges.** `check` and `test` both stay required until the owner applies, and the lead verifies, the reviewed main-only change after PR 3 and the evidence are ready (section 7). The owner merges every pull request. This section changes no rule, no AGENTS.md text and no policy.

## Test vectors

Each vector says what must happen. A negative vector must fail for the stated reason; a case that fails for another reason does not count.

Protections, on a miniature workspace (`gate_protections`):

| # | Input | Must |
|---|---|---|
| TV1 | Passing tests, nothing else | All suite steps pass; the inventory lists the fixture's tests; an empty `.cargo` in the sentinel is not a finding |
| TV2 | One failing test, clean home, no CLI | `test` FAIL naming the test; exit 1; `home-hygiene` and `no-real-cli` still evaluated and pass; the log is in the run directory |
| TV3 | A test writes `$HOME/.orchestry/global.yml` unless a redirect variable is set; the workspace's `[env]` sets it; the gate is also started with it set | `home-hygiene` FAIL listing `<HOME>/.orchestry` |
| TV4 | A test execs each shimmed name in turn | `no-real-cli` FAIL naming the CLI and its arguments, once per name |
| TV5 | A workspace with no tests | `test` FAIL “no test executed”; `home-hygiene` and `no-real-cli` FAIL “not evaluated” |
| TV6 | `RUSTUP_HOME` points at an empty directory | `test` FAIL; the other two “not evaluated”; never a clean result |
| TV12 | The witness test is absent, or reports the redirect as set | `test` FAIL naming the mismatch |
| TV13 | Control: a binary built from a passing source, the source then made failing with an older modification time, run by plain cargo on that target: passes. Then `full` on the same tree | `full` FAIL on the failing test; the planted file is gone. Sixth amendment: the expected result stands. The deletion it needs at the start of the run requires affirmative never-used provenance for the planted target (D33, RC12). None can be established until P5 exists, so this vector is unmet until then; it is not passing and not waived, and a `full` run that cannot establish the provenance is refused (RC11). Eighth amendment (D44–D46): the expected result stands and no longer waits for a provenance. The planted `target/gate` is deleted at the start under the lease and the marker's lock, and `full` fails on the failing test. The vector is a real planted stale artifact with a failing test; it is unrun until the folded gate exists |
| TV14 | The same plant in `target/gate-warm`, then `pr` | Result says `reset: content changed without a newer modification time`; `test` FAIL. Seventh amendment: the expected result stands. The reset is carried out only on established cessation of the previous use (D32), so this vector is executed only after both P1 and P5's review of the trace (section 12); it is held until then, not passing and not waived. Eighth amendment: the expected result stands; it no longer waits for P1 or P5. Unrun |
| TV15 | A warm target whose record names another worktree; a `target/gate-warm` that is a symbolic link; a warm target with the marker of a build that did not finish | Reset; refused; for the third case, by D34 and D35: where the cessation of the unfinished build's writers is independently established, `reset: previous build did not finish` (RC8); where it is not, the run is refused and the target and the marker are unchanged (RC7), also after a bounded wait ran out, with the recorded process id gone, or on an operator's acknowledgement (RC9). A marker alone never resets. Seventh amendment: the expected results stand. The resets of the first and of the third case are executed only after both P1 and P5's review of the trace (section 12); no refusal is weakened. Eighth amendment (D42, D46): third case: where the lock of that marker is granted under the lease, `reset: previous build did not finish` (RC8); where it is not, refused, with the target and the marker unchanged (RC7, RC9). A marker whose lock is held never resets; a marker whose lock is free does. Ninth amendment: the second case extends to the state files (RC17), and the reset of the third case needs the recovery to be shown there (RC18) |
| TV16 | A stand-in real home: (a) `.orchestry` present and untouched; (b) a test rewrites a file in it; (c) absent, a test creates it | (a) pass “unchanged”; (b) FAIL listing the path; (c) FAIL “created” |
| TV17 | The gate is started with, in turn: `ORCH_T1_REQUIRE_OLD`, `ORCH_T1_OLD_BIN`, `ORCH_BLESS_FIXTURES`, `ORCH_STRESS_SECS`, a name the code does not know (`ORCH_SOME_NEW_KNOB`). Then with every session variable of D26 set at once | Each of the first: exit 1, `REFUSED`, the name listed and its value absent from all output, no suite process started. The last: the run proceeds, the names are printed as removed, and the witness lists no `orch_var` |
| TV18 | A stand-in real home with more entries than the count bound: (a) nothing changes; (b) a test rewrites a top-level file; (c) in a home that exceeds only the depth bound, a test creates a file below the bound, in a directory at the bound | (a) pass, detail says `partial` and the number compared, never “unchanged”, result has `real-home-coverage: partial`; (b) FAIL listing the file; (c) FAIL listing the directory |

Bootstrap, on a miniature workspace with a stand-in `xtask` (`gate_bootstrap`):

| # | Input | Must |
|---|---|---|
| TV19 | (a) First run of the copied `gate.sh`. (b) Control: the stand-in's source is changed and given an older modification time; plain `cargo build` in `target/gate-xtask` does not rebuild. Then `gate.sh` again. (c) The stamp is deleted, then `gate.sh`. (d) An inherited `CARGO_TARGET_DIR` pointing elsewhere | (a) builds in `target/gate-xtask`, writes the stamp, the binary receives the identity; (b) the directory is rebuilt from nothing and the binary shows the new source; (c) rebuilt from nothing; (d) ignored, nothing is written there |

Inventory, on prepared logs (`gate_inventory`):

| # | Input | Must |
|---|---|---|
| TV7 | A consistent passing log and its executables map | Accepted; rows equal the tests |
| TV8 | A `FAILED` test line with exit 0 | Rejected, “inconsistent” |
| TV9 | Exit 101 and no failed test in the log | Rejected, “inconsistent” |
| TV10 | An executable in the map with no result line | Rejected, “incomplete” |
| TV11 | Two packages with the same test file name; result-like lines inside a `failures:` section; doc-tests | Distinct identities; the section is ignored; doc-tests have kind `doc` |

Selection (`gate_selection`), on a metadata fixture unless marked git:

| # | Changed paths | Must select |
|---|---|---|
| TV20 | source of a crate nothing depends on | that package |
| TV21 | `docs/RUNBOOK.md`, `README.md` | no tests, mode `docs-only` |
| TV22 | source of `orch-domain` | it and every member that depends on it |
| TV23 | source of a mid-graph crate | it and its transitive dependents |
| TV24 | a crate that another uses only as a development dependency | both |
| TV25 | a document and a crate source | the crate's packages; the document does not narrow it |
| TV26 | `Cargo.lock` | everything |
| TV27 | the root `Cargo.toml`; a member's `Cargo.toml` | everything |
| TV28 | `rust-toolchain.toml`; `.cargo/config.toml`; `clippy.toml`; `deny.toml` | everything |
| TV29 | a file under `xtask/`; under `.github/`; under `.config/` | everything |
| TV30 | a file under `fixtures/`; `skills/`; `examples/` | everything |
| TV31 | `Makefile`; `newdir/file` | everything, class `unknown` |
| TV32 | a Markdown file under `crates/<member>/` | that package and its dependents, not `docs-only` |
| TV33 | a rename from one crate to another; a rename from `docs/` into a crate; a deleted crate file; a path under `crates/` that no member owns | both packages; the package; the package; everything |
| TV34 | `docs/ARCHITECTURE.md` | package `xtask` |
| TV35 | malformed metadata; metadata without members; a malformed change record; a path that is not UTF-8 | everything, class `error` |
| TV36 | no changed path | everything |
| TV37 (git) | an unknown base; an uncommitted edit; an untracked file; a symbolic link or submodule change; a path with a space, a newline and a leading dash | everything; included; included; everything; handled as data |
| TV38 | source of `orch-cli`; source of `orch-infra` | `orch-cli` and `orch-infra`, the second with a reason of class `coupled`; `orch-infra` and its dependents (which include `orch-cli`), with no `coupled` reason. Third case (D39), required in PR 2: source of a crate that `orch-cli` depends on and `orch-infra` does not selects that crate, its dependents including `orch-cli`, and `orch-infra` with a reason of class `coupled`; a member that depends only on `orch-infra` is not selected. The frozen G and H do not implement or test the third case (section 12, G1 and H1) |

Every row also asserts that the reasons name each path and its class.

Evidence (`gate_evidence`):

| # | Input | Must |
|---|---|---|
| TV40 | A well-formed evidence directory and its commit | Verified |
| TV41 | One log edited after the manifest was written | Rejected: digest |
| TV42 | A different expected commit | Rejected: commit |
| TV43 | Dirty at the end; `HEAD` moved | Rejected |
| TV44 | A partial run; an `ENV-LIMITED` step; a failed step | Rejected |
| TV45 | No lease; a shared lease; a lease directory override; a lost lease | Rejected |
| TV46 | An evidence copy from a miniature run | Contains neither the repository root, nor the home, nor the temporary directory path, nor a host name; exit 3 because the run is partial |
| TV47 | Evidence whose `judge-source-id` is that of another commit's `xtask/`; evidence with `judge-source-id: absent`; evidence whose id matches the expected commit | Rejected: judge; rejected: judge; accepted on this point |

CI and rules, on real executions (PR 3 and after):

| # | Case | Must |
|---|---|---|
| TV50 | A documentation-only pull request | `check` green in documentation mode; `test` skipped; both required checks satisfied |
| TV51 | A code pull request | `check` and `test` each run once; `test` runs the `pr` suite part |
| TV52 | The `changes` job does not succeed (asserted on the workflow file by a test, and shown once on a throwaway branch) | `check` fails; the pull request cannot merge |
| TV53 | A push to `main` | Everything runs; no selection |
| TV54 | After the owner's rule change | Read back: `main` requires `check`; `release/**` requires `check` and `test`; all other rules unchanged; the saved rollback restores the old state |
| TV55 | The `ambient` job (asserted on the workflow file by a test, and shown on the first push to `main` after PR 3) | It runs on a push to `main` and on no pull request; its command is `cargo test --workspace --no-fail-fast` with no gate wrapper; it is not named `check` or `test`; the push shows it ran beside `test` |

Lease and contention (`gate_lease`), with an isolated lease directory:

| # | Case | Must |
|---|---|---|
| TV60 | Exclusive while exclusive is held, wait 0 | Exit 75 naming the holder; nothing ran |
| TV61 | Shared while shared is held | Both proceed. Required, executed in PR 2 with `fast` as the real shared requester (section 12); handshake-based, not timing-based |
| TV62 | Exclusive waiting on a shared holder; a new shared request arrives | The new request queues behind the exclusive waiter. Required, executed in PR 2 with `fast` (section 12); the acquired holder, the queued exclusive waiter and the new shared requester are each observed through a handshake, and the newcomer runs only after the exclusive waiter completes |
| TV63 | The holder is killed with SIGKILL | The lease is free at once; the stale record is replaced; no signal is sent. The holder has live descendants when it dies, and the lock descriptor is not inherited by them (RS6). The holder is the actual process that holds the lease; it is not replaced by a helper, and a measurement guardian does not stand in for it, and no helper keeps the lease descriptor after the actual holder is killed (D37; section 12, K-5). The target is not touched as a result: the next run on it is refused until cessation is established (RC7). Eighth amendment (D42, D46): the next run is refused while a process the killed holder started directly still holds the description of the marker's lock, and resets once the lock is granted (RC7, RC8). The lease's descriptor and that description are different: the first is inherited by no process. Ninth amendment: the holder closes that description and never unlocks it; the reset after the grant needs the recovery to be shown there (RC18) |
| TV64 | The holder gets SIGINT or SIGTERM | Lease released; result `INTERRUPTED`. Teardown is bounded (INV-T, RS5; the bound has no number yet, D38). Where the cessation of the target's writers is independently established: the cold target is removed, the warm record is published and the next `pr` run reports `reused` (RC5). Where it is not: the cold target is left, no record is written, the result says so (`target: kept (<reason>)`, `qualifying: no`) and the next run is refused (RC6); if the cessation is established later, the next run resets or removes and never reports `reused` (RC8). A handled interrupt alone authorizes none of these (D32, D35, D36; section 12, K-1). HUP is covered as INT and TERM are (RS5). Eighth amendment (D45, D46): “the cessation of the target's writers is independently established” is read as “every process the gate started directly has been reaped within the bound”. A descendant that the gate did not start is not required to be stopped (D41) |
| TV65 | The lock file is replaced while held | The holder records the lease as lost; the run does not qualify |
| TV66 | The lock path is a symbolic link; the file has another owner | Refused with the reason; not followed |
| TV67 | A gate under `lease exec`; the same without the token | `lease: inherited`; waits |
| TV68 | A foreign process named `cargo` during the run; load data unavailable | `foreign-build-activity: yes`; `unavailable`, and the sample is not a valid measurement. A `PATH` stub is not the contract (section 12): F's own tests of its parser and sampler and a native observation cover the case, and a test that needs the stub to be taken is unmet |

Tiers (`gate_tiers`):

| # | Case | Must |
|---|---|---|
| TV70 | `--help` | Names the three tiers, `pr` as the merge condition, `full` as the goal and release gate and as the default |
| TV71 | `--plan` with no tier; with each tier | `full`; each tier's steps, target and lease mode as in section 1 |
| TV72 | An unknown tier or option; `fast` before PR 2; `--warm` with `pr` | Exit 2 with the reason. The `fast` case is stage-specific: it holds only while `fast` is unavailable, and PR 2 replaces it with `fast`'s real behaviour; it is never a permanent assertion that `fast` is unavailable |
| TV73 | A miniature run | Each row has verdict, name, wall time and detail; a total; the result file has `tier`, `part`, `run-dir` and the times |
| TV74 | `--part suite`; `full --warm` | The result says `part: suite` and never `PASSED (tier`; the legacy run says “not a gate” and cannot qualify |
| TV75 | A preflight refusal | Exit 1; the result file says `REFUSED`; the table is printed |
| TV76 | `cargo-deny` not on `PATH`, `--part static` | The `advisories` row is `ENV-LIMITED` with the install command; the run is not green |

## Requirements map

| Req | Decisions | Vectors | Tasks | PR |
|---|---|---|---|---|
| R1 | D1, D2, D4–D6, D18 | TV70–TV76 | F0, C, F | 1 |
| R2 | D7–D12, D14, D26 | TV1–TV12, TV17 | C, F | 1 |
| R3 | D8, D10–D15, D26–D30, D32–D36, D41–D46 | TV3, TV4, TV13–TV19; RC1–RC13, RC14–RC23 | C, F | 1 |
| R4 | D7, D9 | the comparison of the two inventories | F | 1 |
| R5 | D19, D20, D31, D39, D40 | TV20–TV38 | G, H, I | 2 |
| R6 | D19, D23 | TV21, TV25, TV32, TV34, TV50 | G, H, I, J | 2, 3 |
| R7 | D1, D6, D23, D25 | TV51–TV53, TV55 | F, J | 1, 3 |
| R8 | D24 | measured records | K, L | 4 |
| R9 | — | per-binary measurements and the changed-test ledger | D, M | 5 |
| R10 | D2, D16 | fact check of the final documents | N | 6 |
| R11 | D9, D18 | inventories and timing records | D, K, O | report |
| R12 | D1, D15 | measured wall times | D, O | report |
| R13 | — | each PR's diff and status | all | all |
| R14 | D17, D27, D34, D46 | TV40–TV47, one real run | C, F, J | 1, 3 |
| R15 | D23 | TV54 | J, owner, lead | after 3 |
| R16 | D21, D22, D32, D36–D38, D41–D47 | TV60–TV68; RC5–RC7, RC8, RC18, RC19, RC23 | C, F | 1 |

## Tasks

Owners are roles. Each task runs in its own worktree and branch, never shares a `CARGO_TARGET_DIR`, and commits only the paths in its scope. Readers review a frozen commit and write only their own report.

| Id | Task | Covers | Scope (paths) | Depends on | Verify | PR |
|---|---|---|---|---|---|---|
| A | Design: spec, plan, ADR (architect) | R1–R16 | `docs/specs/2026-11-14-tiered-checks.md`, `docs/plans/2026-11-14-tiered-checks.md`, `docs/decisions/0013-tiered-verification-gates.md`; for the reconciliation also `docs/decisions/0014-gate-target-recovery-and-selection-coupling.md` and the index rows in `docs/decisions/README.md` | approval | links resolve; `git diff --check` | 1 |
| B | Recover the original CI failure of the daemon-harness test; hypotheses; bounded reproduction (triage) | R7, R9 | own report | approval | the original log is cited | evidence |
| D | Baseline measurements and attribution of every binary above 30 s (performance engineer) | R9, R11, R12 | own report and timing records | approval; exclusive lease while measuring | records regenerate from the logs | evidence |
| E | Challenge: can one folded run replace three without a false green (red team) | R2, R3 | own report | A | verdict on the frozen design | evidence |
| F0 | Registry seam: `Gate` entry, argument types, stubs (release engineer) | R1 | `xtask/src/main.rs`, `xtask/src/gate.rs`, stub `xtask/src/gate_selection.rs` | A, E disposition | `cargo test -p xtask`; `cargo xtask crate-graph` unchanged | 1 |
| C | Gate tests, written to fail first (test engineer) | R1–R3, R14, R16 | `xtask/tests/gate_tiers.rs`, `gate_protections.rs`, `gate_bootstrap.rs`, `gate_inventory.rs`, `gate_evidence.rs`, `gate_lease.rs`, `gate_witness.rs` | F0 | Against F0: record the expected red result, which is exit 2 “not available yet” and says nothing about any planted protection. Against implemented F: each negative case fails for its own stated reason, after its matching positive control returns 0 (section 12) | 1 |
| F | Folded gate, timings, lease, evidence (release engineer) | R1–R4, R7, R14, R16 | `xtask/gate.sh`, `xtask/src/gate.rs`, `xtask/src/gate/**` | C, D baseline, F-SIGNAL-SEAM (section 12) | C's tests pass; the old and the folded run compared at one commit (R4); `./xtask/gate.sh full` on Mac and native Linux | 1 |
| G | Selector (senior engineer) | R5, R6 | `xtask/src/gate_selection.rs`, `xtask/src/gate_selection/**` | F0 | inline unit tests; H's table. Frozen so far with inline tests and producer probes only; H against G is due (section 12) | 2 |
| H | Selection table tests, from the vectors and independent of G (second test engineer) | R5, R6 | `xtask/tests/gate_selection.rs` | F0 | fails against the stub: H rejects the stub's unavailable reason, so even the select-everything rows are red (33 of 34 outer tests; only the half-pair usage case passes, section 12); it passes only with G and shows nothing before that | 2 |
| I | Integrate the selector with `fast` (release engineer) | R5, R6, R12 | `xtask/src/gate.rs`, `xtask/src/gate/**` | F, G, H | `cargo test -p xtask --test gate_selection`; `./xtask/gate.sh fast --base <base>` on the declared workloads | 2 |
| J | CI workflow, with the `ambient` job; proposed rule configuration and rollback, for review (release engineer) | R6, R7, R14, R15 | `.github/workflows/ci.yml`, `xtask/src/linux.rs` (the test that mirrors it) | I | TV50–TV53 on real runs; TV55 | 3 |
| K | nextest pilot against the sequential baseline; 20-run qualification per platform; a series stops at its first failure, which is kept and diagnosed, and a fixed candidate starts a new series (performance engineer) | R8 | own report and records | F; native Linux; exclusive lease | records per platform | evidence |
| L | Adopt nextest (release engineer), only if K qualifies | R8 | `.config/nextest.toml`, `xtask/src/gate/suite.rs`, `xtask/src/gate/tier.rs`, `.github/workflows/ci.yml` | K, J | same inventory by name; the 20-run logs; dependency review and pinned version | 4 |
| M | Slow tests, one slice per file group (senior engineers, separate tasks) | R9 | the exact test files and trivial clock seams named after D and B | D, B | a failing regression first; assertions and timeouts unchanged; independent check by a test engineer | 5 |
| N | Rules and documentation (technical writer) | R10 | `README.md`, `AGENTS.md` (after the owner's word), the spec and plan status, the comments in `xtask/gate.sh` | implemented interfaces; all decisions | every command runs as written; fact check | 6 |
| O | Final validation, no source edits (release engineer) | R11, R12 | — | all accepted slices | `./xtask/gate.sh full` on Mac; native Linux CI; timings and inventories checked against the logs | final |

Order: A → E → F0 → C, G, H in parallel → F → I → J → (L) → N → O. B and D are independent inputs; M follows their findings. F0 is the one change to the approved order; without it the fallback of section 8 applies. “In parallel” is authoring only: the three are validated one after another on the host, and F waits for more than C (section 12).

One heavy build or measurement per host at a time. Measurement windows hold the exclusive lease; documentation, review and reading continue.

## Status

| Item | State |
|---|---|
| A | design v2 committed: challenged once, reconciled; frozen at `e96803e50c2815100e96ee55b439f392b0b5d2b4`. ADR 0013 accepted at revision 2. Reconciliation of D30 and D31 written as ADR 0014, proposed (fifth amendment). Its security and resilience reviews each returned a pass with conditions; the corrections are made as its revision 2 (sixth amendment). The same reviewers re-checked the corrected commit and each passed it with conditions; the lead accepted ADR 0014 as that revision together with the lifecycle clarification (seventh amendment). The acceptance is of the design and clears no runtime hold. The original security reviewer's check of the seventh amendment's exact commit is pending. Eighth amendment: ADR 0014 amended by its revision 3; D41 (the owner's decision) binding, D42–D47 proposed; the security and resilience check of that exact commit and the lead's ruling are pending. Ninth amendment: both reviewers passed that commit with conditions. The contract is corrected and now stands in ADR 0015, proposed; ADR 0014 is restored to its accepted text. The same reviewers' check of the corrected commit and the lead's ruling are pending |
| F0 | committed locally as `12c263bc8e43df6bdf05efa770876ccd6eabc199`, not in a pull request. Targeted verification by its producer: `cargo test -p xtask`, `crate-graph`, `fmt --check` and 18 dispatch checks. Not run: clippy, any gate, CI, the full suite. Every tier still answers exit 2 (section 12) |
| C | frozen at `373ea896c3d6149fa5c9c43fc12f22228d57033c` (section 12; parent `412523136b3e5ab4b8efdb7146747637f28ae5fe`): N1, SR-10 and G-1 accepted by a static reading. Since the fourth amendment the eleven filesystem controls (eight target, three retention), which start no child process, have been executed on native macOS: each passed, failed under its own mutation and passed restored (section 12, fifth amendment); that is evidence for the N1 and G-1 helpers only. SR-10 has no executed control. Fixture controls on macOS only at the parent; lifecycle scenarios held; TV68 correction due; FS2 a block (independent descendant cessation, safe scratch lifetime after a normal finish); SR-1, SR-3 and SR-6 met statically with no runtime credit; recovery holds K-1 to K-4 (including cold-target removal) and holder K-5 carried into ADR 0014 D32–D37 (accepted, seventh amendment), with the edits C1–C7 due and not made, and C8 and C9 added to that list by the sixth amendment; the numeric RS5 grace open; RC1–RC13 unrun; not accepted. Eighth amendment: C stays frozen and not accepted. The edits C1–C9 are restated for D41–D47 (section 12); none is made or authorized. Ninth amendment: C10 is added |
| G | frozen at `fddb1281e1b51ccfca721c84d6fe1edcd6ffff0f`: inline tests and producer probes only; implements the superseded narrower trigger of D31; the trigger of D39 (edit G1) is PR 2 work; not accepted |
| H | frozen at `6c518360cb09dbc29751c3a3c269a2c148d183c7`: F0 expected red, 1 pass and 33 fail; not run against G; edits H1 and H2 due in PR 2; not accepted |
| TV61, TV62, shared-fast RS1 | required in PR 2 (section 12); not yet executable |
| RS1–RS3, RS5–RS7, INV-T and the security and release cases of section 12 | required in PR 1; none implemented or run |
| D | released by the owner as a simple measurement (section 12, seventh amendment): one cold sample of the unchanged earlier gate script under the cooperative lease, best-effort on a shared machine, a disturbed sample kept and marked, no containment supervisor. The first measurement supervisor is not used; its reviewers' findings are valid and open and are no longer prerequisites of this measurement. No baseline is recorded in this plan yet. The release covers no folded run and is no evidence for F. Eighth amendment: two samples of the unchanged script were taken since; both failed and were disturbed. The owner accepted the second, 3221.471945 s, as an indicative figure only: a failed, disturbed, single sample, not a green and not an idle baseline. No third sample of the unchanged script is taken. The records are in the lead's goal record |
| F, F-SIGNAL-SEAM | held (section 12). Eighth amendment: no longer held for want of P1 or P5; held for the review of D42–D47 and the lead's ruling, then for the lead's decision on the first slice (section 12). F-SIGNAL-SEAM (P2) is open. Ninth amendment: held for the reviewers' check of the corrected D42–D47 in ADR 0015 and the lead's ruling |
| all others | pending |

## Test plan

Observer HOME repair (2026-11-15): first add a startup HOME record and assertion
to the existing native Python probe and show that it rejects the original Rust
launchers. Then give both qualification and propagation commands a private
observer home before exec; retain ordinary Python cache behavior and all native
assertions. Run the scratch and worktree qualification controls and propagation
under separate fresh outer homes, retaining recursive before/after inventories,
startup records and native cases. Run focused affected tests, build, scoped
clippy, fmt and crate graph at the frozen bytes. Integration fixtures stay
unchanged. The independent performance task consumes the resulting artifact for
the corrected folded measurement; no broad workspace measurement belongs here.

The spec's acceptance checks; the vectors above; the CI set on every pull request. `./xtask/gate.sh full` on macOS and on native Linux for PR 1 and at the end, because the work changes process handling and the gate itself. PR 1 also runs the gate of the base commit once at the same tree, for the comparison of R4. Both runs of that comparison hold the exclusive lease on an otherwise idle host. One run on each side cannot tell a failure caused by the fold from an intermittent one, so every test whose result differs is then run by itself in both environments. The report lists every difference with what those runs showed, including the ones that did not repeat; an intermittent one is triaged under R7. None of this is a rerun to obtain a pass. Timing and qualification runs hold the exclusive lease on an otherwise idle host. Reviewers use bounded disposable probes; no probe uses a real home or a real agent CLI. No user interface changes, so no tmux end-to-end test is added.

Reviews: each pull request gets independent code, security and resilience reviews of what it touches, at a frozen commit. Security covers subprocesses, paths, the untrusted diff and CI; resilience covers failure, interruption, cleanup, the lease, kept diagnostics and rollback. A fact check covers timings, inventories and public claims. One red-team pass challenges the fold (task E). A blocking finding is fixed and reviewed again or goes to the owner; it is not overruled.

Price, from the approved plan: at least 40 nextest qualification runs (20 per platform), plus baselines, pilots, the fold comparison, the negative cases, CI validation and the final gates. At an illustrative 10 minutes each, qualification alone is 400 machine-minutes; that is arithmetic, not a measurement.

## Rollback / compatibility

No product data, on-disk format or protocol changes. Each pull request is reverted by itself, in reverse order of dependency; reverting PR 1 restores the three-run script. The rules change has its own rollback: the saved ruleset. `target/gate-result.txt` keeps its place and its three states and gains lines; a reader that looks for `verdict:` still works. `--warm` and `--keep` keep working. The new directories (`target/gate-warm`, `target/gate-runs`) are inside `target/` and ignored by git. No test is deleted and no failure is hidden to meet a target.

## Docs to update

- PR 1: the header comment of `xtask/gate.sh`; `docs/decisions/README.md` (index rows for 0013 and 0014; both were added with the fifth amendment and are updated when a status changes). One sentence of AGENTS.md becomes untrue in PR 1 (“its `advisories` step silently passes when cargo-deny is missing”); see the open items.
- PR 3: the comment at the top of `.github/workflows/ci.yml`.
- PR 6: AGENTS.md (pre-PR check, workflow, release step, roles), README “Development”, this plan and the spec set to `done`. The text on what each tier proves must carry the stated limits: no tier runs the ambient configuration and the `ambient` job reports after the merge (D25); a gate refuses opt-in test variables (D26); `real-home` may be `partial` (D28); `no-real-cli` and `home-hygiene` do not see a child with its own environment (D12, D29). `docs/RUNBOOK.md` has no developer check section today and needs none. Eighth amendment: that text must also say what D41 accepts: a process that a test or a build script left behind, and that the gate did not start itself, can write into a target that a later run trusts, and no tier detects it. Ninth amendment: it must also say that `target/` is not to be removed, by `cargo clean` or by hand, while a command of a killed gate may still be running, and why.

## Open items

For the lead; none blocks the design challenge.

1. F0 (section 8): settled. The seam-first commit is adopted and committed locally on the PR 1 branch (section 12).
2. The test engineer's scope grows from two files to seven (section 8). They are disjoint from every other task.
3. AGENTS.md in PR 1: settled. The one sentence about `advisories` is corrected in PR 1, in the same change that makes it false, by the technical writer, who also owns the decision index row; the broader verification policy stays in PR 6.
4. D13 can fail because another `orch` process changed the real global directory during a gate. If that proves frequent, it needs the owner: accept manual attribution, or run gates with `orch` idle.
5. D8 and D26 keep `ORCH_*` out of the suite's environment. A test that relied on an inherited variable will show up in the R4 comparison. The session list of D26 is a constant; when `orch` starts exporting a new variable to agent sessions, a gate started from such a session is refused and names it, and the list gains a line.
6. Unverified and settled only by running: GitHub's treatment of a job skipped by condition under this ruleset (TV50); nextest's reading of `[env]` (section 3); file locking and `ps` on Linux (F13, section 6); the cost of a from-nothing build of `xtask` (D27); that creating a file changes its parent directory's modification time on both platforms (TV18 c).
7. D25: settled. The `ambient` job runs on every push to `main`, never on a pull request (A19 is not taken). It is new work in task J.
8. A suite that hangs holds the exclusive lease. Settled for now: bounded termination (INV-T) is a PR 1 obligation; an internal suite deadline is optional and can only fail the run (section 12).
9. The inventory parser reads one merged log (section 3). It fails closed, and the merged-output cases of section 12 are required tests. Whether to parse two streams is for the code review of PR 1.
10. PR 3 decides and measures what the CI cache saves (section 7).
11. Possible follow-up, not in this plan: a source check that flags a `PATH` with host install directories in test code (D29).
12. D31 broader coupling (section 12): the lead's decision is carried into ADR 0014 D39 and D40, accepted (seventh amendment). Open: the selector change G1, the test edits H1 and H2, the two-marker probe on macOS and native Linux and the isolated `concurrent_index` run, all PR 2 work and none started.
13. N1 (target path comparison), SR-10 (the interrupt fixture) and G-1 (scratch retention while unwinding) are accepted by a static reading in C `373ea896c3d6149fa5c9c43fc12f22228d57033c`. The eleven filesystem controls of N1 and G-1 and their mutations have since been executed on native macOS (section 12, fifth amendment); that is not evidence for the gate. SR-10 has no safe executable control before the lifecycle seam exists and is unrun. The TV68 observation seam is due in C and F before PR 1 (section 12). The signal and lifecycle hold has no resolution yet.
14. K-1 to K-4 (reuse after a handled interrupt, reset after a hard kill, the outcome of a bounded wait, the scope at normal completion, and the removal of the cold target after a handled interrupt) and K-5 (holder identity) are reconciled with D30 in ADR 0014 D32–D37, accepted with the lifecycle clarification (section 12, fifth to seventh amendments). The decisions say what the gate must not do without established cessation. They do not say how cessation is established: prerequisite P1 is open, has no candidate on a macOS host where all agents share one account, and blocks F and PR 1. The test edits C1–C7 are due and not authorized yet. Eighth amendment: the owner's decision (D41) removes P1 as a prerequisite. K-1, K-2 and K-4 are changed and K-3 and K-5 stand (section 12).
15. The numeric bounds are unmet and deliberately unchosen (D38, P4): the handled-interrupt grace, the wait for children after a signal, and the waits for cessation at the end and at the start of a run. The original owner of F and the release states whether they are distinct or one bound and supplies every supported value once P1 has a workable route, the reviewers assess the set, and C's budgets follow it (section 12). The runbook for retained `/tmp/gate-contract-*` scratch is future work. Eighth amendment: the set is now three bounds (D47); none has a value.
16. ADR 0013 is accepted at revision 2, the design baseline; its body is unchanged. ADR 0014 is accepted (seventh amendment): its revision 2 together with the lead's lifecycle clarification of D33, after the same security and resilience reviewers' re-check; the lead recorded the acceptance, and finishing a review task did not. Only the clauses named in its table are superseded (D30, D31) or qualified (D14, D15, D17, D21), in ADR 0013's status line and in the index, and the rest of ADR 0013 stands. Open: the original security reviewer's check of the seventh amendment's exact commit, limited to the faithful carrying of the clarification, the agreement of the status statements and the absence of any weakening of P1 or P5. The acceptance clears no runtime hold. Eighth amendment: ADR 0014 is amended by revision 3. D41 binds; D42–D47 are proposed until the lead rules after the security and resilience check of the exact commit. Ninth amendment: on the lead's ruling the amendment is a successor record, ADR 0015 (proposed), and ADR 0014 is restored to its accepted text with only its status line changed. D41 binds; D42–D47 stay proposed until the same reviewers have checked the corrected commit and the lead has ruled.
17. Decided by the lead and carried by the sixth amendment: a run whose cessation is unresolved does not qualify in any tier (D34, P7). Still open: the overall verdict and the exit status of such a run and the fixed substrings (F's interface obligation); the durable provenance P5, which is load-bearing, has no design and blocks every start-of-run deletion of an existing cold target, TV13 included; the wording of the refusal for unresolved writers and for unknown history (section 11). Confirmed by the reviewers and the lead: the end time of the warm record is taken when cessation is established (D35), and no combination of the insufficient signals of D33 establishes cessation. Eighth amendment: the durable provenance P5 is no longer required as a registry; the local state of D43 replaces it and needs its own review. TV13 no longer waits for it.
18. D40 is stated for every tier that runs a path-coupled test. Whether section 3's `--no-run` command builds the `orch` binary for a `-p` selection is unverified until the two-marker probe runs.
19. Eighth amendment, for the lead's ruling. (a) The form of the amendment: the decision index asks for a new record when an accepted decision changes; revision 3 was written into ADR 0014, with decisions 32–40 kept word for word, because this amendment was limited to the existing files. A separate record 0015 with the same text is the alternative. (b) `--no-lease <reason>`: D42 asks for the lease “in the mode its tier takes”. A run started with `--no-lease` holds none, by the caller's recorded statement, as on a hosted runner (section 7). Proposed reading: it proceeds on the lock of the use marker alone and never qualifies (D17). (c) The description of the marker's lock is handed to the commands the gate starts; the earlier ruling that a target lock is not inherited by a payload was made for the registry design and is changed by D43. (d) Recovery after the death of the holder is supported on a platform only where RC18 has been shown there (D42). Ninth amendment, the lead's rulings. (a) A successor record, ADR 0015; this amendment makes it. (b) Not adopted. The lifecycle needs the configured lease, and a run with `--no-lease` is refused before it changes anything (D42). Open, and not resolved here: section 1 offers `--no-lease`, and section 7 starts the hosted CI job with it. How that job uses a gate target is for PR 3 to reconcile, with review; the approved CI direction stands until then. (c) Accepted as a candidate, on the conditions of D43 and the evidence of RC18. The lease's descriptor stays excluded. (d) Stands: supported only on evidence, for each platform, kind of filesystem and command; elsewhere refused.
20. Eighth amendment: the comparison of R4 needs one run of the gate of the base commit at the same tree (test plan). The owner has ruled out a third sample of the unchanged script as a baseline. Whether the run for R4 is that excluded sample is the owner's to say, through the lead, before PR 1 runs it. Ninth amendment, the lead's ruling: R4 stays required and is unfulfilled. No third sample of the unchanged script, no repetition and no launch is authorized. The owner's acceptance of an indicative timing does not waive the comparison of the ordinary with the folded run, and no comparator is made out of the failed, disturbed samples. How the base run of R4 is obtained is still open.
21. Eighth amendment: the fixed text and exit status of the refusal for a marker whose lock is not granted, for the cold target as well, and of a kept target, are F's interface obligation (P7), reviewed before C asserts them. Ninth amendment: the content floor of the marker's refusal is decided (D46); the strings and the exit status are still F's.
22. Ninth amendment: the frozen single-writer test of C starts its runs with `--no-lease`, which D42 as proposed refuses (edit C10). The protection it checks stands. How its runs hold a configured lease is for the owner of C and the reviewers, before C′.
23. Ninth amendment: `cargo clean` under a command that a killed gate left running is a disclosed residual (RC14, D43). Keeping the marker outside `target/` would close it for `cargo clean` and was not adopted (ADR 0015, alternative A40). It is the stronger remedy if the lead or the owner later want that case covered.

Fast has a known source-scanner gap: the orch-engine guard
`token_eco_preparation::dispatch_is_the_only_production_caller_of_adapter_execute_and_awaits_preparation_first`
reads every crate's source without a Cargo edge. The orch-infra guards
`spawn_gate` and `synthetic_spawn_domain_guard` also scan crates; D39 covers them
incidentally while every crate reaches orch-cli. This adds no coupling policy.
Fast is an iteration signal; the full PR check remains the merge check.

## PR2 draft completion: corrected subcommand argv and diagnostic creation

The retained fa7530ff draft failed before rustfmt: Cargo rejected a global
manifest option. Continue on that clean branch with subcommand-first commands:
`cargo fmt --manifest-path <absolute Cargo.toml> --all`, then final `--check`.
Before compile, audit build/test/clippy/metadata/fmt help under the private
installed 1.99.1 recipe; do not install anything. Complete metadata call trace,
armed/saved boundary markers and cleanup diagnostics with explicit0600 creation
under existing immediate0700 parents. Source mutation inputs remain fixture
source, not capture evidence. Preserve normal child022 and finish/reap before
mode assertions. Add diagnostic creation mode assertions using actual APIs.

Accept all original S-PR2-1, SRE F-1/F-2, P-L1/P-L2, code F-1/F-2/F-3 and
SRE F-4 dispositions in the prior correction plan. No closure from drafted code:
require fixed/reverted boundary controls, independent omitted-package failure,
real unfiltered witness/map/inventory and extra-test filter negative, default
file/directory negatives, direct shared-authority pr/full/cold negatives,
unchanged TV61/TV62/RS1 Linux-container fixed/mutant evidence, scoped build,
fmt/clippy/crate-graph and complete exact-head xtask pre-map/raw/inventory.
SRE F-3 bootstrap lifetime remains carried minor; no redesign is authorized.
Stop on first unexpected failure, retaining immutable channels/status/source.
FS1/D45/option3 remain accepted, not fixed; native acceptance remains held.


### D27 fixture-generator dependency coverage

The judge also compiles `orch-core`, `orch-domain` and `orch-infra` through
`fixture-gen`. Its input set therefore includes every tracked and nonignored
untracked file beneath those three crate directories, including their manifests,
embedded role/template data and any build scripts. All `crates/*/Cargo.toml`
workspace member manifests are included because workspace resolution can affect
the build; root manifest, lockfile, toolchain/config and `xtask/` remain inputs.
The bootstrap, live capture and commit verifier use the same expanded set and
retain existing bounds, path refusals, stamp publication and qualification rules.
Workspace membership changes require updating the literal manifest lists in both
implementations; `ls-tree` and `ls-files` do not share wildcard semantics. Future
normal workspace dependencies require extending the crate directory set before use.
Registry dependencies remain pinned by `Cargo.lock`; no manifest or dependency
version changes are part of this correction.

This changes the judge identity. It does not migrate or rewrite old evidence:
verification with the corrected judge rejects an old receipt whose identity used
the smaller set. Retain its original judge for historical verification, and
produce fresh fast/PR evidence on the integrated candidate. A dependency compile
failure now prevents bootstrap (and CI selection, which also builds `xtask`)
before a gate stage starts; it must be reported as a bootstrap/selection failure,
not a passing or failing suite. CI selection policy and stage contracts are
unchanged. Dependency source edits now reset the bootstrap cache as D27 requires;
no runtime or cache-performance claim is made.
