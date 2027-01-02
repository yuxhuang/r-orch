# SQLite storage for release 1.1

status: proposed
owner: architect; the lead turns the task table into tasks; the owner approves at the gate after the entry steps
date: 2026-11-20
spec: [../specs/2026-11-20-sqlite-storage.md](../specs/2026-11-20-sqlite-storage.md)
decision: [ADR 0017](../decisions/0017-sqlite-storage.md) (proposed); [ADR 0023](../decisions/0023-unit-of-work-on-the-writer-thread.md) (accepted)

## Goal

Release 1.1 keeps all state in one SQLite database per daemon, reached by the engine only through storage port
v2, with a one-way import from 1.0 and the `orch db` commands. Every PR on the way leaves `main` green and
working, and the file backend works on `main` until the PR that removes it.

## Non-goals

Everything the spec lists as out of scope and as a non-goal. In this plan specifically: no tag and no version
bump; no change to the dashboard beyond what the new protocol forces; no product code before the owner's
approval gate (T7). Since the owner's decision of 2026-11-21 (the spec's record I): no measurement of event
throughput or of latency, no performance tuning and no event fallback. Since the owner's ruling of 2026-11-23
(the spec's record K): every release from 1.1 through 2.0 is developed, tested and qualified on Linux only, so no
task of this plan waits for a macOS result, and a macOS-only gap is an issue in the [After 2.0](https://github.com/yuxhuang/r-orch/milestone/20) milestone.
The Linux sleep/wake check of spec R42 (a supervised process through a real suspend and resume of an isolated,
authorized Linux host; issue 110) is not part of what is withdrawn. It is pending, and the release that ships 1.1
and each later release says in the README upgrade notes, the CHANGELOG and the release PR that it was qualified
on Linux only (spec R88 and R136).

## Owner decisions of 2026-12-21

- **T17 and T26 ([#899](https://github.com/yuxhuang/r-orch/issues/899), E394).** For each of
  `task.definition.apply` and `agent.definition.apply` with `input_transfer`, verify that the client
  strips a supplied key, generates none when omitted, and sends no automatic retry after a lost reply.
  Verify that the daemon refuses an explicit key without applying the change. The transfer forms
  stay blocked pending separate decisions and evidence on fresh stale custody and error precedence.
  T26 documents unknown commitment after a lost reply and the limits of a fresh upload or reread.
  For each inline `document` form, retain G8 replay and changed-body conflict checks on the authorized
  keyed route. Manual recovery wording requires evidence that the caller can privately recover the
  effective key, original typed body and age. Keep #856 separate.
- **T20 (R87, E401 B).** In 1.1, verify zero accounting version probes and no extra child for version
  collection, SQL NULL without resolved launch evidence, and independent diagnostics with no later
  fill. See [T20 R87 qualification](#t20-r87-qualification).
- **T12/T13 and T15/T23 ([#900](https://github.com/yuxhuang/r-orch/issues/900), E399 A).** Before T24
  activation require integration evidence that maintenance (including lease expiry) and every release
  path preserve the exact lease for an unchanged owned root with an outstanding refusal. For restore,
  score refusal and pre-marker stop as retained, a standing marker as frozen, exact abandonment as
  restored, and completed forward restore or the manual forward choice as disposed only under D-1
  with the replaced state set aside whole. Verify refusal across a physical restart and the atomic
  cascade separately. T26 records that external drift can silently lose the refusal, and T27 carries
  the evidence. See [restore qualification](#restore-disposition-qualification),
  [expiry qualification](#lease-expiry-qualification) and the [integrated gate](#integrated-900-gate).

### T20 R87 qualification

Use the existing Linux checks below. The native tests exercise the listed local finish outcomes through the inactive
SQLite owner. T20 still owes usage evidence for every outcome under R86, including paths that bypass the
ordinary finish. Missing model or version information must not change the run outcome.

| Existing test | Expected evidence |
|---|---|
| `usage::a_normal_run_reports_exactly_the_counters_its_cli_supplied` and `usage::a_run_that_fails_after_reporting_usage_keeps_it_including_zero` | The collector keeps the requested model when there is no reported model, and uses the reported model when it learns one. Unknown token counts stay unknown, and reported zero is retained. |
| `orchestrator::lifecycle_v2::coordinator::tests::interrupted_usage::reported_model::a_run_nobody_named_a_model_for_keeps_it_unknown` | Success and failure keep the model unknown when neither the request nor the CLI names one. |
| `usage::a_diagnostic_that_learns_a_version_gives_a_run_none` | A successful explicit diagnostic on the same adapter supplies no version to the collector on either success or failure. |
| `usage_accounting_absence::native_claude_finish_starts_no_version_probe_before_any_diagnostic` | The launch is the only child before the explicit diagnostic. Its successful version result does not fill the finished run. SQL NULL survives reopen and the version-write observer stays empty. |
| `usage_accounting_absence::native_codex_finishes_keep_sql_null_across_diagnostics_and_physical_reopen` | Success, failure and timeout settle with SQL NULL across physical reopen, with one run child per launch, only the explicit diagnostic version children, and no committed version writes. Successful and failed diagnostics are both exercised. The settled model and token counts are checked through `read_run_usage`. |
| `orchestrator::lifecycle_v2::coordinator::tests::prespawn_usage::sqlite_prespawn_failure_preserves_model_and_unknown_version_after_reopen` and `orchestrator::lifecycle_v2::coordinator::tests::prespawn_usage::sqlite_prespawn_cancellation_preserves_model_and_unknown_version_after_reopen` | The failed or cancelled pre-spawn finish retains a usage record with unknown version after SQLite reopen, preserves the requested model or leaves it unknown when absent, and charges no tokens. |

Probe-specific qualification is deferred to [#902](https://github.com/yuxhuang/r-orch/issues/902)
after 1.1. Revisit it only after separate design approval for launch resolution and evidence of the resolved
executable path actually used in production. The retained E396 and E395 A terms cover daemon ownership of
one probe per CLI kind per generation, one fixed kill timeout, and a single sample before ordinary
completion locking. Failed starts sample only. Runs never wait or hold a lease for a probe. Cold,
in-flight and unavailable versions stay NULL without later fill. Diagnostics stay independent. Log
an unreapable probe and keep that kind NULL without retry in the generation. Require a proven match
to the launch executable without another lookup, reject placeholders, and cover concurrent finishes,
shutdown and a fresh generation. These probe cases are outside the 1.1 qualification.

### Restore disposition qualification

Apply the [spec's four restore outcomes](../specs/2026-11-20-sqlite-storage.md#restore-disposition-and-finish-disclosure)
together across the spec, this plan, T23 acceptance and T26 operator documentation. D-1 supplies
the signed scope for forward disposition. All runtime rows below are pending. Qualify on Linux
with synthetic fixtures, separate OS processes and fresh real store readbacks. Exercise the
offline restore command and the applicable production recovery paths. #596 owns the post-restore
fencing rows and stays separately required.

Use a checked synced finish for a genuinely parked typed R39 refusal after atomic rollback, with an
unchanged owned in-progress root, unfinished Run, Agent binding, exact lease and dependent rows.
Use a separate synced-but-unattempted fixture. Record lease fields and spool bytes, ownership and
revisions, attempts, Retry, results, usage, totals, intents, counters and events. Use ordered
observations and fresh persisted readbacks to establish continuous custody. Check both archive
and live sides at disposition; a new fence or terminal Run supplies no settlement evidence.

| Restore vector | Pending acceptance evidence |
|---|---|
| TV-1 | Decline the extended confirmation; exercise non-interactive exit 2 without `--yes`, damaged backup, R117 refusal and one byte short of required space. Each preserves live custody with no new live WAL/SHM. Restart sees the original typed refusal, exact lease and both claim fences. |
| TV-2 | Stop at every staging and temporary-marker cut before marker rename, and fail a copy. Live state stays byte-exact; next start removes scratch unread and meets TV-1 restart checks. |
| TV-3 | Confirm R100 refusal naming the exact matching process and replaced state. With the existing `--stop-runs`, stop only the exact group and continue into the TV-6 cases. A reused PID with different identity neither refuses for that process nor is signalled. |
| TV-4 | Stop at every out/in rename, including spool moves and inside final verification. Compare exact replaced bytes and empty staged spool. Require marker refusal for start and other offline commands, no mixed-state writes and no SQLite open at a live name. |
| TV-5 | Abandon from each supported TV-4 cut, including interrupted back cleanup. Match the marker-time capture byte for byte. After restart, retain the exact fence including persisted lease fields, refusal and both claim gates. Observe no acknowledgement, closure, release, launch or expiry of the protected state. |
| TV-6a | Unrelated backup, uninterrupted or continued from every forward cut. List the held Run as absent in backup; compare completed live and archive layouts, dispatch off, new lineage and generation, no live backup lease, empty live spool, complete archive, and refusal of abandonment after staging removal. |
| TV-6b | Same-state backup taken during the refusal. Cover typed, `--yes` and valid `--continue` from every forward cut. Compare the disclosure and paired readbacks. Archive has byte-exact finish, original lease and in-progress root. Live Run and owned root are cancelled, lease and Retry removed, Agent idle. Dependents equal the backup with zero cascade writes. Compare with TV-6a and TV-14. |
| TV-7 (#596) | After forward restore, reject earlier-lineage renew, release, append and finish without row changes before and after restart. A valid new-lineage control succeeds. |
| TV-8 (#596) | Confirm the restore footprint for an earlier-lineage record of the finished Run with no lease. It is retired and counted with no row change. With the Run absent in the backup, the record parks and is reported without application. |
| TV-9 | Backups and archives retain E41 marker history. Nothing in that history can suppress R100 staged closure or grant authority in the new lineage. The refused finish has no settlement marker. |
| TV-10 | Clean no-spool-entry restore succeeds with R44 dispatch off and reason “restore”. |
| TV-11 | Step 1 with zero, one and several valid held finishes; invalid and unreadable entries; whole listing failure. Exercise each backup Run/Task effect class, typed, unattended and continuation handling of unknown inventory, checked IDs and safe output. Compare names, bytes and no WAL/SHM creation at live or backup names, including retention of the invalid file and decline. |
| TV-12 | Plant an invalid marker after each TV-4 process stop. Follow the T26 whole-state back procedure with marker removal last. Recheck TV-5, both claim gates and exact custody on restart. |
| TV-13 | Repeat TV-12 using the whole-state forward choice, including unavailable inventory. Compare TV-6 live state and byte-exact archive; prove the narrow no-record exception and TV-8 fencing. |
| TV-14 | Clean control with “0 held finishes” before confirmation and in the report. Preserve the rest of the expected TV-10 outcome. |
| Lost reply | After confirmed forward completion and marker removal, compare a labelled recomputation to original disclosure with identical inputs, then make the original backup unavailable and vary readability separately. Report what can be checked and what could not be listed. No claim of exact historical output, consent mode, human reading, settlement or prior commit. |

| Restore proof | Pending requirement |
|---|---|
| PO-1 | Under R76, directory lock and manifest checks, compare the prompt and report for uninterrupted and every-cut continuation. Require equality only for the same original backup, readable inputs and stable checks. Include the lost-reply row. |
| PO-2 | TV-11 proves read-only checking at both source locations and no invalid-file removal. |
| PO-3 | TV-6b on all three authorization paths, with paired live/archive readbacks and clean controls TV-6a and TV-14. |
| PO-4 | TV-1 decline with extended prompt, exact custody and restart fences. |
| PO-5 | TV-12/13 prove both manual directions as process-stop simulations with planted invalid markers. Physical power-loss evidence is separate. |
| PO-6 | Check drift from current main and qualified wording across the spec, plan, private T23 acceptance (including retention rows) and T26 manual/RUNBOOK handoff. |
| PO-7 | TV-7–9 establish no old authority, no archive application and no settlement inference; #596 remains required. |
| PO-8 | With separate authorization, retain actual named-test reds for no disclosure (TV-6b/11), step-1 invalid-file removal (TV-11), continuation using the empty live spool (PO-1), and forgetting the spool on abandonment (TV-5/12). Also retain controls for a write-capable preflight (TV-1) and a nonempty staged spool (TV-4). |
| PO-9 | Independent security review of the A′ read path, confinement under R102 and the A′-5 output bounds. |
| PO-10 | Separate Linux OS processes with real stores and fresh readbacks. Keep R42 real suspend/wake, process-stop and power-loss evidence distinct. |

**T26 manual and RUNBOOK.** The manual explains what is listed before confirmation, the effect on
each held Run and Task, counts or listing failure, consent for unknown inventory under typed or
`--yes`, and valid continuation under the marker's confirmation. It describes retained, frozen,
restored and disposed outcomes, same-state cancellation without cascade, and the surviving
record's limits after a lost reply. Explain that forward completion puts held finishes in the
replaced archive with no automatic replay or rollback. In the RUNBOOK, require the operator to
check the inventory at the replaced spool location and explain both choices (M-1); select a
whole state, with all replaced members back and staged members removed for the back choice (M-2);
preserve the pre-restore archive (M-3); remove the marker last (M-4). Only the invalid-marker
manual forward choice has the D-1.4 no-record exception. Report an inventory that could not
be listed. Process-stop simulations supply no power-loss proof.

### Lease expiry qualification

The [expiry contract](../specs/2026-11-20-sqlite-storage.md#lease-expiry-contract) requires OD-1–5
together and separate implementation and execution approval.
E413 confirms OD-6. Lease generation means `(lineage, epoch)`, distinct from daemon generation.
E348 is closed and reserves no migration number. The empty `maintenance_jobs` migration is 013,
after the inactive retry deletion facts migration 012. After authorization, qualify the actual scheduled T15
entry with exact caller, snapshot bounds, admission order, callback counts, writer clocks,
commit/readback and persisted due and attention state. Run the paired protected and ordinary
controls with independent work. Observing progress does not establish claim or launch authority.

**Inactive slice 6 storage evidence (Linux, `edd4f70f2762a7e4733035eb1e793f7119cff1df`).**
Each of four environment and umask combinations (ambient and scrubbed, each at 022
and 077) passed 33 attention unit tests and 51 storage conformance tests, including
8 new unit and 9 new conformance cases per combination. The checks cover the
416-byte maximum facts witness against the 512-byte cap, unchanged deduped facts,
and the acknowledged warning remaining open. File and SQLite reopen checks preserve
the row. Integrated rollback and the after-commit process cut remain TV-13 and TV-14.

| Expiry proof | Pending requirement |
|---|---|
| PO-1 | One snapshot, page union equals `read_leases`, including empty and 4,095/4,096/4,097 boundary cases. Observe the 17th read at exactly 4,096. No expiry writes and unchanged D on overflow, expired snapshot or failure; discard partial capture. Check R25 and total resources. |
| PO-2 | With budget one, P defers and Q commits while D stays unchanged. Cut after P and after Q before completion; rebuild from the head with fresh decisions. Show newly inserted keys on both sides of the cursor, a replacement at the same key, and deadlines newly eligible before or after their turn. State the health, clock and fairness assumptions and bounded progress after the final restart. |
| PO-3 | Separately for a row and completion, drive known rollback, unattempted COMMIT, lost reply with exact evidence and conflicting/unreadable/in-flight readback. Compare admitted later writes, one-shot callback count, ordered same-caller read and fresh post-exit state. Q rollback followed by separately authorized disappearance gives zero commit credit. Cover overflow, no stale replay, one D transition and a later genuinely due pass. |
| PO-4 | Prove owner and CAS exclusivity, including wrong predecessor, null-safe expected D and no writes while unresolved or failed. Show eligible empty first roster, first pass interrupted and rebuilt, and restore with stale foreign-lineage due and no predecessor credit. |
| PO-5 | Observe finish registration before serial, no deadlock, admission only after the cold checked recovery view, and exclusion through publication, genuine typed rollback, synced-but-unattempted and repeated recovery. First due tick precedes the first claim attempt. Check actual D3 recovery branching and preserve E386 ordinary and due claim fencing while independent Q progresses past a known P. Zero protected loss or recreation, acknowledgement, cleanup, release, clearance or launch. |
| PO-6 | Test cutoff minus one, equality and plus one, backward UTC during writer wait and forward jump, current fence replacement, in-place renewal and failed or undecided renewal. Record trusted process/start identity, supervision and actual writer binding. Isolated authorized Linux suspend/resume is a separate R42 witness of continuous supervision and renewal before expiry; injected clocks prove order only. |
| PO-7 | Row 9 historical token refuses and exact current residue releases. Prove owned and affirmatively unowned outcomes and successor protection. Compare live, future, renewable, absent, uncertain, damaged and both no-lease controls field for field. Record Task revisions, unchanged attempts, results, usage, totals, intents and counters. Ordinary positive controls must write only their authorized effects. |
| PO-8 | At release/finding commit cuts observe both or neither. Restart and read the finding without a lease, before and after acknowledgement. Keep it open through expiry. Before linking, compare the returned finding's project, kind, Run, Task, lineage, epoch and flags. Cover identical and mismatched dedupe, including a previously acknowledged row. The storage witness is 416 bytes at the maximum field sizes, within the 512-byte cap. |
| PO-9 | Previous binary refuses migrated DB, empty migration, backup and export keep job evidence, and archive import and foreign-lineage restore treat it as history and are due at once. Conformance compares page order and attention on SQLite and file; expiry evidence stays SQLite-only and file fails closed. Fakes supply no ambiguity or restart credit. Prove each rollback boundary below. |
| PO-10 | R26 queued claim or lease work first, R27 bounded slices and writer work. Record affected row counts and elapsed time per unit, yields and independent job progress. |

| Expiry vector | Pending acceptance evidence |
|---|---|
| TV-1 | Three leases with page limit one return [a], [b], [c], [] in one snapshot, equal to the unpaged read. |
| TV-2 | Insert a key between pages after snapshot opens. The key is considered next pass. |
| TV-3 | 4,095 succeeds, 4,096 reads EOF on page 17 and succeeds, 4,097 fails closed with no expiry write and unchanged D. Repeated overflow stalls expiry. |
| TV-4 | One-member budget, protected P and ordinary terminal Q. Separate exits after P and after Q. Restart and complete once at the original D. |
| TV-5 | Q commits with lost reply and exact submission evidence; count one release and advance N once. |
| TV-6 | Q rollback and separately authorized disappearance; zero commit credit and reuse N. |
| TV-7 | Completion commits with lost reply and restart consumes persisted due once. Show no repeat before due and then a separate due pass. |
| TV-8 | Stored submission N−2 at submission N gets typed noncommit; no effects. Include a mismatched expected D. |
| TV-9 | At deadline equality preserve the lease. |
| TV-10 | In-place renewal after nomination and before decision preserves the lease using the current deadline. |
| TV-11 | Replacement at the same task with a new epoch makes the nominated identity a no-op. |
| TV-12 | Volatile custody defers the member. Witness serialized ordering. |
| TV-13 | Attention opening refuses or returns mismatched facts after staged release. The lease and effects are preserved and evidence and D stay unchanged. |
| TV-14 | Exit after release, effects, finding and evidence commit. On fresh SQLite reopen, the lease is absent and the finding is readable by ID and remains open after acknowledgement. |
| TV-15 | Previous binary opening migrated data refuses as `NewerSchema`. |
| TV-16 | Restore with foreign step row and stale due. History remains and the job is due at once after recovery. |
| First pass | Empty roster completes with checked writer UTC + 10,000. Restart mid-first-pass keeps D absent and rebuilds. An absent/foreign predecessor is matched only to the exact first submission's ordered noncommit. Include overflow and damaged row refusal. |

**Rollback evidence.** Before activation verify what a source revert removes while there is no
deployed SQLite data. After landing and before release verify disabling this schedule makes
its table and attention inert and show the disposable development re-import path. After release
record previous-binary refusal, no down-migration, and the supported rollback via pre-upgrade
backup or untouched 1.0 state with its binary, including loss of later changes. Keep restore
into a new lineage with historic job evidence and attention distinct from binary rollback.

**E436 claim and paging qualification.** On SQLite, the file reference and the test-support
fake, vary each of the task, run and agent IDs independently. Show a grant at 128 bytes and a
refusal at 129 before any write. Use multibyte IDs to distinguish byte length from character
count. Check that the error names the ID kind and limit, and that rows, counters and other
claim state are identical after refusal. Cover claimed Run allocation and record any
long-ID fixture changes. Keep the finish rules for legacy rows separate from new claims.
Compare the fake's committed pages with the other stores and exercise the refusing
`LeaseRead` default separately. Verify that capture drops the snapshot handle before
handing off to expiry writes. Retain PO-1's resource and R25 checks, with retained bytes
reported separately from transient costs and legacy rows.

### Integrated #900 gate

T12/T13 must re-inventory all reachable release paths on composed bytes, including direct
adapter or SQL operations, indirect bulk or foreign-key effects, replaced database and expiry
exposure. Exercise whole finish, release-only, live and recovered closure, cancel, pause,
cascade, standalone release and other wired callers with exact fence checks and paired
ordinary controls. Disposition unreachable routes with final wiring evidence. Prove physical
retention and atomic R39 settlement separately. E391 B's changed/absent-root controls, E400
ordinary and due routes, E403 physical rows and the R39 join remain separate. Preserve AP14
(including point 5), #596, the E386 hold and real R42 suspend evidence. Before T24 activation
or T27 credit require final integrated PASS, resolved independent code and covered security
reviews, the authorized PR with matching `Closes #900` closing references, Linux merge CI,
CLEAN, supervisor squash and verified issue closure.

## Context

- 1.0 state is files; the facts are in the spec's "Facts this spec rests on" and ADR 0017's Context.
- [ADR 0012](../decisions/0012-daemon-owned-state.md) made the daemon the only owner of state. That is what
  makes a single writer possible, and it deliberately stopped short of transactions.
- `docs/TRAITS-FROZEN.md` §2 freezes the ten 1.0 storage traits. ADR 0017 is the amendment that replaces them.
- orch 2.0 (workers, fenced leases, landing) stands on this storage; the spec keeps the columns it needs.

## Escalations 40–42: owner rulings (2026-12-04 UTC)

The owner selected the following four answers. These are contract amendments; this record supplies no
implementation, qualification or execution proof. Private evidence and admission records remain outside the repository.

### E40: layout collection only

> Authorise layout collection (Recommended)

Privately collect only the compiler, target, features, linked implementation and types in section 6 of the
authorized proof v2, on its authorized frozen source and linked implementation. Verified receipts on that
same pin release only the matching layout terms. Symbolic terms remain unresolved without those receipts.
This permits no candidate execution, workload or new release-link collection. Candidate execution needs
its own signed plan.

### E41: settlement marker and separate producer acknowledgement proof

> 1: Marker + producer proof (Recommended)

Draft the private inactive Linux contract for one additive SQLite marker atomic with the correlated whole
finish, an opaque SQLite receipt and a typed runtime acknowledgement adapter. Separately specify and
review bounded, authenticated durable producer acknowledgement evidence, published before cleanup and
queryable after restart. Both proofs bind the identical attempt, original process, nonce, closure and
settlement. Producer retention and cleanup must be signed before code. This authorizes contract drafting
only; it does not authorize implementation or a generic port change.

Private SQL markers have no backfill and no TTL. Retain them after acknowledgement and run deletion.
The owner's 2026-12-24 packed-backup decision supersedes the export-only row exclusions in E41.
Backups and exports carry SQL marker history. Both exclude private runtime and producer files.
On restore or archive import, old-lineage history grants no authority and cannot suppress R100
closure. T23 proves retention and non-authority before T24 activation.

Preserve the subsequent evidence gates: freeze spec/plan/ADR before implementation; admit the concrete SQL
seam on verified source; pair real SQLite with the real authenticated terminal closure for known Finished,
committed-unknown and rolled-back-unknown outcomes. Check original local process, session, lease/epoch,
revisions, payload and stable closure/settlement identifiers. Withhold acknowledgement on an unknown
outcome until an authoritative read matches this transaction; serialize pending writes; prove exactly one
finish on replay and retained custody on mismatch. SQL commit proof and producer acknowledgement need
separate evidence, including both sides of a lost reply. A missing producer record never proves receipt.
The runtime owner must prove the scoped production adapter on the actual admitted composition; independent
code/security dispositions, guards and clean same-head fast evidence must bind that frozen composition.
Neither the SQL/real-closure proof nor the scoped runtime proof waits for FULL completion. Re-anchoring
requires matched durable proofs, a real closure and qualified corrected input; it does not release other
consumer gates, historical cancellations, AP14 restore authority or activation/publication holds.

### E42 R-2: repeated YAML anchor names

> 1: Refuse repeated anchors (Recommended)

At both YAML reader boundaries, refuse a repeated anchor name within one document before value
construction. This covers the import reader and the shared reader used by import, storage, configuration
and authored definitions. Preserve unique anchors, ordinary aliases and merges; reset name tracking at
each document boundary. Bound the diagnostic and include name tracking in total work and memory accounting.
This is a newly authorized legacy refusal: a document previously accepted with a repeated anchor name is
now refused. The import's refusal must identify the rule with a bounded diagnostic and state the legacy
acceptance difference; this amendment does not grant extra input budgets or source passes.

The corrected freeze needs focused evidence at both boundaries for repeated-name refusal before value
construction, document-local tracking, preserved unique-anchor/alias/merge behavior, bounded diagnostics
and name-tracking work and memory. The shared-reader consumers must be included in the scope.

### E42 F-7: state acceptance unchanged

> Keep acceptance (Recommended)

Preserve current state acceptance without a new pre-allocation refusal. Escalation 26's runtime memory
limit continues to apply; the architect tightens the paper bound. The conservative bound is not a measured
peak, and the YAML ruling supplies no state-acceptance change or proof of memory compliance.

Before commissioning B, require a new frozen pin, independent code and security delta reviews, explicit
F-2 agreement for accepted inputs, successor linkage and a complete envelope. E40's matching layout
receipts release only their terms. Candidate execution still needs separate signed admission. E39 AP8
offline copy remains awaiting owner authority. The E44/E26 amendment below corrects the memory-proof hold; other admission, activation and publication
holds remain.

## Escalations 44–45 and E26 correction: delegated decisions (2026-12-04 UTC)

At 01:09 UTC, the supervising session (orch-bot supervisor) signed these decisions under the owner's
recorded delegation: it may decide when it independently agrees with the lead, and must refer disagreement
to the owner. The supervisor recorded agreement with both recommendations and no reversal of an owner
ruling. The signed decision, exact private source identities, four complete-file digests and evidence
remain in the private controller record. This public record carries the sanitized terms and exclusions.

### E44: R1 private freeze and seven layout terms approved

Approve R1 alone in a separate private freeze above the authorized source and linked implementation.
Use borrowed decoding in `OrchestratorState::from_raw` and `Check::running` to remove the field clone on
the importer and shared daemon path. Preserve daemon and importer decoded values, fallbacks, refusal
classifications and diagnostics across all four V-F7-10 forms. Require a frozen commit/tree, independent
code and importer-security delta reviews, and an updated envelope before use. R2 is deferred. The
separately signed repeated-anchor YAML remedy keeps its own freeze and reviews.

Approve private same-pin collection of exactly `S_V`, `e_B(String,Value)`, `S_RE`, `e_RB`, `e_C`, `S_RT`
and `S_F`, with the same compiler, Linux target, features and linked implementation. E40 provenance and
controller verification apply. These receipts discharge only matching terms and identities; neither
this extension nor the R1 approval admits candidate execution. Execution still needs separate signed
admission. The original E40 verification covers only proof v2 section 6; it is not general runtime proof.

The universal F7′ numerical ceiling and its derived approximately 92 MB margin are withdrawn from
qualification. The conditional requested-allocation lower bound of 932,634,515 bytes survives as a design
quantity, not a whole-process RSS ceiling. Continue paper tightening where it guides design.

### E26: enforce + test, without a paper-bound gate

The owner's E26 choices remain verbatim:

> Instead of a hard coded limit, allow user to set an upper limit in argument and default to 1GB

> Enforce + test (Recommended)

E26 is satisfied by orch's enforced in-code reservations within the selected limit plus measured peak
RSS in release tests on the supported Linux image. The delegated decision records satisfaction on private
freeze v3, with measured peak RSS reported as 23.5 MB. That result belongs to that freeze and its release
tests; it is not a result on this documentation head, R1 or an untested successor. Keep the argument,
shared-budget enforcement, lower-limit tests and default-limit Linux matrix specified under
"Escalation 26". F7′ is a design aid, not an acceptance gate: inability to affirm E26 on paper holds neither
E26 nor B. The distinct frozen-input, review, envelope and signed-execution requirements for B remain.

### E45: revision 3 policy signed, executable admission excluded

The signature covers exactly the four complete files of private revision 3: `producer-design.md`,
`proposed-adr.md`, `proposed-plan.md` and `proposed-spec.md`, bound by their recorded SHA-256 digests.
It signs the following policy only:

- **R1 cleanup authentication.** A durable cleanup-only service key authenticates the old generation,
  request, status and recovery epoch after slot deletion or reuse. Only authenticated `Cleaned`,
  `UnavailableAbsent` or `UnavailableReused` may finish local cleanup, with durable positive producer
  proof and exact SQL reconciliation already in hand. Conflict preserves custody.
- **R2 capacity.** Reserve separate runtime and producer pools of 4,096 entries each and bind both durably
  before launch. Abandoned, corrupt and interrupted entries count. At capacity, refuse new recoverable
  launches while keeping recovery available. Runtime capacity returns only after durable local completion,
  unlink and directory sync. The combined 256 MiB peak covers logical record data only, not physical usage.
- **Operator recovery.** No TTL or eviction. A separately authenticated operator may authorize abandonment
  under an exclusive epoch fence. Journal and sync the decision, archive evidence or obtain explicit
  destruction consent, complete durable reclamation, then explicitly resume. `AbandonedUnresolved` conveys
  no acknowledgement, settlement or success. Failed fencing leaves admission disabled.
- **SQL and portable artifacts.** Retain settlement history through acknowledgement and run deletion,
  without backfill, expiry or cascade. The 2026-12-24 packed-backup decision includes that history in
  both backup and export. Private runtime, producer and recovery files stay outside the backup layout.
  Restored old-lineage history carries no authority (R80, R115).

The signature expressly excludes these implementation-readiness items:

| Item | Required evidence still open |
| --- | --- |
| U1 | Frozen corrected composition commit/tree, verified ref or bundle and defining blob IDs. |
| U2 | Actual field types/maxima, complete encoder sizing and corresponding readers. |
| U3 | Allocated migration and ADR, pinned reader refusal/support and unchanged rows with zero backfill. |
| U4 | Approved crypto dependency, checksums, features and APIs for all three credential domains and control integrity. |
| U5 | Complete real finish projection, revisions, canonical encoding and replay/refusal evidence. |
| U6 | Concrete Linux locks, authority/key provisioning, physical resource bounds, fault handling and restart/offline recovery. |
| U7 | Written pinned T21/T23/T24 dispositions, cross-reader and portable-artifact evidence. |

C1 encoding/source and C3 authentication remain open. C2 lock ordering remains conditional on U6;
C4 bounds/recovery on U2/U6 evidence; C5 on U3/U7 acceptance. Carry editorial H1 into the executable
contract freeze. The controlling connection allocation remains 4/27/1, including one operator slot.

This authorizes no executable API, dependency, DDL, migration allocation or product work. Separate
implementation admission is required; changed bytes need independent delta review. G1–G15 and the existing
private gate receipt still bind, including real SQLite with authenticated closure for Finished and both
unknown outcomes (G13), and the actual admitted runtime composition (G14). Re-anchor, cancelled readers,
V14, B1, FULL and downstream, T21, AP14/#596, activation, publication and merge retain their separate gates.
Policy signature supplies no compatibility signoff. Private layout, allocation and release-test evidence
has only its stated pin, terms and test scope; it does not discharge these gates.


## Escalation 15: native Run planning and R116 (2026-11-30)

The owner's decision of 2026-11-30, approximately 14:15 UTC, records the exact quote:

> Raise the memory limit to 1GB, the also A

The owner approved option A for the native Run planner in R65 dry run and the R112 writing import check.
A single temporary file or temporary SQLite relation is permitted under these approved terms:

> Only a dated owner exception covering both R65 dry-run and R112 check may admit temporary local scratch, including scratch-only DDL, with existing dependencies. Use an OS-private, exclusively created handle outside source, destination and project, with mode 0600 and a trusted private directory if one is needed. Confine every spill, journal and sidecar to that boundary. Require demonstrable cleanup on success, failure, cancellation and abrupt death. Keep private values and paths out of diagnostics. Store only necessary planning data. Bound resident pages, buffers, descriptors, branch values, result batches and comparator working sets across the whole process. Account for scratch space and I/O failures before destination mutation in check. Discard scratch after use and rebuild from checked inputs on resume. Never trust it as provenance. Bind descriptors and derived records to original-byte hashes and recheck guarded source bytes during load. Preserve the existing schema, dependencies, AP15 source passes and R116 total linear source work. Demonstrate the algorithmic bound even for long common prefixes. Timings alone cannot establish it.

Escalation 15 originally set a fixed 1 GiB (1024 MiB) peak-resident-memory ceiling. Escalation 26 below supersedes that fixed ceiling for import, dry run and resume with a selected limit and measured Linux qualification. The 30 s limit continues except for the narrow escalation 16 exception below; the linear source-work limit continues in every case. The original 512 MiB measurement and both original findings remain historical evidence. The higher ceiling alone does not establish boundedness.

The default selected ceiling is 1 GiB = 1024 MiB = 1,073,741,824 bytes under escalation 26; the exact quote's `1GB` is recorded
above without changing its wording. This exception changes no source or destination schema, dependencies,
AP15 source passes, or other contract.

**Requirements, not implementation proof.** Acceptance requires the new consuming freeze, enforcement/measurement coverage,
and independent code and security dispositions under escalation 26. For both the dry run and the writing check, verification
must cover every scratch term above: exclusive creation and permissions, confinement of spills and sidecars,
cleanup on success, failure, cancellation and abrupt death, diagnostic privacy, necessary data only,
whole-process working-set coverage under escalation 26, and scratch space and I/O failure before destination mutation. It must
also show discard and rebuild on resume, original-byte hash binding and guarded-byte rechecks at load,
and preservation of the schema, dependencies and AP15 passes. R116 requires a total linear source-work
argument that includes long common prefixes and comparator work, alongside per-process peak-resident
memory and measurements against the applicable R116 time limit (30 s, or 60 s only for escalation 16).
Timings alone and the higher ceiling prove neither boundedness nor linear
work. This documentation records the requirements and supplies none of that implementation proof.

The normative exception is in the spec's [Import bounds](../specs/2026-11-20-sqlite-storage.md#import-bounds)
and its R65, R112 and R116 rows. T21 must provide the native Run planner proof above. Existing as-built and historical evidence below
retains its original scope and does not discharge these new consuming-freeze obligations.

## Escalation 16: 48-key synthetic native Run fixture (2026-11-30)

At approximately 16:50 UTC on 2026-11-30 the owner chose “Raise the limit to a number” and specified
“60 s”. For release 1.1, each writing import and retained resume of the 48-key synthetic native Run
fixture must finish successfully within 60 s. This exception applies only to those two modes on that
fixture. Dry run and every other R116 case retain their prior criteria, including the 30 s limit.
The selected-memory enforcement and default-limit measurements of escalation 26, harness safety stops, total linear source work, AP15
source passes, correctness, the escalation 15 scratch restrictions and independent review all continue
to apply.

Verification must measure elapsed time and peak resident memory for each process and establish successful
complete import and retained resume. An exit 1 that retains supported rows but leaves the import unfinished
is partial-stage evidence, even when its elapsed time is within 60 s; it cannot prove successful completion.
Keep every original measurement and signed verdict, including the six failures under the original 30 s
criterion and rejection of the counter-query candidate. Reassessing those six retained write/resume runs
under 60 s gives six elapsed-time passes and zero safety kills; every run exited 1 with the import unfinished.
Successful complete import and resume still require evidence. This amendment supplies no implementation
or acceptance proof.

## Escalation 18: locked destination reads (2026-12-01)

At about 12:30 UTC according to the owner checkpoint on 2026-12-01, the owner answered
“take option 1”. This is a narrow exception to R65 and R112 for only the T21 completion and
retained-prefix baseline reads of the import's own destination database, under the existing import lock.
Those two readers may use ordinary SQLite read connections. SQLite may create, map and write that
database's `-shm` and read, checkpoint or truncate its `-wal`. Every table and row must be logically
identical before and after either read. Refusal must preserve the retained prefix.

Every other R65/R112 protection applies, including zero writes to the 1.0 source and every other file.
The escalation 15 native Run planning scratch permission retains its existing scope; escalation 18 grants
no extra snapshot scratch and no housekeeping exception for a scratch copy or rollback journal. No unsafe
code, custom VFS, FFI or lint change is permitted. Confinement and the workspace unsafe-code forbid remain
in force. If either reader would access a different database or apply this exception to another file, stop
and report to the owner before using the exception. Historical scratch/VFS signature requirements and
byte equality for the authorized sidecars are superseded by this ruling; historical evidence remains,
and does not qualify the repair.

**Verification on the corrected freeze (Linux).** Trace both readers to the actual resolved destination
and its sidecars, and prove the import lock covers each read. Check committed WAL visibility, logical
identity of every table and row before and after each read, ordinary refusal and preservation of the
retained prefix. Verify the source and every other file remain unchanged, confinement remains enforced,
and no forbidden mechanism or extra snapshot scratch is introduced. Do not substitute byte equality of
the authorized sidecars for logical equality of the database.

S1 still requires total linear work; escalation 26 governs memory enforcement and measured default-limit peak RSS. Run all 18 release
cases on the same corrected freeze: three repetitions for each of two fixture families, each across dry
run, fresh write and retained resume (3 × 2 × 3). Every run must succeed within 30 s, except the signed
full-ID 48-key fixture's fresh write and retained resume, which have 60 s under escalation 16. Verify a
nonempty unfinished prefix before every resume; record elapsed time, peak RSS, exit status and completion
for every run. Partial-stage exit 1 is not success. Retain the original measurements and signed verdicts.
This amendment provides no implementation or measurement proof. Independent code and security review,
S1 acceptance, all downstream acceptance holds and all publication holds remain in force.

## Escalation 19: importer work and metadata admission (2026-12-01)

At about 16:10 UTC on 2026-12-01 the owner selected OD-1 option 2:

> Linear in orch code only

R116 requires a constant number of source-byte passes and total work literally linear in the source's
size in bytes in orch's own importer and data structures, including comparator work and long common prefixes. Growing-prefix rescans
are forbidden. SQLite's internal B-tree costs are exempt; escalations 22 and 28 additionally govern
activation of named hash sites, and escalation 23 defines dependency scope. A linear count of ordered
operations in orch code does not suffice if their total work is superlinear. Replace entry-sized comparison sorts and
ordered catalogue structures while preserving exact identity, ordering, duplicate detection and resume
behavior. This qualification governs the earlier linear-work wording, including the escalation 15 quote;
it grants no additional AP15 source passes.

The owner selected OD-2 option 1:

> Add metadata budget (Recommended)

Apply escalation 26's selected-memory enforcement and measured Linux qualification; keep the source listing's
1,000,000-entry limit. In preflight, charge `704 + 6 × name bytes` for each listing entry, counting each
entry once and summing across all listings. The aggregate metadata budget is 640 MiB (671,088,640 bytes).
Accumulate the charge incrementally with checked arithmetic before allocating over-budget catalogue
state. Overflow or a charge above the budget must cause exit 2 before any write. Equality fits this budget,
subject to every other limit. The charge is an admission rule, not proof of actual memory use: approval
requires evidence that it covers actual allocations and separate accounting for simultaneous nonmetadata
RSS under escalation 26. The charge alone does not establish compliance with the selected limit.

**Indexed design and design gate.** Use nonunique `(project_id, position)` indexes and separate minimum
and maximum queries. Confirm the migration number on the actual base; include first-use index construction
in work, RSS and scratch accounting. The first design is blocked and may not be implemented. Before a
scoped implementation is routed, independently review the exact documentation head and the immutable
revised design, and resolve the following design objections with controller checks of dispositions,
contract text and authority:

- **C1:** field-level retained-prefix induction for each state group and Task stage, defining the pre-unit
  comparison and permitted prior progress.
- **C2:** authenticated source dataflow and signed observation/refusal points, including same-size content
  drift.
- **C3:** ordered commit receipt consumption, cold validation after uncertain outcomes and atomic finish.
- **C4:** exact query, key-order, snapshot and scratch reasoning for inventory and index construction.

The architect must repair or justify each point; an independent challenger must revisit the immutable
revision. Escalate any required change to signed behavior. A final equality check alone cannot establish
retained-prefix refusal behavior, and this amendment authorizes no change to signed refusal points.

**Qualification on one successor.** Freeze the eventual private successor's commit, tree and verified
bundle. Verify actual catalogue allocation coverage across names, capacities, growth and phase overlap.
Account for total per-phase memory, including allocator, SQLite and thread costs as well as simultaneous nonmetadata
allocations, through escalation 26 enforcement and measured Linux qualification. Count byte passes and importer structure work across all phases, including restart. Exercise
boundary/refusal cases, ordinary retained attachments, overlapping state/Task/Run data and first migration.
A small timing sample establishes neither work nor memory bounds.

Require independent code and static security delta reviews, all 18 signed scored cases under the existing
30/60-second rules, escalation 18's Q2 baseline/completion logical equality and refusal checks, and an
independent Q3 disposition on that same successor. Route results through the existing acceptance chain.
The escalation 15 scratch terms, escalation 16 timing exception and escalation 18 housekeeping scope remain
unchanged. Historical reds and verdicts, live-copy restrictions, publication and consumer holds remain in
force. Escalation 20 is separate. This amendment records requirements and supplies no implementation or
acceptance proof.

## Escalation 21: source observation and destination admission (2026-12-01)

At 17:33 UTC on 2026-12-01, answering X-2, the owner selected:

> Accept 8-point hashing (Recommended)

**X-2 — source observation.** Amend the signed observation point for `state.json` to the eight
boundaries below. Hash its bytes at those boundaries; between them check root, directory and file
identity and size, including before and after loading each intervening state group. The eight boundaries
are:

1. The source check that authenticates and decodes the state bytes.
2. The first source recheck before destination creation.
3. The second source recheck before destination creation.
4. After the first full state validation.
5. Before the first state step of this invocation.
6. The state-loop iteration that observes completion, after the last state step.
7. Before the project record at completion.
8. After that project record at completion.

These are the eight points of the reviewed design's sections 7.5 and 10.2, not eight extra source passes.
There are at most eight byte observations, seven when the state loop runs once. Per-step byte observation
is not required. Continue to derive writes only from the authenticated immutable state plan; later source
checks compare against its authenticated version and must not supply changed bytes to that plan.

**Accepted residual and refusal.** A persistent in-place, same-inode, same-size rewrite may permit
further authenticated-prefix commits into the unpublished destination before the next boundary hash
refuses with exit 1. Identity and size checks do not establish byte equality. Completion and pointer
publication must be refused. Resume against changed bytes must refuse; restoring the authenticated
bytes must permit resume. Verify the destination checkpoint at refusal, including permitted prior
progress; do not claim that earlier valid commits are undone. This expressly qualifies the earlier
signed observation/refusal wording, including escalation 19's statement that it authorizes no change to
signed refusal points. It changes neither the requirement to authenticate imported bytes nor any other
signed refusal or source-protection rule.

Answering X-1, the owner selected:

> Refuse cross-schema (Recommended)

**X-1 — complete pre-writer admission.** Before opening the writer, refuse every incompatible
destination, including a cross-schema resume. Admit only a verified matching schema or a genuinely
uninitialised destination proven free of populated migration inputs. Apply that predicate before every
early return, including the branch where `daemon_config` is absent: absence of that table alone is not
proof that every migration input is empty. Cross-schema resume is unsupported. No pre-migration database
copy or populated-table sorter is authorised. Determine the migration number on the actual base; a
number selected against a predecessor is not authority to reuse an occupied number. Include first-use
index construction in work, RSS and scratch accounting as escalation 19 requires.

**Q2 remains narrow.** Escalation 18 permits ordinary SQLite housekeeping only for the completion and
retained-prefix baseline reads of the import's own locked destination database. For either read, every
table and row must remain logically identical, and refusal must preserve the retained prefix. Only that
database's `-shm` and `-wal` have the stated housekeeping permission. It supplies no migration backup,
sorter or extra snapshot scratch permission, no source write, and no weaker source check. The escalation
15 scratch terms and all other R65/R112 protections remain in force. Do not apply Q2 to a different
database or file without the owner's decision.

**Design and implementation remain held.** The two owner rulings settle contract choices; they do not
approve the design, start implementation or establish acceptance. Require an immutable revised design
with the complete pre-writer predicate, the signed-text amendments and independent disposition of both
C2/X-2 and C4/X-1 blocks before the controller can route a scoped implementation. Independently review
the exact documentation head. Apply OD-1 to importer-reachable shared codecs as well as importer-owned
structures (X-3), subject to escalation 23's dependency scope: expected-linear hashing alone does not
prove the literal bound outside a named site activated under escalations 22 and 28. Preserve signed
diagnostic ordering, including simultaneous faults, and settle it together with the actual-base migration
number (X-4). Do not infer diagnostic equivalence merely from unchanged call sites.

C1 and C3 are resolved at design level only, with successor proof still owed: inspect every shared
create/update and strict hydrator, prove each unit's permitted write set and retained-prefix induction,
and bind the ledger to one fixed writer connection incarnation. On replacement invalidate the ledger
and restart cold; a reset counter alone does not prove a mismatch. Preserve ordered, exactly-once receipt
consumption, refusal after uncertain outcomes, cold validation and atomic finish. C4's inventory-query
argument remains conditional on bundled-build statement plans, counters and file effects; it is not a
measured no-scratch result.

**Existing qualification and holds.** Keep escalation 19's catalogue, allocation, whole-work and
simultaneous per-phase memory coverage obligations under escalation 26, including ordinary nonempty retained attachments and
overlapping state/Task/Run data. The checked metadata charge and expected allocation estimates do not
establish escalation 26's selected-limit enforcement or measured default-limit RSS qualification. Preserve the million-entry cap, constant source
passes, literal linear orch work subject to SQLite's internal B-tree exception and the named-site activation
conditions of escalations 22 and 28, and metadata equality, over-budget and overflow admission/refusal
checks.

Qualify one immutable successor commit/tree and verified bundle: independent code and static security
delta reviews, independent Q3 disposition, all 18 signed scored cases under the existing 30/60-second
rules, and Q2 baseline/completion logical equality and refusal. Earlier Q1's 18/18 and Q2 option 1 qualify
only their predecessor, not the revised design or successor. Route evidence through the existing
acceptance chain. S1-Q3, S1, downstream acceptance, consumer, activation, live-copy and publication holds
remain; actual-merge Linux CI, required review and merge rules still apply. Escalation 20 is unaffected.
Preserve historical exits 137/130, capture refusal, fast 7227/1/14, corrected fast exit 3, observer errors
and the unscored seed's missing counters, together with all earlier measurements and signed verdicts.
This amendment supplies no implementation, measurement or acceptance proof and grants no new exception.

## Escalation 26: owner-set import memory ceiling (2026-12-02)

At 12:02 UTC on 2026-12-02 the owner answered the launch-coverage and host-library questions (MD-1
and MD-2) with these exact words:

> Instead of a hard coded limit, allow user to set an upper limit in argument and default to 1GB

The owner's verification choice was:

> Enforce + test (Recommended)

Neither an escalation-26 option nor an earlier allocator proof was adopted. MD-1 and MD-2 are closed by
this ruling. The following argument spelling, range and refusal details are the team's proposed contract,
subject to independent review of this documentation head; this section records no implemented CLI or
successful qualification. It supersedes the fixed, unconditional 1 GiB wording of escalations 15, 19 and
25 and their verification obligations only for memory enforcement and its evidence. Historical measurements,
failed attempts and blocked signed reviews remain evidence of their original heads and criteria.

The CLI/JSON and verification decision is recorded in
[ADR 0026](../decisions/0026-owner-selected-import-memory.md); prior ADRs remain in force except for
the specific memory terms amended here.

**Argument and units.** `orch import --memory-limit-bytes <BYTES>` selects the same process-wide budget
for import, `--dry-run` and `--resume`. Omission selects 1,073,741,824 bytes (1 GiB = 1024 MiB); the owner's
`1GB` is retained verbatim above. Accept only one nonempty ASCII decimal integer in the inclusive range
1 through 9,223,372,036,854,775,807 bytes. Leading zeroes are allowed; signs, whitespace, fractions,
exponents, separators, unit suffixes, zero, repeated occurrences and out-of-range values are invalid.
Parse and convert with checked arithmetic, including conversions to platform sizes and SQLite's signed
limit type. An unrepresentable value is invalid, never truncated, wrapped, saturated or treated as unlimited.
An invalid argument exits 2 before destination access or planning scratch. Help must state units, range,
default and refusal behavior. Reports must identify the selected byte limit and the limiting rule without
exposing private input contents or unescaped paths.

**Memory-refusal JSON.** Use the stable `rule` value `memory_budget` for refusal of the selected
shared budget, in legacy dry run, import and resume, including before any source item exists.
`limit` is the selected byte count as a JSON integer. `observed` is a decimal byte-count string (matching
the report's existing string field): the checked total of simultaneously live/reserved charges and the
additional charge that could not be admitted, including reporting/cleanup reserves. It measures required
accounted bytes, not document size or sampled RSS. When checked arithmetic overflows or a SQLite heap
refusal supplies no trustworthy requested byte count, `observed` is JSON `null`; do not fabricate a number,
wrap it or label the selected limit as observed usage. Include `mechanism`, one of `fixed`, `log`,
`sqlite_heap`, `metadata`, or `orch` (other orch buffers/planner costs), and `phase`, either `pre_write`
or `post_write`, relative to the first destination table/row write of this invocation. `path` is the
escaped, bounded project-relative source path only when one item is implicated; otherwise it is the
empty string, including fixed costs before any source item, aggregate metadata or process-wide heap
refusal. The empty string is a process-level sentinel, never an absolute path or an invented filename.
Existing source/schema checks and their diagnostic ordering are unchanged.

Reserve bounded reporting/cleanup capacity before admitting work; stream diagnostics without collecting
an unbounded list or rereading input. Keep the existing first-1,000/count-of-rest bound, escape and bound
any source path, and use only the fixed fields above and bounded static detail for this resource error.
Never copy document contents, SQL, private absolute paths or arbitrary library error text into it. Retain
capacity for the terminal memory diagnostic even when earlier findings fill the list (count an omitted
entry in the remainder). Reporting and cleanup share the selected budget; they cannot allocate another
full budget on failure. Emit the same resource fields before writes (exit 2, including dry run) and after
writes (exit 1 after rollback); a post-write stop is not a successful dry-run refusal or completion.
The following write-boundary rules still govern legacy durable prefixes.

**Enforcement in safe orch code.** Apply the selected limit before the relevant allocation or SQLite work:
SQLite's built-in heap limit, pre-open log admission, and checked listing metadata admission must share
one budget with orch's live buffers, catalogue capacities, planner state and concurrent phase costs. A
per-component cap of the entire selected amount is insufficient. Install applicable SQLite limits before
recovery, schema/statistics loading or statements can consume their budgets. Preserve admission of both
ordinary 4,063-frame completed replay and 4,216-frame interrupted resume at the default; a blanket log or
database-size refusal that rejects them does not qualify. Include both locked completion and retained-prefix
baseline reads, first-use index construction, load, finish, cleanup and failure paths. Do not substitute
post-allocation RSS sampling, an external kill, or a timeout for orch's own enforcement.

The existing 1,000,000-entry cap, `704 + 6 × name bytes` charge, 671,088,640-byte metadata maximum and
all document/cell/input limits remain independent limits. A larger selection does not raise them. A smaller
selection must tighten the available metadata/log/SQLite budgets after accounting for simultaneous work;
never allocate to the fixed metadata maximum when the selected budget cannot accommodate it. Check every
sum, product, subtraction and conversion; equality at an individual admission limit fits only when all
other limits and shared-budget accounting fit. A syntactically valid but unachievable selection, including
a limit too small for fixed working costs, is a resource refusal, never permission to exceed or silently
raise the selected value. No minimum feasible value or successful import is promised for every valid value.

**Write boundaries and retries.** Before any destination table or row write, inability to admit required
work exits 2 under R112: source unchanged, no destination table/row changes, and a retained prefix
logically identical. Only escalation-15 planning scratch and escalation-18 locked-read housekeeping retain
their existing permissions; they do not authorize any new file write. After the first destination write,
resource exhaustion exits 1 cleanly: roll back the active transaction, retain only complete durable units,
leave the import unfinished, publish no pointer and keep daemon startup refused. The durable prefix must
remain available to `--resume`, with no partially stored document and no source change. Failure reporting
and cleanup must fit the remaining budget. An external OOM kill is not a passing enforcement outcome.

Dry run uses the same selected budget and enforcement, with no destination row/table writes and only the
existing scratch/housekeeping exceptions. Resume rechecks admission before any new write, discards and
rebuilds planning scratch from authenticated inputs, and preserves the prefix if the new selection is too
small. The limit is an invocation resource choice, not source identity or provenance: it may change on
resume. Omission on resume uses the default, not a remembered prior value. Raising it does not bypass
source authentication, schema admission, diagnostic ordering, source passes or any other refusal.

**Linux qualification, not a universal launch proof.** Retire the universal pre-main/startup and per-glibc
paper-proof requirements. Do not claim a bound on foreign code before orch controls execution or on every
host library build. On one frozen implementation, measure the existing 18-case release matrix on the
supported Linux image at the default: three repetitions × two fixture families × dry run, fresh write and
retained resume. Record image identity, commit/tree, argument/default, peak whole-process RSS in bytes,
elapsed time, exit status and successful completion for each run. Require RSS at most 1,073,741,824 bytes
and the existing 30 s limit, except successful writing import and retained resume of the signed 48-key
fixture have 60 s under escalation 16. Verify a nonempty unfinished prefix before every resume. Include
successful ordinary 4,063-frame replay and 4,216-frame resume at the default. Partial-stage exit 1 proves
neither ordinary completion nor the scored matrix. Keep the hostile 1.0 source cases and large-project measurements required by R116; no fixture or timing obligation is waived.

Add lower-limit tests on that same freeze for dry run, fresh import, replay and resume: an unachievable
pre-write limit exits 2 without logical mutation; controlled exhaustion after the write boundary exits 1
with rollback and a durable prefix, and a subsequent adequate-limit resume completes. Exercise log admission,
SQLite heap refusal and metadata admission separately, including checked overflow and equality/one-over
boundaries; verify source protection, retained-prefix equality, Q2 reader logical identity and bounded
error/cleanup paths. Assert `memory_budget`, selected `limit`, byte-string/null `observed`, the
exact `mechanism` and `phase`, and the source path or empty sentinel. Include fixed-cost refusal before
any source item, aggregate metadata, opaque heap failure, checked overflow and a full diagnostic list;
check escaping, bounded private output and matching exit/write behavior. Cover malformed arguments,
range endpoints and repeated options, omitted/default selection and a changed selection on resume. Record actual limits and results; these are required tests,
not results supplied by this amendment. Review allocation/phase coverage to assess enforcement; metadata
estimates alone and the former 0/12 proof ledger are not passing test evidence.

**Safety and holds.** Escalation 17's safe built-in direction, escalation 18's narrow sidecar permission,
escalation 25's safe built-in heap/log/read protections and the 01:33 safety decision remain binding:
no unsafe code, custom VFS, FFI or lint relaxation; no extra snapshot scratch, source write or broader
sidecar permission. Preserve escalation 21's eight-point hashing and complete pre-writer destination
admission, and literal linear orch work subject to SQLite's internal B-tree exception and the named-site activation
conditions of escalations 22 and 28. The original E26 ruling supplied no implementation, measured result, independent review or consumer/publication acceptance.
The delegated E44/E26 decision above records satisfaction on private freeze v3 only; successor qualification
requires its own applicable evidence.
Require the reviewed contract, scoped implementation, independent code/security dispositions and measured
results before qualification. All other acceptance and publication holds remain; any policy beyond this
ruling returns to the supervisor.

**Delivery order for this amendment.** Freeze this docs-only proposal for independent correctness and
importer-security review first; keep it draft until dispositions. T21 then owns argument parsing and the
shared selected budget through legacy dry run, writing import, replay and resume. Implement against the
reviewed contract; freeze the implementation before independent code/security dispositions and the
supported-Linux default matrix plus lower-limit checks. Pass those exact-head artifacts through the
existing acceptance chain before releasing any consumer or publication hold. This plan grants no product
edit or new policy beyond the owner ruling.

## Escalation 29: destination blob observation during recovery (2026-12-02)

At 15:51 UTC on 2026-12-02, answering escalation 29, the owner selected verbatim:

> 1: Check at fixed points (Recommended)

This ruling covers destination blob-backed entity payloads and retry errors during R116 recovery.
It answers the observation-timing choice only. It qualifies the earlier signed destination refusal
schedule, including escalation 19's no-change wording, only for these external destination-file
observations. It leaves the accepted input domain and literal linear-work requirement for the isolated
import path intact; no quadratic-work exception is granted.

**Destination observation schedule.** Observe these bytes at:

| Point | Required destination observation |
|---|---|
| W0 | First full validation of state. |
| W1 | First state check after intervening work. If no work intervened after W0, no extra W1 scan is required. |
| W2 | The state-loop check that observes completion, after the last state step; always cold. |
| W3 | The final completion transaction; always cold. |

Any invalidation requires cold validation before reuse. This is the destination schedule; it neither
replaces nor adds passes to X-2's eight source-byte observations. A counter that observes SQLite writes
cannot authenticate an external blob file. Keep owner/path/marker checks, one writer-connection
incarnation, a pinned immutable plan, adjacent job numbering, in-transaction SQLite data-version and
total-change checks, charged offsets and the 1,000-change transaction bound. Take the witness before
work and install it only after confirmed commit. Intervening jobs, overflow, replacement, rollback
and uncertain receipts invalidate reuse; completion stays cold. Do not infer correctness from a reset
counter on a replacement connection.

**Accepted residuals and failure boundaries.** Persistent destination damage may permit more groups,
retries and state totals to commit before detection than the previous repeated observations allowed.
W2 refusal prevents subsequent event, attachment and project-record work on that invocation. If damage
occurs later, event and attachment writes and a project record may already exist when W3 refuses the
completion transaction. The failure path drains storage and drops handles without retracting the
record. The unfinished destination can remain discoverable through that record where applicable;
this invocation publishes no project pointer. Do not claim that prior commits or the record are undone.
A transient change restored between observations may escape detection. First full validation on resume
still rejects persistent damage. Raw database/WAL damage outside SQLite locking has cache-dependent
visibility even under the old schedule; this ruling supplies no stronger raw-file detection guarantee.

**Independent conditions and scope.** The owner choice is not native admission or a ledger/codec
implementation approval. Either independent correctness or security block can prevent native admission.
Preserve the signed D15 conditions: committed recovery consumes the verified stored handle; proof bytes
follow stored order even when maps compare equal; retain AC3/4/7/9/12, serializer/normalization equivalence,
the batch catalogue, import-call reachability and differential vectors. Parser scratch, typed shells,
transient growth and all simultaneously live allocations still need defensible bounds (S1). Guard
ownership through return, move, clone, errors and destruction (S2), import-only emission using the
ordinary encoder and the retained 1 GiB plain-open import budget/latch (S3), and equal presence,
cardinality, uniqueness, values and exhaustion (S4) remain obligations. Budget refusal may precede
later corruption; no new diagnostic-order equivalence is inferred.

Require the full transitive read/write and clock-predicate induction (VC-1/2), plan/constructor and
replacement coverage (VC-3/4), pinned runtime choices and eventual P-1/L40 evidence. Enumerate every
dependency. Explicitly check any own-write affecting an earlier predicate and recalculate work; a shadow
oracle alone is insufficient. Cold checks filter in original plan order, including interleaved
owner-constructed plans; offsets may serve counts and current-group access without narrowing inputs.

The [24 December amendment to escalation 19](../specs/2026-11-20-sqlite-storage.md#2026-12-24-amendment-to-the-importer-speed-rule)
replaces the written whole-invocation work and memory proof for release qualification with timed and
measured Linux release-candidate runs under R116 and escalation 26. Release scoring requires separate
admission. Keep the design-specific query, trace and correctness evidence, including E29-5's L1–L4
accounting for the isolated invocation. A bounded cold-walk count assumes adjacent jobs in an isolated
import. Repeated invalidations can force repeated cold scans, so fail-to-cold supplies no uniform
linear-work bound in that case. B retains deterministic, charged StatePlan lookup and preflight costs
(LD-3). A consumes the proved interface. Byte-identical streamed state-digest
accounting remains with the existing allocation line (LD-4). C/Q3 retains X-2's eight-point schedule
and facade comparisons (LD-5).

This amendment commissions no new experiment or proof campaign. The two-hour proof timebox mentioned
in escalation 28 was a supervisor suggestion, not an owner rule. Escalation 28 permits preparation of
a staged named list for typed Agent and RunEvent decoding, subject to each stage's trace, signed wording
and independent review; it activates no site by itself. No entry cap, new refusal or test-based work
waiver is authorized by this destination-observation ruling. Under the amendment, AP15 accepts both
existing whole facade comparisons and one preflight per fresh or unfinished invocation. The existing
fixed schedule is the full source-read allowance. Preserve the existing source limits, X-2 source
authentication/refusal rules, escalation 26 memory contract, historical failures
and cancellations, and the separate full-A gates: actual affirmative native and six-family decisions
and independently verified exact allocation admission explicitly naming full A. Option C admitted only
the original allocation owner on its named tree for remaining in-scope allocations; the directory repair
remains held. B/C require lead-verified positive A; D requires actual positive A/B/C and applied cleanup;
qualification requires D's verified executable. RSS, replay/recovery, Team staging, T23, live-copy,
acceptance and publication keep their gates. This documentation supplies no implementation or
qualification result and releases no hold.

**Required verification on one frozen successor (Linux).** These are obligations, not completed tests.
Record the exact commit/tree, observation trace and destination checkpoint for each case:

| Check | Evidence required |
|---|---|
| E29-1: schedule and invalidation | Trace W0, conditional W1, unconditional cold W2/W3; exercise intervening jobs, overflow, writer replacement, rollback and uncertain receipts, showing cold validation before reuse and installation only after confirmed commit. |
| E29-2: persistent damage before W2 | Separately alter/remove a committed entity payload and a retry-error blob after an observation. Record permitted additional group/retry/state-total commits and exit 1 at the next applicable observation; verify no subsequent event, attachment or project-record work on that invocation after W2 refuses. |
| E29-3: persistent damage after W2 | Exercise entity and retry-error blobs before W3; verify W3 refusal, unfinished state, drained storage and dropped handles, no project pointer, and the actual event/attachment rows and project record already present. Verify that cleanup does not retract the record and that discoverability through it is reported where applicable. |
| E29-4: transient damage and resume | Demonstrate the accepted missed observation when bytes are restored between checks; separately show that persistent damage is rejected at resume's first full validation. Record the prefix rather than claim rollback of earlier commits. |
| E29-5: independent proof and work | Close VC-1–4 and the retained codec/allocation conditions independently, retain P-1/L40 and differential evidence, and account for L1–L4 over the whole isolated invocation. Include original/interleaved plan order and simultaneous-fault refusal ordering. Keep repeated-invalidation costs explicit; do not substitute timing or a shadow oracle for induction. |

Review the exact frozen documentation head independently for correctness and security. The controller
must resolve both verdicts and dispositions before native adjudication; either block prevents admission.
The separate full-A/qualification gates above still apply. Existing R116
30/60-second limits, escalation 26 selected-memory enforcement and default-limit Linux RSS matrix,
escalation 18 Q2 logical-equality/refusal checks and independent Q3 disposition remain due; these new
checks neither replace nor pass them.

## Design

**Shape of the work: change the port first, the backend second, the default last.**

```
 entry steps        port v2 on files         SQLite beside files        switch       removal
 (no product) ──▶  engine moves to v2  ──▶  backend, blobs, import, ──▶ daemon   ──▶ files leave
 T1 … T7           T8, T12 … T20            db: built, not wired         opens        the product
                   product still on files   T9 … T11, T21 … T23          SQLite T24   T25
```

1. Port v2 lands in `orch-core` beside the 1.0 traits, with a file adapter that implements all of it. The
   adapter keeps 1.0's file formats for what 1.0 has (leases and retries stay in `state.json`) and adds plain
   JSON documents for what it lacks (epochs, request keys, intents, attention). A unit of work on files buffers
   its writes and applies them at the end: it rolls back on an error, and it is not atomic across a process
   stop, exactly as 1.0 is not.
2. The engine moves to port v2 operation by operation while the product still runs on files. Each PR is a
   refactor with the suite as its net.
3. The SQLite adapter, the data directory, the blob store, the importer and `orch db` are built and tested
   beside the running product, wired to nothing a user reaches.
4. One PR switches the daemon to SQLite (T24). From then on a 1.0 project needs `orch import`, which exists and
   is tested by then. The next PR (T25) takes the file backend and the 1.0 traits out of the product.

Every engine and daemon test added by this stack runs on both adapters until T25, so the switch changes which
adapter the daemon builds and nothing else.

**Crates and files.**

| Crate | What changes |
|---|---|
| `orch-core` | New `store` module: `Storage`, `UnitOfWork`, `ReadSnapshot`, `Caller`, paging, claims, events, the blob-store and scheduler ports. The 1.0 `storage` module stays until T25. |
| `orch-infra` | New `sqlite/` (schema, migrations, connections, writer, readers, adapter), `blob/`, `data_dir/`; `storage/` gains the v2 file adapter and leaves in T25. `storage/remote` stays (orch-peer's files). `data_dir/` also holds the one confined-directory module (spec R102) that the blob store, the finish spool, the event files, backup, restore and the importer all use to reach files. |
| `orch-engine` | Operations as units of work; leases, retries, recovery by generation; the intent performer; the scheduler behind its port; the maintenance loop; attention; usage; the facade for `orch-peer`. |
| `orch-proto` | Protocol 3: keys, revisions, paging, four error codes, twelve operations. |
| `orch-daemon` | The data directory and its lock; the authorization function in the dispatcher; the new operations; discovery by pointer file. |
| `orch-client`, `orch-cli` | Resend with a key; `orch import`, `orch db`, `orch attention`; list flags. |
| `orch-peer` | The two changes of the spec's "orch-peer" section, in T24, which the owner approved (spec AP1). |
| `orch-file-reference` (new in T25, dev-only) | The file backend and its v2 adapter, as the conformance reference. |
| `xtask` | `fixture-gen`, `import-verify`; the `crate-graph` rule for the reference crate. T21a gives `xtask` normal edges to `orch-core`, `orch-domain` and `orch-infra` (no test-support feature), so the generator can drive the real file backend. |

**Alternatives rejected.**

- Move the engine to port v2 and to SQLite in one PR: far over 3,000 lines, and no step at which `main` runs on
  a tested half.
- Switch the daemon to SQLite as soon as the adapter exists: `main` would refuse every 1.0 project until the
  importer landed.
- Give the file reference only the 1.0 subset of the port: the engine could not move before SQLite, and gate
  line 1 would compare less than the engine uses.
- Keep the 1.0 traits and add transactions to them: every multi-entity operation would still be several calls
  with nothing joining them.
- Let each of the blob store, the event files, backup and the importer build its own paths: four places to
  get link and name handling right. One confined-directory module lands in T9, before any of them, and they
  take a directory handle from it and never a path string (spec "Filesystem names", ADR 0017 decision 20).
- Let the importer find a hostile document while it loads: one read of the source, and a refusal part-way
  leaves an unfinished import. T21 first runs the legacy dry run's checks. T23 verifies a packed backup before restore.

The lasting choices are in ADR 0017. Limits and numbers live in the spec and in the tests it names.

## Signed importer decisions through 4 December 2026

The spec's [signed importer decisions](../specs/2026-11-20-sqlite-storage.md#signed-importer-decisions-through-4-december-2026)
amend T21 / R112 / R116. Apply them to every dependent implementation and qualification step. These are
requirements for future work; no implementation or runtime pass is supplied here. The separate
destination-recovery observation schedule retains its own scope.

**Escalation 22: named hash-container exception (1 December).** The owner selected:

> 1: Named exception (Recommended)

Expected-linear hash-container work is permitted only at an exhaustive, closed list of enumerated
importer-reachable H2 sites, with exact signed wording in R116 beside the SQLite B-tree exception.
The closed list and wording must pass through the shared-document owner and independent review before
any implementation. A site outside that list is not covered; adding a site needs a new owner ruling,
except for the staged consideration expressly permitted by escalation 28 below. This decision records
permission to prepare the list, not activation of any site. Literal linear work remains required in
all other orch importer code, with constant source passes and no growing-prefix rescans. Preserve the
640 MiB metadata admission budget, existing source limits, 30/60-second limits and escalation 26's
selected-memory enforcement and default 1 GiB Linux RSS criterion. Escalation 20 is unaffected; the
C4 M1 correction and independent re-review and separate signed landings remain prerequisites.

**Escalation 23: evidence correction and dependency scope (1 December).** The owner selected:

> R1-a: fix and rescan (Recommended)

The grant is one private, read-only static evidence correction: correct item-span extraction against
the existing V1–V11 vectors, repeat the unchanged closure, classification and saved reference searches
on the same three frozen commits, and freeze the corrected evidence separately. Preserve the original
evidence and disposition every change in membership, site classification and caller grounds, including
the bounded representation and negative checks. This grants no build, product change or public action.
Independent register review precedes exact matching spec/plan wording, renewed two-way comparison and
the separate signed landing. This daily record does not assert completion of that chain. C4 M2 and
escalation 21 keep their separate release events.

The owner's dependency-scope choice was:

> L3-1: orch code only (Recommended)

R116's literal linear-work rule binds orch's own code. Four source-keyed ordered maps inside pinned
dependencies are recorded, not bound by that rule: `saphyr-parser`'s `Parser.anchors` and `Parser.tags`,
the `serde_yaml_ng` loader's anchors, and `serde_yaml_ng`'s `Document.aliases`. Each remains subject to
the cap of one YAML document of at most 1,048,576 bytes. This changes neither document admission nor
the escalation 22 hash exception (OP-3 remains unchanged).

**Escalation 28: staged typed-decoding list (2 December).** The owner selected:

> 1: Staged named list (Recommended)

The escalation 22 named exception may be extended in stages, function by function, to Agent rows
decoded through `serde_yaml_ng::from_value::<orch_domain::Agent>` into `PreparedImport::load_row`
(the `IndexMap` environment), and to `RunEvent.data` decoding backed by `preserve_order`. Before each
stage takes effect, require a complete event trace, exact signed wording through the shared-document
owner and independent review. Bound every named operation and apply the amended R116 rule to other work.
Preparation of the staged list leaves both sites pending their stage reviews. Under the
[24 December amendment to escalation 19](../specs/2026-11-20-sqlite-storage.md#2026-12-24-amendment-to-the-importer-speed-rule),
AP15 accepts both existing whole facade comparisons and one preflight per fresh or unfinished
invocation within the fixed source-read allowance. Preserve existing source checks, limits and
refusals. The proposed entry cap remains excluded because it would change which 1.0 inputs import.
The two-hour proof timebox mentioned in escalation 28 was the supervisor's speed-review suggestion,
not an owner rule. Escalations do not pause the goal.

**Escalation 34: E30/B1 memory evidence (3 December).** The owner selected verbatim:

> C: Measure like esc. 26

Use orch's enforced accounting, with reservations within the selected limit, plus kernel-reported peak
RSS on the supported Linux image as test evidence for E30/B1. No authenticated observer chain is
required: observer custody, signed observer bundles, a Rust signing key, build-record chains and glibc
attestation requirements are retired. Static induction and bounds under escalation 30 still carry
universal claims that finite tests cannot establish.

For B1, run each admitted synthetic cold and delta invocation in a fresh Linux process. Record image,
executable, fixture and run identity, outcome, selected limit (1,073,741,824 bytes), simultaneous
reserved-byte high water and that child's kernel peak RSS from startup through exit. Preserve raw
`wait4` `ru_maxrss` in KiB and its conversion to bytes. Compare charged bytes with the selected limit
and RSS with escalation 26's criterion; missing or mismatched quantities leave the case unverified.
Keep enforcement before allocation, overlapping lifetimes, refusal and rollback checks.

For B2, freeze the executable harness, exact invocations and paired fixtures against the independently
checked candidate. Bind expected whole-invocation L1–L4 counts and byte totals independently of measured
results before execution. Keep order, fault and negative controls, initial state, cold/delta completion
and resume, durable outcomes and pointer checks, candidate-parity review, and source/digest bindings
for candidate, harness, fixtures and count oracles. B3 requires the complete candidate-bound plan,
affirmative independent review of its exact digest and explicit lead execution admission. A changed
candidate or plan needs renewed review. Existing envelope, custody, qualification and publication gates
remain; this decision supplies no execution result or admission.

The owner chose “A1: Check at fixed points (Recommended)”: check the Task declaration at the first
attachment in a consecutive run, after invalidation and at completion. The supervisor, under delegation,
kept every Task staging check and staging held, and retained counting of every visited SQL row/index
entry across native recovery and all six families. There is no growing-prefix scan exemption. Staging
still needs both immediate direct-caller refusal and literal linear work; actual query plans and call
counts, including both staging counts, retries/resume/invalidation, remain due.

The owner accepted later or missed observation in the spec's exact project-record, unchanged-byte access,
cursor raw-page, SQLite Task-read-error and omitted-Memory cases. Those cases include further durable
attachment commits, a possible durable project record, another first error, and silent completion with
pointer publication after a transient fault clears. Completion refusal withholds the invocation pointer.
Every actual allocation still needs advance reservation within budget. Keep all fixed cold checks,
source authentication, refusal-order and work/accounting obligations. The cursor acceptance is no
work exemption; the separate indexed-seek form still awaits express off-path-damage disposition with
its forward-migration decision.

The owner chose “A: Treat as ordinary data (Recommended)” for `$serde_json::private::RawValue` at import,
then limited scope with “2: Import-only”. Use ordinary JSON member/value semantics for state and
production run-event import, preserving strings as strings. The owner accepts the narrow difference
from Rust 1.0 values or accept/refuse decisions. Other validation, input limits, duplicate-key handling
and refusal ordering remain. Stored-event payload loading and event decoding retain their behavior.
E37 below resolves the additional import-time refusal proposal; qualification remains blocked pending
evidence.

**E37: refusal at import (owner decision, 3 December 2026).** The owner chose:

> 1: Refuse at import (Recommended)

Before persistence, compare the expected literal JSON import value with the result of each of the two existing stored-event read paths for the representation that would be written. Refuse the import if either path would refuse the representation or produce a different literal JSON value. Dry run, import and resume apply the same bounded decision and return a content-free diagnostic. This deliberately refuses affected legacy events at import. E36 continues to govern the stored-event readers.

Implement the decision at the import boundary. Establish fidelity for both read paths, literal linear work, and compliance with the selected 1 GiB memory limit, including simultaneously live allocations. Verify atomic refusal before persistence, including batch effects and resume progress. Independent review of the frozen correction and dispositions of its findings precede reconsideration of R-A. The owner decision authorizes the correction. R-A and qualification remain blocked pending evidence.

This decision supersedes the previously unresolved extra import-time refusal proposal. It does not authorize
normalization or a stored-event reader change. The correction is authorized; its evidence and review
gates remain due, and this documentation supplies no implementation or runtime pass.

| Ordered work / gate | Required result before advancing |
|---|---|
| Freeze the amended contract | Independently review correctness and importer security on the exact spec/plan head; disposition findings before affirmative lead adjudication. Observation acceptance alone grants no implementation scope. |
| Establish the admitted attachment trace | Separately admit exact source, owner, paths and outputs for facade call/await/retry behavior, writer execution, witnesses, completion reads and their call counts/first-refusal order, project-record writes and actual resume. Distinguish intended calls, attempted calls, submissions and actual executions. Unverified trace premises stay open. |
| Admit implementation scopes | All six attachment conditions remain: policy, reviewed/adjudicated amended design, remaining completion/facade evidence, one owner and separate generic-primitive/attachment admissions, field/hook and call admissions, and whole-invocation premise evidence (or a separately accepted slice making no work claim). Generic helpers require an admitted consumer or wait. Admit type before field/hooks before calls; no dormant item or build prerequisite substitutes for a gate. |
| Verify entry lifetime and execution accounting | Apply the spec's terminal-event rule, matching token operations, commit confirmation and destruction-before-charge-release. Test terminal clear versus later replacement; immediate cold then healthy warm jobs; late tokens, rollback, abandonment, unknown receipts and overlap. Record every execution, initial slot state and actual cold-read cost; derive reruns only over executed submissions in one common window. Observed zero reruns proves no universal no-re-execution premise. |
| Verify fixed observations and durable effects | Preserve byte-damage/restoration/identical-object vectors and add the accepted unchanged-byte access and SQL cases. Separate persistent and recovered faults, unattempted next call from attempted next call, and actual first error. Inspect committed attachments, project record and pointer. No terminal clear promises every subsequent healthy job is cold. Actual resume must be shown, not inferred from a direct-caller schedule. |
| Verify persistent shortage | After a cold first commit, reserve competing budget so the next same-key cold Task read cannot reserve. Compare the cold Memory refusal/rollback/prefix with a warm commit followed by Memory at the next applicable fixed cold check while shortage persists. Verify any durable project record, withheld pointer on completion refusal, live allocation within charge and charges within budget. |
| Verify recovered shortage | Repeat, releasing the competing reservation before the next cold observation. With no other fault, warm completion may succeed and publish its pointer without observing Memory. Retain the cold comparator's earlier refusal; check output and advance reservations. |
| Close literal SQL work | Establish the bounded design using actual queries/plans/call counts and all-phase accounting. Include visited table rows/index entries, both staging counts, retries/resume/invalidation and first-use construction. Retain cursor/indexed-seek on-path/off-path raw-damage comparisons and report delayed or missed detection. Products and timings are diagnostics, not a linear-work pass. |
| Freeze the import-only JSON correction and E37 refusal | Independently review corrected state and production event import on the same exact frozen source for member/value semantics, existing validation and resource bounds. Verify fidelity through both existing stored-event read paths for the representation to be written, the same bounded pre-persistence refusal and content-free diagnostic in dry run/import/resume, literal linear work, the selected 1 GiB limit including simultaneous live allocations, and atomic refusal including batch effects and resume progress. Disposition findings before reconsidering R-A; R-A and qualification remain blocked pending evidence. Linked-feature and layout evidence require separate affirmative checks. |
| Join native, six-family and allocation evidence | Follow actual corrective successors; require compatible affirmative evidence on one combined source/tree, selected-result last-error-owner custody including paired operation/rollback errors, ordered same-owner composition and audited overlaps. Isolated helper positives or byte equality do not establish full composition. Obtain fresh integrated admission before dependent slices. |
| Admit and execute qualification | Consume the verified executable, exact candidate-bound plan, independent review and explicit execution admission. The E37 evidence gate blocks qualification. Keep all staging, replay/recovery, live-copy, backup/restore, acceptance and publication holds and earlier failures/cancellations on record. |

The spec's Linux qualification table defines the required checks and outcomes, not results. Policy
answers discharge only their named observation holds. Those observation decisions authorize no new
refusal, facade check, reduced limit, work exemption, schema change, ordinary storage change or wider
shared-file admission. Escalations 22 and 28 separately govern named-site preparation and activation;
escalation 37 separately authorizes the import-time refusal above. Keep this contract PR draft through
review dispositions and required Linux CI. The goal remains active and
independent admitted work continues. These documentary decisions grant no implementation, runtime
result or merge on their own; merges follow the supervisor's merge gates.

## Tasks

A task that grows past about 5,000 changed lines (normally a PR stays under about 4,000) is split in its own PR series
and this table is edited in the first of them. "Suite" is `cargo test -p orch-engine --test storage_conformance`.

**Changed by the owner on 2026-11-21** (the spec's record I;
[issue 98](https://github.com/yuxhuang/r-orch/issues/98)). Claim latency is not a concern of release 1.1. T4's
report is not delivered to `main`, T4b is not run, T16 stores events in SQLite by the batched design and
builds no fallback, and no task measures a path as built. The rows of T4, T4b, T4c, T7, T16 and T27 say so
where they stand, and text marked "as it stood" is kept as a record. No task tests an event file: the run-id
vectors of the spec's "Filesystem names" are tested on the finish file, by T12 and T13.

### Entry steps: no product code

| Id | Task | Covers | Scope (paths) | Depends on | Verify | PR |
|---|---|---|---|---|---|---|
| T1 | Spec, plan and ADR 0017 | R1 | `docs/specs/`, `docs/plans/`, `docs/decisions/` | — | `./xtask/gate.sh fast --base origin/main` | 1 (first-review text, merged), then a follow-up PR (the corrected text) |
| T2 | Conformance suite on the file backend with its synthetic corpus; the pinned 1.0 contracts and the order-dependent reads list | R2, R3 | `crates/orch-engine/tests/storage_conformance.rs`, `crates/orch-engine/tests/storage_contract/`, `fixtures/storage-v1/`, `docs/storage-v1-conformance.md`, `docs/storage-order-dependent-reads.md` | — | Suite | 2 |
| T3 | Choose the SQLite library and its migration runner: the §4.8 check and the report, with its probes. ADR 0017 decision 19 carries the choice: `rusqlite` 0.41.1 with five features and `rusqlite_migration` 2.7.0. The report is revised for the two features the reviews added (`limits`, `hooks`) with probes of the limits, the authorizer, the progress handler, the interrupt and the heap limit; no dependency enters the product workspace before T9 | R4 | `docs/sqlite-library.md`, `docs/experiments/sqlite-library/` | — | `cargo deny check` on a whole workspace with the candidates connected; the probes on macOS and Linux | 3 |
| T4 | **Dropped as an entry step by the owner on 2026-11-21; its PR is not opened.** The first run was made on 2026-11-20, and its figures and its FAIL on macOS are kept in [issue 98](https://github.com/yuxhuang/r-orch/issues/98), which links the report and the results at the revision that holds them. As it stood: Measure batched event append against the first claim-latency budget, as a standalone experiment on macOS and native Linux | R5, R63 | `docs/sqlite-event-throughput.md`, `docs/experiments/sqlite-events/` | T3 | The report states the budget declared before the run, the figures and a verdict for each platform | — (was 4) |
| T4b | **Deferred by the owner on 2026-11-21: not run in 1.1.** No data set is authorised, and no harness, protocol file or verifier is built for it. As it stood, kept as a record: The revised event measurement that the owner directed at AP13: extend the standalone harness to the method of the spec's "Event measurement" (`ap13-realistic-v1`), write `protocol.json` from that section and record its SHA-256 with the spec's commit before the first repetition, and run the seven mandatory cells five times and the diagnostics three times on macOS hardware and on native Linux hardware. Every T4 file and figure is kept byte for byte, and the new results are a new data set. The proposed numbers and the results go back to the owner together; nothing in them is accepted before the owner answers. Each repetition runs under the host lease, held exclusively, with the host sampled, and on a platform whose class is recorded (the spec's "The host" and "Platforms and limits"). With no native Linux host the result is incomplete, a miss that macOS has shown stays a failure meanwhile, and a container on the macOS machine does not stand for a host | R5, R63, R26, R126 | `docs/sqlite-event-throughput.md`, `docs/experiments/sqlite-events/` | T4, T6 (the frozen method), T3's delivery for the library features | The harness's own checks and its timing check; the verifier's verdict for each platform and for both, by the one rule of the spec's "The verdict" (four axes; `PASS`, `FAIL`, `FAIL, INCOMPLETE`, `INCOMPLETE` or `CORRECTNESS_DEFECT`, with its exit), with each repetition's checkpoint calls and their outcomes, its host record and its overlap counts listed and the claims around each checkpoint reported apart; the cases of the spec's table under "What a miss selects", given by the verifier as written; the report names the path T16 takes only as the outcome the owner then rules on | — (was 4) |
| T4c | The number of rows in the largest goal pause and failure cascade on the live copy, counts only (AP8). The owner answered AP8 as recommended; this use of the copy still needs the owner's word, which neither that answer nor the answer D6 gives; it is the third thing the owner holds, outside the answers. Since 2026-11-21 the report that was to hold the count is not delivered (T4); where the count is recorded is not settled by this revision and is settled before T4c runs | R27 | records outside the repository; where the count alone is written is not settled (was `docs/sqlite-event-throughput.md`, which is not delivered) | T7 | The count and how it was taken, with no content of the copy | not settled (was 4) |
| T5 | Prototype "claim with a fenced lease" as a standalone workspace, across a suspend and resume and across a restore; report its result | R6 | `prototypes/fenced-lease/`, `docs/specs/2026-11-20-fenced-lease-prototype.md`, `docs/plans/2026-11-20-fenced-lease-prototype.md`, `docs/decisions/0018-fenced-lease-prototype.md` | T3 | The report states what a suspended machine and a restore do to a lease, and whether ADR 0017 decision 16 holds (spec AP11) | 5 |
| T6 | Security review of the spec and red-team of the plan (import cutover, single writer); their findings become spec rows or plan edits | all | `docs/specs/`, `docs/plans/`, `docs/decisions/0017-sqlite-storage.md` | T1 | Each finding is answered in PR 6 as accepted, rejected or modified | 6 |
| T7 | Approval gate. The owner has answered O1 to O10, AP1 to AP12, AP14 to AP20 and D1 to D8 as recommended, and AP13 in its direction; the spec's "Owner's answers" has a row for each id. On 2026-12-23 the owner chose option one for AP14's fifth point. The T23 implementation and release proof remain due. Still the owner's: the numbers and results of T4b; outside the answers, the word on using the live copy for T4c (AP8); and the merge of the follow-up PR that carries the corrected spec, which by the answer D8 follows the validation and the PRs of the entry steps and the reviewers' conditions, and by the answer D1 a re-review at the exact head; the merge of PR 1 on 2026-11-21 carried the first-review text and is not that approval. Then spec `approved`, plan `active`, ADR 0017 `accepted`. Since 2026-11-21 (the spec's record I): T4 and T4b are not inputs of this gate, the numbers and results of T4b are deferred and nothing waits for them, and the gate presents the spec, the library choice, the prototype's result and the open points | — | status lines; `docs/decisions/README.md` | T2, T3, T5, T6 (until 2026-11-21 also T4 and T4b) | The owner's approval recorded in PR 6 | 6 |

### Product: built on files, then beside files

T8 is delivered in small additive slices: T8a supplies the entity port; T8b
supplies remaining entity families and the file reference; T8c first supplies
event/lease contracts and their memory reference, followed by retries, intents,
request keys and attention. The file reference carries the event and lease
families too (registered beside the memory reference); SQLite wiring follows
T9/T10. The T8c event and lease slice does not complete T8 or release
the engine's dependency on the full operational port. The T8c intents slice
(typed `process.start`, `process.stop`, `workspace.remove` and `blob.delete`
payloads, project-local ids, bounded pending reads, idempotent completion and
7-day retention, with the same memory and file references) follows the same
rule. The T8c request-keys slice (a whole-scope key found by identity, project,
run, epoch and key, `New`/`Replay`/`ReplayWithoutResult`/`Mismatch`, one-hour
UTC-millisecond expiry, results over 64 KiB not kept, bounded expiry deletion,
with the same two references) is stacked on the intents slice. The attention
slice is stacked on the request-key slice: fixed typed facts, unique open rows,
revisioned acknowledgements/resolutions, bounded paging and resolved retention
share both references and their transactions. Empty daemon scope and nonempty
project scope remain isolated; consumers read daemon health explicitly in a second
snapshot. Its shared suite is registered on both references; file tests also cover
legacy/reopen and scope-invalid loads. SQLite, evaluation/maintenance, authorization
and CLI remain later tasks. Retry enumeration and final combined acceptance remain
separate slices. The v1 runtime stays active.

| Id | Task | Covers | Scope (paths) | Depends on | Verify | PR |
|---|---|---|---|---|---|---|
| T8 | Port v2 in `orch-core`, its fakes, and the v2 file adapter; the suite extended to all of port v2, with the rule that no two task ids of a project differ only in case, kept by the file adapter's own comparison | R7 to R15, R17, R97, R117 (the port and the file adapter), R132 (the caller's lineage in the port) | `crates/orch-core/src/store*`, `crates/orch-infra/src/storage/v2*`, the suite | T7 | Suite (file adapter) | 7 |
| T9 | Data directory, its lock, the 1.0 owner lock, the network-filesystem check; the confined-directory module and the project record named by hash; schema, migrations, connection settings; the unique index on `tasks` over the project and the id without regard to ASCII case | R18, R19, R21 to R23, R29 to R33, R77 (the lineage column and row), R102, R107 (the record), R117 (the index), R124 (the copy before a migration), R126 (the writer's settings, the sync settings read back on every connection that can write) | `crates/orch-infra/src/sqlite/`, `crates/orch-infra/src/data_dir/`, the workspace `Cargo.toml` and `Cargo.lock` and `crates/orch-infra/Cargo.toml` (`rusqlite` and `rusqlite_migration` exactly as ADR 0017 decision 19 names them, all five features of `rusqlite` at once, with the versions and advisories checked again; the `fs` and `dir` features of `nix`), `crates/orch-infra/tests/confined_dir.rs`, `crates/orch-daemon/tests/daemon_data_dir.rs`, `.cargo/config.toml` | T7 | `cargo test -p orch-infra --test sqlite_schema --test sqlite_migrations --test sqlite_connection --test confined_dir`; `cargo test -p orch-daemon --test daemon_data_dir --test daemon_legacy_lock` | 8 |
| T10 | SQLite adapter of port v2: the writer with lanes, the read pool, intents | R7 to R15, R24 to R28, R98, R126 (the backlog kept from the commit callback and the checkpoint's result), R127, R128 (with the failed top-level rollback), R130 (the query connection and its authorizer), R137 (the outcome of a checkpoint call), R140 (a failure on any connection), R97 (SQLite row hash and blob bytes) | `crates/orch-infra/src/sqlite/` | T8, T9 | Suite (SQLite): `cargo test -p orch-engine --test storage_conformance -- sqlite_` (the eight registrations, 135 cases; require 135 passed, 0 failed, 0 ignored); the writer, pool and storage library tests, `cargo test -p orch-infra --lib -- sqlite::writer:: sqlite::read_pool:: sqlite::storage::` (require a nonzero count, 0 failed, 0 ignored); the integration targets `sqlite_connection`, `sqlite_crash`, `sqlite_storage_crash`, `sqlite_public_writer` and `sqlite_writer_policy`, each `cargo test -p orch-infra --test <target>` (a crash target's one `ignored` test is its private child process, which the other cases run). Counts at `56ecd762e` are in "T10 verification selections" below | 9 |
| T11 | Blob store on disk, on the confined-directory module: a blob is reached only by a parsed hash; prompts by hash; attachments as blobs | R58, R59, R101, R102 (blobs) | `crates/orch-core/src/store/blob.rs`, `crates/orch-infra/src/blob/` | T9 | `cargo test -p orch-infra --test blob_store` | 10 |
| T12 | Engine on port v2, part 1: claims, leases, retries, start and finish a run; the workspace found by task id and the branch by its derived name, never by a stored path; workspace ownership: a directory is reused or entered, and a branch merged, only when a listing holds it under exactly the task's name, a new workspace is an exclusive create, and a task id that folds onto an existing one is drawn again; the `orch-peer` facade | R35, R36, R40, R20, R96, R106, R117 (`task.create`), R118 (prepare, reuse, merge), R145 (the task-aware workspace port and the process entry: "T12 workspace ownership port and process entry" below), R146 (the held process: pid and start identity committed before the agent runs, the entry by the held directory, identity-checked recovery: "T12 held process and directory entry" below), R101 and R129 (the spool is written under the finish file's name and removed after the commit, for any run id: the finish-file vectors of the spec's "Filesystem names", as a name and through both operations, with an outside canary; and what happens when the spool cannot be written), R132 (an earlier lineage is refused and changes no row) | `crates/orch-engine/src/orchestrator/`, `crates/orch-engine/src/peer_facade*`, `crates/orch-infra/src/process/`, `crates/orch-core/src/process.rs` and `crates/orch-core/src/test_support/process.rs` (the held companion port and its double), `crates/orch-engine/src/orchestrator/lifecycle_v2/` and `crates/orch-engine/src/container.rs` (the held start's consumer and its assembly only), `crates/orch-infra/src/workspace/`, `crates/orch-core/src/workspace.rs` and `crates/orch-core/src/test_support/workspace.rs` (the companion port, its handle and its double), `crates/orch-infra/src/data_dir/confined.rs` (the identity comparison and the handle's handoff only), `crates/orch-infra/src/data_dir/spool*` (the finish spool, on the confined-directory module of T9), `crates/orch-infra/tests/fs_names.rs` | T8, T10 | `cargo test -p orch-engine --test transactions --test leases --test retries --test task_statuses --test task_ids --test workspace_ownership`; `cargo test -p orch-core workspace`; `cargo test -p orch-core process`; `cargo test -p orch-infra workspace`; `cargo test -p orch-infra process`; `cargo test -p orch-infra --test fs_names`; `cargo test -p orch-peer` | 11 |
| T13 | Engine on port v2, part 2: cancel, pause, failure cascade; generations and recovery; the intent performer, whose intents hold ids and hashes and never a path, and whose `workspace.remove` and branch delete leave a directory or a branch that a listing holds under another spelling | R37 to R39, R41, R42, R28, R106 (intents), R118 (remove, delete, cleanup), R120, R101 and R129 (recovery checks, classifies, applies and removes the spool, reaching a file only under the finish file's name, for any run id: the same vectors and canary; an invalid file is removed and counted, and lineage and protected cascade refusal take precedence over terminal removal. Follow [Ordinary R39 finish and recovery](#ordinary-r39-finish-and-recovery) before implementation and acceptance) | `crates/orch-engine/src/orchestrator/`, `crates/orch-engine/src/intents*`, `crates/orch-infra/src/data_dir/spool*` (the read and the removal at recovery) | T12, T4c | `cargo test -p orch-engine --test transactions --test intents --test leases`; R41's four named recovery tests (listed in the spec's R146 test cell; none exists yet) are created here | 12 |
| T14 | Scheduler port with candidate order and agent rotation; paged retry deadlines; `metrics.get` | R55 to R57; ADR 0020 decision 13 | `crates/orch-core/src/store/scheduler.rs`, `crates/orch-engine/src/scheduler*`, `crates/orch-daemon/src/ops/` | T12 | `cargo test -p orch-engine --test scheduler --test order_conformance`; `cargo test -p orch-daemon --test ops_metrics` | 13 |
| T15 | Maintenance loop and its jobs; saved dispatch state. The [expiry proof matrix](#lease-expiry-qualification) is separately gated. | R43, R44, R60, R126 and R127 (the checkpoint job, its two triggers on time and on backlog, and the backlog's ceiling), R137 (which calls move the timer), R139 (the order and the bound of a stop), R140 (the reports for failing checkpoints and a backlog that stays) | `crates/orch-engine/src/maintenance*`, `crates/orch-daemon/src/lifecycle.rs` | T13 | `cargo test -p orch-engine --test maintenance`; `cargo test -p orch-daemon --test daemon_dispatch --test daemon_storage_failure` | 14 |
| T16 | Run events through the port: numbering, batches, gaps, tail reads, pruning, stored in SQLite as rows, by the batched design of the spec's "Writer lanes" (spec R63). No event fallback, no event file and no setting for another event path is built, and nothing is measured as a condition of this PR (the owner's decision of 2026-11-21, the spec's record I). No test of an event file is due in 1.1, the test of its name included: the run-id vectors of the spec's "Filesystem names" are proved on the finish file by T12 and T13 (spec R101, R129). The wiring builds one `EventProducer` per writer and meets the six obligations of "One retained producer per writer" (issue 448); a second retained producer needs a new design first. As it stood until 2026-11-21: Run events through the port: numbering, batches, gaps, tail reads, pruning; the path that the owner's ruling on T4b's result selects, SQLite rows or the file fallback, measured as built by the method of the spec's "Event measurement" before this PR merges; if the fallback, each event file named by the whole hash of the spec's "Filesystem names" and reached through the confined-directory module on append, read, tail read and prune | R14, R26 (one event transaction for all runs), R61 to R63, R139 (events handed over and not committed when a stop ends) | `crates/orch-engine/src/orchestrator/collect*`, `crates/orch-infra/src/sqlite/events*` | T10, T11, T13 | `cargo test -p orch-engine --test run_events --test maintenance` | 15 |
| T17 | Protocol 3: revisions, paging, request keys, the four error codes; client resend; CLI list flags. See [R49 proof](#r49-catalogue-and-runtime-proof). | R45 to R51, R134 | `crates/orch-proto/`, `crates/orch-daemon/src/ops/`, `crates/orch-client/`, `crates/orch-cli/` | T12 | `cargo test -p orch-proto`; `cargo test -p orch-daemon --test ops_request_keys --test ops_revisions --test ops_paging --test daemon_wire`; `cargo test -p orch-cli --test list_paging` | 16 |
| T18 | Authorization matrix in the dispatcher, with test principals | R52 to R54, R93, R133 (the operations) | `crates/orch-daemon/src/ops/`, `crates/orch-proto/src/ops/` | T8, T17 | `cargo test -p orch-daemon --test ops_authorization`; `./xtask/gate.sh full` (security-relevant) | 17 |
| T19 | Attention queue with two evaluator kinds and retry deletion reports; the disk floor. See [R49 proof](#r49-catalogue-and-runtime-proof). | R81 to R85, R131 | `crates/orch-engine/src/attention*`, `crates/orch-engine/src/disk_floor*`, `crates/orch-cli/` | T15, T17 | `cargo test -p orch-engine --test attention --test disk_floor`; `cargo test -p orch-cli --test attention` | 18 |
| T20 | Usage for every run, with the model when known and a NULL CLI version under E401 B. [#123](https://github.com/yuxhuang/r-orch/issues/123) excludes counts and model supplied solely by silent Codex starts. It proceeds independently of T28. | R86, R87 | `crates/orch-engine/src/orchestrator/`, `crates/orch-infra/src/adapters/`. The additive `crates/orch-core/src/{adapter,usage,lib}.rs` scope belongs to T28. | T12 | `cargo test -p orch-engine --test usage` and [T20 R87 qualification](#t20-r87-qualification) | 19 |
| T21a | The seeded fixture generator split out of T21 as a preparatory slice: `cargo xtask fixture-gen` scripts the real 1.0 file backend in a private temporary directory from a fixed seed, with a deterministic clock and ids; `--check` compares exact file sets and bytes with the checked-in `fixtures/storage/generated/` and changes nothing. One small scenario is checked in; large corpora for R66 and the importer's results stay in T21 | R90 | `xtask/src/fixture_gen*`, `xtask/src/main.rs`, `xtask/Cargo.toml`, `xtask/src/crate_graph.rs`, `xtask/tests/fixture_gen.rs`, `fixtures/storage/generated/` | T2 | `cargo xtask fixture-gen --check`; `cargo test -p xtask --test fixture_gen` | 20 (first slice) |
| T21 | `orch import` from a 1.0 directory (T23 owns archive input): dry run, bounds, resume; escalation 26 selected-memory argument, checked parsing, shared-budget enforcement and lower-limit/default Linux tests; escalation 29 destination observations, accepted residuals and E29-1–5 verification without releasing native/full-A holds; the source read by listing through the confined-directory module, the id rule, and nothing done outside the database except the native Run planning scratch permitted by "Escalation 15: native Run planning and R116 (2026-11-30)" and the destination-read housekeeping of "Escalation 18: locked destination reads (2026-12-01)"; the seeded fixture generator's further scenarios (T21a owns `xtask/src/fixture_gen.rs` and its first scenario; T21 extends it) and the hand-written hostile-source corpus (links, special files, traversal-shaped ids and names, a live canary process, a canary child left in the process group of a leader that has gone, two task ids that differ only in case, and a workspace with a canary under another spelling of a task's id). The check, before the first destination write, that no two task ids of the source have one fold key and that no name listed in `workspaces/` folds onto a task's id without being it; `workspaces/` is listed for its names alone. The catalogue rewrite and qualification of "Escalation 19: importer work and metadata admission (2026-12-01)", including its preflight metadata charge and unchanged million-entry limit, with memory governed by escalation 26. The source-budget pass of the spec's "Import bounds": every document measured for bytes, depth, nodes, aliases, expansion and tags before anything is built from it, on 1.0's own guarded reader (`orch_core::definition_yaml`) where that already holds the limit; event lines read as a bounded stream; the check of the whole source before the first destination write, subject to the escalation 15 scratch terms and proof obligations; and the hostile-document corpus (the review's depth and alias documents, merge-key bombs, tags, each limit and one over), run in a child process under a time and a memory ceiling. The six cases of `config.yml` and the classes of an `_index.json` that the spec's "Import rules" tabulate, with the statements of what 1.0 did with a refused file and the vectors C-V1 to C-V14 and X-V1 to X-V14 as tests; neither path gets a caller before the owner has merged the contract text that carries them ("T21 config and index contract") | R64 to R70, R90, R99, R103 to R105, R109 to R112, R116 (a 1.0 source), R117 (a 1.0 source), R119, R121 (the record), R122, R123, R125, R97 (imported text over 64 KiB) | `crates/orch-infra/src/import/`, `crates/orch-cli/src/commands/import*`, `xtask/src/fixture_gen.rs`, `fixtures/storage/`, `crates/orch-infra/tests/source_budget.rs`, `crates/orch-cli/tests/import_hostile.rs` | T10, T11, T2 | `cargo test -p orch-cli --test import --test import_hostile`; `cargo test -p orch-infra --test source_budget`; `cargo xtask fixture-gen --check` | 20 |
| T22 | `orch db` with the daemon running: status, verify (including that every `task_epochs.next_epoch` is at least 1), query, prune (see [T22 prune qualification](#t22-prune-qualification)) | R52 to R54, R62, R72 to R74, R79, R121 (status), R130 | `crates/orch-daemon/src/ops/`, `crates/orch-cli/src/commands/db*` | T10, T16, T17 | `cargo test -p orch-cli --test db_commands` | 21 |
| T23 | Build the full backup first (SQLite consistent copy, named blobs, empty `repos/` and one manifest), then the stopped-daemon restore, then the two thin archive commands. Keep each switched off and use invented data. The 2026-12-24 owner decision makes export a full backup in an exclusive uncompressed 0600 archive with a one-line notice. Import preflights a database-free destination and its discovery entries, then uses confined extraction, the exact backup layout and verified hashes. Bind the authorized project directory before installation and complete the discovery files under the R138 marker. Preserve AP14's workspace consent, R78/D-1 disclosure, new lineage and generation, R138 recovery, the disk-space check, and #596. Keep vacuum offline. Remove old format-only code separately after checking callers. Prefer existing dependencies. If a new archive dependency is needed, document its name, size, licence and necessity. For the R113 reader that is `tar` 0.4.47, for field decoding only ([ADR 0037](../decisions/0037-packed-archive-container.md)). The reader stays switched off at least until the [container proof plan](#packed-container-proof-plan) is met and T24 enables the archive commands. See [backup and recovery admission](#t23-backup-and-recovery-admission). | R75 to R80, R100 to R102, R105, R107, R108, R113 to R115, R117, R124, R132, R133, R138, G3, G4, G9 | `crates/orch-infra/src/sqlite/backup*`, `crates/orch-infra/src/import/`, `crates/orch-cli/src/commands/db*` and `import*` | T22; reuse T21's import command boundary | `db_backup_restore`, `db_export_import`, `restore_fencing`, `db_offline` and [D-1 acceptance](#restore-disposition-qualification). Use the named Linux proofs in R113–R115 and [Archive import proof plan](#archive-import-proof-plan). Compare every snapshot row and blob hash and check the allowed installed differences under G4. Prove fencing and confirmation under G9. Independent implementation reviews and hosted qualification remain due. | 22 |

### R49 catalogue and runtime proof

[E454 AP7 in the spec](../specs/2026-11-20-sqlite-storage.md#protocol-3-read-catalogue)
binds the inactive T17 catalogue and the paired runtime checks.

| Owner | Scope | Checks and acceptance |
|---|---|---|
| T17, inactive catalogue | `crates/orch-proto/src/v3/page.rs` and the catalogue and protocol fixtures | Run `cargo test -p orch-proto --test catalogue --test protocol3`. Classify every Read exactly once and reject omissions (including names without a list suffix), duplicates, retired names and non-reads. Check both inbox sorts, the general ID-sort and argument-collision assertions with the required recipient fixture, and unchanged protocol 2. |
| T17, wire and walk | Protocol 3 paging, daemon read dispatch and the full CLI walker | Use the daemon `ops_paging` and CLI `list_paging` suites for #510 through composed SQLite and P-E4 at the resume boundary. Cover the Task and goal-task paths and the Agent, Team, Run, Message, Goal and Context wire paths with the applicable short and long cursor cases and the offset control. Config and Template have storage-only coverage. Prove recipient, pending state and liveness at the captured cutoff on all inbox pages, the exact default and ID orders, and context expiry filtering on every page against the walk's captured instant. Prove that a resumed walk discards its buffer on `InvalidCursor` and returns the complete ordered result or the defined terminal error. |
| T19 with T17 | Attention paging and snapshot/count integration | Keep the attention filter, resume, malformed-cursor and full-snapshot count proofs open. Compare the count to the rows of the same snapshot and preserve the applicable snapshot and resume obligations at the protocol boundary. |
| T24 | Inactive-to-active integration and CLI agent compatibility | Compare the authorized `remote.status` projection against exact 1.0 agent rows and order using local, inbound and remote fixtures. Prove the full CLI walk emits the restored local order followed by a single remote append, including after a restart. Prove explicit limit or cursor pages and counts contain stored agents only. Escalate to the supervisor if the existing read cannot supply the projection. Retain end-to-end #510, snapshot, context expiry on every page and activation checks at the applicable T17/T19/T24 boundaries before enabling the new path. |

The frozen inactive slice exercises classification, sort membership and the inbox fixtures.
The runtime rows remain open. Admission requires independent review and successful Linux
check and test on the actual merge. Full ambient and post-merge verification remain open.

T8 is split to keep each PR below about 3,000 changed lines. T8a introduces the
additive entity contract, the in-memory fake and backend-neutral entity scenarios
(R7–R11, R15, and the caller fields of R132); it leaves v1 traits and runtime
wiring intact. T8b depends on T8a and adds the file reference plus blob,
configuration and template coverage, including the file adapter's own R117
comparison. T8c depends on those foundations and supplies the operational port
and full conformance coverage (leases, event batches, retries, intents, request
keys and attention). Prototype-dependent lease mechanics consume accepted E
there. Full-port consumers T10 and T12 remain dependent on completed T8, not on
T8a alone. This split implements the supervising session's 2026-11-21 direction
to start independent T8/T9 work from merged PR 95; it does not approve the
remaining entry evidence or reserved owner decisions.

T8b adds two families to the port, project settings (`project_config`: key,
value, revision) and templates (`templates`: name, body, revision), listed by
their exact key in byte order like context entries, and the shared scenarios for
them, for the 64 KiB text threshold of R97 and for the task-id fold rule of R117.
The shared `text_over_64_kib_round_trips_through_the_blob_store` scenario checks
that text on both sides of the line comes back whole and replaceable. The file
reference also checks its persisted hash-backed rows against the confined disk
blob store in `storage::v2::tests`, including the UTF-8 byte boundary, reopening,
project separation and rollback. Inline rows retain their existing encoding;
external rows need the new reference reader. This reference-only encoding does
not migrate production files. R97's SQLite blob integration remains with its
adapter; the shared round trip alone does not prove that backing.

### T17 project config reads (E576)

The [spec's Q1–Q5 contract](../specs/2026-11-20-sqlite-storage.md#project-config-reads-and-edits)
accompanies the first inactive project config reader for #1091. Rows 27 and 28 are `config.get`
and `config.definition.get`. Row 33 (`ui.bootstrap`) remains separate.

The frozen rows 27–28 call authorization before opening one project snapshot. The typed projection
covers 20 known leaves and their seven parents. Both reads use the same cap resolver as admission.
The leaf, its parent and the definition expose effective six for omission and explicit six alike.
The frozen reply shapes have no default marker. For an explicitly uncapped project, the config
reply carries a present null. Row 33 still needs the agreed representation of uncapped and default.

The synthetic cases in `crates/orch-daemon/tests/config_reply.rs` cover typed values and defaults,
parent shapes, omitted values, legacy and native key refusals, stored damage, authorization before
read, project isolation and one snapshot. `the_agent_limit_is_the_one_admission_applies` checks
absence, explicit values and stored null through all three config views. The definition assertions
compare the SHA-256 digest with the exact decoded document bytes. The lower-size framing case
compares the reassembled payload. The exact-ceiling cases check framing and named refusal above
the ceiling. Inspect their hosted admission and duration. These references describe the assertions
in the freeze.

Before first use:

1. Prove the served T18/T24 caller and project binding, stale and cross-project refusals, Outbox
   and socket delivery, the CLI text and JSON paths and full reassembly through flush. Retain the
   named test for unknown keys and the digest check over the decoded document. Complete the
   independent ceiling payload comparison and establish a pre-encoding memory bound or obtain
   an explicit SR-2 disposition. Final encoded size alone leaves the earlier allocation unbounded
   by the reply ceiling.
2. Mark the effective default where the client supports it. Keep the shared resolver and the agreed
   uncapped representation in the separate row 33 work.
3. Before enabling apply, prove provenance, explicit write intent and compare-and-set behavior
   for unchanged reads, unrelated edits, explicitly setting six, clearing to the default and
   round-tripping an explicitly uncapped project. Check that unknown keys and direct parent
   assignments are refused by name and that legacy data and the original file survive.

Keep #1091, #1377 and the served-route, activation and first-use holds open. Renew independent
review for the combined change before config readiness and qualify the actual merge.

### T22 prune qualification

The spec and plan are the first commit of this slice. The subsequent storage changes qualify the dormant
driver under [On-demand event pruning](../specs/2026-11-20-sqlite-storage.md#on-demand-event-pruning).
Replace the provisional `EventRetention::older_than` refusal with per-class retention and explanatory
results for both modes. Keep the results internal during this slice. CLI help and rendering, IPC,
production callers and daily-job changes belong outside this slice.

Focused regressions for the inactive slice must cover these cases.

| Check | Required evidence |
|---|---|
| Default policy and flag | Effective successful/other finished ages are 90/365 with no flag, 90/365 with N=30, 180/365 with N=180 and 400/400 with N=400. At the effective cutoff each class keeps its events. Just beyond it the class is eligible. |
| Retention explanations | Exercise both mixed `never` cases and both classes at `never` (successful no-op). In real and dry modes, assert a class-specific explanation for every class set to `never` or kept at its configured age because N is smaller, including the failed class at N=30 and N=180. Check the guidance to change the setting to prune sooner. |
| Dry-run parity and overflow | On identical data and clock inputs, predict the real deletion counts without changing rows or bookkeeping. Seed the stored count at MAX with one remaining event and require the same checked-overflow refusal in both modes. |
| Cutoff and forward scan | Roll UTC backward across an eligibility boundary between selection and writer revalidation. Eligibility stays tied to the invocation cutoff while the prune stamp uses its own time. Verify forward-only scan and rescan from committed state on a later invocation. |
| Transaction cut | Cross 20 ms at equality during validation before a later atomic delete and bookkeeping unit. Verify the deferred cursor and first-unit progress. Count event deletes and run updates as physical rows toward R27. |
| Commit outcome | Simulate a COMMIT that reaches disk then returns an error. Retain the episode through authoritative reconciliation or supported recovery and prove exact counts and Claims progress without replay. Separately prove that a confirmed rollback leaves the failed unit intact and that a rerun resumes from committed state. |
| Preservation and damage | Verify a zero-event run gets no new stamp, orphan events and referenced data survive, and a damaged run stops the pass with earlier commits intact. |

Require focused regression evidence and independent code and security review on the resulting inactive
delta. Before either production entry point can be exposed, also prove that a local owner can use it and
that workers, tasks, cross-project callers, MCP sessions, agent context and nonlocal callers are refused
before admission. Verify that the dispatcher supplies the authorized project and configured retention,
and that help and both outputs explain retention at the public boundary. Inactive driver evidence does
not satisfy these wiring checks.

### T8 reference verification crosswalk (issue 130)

Run each bare filter in R8–R15 with
`cargo test -p orch-engine --test storage_conformance -- <filter>`.
First list it with the same command plus `--list`: require the named scenario
under every expected registration below, then run it and require that many
passing tests, zero failed and zero ignored. Since T10 (issue 450) the expected registrations include the SQLite ones:
the spec's "The eight SQLite registrations of the conformance suite" lists them, and
`cargo test -p orch-engine --test storage_conformance -- sqlite_` selects all of them (135 cases at `56ecd762e`; 133 when #385 registered them, 135 since #454 added two lease cases). Cargo exits successfully for zero
matches; that is a failed verification. `--exact` requires the full listed test
name, for example `file_leases_v2::one_of_many_concurrent_claims_wins`, and must
execute exactly one test. Do not prefix a filter with `storage_conformance::`.

| Requirements | Bare filters | Expected registrations per filter |
|---|---|---|
| R8, R11 | `revisions_and_positions_for_every_entity_family`, `stale_revision_is_refused_and_changes_nothing`, `deletion_never_reuses_a_position` | 4: `memory_v2`, `queued_memory_v2`, `file_v2`, `sqlite_v2` |
| R9 | `page_bounds_defaults_and_optional_count` | Same 4 entity registrations |
| R10 | `cursor_walk_is_stable_under_inserts_and_deletes`, `cursor_is_bound_to_project_filter_and_sort` | Same 4 entity registrations |
| R12 | `one_of_many_concurrent_claims_wins`, `an_agent_holds_at_most_one_active_lease` | 3: `memory_leases_v2`, `file_leases_v2`, `sqlite_leases_v2` |
| R13 renew/release | `epochs_only_grow`, `a_stale_epoch_is_refused`, `release_ends_the_lease_and_keeps_the_epoch_counter` | Same 3 lease registrations |
| R13 append, R14 | `stale_lineage_epoch_missing_lease_and_task_mismatch_change_nothing`, `duplicate_counts_first_bytes_and_range_tail_order`, `transaction_error_rolls_back_append_gap_prune_and_entities` | 3: `memory_events_v2`, `file_events_v2`, `sqlite_events_v2` |
| R15 | `caller_selects_the_project_and_keeps_the_principal`, `settings_and_templates_belong_to_their_project` | Same 4 entity registrations |
| R97 whole text | `text_over_64_kib_round_trips_through_the_blob_store` | Same 4 entity registrations; this alone cannot observe blob backing |

The Task cursor exception of R10 (issue 277, option A) is proved by two `orch-infra`
unit tests, not by the conformance filters above, so they have no registrations in
`storage_conformance`. Each selection must execute one passing test:

| Requirement | Exact selection (append `--exact`) | Proves |
|---|---|---|
| R10 refusal | `cargo test -p orch-infra --lib -- sqlite::task_adapter::tests::a_deleted_row_is_resumed_at_the_shortest_fallback_and_without_one_it_is_refused` | A deleted anchor resumes at its shortest fallback (past the keys, from a prefix of the next row, or from the next row itself); with the anchor and its successor both deleted, a long-ID cursor whose IDs part beyond the carried prefix is refused as `InvalidCursor`, never resumed at a guessed position, and the surviving rows stay listed |
| R10 continuation | `cargo test -p orch-infra --lib -- sqlite::task_adapter::tests::a_walk_returns_every_row_once_when_the_row_each_page_ends_on_is_deleted` | For every Task sort, with tied and untied integer keys, a walk that deletes the row each page ends on (or the whole page) before the next page returns every row exactly once, in order (the walk is compared with the list taken before it began, so the rows deleted along the way are in it, returned on the page that ended on them) |

These two names cover only the Task cursor on SQLite. Every other obligation of
R10, including the filter and sort binding and the walk for the other entity
families, stays with the bare filters in the R10 row above. The cursors of the
eight families other than Task (R10 as the owner's rulings of 2026-11-26 changed it)
are proved by the vectors of "Non-Task cursors" below, which are named tests of the
page PR and are not built yet: they have no registration and no result.

PR142's file-specific R97 proof is
`cargo test -p orch-infra --lib -- storage::v2::tests::text_over_64_kib_round_trips_through_the_blob_store --exact`
and the same command with the full filter
`storage::v2::tests::inline_threshold_counts_utf8_bytes_and_preserves_empty_values`.
Each exact selection must execute one passing test.
It asserts a null persisted text slot, the SHA-256 in its reference, actual disk
blob bytes, and whole values after reopening by get and list. The threshold is
65,536 UTF-8 bytes, not characters. The reference follow-up tests pin empty
references, absent/invalid pointers, non-null targets, correctly hashed non-UTF-8
bytes, invalid hydrated records, RFC6901 key escaping and array indexes above
zero. Corrupt JSON must retain `Error::Serde`, the document path and its cause;
semantic row corruption must retain the named diagnostic. The untagged inline
record decoder currently reports a variant mismatch rather than field detail;
this test records that limitation without changing the reference format.

These are reference checks on Linux, not acceptance of the SQLite backend.
T10 registered SQLite in PR #385 (squash `964e1144a`); the change that closes issue 450
updates this table's expected registrations: the entity, event and lease rows above count `sqlite_v2`, `sqlite_events_v2`
and `sqlite_leases_v2`, and the other five suites (operational, intent, request key, retry, attention) are
registered on SQLite as well. T10 must still assert
actual SQLite row hashes plus disk bytes for R97. Separate SQLite unit scenarios
are useful but do not replace those registrations. T12 owns stale-epoch finish
and runtime restart/renewal proof; T16 consumes SQLite event conformance. T21 owns
R97 import backing (the proposed import test does not exist yet). T27 records
those actual named checks and rejects empty or ignored selections. T25 retains
the file reference as a dev-only dependency. The name alignment for R7, R117
and the caller part of R132, the frozen-trait record and the pending-message,
run-order and retry-text decisions belong to issue 109 and are in "T8 consumer
contracts (issue 109)" below; this name reconciliation changes none of them. Full
T8 acceptance is recorded, with its scope and the R56 limit, under "Full T8" in "T10 acceptance record"
below; before that record it required the accepted operational integration and issue
109's consumer dispositions. macOS is tracked in After 2.0 under the owner's
Linux-only direction through 2.0.

### T10 verification selections (issue 450)

The T10 row's "Verify" column names these selections. Each one was listed and run on Linux at `56ecd762e` (code of `main`
after #480; the documentation change on top touches no code) and executed a nonzero number of tests with 0 failed. A selection
that matches zero tests or ignores one fails verification, as in the crosswalk above. `sqlite_writer` is not a test target
(its earlier appearances as one, in the T10 row, in R24's test cell and in the foundation note, were corrected under issue 450); the writer's tests are library tests.

| Selection (all `cargo test --locked`) | Requirements | Result at `56ecd762e` |
|---|---|---|
| `-p orch-engine --test storage_conformance -- sqlite_` | R7 to R15 and the operational port on SQLite (the eight registrations) | 135 passed, 0 failed, 0 ignored (346 filtered out); `--list` names the same 135 (481 in the whole target) |
| `-p orch-infra --test sqlite_connection -- read_connections_cannot_write --exact` | R24 | 1 passed |
| `-p orch-infra --lib -- sqlite::writer::tests::writes_run_one_at_a_time_on_one_connection --exact` | R24 | 1 passed (it runs its body in a child process and waits for it) |
| `-p orch-infra --lib -- sqlite::read_pool::tests::a_read_snapshot_does_not_see_a_later_commit --exact` | R25 | 1 passed |
| `-p orch-infra --lib -- sqlite::writer::tests::claims_precede_queued_work_and_other_lanes_use_deadlines --exact` | R26 (the order only; four of the five names the spec listed bear no test) | 1 passed |
| `-p orch-infra --lib -- sqlite::read_pool::tests::exhaustion_waits_until_deadline_and_never_opens_an_extra_reader --exact` and `... a_waiting_reader_uses_the_released_slot_before_its_deadline --exact` | R98 | 1 passed each |
| `-p orch-infra --lib -- sqlite::writer::` | writer foundation, lanes, retained writes | 62 passed |
| `-p orch-infra --lib -- sqlite::read_pool::` | R25, R98 | 13 passed |
| `-p orch-infra --lib -- sqlite::storage::` | the composed `Storage` adapter, containment, prior latch, task cleanup | 95 passed |
| `-p orch-infra --test sqlite_connection` | connection settings, read-only readers, private files; R24 | 8 passed |
| `-p orch-infra --test sqlite_writer_policy` | R128 | 23 passed |
| `-p orch-infra --test sqlite_public_writer` | R128, the public writer | 11 passed |
| `-p orch-infra --test sqlite_crash` | process kill of the production writer at statement, body-return and receipt boundaries, on synthetic tables | 3 passed, 1 ignored (the private child process, `writer_crash_child`, which the three cases start) |
| `-p orch-infra --test sqlite_storage_crash` | process kill through the composed `Storage` at callback and receipt boundaries, on synthetic config and template rows only (its header) | 5 passed, 1 ignored (`storage_crash_child`, likewise) |

Neither crash target simulates an interruption inside `COMMIT` or a power loss (both headers say so). The whole-adapter review
found no process-kill test through `Storage` for any family other than config and templates, nor for events, leases or request
keys (issue 450). Issue 149, which asked for the crash coverage of the combined adapter, was closed by PR #442 with the callback,
cleanup and receipt boundaries of "Crash points" and "The callback boundary" below; PR #442 added no such kill, so issue 149 does not
own them. They stay a residual of the T10 acceptance and are carried by the crash gate of T27, which must kill a process through
`Storage` for each of the three families or record why it does not. A passing selection above is a result of that selection;
it is not the T10 acceptance, which is recorded in "T10 acceptance record" below.

### Permanent input refusal (issue 441)

[ADR 0020](../decisions/0020-storage-consumer-contracts.md) decision 8 records the decision, the spec's "Permanent input
refusal (issue 441)" (under "Storage port v2") states the contract, and `docs/TRAITS-FROZEN.md` ("Added for issue 441")
records the signatures. PR #552 landed the ordinary Task and Context refusal contract at `f1861be2`. The
three adapters refuse the same Task keys, Task times and Context provenance with `StoreError::Unrepresentable`.
SQLite maps the native refusal after observing it in its failure state. T12's first Task write and retry
classification need this distinction from backend faults.

**AP5 diagnostic amendment (E454, approved design).** Freeze the scoped wording in
[TRAITS-FROZEN](../TRAITS-FROZEN.md#added-for-issue-441-adr-0020-decision-8), the spec's protocol 3
diagnostic sentence, [ADR 0036](../decisions/0036-retained-storage-diagnostics.md) and the
[protocol reference](../internal/retained-storage-diagnostics.md). The implementation and
[runtime acceptance matrix](../internal/retained-storage-diagnostics.md#runtime-acceptance) are pending.
Return for a decision if the retained path cannot preserve actual response provenance within scope or
if a genuine structured writer reply cannot supply detail. AP4 stays reserved to the owner. The existing
#441 first-use and release conditions below continue to govern T12.

**Landed pieces.** The original code candidate was `deb18c4cb` (tree `361ed8e8b`).

| Piece | Where | State |
|---|---|---|
| `StoreError::Unrepresentable`, `Caller::validate_context_provenance` | `crates/orch-core/src/store.rs` | Written; `store::entity::permanent_input_tests::context_provenance_bounds_only_persisted_identity_and_run` |
| `Entity::validate_storage_input` (Task keys and canonical times) | `crates/orch-core/src/store/entity.rs` | Written; `store::entity::permanent_input_tests::task_keys_and_canonical_timestamps_have_exact_boundaries` |
| The memory fake's `create` and `update` | `crates/orch-core/src/store/fake.rs` | Written; `store::fake::permanent_input_tests::permanent_input_refusal_preserves_operations_and_transaction` |
| The file reference's `create` and `update` | `crates/orch-infra/src/storage/v2.rs` | Written; `storage::v2::permanent_input_tests` (2: the same scenario, and a backend fault that is `Backend`) |
| SQLite's two public converters | `crates/orch-infra/src/sqlite/storage/mod.rs`, `crates/orch-infra/src/sqlite/entity_router.rs` | One arm each, after the failure observation. Mapping the entity router alone left 48 passed and 18 failed: the composed `Storage` calls the second converter through `Unit::observed` |
| The public matrix on the three adapters | `crates/orch-infra/tests/permanent_input.rs` | Written: 66 tests |
| Fixtures the new rule invalidated | `crates/orch-core/src/test_support/factories.rs`, `crates/orch-engine/src/orchestrator/claim_v2/tests.rs`, `crates/orch-infra/src/sqlite/task_page/tests.rs` | Migrated; deliberately invalid inputs stay invalid |
| The claimed-Run lifecycle proof on three adapters | T12's claim-allocation lifecycle task | **Held, not built** (the proof on a real run); the allocation it needs, and the three-adapter proof of the guard, are the slice "Claimed Run allocation (issue 441)" below, built by the producer's change and inactive |

**Original test selections and counts at PR #552** (Linux, a private checkout, the default Cargo target).
The #545 section below lists the expected counts for the integrated fix.

| Command | Expect |
|---|---|
| `cargo test -p orch-infra --test permanent_input` | 66 passed, 0 failed |
| the same with `-- memory::`, `-- file::`, `-- sqlite::` | 20 each |
| the same with `-- file_` and `-- sqlite_` | 3 each (the single tests: reopen, backend fault, damaged data) |
| `cargo test -p orch-core --features test-support --lib -- permanent_input_tests` | 3 passed |
| `cargo test -p orch-infra --lib -- permanent_input_tests` | 2 passed |
| `cargo test -p orch-infra --lib -- mixed_timestamp_precision_is_a_documented_incompatible_representation` | 1 passed |
| `cargo test -p orch-engine --lib claim_v2` | 42 passed (0 before the fixture migration) |

The 66 are the 20 scenarios of the spec's table on each of the memory fake, the file reference and SQLite, and six single
tests. The Context scenarios use an Owner, a Worker and a Task principal, a Task principal once for its identity and once
for its run, and on SQLite read the four native `set_by_*` columns before and after an update.

**Earlier results that stay on record** (the builder's receipt; not re-run by the writer of this section): the first
matrix on the first head passed 44 and failed 16, the converter-only repair passed 48 and failed 18, the claim fixtures
passed 0 and failed 42 before their migration, an unbounded libtest run of the `storage::` library selection failed 163
with `TooManyOpenFiles` at a soft limit of 1,024 files and passed (471, 1 ignored) with `--test-threads=4`, and the first
scoped Clippy run reported `type_complexity` in a test helper before a named alias fixed it. PR #552 landed the
66-test matrix. The additional Task precedence tests are listed in "Task refusal precedence (issue 545)" below.

**Held: the identity of a claimed Run** (the lead's decision of 28 November 2026, option A). The change that carried
this section proved the ordinary public-port refusal and claimed no parity for a claimed Run: SQLite's native guard refuses
a changed `task_id` or `agent_id` on a Run with a stored claim tuple, and the references had no such guard and no durable
claim allocation to build one from. The lead's decision of the same day (option A of "Claimed Run allocation (issue 441)"
below, ADR 0020 decision 10) supplies that allocation and the reference binding as an inactive slice with its own
contract. Before the first path that relies on a claimed Run's identity is enabled, the proof stays the one this paragraph
first required: on the memory fake, the file reference and SQLite, the typed refusal, the unchanged Run, revision and
claim identity, and the valid same-identity update, varying `task_id` and `agent_id` separately with a current revision,
during the claim and after the lease is released, with a reopen for the persistent stores and an ordinary unclaimed Run as
the control. That proof is R144's public matrix. The native guard is unchanged, and issue 441 stays open: the change that
carried this section refers to it and does not close it, and neither does the slice below.

**Release of the first use.** T12's first Task write, and any retry classification that depends on this variant, are
released when the controller records all of: a reviewed, accepted producer commit that is part of the consumer's base;
the matrix above and its three-adapter assertions (the same valid boundary and refused inputs, content-free errors,
rollback and a separately classified backend fault) run on that commit; the dispositions of an independent code review
and a static security review of the completed head (the earlier reviews' verdicts on `f4e3bde1e` stay on record and accept nothing of the completed head); and the
development-fast results and the current-`main` hosted Linux `check` and `test` on the actual merge, with a `CLEAN`
merge state. Nothing in this section releases them. The claimed-Run proof above is a separate hold.

**Follow-ups kept with their issues (none is a contract waiver):** #544, the 65,536 and canonical-time bounds are written
in `orch-core` and in the SQLite codec and the shared tests keep them equal. #545 has its own section below.
For #546, PR #578 landed the retry storage format that preserves R97's whole-text promise ("Retry diagnostic format
v2 (issue 546)"). The security reasoning behind the bounds and the evidence for them stay private.

### Task refusal precedence (issue 545)

[ADR 0020](../decisions/0020-storage-consumer-contracts.md) decision 8 records the Task update order accepted on
29 November 2026. A Task update checks the stored row and expected revision, then validates the value, then increments
the revision. The fix moves SQLite's validation ahead of the increment in `TaskWrite::update_inner`. The
spec's "Permanent input refusal (issue 441)" lists the stale, invalid and valid controls and the unchanged-row
assertions. The contract specifies no ceiling order for another family. This slice has no daemon caller.

| Linux test selection | Expected with #545 integrated |
|---|---|
| `cargo test -p orch-infra --test permanent_input` | 75 total, the 66 from PR #552 plus three stale controls and six durable ceiling tests |
| The same with `-- file_ceiling::` or `-- sqlite_ceiling::` | 3 each |
| The same with `-- stale_invalid_update_keeps_stale_precedence_and_state` | 3, one per adapter |
| `cargo test -p orch-core --features test-support --lib -- revision_ceiling` | 3 private memory ceiling tests |

**Previous verification.** The original #545 freeze recorded 75 public and three private memory tests passing, and
a subsequent development `fast` run on the corrected combined head passed 7,151 tests with 14 ignored. The earlier
characterization run failed the #494 snapshot retirement test (6,906 passed, one failed, 13 ignored). Its isolated
retry passed. An intermediate development run failed the blob round-trip and single-writer admission tests
(7,084 passed, two failed, 14 skipped). The initial and interrupted attempts remain in the private evidence.

**Current verification.** The documentation and implementation are reconciled against the current base in parallel.
The prior tests and reviews apply to their original heads. The integrated change needs its own verification, review
of changed bytes and successful Linux `check` and `test` on the actual merge. T12 first-use and acceptance gates
continue to apply.

### Claimed Run allocation (issue 441)

[ADR 0020](../decisions/0020-storage-consumer-contracts.md) decision 10 records the lead's decision of 28 November 2026
(option A), the spec's "Claimed Run allocation (issue 441)" (under "Storage port v2", requirement R144) states the
contract, and `docs/TRAITS-FROZEN.md` records the signature (C3, done: "Added for issue 441 (ADR 0020 decision 10)"). Decision 8 held the identity of a
claimed Run because the port had no durable claim allocation. This slice builds one: a required `LeaseWrite` method
`allocate_claimed_run(run, now_ms) -> Result<ClaimedRunOutcome>` that claims the lease, issues the Run's claim tuple from
two durable per-task counters (`run_no` and `attempt_no`), creates the Run and binds its task and agent, as one unit that
restores everything when it fails, also when the callback catches the error. The three adapters then refuse a changed
`task_id` or `agent_id` of a bound Run with the same `Unrepresentable`. It is inactive: no daemon path calls it, and the
engine's `claim_v2` still calls `claim_lease` and an ordinary `create`. A test result is a receipt of the PR that carries
the change, not a statement of this plan.

**What existed before the slice.** Read at `main` `55cc79e06` (tree `604e5a781`); the producer's change adds the pieces that
"As built" below lists.

| Piece | Where | State |
|---|---|---|
| `LeaseWrite` with `claim_lease`, `renew_lease`, `release_lease` and the reads; `ClaimOutcome` | `crates/orch-core/src/store/leases.rs` | Written. `claim_lease` returns `Granted(Lease)` or `Held(Lease)` and creates no Run |
| The three `LeaseWrite` implementers | `crates/orch-core/src/store/fake.rs`, `crates/orch-infra/src/storage/v2.rs`, `crates/orch-infra/src/sqlite/storage/ports.rs` | Written; no other implementer exists on the base |
| The claim tuple, its two-case `CHECK`, the three unique indexes and the native guard | `crates/orch-infra/src/sqlite/schema.sql`, `crates/orch-infra/src/sqlite/agent_team_run/mod.rs` (`claim`, `update`, `NativeError::ClaimedIdentity`) | Written. Ordinary creation leaves the tuple absent; nothing allocates a tuple |
| Epoch allocator and the lease savepoint | `crates/orch-infra/src/sqlite/leases/mod.rs` (`task_epochs`, `claim_lease`) | Written; the savepoint protects a caller that catches a SQL error |
| Project counters | `counters (project_id, name, value)` in `crates/orch-infra/src/sqlite/schema.sql`; `position:<family>` rows | Written. No `run_no` or `attempt_no` counter exists |
| The file reference's document | `crates/orch-infra/src/storage/v2.rs` (`Document`, `#[serde(default)]` sections) | Written. No allocation section, no binding |
| The reservation helper | `crates/orch-engine/src/orchestrator/claim_v2/mod.rs` | Written, unwired ("No production dispatcher calls it"); calls `claim_lease`, then `create`, then updates the task |
| The shared lease suite | `crates/orch-engine/tests/storage_contract/leases_v2.rs` | 20 cases, registered as `memory_leases_v2`, `file_leases_v2` and `sqlite_leases_v2` |

**Tasks.** The contract, its implementation and its documentation sync ship in one pull request (the plan lands before or
in the same change as the code); the later rows are other tasks' work and are listed so that none is forgotten.

| Task | What | Requirements | Paths in scope | Depends on | Verify | PR |
|---|---|---|---|---|---|---|
| C1 | The contract: ADR 0020 decision 10, the spec's "Claimed Run allocation (issue 441)" and R144, this section, and the changelog fragment | R144 | `docs/decisions/0020-storage-consumer-contracts.md`, `docs/specs/2026-11-20-sqlite-storage.md`, `docs/plans/2026-11-20-sqlite-storage.md`, `docs/changelog/unreleased/claimed-run-allocation.added.md` | the lead's decision of 28 November 2026 | `cargo xtask changelog check`; `cargo test -p orch-infra --test import_index_reference`; every relative link resolves; `git diff --check` | the producer's PR (an overlay) |
| C2 | The method, `ClaimedRunOutcome`, the three adapters (file document section, SQLite counter rows, memory state), the guard on the references and the public matrix of R144 | R144 | As built: `crates/orch-core/src/store/leases.rs`, `crates/orch-core/src/store/fake.rs`, `crates/orch-infra/src/storage/v2.rs`, `crates/orch-infra/src/storage/v2/leases.rs`, `crates/orch-infra/src/sqlite/storage/ports.rs`, `crates/orch-infra/src/sqlite/entity_router/operational.rs`, `crates/orch-infra/src/sqlite/agent_team_run/mod.rs` and the standalone target `crates/orch-engine/tests/claimed_run_allocation/` (the planned `sqlite/leases/mod.rs`, `sqlite/leases/adapter.rs` and `storage_contract/leases_v2.rs` are unchanged) | C1 | `cargo test -p orch-engine --test claimed_run_allocation`; `cargo test -p orch-infra --lib claimed_run_`; `cargo test -p orch-core --features test-support --lib claimed_run_`; then the shared lease suite unchanged | the producer's PR |
| C3 | The as-built sync: the physical counter keys, the test names and counts, and the `docs/TRAITS-FROZEN.md` entry for the method and `ClaimedRunOutcome`. Done against the producer's repaired freeze (`d3d9bfae2`; the first sync was on `d02f332e5`) and, for the damage pins, its test-only review-pin commit `46d58de92`: "As built" below, the spec's "As built" and R144, ADR 0020 decision 10 and `docs/TRAITS-FROZEN.md` | R144 | this section, the spec's R144 and test tables, ADR 0020 decision 10, `docs/TRAITS-FROZEN.md` (outside C1's scope and C2's grant: the controller assigned it) | C2 at its freeze | the commands of C2 against the repaired freeze, the changelog check, the import-index test and the relative links | the producer's PR |
| C4 | `claim_v2` and the daemon's start call `allocate_claimed_run`; the integrated lifecycle proof on a real run | R35, R144 | T12's paths (`crates/orch-engine/src/orchestrator/`) | C2 landed | the T12 tests of the plan's T12 row, with the claimed-Run identity case | T12's PR |
| C5 | The importer seeds `run_no` and `attempt_no` from the largest imported values and keeps a larger valid counter | R144 | T21's paths | C2 landed | an importer test per case of the spec's bootstrap bullet (sparse attempts, an uncounted repeat, a larger retained counter) | T21's PR |
| C6 | `orch db verify` reports a missing, negative or behind counter (proposed, not part of the decision) | R144, R73 | T22's paths | C2 landed; the lead's confirmation | a verify test per damage kind | T22's PR |
| C7 | An export carries the counters, a task with no Run left included, and an import and a restore reproduce them | R144 | T23's paths | C2 landed | `db_export_import` and `db_backup_restore` with an emptied task | T23's PR |

**Design of C2, as far as the decision fixes it.** One savepoint, or an equivalent staged mutation, brackets the
claim, the two counter increments, the Run's creation and the binding; a refusal at any step restores the others. Each
counter is a signed 64-bit last-issued value with a key that is injective in its kind, project, task identity form and
task identity and cannot collide with `position:<family>` or another counter. The file document carries the counters and
one binding per allocated Run in a serde-defaulted section, validated on read; the memory fake keeps the same state.
The producer chose the physical key names, the `StoreError` that a damaged counter maps to on each adapter and the
proofs of the caught-failure scenarios (no public fault-injection hook was added); they are recorded in "As built"
below and in the spec. SQLite's native guard is not changed.

**Commands that select what exists, and the counts to expect** (Linux, a private checkout, the default Cargo target; a
selection that matches zero tests, or ignores one, fails the check). The counts are those of the producer's repaired freeze
(`d3d9bfae2`, tree `84934c1e`; the counts did not change when the SQLite damage class was repaired, or when the review pins of `46d58de92` were added to tests that already existed), confirmed on Linux by the as-built sync (the sections below record the runs); a result is a receipt of
the PR that carries the change, not a statement of this plan. The contract's first estimate (33, 12 and 4) is
superseded: the public matrix is a standalone target and has 47 tests.

| Command | Expect |
|---|---|
| `cargo test -p orch-engine --test claimed_run_allocation` | 47 passed, 0 failed (13 scenarios on each of `memory_leases_v2`, `file_leases_v2`, `sqlite_leases_v2` = 39, and 4 reopen tests on each of the file reference and SQLite = 8) |
| `cargo test -p orch-infra --lib claimed_run_` | 15 passed, 0 failed (14 new: 6 of the file reference, 8 of SQLite; and the existing `sqlite::r142_physical::a_claimed_and_an_unclaimed_run_obey_the_two_case_check_and_crud_never_allocates_or_reassigns`, which the selector matches because `unclaimed_run_` contains `claimed_run_`). |
| `cargo test -p orch-core --features test-support --lib claimed_run_` | 4 passed, 0 failed (the memory fake's per-adapter scenarios) |
| `cargo test -p orch-engine --test storage_conformance leases_v2 -- --test-threads=4` | the 60 existing cases (20 on each registration) still pass, unchanged by the slice |

**As built (C3).** Read from the producer's repaired code freeze `d3d9bfae2` (tree `84934c1e`, on `55cc79e06`: 10 code and test
files and the four documents of the contract), before the producer's final integration. It supersedes the first freeze
`d02f332e5` (tree `8946f3b3`), whose SQLite damage class the lead's decision required to change. The spec's "Claimed Run allocation (issue 441)" ("As built")
has the physical keys, the order of the steps, the `StoreError` that a damaged counter produces on each adapter and
every test, and `docs/TRAITS-FROZEN.md` has the signature; this section has the status.

| Piece | State at the repaired freeze |
|---|---|
| `LeaseWrite::allocate_claimed_run` and `ClaimedRunOutcome` | Written in `orch-core`; required, so the memory fake, the file reference and SQLite's `Unit` implement it |
| Memory fake, file reference | Written: private maps and the `allocations` section, the guard in `update`, the binding removed by `delete`, damage validated, the staged restore; the memory fake's hidden marks after the last delete are asserted `(2, 2)` and then `(3, 3)` |
| SQLite | Written: two `counters` rows for each task (`claimed_run:<kind>:<form>:<hex>`), the bind step in the native Run module, the operation savepoint, the guard unchanged. A missing, negative or behind counter is an ordinary backend failure (`CounterMissing`, `CounterNegative`, `CounterBehind`; a behind epoch is `LeaseCorrupt`) that retires nothing, and the epoch guard and the attempt watermark are each pinned by a private test with a value that no other check refuses in its place; a malformed claim tuple stays R140's fatal corruption |
| Public matrix | Written: `crates/orch-engine/tests/claimed_run_allocation/` (47); the existing `storage_contract` suites and registrations are unchanged |
| Per-adapter proof | Written: 4 (core), 6 (file reference) and 8 (SQLite) tests that read each adapter's own state; the principal's task, run, lineage and epoch are each refused (`StaleEpoch`) on all three; the SQLite damaged-state test also runs the six kinds and the two epoch controls through a real `SqliteStorage`. The public epoch controls answer the same text whichever check refuses (the `1` control is refused by the epoch guard, and with the guard removed by the `runs_epoch` index), so two private pins carry the proof: a behind epoch (`imported-4` at epoch 10, next grant 5: `LeaseCorrupt`) and a sparse attempt watermark (`imported-4` at attempt 7, counter 4: `CounterBehind` on `attempt_no`), each with the state read back unchanged. The memory fake's test has an eleventh kind (a binding at epoch 10 beside a next grant of 5), then a grant at epoch 5, position 5 once repaired |
| Bootstrap | No operation. The tests seed fixtures that stand for T21's importer; the refusal of an input whose history cannot be established is T21's (C5) |
| Per-step fault injection | None on the public ports. A caught duplicate and a caught clock overflow are public on all three; a late SQL failure is proved natively on SQLite and the staged exhaustion on the references |
| Daemon and engine | Not wired: `claim_v2` still calls `claim_lease` and an ordinary `create`; no production path calls the method |

**Checks of the as-built sync** (Linux, a private checkout, the default Cargo target, on the repaired freeze; the
documentation overlay changes no code, and the code is that of `d3d9bfae2`; the proof-wording correction below follows
on the review-pin head):

| Check | Result |
|---|---|
| `cargo test -p orch-core --features test-support --lib claimed_run_` | 4 passed, 0 failed |
| `cargo test -p orch-infra --lib claimed_run_` | 15 passed, 0 failed |
| `cargo test -p orch-engine --test claimed_run_allocation` | 47 passed, 0 failed |
| `cargo test -p orch-engine --test storage_conformance leases_v2 -- --test-threads=4` | 60 passed, 0 failed |
| `cargo xtask changelog check` | `changelog: checked 58 fragments`, exit 0 (the fragment of this slice is unchanged) |
| `cargo test -p orch-infra --test import_index_reference` | 22 passed, 0 failed |
| `cargo xtask crate-graph` | `layering matches ARCHITECTURE §3.1`, exit 0 |
| Relative links of the five paths | 36 checked, 0 bad (targets only; anchors are not checked) |

**Proof-wording correction on the review-pin head.** The independent code review of `d3d9bfae2` found no production
defect and three guards that no test pinned: the SQLite epoch guard, the SQLite attempt watermark and the memory fake's
epoch guard. The producer's commit `46d58de92` (tree `2e89016d`; production bytes equal to `d3d9bfae2`, two existing
tests extended, the memory fake's and SQLite's damaged-state tests, the latter with two pins; names and counts
unchanged) pins them. This overlay corrects the spec's proof wording to what the code
does: the public `next_epoch` 1 control reaches the epoch guard but cannot show that the guard exists (without it the
`runs_epoch` index refuses the same input with the same public answer), the two private pins and the memory fake's
eleventh kind carry that proof, and a task that is held beside damaged state answers `Held` on SQLite and `Backend` on the
references (the fourth row of the spec's "Differences from the text above"). It changes no runtime, contract or API text.
Checks of this correction (Linux, a private checkout on `46d58de92` with the two documents changed, the default Cargo
target):

| Check | Result |
|---|---|
| `cargo test -p orch-core --features test-support --lib claimed_run_damaged` | 1 passed, 0 failed (the memory fake, 11 kinds) |
| `cargo test -p orch-infra --lib claimed_run_damaged` | 2 passed, 0 failed (the file reference's test and SQLite's, with its two pins) |
| `cargo xtask changelog check` | `changelog: checked 58 fragments`, exit 0 |
| `cargo test -p orch-infra --test import_index_reference` | 22 passed, 0 failed |
| Relative links of the spec and the plan | 31 checked, 0 bad; `git diff --check` clean |

The 4, 15 and 47 selections, `fast` and the hosted checks were not rerun here. On `d3d9bfae2` the development `fast` run
failed only on `sqlite::storage::tests::logical_refusal_after_fresh_fatal_retires_the_snapshot` (issue 494), which passes
alone (the exact rerun: 1 passed, 0 failed); that is development evidence, and it does not qualify the pin head or the
integrated head. The combined `fast` run, the delta reviews and the hosted Linux `check` and `test` on the actual merge
are still open.

**Reds recorded by the producer and the public-proof task (reported, not rerun here; they stay on record).**
The first compile of the public target failed on the missing method and outcome before the scaffolding existed; a naive
scaffold failed 2 of 3 on a fixture error and was replaced; a duplicate Run beside an exhausted counter answered
`CounterExhausted` on the memory fake and `AlreadyExists` on the other two until the memory fake created the Run before it
advanced the counters (red 0/1, then 4/0). The development `fast` run on an earlier head (`096135317`) failed one test,
`sqlite::storage::tests::logical_refusal_after_fresh_fatal_retires_the_snapshot` (issue 494), which passes alone (1/0). The
public-proof task saw an earlier red of 43 passed and 4 failed on an async-close fixture of SQLite, and the existing
`storage_conformance` suite red at the default thread count on descriptor exhaustion (385 passed, 96 failed), green with
`--test-threads=4` (481 passed, 0 failed). The repair of the SQLite damage class began with a public regression that
failed first (0 passed, 1 failed: the allocation answered `storage_unavailable`, the text of a retired writer) and passed after the repair (1 passed), and
then the whole selections passed (4, 15 and 47). On the first freeze, the development `fast` gate passed
(`qualifying: no`, local iteration) and a candidate hosted run on a merge of that head with `main` `aa7cb89c1` passed
`check` and `test`; both are obsolete for qualification, which the repaired and integrated head restarts. All 47 public
tests failed against a broken implementation. Nine local mutants were each killed by a test, before the SQLite repair's
regression: the five of the first freeze (a missing memory identity guard, a reset run watermark, a missing memory
restore, dropped file persistence of the allocation section, and a missing SQLite savepoint rollback) and four more (the
memory fake discarding its hidden marks on deletion, and the removal of the allocation's principal check on each of the
three adapters).

**Open at this freeze.**

- *Accepted as built by the lead (damage-scope decision of 28 November 2026).* The damage check's scope and the precedence
  of a duplicate beside damage (the spec's "Differences from the text above"): the references judge the whole project and
  SQLite the allocating task, and a duplicate Run beside damaged state is `Backend` on the references and `AlreadyExists` on
  SQLite. T22 and T23 account for the file reference's wider refusal when they compare adapters. Nothing in these two is pending.
- *Not proved by the producer's change.* The refusal of an unestablishable bootstrap: the transition from unknown history
  is T21's (C5), and no public bootstrap API exists, so the tests seed synthetic fixtures. A public per-step failure case
  does not exist either: the public ports offer no fault injection, as the decision requires, and the three kinds of
  proof of the spec's "Rollback without a public fault hook" stand in its place.
- *Not part of the change.* C4 (T12 moves `claim_v2` to the operation), C5, C6 (proposed) and C7 are other tasks'. The
  final review, `fast` and the hosted Linux `check` and `test` on the actual merge belong to the integrated head, and the
  pull request stays a draft with issue 441 open and activation held until then.

**Held, with its release event.**

- *The first path that relies on a claimed Run's identity* (T12's start of a run on a claimed Run, `claim_v2` moved to the
  operation, or any consumer that reads the tuple) is enabled only after: an accepted producer commit that is part of the
  consumer's base; the public matrix above run on it on Linux for all three adapters; the independent code review (and a
  security review where the lead finds an authorization surface, since the operation applies the lease fencing and the
  principal checks) with dispositions; development `fast` and the hosted Linux `check` and `test` on the actual merge, with
  a `CLEAN` merge state; and the controller's acceptance of T12's integrated lifecycle proof on a real run.
- *Issue 441* stays open until that release event. The producer's change refers to it and does not close it, and no
  separate activation or closure belongs to this slice.
- *Not decided here:* which `StoreError` a damaged counter maps to on each adapter, and the physical key names (C2 reports
  them); and the `orch db verify` rule (C6, proposed).

### T8 consumer contracts (issue 109)

[ADR 0020](../decisions/0020-storage-consumer-contracts.md) records the decisions, and the spec's "T8 consumer-contract
amendment (issue 109)" states the contract. They add `Filter::PendingMessages { recipient, now }`,
`Sort::Attempt` (per task only) and whole `Retry.error` text through the blob store (as ordered chunks above one 64 MiB
object), and
`docs/TRAITS-FROZEN.md` records the landed v2 signatures beside them. `main` at `07b5f967` has none of the three. The
change that carries this section implements them on the memory fake and the file reference and registers the shared
tests on both; the SQLite representation and every runtime caller stay with the owners in the table at the end of
this section. A test result is a receipt of that change's PR, not a statement of this plan.

**Verification names for R7, R117 and the caller part of R132.** Use the same procedure as the crosswalk above: list
the bare filter, require every registration, run it, and require that many passing tests with none failed or
ignored. Each of the four entity registrations is `memory_v2`, `queued_memory_v2`, `file_v2` and `sqlite_v2` (the first three when this section was written; #385 added `sqlite_v2`).

| Requirement | Bare filters (actual test names) | Expected registrations per filter |
|---|---|---|
| R7 | `unit_of_work_keeps_nothing_after_an_error`, `a_failed_unit_of_work_keeps_no_setting_or_template_row_or_position` | 4 entity references |
| R7, writer process crash | `cargo test -p orch-infra --test sqlite_crash -- kill_before_commit_keeps_nothing` (also `kill_at_body_return_commit_boundary_keeps_nothing` and `kill_after_commit_receipt_keeps_all_changes`) | one test each; this is the production writer's process-crash boundary, not the SQLite adapter's port-level run, which T10 registers |
| R117 | `two_task_ids_that_differ_only_in_case_are_refused`, `task_ascii_aliases_are_refused_without_rewriting_ids`, `task_lookups_stay_exact_to_the_byte`, `only_task_ids_fold_and_only_the_ascii_letters` | 4 entity references |
| R117, schema | `cargo test -p orch-infra --test sqlite_schema -- task_ids_are_unique_under_ascii_case_only_within_a_project` | one test |
| R132, caller fields | `caller_selects_the_project_and_keeps_the_principal` (a task principal's lineage and epoch come back unchanged from both entry points) | 4 entity references |
| Consumer contracts (ADR 0020 decisions 1 and 2) | `pending_messages_filter_status_recipient_and_lexical_expiry`, `pending_messages_page_matches_before_count_cursor_and_bound`, `run_attempt_order_is_numeric_task_scoped_and_keeps_default`, `run_attempt_pages_keep_snapshot_and_bind_every_query_field`, `run_attempt_sort_refuses_every_unscoped_or_other_family_filter` | 4 entity references each, 20 in all |
| Whole retry text, conformance (decisions 3 and 4) | `retry_whole_text_round_trips_at_the_utf8_boundary_without_a_run`, `retry_whole_text_replacement_rolls_back_and_snapshots_keep_original`, `retry_chunked_text_survives_restore_without_a_run` | 4 retry registrations each: `memory_retries_v2`, `blob_memory_retries_v2`, `file_retries_v2`, `sqlite_retries_v2` (the SQLite one since #385; 3 when the row was written) |

The importer-side R117 rule has an existing unit test in `orch-infra`'s library:
`import::preflight::tests::two_task_ids_that_differ_only_in_case_are_refused_before_any_write`. The command-level import, export and restore tests that R117 names, and the lineage tests
of R132 (`leases`, `restore_fencing`), do not exist yet and stay with T21, T12, T13 and T23.

The R7, R117 and R132 rows above are the 12 selections the integration task lists (`--list`) and then runs, each
required to select its expected count with none failed or ignored: the seven conformance filters (3 registrations
each when they ran; #385 later added a SQLite registration to every shared suite), the three `sqlite_crash` selections, the `sqlite_schema` selection and the importer's unit test (one test
each). The integration task ran them once on Linux, before the head was frozen, and each selected its expected count
and exited 0; the receipt is private to the task, the PR's manifest names the head it belongs to, and a reviewer or
the gate repeats them there. The spellings were also checked against the test sources and against a listing of the
conformance suite on `07b5f967`. A selection that matches zero tests, or ignores one, fails verification.

The last row of the table above is three scenarios of the retry suite. The suite has 21 scenarios on each of its registrations: 63 tests on the three that existed when this was written, and 84 with `sqlite_retries_v2`, which #385 added; the three new ones, `retry_chunked_text_survives_restore_without_a_run`,
`retry_whole_text_round_trips_at_the_utf8_boundary_without_a_run` and
`retry_whole_text_replacement_rolls_back_and_snapshots_keep_original`, are the first three it registers in
`storage_contract/retries_v2.rs`, and `blob_memory_retries_v2` is a registration that did not exist on `main`. The
#130 crosswalk table above does not list the retry suite, so its inventory is unchanged.

**Retry text above one blob object (ADR 0020 decision 4).** The reference implementation meets this mapping and is
accepted only with these focused Linux checks on both references. Each check is one named test; the integration task
records its commit, count and platform, and an empty or ignored selection fails it. The tests are in two places:
the retry suite of `storage_conformance` (`-p orch-engine --test storage_conformance -- <filter>`, 4 registrations
each since #385, 3 when this was written), the `orch-infra` library (`-p orch-infra --lib -- storage::v2::tests::<name> --exact`, which must execute
one test) and one private unit test of `orch-core`
(`-p orch-core --features test-support --lib -- store::retries::fake::tests::reordered_retry_chunks_fail_every_memory_retry_read --exact`,
which must execute one test; the module exists only with the `test-support` feature). "Both" in the last column
means the file reference and the disk-backed fake. The memory fake is *logical* by default (whole strings) and
*disk-backed* with `FakeStorage::with_retry_blob_store`; a check about publication or damage is carried only by the
disk-backed form and the file reference.

| Check | What it shows | Test | References |
|---|---|---|---|
| 65,536 and 65,537 bytes | Inline, then one blob object named by the row's hash | `retry_whole_text_round_trips_at_the_utf8_boundary_without_a_run` (conformance); `retry_text_boundary_is_backed_before_the_hash_row_and_reopens_whole` (backing) | the 4 retry registrations; file only |
| 67,108,864 and 67,108,865 bytes | One object at the limit; chunks and a whole-value hash one byte above it | `retry_object_limit_is_not_a_diagnostic_cap_and_chunk_order_is_verified` | both |
| A character split across a chunk boundary | The joined bytes decode only after the whole-value hash matches | same test (the 67,108,865-byte text ends in a two-byte character cut by the boundary) | both |
| A retry with no run | The whole text is the retry's own, never the run's | `retry_whole_text_round_trips_at_the_utf8_boundary_without_a_run` | the 4 retry registrations |
| A text above one blob object, then a restore | A fixture lineage switch (`restore_to_lineage`: leases end, counters stay) leaves the 67,108,865-byte text whole on `read_retry`, `read_due_retries` and a complete walk; it is not a backup copy | `retry_chunked_text_survives_restore_without_a_run` | the 4 retry registrations (the logical fake keeps a whole string) |
| Failure on a later chunk after an earlier chunk was published | The previous row reads back whole, also after the caller catches the error and commits other work | `retry_later_chunk_failure_keeps_prior_row_and_earlier_published_bytes` | both |
| A publication refused or damaged at read-back | The previous row stays whole when the caller catches the error and commits | `retry_publication_refusal_preserves_prior_rows_even_when_caught_on_both_references` | both |
| A missing and a corrupt blob after commit | An error on `read_retry`, `read_due_retries`, `read_retries`, `get_retry`, `due_retries` and `list_retries`; the document is unchanged | `retry_missing_and_corrupt_blobs_fail_all_read_paths_on_both_references` | both |
| A missing and a corrupt chunk of a text above one object | The tail chunk damaged, then removed: an error on the same six reads each time, with the file restored between | `retry_object_limit_is_not_a_diagnostic_cap_and_chunk_order_is_verified` | both |
| A reordered chunk mapping | An error ("reconstructed retry does not hash") on the same six reads when two chunk entries of the file reference's document are swapped; for the disk-backed fake the private mapping is swapped and `get`, `due` and `page` of its private retry state, which every port read calls, each fail | the object-limit test (file reference only); `store::retries::fake::tests::reordered_retry_chunks_fail_every_memory_retry_read` (disk-backed fake's private state, with a reversible text-name double for its blob store: it proves the whole-value hash guard, not hashing or damage) | as stated |
| Identical chunks at two positions | The mapping keeps both positions (the file reference's has three entries) | `retry_repeated_chunks_reconstruct_every_occurrence_on_both_references` | both |
| Replacement, long and short | A rolled-back replacement and a held snapshot keep the original; then long to short and short to long each read back | `retry_whole_text_replacement_rolls_back_and_snapshots_keep_original` | the 4 retry registrations |
| Rollback of a unit that published | The earlier row stays, the rolled-back task reads as none, and the published 65,537-byte object is still on disk at its hash path with no row naming it (the sweep is not exercised) | `retry_rollback_keeps_published_bytes_without_a_reference_on_both_backed_references` | both |
| An existing single-object row | A hand-made `{"sha256": H}` row (65,538 bytes of two-byte characters; no earlier release wrote one) reads whole on `read_retry`, `read_due_retries` and `read_retries` after a reopen, the reads leave the document's bytes unchanged, an extra field in the request-key collection wrapper does not prevent the reopen, and a stored request key still replays | `retry_existing_single_object_encoding_and_wrapper_extensions_remain_readable` | file only |
| Selection before resolution | A healthy row plus a damaged row (blob removed) with a later deadline or past the limit: due reads at a fixed `now` and at limit 1 and the first page succeed on the snapshot and the unit of work; the damaged row's point read and the page that reaches it fail; on a current-thread runtime a blob-store guard fails a snapshot read that reads a blob on the executor thread (the three async reads run on the blocking boundary) | `retry_selection_does_not_resolve_excluded_damaged_rows_on_both_references` | both |
| An unknown field in a stored text | A hand-edited single or chunked mapping with an extra field fails the document's load as a parse error and its bytes are unchanged | `retry_stored_text_unknown_fields_are_refused_for_single_and_chunked_objects` | file only |
| Physical backing | The objects exist, and the file reference's document holds `{"sha256": H}` or `{"sha256": H, "chunks": [...]}`; the disk-backed fake's objects are read from the blob store, its mapping is private | the boundary, object-limit, later-chunk and repeated-chunk tests above | as stated |

Selections and expected counts. Each conformance filter above must select 3 tests and each `-- <name> --exact`
selection of `orch-infra` or `orch-core` exactly 1, with none failed or ignored. When the whole suites are run at the
head that completes this change, the expected totals are 332 tests for `storage_conformance` (the retry suite is 63 of
them) and 55 for `cargo test -p orch-infra --lib -- storage::v2::tests`; a later test changes these numbers. These are
the numbers to expect, not results: a result is a receipt of the PR, which names its head, and the runs of a head
that was not the final one prove nothing about it.

Not proved by any test of this change: the SQLite representation (T10); the blob store's sweep (the rollback test
shows that published bytes survive, not that the sweep later removes them, and its object is a single object, not a
chunk); a missing or corrupt chunk on the logical fake, which has none; a crash between publication and commit; a
restore that copies files, because the restore of the chunked scenario is the fixture's lineage switch (T23); and a 1.0
import (T21). The single-object row is a documented-form fixture and not a row an earlier release wrote. The executor guard covers the
three async snapshot reads only; it says nothing of a daemon path. Mutation checks to run on the final head, whose results
are the PR's receipts: resolving every row before the filter and the limit in either reference fails the selection test;
removing the unknown-field refusal of the stored mapping fails the unknown-field test; calling a blocking retry read
directly in an async method fails the guard.

This is reference-port proof only. It gives no measurement above 64 MiB beyond these boundaries and accepts none of
T10, T12, T21 or T23. T10 repeats the physical checks on SQLite. T21 rebuilds an imported 1.0 error into the same
representation. T23 carries every reachable chunk, in order, with the whole-value hash, through backup, restore,
export and import. The memory fake comes in two forms because `orch-core` cannot depend on `orch-infra`: the default
`FakeStorage` is logical (whole strings, no blob, no claim about backing or publication), and
`FakeStorage::with_retry_blob_store` takes the real blob port (the disk adapter in the conformance fixture) so that
publication, a missing blob and a corrupt blob can be exercised. The logical fake proves the port's logical rules;
only the disk-backed fake and the file reference prove publication and damage.

**What each consumer keeps.** The reference tests prove the port, not the runtime, and no row below is accepted by
them.

| Owner | Obligation | Source |
|---|---|---|
| T10 | SQLite representation: the retry blob and chunk mapping (publish first, whole text, whole-value hash and ordered chunks above 64 MiB, kept as rows of `retry_blob_refs` (issue 546), unchanged row on a missing or corrupt blob or chunk), SQLite parity for the physical checks above, the pending-message statement (`status`, exact recipient, `expires_at IS NULL OR expires_at >= ?now`, text comparison, filter before count and cursor), an index for `Sort::Attempt` (attempt descending, id ascending; it also serves the default of a run list whose filter names a task, which is the same key; the existing task page helper under `crates/orch-infra/src/sqlite/` handles tasks only and answers `Sort::Attempt` with `InvalidPage`), adapter registration of the retry, message and run scenarios (the five consumer scenarios and the three retry scenarios), the full-scope tie order of `delete_expired_request_keys` for rows that share an expiry (equal-expiry rows are not ordered by any reference test; tracked in issue 127), and an independent due-read test: after the enlarged complete-read restore, compare the first 1,000 expected rows of a due read at `i64::MAX` through its own SQL statement (the reference queries share a loader, so the walk does not prove it). Update the crosswalk's expected registrations when SQLite joins | ADR 0020; issue 109 (N-a); issue 127 (PR 171 N1); crosswalk |
| T17, T18 | Derive a principal's kind from its persisted identity: the request-key scope has no kind field, so an owner and a worker session of one identity and project share a scope and a task principal differs from them only by its run and epoch | The spec's request-keys amendment (issue 109, PR 171 N4) |
| T12 | `put_retry` after `get_retry` (1.0 enqueue was first-wins) in one unit of work (the shared scenario only models two enqueue calls with that guard); a finish that writes the retry row, the task status and the lease release together; lease-bound finish and restart fencing (R36, R132, run through issue 110); a finish of a long error whole; retain bounded diagnostic reads and replace the native pre-claim walk under decision 13 | ADR 0020 decisions 3, 9 and 13; R35, R36 |
| T13 | Generations and recovery (R41) and the Linux sleep and wake fencing check (R42, issue 110, pending) | R41, R42 |
| T14 | Per-task wait from one deadline-only snapshot; dispatch in candidate order and preserve agent rotation | [Paged retry dispatch qualification](#paged-retry-dispatch-qualification) |
| T21 | A 1.0 retry deadline that does not parse becomes due, and the dry run counts it; the whole 1.0 error is imported (R97), rebuilt into the same chunk representation (the header and the `retry_blob_refs` rows of issue 546) when it exceeds one blob object | R65, R69, R97 |
| T23 | Durable restore with a new lineage and synthetic proof of AP14 workspace adoption; a whole retry export and import round trip including blob-backed text and every reachable chunk, its order and the whole-value hash, through backup, restore, export and import | R117, R132, R138 |
| T27 | The second-host peer check on Linux (R89) and the recorded named checks of the crosswalk, rejecting an empty or ignored selection | R89 |

Follow-ups kept with their owners from the review of #191 (none is a contract waiver): N-a above (T10), N-b the
move of the retry entry into `CHANGELOG.md`'s existing "Storage groundwork" section with the statement that no daemon
consumer is activated (not done in this change: a pull request no longer edits `CHANGELOG.md`, so it stays
open for the release PR's hand edit of the legacy `[Unreleased]` text; this change adds no fragment, because the inactive port contracts
change nothing a user can notice), N-c `docs/ARCHITECTURE.md`'s store module inventory names `blob` (done in this change).

Request-key follow-ups of PR 171 (issue 109 comment of 2026-11-23), dispositions in the spec's request-keys amendment:
N1, the tie order of rows with equal expiry on SQLite, stays with T10 and issue 127. N2 is met in the reference: the
persisted epoch ceiling is the `i64::MAX` that `RequestScope::of` applies, and the collection wrapper ignores an unknown
field while a row denies one. N3 is a writer's note, not a change: the persisted check needs the one-hour TTL, so a
change of `KEY_TTL_MS` migrates or reconciles earlier rows in the same change. N4 is met by a corrected test comment
and the T17 and T18 obligation above. N5 is met: a negative time is refused on the lookup path as on the store path.

### Paged retry dispatch qualification

**Contract only.** The [spec](../specs/2026-11-20-sqlite-storage.md#paged-retry-dispatch-and-deletion-reporting)
defines the required behavior and [ADR 0020](../decisions/0020-storage-consumer-contracts.md#decision) decision 13
records the choice. Admit the frozen declarations and the table-neutral migration separately before granting
adapter or both-store conformance credit. Keep each step compilable. The frozen declaration is
`RetryWrite::retry_point`, after `get_retry` and before `due_retries`, with the existing signatures and order
preserved. The only other declarations in this scope are the approved attention kind, bounded facts and
acknowledgment reason. Keep schema 12 private and out of production `SHIPPED_STEPS` pending separate
admission. An inactive replay supplies evidence for these steps. Qualify T12 start before the T14 consumer.
The T14 deadline page is the storage's own read behind the engine's seam and needs no frozen declaration.

- **Schema and portability.** On synthetic inputs verify migration 012 advances `user_version` and its
  ledger entry with unchanged tables, indexes and existing attention rows and no backfill. Verify a schema-11
  binary refuses a version-12 database on open before any new-kind write. Check the ordinary checked
  pre-migration backup for a populated database and schema-12 backup and restore with the recorded schema
  version and retained facts. Check that an admitted fresh 1.0 import creates version 12 with ledger
  entries 1–12 and no historical facts. Check E83 refusal before writes or pointer publication for a
  different-schema destination, including dry run and resume. Compatible export and import keep the facts
  and break attribution continuity. Maintenance takes migration 013.

- **Reads and progress.** On file and SQLite prove healthy projected ordering and parity, cursor boundaries after
  replacement and deletion, exact page ends, snapshot isolation and project scope. Test selected corrupt metadata,
  a failing late page, a bad lookahead when selected and file load failure between snapshot and writer. Require no
  new decision or sample on failure. Place an unreadable future diagnostic after page one and prove an unrelated
  healthy task actually starts in candidate order with rotation and zero retry object reads. Measure snapshot
  release and pool progress. Prove bounded decoder allocation and query cost, using the actual diagnostic readers
  as controls at the decoded byte boundary, for typed input defects and for external storage. With the real file
  and SQLite adapters, require the exact proved-readable class and zero facts on deletion for equivalent eligible
  inline inputs, including ordinary inline text and a value at the decoded limit within the encoded bound.
  Exercise budget exhaustion and otherwise unproved inputs as classification controls. Account separately for file document load and writeback.
- **Atomicity and delivery.** Both stores must prove every admitted claim route, exhaustion root and cascade,
  live and recovered finish, and their no-delete controls. Include deadline equality, future refusal, overrides,
  exhaustion precedence and stale closure. For exhaustion settlement, compare the exact staged task after-row
  in the same snapshot before checking retry absence, and only read behind matching own writes whose unit also
  deleted the retry. On rollback prove the surviving damaged diagnostic is never opened. Prove both stores
  keep the workspace directory, Git worktree registration and branch of the root and its failed dependents,
  with no removal intent (E464). Check grouping by root and consumed revision within one continuous generation,
  with affected members in traversal order and position and count excluded from the subject.
  Check operation state, actual starts, fact count and group membership through rollback, capacity failure,
  cancellation, commit loss and replay. Kill before commit and after commit before delivery, restart and read
  late on a fresh authorized connection under default settings. Prove lifecycle, retention, paging, denial,
  failed reads and old-reader refusal. Run recovery and expiry with T13 and T15 and the public read and
  authorization cases with T17–T19.
- **Attribution.** On both stores, lose a committed reply and obtain a daemon-marked replay with a usable
  Run result while the caller has only one possible executing attempt. Require exact attempt settlement and
  zero new facts. Separately require fact-to-transition evidence for deletion attribution. Exercise a truncated
  marked replay and require no Run or deletion association from that reply. Then let the daemon expire the key,
  make the task eligible again, and lose the reply to a new execution under the same key. Replay the later Run
  with a genuine daemon mark. Require logical-request settlement only for the replay, leaving both attempts
  unresolved even with fact-to-transition evidence for the later Run. Verify replay just before expiry and new
  execution at and after expiry by the daemon's clock. Include a resend that executes after the original rolls
  back. Show an unmarked resend that rolls back while another entrant commits the same tuple before the barrier
  succeeds. Check custody through comparison and independently test own settlement and exact linkage. Prove
  that the observer credits neither unresolved attempt from the barrier result alone. Exercise the unique-open
  selector with a resolved earlier equal-subject fact and a distinct open event. Also test open equal-subject
  rollback, distinct open subjects and no affected deletion. Fail actual spurious joins. Allow an unresolved
  association when both candidates are open. Require both Run allocation and exhaustion root revision non-reuse evidence on both
  stores before applying an identity join within a continuous generation.

First use requires the kill and late-read proofs on both stores, verified qualification and closure of
[#876](https://github.com/yuxhuang/r-orch/issues/876) for claims, and separate exhaustion and finish evidence.
Reconcile #876's acceptance with the atomic attention fact before its implementation is admitted. Existing
activation gates and peer compatibility also apply. A docs rollback reverts this contract. A later implementation
rollback must consider the migration and retained facts, and cannot recover diagnostics already deleted.

### R83 waiting sample

**Inactive.** `attention::waiting::WaitingInput` gives `Evaluator::dispatch_off` its sample under the spec's "R83
waiting time". One instance serves one project for one daemon generation. It keeps each waiting task's first
sighting on a monotonic clock in memory, so it adds no stored field, schema or port method.

A matching agent is one the scheduler's `agent_eligible` accepts once a running agent counts as idle. A disabled
or errored agent, an offline one and an offline peer do not match. A leased, approval-held, paused, blocked,
not yet due, attempt-exhausted or other-controller task is not ready. Scope overlap, like agents and slots, is
not looked at.

**Reads.** One snapshot gives every fact that is kept. The agents are read once from it, in pages of 1,000, and
indexed by id, by name and by capability.
Open tasks follow by status in pages of 100, in id order, which the primary key serves in both stores' page
contract without sorting a group of equal timestamps. A task needs, in this order, an agent that could take it,
a goal that is not paused, the scheduler's approval, controller and attempt rules, no unfinished dependency and no
lease (a point read). Only a retrying task that passes all of these reads its retry row. No run, run limit, lease
roster or peer reservation is read.

**Agent lookup.** No agent is ranked. The index offers one agent: for an assigned task the first agent in scheduling
order whose id or name is the assignee, and otherwise any agent that `agent_eligible` accepts. `LegacyScheduler`
then decides over that agent alone, so the eligibility rules stay the scheduler's. A dependency is read once and
judged by `is_blocked`'s rule, one at a time.

**Bounds.** The sample counts its agents, capability candidates, tasks, dependencies and timers. After every 64 of
them, and after every page, it gives the runtime a turn and stops if five seconds have passed. It builds the next
timers beside the current ones and checks the time once more immediately before it replaces them, so a failed or
late sample changes no timer.

**Unreadable retries.** An error of the one retry read fails the sample like the error of any other read, as the
spec's "R83 unreadable retries" says. Nothing is read again, no error is told from another and no error text is
parsed. So a fatal observation that the read reports cannot be passed over by a later snapshot. The evaluator, the
`dispatch_off_step` rule and the port are unchanged. Reading a retry's deadline alone, so that one damaged row
holds back only its own task, is left to issue 1414.

**Limits that remain.** A store call under way cannot be stopped, and a SQLite read goes on after the sample has
given up on it. The SQLite adapter reads every agent for each page of agents, and a task page passes over the
project's other tasks to fill itself. The file reference reads its whole document for a snapshot and sorts it for
each page. Work on one task's own labels is not divided. A retrying task that is otherwise ready still reads its
whole retry row, diagnostic included. While a damaged one still has to be read, every sample fails: the warning
opens for no task, and an open one stays until dispatch turns on (issue 1414).

Before wiring: hand the instance and its evaluator the same project, store and generation; prove a setting or
store change during a sample; and drop the instance with its evaluator. The monotonic clock does not count time
a Linux host is suspended, so a suspend delays a new warning. No check here is first-use evidence.

### Ordinary R39 finish and recovery

The [spec's ordinary permanent failure](../specs/2026-11-20-sqlite-storage.md#ordinary-permanent-failure)
and [finish spool](../specs/2026-11-20-sqlite-storage.md#a-spooled-finish-and-its-errors) govern this T13
work, including the bounds on R41 and R129. [ADR 0017](../decisions/0017-sqlite-storage.md#decision) decisions 10 and 23 describe the underlying atomic
transaction and spool design. The spec gives the precise sync boundary and the protected refusal exception.
Private live witnesses inform this work. Qualification on admitted bytes and the separate
restart and reporting evidence remain due.

1. **Before implementation.** Reconcile the spec and plan, then admit the exact code and test inputs separately.
   Inventory every claim producer and both finish admission gates. Recheck the dependency-enforcing local
   and outbound lifecycle writers and their successors, including the separate prelaunch exhaustion path.
   For each additional producer, prove dependency admission in its writer or prove exclusion. Public claim,
   explicit rerun and standalone due retry confer no dependency invariant. Keep the traversal bound to the
   committing writer snapshot and retain the leased task's exit proof. First use and activation retain their
   existing admission and review gates.
2. **Finish and traversal.** In the existing `finish_attempt_guarded` daemon-owned `Entities` unit, after
   event gaps and before final Run evidence, add the dependent-only writes after `Finished` on a writer-read
   `InProgress` to `Failed` transition with `RetryDisposition::None`. Preserve the root's single revision
   advance and E464 workspace retention. On both stores, check stop-only cancellation with a leased run
   and preservation of the directory, Git worktree registration and branch. Prove no removal intent and
   the same retention for permanent failure, including the root and each failed dependent. Keep #834 and
   the separate #979 hold. Keep the borrowed traversal and source guard. Append the ordinary
   helper with `pub(super)` visibility. On file and SQLite, with the memory control, cover final failure and
   timeout, eligible statuses, a leased-only graph, an unleased grandchild reachable solely through a leased
   nonterminal child, terminal barriers, duplicate edges and cycles, and a dense cascade over 1,000 rows.
   Verify row order and absence of removal intents, same-unit lease reads, whole-unit rollback on late read
   and write faults, and unchanged leased rows and workspace. Prove the leased task's own success, final failure and blocked retry
   exits. Use retry, cancellation, stale, release-only and already-applied replay controls. Mutations that
   stop at a leased row, refuse because it has a lease, or mutate that row must fail the witnesses.
3. **Refusal, restart and progress.** Separate protected spool handling and R41 recovery from the writer
   work at the typed outcome boundary. Preserve typed dependent write origin after proven rollback.
   Qualify the joined path with C15 and C16 on the admitted bytes. Revalidate the dependent refusal
   witnesses after E464 removes the old workspace intent path. Root validation keeps its own closure rules.
   Hold both claim gates for a protected refusal while the running owner continues to later files. Startup owns continuation
   through bounded batches even when claims cannot proceed. Test changing inventory and a healthy tail after
   a parked first batch. Track unexamined entries, cascade refusals, unspooled losses and outstanding startup
   judgements. Verify live custody separately from physical R41 retention, recorded owner disposition and
   reporting. E461 accepts a repeatable startup recovery check of 100 unapplied finishes in under 15 s.
   The measured error shapes up to 140,000 bytes satisfy the ruling and establish no error-size cap.
   One startup log line with the parked-finish count suffices. Preserve R129 live reporting and stop inventory.
   Protect the exact project/run/lineage/epoch through R41 and leave independent runs to
   the existing generation, process and lease checks. Exercise crashes before classification, between it and
   R41, and after settlement before acknowledgement. Prove repair and whole application from an eligible,
   classified record, plus acknowledgement of proven settlement without recascading. Show that a recorded
   owner disposition or durable settlement alone cannot reopen claims before traversal and reconciliation
   complete and independent holds clear. Independently prove the pre-sync loss boundary, with live publication
   retries and unspooled reporting. Keep handoff, inventory and failed-writer controls.
4. **Results and notices.** Read checked spool observations at replay and preserve caller-owned run results.
   Assert the exact `dependency failed permanently` reason in dependent notice staging, including fresh replay,
   and `retry budget exhausted` for the separate exhaustion path. Assert the ordered notice pair for each
   changed dependent and zero cascade notices for root or skipped rows. Prove publication once by the live
   owner after proven commit, including when acknowledgement fails, before disposal or early return. Count no
   publication during rollback, uncertainty or already-applied replay. Check cross-run isolation, subscriber
   lag past the 4,096-event buffer and unowned removal inventory (#834) with claims closed until reconciliation.
   Require observed rollback, retry, commit and replay controls, including the joint finish and recovery cases.
   A restart carries no delivery guarantee.
5. **Separate first-use and activation evidence.** Ordinary finish proof is partial R39 credit when qualified.
   Before T24, require an authorized durable disposition or evidence of refusal for imported blocked retries,
   including an exhausted retry behind a cancelled parent. Preserve and report those rows while the owner
   decides reconciliation. The ordinary work does not change the importer, scheduler or peer wiring.

**F-peer.** Separate admission is required before or with the first production SQLite terminal settlement
wiring or removal of any inactivity marker, including a replacement entry point. Recheck all three known
markers and all callers on the exact change. Require the four witnesses below on the admitted integration
before T24, with a named Linux second-host T27 case for full R39 credit.

- Fail the unleased grandchild once through the leased nonterminal child. Preserve the child's task, run,
  lease, retry, workspace and notices. Control for a terminal barrier.
- Give one retained phase responsibility for publishing staged notices once after proven commit and before
  acknowledgement or eviction. Exercise receiver loss, failed acknowledgement, repeated shutdown reads and
  `AlreadyClosed` replay. Readers and replay publish none. Account for `ReservationClose` callback limits.
- Retain attempt evidence and staging while commit is unknown. Prove that a commit established after ambiguity
  publishes once in process with no repeat cascade. Known rollback and proven ambiguous rollback each require
  fresh terminal authority before retry. A generic write error cannot prove noncommit. Obtain separate owner
  disposition before relying on retained same-process publication or expanding retained-outcome scope.
- Preserve typed refusal, transient failure and unknown outcome, and retain unresolved custody without
  acknowledgement or downgrade. Obtain owner disposition for retained reconnect ownership, name its owner,
  and prove fresh observation after an interrupted stream, repair and reconnection. The retention policy is
  independent of ordinary spool semantics.

### Bounded retry text read (T12 first-use decision)

[ADR 0020](../decisions/0020-storage-consumer-contracts.md) decision 9 records the decision, the spec's "Bounded read of a
retry's text" (under "Whole retry text") states the contract, and `docs/TRAITS-FROZEN.md` ("Added for the bounded retry
read") records its signatures. The whole-value reads allocate a retry's whole text, so the first production consumer, a
diagnostic read, calls a second port trait, `RetryTextRead::read_retry_text`, that streams the same rows to a bounded
sink. This slice changed no storage format or whole-value signature. The inactive native start path now uses the
stream for a pre-claim walk. Decision 13 replaces that walk and retains the independent diagnostic reader. A test result is a receipt of the PR that carries the change, not a statement of this plan.

**What exists.** Read at the code commit `bdf99d96c` (tree `9c41bb6f`). It is the integration commit `80a986cd3` on the
merge `3d54ae800` of the #441 producer (`deb18c4cb`, tree `361ed8e8`) into the bounded-stream core `c60515b69`, which sits on
the SQLite leaf `aca0ae9a6` and on the landed `7800f65a7`. Three commits follow it: `b85df7a1a` (the #441 documentation),
`761aa2da2` (one test, the whole-value hash and the text check, below) and `bdf99d96c` (the disk-fault observation on SQLite,
below, with a test and a repair of a cancellation fixture). The earlier integration head `b85df7a1a` (tree `81efeb15`) is
the head of the nine-case run kept below as history; production source changed after it only in `bdf99d96c`, and no public
signature changed. Every piece below is written. Where the table says "unit", the test lives in the file's own
`#[cfg(test)]` module.

| Piece | Where | Test that carries it |
|---|---|---|
| The trait, the sink, the error enum, the page result, the shared admission counter with its `Default` (64 MiB), permits, the fallible charged buffer, and the helpers `copy_text`, `check_cancel`, `select_retry_keys`, `RetryStreamUtf8`, `verify_retry_objects` | `crates/orch-core/src/store/retries/stream.rs` | Unit, `store::retries::stream::tests` (4): `shared_admission_checks_overflow_and_releases_on_worker_exit`, `fallible_buffer_failure_returns_resource_and_releases_admission`, `a_buffer_holds_its_charge_until_drop`, `request_drop_cancels_only_its_child_and_keeps_worker_admission`. The primitives; the adapter behaviour is in the public matrix |
| `ReadSnapshot: RetryTextRead + ...`; the three provided `BlobStore` methods and `BlobStreamHasher` (unsupported means `Store(Backend)`, and the stream never falls back to `get`) | `crates/orch-core/src/store.rs`, `.../store/blob.rs` | The public matrix compiles every adapter against the supertrait. The provided bodies that refuse an unsupported store are one-line defaults that no test calls: that refusal is read from the code, not run |
| A confined, windowed, hash-verifying reader of one object, its descriptor-length lookup and its stack hasher | `crates/orch-infra/src/blob/store.rs` | Unit, `blob::store::retry_stream_tests::confined_stream_verifies_without_whole_get_and_honors_cancellation` |
| SQLite: page preflight (selected rows only, checked page sum, registered chunk sizes, the lookahead row never decoded), the charge of eight times the encoded document plus task plus 4,096 bytes before a fallible decode, the verifier, and `RetryTextRead` on its snapshot (one counter for the instance, child token with a drop guard, the worker holds the snapshot and the charge) | `crates/orch-infra/src/sqlite/retry_message/{retries,text}.rs`, `.../sqlite/storage/{mod,ports}.rs` | Units: `sqlite::retry_message::text::streaming_tests` (7), `sqlite::retry_message::retries::streaming_tests` (1), the JSON oracle `...text::fallible_document_tests` (1); `sqlite::storage::ports::retry_stream_io_tests` (1, the disk-fault observation below); public matrix |
| The disk-fault observation: `DiskBlobStore` records the kind of a native I/O error at its open, length lookup and window reads in a crate-private variant of its bounded read (a `NotFound` is not recorded, it stays `Corrupt`); the SQLite adapter wraps the disk store for one row's objects, forwards a recorded kind as an outer I/O error, and leaves a sink's error alone | `crates/orch-infra/src/blob/store.rs` (`read_windowed_observed`, a `cfg(test)` one-shot fault `fail_next_stream_read`), `.../sqlite/retry_message/retries.rs` (`ObservedRetryDisk`, `bounded_retry_page`) | Unit, `sqlite::storage::ports::retry_stream_io_tests::object_io_retires_the_snapshot_but_sink_io_is_only_its_own_error` (below) |
| The file reference: confined descriptor-length preflight of every selected object with no payload read, repeated occurrences counted, reopen and recheck at stream time, `RetryTextRead` on its session | `crates/orch-infra/src/storage/v2/{retries,text}.rs`, `.../storage/v2.rs` | Unit, `storage::v2::retries::stream_preflight_tests::file_page_preflight_reads_no_payload_and_stream_rechecks_metadata_and_same_length_substitution` (defect 0: a last reference that fails preflight, zero payload reads and zero `begin`; defects 1 and 2: an object replaced after the preflight by one of the same length and by a shorter one, failing in the stream); public matrix |
| The memory fake in its logical and disk-backed forms (recorded chunk sizes, one counter per `FakeStorage`) | `crates/orch-core/src/store/{fake,retries/fake}.rs` | Unit, `store::retries::fake::tests::reordered_retry_chunks_fail_every_memory_retry_read`; public matrix |
| The three-adapter public-port matrix, four registrations: `memory`, `backed` (the disk-backed fake), `file`, `sqlite` | `crates/orch-infra/tests/retry_stream.rs` | 12 tests at `e05b4d0a7` (below): 10 on the PR 551 head and the two of #554 (14 since PR 570) |
| A production caller | the T12 engine | Not authorized. The first read is released only by the trigger below |

**Evidence for the first production read.** Each row is Linux, from the task checkout that built the head named above, and
synthetic (no real data, no daemon, no agent). The limits are the actual ones in the code: a 65,536-byte window, a 64 MiB
counter per adapter, and a parser charge of eight times the encoded document plus the task key plus 4,096 bytes.

| Required | Test (public matrix: `crates/orch-infra/tests/retry_stream.rs`) |
|---|---|
| An inline text, a single-object text, an ordered multi-object text, a repeated chunk (once per position) and a character split across a window and across an object boundary, each delivered whole and in order, from the committed snapshot (a write after the snapshot is not seen); a page that ends and the next page from its cursor; an empty page; a limit of 0 refused | `all_adapters_stream_inline_single_objects_order_and_committed_snapshot` (four registrations); `backed_adapters_stream_every_repeated_object_and_split_utf8_boundary` (`backed`, `file`, `sqlite`) |
| A selected row whose object is missing, or is corrupt at its stored length, fails with `Corrupt` and completes no page, while the page before it succeeds and an unselected damaged row is never read | `selected_missing_or_corrupt_objects_fail_but_unselected_damage_does_not` (`backed`, `file`, `sqlite`; the damaged object is the second row, reached by the second page) |
| A short, long or wrong-hash object, a wrong whole-value hash or length, invalid or truncated UTF-8, an object replaced after the preflight, including by one of the same length | `sqlite::retry_message::text::streaming_tests::streaming_verifier_refuses_object_hash_length_whole_hash_and_encoding`; for the file reference, the unit `storage::v2::retries::stream_preflight_tests` (replaced by a same-length and by a shorter object). The shared verifier `verify_retry_objects` carries the check for the memory fake and the file reference; no matrix test mutates a stored text to a wrong whole-value hash on those two. The matrix does that on SQLite and does the invalid-UTF-8 case on SQLite and on the file reference: `valid_objects_still_require_the_whole_hash_and_utf8_to_verify` |
| Page order and `next` equal `read_retries`; a later page that reaches the damaged row fails | The same test, and `sqlite::retry_message::retries::streaming_tests::streaming_preflight_selects_ordered_rows_without_resolving_lookahead` |
| Bounded live memory across one page: five synthetic 2 MiB retries (10 MiB in all) with the highest charge seen in sink callbacks at most 128 KiB; the charge observed was 66,710 bytes on `memory` and `backed`, 67,245 on `file`, 96,157 on `sqlite` | `all_adapters_bound_live_work_across_a_page`. These are charged bytes sampled at the callbacks. They exclude the existing snapshots, the database and the control bookkeeping, and they are not resident memory |
| A sink that asks for more than the counter holds gets `Resource` and no further callback; a token fired before the call is `Cancelled`; the same snapshot then reads normally | `all_adapters_bound_shared_admission_and_propagate_sink_failure`; SQLite units `streaming_admission_is_checked_shared_and_released`, `streaming_admission_is_shared_between_threads` and `streaming_verifier_cannot_swallow_resource_or_sink_failure` |
| An injected allocation refusal is `Resource`, no page completes and the charge is released. The refusal is injected at the counter's buffer boundary (`fail_next_buffer_allocation`); it is not a process out-of-memory and not the global allocator | `all_adapters_return_resource_for_injected_buffer_allocation_and_release_charges` |
| A cancelled or dropped read returns no completed page; the counter stays full and a second read is refused while the worker still holds its callback, and it returns to zero only after the worker has exited; dropping one read does not cancel another | `all_adapters_hold_actual_worker_memory_after_future_drop_and_cancel_without_success` |
| SQLite preflights every selected JSON document before any callback, keeps the lookahead row opaque, and accepts what the existing decoder accepts (optional null members) | `sqlite_preflights_selected_json_before_any_callback_and_keeps_lookahead_opaque`; `sqlite_stream_preserves_existing_decoder_acceptance_of_optional_null_members`; the fallible-reader oracle |
| A valid object whose whole-value hash differs from the stored one (SQLite), and an object whose own hash is right but whose bytes are not UTF-8 (SQLite and the file reference), each end the stream with `Corrupt`, and the whole-value reader refuses the same row | `valid_objects_still_require_the_whole_hash_and_utf8_to_verify` (three defects; test-only commit `761aa2da2`) |
| A native disk fault on a stored object during the SQLite stream is observed by the snapshot, as the same fault is in the whole-value reads: the call fails with `Store`, that snapshot is retired, a second call on it fails, a fresh snapshot reads the page after the one-shot fault has cleared, and a sink that fails with the same `Store(Backend)` class retires nothing (the next read on its snapshot succeeds and the admission counter is zero at the end) | `sqlite::storage::ports::retry_stream_io_tests::object_io_retires_the_snapshot_but_sink_io_is_only_its_own_error` (the row holds a 65,537-byte text, so one blob object). What it asserts and what it does not: see "Disk-fault observation" below |
| Recovery from `Resource` (issue 554): 1,001 inline rows of 65,536 bytes read by a test-side halving loop to a full traversal on all four registrations (observed on Linux at `e05b4d0a7`, not asserted: SQLite refuses 1,000, 500 and 250 and serves 125, and the others serve 1,000; the test requires only a finite, complete, in-order traversal, so a safe admission improvement leaves it green), with task, attempt, due time and declared bytes asserted on every row | `all_adapters_limit_1000_large_inline_bounded_resource_recovery` |
| A sink `Resource` injected after bytes were delivered (so independent of what any adapter admits; the limits 8 and 4 are far below SQLite's observed refusals) discards the failed page and the retry at the halved limit (8 then 4) returns from the unchanged cursor; a `Resource` at every attempt stops at limit 1 after 1,000, 500, 250, 125, 62, 31, 15, 7, 3, 1; a healthy read at limit 1 then resumes from the same cursor and snapshot | `all_adapters_resource_recovery_discards_provisional_page_and_stops_at_one` |
| The whole-value reads are unchanged | `storage::v2::tests::retry_*` (12), `sqlite::retry_message` (76, which includes the message tests) |

**Commands that select what exists, and the counts to expect** (Linux, a private checkout, the default Cargo target; a
selection that matches zero tests, or ignores one, fails the check):

| Command | Expect |
|---|---|
| `cargo test -p orch-infra --test retry_stream` | 12 passed, 0 failed at `e05b4d0a7` (10 on the PR 551 head; the two of #554 are in the producer follow-up; PR 570 later added two tests, so the file now holds 14: run it before quoting a count for a later head) |
| `cargo test -p orch-infra --lib -- sqlite::retry_message` | 76 passed, 0 failed |
| `cargo test -p orch-infra --lib -- storage::v2::tests::retry_` | 12 passed, 0 failed |
| `cargo test -p orch-core --features test-support --lib -- store::retries` | 5 passed, 0 failed |
| `cargo test -p orch-infra --lib -- blob::store::retry_stream_tests` and `-- storage::v2::retries::stream_preflight_tests` | 1 and 1 passed |
| `cargo test -p orch-infra --lib -- sqlite::retry_message::text::streaming_tests` and `-- sqlite::retry_message::retries::streaming_tests` | 7 and 1 passed |
| `cargo test -p orch-infra --lib -- sqlite::retry_message::text::fallible_document_tests` | 1 passed (the JSON oracle) |
| `cargo test -p orch-infra --lib -- sqlite::storage::ports::retry_stream_io_tests` | 1 passed |
| `cargo clippy -p orch-core -p orch-infra --all-targets` | no warning |

**Runs, kept apart.** Two heads have results, and neither replaces the other.

- *History, on `b85df7a1a`.* The integration owner's run recorded the matrix at 9 passed, SQLite at 76, the whole-value
  reads at 12, the core at 5 and the JSON oracle at 1, and a name-filtered library run of 15 passed (`leaf-focused1.log`;
  its command line was not recorded, and it also selects tests that merely have "stream" in their names, so the two file
  and disk units above are the reproducible selection). The development fast gate of that head is a separate task and a
  separate result.
- *Repaired head, `bdf99d96c`.* The producer recorded the matrix at 10 passed, 0 failed (`io-matrix2.log`) and the
  observation test at 1 passed, 0 failed (`io-green2.log`), with the core at 5 and clippy clean. The documentation writer
  re-ran every command in the table above on the head that carries this text, whose code is that of `bdf99d96c`: 10, 76,
  12, 5, 1, 1, 7, 1, 1 and 1 passed, 0 failed, and the matrix again charged 66,710, 66,710, 67,245 and 96,157 bytes. The
  fast gate of the repaired head and the hosted check and test of the merge that lands this change are owed.
- *Red runs kept.* The first compile of the observation test failed on an ambiguous `Result` (two glob imports in the test
  module; a test-only import was added). The observation test, run against the code before the repair, failed at its
  second read: the faulted snapshot was still live, which is the defect it exists to show. The matrix run after the
  repair's first test edit failed 9 passed, 1 failed, in `all_adapters_hold_actual_worker_memory_after_future_drop_and_cancel_without_success`:
  aborting a task only requests cancellation, so the fixture released the worker before the child-future's drop guard had
  run. The fixture now awaits the aborted task's join before it releases the worker (test change only; the 10 passed above
  are after it).

**Disk-fault observation (SQLite).** The decision of the controller of 2026-11-28 required the stream to treat a native disk
fault as the whole-value reads already do, before the final freeze; ADR 0020 decision 9 records it. Where each piece is:
`DiskBlobStore::read_windowed_observed` records the kind of an I/O error (not `NotFound`) at the open, the length lookup
and each window read, through one closure; the trait method `read_windowed` calls it and discards the record; `ObservedRetryDisk`
in `sqlite/retry_message/retries.rs` wraps the disk store for the objects of one selected row, and `bounded_retry_page`
returns the recorded kind as `SqliteError::Io`, which takes precedence over that row's public result; `Snapshot::read_retry_text` (`sqlite/storage/ports.rs`) passes a public stream error (a sink's, `Corrupt`,
`Resource`, `Cancelled`) as an outer success and a `SqliteError` as an outer failure, so only the second reaches
`Snapshot::call`'s classifier.

| Step | What the source establishes | Who asserts it |
|---|---|---|
| Disk helper's own error | `stream_access` gives `Store(Backend)` text `retry object access failed` for an I/O error that is not `NotFound`, and `Corrupt` otherwise | read from the source; no test asserts this text |
| Classification | `SqliteError::Io` is in the transient arm of `classify` (`sqlite/writer/failure.rs`): it latches nothing. The pool observes it, drops the reader connection, and the snapshot's job answers `SQLite storage operation failed`, or `storage_unavailable` when `fatal_observations` has moved since the snapshot was requested | read from the source; no test makes a fatal observation during the stream |
| Retirement | the worker leaves the snapshot; a later call is refused at `try_send` and answers `snapshot_expired` | the observation test asserts that the second call fails (`Store(_)`) |
| Sink error | the sink's `Err` returns from `bounded_retry_page` as a public error, so the outer call is a success carrying it, the reader stays live, and the caller gets the sink's own error | the test asserts that the next read on that snapshot succeeds |

What the test asserts: after one injected `PermissionDenied` at the disk store's bounded read, (1) the first read on the
snapshot is `Err(Store(_))`; (2) a second read on the same snapshot is `Err(Store(_))`, which fails if the fault is swallowed
and the snapshot stays live; (3) a snapshot taken after the one-shot fault has been consumed, with a sink whose `write`
returns a `Store(Backend)` I/O error, returns `Err(Store(_))`; (4) a healthy read on that same snapshot returns the page;
(5) the admission counter is back to zero. It asserts classes, never texts, and it cannot tell the sink's error from the disk
fault by class: the difference is the outcome of (4). The fresh snapshot's first read is the failing-sink read, so a clean
first read on a fresh snapshot is shown only by (4). The literal diagnostics rest on the source and on a one-off probe by
the documentation writer, a copy of the test that printed the three errors of (1), (2) and (3) on this head and was not
kept: `SQLite storage operation failed`, `snapshot_expired`, and the sink's own error (`synthetic sink failure`,
`PermissionDenied`). The inner `retry object access failed` did not appear on SQLite.

Evidence limits of the observation. The fault is injected by a `cfg(test)` one-shot flag, once, after the cancellation
check and before the open, through the same closure that real open, length and read errors use; the three disk operations
are one code path in the source and one test, not three, and a real kernel fault (permission, I/O error, a vanished mount)
is not exercised. Only `PermissionDenied` is injected. No test faults the second object of a chunked text or a later
window, a fatal observation during the stream, or two reads on two snapshots at once. The retirement of a snapshot by
the whole-value reads for the same fault is read from the source here, not run. The file reference and the disk-backed
fake have no reader to retire and are not changed.

**Held and deferred.** None of these is closed by this change.

- No production caller. The private security disposition that precedes the first retry diagnostic read and the other first-use
  holds still apply.
- [#511](https://github.com/yuxhuang/r-orch/issues/511) and [#512](https://github.com/yuxhuang/r-orch/issues/512): the two
  legacy fixtures are deferred for this unused producer only (the controller's fixture ruling of 2026-11-28; the new
  tests are in `retry_stream.rs` and leave both fixtures untouched). Both stay open. The controller must collect both
  proofs on Linux before accepting a runtime retry integration: the unreadable-object refusal as an ordinary and as a
  privileged user, and the first snapshot after the 1,200-row write isolated from the retention assertions.
- [#546](https://github.com/yuxhuang/r-orch/issues/546): the error returned for a serialized retry manifest over the 4 MiB
  write cap no longer exists on SQLite: the format of "Retry diagnostic format v2 (issue 546)" removed the cap and the
  error (approved 2026-11-29, built by PR #578). The issue stays open until the implementation is qualified.
- [#554](https://github.com/yuxhuang/r-orch/issues/554) (the code review's I1, accepted): SQLite refuses a page of 1,000
  inline rows of 65,536 bytes that the file reference serves. The admission is kept by this follow-up (the controller's
  acceptance of that is still pending); the contract for the consumer is the spec's "Recovering from `Resource`" and ADR 0020
  decision 9. The public proof exists; the consumer's policy does not:
  1. *The public proof, written and run by the producer* (12 passed, 0 failed on Linux at the reviewed commit `e05b4d0a7`,
     recorded in the description of PR 559 and again in the independent review of that commit; the producer's run was
     repeated after four mutations were restored; see [#562](https://github.com/yuxhuang/r-orch/issues/562)). Two tests in the matrix
     `crates/orch-infra/tests/retry_stream.rs`, each on the four registrations (`memory`, `backed`, `file`, `sqlite`), with a
     test-side loop that stands for the consumer:
     - `all_adapters_limit_1000_large_inline_bounded_resource_recovery` seeds **1,001** inline rows of 65,536 bytes (the
       extra row forces a cursor even where limit 1,000 is admitted), 65,601,536 bytes in all, and shows a successful full
       traversal by bounded reduction: every row once, in order, with every byte verified, the exact cursor, and the
       counter at zero after each call. It does not assert that the first attempt at 1,000 succeeds or fails. Observed at
       `e05b4d0a7` on Linux, printed by the test and not asserted by it: `memory`, `backed` and `file` call at 1,000 and 1,000;
       SQLite calls at 1,000, 500, 250 and then at 125 nine times, so limit 125 was **observed served** (the reviewer's probe
       had not tried it). A safe admission improvement may change this sequence without failing either test (the reviewer cut
       SQLite's charge from eight times the document to one time and both stayed green); recovery on every adapter is proved
       by the sink `Resource` injected in the second test, not by what SQLite happens to refuse.
     - `all_adapters_resource_recovery_discards_provisional_page_and_stops_at_one` injects a `Resource` from the sink
       *after* bytes were delivered (not an injected buffer allocation, and not a held-full counter), and shows that the
       failed output is discarded, that the retry at 8 then 4 returns from the unchanged nonempty cursor, that a `Resource`
       at every attempt stops at limit 1 after 1,000, 500, 250, 125, 62, 31, 15, 7, 3, 1 on all four, and that a healthy read
       at limit 1 then resumes from the same cursor and snapshot.
  2. *The consumer's policy and proof, still owed*, implemented in the T12 consumer before its first read: `Resource` alone
     permits `floor(limit / 2)` on the same snapshot and cursor with a fresh provisional sink, the whole failed page is
     discarded, `Resource` at a limit of 1 is terminal, nothing waits, reopens or resets, and nothing advances or acts
     before `Ok`. The consumer's own tests must show it on its code; the producer's tests do not stand in for them.
  Adjacent ordinary items, kept apart from #554. [#555](https://github.com/yuxhuang/r-orch/issues/555): the same test now
  asserts task, attempt (1 to 7), due time (with ties) and declared bytes of every row on all four registrations, and two
  mutants of the SQLite adapter (declared bytes forced to 0, attempt forced to 0) fail it at the matching assertion; its
  independent review and landing are pending. [#556](https://github.com/yuxhuang/r-orch/issues/556) is a separate T12
  obligation and is **not** complete: a SQLite registration whose size disagrees, and a file reference's short non-final chunk,
  must each return `Corrupt` before any `begin` callback, with their mutants killed; the next retry-fixture change or an
  explicit controller disposition supplies it. The two recovery mutants (the retry returning `Resource` without reducing, and a
  next provisional sink whose first index is reset to 0) also fail the named tests.
  No code, stored data or admission charge changes with this, and #554 stays open until the consumer's implementation and the
  controller's acceptance of the consumer evidence. It does not activate the first production read.

**Why this change cannot be split.** The core, the leaf and the integration commits add about 3,160 lines of code and
tests (832 in the leaf and core, 2,327 in the integration, 596 of them the public matrix). `ReadSnapshot` now requires
`RetryTextRead`, so the trait, the supertrait edge and the memory, file and SQLite implementations must compile together,
and the three provided `BlobStore` methods are what the disk-backed fake and the file reference call. The #441 producer
(1,167 more lines) is a separate prerequisite commit stack that edits the same registry files. The test and the disk-fault observation add 328 insertions and 46 deletions
in four code files after it (`git diff --shortstat b85df7a1a bdf99d96c -- crates`); the observation touches the disk store, the SQLite
retry stream and its snapshot port, which the stream already edits.

**Release of the first production read.** It needs all of: the accepted trait and adapter commit is part of the candidate
that carries the consuming call; that call has passed an independent code review and the security review its surface
requires; the evidence above, with its actual limits and the commit, is recorded; and the controller has the two
deferred proofs and has accepted the consumer's own `Resource` recovery policy of #554 with its proof (item 2 of the #554 entry above; the producer's public proof is item 1). The consumer's sink is bounded by the same admission counter or spools provisional bytes and discards
them on failure; neither the consumer nor any adapter collects an unbounded string or acts on an unverified prefix. The
security reasoning and evidence stay private. The other #449 items keep their own triggers.

### Reference order

The default orders of runs and goals are settled in the spec's "Run and goal default order": a run list whose filter
names a task (alone or beside an agent) is ordered by numeric `attempt` descending, every other run list by `started_at`
text descending, then the id; a goal list by status rank, presence of `updated_at` (a present empty text before an
absent one), the original `updated_at` text descending, `position`, then the id.

PR #225 (squash `af0d43acd`, 2026-11-23) carried the reference code and the first text of this paragraph together. The
memory fake, its queued variant and the file reference meet the orders: the shared scenarios
`message_and_run_filters_stay_within_their_family` and `declared_secondary_sorts_use_values_then_tie_breakers` are
registered once and run as `memory_v2`, `queued_memory_v2` and `file_v2` (three registrations each at that squash; `sqlite_v2` joined them with #385), and hosted Linux
check and test succeeded on the head of PR #225 and on the cumulative `main` push. The goal rule changed code in the
file reference only, because the memory fake already told a present empty `updated_at` from an absent one.

The explicit sort `Sort::Attempt` (T8 consumer contracts, above) is a separate addition of the change that carries this
revision, not of PR #225. For a run list whose filter names a task it orders by the same key as the default, so the two
list the same rows in the same order; with no task it is refused and the default is the `started_at` key.

At that squash none of this showed SQLite. T10 registered the same two scenarios, with the five consumer scenarios, on SQLite
(`sqlite_v2`, #385); the orders are shown there by those registrations passing (all eight pass on Linux at `56ecd762e`: 135 of 135, spec "The eight SQLite registrations"), a result of the suite and not an acceptance of T10.

The two shared scenarios are `message_and_run_filters_stay_within_their_family` and
`declared_secondary_sorts_use_values_then_tie_breakers`, in
`crates/orch-engine/tests/storage_contract/v2_paging.rs`. Each is registered under `memory_v2`, `queued_memory_v2`
and `file_v2` and is run by the crosswalk's rule (list, then run with
`cargo test -p orch-engine --test storage_conformance -- <filter>`, three passing registrations each at the time of PR #225).
T10 registered both on SQLite after that PR landed (`sqlite_v2`, #385), so each now has four passing registrations, and the
crosswalk's table counts them (issue 450).

### Non-Task cursors

The owner's rulings of 2026-11-26 (the spec's "Cursors of the eight families other than Task" under "Storage port v2",
which quotes them; [ADR 0024](../decisions/0024-non-task-cursors.md)) settle how Agent, Team, Run, Message, Context,
Config, Template and Goal lists page when the anchor does not fit a 512-byte token. The contract is written. Steps 1 to 4
landed as PRs #369, #376, #377 and #383, steps 2 to 4 private and unwired at their squashes. Step 5's wire landed in PR
#385 (`964e1144a`, `sqlite/storage/page.rs`), so a SQLite list of the eight families returns and resumes these cursors. PR
#504 (`8df7ba9a0`) tests seven named vectors and the two shared cases through `Storage` (step 5 below); the rest of the
spec's table of vectors, and the physical corpus, are not claimed. The daemon still uses files. Task keeps its cursor and
the issue 277 exception.

| Step | What | Owner task | Verify |
|---|---|---|---|
| 1 | This documentation: R10, the `Cursor` row, the spec section with its vectors, ADR 0024 and this section. It lands before any public paging and wires nothing | the documentation writer | Links resolve; `cargo xtask crate-graph`; `cargo test -p orch-infra --test import_index_reference`; `./xtask/gate.sh fast --base origin/main` (not qualifying) |
| 2 | The inline arm, inactive: encode and decode the token, expiry and binding, the capacity table of the spec confirmed against the encoder (a difference is a spec edit in the same PR). **Built** in PR #376 (`78846fed8`, `crates/orch-infra/src/sqlite/non_task_cursor`); the nine capacities are confirmed and the spec needed no correction | T10 | Vectors C7, P-B1 (inline half), I-T1 to I-T4, Q7′, P-S2, P-X2, C3 (inline kind), P-X3, tested at the module's own interface (22 tests in `cargo test -p orch-infra --lib non_task_cursor`); no page exercises them |
| 3 | A key-taking entry in the three leaves (`sqlite::agent_team_run`, `sqlite::cctg`, `sqlite::retry_message::message`) that resumes after an ordering tuple and does not check the anchor against the filter; the spec's as-built note for Context, Config, Template and Goal is edited when it lands. **Built** in PR #377 (`110002d86`) as `select_after` beside the unchanged record-taking `select`; the spec's as-built notes now say so | T10 | P-F1, P-F2, Q8, N3a, N3b: the **leaf half** of P-F1, P-F2, Q8 and N3b only (resume after the original tuple, anchor out of the filter, in the selecting view); N3a is not tested; each is due in full at step 5 (issue 370) |
| 4 | The adapter's table of retained entries and entries by lookup: bounds, nonce, monotonic age injected at construction, poison-recovering lock, the unfiltered identity scan with UTF-8 byte lengths, the tuple comparison | T10 | P-B1 to P-B3, Q1, Q9, D3-A, D2-T, P-L1, P-L2, C1 to C4, P-X1, P-S1, P-T1 to P-T3, P-R1 to P-R4, Q4, Q5, D1-S, D2-L. **Built** in PR #383 (`non_task_cursor/held.rs`), private and unwired: 1,024 entries, 8 MiB and 24 hours, a nonce made at construction, a monotonic clock injected at construction, a poison-recovering lock released before the identity scan, a 34-byte held token (version 2 or 3, sort, binding, nonce, handle) with no expiry field, and a lookup that scans identities unfiltered and then asks a caller-supplied hydrator, in the resuming view, for the original tuple. Its tests use real SQLite identity quartets and a synthetic hydrator; native blob decoding and every integrated vector are step 5's |
| 5 | The page PR: wires steps 2 to 4 into `Storage` on SQLite for the eight families after the SQLite write path exists (the owner's D1: the unit of work on the writer's thread, with a contained panic). It names every vector as a test, runs the shared cases `cursor_walk_is_stable_under_inserts_and_deletes` and `cursor_is_bound_to_project_filter_and_sort` on SQLite for all eight families, and executes the mutants of Q10. It also carries the integrated half of P-F1, P-F2, Q8, N3a and N3b, and the leaf conditions of issue 378 (see "As built, steps 2 and 3"). **Wire built** in PR #385 (`964e1144a`): the bridge, the resume, the issue and the leaf conditions of issue 378 are in `main`. **Vectors built since** in PR #504 (`8df7ba9a0`, closing issue 370): `crates/orch-infra/tests/t10_composed_cursors.rs` names a test through `Storage` for each of P-F1, P-F2, Q8, N3a, N3b, P-R4 and D2-L, and runs the two shared cases on all eight families as `cursor_walk_is_stable_under_inserts_and_deletes_for_all_eight_non_task_families` and `cursor_is_bound_to_project_filter_and_sort_for_all_eight_non_task_families` (the engine's `storage_contract/v2_paging.rs` cases of the same names still build Task entities only); the Q10 controls were run for that PR and are in its description. **Not built:** a test through `Storage` for any other row of the spec's vector table; P-W2, P-X4, C8′, Q2 and P-E4 have no test at all (the spec's "Vectors" lists what PR #376 and PR #383 test at their own interfaces) | T10 | The vectors, with the results recorded in that PR; P-W2, P-X4, C8′ and Q2 need the write path |
| 6 | The walker half of P-E4: a full CLI, TUI or web walk buffers its pages, restarts from page one on `InvalidCursor` a small fixed number of times and then ends with a defined error | T17 | P-E4 (walker half), `cargo test -p orch-cli --test list_paging` |
| 7 | Follow-ups, not conditions: a count of evictions of unexpired entries, and a per-principal limit on the table before a caller other than the owner can list (release 1.3) | after the page PR | An issue each |

As built at PRs #376 and #377 (steps 2 and 3; both private, no `Storage` caller then; `storage/page.rs` has been their
one production caller since PR #385). Where the page PR must not trust them, and where each stands at `58d3f7fb5`:

- The encoder's `Layout`, `Tuple` and `Component` and each leaf's `OrderKey` are separate types with separate comparators
  (`Layout::compare` and three `cmp_key`). The page PR bridges them (owned keys, the message key, the goal's absent
  `updated_at` as presence 1 and an empty text on one side and an `Option` on the other) and keeps an all-shapes
  equivalence test, or unifies the comparators; no test ran one against the other (issue 378). **Now:** bridged by
  `atr_key`, `cctg_key` and `message_key` in `storage/page.rs`; the comparators are not unified; the equivalence test is
  `sqlite::storage::tests::layout_order_and_leaf_pages_agree_for_every_non_task_shape`.
- Issue 378 also holds two leaf test conditions: positive second pages over stored Config and Template rows (a mutation that
  disabled them survived the suite), and `agent_team_run/key_tests.rs`, which `include!` hides from `cargo fmt`, is not
  rustfmt-formatted. **Now:** `sqlite::storage::page_tests::config_and_template_stored_rows_resume_strictly_after_the_first_page`
  covers the first; the second is checked by `cargo fmt --all --check` on this tree (see the PR's Testing).
- The page enters the leaves through the router in the order `ensure_committable`, `read`, `port`, and an integration
  test exercises that route so a direct leaf `select_after` call cannot bypass the transaction guard (issue 378).
  **Now:** `Unit::list` (`storage/view.rs`) calls `ensure_committable` before `page::page`, and
  `sqlite::storage::tests::failed_task_cleanup_unwinds_before_native_list_and_retires_writer` shows a list refused after a
  failed cleanup.
- The page authorizes the caller and takes the project from it, then validates project, generation, family, the whole
  filter and the sort against the token before any table or row access, and derives the leaf's shape from that
  validated request. A tuple of the right shape is not a binding, and `key_of`'s identity shape does not check family.
  **Now:** the project is the caller's (`Unit::list` passes `caller.project`) and `NonTaskCursors::resume` checks the
  binding before the lookup reads a row; the page does no authorization of its own (the dispatcher's, T18).
- The lookup arm scans identities unfiltered, in the project and family, in the resuming view, then compares every
  component of the tuple and only then calls `select_after`. The message leaf's narrowing query (status `pending`,
  recipient) serves the page and must not serve the scan.
- The leaf key tests use short texts. A tuple over the inline capacity, and rows whose texts are stored behind blob
  objects, are exercised at the table of step 4 (PR #383, with a synthetic hydrator) and in the page PR; the leaves compare the hydrated original bytes through the
  same page code as `select`.

Order. Step 1 first. Public paging, the wire of step 6 and every list that returns a non-Task cursor waited for the owner's
landing of step 1, which has landed (PR #369); they now wait for step 5 (step 4 is built, PR #383). Steps 2 and 3 were independent of each
other and of the table. The numbers of the table (1,024 entries,
8 MiB, 24 hours) are the owner's starting bounds and are unmeasured; a change goes to the owner.

Rollback. Nothing here touches stored data, a protocol or a file format: the table has no durable form and the tokens
end at every restart, so reverting a later step needs no migration.

### T17 AP4 private write evidence

Integrate the R51 amendment before editing the inactive protocol 3 daemon
mapping. Use evidence specific to the current attempt. A proven admission
refusal or settled rollback yields `not_executed`. A committed receipt
supports `completed`. Missing, lost or ambiguous evidence yields `unknown`,
including a bare overload or writer failure. Keep the #441 public diagnostic
contract separate from settlement. Retain R45–47 and R134 eligibility,
scope, lifetime, body binding and credential exclusion. The recovery policy
permits reconciliation only with the same eligible key and body in the
original scope within the original lifetime. Never retry an unkeyed write
or expose effective keys in diagnostics or logs.

Exercise the private executor or mapping on Linux with separate named
tests per outcome.

| Test | Required observations |
|---|---|
| `write_evidence_proven_refusal_is_not_executed` | Prove admission refusal, zero callback entries and no durable effects. Include a refusal bearing the same error category as an ambiguous control. |
| `write_evidence_proven_rollback_is_not_executed` | Enter and write inside the transaction, confirm rollback and verify no durable effects after reopening. For an eligible request verify the key and change both rolled back. |
| `write_evidence_missing_or_ambiguous_receipt_is_unknown` | Exercise missing evidence, lost receipt, indeterminate rollback and category-only overload or writer failure. Cover durable commit followed by a lost receipt and a later authorization refusal. The later refusal cannot settle the lost attempt. |
| `write_evidence_proven_commit_is_completed` | With a return-path error after a proven commit, check completed disposition and durable effects. Check atomic custody and replay of the result when eligible. |

The operation inventory stays inactive until each operation has its own
transaction witness on the applicable composed head. The private tests
do not enable retry or transport paths. The consumer slice adds
`docs/changelog/unreleased/t17-write-evidence.changed.md`.

**A failed sync at COMMIT (E687, supervisor decision of 2026-12-28).** An `SQLITE_IOERR` at a `COMMIT` whose
effective level is `synchronous = FULL` or stricter leaves the attempt `Unknown`, also when SQLite reports a
rollback. This covers ordinary retained writes, not only the saved dispatch state: the connection's level at
that `COMMIT` decides, not what asked for it. A level that cannot be read counts as `FULL`. A caller told
`Unknown` is not submitted again before reconciliation. `NORMAL`, `SQLITE_BUSY`, `SQLITE_FULL` and a rollback
proven before `COMMIT` keep their outcomes. No interface, schema or wire change. The writer's correction and
these tests land together; `full` gets no first use before them.

| Test | Required observations |
|---|---|
| `an_io_error_at_commit_is_unknown_exactly_at_an_effective_level_of_full_or_stricter` | The outcome for each level and result code, a synced save at `NORMAL` included |
| `an_io_error_before_commit_stays_a_proven_rollback_at_full` | No `COMMIT` attempted, `RolledBack` |
| `a_failed_sync_of_a_retained_write_at_full_waits_for_reconciliation` | The retained receipt is `Unknown` and a second submission is refused until reconciled; at `NORMAL` it is `RolledBack` and retryable |
| `a_failed_sync_of_a_daemon_write_at_full_asks_its_evidence` | An ordinary daemon-owned write asks its evidence at `FULL` and not at `NORMAL` |
| `a_failed_sync_at_full_is_answered_unknown_and_at_normal_not_executed` | Protocol 3, from the retained receipt to the reply line |

### Switch, removal, proof

| Id | Task | Covers | Scope (paths) | Depends on | Verify | PR |
|---|---|---|---|---|---|---|
| T24 | The switch: the daemon opens the data directory and SQLite after the independent activation gates, including the imported blocked retry disposition and F-peer under [Ordinary R39 finish and recovery](#ordinary-r39-finish-and-recovery). R138 requires startup to refuse a standing restore marker before opening SQLite. The switch also covers `orch init` and the pointer file, read without following a link and accepted only as one project id; discovery; the two `orch-peer` changes; the README upgrade notes and the RUNBOOK entries for the switch. Before serving backup or export, satisfy the [durable copy ID proof](#durable-copy-id-proof). Before enabling the archive commands, verify T23 evidence for full-backup fidelity (G4) and restore confirmation and fencing (G9). The file adapter stays selectable by tests only. See [R49 proof](#r49-catalogue-and-runtime-proof). Complete the [ordinary attachment prerequisites](#ordinary-attachment-prerequisites-for-slice-5) before slice 5, including hosted replacements for all nine legacy attachment cases. | R34, R75, R77, R80, R89, R92, R107 (the pointer), R121 (the check at a start), R133 (`orch init`), R135, R138 | `crates/orch-daemon/src/lifecycle.rs`, `crates/orch-daemon/src/discovery.rs`, `crates/orch-client/src/discovery.rs`, `crates/orch-cli/src/commands/init*`, `crates/orch-peer/src/`, `README.md`, `docs/RUNBOOK.md` | T12 to T23 | `cargo test --workspace`; `./xtask/gate.sh full`; `cargo test -p orch-cli --test project_pointer` | 23 |
| T24-S | [E761: identified local survivors at a native shutdown](#e761-identified-local-survivors-at-a-native-shutdown). The daemon stop ends the local runs an earlier generation left leased, by the identity-checked stop under one shared 10-second grace, settling each confirmed exit immediately as R41 judges a run whose process is gone, with 1.0's retry or failure for an owned task; a case it cannot verify or whose exit is not confirmed before the T0 + 11 s writer cutoff (whether used up by its own grace or by own workers before it) keeps its lease, is named once in the log before the 19 s bound and before returning (independently of pending reads, a late writer or a pending process manager, excluding settled siblings) and exits 1, with an entered write of unknown outcome reported as uncertain (neither open nor settled). Restart applies unchanged R41, which rechecks identity: a matching live survivor remains leased; when the process is gone, R41 closes the run and cancels the still-owned task (operator retry only). A parked startup without inventory explicitly reports `inventory unavailable` and exits 1. Signed A to D with three clarifications, E773 option 1 and E777 ([spec](../specs/2026-11-20-sqlite-storage.md), "The start identity of a process"; ADR 0017 decision 30). Switched off: no dispatch calls it before T24, and the native path is built but inactive until the switch | R14, R28, R37, R41, R100, R105, R129 (signal authority at a stop, and its limits) | `crates/orch-engine/src/orchestrator/lifecycle_v2/coordinator.rs`, `crates/orch-engine/src/orchestrator/lifecycle_v2/coordinator/{recovery.rs,shutdown.rs,shutdown/tests.rs}`, `crates/orch-engine/src/container/assembly.rs`, `crates/orch-engine/src/container/assembly/workspace_tests.rs`, `crates/orch-daemon/src/composition/shutdown_proof.rs`, `crates/orch-daemon/tests/joined_start_stop.rs` (the three cases that encoded the stop leaving a survivor), `docs/changelog/unreleased/sqlite-survivor-stop.fixed.md` | T12 (the bound runtime); lands before T24 and belongs to its proof | The `shutdown::tests` and `container::assembly::survivor_cutoff_tests` cases named below, each by exact name on Linux; the joined `crates/orch-cli/tests/daemon_lifecycle.rs::crash_requires_explicit_start` on hosted Linux CI in the switch draft, not run locally | Draft |
| T25 | Removal: the file backend and the 1.0 traits move to `orch-file-reference`; TRAITS-FROZEN §2 rewritten; the `crate-graph` rule | R16, R17 | `crates/orch-core/src/storage.rs`, `crates/orch-infra/src/storage/`, `crates/orch-file-reference/`, `docs/TRAITS-FROZEN.md`, `xtask/` | T24 | `cargo xtask crate-graph`; suite on both backends; the `git grep` of R16 | 24 |
| T26 | Documentation: manual, RUNBOOK, ARCHITECTURE, README upgrade notes, CHANGELOG, `docs/storage.md`. Carry the [restore disclosure and manual recovery handoff](#restore-disposition-qualification) and the [separate archive recovery procedure](#archive-import-proof-plan). After qualifying the read command, document its spelling, byte stdout and failure behavior for new and imported files. State the owner authority, path resolution, protected-directory exclusion and limits of 64 MiB per file and 256 MiB per request before deduplication in the applicable manual and upgrade guidance. | R88, R115, R136, R138 | `docs/`, `README.md`, `CHANGELOG.md` | T24 | Fact check against the code at the candidate commit; `cargo test -p xtask`; the command that installs 1.0 beside 1.1 run as written (recorded check on a Linux host, spec R136); the README upgrade notes and the CHANGELOG state that the release was qualified on Linux only and that macOS is untested until after 2.0 (spec R88, R136) | 25 |
| T28 | [#887](https://github.com/yuxhuang/r-orch/issues/887): account for silent Codex lifecycle usage. May land before or after 1.1 | R86, R87 (local observation), OB-1 | [Scoped slices below](#t28-codex-lifecycle-usage-accounting-887) | Reviewed and landed frozen contract before code | Linux focused vectors and controls, independent code and security review, Linux check and test, and separate OB-1 proof | Pending |
| T27 | Proof: the importer on a copy of the live project; the peer check on a second Linux host; the cold gate; the spec's Verification table; spec and plan `done` | R71, R89, R91, G1 to G6, G8 and G9 (G7 was retired on 2026-11-21) | `docs/specs/`, `docs/plans/`; records outside the repository | T25, T26 | `cargo xtask import-verify --source <copy> --record <dir>`; `./xtask/gate.sh full` on native Linux (the macOS run is withdrawn: the spec's record K); the Linux sleep/wake check of spec R42 is issue 110's and is not recorded | 26 |

Docs travel with their change: each product PR adds its CHANGELOG line and the RUNBOOK entry for any new
message; T26 writes what spans the stack.

#### E761 identified local survivors at a native shutdown

Decided 2026-12-30: the supervisor signed A to D of escalation 761 with three clarifications, after the architect's
contract check found that the signed spec gave a stop no authority to signal a recorded pid, then signed option 1 of
escalation 773 to amend C for the native stop's fixed bounds (10-second grace, T0 + 11 s writer cutoff and 19-second
answer bound), and signed the six points of escalation 777 clarifying conditional R41 restart behaviour, uncertainty on
entered writes, live inventory reporting independent of slow storage, deduplication and parked-startup reporting. The signed text is in the spec's "The start identity of a process" and in ADR 0017 decision 30; this is
the piece that builds it, switched off. What a start does is unchanged (R41 survivor judgement signals nothing; existing
replay of separately authorized `process.stop` intents at startup is unchanged). The coordinator `shutdown::tests` and
native cutoff `container::assembly::survivor_cutoff_tests` proofs run on Linux over an invented SQLite project with a
scripted process manager and do not dispatch; the `workspace_tests`, `composition::shutdown_proof` and
`joined_start_stop` proofs use the real process manager without dispatching; and the joined witness
`crates/orch-cli/tests/daemon_lifecycle.rs::crash_requires_explicit_start` dispatches on hosted Linux CI (not run
locally).

| Clause | What the code does | Proof (by exact name) |
| --- | --- | --- |
| A, signal authority | Only a lease of an earlier generation in this lineage, only through `stop_identified`, only with the detail, `local` and the observed identity in agreement; restart authority is revalidated before queued stops and at the signal admission boundary so no process is signalled after known loss | `shutdown::tests::an_identified_local_survivor_is_stopped_under_the_shared_grace_and_settled` (with and without an optional local `RestartBinding`; SQLite's run read compares the SQL `local` projection against decoded run detail in both variants), `shutdown::tests::authority_lost_while_checking_a_later_lease_never_signals_an_earlier_queued_survivor`, `shutdown::tests::authority_lost_between_observation_and_stop_never_signals`, `shutdown::tests::authority_lost_during_one_stop_never_signals_a_queued_sibling` |
| A, no intent | The stop writes no intent; the lease stands until the settlement commits, and every pending start intent for the settled run is closed atomically inside the settlement unit | `shutdown::tests::a_settlement_that_does_not_commit_changes_nothing`, `shutdown::tests::settlement_closes_every_pending_start_intent_for_the_run_and_leaves_others_pending` |
| B, confirm gone first | `NotRunning` and `Replaced` settle without a signal; only `Stopped`, `NotRunning` or `Replaced` let a settlement begin; an unconfirmed exit leaves everything | `shutdown::tests::a_process_found_gone_or_replaced_is_settled_and_a_replacement_is_never_signalled`, `shutdown::tests::an_unconfirmed_exit_leaves_the_rows_and_the_lease_untouched`, `shutdown::tests::an_observation_error_never_signals_and_leaves_everything_untouched` |
| B, recheck and one transaction | The settlement's unit re-reads the session, run revision, lease and identity; a change refuses it; a rollback writes nothing | `shutdown::tests::a_recorded_identity_that_changes_before_the_settlement_refuses_it`, `shutdown::tests::a_lost_restart_authority_leaves_the_rows_and_the_lease_untouched`, `shutdown::tests::a_settlement_that_does_not_commit_changes_nothing` |
| C, the task (amended by E773 option 1 and E777) | R41's judgement, then 1.0's result for an owned task settled before the writer cutoff: `retrying` with a retry row or `failed`, never `cancelled`; R41's transfer rule frees a transferred task; outside R41's ownership nothing is written. Each confirmed exit settles immediately without waiting behind a slower survivor. A survivor whose exit is not confirmed before the T0 + 11 s writer cutoff (whether used up by its own grace or by own workers before it) is not settled in this stop: its lease stays, the stop names run, task and pid once before the 19 s bound and before returning (independently of pending reads, a late writer or a pending process manager, excluding settled siblings) with a conditional R41 restart notice, and exits 1; an entered write with unknown outcome is reported as uncertain (neither open nor settled). Restart applies unchanged R41, which rechecks identity: a matching live survivor remains leased; when the process is gone, R41 closes the run and cancels the still-owned task, with operator retry only | `shutdown::tests::an_identified_local_survivor_is_stopped_under_the_shared_grace_and_settled`, `shutdown::tests::an_owned_task_out_of_attempts_fails_and_schedules_no_retry`, `shutdown::tests::a_proven_transfer_frees_the_task_and_writes_no_retry`, `shutdown::tests::a_task_r41_does_not_own_is_left_as_it_was`, `shutdown::tests::a_fast_survivor_settles_while_a_slow_sibling_is_still_stopping` |
| D, limits | Protected custody, a peer's record and a refused lease are neither signalled nor settled; an import writes no lease (R105), so an imported run is never a candidate | `shutdown::tests::a_run_in_protected_custody_is_neither_signalled_nor_settled`, `shutdown::tests::a_remote_run_is_refused_by_the_stored_facts_and_left_alone` |
| Clarification 1, one grace | Every stop of one shutdown runs side by side under one 10-second grace, and each confirmed exit settles immediately without waiting for slower siblings | `shutdown::tests::several_survivors_are_stopped_side_by_side_under_one_grace`, `shutdown::tests::a_fast_survivor_settles_while_a_slow_sibling_is_still_stopping` |
| Clarification 2, E773 and E777, the report | Each open case is named once by run, task and recorded pid (distinguishing a missing pid from an unavailable read) with its reason and conditional R41 restart notice, strictly before the 19 s stop bound and before returning, independently of pending reads, a late writer, a pending process manager or earlier work delay, excluding settled siblings; an entered write whose outcome is unknown is reported as uncertain (neither open nor settled); a parked startup without inventory explicitly reports `inventory unavailable` and exits 1 without implying all cases were identified; the stop exits 1 through the remaining-lease count, failed inventory state or incomplete stop error | `shutdown::tests::a_stop_names_each_case_it_leaves_open_and_nothing_else`, `shutdown::tests::authority_lost_before_eligibility_names_every_open_survivor_with_its_recorded_pid`, `shutdown::tests::an_inventory_read_failure_reports_the_failure_names_cached_survivors_with_pids_and_keeps_the_stop_unclean`, `shutdown::tests::refused_survivors_distinguish_recorded_missing_and_unavailable_pids`, `shutdown::tests::a_partial_stop_names_every_unended_survivor_with_its_recorded_pid`, `shutdown::tests::a_pre_signal_storage_read_error_is_reported_as_inspection_not_settlement`, and every case above that leaves a lease in place |
| Native cutoff proofs (E773 and E777, scripted manager, real T0 + 11 s cutoff and 19 s bound) | Immediate sibling settles with retry while full-grace sibling misses cutoff; full-grace kill retains lease, logs open case once before bound, exits 1 and cancels owned task on next start R41; unconfirmed/stalled manager logs run, task and pid once before 19 s bound and exits 1; pre-reconciliation delay past cutoff retains lease, skips signalling, logs once before bound and exits 1; pending cutoff read at reporting deadline still reports open survivor before 19 s and excludes settled sibling; failed cutoff refresh after sibling settles names only open sibling; late writer in COMMIT at reporting deadline reports entered write as uncertain (neither open nor settled), open sibling as open and excludes settled sibling before 19 s; restart recheck retains matching live survivor and cancels absent original; parked startup without inventory reports `inventory unavailable` and returns unclean stop | `container::assembly::survivor_cutoff_tests::immediate_sibling_settles_while_full_grace_survivor_hits_native_cutoff`, `::full_grace_kill_retains_lease_reports_and_cancels_on_next_start`, `::unconfirmed_survivor_logs_open_case_before_native_bound_while_manager_is_pending`, `::own_work_delay_past_cutoff_retains_lease_and_logs_open_case_before_bound`, `::blocked_cutoff_read_still_reports_open_survivor_before_bound_excluding_settled_sibling`, `::failed_cutoff_refresh_after_settled_sibling_names_only_open_survivor`, `::late_writer_preserves_entered_write_uncertainty_and_reports_before_bound`, `::restart_recheck_retains_matching_live_survivor_and_cancels_when_gone`, `::parked_startup_without_inventory_reports_inventory_unavailable_and_unclean_stop` |
| With the real process manager | A real `sleep` in its own process group is ended by SIGTERM and its run settled; a recorded pid 1 is kept and reported across two stops | `container::assembly::workspace_tests::startup_keeps_an_identified_helpers_claim_and_the_stop_ends_it`, `::startup_keeps_a_claim_the_stop_cannot_end_and_the_stop_reports_it` |
| Through the composer | The composer's own start and stop over the real process manager: an identified survivor is ended and the stop is clean with an empty ledger; a lease the stop cannot end fails the seats, runs and collectors lines, which is what `daemon.stop` answers and what makes the process exit 1 | `crates/orch-daemon/src/composition/shutdown_proof.rs`: `an_identified_survivor_is_ended_by_the_composers_stop_and_the_stop_is_clean`, `an_earlier_lease_the_stop_cannot_end_keeps_the_stop_unclean` |
| Joined, in process | Over the whole owner, transport and locks: a start keeps the live survivor and its lease refuses its own task and agent; the stop ends it, reports `restart_remaining` 0, and the run is cancelled, the lease released and the task retried; a later start and stop change nothing. A process that ends before any stop is still closed by the next start, by R41's own judgement | `crates/orch-daemon/tests/joined_start_stop.rs`: `run_with_a_live_process_is_kept_by_a_start_and_ended_by_the_stop`, `kept_run_blocks_claims_on_its_own_task_and_agent_only`, `kept_run_is_closed_by_the_first_start_after_its_process_ends`; hosted Linux CI, not run locally |
| Joined witness | The 1.0 lifecycle case over the native daemon, enabled and unchanged: the stop after a crash ends the agent and the run is `cancelled` | `crates/orch-cli/tests/daemon_lifecycle.rs::crash_requires_explicit_start`, hosted Linux CI in the switch draft; not run locally |

#### Ordinary attachment prerequisites for slice 5

Private inactive publication support and attachment read client preparation may proceed on their
signed inputs before central landing. Land the reviewed central spec, plan and ADR before any other
attachment production edits and before either private change is marked Ready for review.
Hold ordinary source work for the signed publication
interface and independently reviewed settlement repair. Assembly waits for S3-e to land.
Integrated slice 1 remains a prerequisite of slice 2. The ordinary attachment design decision clears
only the attachment decision hold for slice 2. The staged migration retains file-daemon coverage
until named joined replacements pass hosted Linux CI. Slice 2 keeps the protocol 3 codec proof and
both directions of the two-binary skew proof.

Keep the producer changes inactive. Require independent code and defensive security review and
applicable hosted Linux proofs on the actual candidate merge before slice 5. Keep the existing
startup and activation gates. The switch composition must prove the attachment routing it serves.
The pinned local create cut excludes peer assignees and reserved labels. A proof on that cut cannot
qualify another create branch.

| Piece | Scope and dependency | Evidence owed |
| --- | --- | --- |
| Publication and settlement | Qualify the inactive storage path and its handoff first. Publish one file at a time under deletion and object exclusion, then commit task state, ordered names, registrations, references and key result in one unit. | Check write admission, exclusion lifetime and race-safe revision and name checks. Inject refusal after publication and after registration starts. Compare durable state before and after, including old title, revision, references, bytes and key result. Confirm sweep of only newly unnamed objects and keep a protected committed or deduplicated object as a control. Reconcile unknown settlement separately. |
| Attachment read command | The inactive client can proceed independently over the existing typed read operation. Hosted joined proof needs the admitted read route and a synthetic import. | Retrieve exact bytes from a new and an imported reference with the same command. Verify empty and chunked maximum replies, stored basename addressability, scope and refusal behavior. |
| Ordinary source admission | Require the signed publication interface and passing settlement repair reviews before admitting the ordinary route. Enforce the signed authority, replay, regular-file and protected-root requirements on the served router. Keep clipboard routing separate. | Prove both owner routes, refusals before I/O, object-bound protection under replacement, replay and mismatch without source I/O, mixed-list refusal and preserved append collisions. |
| Clipboard naming | Use the existing session-owned clipboard producer and transfer admission. | Across daemon restart prove distinct names and exact old and new bytes, including a collision control for exclusive creation. |
| Resource evidence | Use the inactive publication path and synthetic boundary and realistic multi-file and concurrent workloads including two simultaneous 256 MiB requests. | Record per-file and workload sizes, concurrency, resident memory, disk use, unpublished and unreferenced bytes, publication and commit duration and scoped refusal effects. Measure peak scratch use and memory at the entry and byte boundaries before switch qualification. |

##### Named hosted parity vectors

Names in the right column are acceptance vector IDs. Bind each to exact hosted test selectors and results before replacing any matching protocol 2 case in `crates/orch-cli/tests/task_attach.rs`.

| Legacy case | Hosted vector and required witness |
| --- | --- |
| `an_absolute_existing_file_is_copied_and_referenced_by_the_task` | **attach-absolute-bytes**. Check the attachment name in create and show. Independently assert the name stored on the durable task and on its durable reference. Check exact binary bytes through the read command and the durable reference, and verify the source bytes are unchanged. |
| `several_comma_separated_paths_are_all_attached_in_order` | **attach-cli-cwd-order**. Mix absolute and relative sources with whitespace and empty entries, and run the CLI away from the project root with distinguishable bytes. Check the order and bytes through the CLI. Independently check the ordered names on the durable task, match each by name to its durable reference, and assert exact bytes through each corresponding reference. An ordinary file named `.png` can contain arbitrary bytes. |
| `a_missing_file_fails_with_exit_2_and_creates_no_task` | **attach-missing-atomic**. A valid source followed by a missing one returns exit 2 with the existing missing-file diagnostic, naming the source. Check no task or reference and no leaked publication or staging custody. |
| `a_directory_source_fails_with_exit_2_without_saving_or_copying_anything` | **attach-directory-atomic**. A valid source followed by a directory returns exit 2 and names the refused source, with no task or reference and no leaked publication or staging custody. |
| `duplicate_basenames_fail_with_exit_2_without_saving_or_overwriting_files` | **attach-duplicate-basename**. Keep exit 2, basename diagnostic, no task or reference, both original sources intact, and no leaked publication or staging custody. |
| `case_variant_basenames_fail_with_exit_2_without_saving_or_copying_anything` | **attach-case-duplicate-basename**. Keep exit 2 and the duplicate diagnostic including both supplied paths. Check unchanged sources, no task or reference and no leaked publication or staging custody. |
| `a_fifo_source_is_rejected_with_exit_2_without_waiting_for_a_writer` | **attach-fifo-no-wait**. Keep exit 2 and the source diagnostic within the five-second bound with no FIFO writer. Check no task or reference and no leaked publication or staging custody. |
| `an_append_collision_returns_exit_2_and_preserves_cli_visible_task_and_bytes` | **attach-append-collision**. Use the admitted task append operation with a simultaneous title change. Require the existing collision diagnostic (`Attachment already exists: same.txt`) and the refusal classification equivalent to exit 2. Check unchanged CLI-visible task, durable revision and references, and original bytes. |
| `without_attach_the_task_has_no_attachments_field` | **attach-omitted-json**. Keep the attachments field absent from CLI create JSON. |

For every refusal, collect successful pre/post observations of the task, references and applicable
object and staging custody. Fail the proof if any required inspection fails. The missing legacy
attachment directory is insufficient evidence of no joined publication. Keep all nine legacy cases
until all nine exact hosted selectors and successful results are recorded. Retire the legacy cases
separately from the switch.

Also require these hosted vectors.

- **attach-mcp-project-root** proves the owner MCP route with relative and absolute entries,
  ignored empty entries, the existing UTF-8 refusal, exact bytes and order. Run MCP away from the
  selected project root.
- **attach-owner-and-private-sources** proves served-router owner CLI and MCP success, plain
  task-create and authorized read controls, and refusals for task-bound, worker, unauthenticated,
  mismatched or wrong-project and read-only sessions. Include a lease-valid task with owner-like
  attribution and check that the MCP allowlist stays narrow. Use an independent access counter or
  equivalent witness to prove rejection before source access. For refused private or nonregular
  objects prove zero byte reads independently. Cover direct and normalized paths, ancestor and final
  symlinks, hard links, bind and mount aliases, magic links, ambiguous and unprovable resolution,
  the regular and nonregular matrix, and bounded final-name and ancestor replacement. Include an
  eligible ordinary file and an eligible symlink as positive controls.
- **attach-key-replay** proves both a recorded result and a committed outcome without a retained
  body before source access. Exercise each outcome after source removal and below the disk floor.
  Prove changed-body refusal after removal and concurrent delivery in the same replay domain.
  Observe handoff and repeated preflight, final transaction checks and one durable outcome.
  Independently assert zero source I/O and zero new publications for each replay outcome and for
  mismatch. Observe final settlement separately from preflight.
- **attach-size-and-rollback** proves empty files, 64 MiB per file and 256 MiB per request inclusive.
  Accept four 64 MiB files. Refuse one extra byte in a fifth file even when the first four share
  content under distinct names. Test each limit at opening and during reads, including growth
  across each boundary by one byte. Count bytes before deduplication. Assert both limits in each
  size error and independent evidence of atomic refusal. Prove bounded concurrent publication. Cover cancellation and disk-floor admission, later-file and
  registration failure, atomic refusal and eventual sweep. Include an independent committed or
  deduplicated object control, and an append collision against a durable reference absent from the
  task projection.
- **attach-read-new-and-imported** proves the same command retrieves exact bytes including empty
  and chunked maximum results, project and principal isolation, valid single-name addressability for
  new and supported imported names, and absent, invalid-name and damaged-object refusals. Inspect
  charge and integrity handling and prove reads work without legacy file fallback.
- **attach-clipboard-restart** proves successful settlement and no fallback for invalid, wrong-purpose,
  foreign, absent, consumed and applicable expiry cases. Include a lookup miss inside the reserved
  namespace, aliases into protected staging and transfer roots, mixed and ambiguous lists, and an
  ordinary file with a PNG suffix and arbitrary bytes. Across restart prove distinct names and
  preserved original and new bytes.

Hosted joined fixtures use only invented temporary projects, private homes, data directories and
sockets, and a fake agent program. First joined execution is in authorized hosted CI and recorded as
“not run locally.” Stop for a separate decision if implementation needs a new operation, wire
shape, schema, migration, upload path or permission.

### T28: Codex lifecycle usage accounting (#887)

1. A single documentation writer records [ADR 0033](../decisions/0033-codex-lifecycle-usage.md)
   first and then the [Adapter amendment](../TRAITS-FROZEN.md#amendment-6--usage-from-silent-codex-records-t28),
   [architecture](../ARCHITECTURE.md#planned-for-t28-local-codex-lifecycle-usage) and this plan.
   Obtain review and land the contract before code.
2. After written admission, one producer integrates the legacy change and both independently prepared test
   patches (collector and retry). Own `crates/orch-core/src/{adapter,usage,lib}.rs`,
   `crates/orch-infra/src/adapters/codex.rs`, `crates/orch-infra/tests/adapter_codex.rs`,
   `crates/orch-engine/src/orchestrator/{collect,dispatch,daemon}.rs`,
   `crates/orch-engine/src/orchestrator/tests/{collector_publication,token_eco}.rs`,
   `crates/orch-engine/src/orchestrator/collect/tap_bound_tests.rs` and
   `crates/orch-engine/tests/usage.rs`. Keep the collector clock barrier.
   Keep the single-caller guard in `crates/orch-engine/tests/token_eco_preparation.rs` aligned
   with the reviewed preparation call. Add one permanent test in `crates/orch-cli/src/logs.rs`
   for TV-1. Feed the repeated failure’s persisted diagnostic fixture through the production
   renderer and compare its single rendered diagnostic with the fixed-clock baseline. Verify
   legacy tokens and terminal behavior alongside the persistence proof. Keep production CLI
   behavior and the dependency direction unchanged.
3. Freeze the implementation for independent code and security reviews in parallel. The lead checks both
   verdicts and resolves findings before acceptance. Qualify the admitted tree on Linux. The legacy vectors
   and mutation controls below are focused work. Normal Linux merge and changed-test qualification applies
   before publication and landing.
4. Record OB-1 separately. T28 acceptance requires the landed implementation and accepted Linux evidence,
   including OB-1.
   [#123](https://github.com/yuxhuang/r-orch/issues/123) retains its existing scope, expectations and evidence.

Wire the feed through prepared dispatch and daemon launch into the legacy collector's usage seed. The collector
takes the coalesced fields before observing a yielded event and makes exactly one final accounting drain
on every exit once observation begins, then publishes once to its installed observer. This keeps the
same event-to-event behavior, including across read and persistence errors. The collection path without a usage
seed stays unchanged. The release target concerns the local accounting path. E1 (framing losses) and E2
(nested carrier divergence) remain separate. E3 (shutdown discards a yielded event) limits accounting to
the prefix before that event, including preceding suppressed records. No whole-stream, durable, or parent-gate
credit follows from this work in isolation.

| Linux proof | Required result |
|---|---|
| TV-1, TV-1b, TV-4 | For failure 3, silent start 8 and the same suppressed failure 3, end on each prefix and observe 3 → 8 → 3. Include start-only EOF and nonzero exit, EOF after 8 following a previous report, and a long sequence of suppressed repeats with both start kinds. For legacy truncation followed by EOF, follow failure 3 and silent start 8 with an oversized JSON line that truncates inside a string and ends at EOF. At a fixed clock, require the baseline fallback `Output` with identical fragment bytes and position, and verify it leaves the prior usage of 8 intact. Persist and render one diagnostic for the repeated failure and retain its legacy tokens and terminal behavior. |
| TV-5, TV-5b, TV-5c, TV-6, TV-7 | Test a real baseline correction separately. Model-only, partial and explicit zero updates preserve unrelated fields. A repeat with a valid model can restore it after a start. Reject empty, invalid, nested-only and unsupported input, including blank and control-character models. An emitted nested carrier keeps its existing behavior. Its suppressed twin contributes no nested usage. |
| TV-8, TV-9 | Under a fixed clock, compare Codex `execute` and `execute_observing` with the admitted baseline across the fixture corpus. Require equal emitted item bytes, order, errors, tokens, kinds and terminal behavior. Check default delegation for other registered adapters and an empty feed. |
| TV-2, TV-10 | Match the stored event and event tap sequences, including order and sequence numbers. Compare the same latest 50 retry events with the oldest sentinel still selected, then compare rendered Normal and Eco retry prompts byte for byte. Neither prompt includes the synthetic model. Peer replay and UI rendering are not directly exercised by these checks. |
| TV-3, TV-11, TV-13, TV-14 | Prove that processing a yielded event finishes before the parser advances and that pending data drains before event observation. At EOF, failed exit, shutdown, cancellation, read error and persistence error, check one usage publication with the correct consumed prefix and the baseline terminal outcome. Under controlled time, starts leave the stall deadline, progress, event writes and state saves unchanged. |
| TV-12 and metadata limit | Coalesce many starts into one pending delta, preserve absent counters and CLI version, and clear after drain. Exercise 65,536 bytes and one byte over at the feed validation boundary, including byte length for multibyte text. Exercise these bounds directly in the feed, independently of the legacy truncation fixture. |

Run all seven mutation controls against the admitted tree. Record the named check and failure that
distinguishes each mutant. If a selected mutation is equivalent, explain why it cannot change behavior.
Retain the legacy baseline and rejected event-emitting candidate results separately from harness errors.
The baseline must expose the missing observation at the start-only cutoff. The rejected candidate must
expose event and consumer changes. Preserve named tests and results separately for legacy and v2.

| Control | Mutation | Required discriminator |
|---|---|---|
| M-a | Drain only at exit. | TV-14, silent start 8 then emitted failure 3 then EOF. Correct terminal input is 3. The late drain yields 8. |
| M-b | Drain after observing the emitted event. | TV-14. The reversed order yields 8 instead of 3. |
| M-c | Feed the nested `event.data.raw` of a suppressed repeat. | Keep ordinary TV-7 and add this order. Emit an `item.completed` carrying a nested item of type `error` with input 9, observe a silent start with input 8, then suppress the identical nested repeat and end at EOF. Require one emission and terminal input 8. The nested raw item looks like a top-level error to the usage fold, so feeding it would yield 9. |
| M-d | Emit a start as `Output`. | TV-1 and TV-8. An extra emitted item breaks baseline emission equality. |
| M-e | Refresh `last_event_at` when draining. | TV-3. A silent start leaves the activity timestamp at the last emitted event and the original stall deadline intact. |
| M-f | Clear fields the drained delta did not supply. | TV-12. A model-only delta must retain prior counters and CLI version. |
| M-g | Bypass default delegation to `execute`. | TV-9. Verify one call to `execute` and preservation of its handle or error with an empty feed. |

#### OB-1: v2 launch and terminal proof

Verify the separately admitted v2 path from the container launch
(`crates/orch-engine/src/container.rs`) through pending and supervised handles into the lifecycle v2
coordinator (`crates/orch-engine/src/orchestrator/lifecycle_v2/coordinator.rs`). Show that the feed follows
the real launch path and drains before each event observation without read-ahead. Once observation begins,
require exactly one final accounting drain on every exit and capture the consumed usage prefix after that
drain in the test evidence. Include normal completion, read and persistence errors, cancellation, shutdown
and stall. Compare each case with the pinned baseline's return, event order, custody and finish behavior.

| Exit case | Required proof |
|---|---|
| Authorized completion | Transfer the drained usage once into the existing finish record submitted by the coordinator. Preserve the baseline finish submission behavior. |
| Direct collector push error | Force `collector.push(event.clone())` to fail after observation. The final drain must occur once, and the recorded prefix must include metadata from the already-observed event and preceding suppressed records. Preserve the direct `CounterExhausted` return, event order and custody, with zero finish submissions and no substitute publication. |
| Stop wins at reap | Consume failure 3 and silent start 8 before a stop wins at the post-reap authority check. Record one final drain and input 8 for that consumed prefix. Preserve the stop return, event order and custody, including the running row and exact lease for restart. Require zero finish submissions and no substitute publication. |
| Stop wins at confirmation | Use the same failure and silent start before a stop wins during completion confirmation. Require input 8 and one final drain, the baseline confirmation error, event order and custody, including the running row and exact lease for restart. Require zero finish submissions and no substitute publication. |

Every other finish refusal after observation also requires zero finish submissions and no substitute
publication. Draining usage grants no authority to finish, release a lease or change an existing return.
With paused time, silent records must leave the existing stall deadline unchanged. Legacy collector tests
and standalone feed tests qualify their own paths. OB-1 requires v2 coordinator evidence for T28.
Keep framing and durable finish qualification in their own scopes.

Discard the private delta to roll back the draft. Reverting a landed implementation restores the previous
observation path with no schema or wire migration.

### Security review and red-team findings (T6)

Each finding of T6's two reviews gets a row here when its correction lands; the requirement rows carry the
substance. Findings of the earlier independent review are the spec rows that name it as their source.

| Finding | Answer | Where |
|---|---|---|
| Security S2, blocking: an imported run id became the event file's name, and other source-supplied names could select files | Accepted, and widened to every name, id and path from outside the daemon, to the pointer file and the project record, and to process and branch facts read from a source. Modified in two places, both put to the owner as AP14: the 1.0 workspace layout `workspaces/<task id>` is kept, with the id checked and links refused; and what a restore does about the processes its backup records (R100), which the re-review's condition S2-C2 then narrowed to a refusal and a report, never a signal | Spec R101 to R108, R41, R99, "Filesystem names", "Import rules", the backup layout in "Data directory", AP14; ADR 0017 decision 20; T9, T11, T12, T13, T16, T21, T23, T24 |
| Security S1, blocking: the import bounds limited a file's bytes and nothing inside it (depth, alias and merge expansion, tags), and an export file had no validation contract at all | Accepted. Every 1.0 document is measured before anything is built from it, with 1.0's own reader's limits where it has them, so aliases and merge keys keep working; archive import verifies the layout and hashes before restore under the 2026-12-24 owner decision. Modified in one place, put to the owner as AP15: three rules are stricter than 1.0's reader for a document edited by hand (tags refused, depth 64, expanded bytes 4 MiB). The legacy source is checked before the first write. Archive layout, hash and destination preflight refusals publish nothing. Once the restore marker stands, R115 and R138 govern recovery | Spec R109 to R116, R65 to R67, R80, facts F12 and F13, "Import bounds" with its vectors, "Import rules", AP15; ADR 0017 decisions 19 and 21; T21, T23 |
| Security S2 re-review, finding S2-R1, blocking: with the kept layout `workspaces/<task id>`, the ids `tsk_Case` and `tsk_case` are two rows with two leases and, on a filesystem that folds case, one workspace and one branch, so one task read another's files and its cleanup would have removed them | Accepted. The layout and every id are kept, and nothing is lower-cased or rewritten. No two tasks of a project may have ids that differ only in ASCII case, by one rule on every platform, kept by the schema; an import and a restore refuse such a pair, and a workspace that the tasks they bring may not own, before they publish anything; and before every use a listing must hold the directory or the branch under exactly the task's name, so nothing is adopted or deleted through another spelling. The listing rule covers branches. Under the 2026-12-24 owner decision, archive import uses the restore workspace checks and confirmation. The compatibility cost and the alternative of hash-named workspaces go to the owner as the fourth point of AP14 | Spec R117, R118, R104, R106, R108, R65, fact F14, "Filesystem names" (workspace ownership and its vectors), "Import rules", "Import bounds", difference 7 of "Schema for 1.1", AP14; ADR 0017 decision 20; T8, T9, T12, T13, T21, T23 |
| Red team I1, blocking: a 1.0 run still at work at the import, on this machine or on a peer, was closed and its task sent out again | Accepted, modified. The import and its dry run refuse and name each local entry whose process exists and every remote entry, whatever the peer registry says. Modified: the check only asks whether the pid's process or its process group exists and nothing is signalled or stopped, because a 1.0 entry has no start time; the owner names a run that has ended. This replaces the second point of AP14 as S2's correction left it | Spec R119, R120, R65, R69, fact F15, "Import rules", AP14, O3; ADR 0017 decision 22; T13, T21 |
| Red team I2, major: nothing stops or detects a 1.0 daemon on the stale files after the import; the way back loses value with time and the 1.0 binary may be gone | Modified. (a) accepted as detection: the import keeps size and hash, a 1.1 start refuses on a change, the owner accepts by an option; no `--replace` and no modification time, which a copy changes. (b) accepted as documentation. (c), a 1.0.1 that refuses, rejected for this goal and put to the owner | Spec R121, R136, AP16; ADR decision 22; T21, T22, T24, T26 |
| Red team I3, major: an index entry and its file differing in content was unspecified | Accepted: the file wins, the index gives order and membership, and both new classes are reported | Spec R122, R65, fact F16, "Import rules"; T21 |
| Red team I4, major: hard stops with no override, repaired only in the copy kept for the way back | Modified. Accepted: every class says whether the import stops, an unreadable document stops, and the notes say to keep the 1.0 binary and an untouched copy. Rejected for 1.1: an option that skips or sets aside a file; put to the owner as AP17 | Spec R123, R136, "Import problem classes", AP17; T21, T26 |
| Red team I5, major: no backup before a migration | Accepted: the daemon copies and checks the database before every pending migration. Scheduled backups stay out of 1.1; the two are now told apart | Spec R124, R21, AP9, "`orch db` commands"; ADR decision 7; T9, T23 |
| Red team I6, minor: a stop between "finished" and the pointer write wedged 1.1 | Accepted: running the import again writes the missing pointer | Spec R125; T21, T23 |
| Red team W1, major: the 20 ms bound left out commit and checkpoint, and automatic checkpointing was unspecified | Accepted: no checkpoint on the writer, a second connection for it, a ceiling on the log with long reads interrupted, a metric for commit time, and the lanes stated as an order with measured budgets | Spec R26, R126, R127, "Writer lanes", "Maintenance jobs"; ADR decisions 9 and 23; T9, T10, T15 |
| Red team W2, major: the fallback was chosen before the cause was known | Accepted at first as a recommendation to diagnose at the same budget. The owner then decided otherwise at AP13: revise the workload and the budget and measure anew, with the fallback if the revised budget is missed. The first run's FAIL is kept, and no number of the revised budget is accepted yet | Spec R5, R63, AP13, "Writer lanes", "Event measurement"; ADR decision 12; T4b, T16 |
| Red team W3, major: no failure policy for the writer; results held in memory were lost on a restart | Accepted, modified: failure classes with retry or a failed writer, and a spool file for each finish. The failed writer is reported from memory, since the attention queue needs the writer | Spec R128, R129, R41, R51, "Writer lanes", AP18; ADR decision 23; T10, T12, T13 |
| Red team W4, minor: the lane waits did not add up with 24 runs of events | Accepted: the waiting batches of all runs share one transaction | Spec R26, "Writer lanes"; T16 |
| Red team W5, minor: AP8 cited a cascade figure that deliverable D does not hold | Accepted: the citation is removed and the count is a task | Spec AP8; T4c |
| Security S2 re-review, condition S2-C2: a pid and a start time in a backup do not show who wrote it | Accepted: a restore never signals a process because a backup records it; `--stop-runs` covers the replaced state only | Spec R100, AP14, "`orch db` commands"; ADR decision 20; T23 |
| Security S3, major: `orch db query` could read every table | Accepted: fixed views, its own connection, an authorizer that denies by default, limits | Spec R74, R130, "Diagnostic views", AP19; ADR decision 24; T10, T22 |
| Security S4, major: a backup destination outside the private directory | Accepted: the option is removed and modes are fixed. A destination outside is put to the owner as the alternative of AP19 | Spec R75, R136, AP19; ADR decision 24; T23 |
| Security S5, major: attention items had no rule for agent text or for the action offered | Accepted: no outside text in a 1.1 item, fixed remedy text, and the rule a later kind must meet | Spec R81, R131; ADR decision 25; T19 |
| Security S6, major: no reuse of a numeric epoch did not follow from the clock | Accepted, and settled by the owner's answer to AP11: lineage beside the counter on every lease-bound call, gate line 9 amended, the clock floor withdrawn | Spec R77, R132, AP11, gate line G9; ADR decision 16; T12, T23 |
| Security S7, major: `orch init` and other paths could turn `preapproval` on in agent context | Accepted, following the owner's answer to AP5: the paths are named, and none works in agent context | Spec R133, R93; ADR decision 25; T18, T23, T24 |
| Security S8, minor: request keys had no rule for credential operations and no isolation tests | Accepted | Spec R134, "Request keys"; T17 |

The two closure reviews read the answers above at the frozen head `55188964` and both passed with conditions. Their conditions, and one from the review of the lease prototype's corrections:

| Condition | Answer | Where |
|---|---|---|
| Security C1 (S6), medium: R36 let a finish of an earlier lineage change its run's row while R132 refused it | Accepted. An earlier lineage is refused and changes no row of any table; a stale epoch of the current lineage still changes its own run's row, and only the daemon's supervisor calls it. A test compares every row before and after | Spec R36, R132, R41, R129, the finish row of "Transactions and intents"; ADR decision 16; T12 |
| Security C2 (S2-R1), medium: adopting a workspace at a task's exact name assumes the backup is this project's own | The 2026-11-21 answer chose neither option because the row recommended neither. On 2026-12-23 the owner chose trust with a listing, disclosure and R78 confirmation. T23 still owes the synthetic proof | Spec AP14, R117, "Filesystem names"; ADR decision 20; T23 |
| Security N1, low: three places still said a restore acts on a backup's process records | Accepted: they now say refusal and report only, and the workspace question is stated apart | Spec AP14, "Constraints", "Filesystem names"; this table; ADR decision 20 |
| Red team W2-R1 (its condition C1), major: a 12 s cell with automatic checkpointing off contains no checkpoint | Accepted, and carried into the method the owner directed: every repetition is 660 s and holds two timer checkpoints by the production rule, one cell starts with 64 MiB of backlog, and the claims around each checkpoint are reported and judged apart | Spec R63, "Event measurement", AP13; ADR decision 12; T4b |
| Red team W2-R2 (its condition C2), major: the task graph still encodes "build the fallback" | For the lead: this plan's T4b, T4c and T16 rows are what the graph must match before a product task is released. No graph change is made by this document | T4b, T4c, T16 |
| Red team condition C3: the command that installs 1.0 beside 1.1 must be shown to work | Carried as a recorded check; without it finding I4 goes back to the owner | Spec R136, AP17; T26 |
| Red team condition C4: R31's test settles F9 | Carried: if F9 is false, AP16's recommendation becomes the 1.0.1 alternative | Spec F9, AP16; T9 |
| Red team I1-R1, minor: the liveness check asked about the leader's pid alone | Accepted: the import also asks whether the recorded process group has a member, by the same test that delivers nothing | Spec R119, R105, F17, "Import rules"; ADR decision 22; T21 |
| Red team W1-R2, minor: a trigger on the length of the log's file latches | Accepted: every rule acts on the backlog, the frames not yet checkpointed, and the file's length is only shown | Spec R126, R127, "Writer lanes", "Maintenance jobs"; ADR decision 23; T10, T15 |
| Red team W3-R1, minor: a failed spool write and an idle writer were unspecified | Accepted: an unspooled finish is kept, retried and reported, and subject to pre-sync loss on stop or crash before sync or commit; the 60 s counts one transaction being retried | Spec R128, R129, AP18; ADR decision 23; T10, T12 |
| Lease prototype corrections review, N1: a waiting period after a restore works only where a holder stops itself | Accepted: 1.1 has no such holder (AP12, answered), so R100's refusal while a recorded process lives is the only ground for sending a restored task out again | Spec R100, AP12; ADR decision 16; T23 |

Four independent reviews read revision `196f9087` on 2026-11-21 (security, red team, resilience, facts), and
each passed with conditions. A challenge of the method's machine-readable draft, read against the same
revision, found the method not ready. The owner then ruled on what a miss selects and allowed the
corrections below to be written in one pass; that word accepts none of them. Each row says what this
revision does with a finding, and none is closed by it. The ids in the tables of this section are each
review's own. An O with a number that is named with the red team is an item of its review of `196f9087`
and is not the spec's open point of the same name.

| Finding | Answer | Where |
|---|---|---|
| Method challenge MC1, red team O1 and P1, blocking: any miss selected the fallback, a miss with no events included | Accepted, by the owner's ruling of 2026-11-21, which amends the direction's sentence. Every miss is kept; only a miss attributable to events selects the fallback; a miss without events or on one platform alone selects no event path and goes back to the owner. Modified: the red team's test (C0 of the same block must pass) and its added cell are not adopted, and no test of cause is added. Three readings where the ruling's words stop are marked as this spec's, and so is the step that comes from "The host" (see the next table) | Spec R63, "What a miss selects", AP13, record E of "Owner's answers", G7; ADR decision 12; T4b |
| Method challenge MC2, blocking: what completes a checkpoint for the timer was not said, and calls of the size rule can leave no timer checkpoint in 660 s | Accepted. A call has a recorded outcome, and any call that succeeded moves the timer. Incomplete coverage is a result of its own with a reason, never a pass, a miss or evidence about events. Modified: the coverage rule is unchanged, so a valid run of the production rule can be incomplete; changing it needs a new reviewed revision | Spec R137, "Checkpoints in every repetition"; T10, T15, T4b |
| Method challenge MC3, red team P4, blocking: no total verdict; a miss on one platform with the other unrun had two answers | Accepted. One rule, four axes, a headline by a fixed order and one exit for each; a miss with an absent platform is `FAIL, INCOMPLETE`; a recorded wrong outcome and an absent record are kept apart | Spec "The verdict" and its table of cases; T4b |
| Method challenge MC8, red team O2 and P2, resilience F4, major: "a busy machine is valid" against ADR 0013 decision 22, and no platform class | Accepted. The method follows decisions 21 and 22: the lease held exclusively, the host sampled, a rule for idle written before the run. A met budget on a host that was not idle is no pass, and a miss there stands and selects no path. Platform classes are defined. The limits and the classes are proposals | Spec "The host", "Platforms and limits", R63; ADR decision 12; T4b |
| Red team O4 and P3, minor: B24 was said to meet the timer checkpoints | Accepted. The purpose no longer says so; the overlap is counted for every checkpoint call and a zero is written as zero; nothing is arranged | Spec "Cells", "What is reported about overlap" |
| Resilience F1, major: a restore had no defined state when stopped | Accepted. Staging, a synced marker, a fixed order of renames, `--continue` and `--abandon`, a refusal to start while the marker exists, free space that counts the backup, and tests that stop at every step | Spec R138, "How a restore replaces the state", "Data directory"; ADR decision 16; T23 |
| Resilience F2, major: the bounded shutdown of O5 and D4 was in no requirement | Accepted. An order, a bound with proposed times, and queued events committed or left as a gap from a spooled record | Spec R139, "Stopping", "Data directory"; ADR decision 23; T15, T16 |
| Resilience F3, major: only the writer's failures had a class | Accepted. Corruption on any connection fails the writer; other failures are counted where they occur; failing checkpoints and a backlog that stays are reported. The counts and times are proposals | Spec R140, "When another connection fails"; ADR decision 23; T10, T15 |
| Facts F1, moderate: the first run was said to hold no checkpoint | Accepted. It ran with `wal_autocheckpoint = 1000`, inside the writer's commits, which is not this spec's rule | Spec "Checkpoints in every repetition" |
| Facts F2 and F4, minor: the summaries of what the owner holds left out T4c's use of the live copy; the lane numbers were called the owner's | Accepted | Spec "Requirements", "Owner's answers"; this plan's T4c, T7 and "Open questions"; ADR status lines |

Carried, and not answered by this revision: the method challenge MC4 to MC7 and MC9 and the harness's
part of MC8, which are the performance engineer's and stand before any measurement; of the red team's
review of `196f9087`, its items O3 (what the small windows and the burst demand, for the owner), O6 (a
drain before the import and work that left the process group), O7 (the task graph), O8 (the spool removed
before its commit is synced) and O9 (a long export under load), none of which is the spec's open point of
the same name; resilience F5 and F6; the security review's C2 (the fifth point of AP14) and its
conditions before publication and before the product; facts F3, which is the publisher's.

Five independent reviews then read revision `a914e78` on 2026-11-21 (method, resilience, security, facts,
red team). The method review blocked it and the other four passed it with conditions. The table below is
this revision's answer to each condition. None is closed by it. When it was written no independent review had
read that revision; five have read it since (below). The answer D1 requires a re-review at the exact head before the spec is approved, and every
condition above and below stays open until that review closes it.

| Finding at `a914e78` | Answer | Where |
|---|---|---|
| Method MC3 and red team P4, blocking: the ordered steps of "What a miss selects" had no guard for a defect. A diagnostic that stores an event twice, beside valid C24 misses on both platforms in a complete data set, reached the fallback at step 5 although the verdict says that a defect is fixed before any performance result is used | Accepted. A data set must be eligible before any step is read: correctness `ok` everywhere, no required repetition invalid or without its backend, settings, timing check or platform class, and coverage complete. Otherwise no path, with the verdict's headline and exit unchanged and every miss and axis kept. Three mixed cases are in the table of cases. No defect is renamed incomplete and no miss is left out | Spec R63, "The verdict", "What a miss selects"; ADR decision 12; T4b |
| Method MC1 and red team R1, major: "one platform alone" is judged by cell, so two different misses, one on each platform, select the fallback; and the text said that every reading sends more to the owner, which is false for this one | Accepted as the review's second option. At that revision the cell reading stayed as a proposal, the false sentence was removed, and the case (a claim at 230 ms in a checkpoint window on macOS, an event over 5,000 ms on Linux) and the limit reading were set beside it for the owner. The owner has since chosen the limit reading, called the kind reading in the record (2026-11-21; the table after this one), and the cell reading is not adopted. No cell is added, and no cause is claimed. Technical attribution stays open | Spec "What a miss selects", AP13, record F of "Owner's answers" |
| Facts N1, minor: step 4 of those steps is not a reading of the ruling | Accepted. The text says four things are not the ruling's words and that step 4 comes from "The host" | Spec "What a miss selects" |
| Method MC2 and red team R2, major: only the diagnostic was named as exposed to a size call that moves the timer, and nothing said what follows an incomplete data set | Accepted for the text. C24, H32 and B24 are named as exposed; an incomplete data set selects no path, and a new one needs the owner's direction or an approved revision of the method, never a repeat of the unchanged method. Not done: no call is forced, no repetition lengthened, no other call credited, no cell or count changed, nothing measured. Whether the method can complete stays open and is the performance engineer's | Spec "Checkpoints in every repetition", "The verdict", "Diagnostics" |
| Resilience N1, major: the marker was created and rewritten in place, so a stop between its creation and its write, or during the change of direction, left a marker that neither command could read | Accepted. Every version is published whole by a temporary file, a sync, a rename and a directory sync; a temporary file is scratch; a marker that fails its check fails closed with a manual recovery that the RUNBOOK is to give; stops at each step of the publication are tested | Spec R138, "How a restore replaces the state", "Data directory"; ADR decision 16; T23, T26 |
| Resilience N2 and N3, minor: one directory of two was synced after a rename and the `pre-restore` directory was never created; an abandonment after the staging directory was gone had nowhere to put a part | Accepted. The directory is created and synced before the marker and both directories are synced after each rename. Once the staging directory is gone the restore is complete: `--abandon` is refused and `--continue` performs the read-only check, temporary marker cleanup and marker removal in the current R138 order. That refusal was later cut down to the direction `forward` (the table for `3c50293` below) | Spec R138, "How a restore replaces the state"; T23 |
| Security S-R1381, medium: a continuation told what was left from where the staged part lay, so with an old `-wal` and no staged one a stop after the database was moved out could end with the new database beside the old log | Accepted. The marker lists, for seven fixed members, which the replaced state holds and which the staged state holds. Every replaced member is moved out before any staged member is moved in, on a continuation too. The absence of a member that was never staged means nothing. The layout, the lineage, the generation and the ended leases are checked before the marker is removed, and a layout the steps cannot have left keeps the marker and is refused. The last check was later changed to read files only (the table for `3c50293` below). This is a gap in the contract; no shipped code exists and no replay of an old log was shown | Spec R138, "How a restore replaces the state"; ADR decision 16; T23 |
| Resilience N4 and N5, minor: nothing said that events have numbers before they commit, the stop record could be removed before its gap row was synced, and a second stop could overwrite the first record | Accepted. Events are numbered at handover; a start continues above everything committed and recorded; the record is published whole and merged, and is removed only when its gap rows are durable. The same rule for a finish file is item O8 of the red team's review of `196f9087` and stays open | Spec R61, R139, "Stopping", "Data directory"; ADR decision 23; T15, T16 |
| Resilience N6, a note: a service manager's kill time must exceed the stop's bound | Carried as a duty of the RUNBOOK (T26). No service manager's default is stated, since none was checked, and the RUNBOOK is not edited by this revision | Spec "Stopping"; ADR "Consequences" |
| Resilience N7 and red team R3, minor: "idle" sees load and build processes only | Accepted as a stated limit. The record says so in words; recording the scratch device's write activity is the performance engineer's to declare. No sample, limit or harness change is made here | Spec "The host" |
| Facts N2 and N3, minor: "about ten minutes later"; the 1 s and the 4 KiB were not labelled, and the list of proposals left out the new names and the verdict's names and exits | Accepted. The time reads "recorded 14:07 UTC"; both numbers are labelled; the list below is extended | Spec record E, R137, "How a restore replaces the state", "The verdict"; this plan's "Open questions" |

Kept as the reviews of `a914e78` left them, and changed by nothing here: resilience F3 (R140) and F4 (the
idle-host rule) and the normative part of MC8; facts F1, F2 and F4; the security review's closures for
R101 to R134. Not answered here and still open: the technical question of what shows that a miss is
attributable to events; whether the method can reach checkpoint coverage; MC4 to MC7, MC9 and the
harness's part of MC8; and everything listed as carried above.

Five independent reviews read the revision that followed, `3c50293`, on 2026-11-21, and each passed it
with conditions. Two of the red team's conditions were choices for the owner, and the owner answered both
on 2026-11-21 (the spec's record F). The revision that carries this paragraph writes those two answers
into the spec, this plan and ADR 0017, and changes nothing else.

| Put to the owner from the review of `3c50293` | The owner's answer, 2026-11-21 | Where |
|---|---|---|
| Red team L1: step 3 judged "one platform alone" by cell, as a proposal, so merging the text would have chosen the cell reading without an answer. The case: on macOS a C24 claim at 230 ms in a checkpoint window, on Linux a C24 event older than 5,000 ms | "kind reading is fine": a miss is shown by both platforms only when each missed the same kind of limit in the same population of the same cell. The case selects no path and goes back to the owner. The cell reading is not adopted | Spec R63, "What a miss selects" (step 3, the text under the steps, two rows of the cases), AP13, record F; ADR decision 12 |
| Red team D1, major: the rule that stops measurement after a miss was keyed on the headline `FAIL`, so a data set with a defect and a miss, whose headline is `CORRECTNESS_DEFECT`, could be followed by a data set that fixes the defect without the owner's word | "ask first": after a data set in which a mandatory repetition that is `valid` or `host_not_idle` has missed, no further data set is started without the owner's word, whatever the headline, a data set that only fixes a defect included. No exception | Spec R63, "The verdict" (the rule and the three rows of what may follow a data set), AP13, record F; ADR decision 12 |

The two answers choose two rules. They accept no number, limit, proxy for cause, eligibility rule, method
or result, and they permit no measurement. When that revision was written no independent review had read
the text that states them, so it closed neither condition. The five reviews of `d2fe9b0` read that text
afterwards (below); what each left is its own to say, and this plan records neither condition as closed.
The other conditions of the reviews of `3c50293` are not answered by this revision and stay open as those
reviews left them: resilience N8 to N12 (a stop inside the restore's last check, the end of an
abandonment, on which the security review left a note too, the numbering claim, the order of the gap
range, the durability of the marker and of the stop record), facts N4 (the attribution in R63) and the
notes on review status. Whether the same pass may
correct them was asked of the owner apart and is not part of these two answers.

The owner's answer to that came the same day (the spec's record G). The owner's words were "yes always",
to a question about corrections for review findings on the spec. The lead's record reads them as a
standing rule for these three documents: such corrections may be written without a new question each
time, and the result still comes to the owner as a pull request. It closes no finding. The revision that
first carried this paragraph, `d2fe9b0`, is a pass that the rule allows. The table is that revision's
answer to each condition that the reviews of `3c50293` left open. None was closed by it. When it was
written no independent review had read that revision or the one before it; five have read both since
(below).

| Finding at `3c50293` | Answer | Where |
|---|---|---|
| Resilience N8, major: the restore's last check opened the database, which makes a `-wal` and a `-shm`; a stop inside the check left them at a live name beside the new database, a layout that both commands refuse, so nothing could finish the restore | Accepted, by the review's first option. The check opens no database. The staged database is closed, the staging directory is looked at for anything but staged members, and the file alone is read once more to hold the new lineage, the new generation and no active lease, with its SHA-256 the same before and after; the marker holds that hash, and the last check compares the bytes at the live name with it. Nothing opens the live database while the marker stands, so the check leaves no file and is run again after a stop. The rule that refuses a `-wal` at a live name is unchanged. No way of opening a database without companions is relied on | Spec R138, "How a restore replaces the state" (steps 2, 3 and 5, the table of stops); ADR decision 16; T23 |
| Resilience N9, major, with the security review's note on the same case: an abandonment stopped after it had removed the staging directory was refused by `--abandon`, with a message that the restore was complete, and by `--continue`; and a part of the staging directory removed did not fit the table of places | Accepted. The refusal for a staging directory that is gone holds under `forward` only. Under `back`, `--abandon` first tests whether the abandonment has reached its end (every replaced member live, no other member live, `pre-restore` empty or absent), before the table of places and before any rule on the staging directory, and then only finishes the cleanup: eligible temporary markers and a root sync under the current R138 order, the rest of the staging directory unread, the `pre-restore` directory, the marker, each skipped when already done | Spec R138, "How a restore replaces the state" (the two commands, the table of stops); ADR decision 16; T23 |
| Resilience N10, minor: "No number of a run shall be given twice" does not hold for numbers lost with a killed daemon or with the power under `synchronous = NORMAL` | Accepted. The claim is cut down to numbers that are committed or recorded, and the loss is stated. No durable record of the numbers given is added, and nothing is closed: the loss stays open as an item of its own, under this finding's name (the table of `d2fe9b0` below says what was corrected in this row) | Spec R61, "Stopping" (the table); ADR decision 23 |
| Resilience N11, a nit: nothing said that the ranges of a stop are taken after the writer's last commit, so a gap row could cover an event that exists | Accepted, both ways the review offered. The ranges are taken once the writer has ended its last transaction and no event is given a number any more; and a start cuts each recorded range to the numbers that no committed event and no gap row holds | Spec R139, "Stopping"; ADR decision 23; T15, T16 |
| Resilience N12, minor: the marker and the stop record are synced by this program and not by SQLite, and on macOS a plain sync does not empty the drive's cache, so what was said of a stop held for a stop of the process only | Accepted as a stated limit, with the intended call named. The spec now says which promises are for a stop of the process and rest on no sync, and what a sync means on each platform for these files. It proves nothing about a loss of power: no such test exists, whether macOS accepts the full flush for a directory was not checked, and the outcomes after a loss of power are listed, among them one that a start does not recognise. The manual recovery stays a duty of T26 | Spec "What a sync promises", R138, R139; ADR decision 16 |
| Facts N4, moderate: in R63 the sentence "That is the owner's ruling" stood after the eligibility rule and so named a proposal as the ruling | Accepted. The attribution now follows the two sentences that state the ruling and names the owner's "1."; the eligibility rule is called this spec's proposal, on which the owner has not ruled. The rule itself is unchanged | Spec R63 |
| Red team D1, major: a data set with a defect and a miss could be followed by another without the owner's word | Accepted by the owner's answer of 2026-11-21, already written by the revision before this one and kept as it was: the rule reads the budget axis, has no exception for the fix of a defect, and has its three rows. Two questions about where a data set ends are named as not settled and are the owner's | Spec "The verdict", R63; ADR decision 12 |
| Facts' notes: the status of the reviews in these documents was true when written and goes stale; the ADR's short form of the eligibility rule left out three of its terms | Accepted. The status lines say which revision each review read; the ADR names the backend, the settings, the timing check and the platform class | Spec (the text under the title), this plan, ADR decision 12 |

Left for the owner or for a named owner by this revision, and chosen by nothing in it: the two
questions about where a data set ends (the owner's); whether a start should recognise members moved
with no marker after a loss of power (the spec states the limit and adds no check); which sync call
macOS accepts for a directory (deferred to the After 2.0 milestone, issue 181; the Linux behaviour stays with the
builder in T15, T16 and T23);
a durable record of the numbers given (an open item of its own, resilience N10 of `3c50293`, which no
other item closes); and when a finish file may be removed (item O8 of the red team's review of
`196f9087`).

Five independent reviews read revision `d2fe9b0` on 2026-11-21 (resilience, security, facts, method, red
team), with the changes of `e8e681e` and of `d2fe9b0` together, and each passed it with conditions. The
revision that carries this paragraph answers those of their conditions that are wording, in the table
below. It changes no rule, number, limit, method or step, and it closes nothing.

| Finding at `d2fe9b0` | Answer | Where |
|---|---|---|
| Resilience N14, minor: R61 and this plan counted the loss of event numbers that were given and neither committed nor recorded with "the red team's O6". That item of the red team's review of `196f9087` is the drain before an import and the work that left the process group, and nothing in it concerns event numbers, so closing it could have been read as closing the loss. The resilience review says that the error began in its own report on `3c50293` (N10) and was copied from there. O6 and O8 with no review named are also the spec's own open points, which the owner decided | Accepted. The tie is removed. The loss is an open item of its own, which no other item closes. An item of a review is named with its review and the revision it read, and the red team's O6 and O8 are told apart from the spec's. Neither the loss nor the red team's O6 or O8 is closed | Spec (the text under the title, R61, "Stopping", "What a sync promises"); this plan (the paragraphs and rows above that named those items); ADR 0017 (the alternative on the stop record) |
| Resilience N15, a nit: R61 named two ways in which a given number is lost and can be given again; the spec states two more elsewhere, and the two could be read as all | Accepted. R61 names the four and says that the list is not complete; the ADR says "for example". No promise changes | Spec R61; ADR decision 23 |
| Facts M1, minor: "the owner has not read it", of the eligibility rule, says more than the record shows. The record shows that the owner has not ruled on it | Accepted | Spec R63, AP13; this plan (the row of facts N4 above) |
| Facts M2, minor: this plan gave the three-document scope as the owner's answer. The owner's words are "yes always"; the scope is in the lead's record of them | Accepted. The spec's record G, which already said so, is unchanged | This plan (the paragraph above the table of `3c50293`) |
| Facts' condition on review status: "no independent review has read this revision" is true when written and stale as soon as a review reads it | Accepted. Each such sentence now says which revision which reviews read, as a thing of the past, and none says of the revision that carries it that it is unread | Spec (the text under the title, record F); this plan; ADR decision 12 |

Not answered by this revision, and carried as each review left it: every other condition of the five
reviews of `d2fe9b0`, among them the resilience review's that a start does not recognise members moved
with no marker after a loss of power, which stays a stated limit; and everything listed as carried or
left above.

Two independent reviews read the revision that followed, `8954cf6`, on 2026-11-21 (resilience, facts), for
its changes, and each passed it with conditions. The same day four things that the spec had put to the
owner, two as proposals and two as open questions, were answered under the owner's delegation, and the same
record allows the
follow-up PR to open as a draft (the spec's record H). The answers are not the owner's own words; the spec's
record gives the delegation word for word. The revision that carries this paragraph writes those answers
into the spec, this plan and ADR 0017. It changes no number, limit or eligibility rule, chooses no method,
permits no measurement and closes no finding.

| Put to the owner (the lead's name for it) | Answer under the owner's delegation, 2026-11-21 | Where |
|---|---|---|
| The list of kinds by which the kind reading is applied (AP13-KINDS) | Adopted, and operative: the regular claims, the claims of a checkpoint window, the claims of a burst window, an event's age, and a refusal or something still queued. The match is made on the cell, the population and the kind together; kinds named in a report beside a selection made without them do not apply the reading | Spec R63, "What a miss selects" (step 3, the text under the steps, the cases), AP13, record H; ADR decision 12 |
| That one miss of steps 2 to 4 anywhere returns the whole choice to the owner (AP13-WHOLESET) | Adopted: such a miss anywhere in a data set keeps it from selecting an event path. Not every miss stops every path: an eligible data set in which every miss is a valid miss in a population that holds events, shown by both platforms in the same cell, population and kind, still selects the fallback | Spec R63, "What a miss selects" (the text under the steps, the cases), AP13, record H; ADR decision 12 |
| Whether the second platform's block, run after a mandatory miss on the first, is a further data set (AP13-BOUNDARY-1) | It is further measurement and needs the owner's word. Until then the data set stands with a platform absent, selects no path, and nothing stands in for the block that was not run | Spec R63, "The verdict" (the paragraph on the two questions, the rows of what may follow a data set), AP13, record H; ADR decision 12 |
| Whether replacing an `invalid` or `host_not_idle` set of five, in a data set that holds a mandatory miss, starts one (AP13-BOUNDARY-2) | It is further measurement and needs the owner's word. The old set and every miss are kept. A set replaced where no mandatory miss stands is not touched by this answer | The same |
| Whether the follow-up PR for the corrected text is opened as a draft (the answer D8) | One new PR may be opened as a draft from the reviewed correction once its publication checks and its disclosure package (its statement of what it does not decide) are ready. D8's conditions stand before approval and merge; the merge is the owner's | Spec row D8 of "Owner's answers", record H; this plan ("Open questions") |

Selecting a path, permission to measure and qualification to ship are three things, and the answers give
only the first its rule: a selected fallback is measured as built only on the owner's word, since the data
set that selected it holds a mandatory miss, and it ships only when it has passed as built (spec R63). Not
answered, and still proposals: the numbers and the results, how the lanes and the collector sit beside the
proposal, the sync settings, the eligibility rule, the reading of "a burst alone", the host and platform
rules, the fifth point of AP14 and the word on the live copy for T4c. The method challenge's findings on
attribution and on whether a complete data set can be produced, and the controls it asked for, are findings
about the method and stay open as their reviews left them; an answer on a rule closes none of them.

Four independent reviews read that revision, `ec68890`, on 2026-11-21 (method, red team, facts, resilience):
one blocked it and three passed it with conditions. The revision that carries this paragraph answers them.
A row here says what the text does with a finding. It does not close the finding: that is the reviewer's
to say.

| Finding at `ec68890` | What the text does |
|---|---|
| Method DM1 (major, blocking): the text on the two answers about further measurement gave `FAIL, INCOMPLETE` or `INCOMPLETE` to a data set that also has a correctness defect, against the order of the headlines | The headline and the exit are those of the one rule, the defect first, with the coverage and the budget axis kept; two rows trace the mixed cases, each beside its control without a defect (spec "The verdict") |
| Red team R1 (major): nothing listed as open what is done with a block that is running when a mandatory miss is seen, or whether the platforms' blocks may overlap | Both are named as open with what the owner holds (spec "The verdict", and AP13 in "Open questions" and in "Owner's answers"; this plan's "Open questions"); no campaign is started before they are settled; no rule for stopping, scheduling or tearing down a block is chosen |
| Facts F-M1 and red team R2: record H gave the second answer as "misses of one kind" | Record H quotes the answer; a case shows two kinds of miss, each matched on both platforms, selecting the fallback; every case that selects nothing is kept |
| Red team R3: a selection could be read as starting the measurement of the fallback | Step 5, the AP13 row and ADR 0017 decision 12 say that it is started only on the owner's word |
| Red team R5 and the resilience review's O1: which data set a block that the owner allows belongs to | Not chosen; named as open with the two of R1 |
| Resilience N17: nothing enforces the two answers at a start, and nothing bounds a stop | Carried as a duty of the method's proposal for a campaign ("Test plan", T4b); not due before one is proposed |
| Facts m1 to m6 and m9: the count and the time of record H, and five phrases of it and of this section | Five of six answers; no time of day is given; two proposals and two questions; the limits as the record has them, with the spec's reading named as a reading; the reach of the withdrawn rule; the draft's conditions as the record has them; the reason for the sixth read is not given as the lead's words |

Why another round of design review runs. AGENTS.md asks for the reason from the third round on. This text
has been read at `196f9087` and at `a914e78`, and this revision asks for a further read. The lead's
reason, from its adjudication of the reviews of `a914e78`, is that the second read produced counterexamples
that the text did not answer, and not a request for a wider design: (1) a diagnostic that stores an event
twice, beside valid C24 misses on both platforms, reached the fallback by the ordered steps; (2) a restore
stopped between creating its marker and writing it left a marker that no command could read; (3) a restore
stopped after the old database was moved out and before its `-wal` could continue to a new database
beside the old log; (4) a stop record removed before its gap row was synced lost the gap with the power,
and a second stop overwrote the first record; (5) two different misses, one on each platform, selected the
fallback while the text said that this reading sent more to the owner. The round is limited to those
conditions and to what their corrections touch. A test cannot settle them yet, because no product code is
built before the owner's gate; the named tests of R61, R138 and R139 and the verifier's cases carry them
to T15, T16, T23 and T4b.

A further round follows the reviews of `3c50293`, which makes four reads of this text. The lead's
reason, from its disposition of those reviews, is of the same kind: counterexamples and one wrong
attribution that the text did not answer, and no request for a wider design. (1) A restore stopped inside
its last check, which opened the database, left a `-wal` at a live name that both commands refused, so
nothing could finish it. (2) An abandonment stopped after it had removed the staging directory was
refused by `--abandon`, with a message that the restore was complete, and by `--continue`. (3) "No number
of a run shall be given twice" did not hold for numbers lost with a killed daemon or with the power.
(4) Nothing said that the ranges of a stop are taken after the writer's last commit, so a gap row could
cover an event that exists. (5) The marker and the stop record are synced by this program, and on macOS
a plain sync does not empty the drive's cache, so what was said of a stop held for a stop of the process
only. (6) R63 called the proposed eligibility rule the owner's ruling. (7) A data set with a defect and a
miss could be followed by another without the owner's word, which the owner has since answered. The
round is limited to those seven and to what their corrections touch. A test still cannot settle them
before the owner's gate; the named tests of R61, R138 and R139 carry them to T15, T16 and T23.

A fifth read follows the reviews of `d2fe9b0`. The lead's reason, from its disposition of those reviews,
is one wrong attribution: the loss of unrecorded event numbers was counted with an item of the red team
that is about something else, so that closing that item could have been read as closing the loss. Three
points of wording are corrected in the same pass. The read is limited to what this revision changed after
`d2fe9b0`, which is no rule; no test settles an attribution.

A sixth read follows the answers of the spec's record H. The reason is that four things which were open
are now answered, that every changed text needs its checks and its review (the spec's record H), and that
the text which states the answers is new: the selection with its cases for and
against, the two answers on further measurement with what is kept at a stop, what a draft does and does not
decide, and whose words each answer is. The read is limited to that. No test settles it before the owner's
gate; the verifier's cases carry the selection to T4b.

A seventh read follows the correction of that text. The reason is what the sixth read found (the table of
findings at `ec68890` above): one reader blocked on a headline that had two answers, and the text that
removes it is new. The read is limited to the changes that the table names, by the four readers of the
sixth. No test settles it before the owner's gate.

An eighth read follows the owner's decision of 2026-11-21 on latency (the spec's record I). Its reason is no
finding: the owner dropped deliverable D and gate line 7, and the text that defers them is new. It is one
independent review of that change, limited to the notes of deferral, to the gate as it stands in the three
documents, and to whether the rulings on AP13 and every requirement on the correctness and the safety of
events are kept. No test settles it. The findings on the measurement's method that were open when it was
deferred are parked with it and are not closed.

That review read `3a6189a` and passed it on one condition, which this text answers. The hostile run ids
were tested on the event file's name, which 1.1 does not build, while the finish file that 1.1 writes had
one harmless vector. The vectors and the outside canary now stand on the finish file: on its name and on
the operations that write it, recover it and remove it (spec R101, R129 and "Filesystem names"; T12 and
T13). Every test of an event file waits for the fallback (T16). The security reviewer of those rows agreed
to that placement in writing before it was written, and has not read this text. Four small points of the
same review are corrected with it: two rows of the spec that named R5 without its deferral, the layout row
of the event file, the place of T4c's count, and the wording of T1's status. The same reviewer reads the
change once more, and that read is limited to it.

### T10 split: the independent writer and read-pool foundation

T10's row stays as written, and so does its completion rule: T10 is done only when its whole row is. A first slice
that needs no port v2 type is delivered as its own PR (PR 122) so that the later slices review against it. A second
executor slice, the deadline recheck after `BEGIN IMMEDIATE` and the bounded writer tests, is delivered as PR 154,
which is open and pending its review and merge.

**What the foundation is.** The writer executor and the read pool, in `crates/orch-infra/src/sqlite/writer.rs`
and `read_pool.rs`, with their module tests. It uses T9's data directory and connection setup and nothing from T8.
The internal goal adapter now uses the executor. The daemon still uses file storage. The executor’s behaviour and limits are in
[ARCHITECTURE.md §6.6](../ARCHITECTURE.md#66-sqlite-writer-and-read-pool-foundation-not-wired). Of the spec it
covers R24 (one writer, `BEGIN IMMEDIATE`, read-only readers), R25 (a snapshot per read), R98 (pool size, bounded
wait, no extra connection) and the order of R26's lanes. Of R128 it covers one case only, from PR 154: a request
whose deadline passes while `BEGIN IMMEDIATE` waits for the write reservation is refused before its body runs and
never commits. Nothing else of R26 and nothing else of R27, R28, R126 to R128, R130, R137, R139 or R140.

**Module tests.** Unit tests under `crates/orch-infra/src/sqlite/writer/tests/mod.rs` and
`read_pool/tests/mod.rs`. When this foundation was written they were not the `sqlite_writer` and `sqlite_crash` integration
tests that T10's "Verify" column then named. `sqlite_writer` was never a test target (issue 450): T10's "Verify" column now names
the targets that exist, and the SQLite run of the conformance suite is built (spec "The eight SQLite registrations"). Every receipt wait in the
`writer` module gives up after 10 s, and a scoped test closes admission when its body unwinds so that the join of the
worker cannot hang behind a failed assertion: a regression fails by name instead of hanging. `a_withdrawn_request_is_never_committed` covers a deadline that
passes during the `BEGIN IMMEDIATE` wait only. It is not the oracle of R128's retry case.

| Module | Tests |
|---|---|
| `writer` (11) | `writes_run_one_at_a_time_on_one_connection`, `body_and_commit_errors_keep_nothing_and_writer_continues`, `claims_precede_queued_work_and_other_lanes_use_deadlines`, `bounded_queue_and_single_pending_event_transaction`, `expired_queued_request_never_runs_and_close_drains_accepted_work`, `a_panicking_transaction_rolls_back_and_closes_the_worker`, `executor_runs_claims_first_and_dropped_receipts_still_commit`, `a_deadline_that_passes_behind_active_work_withdraws_the_request`, `dropping_the_last_handle_closes_admission_and_drains`, `a_deadline_that_passes_while_begin_waits_is_rechecked_before_the_body`, `a_withdrawn_request_is_never_committed` |
| `read_pool` (7) | `a_read_snapshot_does_not_see_a_later_commit`, `exhaustion_waits_until_deadline_and_never_opens_an_extra_reader`, `error_and_panic_release_the_slot_and_end_the_snapshot`, `a_waiting_reader_uses_the_released_slot_before_its_deadline`, `a_free_slot_is_usable_when_a_waiter_reacquires_after_its_deadline`, `a_failed_read_discards_its_connection_local_state`, `a_lease_left_in_a_transaction_is_discarded` |

**Dependencies of the full T10.** The SQLite adapter of port v2 needs T9 and the whole of T8:

- T8a, the additive entity contract and its fake (merged);
- T8b, the file reference with blob, configuration and template coverage;
- T8c complete: the operational port and conformance coverage for leases, event batches, retries, intents,
  request keys and attention. Its first slice, the events and the leases, is not enough. The time unit of the
  operational port and the database's must be reconciled deliberately.

The public SQLite port awaits accepted T8b and T8c. T12 depends on completion of T8 and T10.

**What remains of T10 after the foundation.** The adapter of the Storage v2 port and its conformance run on SQLite;
bulk identities and the 1,000-row or 20 ms cut (R27); event aggregation into one transaction (R26); intents
(R28); retry that replays safely and one shared fatal policy by failure class (R128, R140), which includes the latch of a
fatal cause that a callback catches, the classification of both causes of a failed rollback, the failed top-level
rollback that leaves the connection inside a transaction (a cause of its own, the spec's record L), and proven `Task` corruption
(R140, R141); the checkpoint
connection, its backlog, outcomes and the expiry of long reads (R126, R127, R137); the authorizer and query
connection (R130); and shutdown integration (R139). The review conditions of the foundation that belong to the
adapter are tracked in [issue 127](https://github.com/yuxhuang/r-orch/issues/127): detecting transaction control
in a callback, non-blocking receipt waits on async threads, bounded claim production, and fatal-state handling
that keeps queue locks free of callbacks. PR 154 delivers two items of that list, the recheck of a request's expiry
after `BEGIN IMMEDIATE` and writer tests that fail in bounded time. Both landed on `main` in `8afcbe02` (2026-11-22). The retry case of
R128, in which a request answered `overloaded` cannot commit later, is still owed at the adapter integration. The
daemon is wired to this executor only after all of these exist.

**The writer failure policy and its two PRs.** Two open, unwired PRs build the policy, and the owner merges them in
one train, bottom to top. PR 249 is the bottom: the shared failure state, the classes of R128 and R140, and no
wiring. PR 188 is above it: the executor's commit and rollback hooks, resynchronised on PR 249. The two rewrite
the same lines of the writer, so the resync is a build in its own right and takes a delta review and a fresh Linux
check and test on its head. The owner's ruling of 2026-11-24 (the spec's record L) adds the failed top-level rollback
to R128's fatal class, and the resynchronised PR 188 delivers it:

- When an explicit top-level rollback fails and the connection is still inside a transaction, the cause is latched
  in PR 249's shared state, as `storage_unavailable`, before the executor stops serving the connection. The writer
  may end its thread or stay to refuse; either way every queued and later request is answered `storage_unavailable`,
  never `WriterClosed` and never a SQLite error. A rollback error with the connection outside a transaction is not this
  cause and latches nothing for it; its result is classified as any other (R128, R140).
- The latch is checked before `TransactionAborted` is returned.
- The commit hook is armed only around the executor's own COMMIT, so that PR 249's commit is not refused, and both
  hooks are removed before the connection is dropped (a freed hook closure crashes the process when SQLite rolls
  back an open transaction at close, as PR 188 reproduced).
- No panic is mapped to `storage_unavailable` and the connection is not reopened (record L).
- On the combined head, PR 188's five tests and PR 249's policy tests pass, and so do the tests the spec's R128 and
  R140 name for this cause, which are listed in "Test plan".

Before any adapter is wired or T10 is activated, the hooks and the shared latch are both on `main`: the lead's decision
of 2026-11-23, because a statement that SQLite autocommits after it ended the transaction was durable behind a
refusal when only the latch was present.

**Lease adapter contracts (issue 127 N1 to N4).** #211 and #232 merged the damaged-epoch error, the lane
mapping and the optional request deadline of the internal SQLite lease adapter, and the spec's "Lease
adapter contracts" records them with their tests. They are unwired: only the module's tests call the
adapter. What stays owed, by owner: the engine's start (lane 1) and finish (lane 2) transactions, which
call the composed lease helpers (T12), and its cancel, pause and permanent-failure transactions, which call
them on lane 2 (T13); `leases.expire` on lane 1 (T15);
the `next_epoch` check of `orch db verify` (T22); the structured fatal classification of R128 and R140,
and the registration of the shared lease suites on SQLite (T10). Open: whether a damaged counter should
fail the writer, which neither R128 nor R140 says today. Issue 127 stays open until the owner lands these
rows and the pieces it still names.

### Goal boundary slice and remaining allocation consumers

The inactive goal adapter checks both timestamp fields against the staged canonical range in the
spec's "Staged SQLite goal timestamp and position limits" section. Its entity allocator checks the
project-local `position:goal` counter on create and move, preserves it on delete, and refuses missing,
negative or behind counters. Focused tests cover bootstrap, caught refusals, nonpositive surviving
positions during create/move, signed exhaustion, reopen and deleted highest positions. This does not
complete the public adapter or conformance; the daemon still uses file storage.

Remaining consumer obligations, before activation:

- T21 initializes each imported ordered family's high-water mark transactionally and preserves larger
  durable marks. Import/export must carry marks for emptied families: `MAX(position)` loses deleted
  issued positions and is not counter recovery. Export integration remains with T23.
- T22 verification checks positive row positions, nonnegative family counters, counter presence for
  nonempty families, and every surviving position against its matching counter.
- T10 agrees on exact family namespaces and integrates task, agent, message and other entity families.
  This patch validates goal allocation only. Lease epochs retain T12/T13/T23 ownership and event
  sequences retain their separate adapter checks.

These consumer obligations are pending, not delivered by the goal boundary slice.

### T10 task mapping (format v1)

The inactive SQLite adapter holds goals, leases, run events, request keys and task paging. A task needs the format of the
spec's "Task format v1 (SQLite)" before its mapping is built: the first migration has no place for a whole `Task`, and
its R97 text rule has no discriminator for a referenced task text. The lead chose a numbered migration that adds
`task_details` and `task_blob_refs` over a versioned envelope in a reserved column (ADR 0017 decision 26). This
section is the plan for that slice and for what other tasks owe it. It changes no row of the task table above.

**Order.** This documentation lands, reviewed, before product code: the spec, this plan and ADR 0017 are the only files
of its PR. The mapping slice then branches from `main` with the documentation in its history and builds the
code and tests named in R141. It stays one bounded PR; if it would pass about 3,000 changed lines the split is
(a) the codec, the migration and inline text, then (b) the references and the physical R97 tests, each leaving `main`
working. The public cursor wiring and the other entity families keep their own slices, and the mapping hands the
hydration seam to the slice that wires the public task page, whose tests check the real boundary.

**Obligations, by task.**

| Task | Owes | Check |
|---|---|---|
| T10, task mapping | Create, update, delete and move for `Task`; the migration (next free number); hydration in the selecting snapshot or unit of work; the physical R97 mapping; the creator, `landing_state` and attachment-row rules of the spec; the structured `SqliteError::TaskCorrupt`, fatal under R140, classified before any public conversion; the shared entity suites registered on SQLite for tasks | R141's named tests (the corruption ones among them); `cargo test -p orch-infra --test sqlite_task_format --test sqlite_migrations`; the shared suites on the three references and SQLite, none holding a text over 67,108,864 bytes (the file reference refuses one; the split of K >= 2 is checked only by `sqlite_task_format`) |
| T10, retry mapping | Its own mapping of `retry_queue.error` with the same thresholds and split, and none of this format's tables. The physical layout of the chunk list is decided apart: rows of `retry_blob_refs` ("Retry diagnostic format v2 (issue 546)"; approved, built by PR #578) | The issue 109 tests; independent of R141; the vectors of that section |
| T11 | One change in T11's own file, `crates/orch-infra/src/blob/references.rs`: row-only registration of an object that is already published, callable from `crate::sqlite` (a `pub(crate)` method of `BlobReferences`, or `register` split so that its upsert is `pub(crate)` and the `put` stays out of it). The `blobs` row is the one `register` writes for a prompt (`storage_location = 'disk'`, the object's own size, `unreferenced_since` cleared, refused when an existing row disagrees on size or location), and the method never calls `DiskBlobStore::put`. `register` itself, `store_prompt`, `store_attachment` and the two loaders keep their behaviour. At `07bc81124` `register` is a private method (visible only inside the `references` module) that calls `put` before its upsert, so the mapping cannot call it and could only reach it by publishing every object a second time after the spec's step 2 (a second hash and sync of each object, interleaved with row writes). The blob adapter (`DiskBlobStore::put`, `get`) is otherwise used as it is. The owner is T11; which PR carries the change is open (below) | the existing `blob_store` tests unchanged, plus one new test, not yet written, that row-only registration writes the same row as a prompt's, publishes nothing, and refuses a size or location that disagrees |
| T12 | Nothing new: a consumer reads a `Task` through the port and never through these tables | the T12 tests |
| T15 | `blobs.sweep` counts `task_blob_refs.sha256` as a naming row. For the retry mapping it counts `retry_blob_refs.sha256` and runs `check_named_complete` first, in the same snapshot, deleting and marking nothing in a project whose check fails ("Retry diagnostic format v2 (issue 546)") | `maintenance::a_referenced_blob_is_never_deleted`, extended for a task text and a split text; for the retry mapping a test at the sweep boundary with a damaged row |
| T21 | One codec for every task row; list order, repeats and `Option` presence as the 1.0 document says; the decision and the record for a non-canonical timestamp; `import` and NULL as the creator of a legacy task; 1.0's recorded proof as the task's `proof` in the detail, with `legacy_proof` left NULL; text over 64 KiB as references; no path or hash made from an attachment name | an importer test per case (one asserts that an imported proof reads back through the port and that `legacy_proof` is NULL), and the R97 importer test the spec still lists as pending |
| T22 | `orch db verify` runs the format's read checks for every task and finds orphan references and details; a live task proved corrupt is `TaskCorrupt` and fails the writer, a corrupt backup or export file refuses the command alone; the views `diag_task_details` (without `detail`) and `diag_task_blob_refs`. For the retry mapping it runs `check_named_complete` per project and reports every failing row, every chunk row with no header and every orphan reference ("Retry diagnostic format v2 (issue 546)") | the schema's view-listing test; `db_commands` |
| T23 | A backup and a restore carry every object a reference row names, in one point; the archive carries that backup and import applies the same restore checks for references and whole texts; a backup or an export of a live source that proves a task corrupt fails the writer, a corrupt artifact refuses the command and leaves the writer usable. For the retry mapping a backup and an export refuse, naming the task, when the project's `check_named_complete` fails, and the restore of a pre-migration copy over a newer state is specified and tested ("Retry diagnostic format v2 (issue 546)") | `db_backup_restore`, `db_export_import`; a restore that finds a missing, short or reordered chunk refuses |
| T27 | Records the named checks as run, with counts, on Linux, and rejects an empty or ignored selection | the verification table |

**L-227 evidence and outstanding integration (8 December 2026).** The spec's "Physical read policy
(L-227)" adopts P: accept valid alternate Task JSON spellings silently, checking stored bytes and strict values
through the live admission predicate. Issue #227 stays open. PR #700, owner-merged as `032f783a`, added eight
codec cases in `sqlite::task_format::codec::tests::noncanonical_reads`; they establish codec behavior only.
They do not qualify the following command-level checks. The Entity v1 value-equivalent-detail test is an Agent
precedent, not Task SQL or daemon evidence.

| Owner | Evidence still owed for L-227 | Status / check |
|---|---|---|
| T22 | Use the live Task admission function (`TaskSql::get`, or a wrapper of its inner read) on a read-pool connection in the selecting snapshot, one snapshot per page of ids. Keep independent orphan checks. Accept alternate member order, whitespace and escapes (V-1), reordered tags (V-2), alternate aggregate bytes (V-3), and a stored-length layout crossing at 65,536 bytes (V-4), with equal typed Tasks and unchanged stored bytes and hashes. | Pending SQL/daemon integration in `db_commands`; V-4 is not covered by #700's aggregate case, which exceeds the threshold in both forms. T10, T16/T17 and protocol-3 inputs remain required. |
| T22 | No encoding, blob publication, registration, sweep or repair. Leave `tasks`, `task_details`, `task_blob_refs`, the three membership tables, `blobs` (including `unreferenced_since`) and blob-tree names and bytes identical, on success and failure. Only R140's in-memory failure state may change. | Pending read-only proof. A blob-tree comparison alone misses an idempotent publication attempt: use a rejecting or recording publication seam, or equivalent evidence for zero attempts. |
| T22 | Refuse stale length/digest and malformed hash (V-5), a stale aggregate whole hash (V-6), strict value damage and incomplete imports; report orphan details/references and missing or unreadable objects. Live `FailureSource::Tool` corruption latches the writer; `FailureSource::Artifact` refuses only its command. Valid alternate forms cause no warning or latch. | Pending `db_commands` and daemon checks. Missing-object latch classification remains the separate PR284 O2 handoff; do not infer it from L-227. |
| T22 | R73 names every failure: preserve findings outside a callback result that a writer latch may replace. V-7 covers multiple corrupt Tasks beside a healthy alternate form, including findings across a page boundary after a live-source latch. | Pending all-failure reporting proof. Whether a later page can open after a latch is unverified. A stopped scan is reported as incomplete, exits 1, and cannot qualify the all-failure requirement. |
| T23 | R-1 carries canonical rows and valid alternate inline, aggregate and layout-crossing rows through backup/restore and export/import. Compare stored `format`, `detail`, `detail_bytes`, `detail_sha256`, reference rows, `blobs` rows and object bytes directly; compare the other Task columns at the G4 snapshot boundary and assert typed equality separately. Never substitute a re-encoding for a stored-column comparison. | Pending `db_backup_restore` and `db_export_import`; E41 old-lineage non-authority, AP14, #596, T23 qualification and T24 activation remain due. |
| T23 | R-2 refuses a damaged alternate-form export before database publication, naming its Task and failed length/hash check, and leaves the live writer usable. R-3 proves exported Task rows never pass through `recover_import` or a canonicalizing encoder; strict recovery remains confined to the offline legacy importer's own unpublished rows. | Pending artifact refusal and import-path proof in `db_export_import`. The export refusal rule's name is still T23's to specify. |

The canonical-equality mutation must make V-1–V-4 fail. An encoder call in verification must be caught by the
publication-attempt proof, even if no blob-tree bytes change. These checks remain obligations, not results.
No product or release gate is waived by L-227; independent review and eventual owner ratification of the spec
remain pending.

**Holds that stay.** The file runtime stays until the switch (T24). Nothing here releases a writer-dependent slice, wires
the daemon or the public cursor, or consumes an unmerged slice: the #109 retry mapping, the attention migration and the
public cursor slices are used only after they have merged. The independent code review and, for the
covered surfaces, the security review, the exact-head hosted Linux check and test with a clean merge state, the
lead's recommendation and the owner's merge apply to the mapping PR as to every PR.

**Settled before code.** The lead decided three write rules on 2026-11-23, and the owner of the attachment path (T11)
concurred in the third; the spec's section states them and the mapping slice implements them with the tests R141
names. (1) `create` derives `created_by_kind` and `created_by_run_id` once from the caller's `Principal`: `Owner` is
`owner`, `Worker` is `daemon`, `Task` is `agent` with the authenticated, fenced run; the importer (T21) records `import`
separately. (2) A write that leaves `done` preserves `landing_state` byte for byte; completion sets `skipped` only
over NULL. (3) A revision-checked `delete` removes the task's `task_attachments` rows for the exact project and task in
its own savepoint, and keeps the `blobs` registrations and object bytes for the sweep (R60). The same text corrects the
presence rule: `proof` and `workspace_mode` are optional, and `files_changed` is required only inside a present `proof`.
The mapping slice consumes this correction before it writes any of these columns. Three points remain open: the owner's
approval of the two tables (O2), given by the merge; the structured classification of the other entities, which issue 127 holds;
and the carrier of the T11 change in the table above: the mapping's scope is the SQLite source and tests, and
`crates/orch-infra/src/blob/references.rs` is outside it. Either a small T11 PR with the row-only registration lands first, or the lead
widens the mapping's scope by that one file and its `blob_store` test. The mapping's references slice (b) cannot write its
`blobs` rows until one of the two exists. The rule for 1.0's recorded proof is settled as documentation groundwork: the spec's
"Import rules" sends it to the detail and no longer to `legacy_proof`, the lead ruled on 2026-11-23 that this amendment of the
approved rule stands, and the owner's merge of this text approves it; the T21 implementation and live-copy access stay held.

**Task corruption, settled before code.** The lead decided on 2026-11-23 what "the typed stored-data error of R140" is. The mapping
adds `SqliteError::TaskCorrupt { task, check, locator }`: the id the caller asked for, a bounded check code and a bounded
structural locator, never a value, a raw stored key, a path or a backend message. It is classified before any public
conversion or diagnostic, and proven logical corruption of live `Task` data is fatal under R140: a present row whose detail is
missing, an unsupported stored version, an invalid encoding or identity, projection or membership drift, or a proven
missing or invalid referenced object, found by a live `get`, a page or list, a snapshot or unit-of-work read, or a live
verification, query, backup or export that validates tasks, returns the failure, discards partial results and trips the
shared writer failure state until a restart. An absent task, a caller's validation or revision refusal and an admission
timeout stay ordinary, a transient read or object-access failure alone does not prove corruption (the connection rules of
R140 apply), and corruption found only in an external import, backup or export artifact refuses that operation and leaves
the writer usable. On the writer, a fatal cause is latched even if the callback catches it and returns success, and the
enclosing transaction aborts; an `OperationRollback` is classified in both of its causes, a fatal one on either side wins,
any failed savepoint rollback forbids the enclosing commit, and an ordinary failure rolled back to its savepoint may be
caught while unrelated work commits. The writer on `main` does not yet classify or latch (issue 127), so the mapping's
error integration waits for the shared failure state of the T10 integration and this text releases no code.

### T10 entity format (Agent, Team, Run, Context, Config, Template, Goal)

The task mapping above settles how a `Task` is stored. The other seven families that the entity port holds have the
same kind of gap (the spec's "Entity format v1 (SQLite)" lists it family by family), and the lead decided on
2026-11-23 to extend the task format to them as option A of two, in two decisions: Agent, Team and Run, then Context,
Config, Template and Goal (ADR 0017 decisions 27 and 28). The rejected option wrote a versioned envelope into columns
that already have a meaning (`agents.config`, `runs.local`, the `value` and `body` columns) and still needed
metadata, a migration and a second reader. This section is the plan for those two slices. It changes no row of the
task table above and no line of "T10 task mapping (format v1)".

**Order.** The sequence is fixed and each step waits for the one before it:

1. The task format's documentation, then the task mapping with the shared codec and its migration (the plan's "T10 task
   mapping (format v1)").
2. This documentation (the spec, this plan and ADR 0017), written before any code of steps 3 and 4. The first slice's
   pull request carries it in one commit after the codec's, because the documentation was integrated onto the frozen code.
3. Agent, Team and Run, with the first migration of the format (the two tables and the rebuild of `agents`, `teams`,
   `team_members`, `team_tasks` and `runs`). It reuses the verified codec of step 1 and does not copy it. Its first
   delivered slice is an inactive byte codec for the three families, with the R97 tags, the chunked texts and the root
   reference, and with no table, migration or SQL ("First slice: the byte codec" below). Its second is migration 004,
   which stages the schema only, with no SQL operation ("Second slice: migration 004, schema only" below); the native
   create, update, delete and move, the hydration and the paging are the next slice. It is not the split named below,
   because the codec already covers the references.
4. Context, Config, Template and Goal: one slice, with the second migration (the rebuild of four tables, no new table),
   reusing the codec and the tables of step 3, and the goal adapter's existing helpers once, without replaying them.
   It was first drafted as three stacked pull requests: PR 314 (migration 005, schema only, with the lower time bound of the landed Agent, Team and Run helper), PR 317 (a crate-private native driver for the four families) and PR 318 (the goal adapter rewritten as a wrapper of the driver), together 13 files and 4,785 changed lines (+3,659/-1,126). The reviews of 2026-11-26 were answered by repairs inside the three layers, carried forward by the successor pull requests PR 323 (migration 005; 7 files, +722/-12), PR 324 (the driver) and PR 326 (the goal adapter). PR 324 and PR 326 are replaced by one combined pull request, PR 338, whose code is byte-identical to PR 326's and which sits on PR 323 (12 files, +3,725/-1,164, 4,889 changed lines at its first head `4056bc073`; the text this amendment adds to this plan and the spec makes it a few lines more, about 4,900 in all). The proposed landing is two squashes, in this order: migration 005 (PR 323), then PR 338. Neither is merged yet; the owner merges, only on a green main, after Linux CI has succeeded on each exact head with a CLEAN merge state, the independent reviews are complete and the lead has recommended the head in writing. PR 338 is within the project's limit of about 5,000 changed lines (AGENTS.md, step 4) but above the usual 4,000. The whole repaired change is 19 files, +4,447/-1,176, 5,623 changed lines against main at `8a3a96f1`, measured at PR 338's first head, which is over the limit, so the work is two pull requests and not one. PR 338 is not split further, so that it stays at about 4,900 lines, for two reasons: under single-parent squash merges the driver layer and the goal-adapter layer cannot land as separate squashes, because the upper one re-adds the driver files that the lower one added (`cctg/mod.rs` and `cctg/tests.rs`); and the driver's integrity tests must land with the implementation they check. Migration 005 stays its own pull request: it needs no driver code, so a later migration can be built on it alone. PRs 314, 317, 318, 324 and 326 are kept open as history and are not to be merged; PR 336 and PR 339 are qualification drafts of the combined chain and are not to be merged either.

One owner holds the migration registry across steps 1, 3 and 4. A number is allocated on the verified integration base in
sequence and never reserved by a document; earlier migrations stay byte for byte. Each slice is one bounded PR, normally under about
4,000 changed lines; if it would pass about 5,000, the split is the codec and migration with inline text first, then
the references and the physical R97 tests, each leaving `main` working. A stack is made only for a real code dependency
and the whole stack is qualified. The public cursor wiring is not part of either slice: it belongs to its own slice, after PRs 186 and 208 have
landed. The retry mapping (issue 109) and the attention slice (issue 183) are consumed only after a positive
owner-landing receipt for each exists.

**Obligations, by task.**

| Task | Owes | Check |
|---|---|---|
| T10, Agent, Team and Run | Create, update, delete and move for the three families; the migration; ordinal-keyed members; a numeric `attempt` order for one task's runs; the claim tuple left to the claim path; the prompt slot as a tag, and the prompt helper changed to store and load a prompt through the tag and chunk rows (the helper at the base stores one object of at most 64 MiB); hydration in the selecting snapshot or unit of work; the physical R97 mapping; the shared entity suites registered on SQLite | R142's named tests; `cargo test -p orch-infra --test sqlite_agent_team_run_format --test sqlite_migrations`; the shared suites on SQLite and both references |
| T10, Context, Config, Template and Goal | The same for the four families; context provenance bound from the caller; the lexical orders on original bytes across indirect keys; positions for context, config and templates; the goal's integration and publication columns kept | R143's named tests, which are unit tests of the library because the driver is crate-private: `cargo test -p orch-infra --lib sqlite::cctg::tests::<name> -- --exact` (one test each) and `sqlite::goal_adapter::tests`, with `cargo test -p orch-infra --test sqlite_migrations --test sqlite_schema`; the shared suites on SQLite and both references, which wait for a `Storage` adapter |
| T11 | Nothing new: the blob adapter (one object of at most 64 MiB) is used as it is; its prompt helper is changed by T10, not here | `blob_store` unchanged |
| T12 | The claim path is the only writer of a run's claim tuple, and that path is `allocate_claimed_run` (R144; "Claimed Run allocation (issue 441)" above); `claim_v2` and the daemon's start call it in place of `claim_lease` and an ordinary `create`; a run is consumed through the port | the T12 tests, with the integrated claimed-Run identity case |
| T15 | `blobs.sweep` counts `entity_blob_refs.sha256`; `context.expire` is a separate job | `maintenance::a_referenced_blob_is_never_deleted`, extended for each family |
| T21 | One codec for every entity, never rows inserted by hand; list order, repeats and presence as 1.0 says; the claim tuple of an imported run stays the importer's own rule, and the importer seeds each task's `run_no` and `attempt_no` counters from the largest imported values and keeps a larger valid counter (R144); position high-water marks initialized and a larger one kept; a time kept as it is | an importer test per case, and the R97 importer test the spec still lists as pending |
| T22 | `orch db verify` runs the read checks for every entity and finds orphan references, member rows and details; views of the two tables; proposed, and not part of the lead's decision on claimed Run allocation: it also reports a missing, negative or behind `run_no` or `attempt_no` counter (R144) | the schema's view-listing test; `db_commands` |
| T23 | A backup and a restore carry every object a reference row names, in one point; an archive carries the backed-up database, including the counters of tasks with no runs left and the positions of emptied families. Import applies the same restore checks for whole texts | `db_backup_restore`, `db_export_import`; a restore that finds a missing, short or reordered chunk refuses |
| T27 | Records the named checks as run, with counts, on Linux, and rejects an empty or ignored selection | the verification table |

**Holds that stay.** The file runtime stays until the switch (T24). Nothing here wires the daemon or the public cursor,
releases a slice that depends on the writer, or consumes an unmerged slice. Every hold of the task mapping carries over:
the typed stored-data error of R140 and issue 127, issues 149, 152, 166, 167, 203 and 209, the signed, time, revision and cursor
bounds, the writer policy, checkpoint and backlog rules, the obligations of Amendment 3 (the unit of work stays on the writer's thread, a callback needs no runtime, a panic in it is contained, and the read side keeps `Send + Sync`), the shared conformance suites on SQLite
and on both references, and the combined crash proof. The first complete frozen storage head goes to the combined crash proof of
issue 149 and to the check of transaction-local intent reads and retention of issue 167 before any writer-dependent
work is released. Independent code review
and, for the covered surfaces, security review, the exact-head hosted Linux check and test with a clean merge state, the
lead's recommendation and the owner's merge apply to each PR. No release.

**Evidence before code.** The verified documentation commit and its base; the actual codec and the migration head that the
step builds on, by fetching and checking them, not by a task's status; positive owner-landing receipts for any slice it
consumes.

**Open before code.** The list "Derived, to be confirmed" and the open points of the spec's "Entity format v1
(SQLite)". The migration owner confirmed the ten derived items on 2026-11-24, and migration 004 settles the new column
names and the digest columns for an indirect key (the spec's "Physical schema of migration 004"). Still open: how a page
merges inline and indirect rows for Agent, Team and Run (settled for the other four by the driver of PR 317, which
hydrates the family and sorts in Rust); the serialized size of `runs.local`, whose member names `pid`, `process_start` (2026-11-29) and
`workspace_path` are settled; the size of a prompt (whether one over 64 MiB can occur; if not, it is refused instead of
chunked); and what T21 keeps of `local`'s record of a repeated 1.0 attempt. None changes the format. The run and goal orders are settled; see "Reference
order" above.

**First slice: the byte codec (Agent, Team and Run).** The first slice of step 3 is implemented, inactive, in
`crates/orch-infra/src/sqlite/agent_team_run` (on the corrected head `cae0ca499`: a 502-line module, a 730-line test module
with 22 tests and a six-line registration in `sqlite/mod.rs`; on the first head `5c3ff60eb`: 561 lines, 568 lines with 15
tests and the same six lines), in PR 251, which the owner squashed as `33fd6fcbf` on the Task codec of PR 226 (`f181be7af`). Nothing calls it, and the daemon still uses file storage. What it is:

- `encode_agent`, `encode_team` and `encode_run` turn the typed domain value into the Task codec's `Detail` record (the
  JSON inline when it is at most 65,536 bytes, otherwise the same JSON behind root references at locator `''`), and
  `decode_agent`, `decode_team` and `decode_run` read one back. It reuses `Detail` and the Task codec's text helpers
  (`publish`, `validate_chunks`, `reconstruct`) and adds no dependency. The strict duplicate-key JSON reader is not
  written twice: the lead approved on 2026-11-23 (option A) that this module use the Task codec's `UniqueValue`, whose
  declaration is widened to `pub(in crate::sqlite)` and nothing else of the Task codec changes. The reader keeps
  integer and floating-point numbers apart, represents `null` explicitly and refuses a repeated key at every depth. What
  stays in each family is its own driver: the Agent, Team and Run decoder still refuses `null`, a fraction and an
  exponent spelling (an integer-valued float included) at every place that takes a number, and checks the typed values
  before it reads a slot object. The approval covers the shared reader only while the family drivers stay separate;
  a generic driver would be a new decision. The corrected head `cae0ca499` carries this; the module shrank by 59 lines because the local reader was removed.
- Every string of the three families is an R97 slot: identities, names, times, nested strings, list elements and the
  names and values of `env`. Numbers and booleans are not. `env` is an array of `[name, value]` pairs. A run's `prompt` is
  always a tag, an empty one included, naming one zero-byte object. Encoding publishes the objects it needs to the blob
  store and returns the chunk rows in the `Detail`; it installs no reference row and no `blobs` row, so those objects stay
  unreferenced, and follow R60, until a caller's transaction registers them.
- The decoder refuses an unknown or missing key, a `null`, a duplicate key, a wrong type, an integer outside its type, a
  fraction or an exponent, an inline text over 65,536 bytes, an inline prompt, a reference with inconsistent metadata,
  rows at a locator that has no tag, and an `env` name that repeats, also when one of the two was behind a tag. It checks
  the typed inline values and every reference's metadata before it reads any slot object, after it has reconstructed a
  detail that is itself behind root references, so a damaged inline value or damaged metadata is `Invalid` even when an
  object is missing or unreadable. An object that cannot be read for an I/O reason (permission denied, for one) is
  `Access`, not corruption. Neither error holds a value or a path; both name a locator, and an `Invalid` one a check. The classification of either
  as the typed stored-data error of R140 belongs to the mapping and to issue 127; the module's `FormatError` is internal.
- The SQL caller owns what the codec does not: the format number, the native projections, the project-scoped reference and
  `blobs` rows, revision and position, and every check that needs a transaction or a snapshot.

**What was run.** Linux, by the author, from their logs, in this order. The tests first failed to compile (23 errors)
before the module existed. A first run of the module tests then passed 3 tests; a focused build failed on a borrow error
in a test, and its fix gave 11 passed. The author's focused run, `cargo test -p orch-infra --lib sqlite::agent_team_run
--offline -- --test-threads=1`, then passed 15 tests, 0 failed, 0 ignored. After it, a first `cargo clippy` run failed on
three collapsible `if` statements, they were fixed in the module, and a second `cargo clippy` run on `orch-infra` with
warnings denied finished without errors. The fix was committed as `5c3ff60eb`. The author's focused run is not logged
after the lint fix, so the 15 passed of that run cover the tree before it, not `5c3ff60eb`; the head's own results follow. `cargo fmt --check` and `git diff --check`
are reported by the author to pass, and their logs are not among the records read for this text. The author's `fast` run on the exact head
`5c3ff60eb` (tree `d3e10509`, clean, unmoved) then passed: 5,470 passed, 0 failed, 7 ignored, all eight steps passing,
among them the 15 module tests of this slice and the 19 `task_format` tests. Its process exit was 3 by design, because the
evidence a local `fast` run exports is never qualifying (`qualifying: no`); that is not a failed test and not a gate
result. The 15 module tests also passed (0 failed, 0 ignored) on `5c3ff60eb` in two focused runs by others: the writer
of this text ran them with a private home and a build output inside the checkout, and the code reviewer ran them on the
same head. The writer also ran `import_index_reference` (22 passed, 0 failed) and the changelog check (exit 0) on the
documentation's tree. The 15 tests are those of `5c3ff60eb`. They are module tests of the library, which R142 does not name:
`complete_values_preserve_absence_empty_false_order_and_unsigned_limits`,
`empty_capabilities_are_omitted_and_empty_prompt_is_one_zero_byte_object`,
`strict_agent_decoder_rejects_unknown_duplicate_null_missing_and_nonintegers`,
`every_nested_string_uses_original_byte_limits_and_oversized_ids_roundtrip`,
`aggregate_detail_is_indirect_even_when_every_string_is_small`, `team_and_run_nested_slots_preserve_exact_values`,
`malformed_detail_and_references_are_refused_with_bounded_diagnostics`,
`inline_enum_and_counter_damage_is_proven_before_missing_slot_access`,
`environment_pairs_refuse_duplicates_wrong_shapes_null_and_unknown_nested_fields`,
`team_and_run_reject_unknown_missing_null_and_wrong_nested_types`,
`prompt_sizes_short_inline_limit_and_one_more_always_name_verified_objects`,
`split_utf8_prompt_and_exact_object_limit_reconstruct_from_the_manifest`,
`repeated_slot_hashes_keep_distinct_locators_and_env_names_are_checked_after_reconstruction`,
`permission_errors_stay_ordinary_until_metadata_or_inline_types_prove_corruption` and
`all_statuses_empty_and_present_zero_tokens_remain_distinct`. The split at 67,108,864 bytes is exercised on the prompt only.

The corrected head `cae0ca499` (tree `d54e3c69`, parent `3a7434527`) keeps these 15 unchanged and adds seven, 22 in all, in
answer to the code review's I1 (test sensitivity): `short_prompt_manifest_damage_is_refused`,
`oversize_inline_text_inside_indirect_root_is_refused`, `aggregate_exact_boundary`, `inline_prompt_without_refs_is_refused`,
`oversized_inline_root_is_refused_even_when_all_slots_fit`, `tokens_unknown_fields_are_refused` and
`shared_reader_keeps_null_fraction_exponent_and_nested_duplicate_refusals`. On Linux, by the fact-checker of this
documentation, focused runs on that head passed: `agent_team_run` 22 passed, 0 failed, 0 ignored; `task_format` 19 passed, 0
failed, 0 ignored; and `import_index_reference` 22 passed, 0 failed, 0 ignored. The code's author reports the same 22 and 19, a
wider `sqlite::` filter at 150 passed and 0 failed, clippy with warnings denied, `cargo fmt --check` and `git diff --check`
clean, and a `fast` run still in progress when the head was frozen; the author's runs are the author's own. No `fast` or hosted
result of `cae0ca499` is recorded in this text; the head that landed, `271518ac3`, is the one that carried the hosted Linux check and test.

**Second slice: migration 004, schema only (Agent, Team and Run).** The second slice of step 3 stages the physical
schema and nothing that uses it. It is one bounded change of five files, 1,119 lines added and 3 removed (tasks
`tsk_tGrSRMx` and `tsk_YgPU5Hq`; PR 268, branch head `ed4a96795`, tree `875e6bcb4`, on base `ee8d56ae4`, which holds the landed codec). It is
inactive: the daemon uses file storage until T24, no code reads or writes a rebuilt column, and the migration runs on no real database. What it is:

- `crates/orch-infra/src/sqlite/migrations/004_agent_team_run.sql` (232 lines) creates `entity_details` and
  `entity_blob_refs` for the seven families and rebuilds `agents`, `teams`, `team_members`, `team_tasks` and `runs` with
  explicit text forms, nullable millisecond and counter projections, original time texts, ordinal-keyed members, the
  payload `attempt`, the independent `tokens_total`, and the claim tuple that is absent together or complete. The
  spec's "Physical schema of migration 004" records every name, check and index and is the reference for them.
- `crates/orch-infra/src/sqlite/migrations.rs` (+42, -2) raises `SCHEMA_VERSION` to 4, registers the step and adds
  `refuse_lossy_entities`: a count of the five predecessor tables, made before the disk-floor check, the R124 copy and
  any intermediate migration, and made again inside the migration's own transaction. A populated predecessor is
  refused with the five counts and no row content, and a refusal writes no copy.
- Tests (all in the library or its integration tests): `sqlite_migrations.rs` +242/-1, four new tests and the version in
  the Task migration's test raised from 3 to 4; `sqlite_schema.rs` +523, eight new tests and the table list (37 tables);
  and eight permanent optional-null regressions and one value-equivalent detail test in the codec's module tests
  (`agent_team_run/tests.rs`, +80), issue 252.
- Unchanged byte for byte against the base (the Git object ids of the blobs are equal): `schema.sql`, `002_attention_facts.sql`,
  `003_task_format.sql`, `agent_team_run/mod.rs` and the three `task_format` files. The slice adds no dependency and
  changes no product code outside `migrations.rs`, the SQL file and the codec's test module.

**What was run for the second slice.** Linux. The slice has two heads: the first, `012b1df3e` (tree `1baa29d5d`), and
the corrected head, `ed4a96795` (tree `875e6bcb4`), which is the slice's current one.

*First head.* The migration owner's logs, in order: a mistaken exact test filter selected zero tests first
(15:42:33 UTC) and was corrected; the registry regression
`agent_team_run_registry_reaches_four_and_repeats_without_changes` then failed (3 against the expected 4) before the
migration was registered (15:42:41); a test compile failed on an unsupported `usize` read (`FromSql`) and was corrected to
`i64` (15:45:25); then the focused runs passed: the codec's module tests
31 passed, `sqlite_migrations` 19 passed, `sqlite_schema` 11 passed, 0 failed and 0 ignored in each, and the
blob store's reader tests 27 passed. The null guard was removed as a control and all eight `optional_null_*` tests
failed (0 passed, 8 failed); the decoder was restored byte for byte. The migration owner's exact-head local `fast` run on
`012b1df3e` passed (tree `1baa29d5d`, clean tree, head unmoved): 5,705 passed, 0 failed, 8 ignored, and its format,
clippy, crate-graph, build and test steps passed; its own log labels it `qualifying: no: local iteration; never merge
evidence`. A hosted Linux run on that head succeeded. The independent security review's preliminary finding on that head
was that every digest column accepted 64 lowercase hexadecimal characters followed by a NUL (CWE-20; no code used the
columns).

*Corrected head.* `ed4a96795` adds one byte-length term to each of the 24 digest checks of `004_agent_team_run.sql` and
four tests to `sqlite_schema.rs` (a pure append: the earlier tests are an exact prefix); no other file differs from the
first head. The migration owner's records: the new bound-NUL test failed against the first head's SQL (exit 101) and
passes against the correction; `sqlite_schema` 15, `sqlite_migrations` 19, the blob store's reader tests 27 and the codec's
module tests 31 passed, 0 failed; 38 of 38 compiled mutants were killed (the 14 that survived the code review of the first
head, and each of the 24 byte terms removed alone); and the exact-head local `fast` run on `ed4a96795` passed (clean tree,
head unmoved): 5,709 passed, 0 failed, 8 ignored, with its format, clippy, crate-graph, build, test and three isolation
steps passed. Its log carries the same `qualifying: no: local iteration; never merge evidence` label, so it is development
evidence only. The writer of this text re-ran, on a documentation commit over the corrected head (its crates equal
`ed4a96795`'s), the four focused runs with the same counts and 0 failed; ran the four new tests against the first head's
SQL (14 passed, 1 failed, and the one failure is the bound-NUL test); removed two of the 24 byte terms one at a time
(`runs.error_sha256` and `entity_blob_refs.sha256`), and the bound-NUL test failed each time; and probed throwaway
in-memory databases with Python's `sqlite3` (SQLite 3.46.0): the first head's SQL accepts `'a' * 64 + NUL + '/../../canary'`
in all 20 native projections and in the four positions of the shared pair, and the corrected SQL refuses it in every one.
The permanent tests apply the shipped file with the product's bundled SQLite (3.54.1). The writer's focused runs used a
private checkout, and the logs and probe scripts are kept with the team's private receipts.

Pending for the corrected head: the delta code, security and resilience reviews (the first head's reviews read the
earlier bytes), a fact-check of this text, hosted Linux check and test SUCCESS and CLEAN on that exact head (the first
head's hosted run does not cover it), the lead's recommendation and the owner's merge. No `fast` run other than the
migration owner's is claimed here.

**What is not done, and still held.** No `sqlite_agent_team_run_format.rs`; no SQL operation in this format: no native
create, update, delete or move, no projection, revision or position written, no claim tuple allocated, no hydration in
the selecting snapshot or unit of work, no paging and no merge of inline and indirect rows; no prompt-helper change (the
helper looks a run up by id without its form and stays restricted to runs of form 0, which nothing produces yet); no
Storage method; no shared entity suite registered on SQLite; no importer, backup or export work; no
SQL round trip of the oversized-identity, name, task-pool and maximal-counter cases of R142; nothing for Context,
Config, Template or Goal, and no second migration. The slice releases none of the holds listed above; it is not a
Storage acceptance and gives no credit for R142, R140, issue 127 or any gate line.

### Amendment 3: the unit of work on the writer's thread

The owner's ruling of 2026-11-26 (the spec's record M, answer D1; [ADR 0023](../decisions/0023-unit-of-work-on-the-writer-thread.md))
removes the `Send` bound from `UnitOfWork` and its six write traits. The contract is the spec's "Amendment 3: the unit of
work stays on the writer's thread" under "Storage port v2"; `docs/TRAITS-FROZEN.md` carries the signatures.

| Step | What | Owner task | Verify |
|---|---|---|---|
| 1 | One PR carries this documentation and the seven-bound source change in `crates/orch-core/src/store*`: `Send` removed from `UnitOfWork`, `AttentionWrite`, `EventWrite`, `IntentWrite`, `LeaseWrite`, `RequestKeyWrite` and `RetryWrite`, one bound in each of seven files and no other line of `crates/`. No adapter and no caller is added | the T8 port | A3-W1: `cargo check --workspace --all-targets` on the PR's head, exit 0; `git diff --shortstat -- crates` reads 7 files changed, 6 insertions, 7 deletions; the PR's own Linux check and test |
| 2 | The SQLite `Storage::write` runs the callback once, on the writer's thread, against the borrowed unit; it contains a panic of the caller's callback, and only that (the catch surrounds the callback's invocation; building the unit, its read of the `Clock` and the check after a successful callback stay outside it): roll back, resume it on the awaiting caller, keep the thread, latch nothing; it never invokes the callback of a request it refuses | T10 | A3-W2, A3-W6, A3-W10, named tests of the adapter's PR |
| 2a | A leaf's failed savepoint cleanup raises the typed `CleanupUnwind` (the lease, intent, retry and message leaves) and the catch observes it under record L and raises it again, so that `Writer::run` ends the worker and closes the running and queued receipts (policy U, record N; the receipts and the latch follow the operation's and the cleanup's causes taken separately, record O). A failed outer rollback after a callback panic keeps the payload and the payload reaches the caller. Step 2a lands with or before step 2: the composition may not call the catch of step 2 without it | T10: the lower PR (issue 379) for the writer-layer helper and the leaves, then the composition for the call through `Storage::write`; issue 149 for the crash path | A3-W7 to A3-W9, first at the helper, then through `Storage::write`; issue 149's cases (the Test plan's "callback boundary" bullet) |
| 3 | The `compile_fail` doctest that shows a callback cannot move its unit to another thread, with a control that compiles | T10 | A3-W3 |
| 4 | Every engine callback of T12 and later keeps its unit on its thread and its body free of a Tokio runtime | T12 to T24 | The shared suites on SQLite; review of each callback |

Order. Step 1 comes first and needs no other slice. Steps 2 and 3 are part of the PR that makes SQLite a `Storage` and
may not land without their vectors; nothing in step 1 wires a daemon path or the public cursor. Step 4 applies to
each later PR.

What this plan does not decide, and leaves with its owner: the error representation of a refused or expired read (the
spec's "Reader snapshots on SQLite"; how the adapter otherwise serves a `ReadSnapshot` is the owner's ruling of 2026-11-27,
record N); how R128's "tried again" reads for a failure inside a callback; the `Cursor` and R10 wording for the families
other than Task (record M, D2). The cursor text is a separate revision and lands before public paging.

Rollback. Step 1 is source-level: it touches no stored data, protocol or file format, and reverting it restores the
bounds. Once the SQLite adapter lends a borrowed unit, restoring them would first need a different way to run the
callback, which a new design review would have to supply (ADR 0023, "Consequences").

### Reader snapshots on SQLite (the owner's ruling of 2026-11-27)

The owner's ruling of 2026-11-27 (the spec's record N) approved the wording of the reader's snapshot contract, with its
two numbers (200 ms, 5 s) as starting values. The contract is the spec's "Reader snapshots on SQLite" under "Writer lanes"
and the spec's paragraph on a pooled read after a writer latch (issue 389, option B as signed). The steps below are the
obligations of the PR that makes SQLite a `Storage` (T10); the table after them reads PR 385 at `dd196f952` (on #400, `eb3e0061e`). The published head of PR 385 is `d58dd15e4`; the
commits it adds to `dd196f952` change only `cfg(test)` code, tests and documentation (`3f5405194`, the completion probe and
its test; `8c4b534ea`, a test of bounded fanout through the public snapshot constructor), none of it in the reader path, so
the table is read again at no other head
against the contract. It is a reading of that head's source and tests, not a result of this plan and not a review.

| Step | What | Owner task | Verify |
|---|---|---|---|
| 1 | Admission and pin: a 200 ms admission budget for an open; a cancelled or expired queued open is skipped before it enters the pool; the deadline is checked again before the view is pinned; expiry is overload; the view is pinned by a real read before the open is acknowledged | T10, the composition (PR 385) | Tests of that PR: expiry while every connection is busy answers overload; a cancelled queued open pins nothing; a snapshot that is opened and never used sees the state at its open |
| 2 | Calls, idle release and stop: valid calls wait for bounded queue capacity and are not refused (independent review item I2); stop and expiry are rechecked after the wait; a handle with no call in flight for 5 s releases its transaction and its connection though it leaked, and a later call is `snapshot_expired`; dropping the last `Storage` client or closing storage stops the readers independently of the idle timer | T10, the composition | The review's 40-call case completes; an idle leaked handle returns its connection and its next call is `snapshot_expired`; a stop with a live snapshot does not wait for a long idle bound |
| 3 | Issue 389, option B: a latch set before the request permits the read; a fatal observation on any live connection between the request and the result, including while the read waits for a connection, discards the result, ends the snapshot and returns `storage_unavailable`; writes, claims and checkpoints stay refused | T10, the composition; proof by the consumer task of issue 389 | The lead's three cases: a fatal observation while the read waits for a connection; fresh damage after an earlier latch; the writer's refusal |
| 4 | The error representation: decide whether `overloaded`, `snapshot_expired` and `storage_unavailable` from a read are typed variants or fixed messages, and write it in the spec before activation | The owner of the R140 and T17 contract; this plan's writer records it | The spec's statement matches the code on the activation head |
| 5 | R127 and T15 stay apart: the interruption of an active snapshot older than 30 s over 256 MiB, and the checkpoint job, are not discharged by the idle release. The adapter's interruption was built at the development head `6706afcbc` ("As built at `6706afcbc`" below) and landed on `main` as PR #424 (`e087144be`); the checkpoint job and its schedule stay T15's | T10 (the interruption), T15 (the job) | R127's tests on the interruption (named below), and on the checkpoint job when it exists |

| Contract | As built at `dd196f952` |
|---|---|
| Open budget 200 ms; expiry is `overloaded` | Met. `Storage::read` queues the open with a 200 ms deadline; a full admission queue and an expired deadline both answer `StoreError::Backend` with the text `overloaded`. A queued open that its caller cancelled, or whose deadline passed, is skipped before it enters the pool (review item I5), and the deadline is checked again inside the pool just before the pin. Tests: `a_queued_snapshot_is_refused_at_admission_deadline`, `cancelled_and_expired_opens_do_not_retire_a_healthy_connection`, `cancelled_open_never_enters_pool_or_resets_its_failure_streak` |
| The view is pinned by a real read before the open is acknowledged | Met: `SELECT count(*) FROM sqlite_schema` runs before the acknowledgement (`owned_snapshot_pins_at_open_and_stops_with_last_storage_handle`) |
| Calls wait for capacity | Met (review item I2). A call awaits one of 16 permits without blocking its task, checks again that storage has not stopped, and holds the permit until its job has run, so a caller with many calls in flight waits and is not refused. `forty_snapshot_calls_wait_for_bounded_capacity` builds its handle with the test helper `worker_snapshot`, which takes the call capacity from the same constant as `Storage::read` (`SNAPSHOT_CALL_CAPACITY`); `public_snapshot_fanout_waits_for_the_production_capacity` (`8c4b534ea`, issue 418) goes through `Storage::read`, the handle that production builds: it stores 200 teams, then in each of five rounds opens a snapshot and runs 40 concurrent `list` calls on it, and fails if any call is refused. *Observation, not a bound:* the delta review of `44bae17a7` reported about 23 seconds for the five rounds; one run of that test alone (one test thread, the development profile, Linux, at `07fecf1ed`, which includes `8c4b534ea`) passed in 25.3 seconds, and another at `60a989256` (the same conditions, on a host at a load average of about 60) passed in 24.2 seconds. The control is kept as it is, because no shorter version has been shown to catch the capacity error; none was tried |
| 5 s idle release; a later call is `snapshot_expired` | Met for the default (`StorageOptions::default()` sets `snapshot_idle` to 5 s): the reader leaves its loop after that time with no job, and a later call answers `snapshot_expired` (`idle_snapshot_releases_the_only_reader_and_reports_expiry`). The same text answers a call whose reader channel closed for another reason, such as a view retired after a fatal read, so it does not tell them apart |
| Stop independent of the idle timer | Met: the last client's drop and the explicit close set the stop flag and interrupt the readers, and the reader loop checks the flag at least every 50 ms. `close_stops_idle_snapshot_independently_of_its_long_idle_bound` (a 60 s bound), `close_interrupts_a_statement_that_is_already_running`, `last_storage_drop_releases_lock_while_snapshot_metadata_remains` |
| Option B: a read after an earlier latch is served | Met (issue 389, option B as signed). Only a stop refuses a read (`Shared::readable`); a snapshot opened after a latch serves entity and operational reads, and a fatal observation since the request discards the result, retires that view and answers `storage_unavailable`. Writes stay refused. `a_prior_latch_serves_a_new_snapshot_entity_and_operational_reads`, `a_fatal_observation_since_a_snapshot_was_requested_refuses_its_calls`, `a_read_that_finds_damage_after_a_prior_latch_returns_no_value_and_is_counted`, `a_prior_latch_refuses_every_write_and_never_runs_its_callback`, `fresh_fatal_observation_while_queued_refuses_snapshot_open` |
| A typed or fixed error representation | Still open. All names are message text in `StoreError::Backend`, which has no variant for them (`snapshot_expired` is also the text of R127's expiry, which is a typed `SqliteError::SnapshotExpired` inside the adapter only): `overloaded`, `snapshot_expired`, `storage_unavailable`, `SQLite writer is closed`, `SQLite reader closed`, `SQLite reader operation panicked` (a panic of the read operation retires that view and keeps the worker) and `SQLite storage operation failed`. The texts `SQLite read admission overloaded` and `snapshot call queue is full` of the earlier draft no longer exist |

### Writer retry policy and the first event submission (the owner's ruling of 2026-11-27)

The owner approved on 2026-11-27 (the spec's record P, with record O for the leaf cleanup) the writer's retry policy that the
lead's writer-producer proposal called option 1, permission for the first real event submission before the T10 acceptance,
and the milestones below. The contract is the spec's R128, R27, "When a transaction fails" and the last bullet of
"Amendment 3". What is built, and what is not, is stated by "As built at `2a7cb83e4`" and "As built: the event producer, first form" after the vectors
below: step 1 is built: its source landed on `main` in PR #412 as `53136a969` on 2026-11-27 (PR #411 is a separate test PR).
Step 2's event producer was a development implementation on the draft train when this was written (PR 420's event member,
in its later encoded form), and it has landed on `main` since as PR #420 (`a5b617332`), PR #425 (`6a9cbe8bc`) and PR #427
(`24c40bcf4`); the callers of steps 3 to 5 are not built, and neither implementation is wired to the daemon (`EventProducer`
has no caller outside its tests at `58d3f7fb5`).
Read the step table as an order of work and the as-built tables as the state.

What the policy says, in the owner's words where the record gives them: `BEGIN` is retried within the original deadline;
the callback is invoked at most once (`FnOnce`); `COMMIT` is retried only where SQLite documents that as safe, on the same
transaction, which is an exception to R128's earlier wording; the backoff is 50 ms doubling to 2 s for the retryable
class; a second consecutive `IOERR`, or 60 s without a commit on the retried transaction, latches, and idle time does not
count. Besides those, the proposal that the owner approved says that a storage fault inside an arbitrary callback body is
surfaced after its cleanup and not retried by the writer; that only a producer holding the original logical operation
rebuilds work, after a confirmed rollback; that an unknown commit outcome is reconciled against the database before
anything is submitted again; that a retry episode is one episode per logical request across submissions, with its deadline
and the suppression of claims; that expired withdrawable work gets one terminal answer and never commits; and that the
writer counts the actual rows and elapsed time (the `COMMIT` included) of each transaction once, with no double count on a
retry, so that a transaction over 1,000 rows or 20 ms is counted once in `writer_txn_over_bound_total`, an ordinary divisible
batch that the producer cut by time among them (I2, "As built: the event producer, first form"). A leaf's failed savepoint cleanup is
no part of the retry: the writer retries only its own `BEGIN` and `COMMIT`, and a cleanup that fails with a transient
result ends the worker as the nonfatal pair of record O (the spec's Amendment 3, "A transient cleanup", vector WP11).

| Step | What | Owner task | Verify |
|---|---|---|---|
| 1 | The common writer policy on the composed `Storage` path: the retained request across `BEGIN` retries with its original deadline, the callback run once, the same-transaction `COMMIT` retry where documented safe, the backoff, the two latches, one retry episode across submissions, the one terminal answer, the actual-work accounting. Its result is a frozen writer-policy commit of the adapter, which is a development input and not the T10 freeze | T10, the successor of the hardening task | WP1 to WP8, WP10 and WP11 below, with the rows and the receipts both checked |
| 2 | The first production submission of run events: compatible pending batches of several runs in one event transaction with per-run order and caller and project isolation, at most one waiting event transaction globally, the producer's retained input, and the cut at 1,000 rows or 20 ms checked between statements with the uncommitted tail kept. It needs step 1's frozen commit and is permitted before the T10 acceptance | T16, the first slice | WP9 |
| 3 | The named proofs of issue 127 on a head that integrates the commits of steps 1 and 2: the actual rows and their order, the transaction grouping, the 1,000 and 1,001 boundaries, the 20 ms boundary, the oversize count, real lock contention, `SQLITE_FULL` exhaustion, deadline withdrawal, consecutive `IOERR` and an idle control | issue 127, its proof task | Each vector, on rows and on terminal receipts |
| 4 | The T10 acceptance at its checkpoint. Steps 1 to 3 do not release it, and the freeze, the physical R142 corpus and issues 167 and 286 stay as the Status table lists them (issues 149 and 368 have closed since, by PRs #442 and #427) | T10 | The original acceptance conditions |
| 5 | The callers, each with the proof of its own work at its milestone, and no credit for a caller that is not implemented: bounded claims and retained finishes (T12); the remaining event collection and pruning (T16); scheduled expiry (T15); the importer's resumable chunks (T21, after the T10 landing) | T12, T16, T15, T21 | The tests named in those rows |

The vectors are proposed and are numbered for this plan only; the PR that builds each names its tests (the next table).

| Vector | Input | Must |
|---|---|---|
| WP1 | A second connection holds the write lock; a request is admitted | Its callback has not run while `BEGIN` is retried; it commits once the lock is released; the callback's invocation counter is exactly 1 |
| WP2 | As WP1, and the request's deadline passes during the wait; the lock is then released | One terminal answer, `overloaded`; the counter is 0; no row of the request ever appears, including after the lock is released |
| WP3 | A `COMMIT` fails where SQLite documents a retry as safe and the transaction is still active | The same transaction is committed on a later attempt; its rows appear once and the counter is 1 |
| WP4 | A `COMMIT` fails where the transaction is no longer active, or where no retry is documented as safe | The transaction is rolled back, the request ends with its classified outcome, the counter is 1, no row appears and nothing is resubmitted by the writer |
| WP5 | A commit whose outcome is unknown, and a producer that holds its input | The producer reconciles against the database before it submits again; the stored rows are the same as after one commit |
| WP6 | `SQLITE_FULL` on every attempt, a fake clock; and an idle writer | The attempts wait 50 ms, doubling to 2 s; no claim is granted meanwhile; at 60 s without a commit the writer fails; an idle writer never does |
| WP7 | A first `SQLITE_IOERR`, then a second in a row | The first is retried; the second latches; the first fatal cause stays, later mutations are `storage_unavailable` |
| WP8 | The same logical request submitted again by its producer during one episode | The episode continues: neither the 60 s count nor the suppression of claims starts over, and the original deadline applies |
| WP9 | Pending batches of several runs, 1,000 and 1,001 rows, and a 20 ms limit, with a real writer | One transaction holds the batches in per-run order and isolation; the cut falls at the bound and the tail is kept and then committed; rows, grouping and receipts match |
| WP10 | An indivisible transaction over the bound, retried | `writer_txn_over_bound_total` rises once; rows and work time are counted once |
| WP11 (issue 410) | Through `Storage::write`, a leaf's savepoint cleanup fails with a result of R128's retryable class (`SQLITE_FULL`, `SQLITE_BUSY` or `SQLITE_LOCKED`), injected at the leaf's cleanup call as the draft injects the corrupt one, the operation's cause being ordinary or the same result; the callback swallows the error it gets; a second request is queued behind it | Neither cause is fatal, so the pair is the nonfatal one of record O, and the writer retries nothing for it (it retries only its own `BEGIN` and `COMMIT`): the worker ends, the running and the queued request are answered `WriterClosed`, nothing is latched, no backoff or retry episode starts, the callback's counter is 1 and the queued callback's is 0, a later submission is refused, and after reopening neither request's rows are present and a new write commits. A cleanup or operation result of `SQLITE_IOERR` waits for the open question of the spec's Amendment 3 ("A transient cleanup") |

**As built at `2a7cb83e4`** (the source of PR #412, which landed as `53136a969` on 2026-11-27; the landing order was #400, #385,
#406, #411 (a separate test PR) and then #412; the signed spec and plan text were its first two commits; `2a7cb83e4` corrects the first head `f262da952`, which is superseded and is not
described here). Read from the source and run on Linux: the writer module 56 passed, 0 failed;
`sqlite::storage` 52 passed, 0 failed; the five public SQLite targets (`sqlite_public_writer`, `sqlite_storage`,
`sqlite_storage_bridge`, `sqlite_storage_crash`, `sqlite_task_cursor`) 24 passed, 0 failed, 1 ignored (the private child
process that the crash cases start). Test names are the library's; a "probe" is a throwaway test that was run and not kept.
No vector is accepted: nothing is wired to the daemon, no engine caller exists, and, when this paragraph was written, the head had no independent review, no
whole `fast` run that had passed and no hosted run recorded here (the first `fast` run on `f262da952` was interrupted to
make the corrections; a run on the corrected head was running when the builder recorded it, with no result known here).
"Status on 2026-11-27" below says what has happened since.
Five of the permanent tests below each failed (a behavioural red) on the first head's behaviour and pass after the
correction (the producer's private logs show the five failures; the five pass on the corrected head; they are the tests of the expiry of a
known noncommit, the writer-wide `SQLITE_IOERR` streak, the caught clean leaf refusal, the logical refusal after a caught
result and the streak's break by another SQL failure). No red is recorded for two controls that were kept with them,
`unknown_commit_remains_fenced_past_the_original_deadline` and
`a_known_commit_breaks_the_writer_ioerr_streak_between_requests`.

**Status on 2026-11-27 (issue 428; after #412 landed).** The text above and the table below were written at `2a7cb83e4`.

- *Landing.* PR #412 landed as `53136a969` (squash, 2026-11-27, sole parent `8e4b39223`, which holds #411's squash `a84ac78a6`
  and #414). The `crates/` tree of the squash, `e4a40d17b732f7f393b2c093196128b7fb40370f`, equals the `crates/` tree of
  `2a7cb83e4` and of the replay head `1406466ed`, so the as-built text and the tests it names describe the landed source.
  PR #411 landed separately as `a84ac78a6` (`test(sqlite): pin composed reader refusal guards and intent parity`) and carries no
  writer code; earlier revisions of this plan that say "PR 411's writer member" mean the writer that #412 landed.
- *Review and CI.* One independent code review of `2a7cb83e4` passed with conditions (the permanent-test gaps are issue 417, covered by
  PR 421, open when this was written) and one independent security review passed. A delta review of the replay onto
  `main` and of the as-built documentation followed. The hosted Linux `check` and `test` passed on the tested merge of
  #412's head `030af4b6c` (run 45969062931; `test` 9,243 passed, 0 failed, 11 ignored). Run again on the landed source on
  Linux for this revision: `cargo test -p orch-infra --lib -- sqlite::writer sqlite::storage::retained
  sqlite::storage::containment_tests` 68 passed, 0 failed; `--test sqlite_public_writer` 9 passed, 0 failed;
  `--test sqlite_writer_policy` 23 passed, 0 failed.
- *Lanes.* While one logical operation is retained, all four lanes wait, not only `Claims`: the spec's "While one logical
  operation is retained" under "Writer lanes" gives the rule, the source and the test that PR #443 added (issue 429; PR #455, issue 445, added its finite-future-deadline case). It is the
  built behaviour of `Writer::run` at `53136a969`, not a wording that R128 asks for and not a ruling of the
  owner, and it carries no latency guarantee.
- *Tests of R128.* The four names that R128 listed (busy, disk full, corrupt, idle) are mapped to the tests that exist, and
  to the missing coverage, in the spec's "R128's tests". PR #443 (landed as `7351003e3`) adds WP6's `SQLITE_FULL` exhaustion on a
  real event producer and a real idle control (`sqlite::events::tests::producer::a_full_disk_is_retried_and_then_fails_the_writer`),
  and the waiting of each non-claim lane (`sqlite::storage::retained::tests::every_nonclaim_lane_waits_for_retirement_and_keeps_its_original_deadline`).
  The `SQLITE_FULL` is injected and no disk is filled; PR #455 (issue 445) added the finite-future-deadline case (3,600 s) to the lane test, and no test advances a clock across the original deadline; and the issue 127 closure,
  the T10 acceptance and the daemon activation stay open.
- *Tests of R140 and of the rows that shared the prefix (issue 430).* The spec's "R140's tests" maps the fourteen names of R140: three exist by
  exact name, eleven are proposals, and the checkpoint, `Tool` and `Artifact` sources are exercised by an observation that the test supplies
  (no test makes a real checkpoint call fail, and no query, backup or export connection exists). The three daemon tests and the two CLI tests
  are not written: nothing wires the writer to the daemon, and there is no `orch db` command. R25, R26, R27, R98, R126 and R137 name real paths
  in place of `sqlite_writer::`; four of the five names of R26, six of the seven of R126 and all five of R137 bear no test, and the spec says so.
- *Still open, and not decided by this status:* daemon activation (nothing wires the writer to the daemon); the T10
  acceptance (the genuine freeze, the physical R142 corpus, and issues 167 and 286; issues 149 and 368 were open when this status was written and are closed since, by PR #442 and PR #427, and the process kill through `Storage` for events, leases and request keys, which neither covers, is carried by the crash gate of T27); WP9 (not built at `53136a969`; the event producer that builds it landed afterwards in PRs #420, #425 and #427 and is on `main`, "As built: the event producer, first form" and "As built: the event producer, encoded form" below, and nothing in the daemon calls it); the
  `SQLITE_IOERR` question of a leaf's cleanup and its count toward the consecutive-`SQLITE_IOERR` streak (issue 410); the
  untested reuse of a token after an admission refusal; and the tests of issues 417 and 408 (PRs 421 and 413, open when
  this was written).

| Vector | Tests at that head | State |
|---|---|---|
| WP1 | `sqlite::writer::tests::begin_busy_retains_the_original_callback_until_the_lock_clears` | Built. A second connection holds the lock, the writer's busy timeout is 0 and its clock is fixed; the callback runs once and its row is stored once |
| WP2 | `a_withdrawn_request_is_never_committed` (a real lock, the deadline passes inside `BEGIN`, `overloaded`, the callback never runs, no row, a later request commits), `a_deadline_that_passes_while_begin_waits_is_rechecked_before_the_body`, and `sqlite::storage::retained::tests::no_new_deadline_or_callback_after_one_terminal_withdrawal` | Covered by tests that were written before the policy and pass with it, and by one new test of the retained write; no vector-specific test |
| WP3 | `busy_commit_retries_the_same_transaction_and_counts_over_bound_once` | Built with `SQLITE_BUSY` injected at the commit through a test-only probe: three failures, waits of 50, 100 and 200 ms, one callback, 1,001 rows stored once. No real `COMMIT` busy is reached |
| WP4 | `unsafe_commit_failure_is_rolled_back_and_never_replays_callback` | Built for `SQLITE_FULL` at `COMMIT` with the transaction open: `RolledBack`, no row, callback counter 1, nothing latched. A `SQLITE_BUSY` `COMMIT` after the transaction has ended has no test |
| WP5 | `commit_error_after_real_commit_is_unknown_until_producer_reconciliation`, `sqlite::storage::retained::tests::unknown_real_commit_requires_same_caller_snapshot_reconciliation` | Built. The `COMMIT` really runs and the probe then reports `SQLITE_IOERR`: the outcome is `Unknown`, a resubmission is refused until a snapshot of the bound caller finds the row. The check in the test reads an entity; the event producer's own lookup of a run's sequence is not built |
| WP6 | `sqlite::writer::policy::tests::backoff_caps_and_sixty_second_episode_excludes_idle_time`, `retained_rebuild_uses_the_running_slot_before_a_full_queue_of_claims`, `expired_known_noncommit_releases_claims_between_producer_submissions`, `unknown_commit_remains_fenced_past_the_original_deadline` | Partly. The backoff (50 ms to 2 s), the latch at 60 s and no latch for an idle writer are shown on the episode with a supplied clock, not at this head by `SQLITE_FULL` on every attempt of a real writer (PR #443 adds that proof on a real event producer); a queued claim waits for the retained write's commit and then runs. Every lane waits while one logical operation is retained (as built: the daemon's work stays queued until the outcome is known or a known noncommit is withdrawn at its original deadline); at this head a permanent test shows only the `Claims` lane waiting (PR #443 adds the three other lanes, issue 429, and PR #455 their finite future deadline, issue 445), and the unit test of the episode's expiry gates claims alone with `Schedule::pop_allowed(false)`, which the worker does not use; an `Unknown` outcome stays fenced past that deadline |
| WP7 | `sqlite::writer::policy::tests::consecutive_io_errors_span_submissions_but_busy_breaks_the_streak`, `consecutive_io_errors_of_separate_logical_requests_still_latch`, `a_different_sql_failure_breaks_the_consecutive_ioerr_streak`, `sqlite::writer::tests::a_known_commit_breaks_the_writer_ioerr_streak_between_requests`, `sqlite::storage::retained::tests::native_observation_survives_port_conversion_and_spans_reconstructed_callbacks`, `caught_clean_leaf_refusal_may_commit_unrelated_work_despite_retry_class`, `a_callback_logical_error_is_not_retried_for_an_earlier_caught_storage_error` | Partly. The first `SQLITE_IOERR` permits a rebuild, the second latches `ConsecutiveIoErrors` and a first cause stays. The streak is the writer's: it survives the end of a logical request and is broken by a known commit, by another retryable code or by a non-retryable SQLite failure. A callback that catches a clean leaf refusal commits its unrelated work, and a later logical refusal is not retried for the earlier caught result. No test submits a mutation after this latch; the older tests show the refusal for other causes |
| WP8 | the same retained-write test, `expiry_withdraws_before_another_attempt_and_drop_releases_claims`, `expired_known_noncommit_releases_claims_between_producer_submissions`, `no_new_deadline_or_callback_after_one_terminal_withdrawal` | Partly. One episode across two rebuilt callbacks keeps the suppression of claims; a withdrawn token gets one terminal answer and a second submission is refused; the worker retires a known-noncommit token at its original deadline without another submission. A token whose `attempt` is refused at admission with `overloaded` stays usable while its original deadline is ahead or it has none (read from the source; no test). No test spans 60 s of submissions |
| WP9 | none | Not built at this head. The event producer is built on the next member ("As built: the event producer, first form") |
| WP10 | `busy_commit_retries_the_same_transaction_and_counts_over_bound_once`; a probe | Partly. A retried 1,001-row transaction raises `writer_txn_over_bound_total` once and reports 1,001 rows. A probe (not kept) found a 1,001-row transaction that was then rolled back counted once with 1,001 rows and none stored. At this head the 20 ms bound has no test (the event producer's tests of it are below). The vector's wording, "an indivisible transaction", is not narrower than the counter: the writer counts any transaction over the bound, a divisible event batch cut by time included (I2, below) |
| WP11 | `sqlite::storage::containment_tests::retryable_leaf_cleanup_ends_writer_without_starting_a_retry_episode`, `typed_leaf_cleanup_ends_writer_without_becoming_a_caller_panic` | Built for `SQLITE_BUSY`, `SQLITE_LOCKED` and `SQLITE_FULL` (and the `SQLITE_AUTH` pair of record O): the real Message leaf, its savepoint's `RELEASE` and `ROLLBACK TO` denied by an authorizer, and the cleanup result replaced at the leaf's typed cleanup boundary after the denial; all the assertions of the vector hold. An `SQLITE_IOERR` on either side is not exercised: the open question of the spec's Amendment 3 stands and the record-O default (nothing latches) is what the source does |

| Step | State at `2a7cb83e4` |
|---|---|
| 1 | Built as a development input (landed on `main` as PR #412, `53136a969`): retained `BEGIN`, the same-transaction `BUSY` `COMMIT` retry, the classified outcomes, the retained write with its reconciliation, the one episode with its two latches and the suppression of claims, and the actual accounting. It is not the genuine T10 freeze. The spec's "As built: the retained writer" lists what it does, the three readings it builds and the one open question (`SQLITE_IOERR` in a leaf's cleanup) |
| 2 | Not built at this head. The event producer (coalescing of several runs, the cut at 1,000 rows or 20 ms with the kept tail, the reconciliation of an unknown commit) is the first slice of T16 and is the first caller of the retained write; it is built in "As built: the event producer, first form", below |
| 3 | Not done: it needs the integrated head of steps 1 and 2, and issue 127's proofs stay open |
| 4 | Held. The freeze, the physical R142 corpus and issues 149, 167, 286 and 368 stay as the Status table listed them (issues 149 and 368 have closed since, by PRs #442 and #427), and the deterministic admission fixtures of issue 408 are not changed by this member |
| 5 | Not started; no credit goes to a caller that is not implemented |

**As built: the event producer, first form** (step 2 of the table above; the landing order is #400, #385, #406, #411,
#412, #413, then this member). This section states what the producer's source does and which tests show it. It is a
development member on the integrated head `07fecf1ed` (tree `a6fed4bed`; the producer reached `main` afterwards as PR #420
`a5b617332`, PR #425 `6a9cbe8bc` and PR #427 `24c40bcf4`, and the heads named here are development heads, not squashes): the event commit `9b55edbf4` (a new module and
its tests, all in `orch-infra`) on the corrected writer `2a7cb83e4`, the deterministic admission fixtures of issue 408
(`881dfa473`: `cfg(test)` options of the storage and tests, and a rewrite of `sqlite_public_writer`), the as-built writer
documentation of the section above (`bf65624a3`) and the landed #400 and PR 385 composition (`44bae17a7`). The traits, the
schema, authentication and provenance are unchanged: the frozen port is untouched, and the producer is a SQLite-only type
that submits through `SqliteStorage::retained_write` on the `Events` lane with no deadline. It is **not** the genuine T10
freeze, not the acceptance of issue 127, and not wired to the daemon or to a collector. The commit hashes in this section
and in "As built: the event producer, encoded form" record the development heads at which the source was read and the
tests were run; they are the evidence of those runs, and a section is found by its name.

Run on Linux at `07fecf1ed` in a private checkout with its default target, synthetic data and no network:
`cargo test -p orch-infra --lib sqlite::` 650 passed, 0 failed, 1 ignored (62 of them in `sqlite::events`: 7 planner tests
in `producer::tests` and 23 against a real writer in `tests::producer`); the six public SQLite targets 28 passed, 0 failed,
1 ignored (`sqlite_event_producer` 2, `sqlite_public_writer` 11, `sqlite_storage` 1, `sqlite_storage_bridge` 4,
`sqlite_storage_crash` 5 with its 1 ignored child process, `sqlite_task_cursor` 5); `storage_conformance` of `orch-engine`
475 passed, 0 failed. A whole `fast` run of the integrator on the same head **failed**: 6,654 passed, 2 failed and 10
ignored, the two being `remote_peers` cases of `orch-cli`
(`s19_failed_status_save_and_socket_loss_block_new_dispatch_until_recovery`, "Address already in use", and
`s23_sigterm_while_offline_keeps_the_remote_run_and_the_restart_resumes_it`, "timed out waiting for w1 online") on a host
that the gate recorded at a load average above 150 and up to 88 foreign builds; no SQLite test failed. That red stays on
record and no rerun is recorded here. No passed whole `fast` run, no hosted run and no independent code or security review
of this head is recorded here, and no vector below is accepted.

The producer in six parts. `EventProducer::new(storage, options)` starts one task that owns every numbered batch until the
writer has answered for it. `submit(EventBatch)` queues one run's batch and returns a `Submission` to await (dropping it
cancels nothing). `flush()` waits until what was submitted before the call has been answered. `close()` stops intake, lets
what waits be answered and ends the task.

| Part | What the source does | Tests at `07fecf1ed` |
|---|---|---|
| Coalescing | The batches that wait, of any number of runs, go into the next transaction together in arrival order, and a run's events keep their order. A transaction has one caller, so batches of another caller or project wait for a later one, and a later batch of a run does not overtake an earlier batch of that run that is still waiting. One producer has at most one transaction in flight, so the event lane holds the one transaction that R26 allows. An empty batch takes a turn for its lease check (one statement over no event). A batch whose lease is stale (`StaleEpoch`) or whose events are invalid is answered alone; it wrote nothing and the others still commit | `producer::tests::the_waiting_batches_of_several_runs_share_one_plan_up_to_the_bound`, `another_caller_waits_and_its_run_is_not_overtaken`, `a_lone_replan_takes_the_first_batch_only`, `an_empty_batch_takes_one_turn_for_its_lease_check`; against a real writer `waiting_event_batches_share_one_transaction`, `batches_of_another_caller_never_share_a_transaction_and_runs_are_not_overtaken`, `a_stale_run_is_refused_alone_and_the_others_in_its_transaction_commit`, `an_empty_batch_still_checks_its_lease`; public `collector_batches_of_several_runs_reach_storage_exactly_once_and_in_order` |
| 1,000 rows | A transaction is planned to hold at most 1,000 rows, counted from each event's stored form: one row, or two when the event's JSON is over the inline limit and its payload goes behind a blob reference. The cut falls inside a batch when it must, and exactly 1,000 rows are one transaction | `the_cut_falls_at_exactly_1000_rows_and_the_tail_is_kept`, `an_event_with_a_blob_costs_two_rows_and_the_cut_counts_them`; against a real writer `bulk_work_is_cut_at_1000_rows` (1,001 events become transactions of 1,000 and 1 rows, as the writer counted them), `exactly_1000_rows_is_one_transaction`, `events_with_a_blob_are_planned_by_the_rows_they_change`; public `a_batch_over_the_row_bound_commits_in_order_with_its_tail_in_the_next_transaction` |
| 20 ms | Time is read between statements, never inside one, from the producer's clock (`EventProducerOptions::now`, the system clock by default). A statement holds up to 32 events, or one event that has a blob, so that is the grain of the cut, and one statement always runs, so the tail keeps moving. A statement that runs long is not interrupted: the writer's own measure of the actual rows and elapsed time, the `COMMIT` included, counts the transaction once in `writer_txn_over_bound_total`, and the producer counts nothing. A time cut is taken at the start of a statement after at least 20 ms of statements, and the `COMMIT` follows, so a transaction that the producer cut by time is also counted by the writer (I2, below) | With a clock that moves 7 ms at every reading, `the_twenty_millisecond_cut_falls_between_statements_and_keeps_the_tail` (200 events become transactions of 96, 96 and 8 events, the first two cut by time); `a_cut_always_lets_one_statement_run_so_the_tail_keeps_moving` (a clock that jumps an hour: 32, 32 and 6 events); `an_atomic_operation_over_the_bound_runs_whole_and_is_counted` (a `COMMIT` that is busy twice: one increment of the counter for the transaction, not three); `the_real_clock_may_cut_anywhere_and_every_event_still_commits_once_in_order`. Where the real clock cuts is not tested |
| Retained tail | What is not committed stays in the producer, in order, and is planned again after the transaction that did commit; a batch is released from memory only on a known commit or a definitive refusal. What waits is bounded by three independent limits (at `9b55edbf4` only the first existed): 16,384 events (`queue_limit`, also the most one batch may hold), 4,096 batches (`batch_limit`, an empty batch counting as one) and 256 MiB of accounted bytes (`byte_limit`, metadata included). A batch that would pass one of them only because other batches wait is returned whole to its collector as `Rejected::Full` to be submitted again; a batch that could never fit, over the event limit or over the byte limit with nothing waiting, is returned whole as `Rejected::TooLarge`. An empty queue accepts no batch over a limit. (The earlier reading, that an empty queue accepts a batch of any size, is not what the source at `4e80198f0` does; "As built: the event producer, encoded form", below.) | `a_consumed_prefix_is_not_planned_again`, `runs_are_cut_together_in_order_and_each_keeps_its_own_tail`, `too_many_waiting_events_return_the_batch_to_its_collector`, `closing_answers_what_waits_and_refuses_more`; at `4e80198f0` also those of the "As built: the event producer, encoded form" table below |
| Rebuild | After a confirmed noncommit with a retryable cause (`retryable()` of the attempt), the same transaction is built again from the retained input as a new request of the same retry episode, so the episode's backoff and its suppression of claims carry over. A submission that the writer's queue refuses with `overloaded` (found by that text, because the port gives the answer no type) ran nothing and is tried again after 25 ms, doubling to 250 ms, without a limit. A failure that is not retried, while the writer has not failed, answers one batch alone: a coalesced transaction is planned again with its first batch alone, so that one batch's failure does not answer for the others | `a_known_rollback_is_rebuilt_from_the_retained_input_and_commits_once` (`SQLITE_FULL` injected once at `COMMIT`: two attempts, one receipt, rows once, claims not suppressed afterwards), `a_batch_behind_another_connections_write_lock_commits_once_it_is_released`, `an_admission_the_writer_refuses_is_kept_and_committed_later`, `a_batch_the_store_cannot_hold_fails_alone_and_the_runs_beside_it_commit` |
| Reconcile | After an unknown commit the producer reads the database before it submits anything again: with a snapshot of the bound caller it pages through the sequence range that each stored step carried and compares every event with its input (at `4e80198f0` it reads each stored row by its sequence number and compares its time, type and payload bytes with the frozen encoding of the input). All found and equal: the commit happened and the batch is answered from the attempt. None found: a rebuild if the cause was retryable, and if not a failure handled as in the row above. Some found, a stored event that differs, or a read that fails are errors: the check is tried up to five times (20 ms, doubling between tries) and the producer then fails closed. A producer that fails closed, or whose writer has failed, answers every waiting batch with its own counts, refuses later submissions (`Rejected::Closed`), and sets `SubmitFailure::outcome_unknown` on the batches of the transaction whose commit it could not establish, so a collector must not make a gap row of them on that answer | `an_unknown_commit_that_was_durable_is_reconciled_and_never_replayed` (one attempt, rows once), `an_unknown_commit_that_was_lost_is_rebuilt_only_after_the_database_says_so` (the commit loses its rows: two attempts), `reconciliation_answers_for_all_none_or_neither_of_the_expected_rows`, `a_commit_that_cannot_be_reconciled_fails_closed_and_says_its_outcome_is_unknown`, `a_second_consecutive_io_error_fails_the_writer_and_answers_every_waiting_batch` |

Those failures are injected through the writer's test-only commit probe (a `SQLITE_FULL`, a `SQLITE_BUSY` and a
`SQLITE_IOERR` result at `COMMIT`, and a commit that really runs and is then reported as failed); no real `SQLITE_FULL` or
`SQLITE_IOERR` is provoked. The reconciliation compares every row of each step that stored something, including a
duplicate that an earlier commit had already stored. A step that mixes such duplicates with new rows has no test, and how
that case is answered is a reading of the source that the review of this member has been asked about, not a finding.

**Time cuts and the over-bound counter (I2; decided 2026-11-27: the writer's accounting is kept and documented).** The
independent review of the integrated head (finding I2) recorded that every time-cut transaction raised
`writer_txn_over_bound_total` (11 of 11 in its probe). That follows from the two predicates. The producer cuts at the start
of the next statement once `now() - started >= 20 ms` (`producer.rs`, `MAX_WORK`), so the transaction has already run at
least 20 ms of statements; the writer's `rows > 1000 || work > 20 ms` (`writer/policy.rs`, `accounting`) takes `work` from
the end of `BEGIN` to the end of the attempt, the `COMMIT` included (`writer.rs`, `execute_episode`), less its own backoff
waits. At `07fecf1ed`, on Linux, a probe with the system clock (three runs of three batches of 2,000 events, test code
not kept) counted 8 of 8 time-cut transactions in each run, from 20.2 to 21.5 ms and 640 to 736 rows each, and counted the
uncut last transaction in one run of three (28.1 ms; the others took 8.9 and 13.7 ms and were not counted). The decision is
to keep the measured elapsed time, `COMMIT` included, so the counter means "a transaction that cost more than the bound,
whatever ended it" and cannot tell an ordinary divisible batch from an indivisible operation; cutting earlier by an estimate
would not make the count exact and would change the metric's contract. What this documentation now says: R27 and "The cut
(R27)" in the spec, the spec's "What the counter does not tell (I2)", ARCHITECTURE's "Retry and retained writes" and "Event producer" bullets
and the two rows above. What remained for source owners when this was written: the producer's module comment (`producer.rs`, the
"Actual work" paragraph) said that only an indivisible event over the bound is counted by the writer (it was corrected in
`4be221c11`, which `c51daaea9` and `4e80198f0` contain: it now says that the writer also counts a transaction that the
producer cut by time); the helper
`assert_counted_by_time_alone` compares the counter with the writer's own flag, so no test asserts the count of a real-clock
time cut either way (still so at `4e80198f0`); and AP8's phrase "lane waits are budgeted only while that count is zero" predates this reading.

The public surface is exported from `orch_infra::sqlite` and is used from outside the crate by the integration test
`sqlite_event_producer`: `EventProducer`, `EventProducerOptions` (`now`, `observer`, `queue_limit`; and, from `4e80198f0`, `batch_limit` and `byte_limit`), `EventBatch` (caller,
run, lineage, epoch and the numbered events), `Submission`, `SubmitFailure` (the error, the counts committed before the
failure, the number not stored and `outcome_unknown`), `Rejected` (`Full`, `Closed` and, from `4e80198f0`, `TooLarge`) and `TransactionReport` (the runs, the
events, whether time cut it, the attempts and the writer's accounting of the transaction that committed). None of them is
part of the frozen traits of `docs/TRAITS-FROZEN.md`.

| Step | State at `9b55edbf4` |
|---|---|
| 1 | As at `2a7cb83e4` above; the integrated head adds the producer, the admission fixtures and the landed #400 and PR 385 composition |
| 2 | Built as a development member (on `main` since PRs #420, #425 and #427) and not wired: the six parts above. Outside it, by the producer's own header: the numbering of an event at its handover and the counters at start and stop (R61, R139), the collector's buffer and its gaps (R63), pruning, an export of the counter, and every caller in the daemon (T16's remaining work) |
| 3 | Not done. This member has a test close to several of step 3's cases (rows and their order, the grouping, the 1,000 and 1,001 boundaries, the 20 ms boundary by a fake clock (the count of a real-clock time cut is asserted by no test, I2 above), the oversize count, a real lock, a second consecutive `IOERR`). It has none for `SQLITE_FULL` on every attempt, for a deadline withdrawal (the producer's retained write has no deadline) or for an idle writer, and issue 127's proofs stay open |
| 4 | Held. At this head R127's rule (a read older than 30 s while the backlog is over 256 MiB) and the checkpoint job have no code (`6706afcbc` adds the rule's adapter side: "As built at `6706afcbc`" below); the physical R142 corpus, the final proofs of issues 149, 167, 286 and 368 (149 and 368 have closed since, by PRs #442 and #427), R140, every method of the port, the landings and a current merge CI run all remain, as the Status table lists them |
| 5 | Not started; no credit goes to a caller that is not implemented |

**As built: the event producer, encoded form** (the producer's admission, retained form and reconciliation, step 2 of the table above, read
at a later development head than the first form). Source read: `4e80198f0ca62b45572ad7d86a7216f3eb500a40`, tree
`6db7dc8eb6d1636f1b9397b409773b0ecdba6cd7`, on `c3d009ab9` (test-only: the principal capacity refusal tests and a longer timeout in
one storage test), on the integrated candidate `c51daaea9` that this plan's earlier rows read. Two production commits follow
`c3d009ab9`: `d169de765` (the producer retains each event as its bounded encoded payload) and `4e80198f0` (the producer's vacant
queue allocations are released; one file, 7 lines). A third production commit follows `4e80198f0`: `c33037e98` (tree
`b8abd8e1bb169589d198222c00e8836b5e99a17e`, "refund encoded admission before terminal receipts"), which changes `producer.rs`
(18 insertions, 1 deletion) and the producer's tests (20 insertions, one new test) and nothing else; the `crates/` tree of
`c33037e98`, `d2c1c4086`, is the `crates/` tree of the draft train at `60a989256` (a development head; the encoded form is on `main` as PR #427, `24c40bcf4`, and the squash's tree is not compared here), so the table below is read at the
sources of that tree, and the head `4e80198f0` names the representation and the admission that the correction leaves as
they were. From `c51daaea9` to `4e80198f0`: 9 paths under
`crates/orch-infra/src/sqlite/`, 703 insertions and 156 deletions, and no manifest, lock file, schema, authorization or trait
change. It was a *usable* development implementation and not the full candidate freeze (its freeze record says
`genuine_full_freeze: false` and `readiness: false`), it has no independent review, no hosted run and no whole `fast` run, and it
is read here, not accepted. It implements the contract that the lead decided on 2026-11-27 (decision I3, option 2): under the
defaults, one otherwise valid indivisible event whose encoded payload is at most 64 MiB, submitted to an empty open producer with
admissible metadata, fits whatever its JSON shape, while occupied capacity, closure, the event and batch limits and the metadata
charges keep their ordinary meanings. The spec's "As built: the event producer" states the behaviour; this section lists the
tests and the runs. A name in the table without a path is a real-writer test in `sqlite::events::tests::producer`; a name that
starts with `producer::tests::` is a planner or unit test in `sqlite::events::producer::tests`.

| Part | What the source does | Tests at `4e80198f0` |
|---|---|---|
| Encoded form | `events/encoded.rs` (`EncodedEvent`): the sequence number, the time in milliseconds, the static type and one `Box<str>` that holds exactly the whole-event JSON that `serde_json` writes for the physical encoder, kept with no fresh parse and no decoded tree. `Measure` serializes the borrowed original through a bounded writer: a checked size sum against the bytes still free, a fallible exact reservation that grows by at least 64 KiB at a time and never past the remaining allowance, and a shrink to the exact length. The charge of an event is that length plus a fixed record; the reserve for compact object entries and the charge of an array's capacity are gone | `producer::tests::every_shape_retains_exactly_its_serialized_payload_without_value_allocations` (a 160-deep nesting with escaped text, the largest `u64` and a negative fraction: the bytes equal the encoder's, an exact limit fits and one byte less refuses), `producer::tests::an_event_is_encoded_only_as_far_as_the_limit_and_the_limit_is_exact`, `producer::tests::the_blob_threshold_is_pinned_at_equality_and_the_size_is_the_encoded_one`; `encoded_dense_shapes_fit_the_default_producer_and_store` (an array of 100,000 objects and an array of four million numbers: each admitted by the default producer, stored, its text read back equal to the encoder's, and nothing retained afterwards) |
| The 64 MiB ceiling | An event of at most 67,108,864 encoded bytes is admitted by an empty producer with admissible metadata, as a scalar or in a container of any density; one byte more still fits the 256 MiB and fails alone at its statement. The default byte limit is four times `MAX_BLOB_BYTES` | `encoded_boundaries_store_exact_physical_bytes_and_isolate_plus_one` (exactly 67,108,864 bytes as a string and, in a second pass, as the last element of an array of four million numbers: stored as one blob whose file has that size and the hash of the encoder's bytes, the row's time and type those of the encoder, the rows in order 1 and 2; one byte more fails alone, `outcome_unknown` false and one event not stored, while the batch beside it commits), `producer::tests::the_default_envelope_holds_a_whole_blob_with_room_beside_it` (compile-time bounds), `a_full_queue_refuses_a_large_batch_without_encoding_it_and_the_default_envelope_takes_a_blob` |
| Independent limits | 16,384 events (also the most one batch may hold), 4,096 batches (an empty batch counts) and the byte limit are checked separately; the cheap checks precede any encoding and the walk stops at the first event that does not fit | `a_first_batch_over_the_event_limit_is_returned_whole_and_unencoded` (exactly the limit is admitted on an empty queue, one more is `TooLarge` and nothing is encoded), `empty_batches_saturate_their_own_limit_and_the_capacity_comes_back` (a limit of three batches, the fourth is `Full`, all capacity returns), `the_byte_limit_is_exact_and_a_batch_past_it_is_returned_whole` (a byte limit equal to what a batch holds admits it, one byte less is `TooLarge`), `an_event_that_does_not_fit_stops_the_encoding_of_the_rest`; `producer::tests::a_batch_is_measured_until_the_first_event_that_does_not_fit` |
| Metadata | The strings of the caller, the principal, the run and the lineage are charged at their capacities, eight times, and one run name for each of the first 1,000 events; a fixed amount per batch and per event. An empty batch has a charge of its own | `metadata_alone_counts_against_the_byte_limit`, `producer::tests::metadata_is_counted_at_its_capacity_even_with_no_events`, `producer::tests::metadata_reserves_eight_copies_and_only_1000_statement_names`, `metadata_spares_are_refused_and_payload_spares_are_released` (nine shapes: an oversized spare capacity in the run, the lineage, the project or the principal is refused whole as `TooLarge`, the returned batch equals what was sent and the run string keeps its pointer and capacity; a spare inside an event's time or data is not retained and the event is stored), `principal_spare_fields_are_returned_whole_before_encoding` |
| Ownership of a refusal | The caller's batch is owned until the final admission under the lock; every refusal, the concurrent recheck included, returns it whole, and its allocations are dropped only after admission | `same_batch`, the helper of the tests above (the returned batch equals what was sent); `concurrent_submissions_never_exceed_the_byte_limit` (six rounds of 16 threads against room for one: exactly one is admitted and the held bytes never pass the limit) |
| Release | One charge per batch, shared by the queue entry, the plans, the attempt copies and the reconciliation's rows; it is returned when the last owner drops. The queue's vacant slots are shrunk when batches leave. At `c33037e98` the answer of a batch follows the refund: an answer whose outcome is known is kept in the charge and sent once, by the last owner, after the bytes are returned; an answer that says the outcome is unknown (`outcome_unknown`) is sent at once, with the bytes still charged while a callback or reconciliation owns part of the batch | `capacity_returns_after_completion_after_a_refusal_and_exactly_fills_again`, `encoded_budget_stays_charged_through_in_flight_ownership` (a plan whose commit is complete but whose observer has not returned still holds the bytes and the next batch is `Full`; after the release the producer holds `(0, 0, 0)` and admits it), `a_panic_in_the_clock_answers_every_held_batch_and_closes_intake`, `a_panic_in_the_observer_answers_what_it_completed_and_then_everything_held`, `observer_panic_on_the_last_commit_closes_intake`, `a_waiting_flush_is_released_when_the_task_panics`; from `c33037e98`, `an_answered_encoded_batch_has_already_returned_its_exact_budget` (a byte limit equal to what one batch holds; 1,000 rounds of submit, answer and submit again, each admitted, with `(0, 0, 0)` retained after every answer; the 1,000-round regression failed before the correction, 0 passed and 1 failed, with 2,437 bytes still charged at an early success receipt, as the correction's logs record) |
| Reconcile | The frozen bytes of the input are compared with the stored row, one row at a time, through the original read view; a blob is loaded and checked by `DiskBlobStore`; no decoded tree and no callback replay. All, none or a divergence, as before | `encoded_unknown_commit_reconciles_escaped_ordered_numbers_and_accepted_nesting` (a commit that ran and was reported as failed: one attempt and no replay; the stored time, type and payload equal the encoder's for a 160-deep nesting with escaped text, the largest `u64`, `-0.0` and `1.25e100`, a map of two keys in insertion order and a timestamp with an offset), `an_unknown_commit_that_was_durable_is_reconciled_and_never_replayed`, `an_unknown_commit_that_was_lost_is_rebuilt_only_after_the_database_says_so` |

The shared retained path is one source change and not a second implementation: `RetainedWrite::attempt` and the producer's
typed `attempt_unit` run the same code in the same episode, the producer's callback reaches the database through the same
`event_operation` guard and the same single `append_rows` statement implementation as the earlier `append_with_blobs`, and a
reconciliation reads through the `SqliteStorage::snapshot` helper that `Storage::read` also uses. The writer and storage tests
that cover those paths are in the count below. Between `c51daaea9` and `4e80198f0` the only change to a test outside
`sqlite::events` is the longer timeout (3 s to 30 s) in `an_idle_owned_snapshot_expires_and_releases_backlog_before_its_idle_timeout`.

Runs, on Linux in the producer's private checkout, with its default target, synthetic data and no network, as its logs record
them for the tree `6db7dc8eb`: the focused library run of `sqlite::events`, `sqlite::storage`, `sqlite::writer` and
`sqlite::read_pool` of `orch-infra`, **225 passed, 0 failed** (92, 61, 59 and 13), `cargo clippy` on `orch-infra` and the
formatting check exit 0, no output. The new dense-shapes test, run against the producer of `c3d009ab9` before the change, failed
at its first shape, the array of 100,000 objects (`dense shape 0 below 64MiB must fit`). The correction `c33037e98` has its own
record: **226 passed, 0 failed** in the same focused set on its tree `b8abd8e1b`, clippy and the formatting check exit 0, and the
new regression test 0 passed and 1 failed on the producer of `4e80198f0` and 1 passed on the corrected one. This revision ran the
focused set again on the `crates/` tree `d2c1c4086` (a clean worktree of `60a989256`, Linux, synthetic data, offline, private
`HOME`, `TMPDIR` and `XDG` directories, default target on the task's volume): **226 passed, 0 failed** with `--test-threads=16`.
Two earlier runs of the same set with the default thread count, on a host at a load average of 60 to 90, failed: 225 passed and 1
failed (`waiting_event_batches_share_one_transaction`, whose assertion is that a transaction of 12 rows took less than 20 ms of
wall time) and 216 passed and 10 failed (each answered `overloaded`: nine event-producer tests at their own lease claim, a
`Claims` transaction, `events/tests/producer.rs:95`, and one retained-writer test at a reconciliation read,
`storage/retained.rs:640`). The first test passed alone straight after. These are failures of host load in tests that depend on wall time, recorded and not hidden; none is
a failure of an assertion about the receipt or the charge. The earlier counts stay with their
heads and are not restated here as results of this one: 650 passed, 0 failed, 1 ignored in the SQLite library and 28 passed in
the six public targets at `07fecf1ed` (above, with that head's failed whole `fast` run), and 160 passed, 0 failed in the
`sqlite::events::`, `sqlite::read_pool::` and `sqlite::storage::` modules at the test-only `c3d009ab9`, a development result and
not a qualification. The regression tests of the retained writer that `6b75babbe` added are preserved: the test suffix of
`storage/retained.rs` has the same SHA-256 (`fccaac74…9268`) as at `6b75babbe`, although the production part of that file
changed, and `writer/tests/mod.rs`, `writer/tests/retained_bounds.rs` and the changelog fragment
`sqlite-retained-writer-regressions.fixed.md` are the same blobs. Not run: a whole `fast` gate, a hosted run, `cargo xtask
changelog check`. Held and unchanged: an independent code review and a targeted security review of the changed representation,
the physical R142 corpus, the final proofs of issues 149, 167, 286 and 368 (149 and 368 have closed since, by PRs #442 and #427), R140, the T15 schedule of the checkpoint job and of
pruning, the first Task-authenticated production call (issue 397, deferred), the full candidate freeze and the T10 acceptance.
The producer's own comments still describe the earlier representation in places (the figure of `QUEUE_LIMIT_BYTES`, the charge
of a batch's strings, the field comment of `Pending::consumed` and the claim that capacity is all returned when the producer
fails, among others); the corrected comment text is supplied to the builder as a comment-only patch (regenerated against the
`producer.rs` of `c33037e98`, which also states the receipt order) and is not applied by this documentation.
A later source head, `7776c83b9` (tree `68fe13f1e`, the builder's), changes only the two fixed amounts of the charge and
adds tests. At that head the per-batch amount (`BATCH_FIXED_BYTES`) and the per-event amount (`EVENT_FIXED_BYTES`) are a fixed
reserve that does not depend on the encoded size of any event. It covers the spare capacity of the vectors that a batch keeps
alive at the same time (the queue, the plan, the steps and the expected rows), because a vector that is filled by pushes can
hold more slots than it has elements (257 elements give a capacity of 512). The permanent test
`metadata_reserve_covers_simultaneous_vector_capacities` is the test of that reserve. The limits are unchanged: the byte limit of
256 MiB and the allowance of 64 MiB for one indivisible event, whatever its JSON shape, are as described above, and the
statements of this section about the metadata charged at capacity and the answer that follows the refund hold as written. The
counts and runs of this section stay with `4e80198f0` and `c33037e98`, and no run of `7776c83b9` is recorded here. A second
comment-only patch, against that head, corrects the comments that the first one left describing the earlier amounts.

| Step | State at `4e80198f0` |
|---|---|
| 1 | As at `2a7cb83e4` above |
| 2 | Built as a development member (on `main` since PRs #420, #425 and #427) and not wired: the six parts of "As built: the event producer, first form", with the admission, the retained form and the reconciliation of the table above. Outside it, unchanged: the numbering of an event at its handover and the counters at start and stop (R61, R139), the collector's buffer and its gaps (R63), pruning, an export of the counter and every caller in the daemon |
| 3 | Not done, as at `9b55edbf4`; issue 127's proofs stay open |
| 4 | Held, as at `9b55edbf4` |

**As built at `6706afcbc`** (R127's adapter side and the physical R142 corpus: one commit on `07fecf1ed`, a development
input and not the T10 freeze, which landed on `main` afterwards as PR #424, `e087144be`, and was not read again on that squash; the landing order of the members above is unchanged and is not decided here). It is read from
the source and from this writer's own runs on Linux (a private checkout, synthetic data). It is not a review, not a whole
`fast` run, not a hosted run and not an acceptance, and it changes no trait, schema or authorization (Amendment 3's
runtime obligations are unchanged, and no first Task-authenticated call is credited to issue 397).

| Part | State at `6706afcbc` |
|---|---|
| R127, adapter side | Built, development head (on `main` as PR #424, `e087144be`), unwired (the spec's "As built: active readers and the passive checkpoint"). One passive checkpoint on a connection of its own (`ReadPool::checkpoint`, `SqliteStorage::checkpoint`) takes the backlog from its result, (frames in the log minus frames copied) times the page size, never from the file's length. Only a read that is both older than 30 s and under a backlog over 256 MiB is interrupted, each once (both limits strict). The interruption stops the running SQL, refuses SQL that begins afterwards (a progress handler), retires that one owned snapshot and answers `snapshot_expired`; a fatal observation made first is answered as `storage_unavailable`. It is a typed `SqliteError::SnapshotExpired` inside the adapter and the same message text at the port, so the error representation of record N stays open |
| R127, not built | The checkpoint job's schedule (the 5-minute timer and the 64 MiB size trigger), R137's outcomes and its repeat report, `wal_bytes` and `wal_file_bytes`, `orch db status`, the commit callback's running count of the backlog (R126) and every daemon call. T15 owns these, and the daemon does not call `checkpoint()` |
| Permanent tests of R127 | `read_pool::active::tests::exact_limits_do_not_expire_and_interruption_counts_once`; `read_pool::tests::active::actual_checkpoint_backlog_and_age_are_both_required_and_a_long_file_is_not_backlog`, `::both_limits_interrupt_current_sql_and_caught_interrupt_cannot_publish_a_snapshot` and `::sql_started_after_checkpoint_expiry_cannot_escape_the_progress_guard`; `storage::tests::active_checkpoint_expiry_interrupts_owned_sql_and_expires_that_same_snapshot`. R127's requirement row still names `sqlite_pool.rs` tests that do not exist; these are the tests that carry the rule. Run here on Linux (`cargo test -p orch-infra --lib`, the development profile): `sqlite::read_pool::` 11 passed, 0 failed; `sqlite::storage::` 57 passed, 0 failed (the 11 include the four tests of `read_pool`, the 57 the one of `storage`) |
| What those tests do not show | Each one makes a read older by a test-only call (`ActiveReads::age_for_test`) or injects a clock, so none waits 30 s and none shows the 30 s on a real clock. The 256 MiB is real: they write 257 or 258 MiB. The checkpoint's other outcomes (busy, partial copies) and a non-WAL database are not tested. The two numbers stay proposals that no measurement backs (R127) |
| Physical R142 corpus | In the source as test code only (`cfg(test)`, crate-internal): `r142_harness.rs`, a borrowed bridge that drives `EntityWrite`, `EntityRead` and `NativeSql` on one transaction with the shared `FailureState`, and `r142_physical.rs`, the retained corpus of 22 tests (about 1,600 lines) that reads stored-data damage as the typed `SqliteError::EntityCorrupt`. It compiles, and all 22 tests passed in this writer's Linux run in the development profile (one filtered `cargo test -p orch-infra --lib` run of the `sqlite::read_pool`, `sqlite::r142_physical` and the one `storage` test above: 34 passed, 0 failed, in 2,513 s; the longest test, `every_variable_slot_and_environment_name_crosses_the_physical_disk_boundary`, which writes 64 MiB and 128 MiB values through every text slot, also passed alone in the release profile in 85.5 s). No public `Storage` adapter registers, and the whole current qualification of the corpus (a whole `fast` run, a hosted run, the review) is not recorded here; no count of the corpus beyond that run is claimed |
| Held | Unchanged: the freeze, the final proofs of issues 149, 167, 286 and 368 (149 and 368 have closed since, by PRs #442 and #427), R140, every method of the port, the landings, the checkpoint job and its schedule (T15), a current merge CI run and the T10 acceptance. This member does not change the event producer or its held items |

### One retained producer per writer (issues 448, 456 and 461; before T16 wires the event producer)

The contract is in the spec's "One retained producer per writer", first read at `77376bc6c` (`main`) and at `fd81eacc3`, the
frozen head of PR #459, and read again on `main` at `23ffdc838` (after #459, #466, #486 and #488), which is the state this
subsection describes. This subsection is what T16's PR does with it. It is not a ruling of the owner, and no code
changes with this documentation.

**T16 must (the wiring PR's acceptance, each with a named test or a recorded check):**

| # | Obligation | Check |
|---|---|---|
| 1 | Construct one `EventProducer` for each `SqliteStorage` and name its owner in the wiring (the daemon object that opens the storage). A second construction on the same storage is a defect of the wiring: the PR either makes it impossible by construction or refuses it, and a test or the type shows that | The named test or the type; a grep of the PR shows one production call of `EventProducer::new` |
| 2 | Give no other owner a `RetainedWrite` that rebuilds after a rollback. Ordinary writers use `Storage::write` or `Writer::submit`, one attempt each. A second rebuilding owner needs the design that the spec names (its own slot or a bounded queue, and the meaning of R26, of the sixty seconds and of the claim suppression for two open episodes) in a spec, plan and ADR change before its code | Review of the PR's callers of `retained_write` and `submit_episode`. On `23ffdc838` the non-test callers of `retained_write` are `EventProducer::drive` (the one retained producer) and `Storage::write`, which attempts once and drops its token; `submit_episode` is called by `RetainedWrite::attempt_unit` and `WriterHandle::submit_after` |
| 3 | Keep the producer's retained write at `deadline = None`. A deadline would make the episode withdrawable at it, and a refusal after `Episode::prepare` leaves its outcome `NotStarted`, which is a known noncommit | The producer's call (`drive`); no change to `retained_write(.., Lane::Events, None)` |
| 4 | Reconcile an unknown COMMIT only through `reconcile_encoded`. The generic `RetainedWrite::reconcile` has no `commit_attempted` guard (issue 456 N1, now issue 465, open): a first production caller of it adds that guard, or an equivalent enforced precondition, in the same PR, and the guard is tested with a preexisting durable identity and a callback that never reached COMMIT, and with a genuine uncertain COMMIT that still reconciles | A test of the guard if the generic reconcile gains a caller; otherwise a grep that it has none (on `23ffdc838` its three callers are tests in `storage/retained.rs`) |
| 5 | Treat `overloaded` from `attempt_unit` (an admission refusal, no callback run) as pressure while no failure is latched, and anything else as the answer. Do not read an `overloaded` inside a receipt as pressure: it is the deadline withdrawal and never commits | `an_admission_the_writer_refuses_is_kept_and_committed_later` stays green; no new retry arm |
| 6 | Leave the failure rules as they are: a failure that the producer cannot answer per batch (`fail_all`) closes its intake and answers every held batch, and a writer that has latched a failure ends the producer the same way (the spec's "Reconcile") | Issue 456's tests, on `main` since #466 and green: `sqlite::events::tests::producer::two_uncertain_commits_reconciled_absent_report_storage_unavailable_and_close_intake` (M6, M7) and `sqlite::storage::retained::tests::refused_commit_does_not_mark_the_next_callback_only_failure_as_committed` (M2) |

**What this contract does not prove, and who owns each part (status on 2026-11-28, `main` at `23ffdc838`):**

| Open point | Owner | State |
|---|---|---|
| Issue 456: a refused COMMIT must not make the next callback-only failure reconcile as committed (M2); two uncertain commits reconciled absent report `storage_unavailable` with the right counts and cause and close intake (M6, M7) | Landed (#466, `4d415afb9`; issue 456 closed) | The three tests are on `main` and pass; with `p.commit_attempted = false;` commented out of `Episode::prepare` the selection of `sqlite::writer`, `sqlite::storage::retained` and `sqlite::events::tests::producer` fails that one test (146 of 147 pass; 136 of 136 passed without the line at `fd81eacc3`, before #466). With the fatal branch of `Reconciled::NotStored` disabled (M6) the producer test fails at its intake-closed assertion, and with the latch check removed from the `Rebuild` guard (M7) at its public-error assertion |
| Issue 465: the generic `RetainedWrite::reconcile` has no `commit_attempted` guard (issue 456 N1) | The SQLite goal lead routes the guard to the writer builder before the first production caller is admitted (T16 obligation 4) | Open. No production caller: the three callers are tests of `storage/retained.rs`, and the event producer uses `reconcile_encoded` |
| Issue 461 item 5 (the uncertain-COMMIT wording after a refusal) | This documentation, from the spec's "One retained producer per writer"; the comment in the header of `writer/policy.rs`, which still lacks the qualification, goes to the writer builder before a retained caller depends on a resubmission | Answered by the code and one throwaway test, repeated on `main`: the refusal cannot reach an unreconciled `Unknown`, and after a reconciliation that established absence the outcome was already a known noncommit. Issue 461 stays open: items 1 and 2 (the prior-latch expiry test and the snapshot comment), 3 (the comment of the occupied-slot test) and 4 (the vestigial queue of a policy test) are test and comment work that changes no sentence of this contract |
| Issue 457: three writer cleanups that #459 split off | The After 1.1 backlog | Not part of this contract |
| A second retained producer | Nobody; unsupported | New design, not scheduled |

**The throwaway test (not kept, not a permanent proof).** At `fd81eacc3`, and again on `main` at `23ffdc838` (the patch applied
unchanged and printed the same states), in `sqlite::writer::tests`, one test built an
`Episode` with a 200 ms deadline, called `mark_commit_attempted`, set `WriteOutcome::Unknown` with `RetryCode::Io` and
registered a failure; a second episode was registered and submitted into the continuation slot with `submit_episode`.
Results, from the run in the task's private checkout: after the deadline `check_retry_timeout` kept the unknown episode
registered; after the outcome was set to `RolledBack` (what `reconcile(false)` does) a `submit_episode` of it returned
`Overloaded`, its snapshot was `(NotStarted, None, zero accounting)`, `commit_attempted` was false and it was still registered; after the
deadline it was withdrawn (`retrying()` false) while `claims_suppressed()` stayed true for the other episode. The test
drives the writer's `submit_episode`, not a `RetainedWrite`: the token's own gate is read from `attempt_unit` and the existing
`authoritative_absence_releases_an_unknown_token_after_its_original_deadline` shows it for an unknown outcome. The reuse
of a token after a slot refusal has no test.

**Runs for this subsection.** On Linux, in a private checkout, with synthetic fixtures only.

- At `fd81eacc3` (before #466): `cargo test -p orch-infra --lib -- sqlite::writer sqlite::storage::retained
  sqlite::events::tests::producer` ran 136 tests; in the first run one failed
  (`incomplete_unknown_callback_preserves_its_failure_and_releases_every_charge`, an `overloaded` where the test expected
  success, with the host's load average near 277); it passed alone three times and the same set passed 136 of 136 with the
  reset removed. That red stays on record.
- On `main` at `23ffdc838`, the same command: 147 passed, 0 failed, 0 ignored. With `p.commit_attempted = false;` commented
  out of `Episode::prepare` (M2): 146 passed, 1 failed, `refused_commit_does_not_mark_the_next_callback_only_failure_as_committed`.
  The producer test `two_uncertain_commits_reconciled_absent_report_storage_unavailable_and_close_intake` alone: passes; with
  the fatal branch of `Reconciled::NotStored` disabled (M6) it fails at its intake-closed assertion, and with the latch check
  removed from the `Rebuild` guard of `EventProducer::reconcile` (M7) at its public-error assertion. Every mutant was reverted.
- The throwaway test above, applied to `main`: 1 passed.
- The first head of this documentation (`582b1d388`) had a local `fast` run that failed one test of 3,840 (`concurrent_submissions_never_exceed_the_byte_limit`,
  the fixture of issue 435, which passed alone three times), and a hosted `test` job that failed (run 46055545712:
  `daemon_dispatch_wake::writes_during_the_wake_tick_cause_at_most_one_follow_up_tick` and
  `daemon_engine::maintenance_reconciles_adopted_death_without_dispatch_or_idle_publication`, two tests of the daemon on
  the file backend that a documentation-only head does not touch). Both reds stay on record; the pull request records the
  disposition of the hosted failure and the runs of each later head.
- No review of the code is claimed here: the contract is read from the source, and nothing in it is accepted for T10.

### T12 workspace ownership port and process entry (R145)

The contract is the spec's R145 and "Workspace port and process entry", [ADR 0017](../decisions/0017-sqlite-storage.md)
decision 29 and `docs/TRAITS-FROZEN.md` Amendment 4, written on `main` at `aa7cb89c1` before any code. This subsection is
what the T12 slices do with it. It is the lead's ruling of 2026-11-28, not an answer of the owner, and no code changes
with this documentation.

**Slices.** Each slice has one owner and edits only its paths; a slice that needs a neighbour's file asks for a grant and
does not edit it. A change to a central registry (a module list, a crate-graph rule, a manifest) is a grant too.

| Slice | Paths | Delivers | Needs |
|---|---|---|---|
| W0, contract | the spec, this plan, ADR 0017 and `docs/TRAITS-FROZEN.md` | this text, signed by a fact check | none |
| W1, core | `crates/orch-core/src/workspace.rs`, `crates/orch-core/src/test_support/workspace.rs` | `TaskWorkspaceManager`, `LocalWorkspace`, `WorkspaceDirectory`, the double that applies R145 (1) to (3) in memory, its tests and the `compile_fail` doctest; `orch-core` stays independent of `orch-infra` | W0 |
| W2, helper | `crates/orch-infra/src/data_dir/confined.rs` only | a narrow, descriptor-relative comparison of an exact child with the entry at its name (device and inode) and the owned handle's handoff, built on the existing confinement primitives; raw descriptor details stay private. Owed since the owner's disposition of 2026-11-29 (the next subsection): the claim as a variant of the exclusive private create (beside `create_dir_private`, which keeps its behaviour), `remove_contents`, `remove_empty_child` and the mount-refusing open, with the corrected guarantees of the spec's WO8 | W0 |
| W3, workspace | `crates/orch-infra/src/workspace/**` only | `TaskWorkspaceManager` for `GitWorkspaceManager`: prepare, reuse, read, merge and cleanup checks of R145 (1) to (3), on the frozen W1 and W2, and the claim, fill and removal obligations WO1 to WO13 of the spec's "Claiming, filling and removing a task's directory"; the creation and fill of a new directory by Git is not held (H1 is decided: residual 6) | W1, W2 |
| W4, runtime | the existing engine and process scope of T12 | the real task id and recorded branch at each call; the handle from preparation to the held process; restart and completion | W3's verified candidate; open point 2 of the spec (open point 1 is decided: R146 and the section below) |

For the worktree merge marker exception, exercise a real conflict with a successful checked abort and
an abort failure. Verify the run diagnostic and task summary, preserved workspace, blocked dependent,
open admission for new work after a confirmed abort, and the fatal fence on Git errors. Verify waiting
cancels with and without keys, including lost reply and restart, and require the hosted
`s08b_real_worker_git_merge_conflict_requires_controller_review_and_blocks_dependent` proof.

Order: W0, then W1 and W2 in parallel, then W3, then W4. Work that does not need an input continues on its own inputs. A
change that two slices need to land together is one integration candidate, with the exact SHA and tree of every
contributor and a verified patch or bundle for each. The v1 port, the file daemon's callers and the engine's existing tests
are not edited by W1 to W3.

**What each slice proves** (names in R145's test cell; none exists yet):

| Slice | Focused commands to name in the receipt | Notes |
|---|---|---|
| W1 | `cargo test -p orch-core workspace` and the doctest | the double refuses a foreign branch and records nothing |
| W2 | the helper's module tests in `orch-infra` | an entry swapped after the listing is judged by its descriptor; the existing `confined_dir` tests stay green; the helper's share of the spec's WV1 to WV4, WV12 to WV14, WV20, WV25 and WV26 |
| W3 | `cargo test -p orch-infra workspace` | synthetic Linux repositories only; loose and packed refs; independent tasks A and B; a changed title; a restart with no state; no-follow and device/inode mismatch; exclusive creation; name loss; an injected folding listing; canary bytes and metadata after every refusal (unchanged in every row but WV12); native folding reported separately from the injected path, and a skipped path never counted as a pass; the vectors WV1 to WV32 of the spec's "Claiming, filling and removing a task's directory", of which WV30 to WV32 run real Git on native Linux and report what Git itself removed (residual 6) without ever asserting that Git preserves anything |
| W4 | `cargo test -p orch-engine --test workspace_ownership` and the existing `transactions`, `intents` and `leases` targets | each caller's id is bound independently of the stored branch; the entry is refused when the directory is replaced between preparation and spawn, and the child never runs; the handle is closed on success, refusal, cancellation and failure to spawn; shared and remote runs keep their controls |

Each code PR runs the development `fast` gate and records its reds as well as its greens. Each draft PR has one independent
code review, and a path and process security review because it touches file paths and process spawning. A new head restarts
review and CI. The supervisor merges after a successful Linux `check` and `test` on the actual merge, a clean merge state
and matching issue closures, as AGENTS.md says. The file daemon stays active until T24.

**What this does not move.** It releases the contract work only. The first-use and acceptance holds of T12 keep their
release events (issues 441, 134 and 110, R101 and R129, T24 and the lifecycle router), and the engine on port v2 stays
inactive. The spec's open points are decided by the lead, not by a slice: open point 1 is decided (the held-process port below); W4 cannot start its completion path until point 2 is.

### T12 workspace claim, fill and removal (R145 (2) and (7), owner's option A)

The contract is the spec's "Claiming, filling and removing a task's directory", [ADR 0017](../decisions/0017-sqlite-storage.md)
decision 31 and `docs/TRAITS-FROZEN.md` Amendment 4 rules 7 to 9, written on the documentation that already carries the held-process
contract (R146) and the process-start amendment, and on the frozen partial composition `5738d7a3d` (not on `main`). It is the owner's
disposition of 2026-11-29 on escalation 13 (option A, "amend the rule"), corrected by an independent security challenge, and
extended by the owner's disposition of the same day on escalation 14 (option 1, "accept as sixth risk"): Git's own cleanup of
a failed or interrupted initialization is a sixth same-user residual for 1.1, reassessed at 2.0.
No code changes with this documentation, and it supersedes the producer design (task tsk_hlNhG0p) wherever they differ.

**What it changes in the slices above.** W2 owes the helper's new operations (the claim as a variant of the exclusive private create,
`remove_contents`, `remove_empty_child`, the mount-refusing open of WO7) under the confinement owner or the successor that the
lead assigns, in `confined.rs` only. W3 implements WO1 to WO13 on the accepted helper, in `workspace/**` only, and uses
none of `git worktree prune`, `git worktree remove`, `git branch -D`, `remove_dir_all`, `create_dir_all` or `metadata` on its T12 path. W1 (core), the
held-process chain P1 to P3 and F, and W4 keep their scopes and are asked for nothing: no core signature, process port,
schema or wire changes (WO14). A change that one of them turns out to need goes through its owner after the freeze.

**Order.** The contract is accepted before any implementation is routed (a frozen-contract review, then the lead's
acceptance). Then W2, then W3. Nothing within W3 is held by H1: the creation and fill of a new directory by Git, reuse, entry,
diff, merge, the branch operations and the removal are all owed, each with the evidence below. The owner's acceptance of
residual 6 releases no hold, and the integration hold (task tsk_pv0yCfK), first use, qualification, activation and publication
stand.

**What the owner ruled and what is still open.**

| Item | State |
|---|---|
| The claim of the empty directory observed after the call's own successful `mkdirat` | Decided by the owner (2026-11-29) |
| The six residuals (substitution at the claim, Git writes during a replacement, removal of a substituted empty directory, cleanup through a held descendant that moved outside the workspace, Git ref deletion, Git's own recursive removal of what a failed or interrupted initialization made) | Accepted for 1.1 only; each reassessed at 2.0. The sixth (H1, owner, 2026-11-29, escalation 14, option 1): Git can recursively remove a non-empty same-user substitute at the workspace path, and the contents are lost |
| A mechanism that excludes residual 6, and a restriction of 1.1 to shared mode and the reuse of a verified checkout (options 2 and 3 of escalation 14) | Not authorized. A request for either is a new owner decision |
| A project whose `.orchestry` or `workspaces` directory is a mount point (H8) | Refused in worktree and isolated modes by WO7, a compatibility cost; shared mode unaffected; whether the prefix may be trusted is the owner's |
| An empty directory that the call did not create (H2) | Refused and preserved; extending the claim is the owner's |
| A `.git` link file at the project root (H3), Git's reftable backend (H4) | Refused in worktree mode on the T12 port; a compatibility limitation |
| The ordinary ways to a `workspace` refusal that waits for a person (WO12: a crash between phases 3 and 4, a directory removed by hand, a branch switched, renamed or detached, a failed fill whose Git cleanup left the branch); the narrower phase-4-only rule | Fail closed as written; the narrower rule is not adopted and is put to the lead and the challenge's author (H5) |
| The intent performer's handling of a `workspace.remove` that keeps being refused (H5) | Open; T13's |
| The argument form that attaches a surviving branch (H6); `openat2` on the qualified kernels (H7) | Open; W3's and W2's owners |

**What the release of the integration hold still needs.** Nothing is waived. The evidence is the binding decision's list,
mapped below; each row is a record in the receipt of the implementation that asks for the release.

| Required evidence | Where the contract asks for it |
|---|---|
| Exact accepted implementation SHA and tree, a verified bundle or patch and its base, the composition with `5738d7a3d`, the mandatory port artifacts, the partial receipt | The receipt of the implementation; none is supplied by this documentation |
| Positive initialization, publication and cleanup | WV2, WV8, WV30 (real Git, native Linux) |
| Deterministic synthetic Linux refusal checks at each ownership transition: same-mode substitution, name loss, foreign task, restart, partial failure | WV1, WV4 (substitution and name loss at the claim), WV13 to WV15 (at the removal), WV11 (foreign task), WV8 to WV10 (restart), WV16 (partial failure), WV31 and WV32 (a failed fill, and Git's own removal as residual 6) |
| Outside sentinel bytes and metadata, unchanged | Every refusal row. WV12 is the only exception: it asserts the changed link count and change time of its hard-linked sentinel, because unlinking one name of a hard link changes them, and the exception covers no other row and no other sentinel |
| The owned ref and worktree state | WV7, WV16 to WV18, WV23, WV24 |
| Native and injected coverage, reported separately | The three paths of R118 and the labels of the vectors (WV20 native only where a mount can be made) |
| Shared and remote controls; the 1.0 manager's tests | WV19 |
| The guard registrations, and the development fast gate with earlier reds retained | The receipt of the implementation |
| Limitations and dispositions | The six residuals, H1 (decided) and H2 to H8 and "What stays refused" in the spec |

**Reviews.** One independent code review of the implementation, and a path and process security review because it touches file
paths and process spawning, with the six residuals as their stated exceptions. A new head restarts
review and CI.

**Owed at 2.0.** When workers are separate processes, each of the six residuals is reassessed; the reassessment belongs to the
2.0 planning and is carried here and in the consequences of ADR 0017 until an issue carries it.

### T12 held process and directory entry (R146)

The contract is the spec's R146 and "Held process start", [ADR 0017](../decisions/0017-sqlite-storage.md) decision 30 and
`docs/TRAITS-FROZEN.md` Amendment 5, written on `main` at `aa7cb89c1` and on the workspace contract above before any
code. This subsection is what the T12 process slices do with it. It is the lead's ruling of 2026-11-29, not an answer of
the owner, and no code changes with this documentation.

**Slices.** Each slice has one owner and edits only its paths; a slice that needs a neighbour's file asks for a grant and
does not edit it. A change to a central registry (a module list, a crate-graph rule, the nextest isolation registry, a
manifest) is a grant too and goes through that registry's owner.

| Slice | Paths | Delivers | Needs |
|---|---|---|---|
| P0, contract | the spec, this plan, ADR 0017 and `docs/TRAITS-FROZEN.md` | this text, checked against the source by a fact check | the workspace contract (W0) |
| P1, core | `crates/orch-core/src/process.rs`, `crates/orch-core/src/test_support/process.rs` | `HeldProcessManager`, `HeldChild` and its owner trait, `ProcessIdentity`, `HeldEntry`, `HeldSpawn`, `IdentifiedStop`, the double that applies Amendment 5 rules 1, 3, 4, 7 and 8 in memory, beside `ProcessManager` and `FakeProcessManager`, which keep compiling as they are; `orch-core` stays independent of `orch-infra` | P0 and W1 (`WorkspaceDirectory`) |
| P2, producer | `crates/orch-infra/src/process/**` and its inline tests | the Linux implementation: a child that is held, reports its kernel identity, takes its cwd from the held descriptor, exits with its parent, and is released once; `observe` and `stop_identified`; admission and the reap | P1 |
| P3, consumer | `crates/orch-engine/src/orchestrator/lifecycle_v2/**` (or its already-granted module file) and `crates/orch-engine/src/container.rs` (assembly of the held producer into that consumer only) | the order of "Held process start": reservation, claim, prepare, prompt blob, `spawn_held`, the second transaction (pid, start identity and `runs.local` together), the receipt and its reread by pid and identity, the release, cancellation and shutdown, the recovery of R41 (a pid with no identity is ended without a signal) | P1, P2, F's verified freeze (the identity's place), and W3's verified candidate |
| F, run format (tsk_LZpVyfa; decided 2026-11-29, tsk_tlBG6Jd) | `crates/orch-domain/src/run.rs`, `crates/orch-infra/src/sqlite/agent_team_run/**`, `crates/orch-infra/src/sqlite/r142_physical.rs`, `crates/orch-infra/tests/sqlite_agent_team_run_format.rs`; the struct literals of `Run` in other crates: exactly `process_start: None`, added by the format owner under the lead's bounded grant (task tsk_-Csmo1N, 2026-11-29; the spec's *Compatibility* gives the 17 literals in 16 paths) | `Run.process_start` (optional text of 1 to 256 bytes without a control character, never present without `pid`), the detail member after `pid`, the `runs.local` member between `pid` and `workspace_path` derived with the detail, the decoder's refusals and the `local` comparison of the spec's "The start identity of a process". Inactive: no daemon reads or writes it before T24. No table, column, index or migration, and migration 004 is not edited. **Built at `16c33a141` (tree `b621921b7e35`), on the contract's head `f2503cf81`; accepted for synthetic T12 development only (task tsk_8dMvRly); not published, no passing full `fast`, no hosted CI** (the spec's *Status* in "The start identity of a process") | P0 (this amendment) |
| W3, workspace | `crates/orch-infra/src/workspace/**` only | unchanged: `TaskWorkspaceManager` and the handle | W1, W2 |

Order: P0, then P1, then P2; F follows P0 and is independent of P1 and P2 (the producer and F agree on the one text rule
of `ProcessStart`, by a boundary test in each); P3 consumes the verified P1, P2, F and W3 before it claims any process or
workspace coverage, and its second transaction cannot be written before F's freeze. F's development freeze is `16c33a141`, accepted by the controller for synthetic development of the second transaction; F's publication freeze still needs the hosted Linux `check` and `test` on a current-main merge, the review dispositions (T21's tested legacy preflight repair, an issue for the one text rule, these status documents) and CLEAN. Work that does not need an input continues on its own inputs. A change that two slices need to land together is
one integration candidate, with the exact SHA and tree of every contributor and a verified patch or bundle for each. The
existing diagnostic admission grant applies to P3 separately. The `ProcessManager` implementations and the adapters are
not edited by P1 to P3.

**What each slice proves** (P1 to P3: names in R146's test cell, none exists yet; F: built, the names in R142's test cell):

| Slice | Focused commands to name in the receipt | Notes |
|---|---|---|
| P1 | `cargo test -p orch-core process` and the doctests; a compile of the whole workspace | a legacy `ProcessManager` does not satisfy the companion (`compile_fail`, with a compiling control); a second release does not compile; the double shows no agent marker before the one release, refuses an unadmitted reservation and a replaced directory, and an unreleased child that is dropped is aborted |
| P2 | `cargo test -p orch-infra process` | real children on Linux with synthetic programs: no marker before the release and exactly one after it; the parent killed deterministically before and after the commit (`held_process_exits_when_its_parent_is_gone`, R96's name, created by P2); a second writer of the release channel; the cwd identity after a replacement at the handoff barrier, with an outside canary's bytes and metadata; the agent's descriptors; cancellation of `spawn_held`; the reap; admission under contention with a detached job; a reused pid |
| F | `cargo test -p orch-infra --test sqlite_agent_team_run_format`, the codec's module tests in `sqlite::agent_team_run`, `cargo test -p orch-domain run`, and a compile of the whole workspace | the old and the new detail round trip: a detail without the member re-encodes to the same bytes and hash and decodes as unknown; the 256-byte boundary, a non-ASCII text, a quote and a backslash; a member without a pid, and each malformed text, refused on write and on read; each way a `local` can disagree with the detail. At `16c33a141`: `sqlite::agent_team_run` 83/0, `sqlite::r142_physical` 25/0, `sqlite_agent_team_run_format` 3/0, `orch-domain` 448/0, workspace all-target compile, Clippy and `fmt` exit 0, and the isolation test 9/0, with a first `fast` red on `3c3a62145` (the spec's *Status*) |
| P3 | `cargo test -p orch-engine --test transactions --test leases --test intents` and the lifecycle tests of R146. None of the three targets exists on `main`. P3 creates `transactions` for R96's engine test and the other targets that its own tests need, and runs `leases` and `intents` when T13 has created them, because T13 owns `intents` and R41's tests (T13 row); a target that does not exist when P3 qualifies is reported as missing and is not a pass. P3's paths above list neither `crates/orch-engine/tests` nor those files, so the files that P3 creates need a grant, as the slice text says | R96's engine test (`a_stop_between_spawn_and_commit_runs_no_agent`; its infra test `held_process_exits_when_its_parent_is_gone` is P2's), created by P3; a refused commit, a commit that applies and then errs, an unresolved reread; cancellation while the directory is prepared, while the child is held and after the release; a shutdown; no second release; a failed release reconciled by identity and never relaunched; a restart with an empty process state; R41's four named recovery tests (`recovery_matches_1_0_for_dead_alive_and_preparing_runs`, `an_unfinished_run_without_a_lease_is_ended_without_a_signal`, `a_spooled_finish_is_applied_before_recovery_judges_the_run`, `a_start_intent_of_an_earlier_generation_is_not_performed`), which do not exist yet and are T13's to create (T13 row), so P3 runs whichever exist when it qualifies and claims no recovery that matches 1.0 from them; R146's own identity-recovery tests (a pid with no identity, a reused pid, a restart that builds no release authority) stay P3's |

Each code PR runs the development `fast` gate and records its reds as well as its greens. Each draft PR has one
independent code review, and a path and process security review because it touches file paths and process spawning; the
review of P2 reads the trusted setup program with its code. A new head restarts review and CI. The supervisor merges after
a successful Linux `check` and `test` on the actual merge, a clean merge state and matching issue closures, as AGENTS.md
says. The file daemon stays active until T24.

**What this does not move.** It releases the contract work only. The first-use and acceptance holds of T12 keep their
release events (issues 441, 134 and 110, R101 and R129, T24 and the lifecycle router): the first real prompt blob is
issue 134's trigger and the executable lifecycle is issue 110's, and neither is reached by a contract or a port. The
engine on port v2 stays inactive. The lead decided where the start identity is recorded on 2026-11-29 (slice F); this text
does not decide how an adapter's command line reaches the held start.

### T10 acceptance record (storage only, `main` at `550fa43ad`)

This subsection records what the acceptance of T10 rests on. It is read from `main` at `550fa43ad` (tree `214c8a372`),
from the hosted runs it names and from the Linux runs of its first table. It accepts the SQLite storage adapter and
nothing around it. The adapter is on `main` and unwired, the daemon still uses files, and this text activates, wires,
merges or releases nothing: T12, the importer and every later consumer keep their own gates, and the tables below say
which proofs stay with them. It also records the disposition of full T8 on the same tree ("Full T8" below). The "T10
verification selections" above end by saying that a passing selection is not the T10 acceptance; this is the record they
point to.

**What this change closes.** The description of the pull request that adds this subsection carries five standalone
closing lines, for issues 166, 167, 286, 379 and 409, and none for another issue. Each is backed by its own paragraph
below. Issue 127 is not among them: the owner closes it by hand.

**The tree.** The complete candidate was reviewed as a whole at head `4f9637689` (tree `8c1797f7`) and landed as PR #427
(`24c40bcf4`, closing reference exactly issue 368; hosted `check` and `test` passed on the merge, run 46030479444).
Thirty-two commits followed (68 files, +8,356 −623). They hold the fixes and proofs for the blocking and high findings
of that review (PRs #442, #452, #454, #459, #464, #466, #467, #475, #480, #486 and #495 among them) and the eight
packages #503, #504, #505, #507, #508, #509, #514 and #515. Each of those PRs had its own independent review and hosted
`check` and `test`, and one independent delta review read `24c40bcf4..550fa43ad` as a whole. Both reviews ended "pass
with conditions"; the conditions that concern this record are carried below. `main` is still `550fa43ad`: its push run
46135776569 passed `check`, `test` and `ambient` on the first attempt.

**Runs for this record.** Linux, a fresh checkout of `550fa43ad`, first run of each, no failure and no retry. Counts were
not copied from an earlier record. The author's runs used `cargo test --offline`; only the single-test selections and the
physical R142 runs also passed `--locked`. The `sqlite_migrations` and `compile_fail` runs have no recorded command line.
The independent review then ran the whole-target and batch selections of the table below with `cargo test --locked
--offline` (every run exited 0 and the counts matched), which shows that `Cargo.lock` needed no change; it did not rerun
the `compile_fail` doctest.

| Run | Result at `550fa43ad` |
|---|---|
| `-p orch-engine --test storage_conformance` (the whole target) | 481 passed, 0 failed |
| `-p orch-engine --test storage_conformance -- sqlite_` (the eight registrations) | 135 passed, 0 failed, 0 ignored |
| Each suite on memory, file and SQLite | identical on all three: `v2` 30, attention 14, events 8, intents 26, leases 20, operations 4, request keys 12, retries 21 (SQLite 135). The reference-only rows are `queued_memory_v2` 30, `blob_memory_retries_v2` 21 and `file_backend` 17; eight further tests belong to two fixture groups, seven in `file::` and one in `v2_writer`, so the 481 are 405 (3 × 135) + 68 + 8 |
| `-p orch-infra --lib -- sqlite::writer::` / `sqlite::read_pool::` / `sqlite::storage::` | 71 / 13 / 97 passed, 0 failed, 0 ignored |
| `-p orch-infra --test` `sqlite_connection` / `sqlite_writer_policy` / `sqlite_public_writer` | 8 / 23 / 11 passed |
| `-p orch-infra --test` `sqlite_crash` / `sqlite_storage_crash` | 3 passed, 1 ignored / 5 passed, 1 ignored (the private child process of each) |
| The six single-test selections of the T10 verification table | 1 passed each |
| `-p orch-infra --test` `sqlite_storage_bridge` / `sqlite_storage` / `sqlite_task_cursor` / `t10_composed_cursors` | 6 / 1 / 5 / 26 passed |
| `-p orch-infra --lib -- sqlite::task_page sqlite::task_adapter sqlite::intents sqlite::entity_router sqlite::storage::containment_tests sqlite::agent_team_run` | 217 passed, 0 failed, 1 ignored (`record_page_costs`, a manual query-plan measurement of issue 265) |
| `-p orch-infra --lib -- r142` and `--test sqlite_agent_team_run_format` (the physical R142 corpus) | 22 passed (debug profile, 110 s) and 2 passed |
| `-p orch-infra --test sqlite_migrations` and the `compile_fail` doctest of `sqlite::connection` | 27 passed; 1 passed |

The writer and storage library counts have grown since "T10 verification selections" (62 and 95 at `56ecd762e`); every
other selection of that table matches it. Local runs do not replace the hosted ones: the hosted `check` and `test` jobs
of the push run above are the gate, and these runs are the author's own reading of the same tree.

**The original criteria.** "Same" means the blob is byte-equal at `24c40bcf4` and `550fa43ad`.

| Criterion | What shows it on `550fa43ad` | Limit |
|---|---|---|
| Genuine landing | PR #427 at `24c40bcf4`, tree `8c1797f7`, an ancestor of `550fa43ad`; issue 368 closed by it at its landing | none |
| The 53 methods of the frozen map (41 in `storage/ports.rs`, 10 in `storage/view.rs`, `Storage::read` and `write` in `storage/mod.rs`) | `ports.rs` and `view.rs` are the same; `mod.rs` changed only through #459 (`Snapshot::dropped` answers a fresh fatal read as `storage_unavailable`), which moved `read` and `write` by sixteen lines. The two reads that had no behavioural oracle in the whole review (`get_agent_lease`, `list_leases`) have one since #454 | no blanket 53-method or 40-guard mutation claim |
| The eight registrations, three-backend parity | the table above | none |
| Physical and public R142 | the corpus (`r142_physical.rs`, `sqlite_agent_team_run_format.rs`) is the same; the production file `agent_team_run/mod.rs` changed since, in #475 alone (+14 −10: the native failed-rollback path now calls `contain::cleanup_failed`) | the release-profile run of the whole review (22 tests) was not repeated; the 22 passed in the debug profile above |
| #286, both native guards | see "Issue 286" below | none |
| #367, #335, #368, #149, #389 | #367, #368, #149 and #389 were closed by their PRs (#406, #427, #442, #472), each the only closing reference; #335 was closed by hand after #350 landed | #149 keeps the limits of the spec's record O: no interruption inside `COMMIT`, no power loss |
| #166, #167, #409, #379 | the closing lines below | the later owners listed under #167 |
| #127 | "Issue 127" below | the owner closes it |
| The reviews | the whole review (`24c40bcf4`) and the delta review (`550fa43ad`), each "pass with conditions" | the conditions are in "Carried" below |

**Issue 286.** The two single-guard runs of the whole review were made at `24c40bcf4`, and the native source changed
afterwards (#475) and so did the bridge tests (#467, #475, #480, #490, #499), so they were run again on `550fa43ad`.
With `self.poisoned || self.tx.is_autocommit()` in `NativeSql::ensure_committable` as it is, the 58 native tests
(`cargo test -p orch-infra --lib native_`) pass.
Without the poison term, `native_rollback_failure_retains_both_errors_and_poison_blocks_later_writes` fails (a late team
row is written; 56 passed, 2 failed, the other failure being `native_selection_refuses_poisoned_helper`) and the
ended-transaction test passes. Without the ended-transaction term,
`native_unpoisoned_helper_after_transaction_end_refuses_mutation_without_rows` fails (57 passed, 1 failed) and the
poison test passes. Restored, 58 passed. Each term has its own permanent test, as the issue asks, and the composed
checks the issue keeps (a caught rollback failure, a fatal cause after SQLite has ended the transaction) are
`sqlite_storage_bridge` (6 passed) and `sqlite_writer_policy` (23 passed). The runs change one expression and restore
it; nothing is committed.

**Issue 166.** Its asks are the construction of a task continuation only inside the module, the binding to the
authorized project, filter and sort, the number and type of every value, `InvalidCursor` for the rest, and executor
recovery and ordered hydration in the read transaction. The public entry point is `sqlite_task_cursor` (5 passed) beside
`sqlite::task_page` (28) and `sqlite::task_adapter` (18 passed, 1 ignored). The independent qualification at `24c40bcf4`
removed the arity check (all 12 targeted regressions failed) and bypassed the sort validation (the precedence regression
failed); the 28 leaf and 5 public tests passed again after each restore. #505 changed two things after that:
`find_id_with_prefix` is `ORDER BY id`, and the redundant `u16::try_from` check is gone (`prefix <= MAX_RAW` makes it
unreachable). Its three mutants (no `ORDER BY`, `k < prefix`, a fixed tail length) each failed a named test. The proof
uses trusted synthetic callers confined to one project. It is not transport authentication, and the deferred
Task-principal provenance of issue 397 (After 1.1) is outside it.

**Issue 167 and its later owners.** The storage side of the issue's checklist (the shared unit-of-work test on every
backend with three intents, a finish and a rollback; the seven-day retention at the signed minimum and at the exact
boundary; the lease read in the writer's transaction) passes: the shared intent suite is 26 cases on each of memory,
file and SQLite (78 passed), and the private SQLite intent tests are 22 (five of them the contract tests). Five proofs
are not storage and stay open on their owners, whose briefs carry the checks. This change carries them; it does not
claim them.

| Owner | Proof still due |
|---|---|
| T13 | recover a pending `process.start` without a second launch, and classify the intents of an earlier generation before any effect after a restore |
| T15 | the periodic scan against recovery, workspace ownership, and the bounded seven-day retention |
| #135 | cross-project external deletion against live references, re-registration, replay, the grace period and backup exclusion |
| T17 | exposure on the wire to the daemon and the owner only, with refusals of worker and task principals |
| T18 | the dispatcher denies the worker and task principals the intent operations before any storage access |

**Issue 409.** The private component's test `caught_refusals_in_a_committing_callback_change_nothing` counts nine
refusals, including `ProcessStart` for a run without a lease, and checks that none spent an id (the first intent of the
project is id 1); its header says that the component has no Task adapter and that the committed marker is asserted by
the shared case. The shared case `an_error_caught_inside_the_callback_changes_nothing` counts the same nine refusals,
commits a Task marker in the same callback and reads it back. It is registered on memory, file and SQLite and passed on
each of the three. Issue 409 allowed either the added assertions or a documented difference, and the component takes the
second for the marker.

**Issue 379.** The owner chose to classify by cause (the spec's record O). Its four asks hold on `550fa43ad`:

1. The spec records the rule beside Amendment 3 (the paragraph on a leaf's failed cleanup, row A3-W7, records N and O)
   and ADR 0023 repeats it.
2. A leaf whose cleanup fails calls `contain::cleanup_failed`, which raises a typed `CleanupUnwind`. `contain` observes
   it through the shared failure state (a fatal cause latches) and raises it again with `resume_unwind`.
   `Storage::write` wraps only `work(&mut unit)`: `Unit::new` and `ensure_committable` stay outside the catch, and
   `Writer::submit_contained` is `cfg(test)`.
3. The crash obligation of issue 149 is worded for both cases ("The callback boundary" in the test plan below has five
   cases, kept apart), and the six tests the spec's record O lists exist and pass in `storage::containment_tests` (28
   tests).
4. The four leaves (the lease claim, the intent, the retry and the message) carry comments that say the typed unwind is
   observed and raised again; no comment in `crates/` says the writer "catches the unwind".

The fix came by #400, #385 and #442, which refer to the issue without closing it, so nothing has closed it.

**Issue 127.** The independent ledger of the issue's 22 rows passes at `58d3f7fb5`, an ancestor of `550fa43ad` (the
eight later commits are #504 to #515). Each row is a pass or carries an owner's milestone disposition, and the rows with
residual work name T12, T13, T15, T16, T17, T22, T23 and T24. The issue was closed and reopened on 2026-11-23, and the
owner closes it by hand. No line of this change or of its description may close it.

**Full T8.** The T8 acceptance is positive on `550fa43ad` (tree `214c8a372`), for the storage port, the SQLite adapter's
obligations from the T8 consumer contracts (issue 109), and the memory and file references. The evidence is an independent
audit of ten rows made on that tree with its own runs; the T8 milestone has no open issue (#109, #130, #204, #216 and #228
are closed). The earlier hold on full T8 asked for the shared conformance and the first consumer on the composed SQLite
adapter; the composition (#385) and the qualified whole (#427) are that consumer, and both are on `main`.

| Row | What shows it | Result |
|---|---|---|
| Registration | `storage_conformance` registers eight SQLite suites; the whole target is 481 passed, 0 failed, 0 ignored (135 on SQLite, as in the table above); memory, file and SQLite have the same count for each shared suite | pass |
| #130 crosswalk | each of the 17 bare filters (R8 to R15, R97) lists exactly its expected registrations, SQLite included | pass |
| Pending messages | status, the exact recipient and the byte-wise expiry run on the four entity registrations, including the 1,100-row filter-before-count case; the SQL narrows by status and recipient, and Rust compares the hydrated expiry bytes. Changing `>=` to `>` fails the SQLite case and passes restored | pass |
| `Sort::Attempt` | numeric descending, id bytes ascending, per task only; the index and the numeric-attempt tests pass | pass |
| Whole retry text | inline up to 65,536 bytes, one object up to 64 MiB, ordered chunks above; a later-chunk failure leaves no row and no registration; the SQLite retry tests pass (67 with `sqlite::retry_message`) | pass |
| Physical R97 and faults | the retry fault tests, the message damage tests and the other seven families of `r142_physical` (22 passed, debug profile) | pass |
| Due retries after a restore | a 2,501-row restore, then a due read at `i64::MAX` returns the first 1,000 rows through its own statement. Ordering ties by `task_id DESC` in that statement alone fails this test while the shared complete walk still passes; restored, it passes | pass |
| Request-key ties | equal expiry is ordered by the full scope | pass |
| List order | positions, `move_to_end` and no reuse of a position, on SQLite | pass |
| References | 346 reference cases inside the 481; the historical pin held 332 | pass |

Three wording limits are accepted. (1) The due-statement test is a private component test and its restore is a database
copy; the shared lineage restore on SQLite proves only the complete walk, so two tests together carry the claim and no
single test does both through the port. (2) The plan's earlier text for the pending-message statement says
`expires_at IS NULL OR expires_at >= ?now`; as built the expiry is compared in Rust on the hydrated bytes after an SQL
superset on status and recipient, which is the same byte comparison. (3) No single test combines a prior row, a failure on a
later chunk and a caught commit; the parts are each proved.

**The limit of the T8 acceptance, R56.** Agent rotation is not credited to T8. The only rotation conformance case is the 1.0
file-backend `equal_score_selections_rotate_after_run_lifecycle_saves`; the file R56 names,
`crates/orch-engine/tests/order_conformance.rs`, does not exist on `550fa43ad`. Under port v2 rotation is the scheduler's
ordinal over positions, which T14 builds and proves on both backends (`::tied_agents_rotate`,
`::dispatch_order_matches_1_0`). T8 grants no proof of runtime rotation. It also grants none of a crash between
publication and commit, an interruption inside `COMMIT`, a power loss, the blob sweep, a file-copy backup or restore (T23),
the 1.0 import (T21), or any runtime caller (T12, T14). The audit made two single-line mutations (the due-statement
tie order and the pending-message expiry comparison), each restored, and the R142 physical tests ran in the debug profile:
this is no mutation matrix.

**Carried, not closed by this change.** Each stays open on its issue; none blocks the acceptance.

| Issue | Carried by | Released by |
|---|---|---|
| Process kill through `Storage` for events, leases and request keys (the residual of the T10 acceptance named under "T10 verification selections") | T27's crash gate | one named test per family that kills a process through `Storage`, or a recorded reason for it; no such kill test exists for any of the three |
| #439 (medium) | T16's first event producer, or the correction in draft PR #437 | a deterministic real-producer check that catches the known-error receipt before the capacity refund (the existing test caught it in 80 of 100 mutant runs) |
| #449 (medium) | T15, T16, T19 and T21 by the issue's item list; T12 and T23 cite it | each item's own trigger |
| #461 (medium) | test engineer with the writer's builder | item 1 (a prior latch, then genuine expiry still answers `snapshot_expired`; no test pins it) at the next snapshot-expiry change or before T24 wires the read pool |
| #469 (medium), #494 (medium, flaky) | the next cleanup or snapshot-test change, or before T24 | #469: dropping `self.poisoned = true` at `cctg/mod.rs` survived 156 tests while the transaction-ending trigger refuses on its own; #494: a deterministic follow-up call after a fresh fatal |
| #485 (medium) | T24's storage-format review, before any upgrade | a decision on a projection version and, apart, on migration checksums (the text is reconciled) |
| #492 (low) | the next documentation pass of the writer | a PR that says it closes #492 (lane conversion, outcome precedence, closure versus executor classification, wrapping) |
| #511 (low) | the next change to the retry fixture | `t10_retry_reads.rs` sets file mode `0o000` and expects a refusal, so as root the read succeeds and the test fails (it never passes falsely): run it as an ordinary user and as a privileged one |
| #512 (medium, flaky) | the next retry-conformance change, or a recurrence | one hosted `overloaded` on the first snapshot after the 1,200-row write, before any retention assertion; the cause is unknown and the same-head rerun passed. Keep the row-retention assertions and the production admission deadline |
| #390 (open) | the next change to `non_task_cursor/tests.rs` | its comment that describes the Run sort as `name` |
| #441, #465 | #441: T12 before its first Task write or retry classification (the ordinary public input is the change of "Permanent input refusal (issue 441)"; the identity of a claimed Run stays open with T12's claim-allocation lifecycle task, whose allocation has the contract and inactive slice of "Claimed Run allocation (issue 441)"). #465: T16 before the first production caller of the generic `reconcile` | #441: the release event of that section (an accepted producer commit in the consumer's base, the three-adapter public matrix on it, and the review and merge dispositions), and for the claimed Run the public matrix of R144 on all three adapters and then T12's integrated lifecycle proof before first use. #465: the guard of issue 465 |
| Bounded retry text read (ADR 0020 decision 9) | T12's first production diagnostic read | the accepted trait and adapter commit in the candidate, the consuming call's independent code and applicable security review, the private Linux evidence of "Bounded retry text read" with its actual limits, the controller's proofs of #511 and #512, and the `Resource` recovery policy of #554 in the consumer with the consumer's own proof (the producer's public proof is in the matrix) |
| #436 (draft #437), #422 | T16's wiring or the next writer accounting change | the success-path refund guard and the known-error boundaries |
| #203, #223 | T17 (`commit_seq`); T13 and T24 | their own issue text |
| #99, #126, #209, #252, #265, #273, #308, #322, #391, #457, #498 | T12, T13, T15, T16, T17, T18, T19, T21 to T24 and T26, as the adjudication of the whole review assigned them | each at its own milestone |
| #392, #397 | After 1.1 | the performance ruling; the Task-principal provenance |
| #104 (high) | T21 (importer proofs), T23 (restore witness), T24 (startup and closure) | T10's own part holds: `sqlite/connection.rs` is unchanged since #173 (`67e358bf8`), its `compile_fail` doctest blocks extracting a raw connection, and the two mismatched-root migration tests and the matching-root control (`sqlite_migrations`) pass |
| #229, #283, #360, #378, #384, #402, #407, #408, #418, #419, #474 | the owner's process | closure is supported by the reviews but no PR has closed them: each needs a closure or a recorded decision to leave it open |

**Limits that stay.** No proof of an interruption inside `COMMIT` or of a power loss, and no process kill through `Storage`
for events, leases or request keys (the crash gate of T27 carries it, as the Carried table says). The production reachability of the
#447 precondition (a missing rollback hook with autocommit restored) is not shown: only a fixture that hides the hook
reaches it. #461's first item is untested: no test covers queued siblings on a genuine expiry after a prior latch, and
the tests that kill a mutant of `Snapshot::dropped` are #448's, not #461's. The cause of #512 is unknown; the privileged
run of #511 has never been made. The first Task-authenticated production call is issue 397. The observation-only discriminator of issue 367 was not shown
again on the test that #480 rewrote (`deliberately_swallowed_router_cleanup_unwind_arms_real_writer_guard`): it has no new
result, and the earlier discriminator and the broader control of #480 stand as recorded.

## Status

| Item | State (implemented / verified on <platform> / pending) |
|---|---|
| T24, 7.2 standalone saved-dispatch save (R23, R44, R128) | Implemented in an inactive candidate. The [spec's writer section](../specs/2026-11-20-sqlite-storage.md#writer-lanes) covers the transaction-local `FULL` exception, equal-value rewrite and failure to restore the writer's prior level. The storage tests check the selected level, the row's revision, a pinned reader and the error paths, including a simulated rollback before SQLite executes `COMMIT`. These tests are hosted-only and were not run locally. Direct WAL-sync evidence on an equal retry, integrated review and hosted qualification remain pending. First use still requires the separate R44 wiring and power-loss confirmation, including presenting an unsaved reset to off again until it is saved. |
| T1 | first-review text (`f5637805`) implemented in PR 1, `fast` on macOS, and merged to `main` by the owner on 2026-11-21; this corrected text, with the review corrections and the owner's answers, implemented in a follow-up PR that is pending its reviews and the owner's merge. The spec is not approved by either. Since then: the corrected text (`34b3b4d`) reached `main` on 2026-11-22 (UTC) through that follow-up PR, and the deferral of 2026-11-21 (the spec's record I) is implemented in a further documentation PR that is pending its review and its merge. This revision changes no document's status (`draft`, `proposed`) |
| T4 | dropped as an entry step by the owner on 2026-11-21. The first run of 2026-11-20 is recorded in [issue 98](https://github.com/yuxhuang/r-orch/issues/98) and is not delivered to `main` |
| T4b | deferred by the owner on 2026-11-21; not run |
| T10, first slice (writer and read pool) | implemented as an unwired foundation in PR 122 (`b67dbfa44`, merged 2026-11-22), with its module tests; the follow-ups of issue 127 are open. When this row was written the rest of T10 was pending behind T8b and T8c ("T10 split"). The deadline recheck and the bounded writer tests landed in PR 154 (`8afcbe02`, 2026-11-22). Status on 2026-11-28, read from `git log` of `main` at `23ffdc838` and not a result of this plan: the rest of the writer side is on `main` as well, still unwired and not yet accepted for T10 at that date (the daemon uses files): the bounded writer test cleanup (PR 169, `eb79206d3`), the executor's hooks (PR 188, `9a68f1498`) and the shared failure state (PR 249, `8d79976df`), the lease adapter (PRs 211, 232 and 245), the composed `Storage` adapter (PR 385, `964e1144a`), the retained writer (PR 412, `53136a969`) and the event producer (PRs 420 and 427). Issue 127 and the T10 acceptance stayed open at that date; the storage acceptance and the scoped full-T8 disposition are recorded in "T10 acceptance record" above, and issue 127 stays open for the owner to close |
| Linux-only scope (the spec's record K) | recorded on 2026-11-23 by one documentation PR that is pending its review and the owner's merge: the spec, this plan, ADR 0017, the lease prototype's spec, the spec TEMPLATE, ARCHITECTURE §13 and AGENTS.md carry it. Nothing was verified on a platform: no code and no CI changed. The first independent review blocked its first head on three points: the Linux sleep/wake check of R42 (issue 110) was withdrawn with the macOS one, R16, R88 and R136 still named macOS, and the branch conflicted with `main`. The text was corrected for them and re-synchronised with `main` keeping the rows of both sides; the corrected text awaits a second review |
| T10, internal lease adapter (issue 127 N1 to N4) | The damaged-epoch error, the lane mapping and the optional request deadline are merged (#211, #232) and their tests pass on Linux at `af0d43acd` (38 module tests). The spec's "Lease adapter contracts" records them. Unwired: only the module's tests call the adapter, and the daemon uses files. This documentation landed as PR 245 (`65b82036d`, 2026-11-23), and PR 385 registered the shared lease suite on SQLite (`sqlite_leases_v2`, 20 cases). Pending behind it, as of 2026-11-28: T12's start and finish transactions, T13's cancel, pause and permanent-failure transactions, T15's lease expiry, T22's `orch db verify` and the R128 and R140 classification. Issue 127 is not closed |
| T10, internal goal adapter | Goal reads, creates, updates, deletes and explicit moves use the executor. Module tests cover transactions, snapshots, reopen and file-reference behavior for supported inputs. Public conformance still requires timestamp and counter compatibility, imported position high-water marks, and text/blob handling. PR 318 (open, draft, on PR 317; kept as history, its repaired content carried by the combined PR 338, which is not merged yet) rewrites the adapter as a thin wrapper over the native driver of the four families (step 4 of "T10 entity format"): the staged helper `entity.rs` and its tests are removed, both timestamps are kept as their original strings, and the module's 15 tests cover the lifecycle against the file reference and a reopen, original timestamps, snapshots, rollback and its poisoning, counters, a drifted projection, a zero stored and a zero surviving position, an unsupported detail format, and a caught failure inside a move and inside a delete. On its first head `730b72c4e` the module had 10 tests, which passed; the five last named are registered in the source of `e45545321` (branch `feature/sqlite-goal-adapter-repaired-public`) and the module's 15 tests passed in the integrator's Linux run on a private head whose code is byte-identical to that source (counts in the row below). What it still lacks is listed in the row below. |
| T10, task format v1 | defined in the spec, this plan and ADR 0017 decision 26 by one documentation PR, with the write rules and the task-corruption rules (`TaskCorrupt`, fatal under R140). PR 226 implements only a first slice: the strict, complete `Task` byte and detail codec (`crates/orch-infra/src/sqlite/task_format`, with the R97 text chunk helper) and the guarded migration 003 (`task_details`, `task_blob_refs`). It is inactive: nothing calls it and the daemon still uses file storage. It is not the split that "T10 task mapping" names under (a) and (b): the codec already covers the reference tags and the root reference, and every SQL operation waits for the next slice. The codec validates the typed task (priority, status, attempts, canonical timestamps) before it reads any slot object, so a damaged inline value is `Invalid` even when a slot's object is unreadable (review finding I4); a detail that is itself behind root references is reconstructed first, because its typed fields cannot be read before that. Verified on Linux by the author's focused runs, whose regression test `typed_damage_is_checked_before_any_slot_object_access` failed before that fix (0 passed, 1 failed) and passes after it: the `task_format` module tests (19 passed, 0 failed, 0 ignored), `sqlite_migrations` (15 passed), `sqlite_schema` (7 passed), `cargo clippy` on `orch-infra` with warnings denied, `cargo fmt --check` and `git diff --check`. Earlier results stay on record: the first head's `fast` run was interrupted (exit 130) after 1,587 passes and 36 failures had been observed, from the umask 0002 fixture of issue 137, and counts as failed and incomplete; a migration test run failed 14 passed and 1 failed, two compile errors (a `usize` type error and a `HookError` error) and a clippy non-octal literal were fixed on the way; the hosted run on the first head was cancelled by the corrective push; the head `eec91899b` passed hosted Linux check and test and was CLEAN, which does not cover any later head. Pending for the final head of PR 226: the terminal delta code and security reviews, hosted Linux check and test SUCCESS and CLEAN on that exact head, the lead's renewed recommendation and the owner's merge; the inactive codec is not a Storage acceptance. Of the tests that R141 names, the two migration tests and the two codec tests on `proof` and `workspace_mode` exist; the codec ones are module tests of the library, not yet in `tests/sqlite_task_format.rs`. Not implemented, built or tested: create, update, delete and move; the `tasks` row, membership and `blobs` projections and their checks on read; hydration in the selecting snapshot or unit of work; `SqliteError::TaskCorrupt`, its classification and the writer latch (issue 127); the Storage port; the shared entity suites on SQLite; the importer and backup obligations. T11 owes one row-only registration change in `blob/references.rs` whose carrier is open, so that each object is published once before its `blobs` row is registered. 1.0's recorded proof is imported into the detail and `legacy_proof` stays NULL, which the lead ruled on 2026-11-23 to stand as documentation groundwork; the T21 implementation and live-copy access stay held. Backend equality is claimed only for texts of at most 67,108,864 bytes; the split of a larger text is checked on SQLite alone (R141). The physical read policy is settled by L-227 in the spec; issue #227 remains open for the T22/T23 integration evidence in "T10 task mapping (format v1)"; two minor review conditions, the transaction-hook coverage of migration 003 and typed preflight errors under issue 127 and R140, are tracked in issue 229. |
| T10, entity format v1 (Agent, Team, Run, Context, Config, Template, Goal) | defined in the spec, this plan and ADR 0017 decisions 27 and 28 by the documentation commits that PR 251 carried (`67f64741b` and `3a7434527`, between the codec's commit `5c3ff60eb` and the code correction `cae0ca499`). The byte and detail codec of the Agent, Team and Run families landed inactive as PR 251 (squash `33fd6fcbf`, on the squash `f181be7af` of PR 226; "First slice: the byte codec" above), and migration 004 stages the schema ("Second slice: migration 004, schema only" above): on Linux, the author's `fast` run on its first head `5c3ff60eb` passed (5,470 passed, 0 failed, 7 ignored, including the 15 module tests), and the writer of this text and the code reviewer each ran the 15 module tests on that head (15 passed, 0 failed). On the corrected head `cae0ca499` the module has 22 tests, and the fact-checker's focused Linux runs passed 22 (`agent_team_run`), 19 (`task_format`) and 22 (`import_index_reference`), 0 failed. Earlier results stay on record: 23 compile errors before the module existed, a borrow error in a test, and three collapsible-`if` clippy errors, all fixed. On `5c3ff60eb` the independent code review and the covered security review each passed with conditions (no product defect; minor conditions tracked in issue 252). Two of the code review's conditions, I1 (test sensitivity) and I2 (the shared duplicate-key reader), were addressed on the corrected head `cae0ca499`: seven added tests and the Task codec's reader reused. PR 251's reviewed head `271518ac3` had hosted Linux check and test SUCCESS and CLEAN, and the owner squashed it on 2026-11-24, per the team's landing receipt. Migration 004 (`entity_details`, `entity_blob_refs` and the rebuild of five tables) is the second slice, schema only and inactive; no Storage method and no wiring exists for any family. For Agent, Team and Run, a private native adapter and selector reached `main` after this row was written (PRs 284, 288 and 296); this row is not yet reconciled with them (pending: a tracked follow-up task). For Context, Config, Template and Goal the work was first drafted as three stacked pull requests: PR 314 (migration 005, schema only, refusing every populated predecessor row), PR 317 (the crate-private driver) and PR 318 (the goal adapter on the driver), all inactive. It landed as two squashes on 2026-11-26: migration 005 (PR 323, `452e6f622`) and one combined driver and goal-adapter pull request (PR 338, `7aaaff7b2`, 4,899 changed lines, within the limit of about 5,000; step 4 of "T10 entity format" gives the size and the reason). PRs 314, 317 and 318 stay open as history and are not to be merged; PRs 324 and 326 were closed unmerged. The first drafts were checked on Linux at `ae16886f5`, `4e4947d17` and the stack top `730b72c4e` (the 20 `sqlite::cctg::tests`, the 10 `sqlite::goal_adapter::tests`, `sqlite_migrations` 23 and `sqlite_schema` 16 passed, 0 failed; 13 of the 20 driver tests existed at `4e4947d17`), and the reviews of 2026-11-26 (code, security, resilience) passed them with conditions, which were repairs and not defects of the format. The repaired stack ends in three layers at `2d1b9eb30` (PR 314's successor, PR 323), `5c5ff9922` (PR 317's successor, PR 324) and the source head `e45545321` (PR 318's successor, branch `feature/sqlite-goal-adapter-repaired-public`, PR 326 at `d818a4f97`, whose only difference from `e45545321` is in the plan and the spec; PR 338 replaces PRs 324 and 326 with the same code), and the stack's documentation commit changes no code. The repairs, each with its test: the 005 preflight keeps the SQLite error category as PR 306 gave 003 and 004's (`settings_format_preflight_statement_error_keeps_its_sqlite_category`); the native time projections are bounded below at year 0000, in the Agent, Team and Run helper and in the driver's (`native_time_projection_is_bounded_below_by_year_zero`, `native_run_time_column_is_null_below_year_zero_and_text_stays_authoritative` and five added cases of `opaque_and_equivalent_instant_times_are_kept_and_project_only_when_exact`; the Agent, Team and Run helper was later replaced by the shared `rfc3339_millis` (row "T10, RFC 3339 time projection" below), and the driver's helper was replaced by it in turn by PR 354, squashed on 2026-11-26 as `3a8909977`; see the row "T10, RFC 3339 time projection of Context and Goal" below); the driver's provenance accessor, bind-count check and exact-bytes lookup (the four tests of `sqlite::cctg::driver_regression`); the Goal regression tests (a zero stored position, a zero surviving position, an unsupported detail format and a caught failure inside a move and inside a delete) and the annotation of the caught-corruption test as pre-R140 scaffolding; and the repeated-chunk test, the former chunk test having been renamed `a_text_over_one_object_is_ordered_chunks_with_a_whole_hash` because it never repeated a chunk (`repeated_chunks_keep_every_ordinal`). Linux results of the integrator's runs, executed on a private integrated head whose code is byte-identical to the public source head `e45545321`, and on the two lower layers: at the top, `sqlite::cctg` 25, `sqlite::goal_adapter` 15 and `sqlite::migrations` 6 passed (46, 0 failed), and `import_index_reference` 22, `sqlite_migrations` 23 and `sqlite_schema` 16 passed (61, 0 failed); at PR 323's layer `2d1b9eb30`, `sqlite::agent_team_run` 68 and `sqlite::migrations` 6 passed (74, 0 failed), then `sqlite_migrations` 23 and `sqlite_schema` 16; at PR 324's layer `5c5ff9922`, `sqlite::cctg` 17 passed (0 failed). On the top, `cargo clippy` on `orch-infra` for all targets and `cargo fmt` exited 0 and the changelog check read 24 fragments. None of these ran on `e45545321` itself. The publication receipt and successor PR bodies record the final documentation check and the local fast result; local fast is development evidence, never the hosted merge gate. Each repaired head still needs its delta reviews and its hosted Linux check and test, and the successor pull requests need their own receipts. Two schema bytes are kept on purpose: `goals.created_at_text DEFAULT ''` and the `position >= 0` check of migration 005. Two holds remain: the combined adapter's authenticated caller binding for the Task principal, a prerequisite of composing Context that the lead decides, and the R140 observation of caught corruption, owed by tracked follow-up tasks. R142's and R143's remaining tests (the shared entity suites on SQLite, the public cursor, authorization and the observation of the typed corruption error under R140), the importer and backup obligations, and every hold above are pending. The documentation's own checks were the DDL of the new tables and of the claim check on SQLite 3.45 and a throwaway probe of the domain's serde, on Linux. |
| T10, reader snapshots on SQLite (the spec's record N) | The owner approved the wording on 2026-11-27 with 200 ms and 5 s as starting values; it is written in the spec ("Reader snapshots on SQLite", the paragraph on a pooled read after a latch, R51 and R127) and in this plan's subsection of that name. The error representation is open and must be written before activation. The source of PR 385 at `dd196f952` implements every other row of that subsection's table (admission and stale opens, the pin, waiting calls, idle release, independent stop, option B), each with a named test that this plan has not re-run as acceptance; the idle release does not satisfy R127's active-reader age and the WAL, and PR 385 has no checkpoint job and no age-based interruption; a development member adds the interruption (`6706afcbc`, "As built at `6706afcbc`" above), not part of PR 385. Nothing is activated, and no review, freeze, qualification or acceptance is claimed |
| T10, failed top-level rollback (the spec's record L) | The contract is in the spec (R128, "Writer lanes", record L) and this plan, and it is built and unwired. PR 249 (the shared failure state, `8d79976df`) and PR 188 (the executor's hooks, `9a68f1498`) landed on 2026-11-24, so the writer on `main` classifies and latches: `FatalCause::RollbackLeftTransactionOpen` exists, and the writer tests `a_failed_top_level_rollback_that_leaves_the_transaction_open_fails_the_writer` and `a_rollback_error_that_leaves_the_connection_outside_a_transaction_is_not_that_cause` pass on Linux at `23ffdc838` (in the 147-test selection of "One retained producer per writer" below). This row said, when it was written on 2026-11-23, that both PRs were open and that the writer on `main` neither classified nor latched; it does not say so now |
| T10, RFC 3339 time projection (issue 335) | One function, `rfc3339_millis` in `crates/orch-infra/src/sqlite/time_projection.rs`, fills the native time columns of the Team, Run and Message mappings (`teams.created_at` and `updated_at`, `team_members.joined_at`, `runs.started_at` and `finished_at`, `messages.created_at`, `expires_at` and `delivered_at`); the Agent adapter fills none. Issue 341 then adopted it for the Context and Goal columns (next row). Each mapping used a `jiff` parse of its own that accepted wider ISO 8601 spellings than RFC 3339 (a space separator, no seconds, an offset without a colon) and silently folded a leap second onto `:59`. The spec's "What is an RFC 3339 `date-time` (issue 335)" states the rule: `T`/`t` and `Z`/`z`, `-00:00` accepted as UTC, a space separator and a leap second NULL, a fraction of any length when its digits past the third are all `0`, and the range of "Time and unsigned integers"; it also lists which columns are filled and which reads compare them (every point read and every page selection of a team, a run, a message, and, since issue 341, a context entry or a goal). It was written as draft PR 337 (code head `a672e2ced`, on the Message mapping's PR 333 at `bdd32621a`; PRs 333 and 337 were closed unmerged) and was delivered by PR 350, which the owner squashed on 2026-11-26 as `372361041` (tree `af1bb485c`, the same as that of its earlier head `ad0a65a21`), on the replayed Message mapping, PR 349, squashed as `356e37666`; PR 351 (the Message boundary regression controls) followed as `87aae416f`. It is inactive: the daemon uses files. On Linux its author ran the `time_` tests (15 passed, 0 failed; the writer of this text re-ran them on that head with the same result) and `./xtask/gate.sh fast` three times: the first run failed the `orch-engine` `token_eco_preparation` guard on non-literal `.execute(` calls in the new test files (fixed), the second failed one unrelated `orch-daemon` timing test, and the third, on the same head as the second, passed (6,006 passed, 0 failed, 8 ignored). Its independent code review passed with conditions (this wording, and the tracking of the driver below) and its security review found nothing, both of the code at that head. Its hosted Linux check and test passed on PR 350's exact head `992032738` (tree `af1bb485c`) before the owner's squash. It did not change the Context, Config, Template and Goal driver (R143), which kept its own `jiff` helper until PR 354 (next row); the Task rule and the events' time are other contracts. The importer (T21) and `orch db verify` (T22) must call the same function and keep no parser of their own; neither has confirmed it yet. |
| T10, RFC 3339 time projection of Context and Goal (issue 341) | The Context, Config, Template and Goal driver's time helper (`time` in `crates/orch-infra/src/sqlite/cctg/mod.rs`) is now a wrapper of `rfc3339_millis`, so `create`, `update` and the strict comparison of every read (point read and page selection) use the rule of the spec's "What is an RFC 3339 `date-time` (issue 335)". It fills `context_entries.created_at`, `updated_at` and `expires_at` and `goals.created_at` and `updated_at`; Config and Template have no time column, and the goal adapter, a wrapper over the driver, has no rule of its own. The driver's former `jiff` parse and its `TIME_MIN_MS` check are removed, and its tests use the shared `MIN_MILLIS`. It was PR 354, 4 paths and +166/-13 lines (the driver, its two test files and a changelog fragment, no schema, importer or verifier change), which the owner squashed on 2026-11-26 as `3a8909977` (tree `37ca3f29e`, sole parent `8b3ca7c24`). Its one regression test, `sqlite::cctg::time_tests::every_cctg_time_slot_follows_the_spelling_table_on_create_update_and_read`, runs the shared `SPELLINGS` table (84 rows) through the five columns: both families, each optional time present and absent, a `create` and an `update`, the storage class of each column, an exact read in a new transaction, and each column damaged by the kinds that apply to it (a wrong integer or a NULL where it holds an integer, an integer where it holds NULL) (672 stored records); it failed against the previous helper and passed with the change. On Linux the independent code review ran the `sqlite::cctg::` module (26 passed, 0 failed), `sqlite::goal_adapter::` (15 passed) and `sqlite::time_projection::` (2 passed), and four mutants (the old helper, a reader that skips the comparison, an update that keeps the old columns, a NULL written as 0) were each killed; its security review passed. The hosted Linux check and test passed on the combined merge of the replacement head with its base, and on the owner's squash on `main` (8,871 passed, 0 failed, 10 ignored or skipped). The previous helper projected spellings that the rule leaves NULL, and the reverse for two long zero fractions: on a disposable database that it wrote (336 synthetic rows), the new reader accepted 272 and refused 64 as `Corrupt` with check `projection`, in 128 time columns across 16 spellings. The disposition, in the spec's "Development databases written before issue 341", is to recreate an affected development database from its authoritative source before the mapping is consumed; no migration, repair, importer or verifier change; no real database was assessed. This lifts only the time-rule condition on consuming the four-family mapping. The caller binding of Context provenance, the R140 observation of caught corruption, the combined Storage adapter with R142 and R143's shared suites, the activation by T24, and the importer (T21) and `orch db verify` (T22) calling the same function, all stay pending, and the driver stays inactive: nothing outside the crate's SQLite module constructs it. |
| T10 and T8, Amendment 3 (the unit of work on the writer's thread) | The contract is written by the documentation of one PR (ADR 0023, the spec's "Amendment 3" and record M, `docs/TRAITS-FROZEN.md` and this plan), which also carries the seven-bound source change and nothing else. The owner's ruling of 2026-11-27 (record N) adds the boundary of the contained panic: the catch surrounds the callback only, and a leaf's failed savepoint cleanup is observed and raised again, not contained (policy U). The vectors A3-W2, A3-W3, A3-W6 and A3-W7 to A3-W10 are not accepted here, no engine caller exists, and the daemon uses files. As built, read from the source and tests of PR 385 at `d58dd15e4` (on #400's head `eb3e0061e`, which landed on `main` as `7a2fb42e9`; the `crates/` trees of the two are the same; it includes `3f5405194`, the completion seam below, and `8c4b534ea`, the public-constructor fanout test, and its last commit is a documentation commit) and not a result of this plan: `Storage::write` calls the SQLite-private `contain` (`writer/contain.rs`) around the caller's `WriteWork` alone, after `Unit::new` (with its one `Clock` read) and before `ensure_committable`, which run outside it. The lease, intent, retry and message leaves raise the typed `CleanupUnwind` when their savepoint cleanup fails; it is observed under record L and raised again, so `Writer::run` ends the worker. An ordinary callback panic is rolled back and resumed on the caller, and a failed outer rollback keeps its payload for the caller. The broad `WriterHandle::submit_contained` is `cfg(test)` and private to `sqlite`. Tests: `typed_leaf_cleanup_ends_writer_without_becoming_a_caller_panic`, `failed_outer_rollback_keeps_the_callback_payload_for_the_caller`, `callback_panic_is_resumed_and_the_following_write_commits`, `failed_cleanup_prevents_native_list_and_commit_even_when_callback_swallows_it`, `adapter_setup_panic_is_outside_the_user_callback_catch` (A3-W10's first case: a `Clock` that panics) and `adapter_completion_panic_is_outside_the_user_callback_catch` (A3-W10's second case, the check after a callback that returned success). The second case has an injection seam: `StorageOptions::completion_probe`, a `cfg(test)` `Option<Arc<dyn Fn() + Send + Sync>>` that `Unit::ensure_committable` calls first, before its router and native checks (`storage/view.rs`; the unit's own methods call it too, and the final check after the callback is the last call). The test's probe panics only once the callback has set a flag, so the only call that panics is that final check. The caller gets an error and not a resumed callback panic (the awaited `tokio::spawn` is `Ok`, not a `JoinError`), the failure state shows no cause, `close` returns an error because the worker is gone, a reopen on the same data directory lists no team, and a following write commits. The test asserts an error, not which error; the spec's `WriterClosed` for A3-W10 is not asserted by it. The producer's raw logs (Linux, from its private checkout): the test passed 1/0 with the probe; a mutant that moved only the completion check inside the catch failed it 0/1 with a `JoinError::Panic` (a test failure, not a compile error); the restored `sqlite::storage` run was 40 passed, 0 failed; formatting and Clippy were clean. No runtime line changed: the probe and its two fields are `cfg(test)`. The producer's combined fast gate passed on the earlier #406 head `e57880fb0` (6,614 passed, 0 failed, 10 ignored: 6,591 test events in the gate's JSON output and 23 text doctests) before this test existed; after it the checks were scoped, on Linux: at `d58dd15e4`, the `sqlite::storage` module (41 passed, 0 failed), `cargo fmt --all --check` and Clippy on `orch-infra`, `orch-core` and `orch-engine` with warnings denied (both clean); at the #406 head `1c406dd8a`, the same module (41 passed, 0 failed) and the five public `orch-infra` test binaries that PR carries (24 passed, 0 failed, 1 ignored). No full fast gate has run on a head that carries the completion seam or the fanout test. A failed cleanup with no fatal cause answers `WriterClosed` and latches nothing, and that is the contract: the owner ruled on 2026-11-27 (the spec's record O, landed with #400) that the operation's cause and the cleanup's cause are classified separately, that two ordinary causes end the worker with `WriterClosed` and no latch, and that either cause being fatal latches and answers `storage_unavailable`. The ordinary pair through `Storage::write` with a reopen already has a development proof on this head: `typed_leaf_cleanup_ends_writer_without_becoming_a_caller_panic` (`crates/orch-infra/src/sqlite/storage/containment_tests.rs`, lines 20 to 129, the same text at `dd196f952`, `3f5405194`, `d58dd15e4` and the #406 head `1c406dd8a`). It runs a real `Storage::write` on a writer whose authorizer denies, for the `orch_message` savepoint only, `RELEASE` (the operation's failure) and `ROLLBACK` (the cleanup's). Both are `SQLITE_AUTH` denials, which `classify_sql` classes `Transient`: not fatal, so the pair is the first row of the spec's by-cause table, but not one of R128's retryable codes (the spec's Amendment 3, "A transient cleanup", and the vector WP11 below name that case). The callback creates a team, swallows the message leaf's error and reports success, and a second write is admitted behind it. It asserts that both receipts carry the `WriterClosed` text (`SQLite writer is closed`), that the queued callback never ran, that the failure state holds no fatal cause and shows the shared abort, that `close` reports the unwound worker, and that after reopening on the same data directory neither the team nor the message `m` is present and a following write commits. That is a development proof on the published head and is not the final qualification: issue 149 still owes, on its frozen candidate, the qualification of the ordinary pair (the Test plan's "callback boundary" bullet), the two cases of a fatal side, and its candidate checks, and nothing here waives any of them. (Issue 149 closed afterwards, with PR #442 on `main` at `77376bc6c`, whose tests of the ordinary pair and of both fatal sides are listed in the spec's record O, "Evidence delivered"; this row is the state read at `d58dd15e4` and is not rewritten.) The test asserts the error text and not a typed variant, and it submits nothing to the closed writer, so A3-W7's refusal of a later submission is not shown by it. Issue 149's crash cases on the combined adapter are not accepted here. The PR is pending its independent review, its successful Linux check and test on the exact head, a CLEAN merge state, the lead's recommendation and the owner's merge. It records no result: a result is a receipt of the PR |
| T10, what the composition does not decide (state read from PR 385 at `d58dd15e4`, not a result) | (1) The nonfatal cleanup question is settled by the owner (the spec's record O: classify by cause); the source keeps the original cause and invents no fatal one, which is what the ruling asks, and a development proof of the ordinary pair with a reopen exists on the published head (the Amendment 3 row names it), so what remains is issue 149's qualification of that case, of the two fatal sides and of its candidate checks on the frozen candidate. (Issue 149 closed afterwards, by PR #442; the spec's record O, "Evidence delivered", lists the tests.) (2) Context provenance: the owner's ruling permits owner-authenticated Context consumption and defers the first Task-authenticated Context write to issue 397; no identity or provenance schema is authorized, and a test `Caller` is not production authentication. (3) R26, R27 and R128 production coalescing, chunk accounting and retry policy are incomplete: the owner approved the writer's retry policy (option 1 of the writer-producer proposal) and the first real event submission on 2026-11-27 (the spec's record P, "Writer retry policy" below). The writer's policy was built at `2a7cb83e4` and landed in PR #412 as `53136a969` on 2026-11-27 (not part of PR 385; PR 411 is a separate test PR: retained `BEGIN`, the same-transaction `COMMIT` retry, the outcomes, the retained write, the actual accounting), independently reviewed (the code review with conditions) but not accepted for T10 and not wired to the daemon; the coalescer, the chunking and the event producer are not built in that source. The first real event producer (issue 127) may start on a frozen writer-policy commit, and issue 127's final proofs and the T10 acceptance remain held. A development event producer now exists on PR 420's member (`9b55edbf4`; "As built: the event producer, first form" above), which is not part of PR 385 either; its admission and its retained form were changed afterwards, and the development head `4e80198f0` holds them ("As built: the event producer, encoded form" below), which is not part of PR 385 either and is not the full candidate freeze. (4) R127's active-reader interruption has a development implementation at `6706afcbc` ("As built at `6706afcbc`" above), which is not part of PR 385; its checkpoint job and its daemon schedule (T15) are separate and missing. (5) The full candidate freeze, the physical R142 corpus, the final proofs of issues 149, 167, 286 and 368 (149 and 368 have closed since, by PRs #442 and #427), independent review, qualification and the T10 acceptance remain. T10 is not complete |
| T10, writer retry policy and the first event submission (the spec's record P) | Approved by the owner on 2026-11-27 and written in the spec (R128, R27, "When a transaction fails", "Amendment 3") and in "Writer retry policy" above, by one documentation change. Step 1 is built: its source landed in PR #412 as `53136a969` on 2026-11-27 (it is `2a7cb83e4`, the correction of `f262da952`; PR 411 is a separate test PR): the vectors WP1 to WP8, WP10 and WP11 each have a test, some of them partly (the table "As built at `2a7cb83e4`" says which and how), WP9 does not exist at that head, and "Status on 2026-11-27" above records the reviews and the hosted run that the head at `2a7cb83e4` lacked when the table was written. The spec's "As built: the retained writer" states the behaviour, three readings that the source builds (every lane waits while one logical operation is retained, the writer-wide `SQLITE_IOERR` streak, a caught clean leaf refusal may commit) and one open question, `SQLITE_IOERR` in a leaf's cleanup, which stays the owner's and unchanged. The first event submission is T16's first slice, and it has a development implementation on PR 420's member, the event commit `9b55edbf4` on that writer (integrated head `07fecf1ed`; "As built: the event producer, first form" above): coalescing, the 1,000-row and 20 ms cuts, the retained tail, the rebuild after a confirmed noncommit and the reconciliation of an unknown commit, each with its tests, 650 passed, 0 failed and 1 ignored in the SQLite library and 28 passed, 0 failed and 1 ignored in the six public targets on Linux. A whole `fast` run of that head failed two `orch-cli` `remote_peers` cases and has no rerun recorded; no review, hosted run, daemon or collector wiring exists for it. Issue 127's final proofs (R127's age-and-backlog rule has an adapter-side development implementation at `6706afcbc`, and its checkpoint job has no code), the T10 acceptance, activation and release stay held. The two other options put to the owner were not chosen |
| T10, event producer: encoded payloads and the admission limits (development head `4e80198f0`, receipt order `c33037e98`) | Read from the source and tests of `4e80198f0` (tree `6db7dc8eb`, on `c3d009ab9` on `c51daaea9`) and of the correction `c33037e98` that sends a known answer after the batch's bytes are returned (the `crates/` tree of the draft train at `60a989256`): the producer keeps each event as its exact encoded JSON, charges that length and its metadata, admits an event of at most 67,108,864 encoded bytes into an empty producer whatever its JSON shape, and bounds what waits by 16,384 events, 4,096 batches and 256 MiB of accounted bytes, each checked on its own (`Rejected::TooLarge` for a batch that can never fit, `Rejected::Full` for one that must wait, both returning it whole). The earlier statement that an empty queue accepts a batch of any size no longer describes the source. It adds no trait, schema, authorization or dependency. Development runs on Linux: 225 passed, 0 failed in the focused library run of `sqlite::events`, `sqlite::storage`, `sqlite::writer` and `sqlite::read_pool`; Clippy and the formatting check clean. No whole `fast` run, hosted run, independent review or targeted security review of this head is recorded here, it is not the full candidate freeze, and nothing is accepted: the plan's "As built: the event producer, encoded form" has the tests, the runs and what stays held |
| T10 and T16, one retained producer per writer (issues 448, 456, 461 and 465) | Written as a contract in the spec's "One retained producer per writer" and in this plan's subsection of that name, from `main` at `77376bc6c` and from PR #459 at `fd81eacc3`, and read again on `main` at `23ffdc838` after #459 (`930d32585`), #466 (`4d415afb9`), #486 and #488: one retained producer (the event producer), refusal at a taken continuation slot or a queued `Events` entry as `Overloaded` after `Episode::prepare`, the token's retry eligibility after it, and the uncertain-COMMIT boundary of issue 461 item 5 checked against the code and one throwaway test. T16's acceptance carries six obligations, and obligation 6's tests of issue 456 are on `main`. Held, not changed by this text: the first caller of the generic `reconcile` (issue 465, open), the rest of issue 461, the T10 acceptance and every wiring. Whether the daemon wires the producer once per writer is not shown by any code yet: `EventProducer::new` has no production caller |
| T10, active readers (R127) and the physical R142 corpus (development member `6706afcbc`) | One commit on `07fecf1ed`, not part of PR 385 when read and not wired (it landed on `main` as PR #424, `e087144be`, and the daemon does not call it): the adapter side of R127 (one passive checkpoint on its own connection, the backlog from its frame counts, interruption of a read that is older than 30 s while the backlog is over 256 MiB, `snapshot_expired` for that one owned snapshot) and the physical R142 corpus as `cfg(test)` code on the borrowed entity driver and the shared failure state. Development runs on Linux: `sqlite::read_pool::` 11 passed, `sqlite::storage::` 57 passed, 0 failed (the plan's "As built at `6706afcbc`" has the tests; the 22 physical tests passed in the same development run). Not done: the checkpoint job and its schedule (T15), a whole `fast` run, a hosted run, an independent review, the corpus's whole current qualification, the freeze and the acceptance; nothing is activated |
| T10 acceptance (storage only) | Recorded in "T10 acceptance record" above, from `main` at `550fa43ad` (tree `214c8a372`) and the hosted push run 46135776569, which passed `check`, `test` and `ambient`. The whole review of PR #427's landing (`24c40bcf4`) and the delta review of the 32 commits after it each passed with conditions; the records of the Linux runs, of issues 166, 167, 286, 379 and 409 (the five closing lines of the pull request that carries it), of issue 127 (the owner closes it by hand) and of what stays open are in that subsection. Nothing is wired or activated, and T12, the importer and every later consumer keep their gates |
| T8 and T10, retry diagnostic format (issue 546) | Built by PR #578 on `main` `aa7cb89c1`: the lead's rulings of 2026-11-29 (ADR 0020 decision 11, the spec's "Retry diagnostic format v2 (SQLite, issue 546)", the plan's section of that name, `docs/TRAITS-FROZEN.md`, the RUNBOOK and the README upgrade note) and the code that builds them: migration 007, the v2 header and readers, the write path, `check_named_complete`, `named_objects_page` and the pull verifier. Integrated runs on the first head of the PR (builder): focused adapter 101/0, migration 19/0/1, `permanent_input` 66/0, `retry_stream` 14/0, development fast first failed (7,208 passed, 2 failed, 15 ignored: two `s17` peer-readiness tests, issue 527, each passing alone) and then passed on the unchanged head (7,210 passed, 0 failed, 15 ignored), neither hosted CI. Hosted `check` and `test` succeeded on that head and apply to it alone. One independent code review passed with conditions; this documentation corrects its two findings and awaits a scope-limited delta review and fresh hosted CI. The private driver of G6(b) is a recorded check, not CI. The consumers are not built. Issue 546 stays open until the implementation is qualified; T24 activation waits for a verified commit of `main` that contains the migration (LD1) |
| T8 and T10, permanent input refusal (issue 441) | ADR 0020 decision 8 and the original permanent-input matrix landed in PR #552 (`f1861be2`). PR #573 (`047cc50b`) landed the separate claimed-Run allocation contract and guard proof. T12 first-use and acceptance gates continue to apply. |
| T8 and T10, Task refusal precedence (issue 545) | ADR 0020 decision 8 and "Task refusal precedence (issue 545)" above describe the Task-only fix and the matrix expected after integration. The earlier combined-head results retain their original scope. Current integration, review and actual-merge CI are pending. |
| T12 and the storage port, claimed Run allocation (issue 441) | Contract written by this documentation (ADR 0020 decision 10, the spec's "Claimed Run allocation (issue 441)" and R144, the plan's section of that name, one changelog fragment) from the lead's decision of 28 November 2026 (option A), read against `main` at `55cc79e06`: `LeaseWrite` has three implementers and no operation that creates a Run, the SQLite claim tuple, its `CHECK`, its three unique indexes and its native guard exist, the references have no binding, and no `run_no` or `attempt_no` counter exists. The producer's implementation on the memory fake, the file reference and SQLite and its public matrix (47) are frozen at a code head, and the as-built sync (C3) and the `docs/TRAITS-FROZEN.md` entry are written from it ("As built (C3)" in that section). Pending: three differences of the as-built code from the contract text, pending the lead's disposition, the independent code review and any security review the lead requires, and `fast` and the hosted Linux `check` and `test` on the actual merge. Nothing is wired: the daemon uses the file backend, `claim_v2` still calls `claim_lease` and an ordinary `create`, and issue 441 stays open for T12's integrated lifecycle proof and the controller's acceptance |
| T12, workspace ownership port and process entry (R145) | Contract written by this documentation (ADR 0017 decision 29, the spec's R145 and "Workspace port and process entry", `docs/TRAITS-FROZEN.md` Amendment 4, the plan's subsection of that name), from `main` at `aa7cb89c1`. Nothing is built: no `orch-core` name, no helper, no test of R145 exists. The slices W1 to W4 are separate tasks with separate paths; of the spec's three open points, point 1 is decided by the held-process contract (next row) and points 2 and 3 are not. No first-use or acceptance hold moves |
| T12, workspace claim, fill and removal (R145 (2) and (7)) | Contract written by this documentation (ADR 0017 decision 31, the spec's "Claiming, filling and removing a task's directory", `docs/TRAITS-FROZEN.md` Amendment 4 rules 7 to 9, the plan's subsection of that name) on the held-process and process-start documentation, from the owner's disposition of 2026-11-29 (escalation 13, option A), the independent security challenge of the producer design, and the owner's disposition of the same day on escalation 14 (option 1), which accepts Git's own recursive cleanup of a failed or interrupted initialization as a sixth same-user residual for 1.1 (H1, decided; reassessed at 2.0). Nothing is built: the helper's new operations, the workspace implementation and every vector WV1 to WV32 are owed. Nothing is held on account of H1; the integration hold and all release evidence, and every process, first-use, qualification, activation and publication gate, stand |
| T12, held process and directory entry (R146) | Contract written by this documentation (ADR 0017 decision 30, the spec's R146 and "Held process start", `docs/TRAITS-FROZEN.md` Amendment 5, the plan's subsection of that name), from `main` at `aa7cb89c1` with the workspace contract of the row above. Built so far: slice F only, `Run.process_start` and its checked SQLite storage at `16c33a141` (inactive; accepted for synthetic development, not published; the spec's *Status* gives the checks, the red `fast` and the held items). On the docs base no `orch-core` name of Amendment 5, no producer, no consumer and no test of R146 exists; a held core at `94e6adbf8` has been read for the one text rule only, statically. The slices P1 to P3 and F are separate tasks with separate paths. One point is open: how an adapter's command line reaches the held start. Where the start identity is recorded is decided (the lead, 2026-11-29: an optional `process_start` of the Run detail, derived into `runs.local`; slice F, with five readings listed as open in the spec's "The start identity of a process"). Unproven or held: the legacy preflight (T21), the writer's provenance (T13), the second transaction, recovery, `process.stop`, restore, first use and activation. No first-use or acceptance hold moves |
| T2 to T27, except T4 and T4b | pending, as this table stood before 2026-11-21; this revision brings no other row up to date |

### Train 14: size of the replacement for PR 324 and PR 326

The owner ruled on 2026-11-26 that a pull request normally stays under about 4,000 changed lines and is split when it
is over about 5,000, unless the plan explains why it cannot be split; the review-slice rule of about 800 lines is
unchanged. The documentation PR 340 (merged 2026-11-26) amended step 4 of the "Workflow" of AGENTS.md from "about 3,000" to
the same two figures. For this goal's pull requests from that day this rule replaces the earlier limit of about 3,000
changed lines. Older
sentences of this plan still quote that limit for the slices they describe (the "Tasks" introduction, the alternatives
list, and the T8 and T10 split rules); they are the history of those splits and are not rewritten here.

The replacement for the overlapping PR 324 (the native driver for Context, Config, Template and Goal) and PR 326 (the
goal adapter rewritten as a wrapper of that driver) is a single change on PR 323. Its first commit,
`4056bc073e8fcd27771e8523a8f95d045e80ee3b` on PR 323's head `2d1b9eb30253f46576c6b21e1ac92461f39ff325` (tree
`04201deba85f0cec34cf496038d2442d81d9a4f0`, equal to PR 326's), has 12 files, 3,725 lines added and 1,164 removed: 4,889
changed lines. It is PR 338, which the owner squashed on 2026-11-26 as `7aaaff7b2` from the head `d77185b0b`, whose code
is that of `4056bc073` (the two differ in the spec and the plan only): 12 files, 3,731 lines added and 1,168 removed,
4,899 changed lines. That is above the usual 4,000 and under the 5,000 at which a split is required, so it is inside
the rule and not an exception; the owner confirmed the size on the same day. Where this plan describes the three-layer split of
PR 323, PR 324 and PR 326 as the way the work lands, this note supersedes the last two of those layers.

- *Why one change.* The three ordered owner squashes of PR 328, PR 323 and PR 324 replay cleanly on main, but PR 326
  then conflicts with the file additions that squashing PR 324 left behind (add/add in the driver and its tests), and
  retargeting PR 326 cannot restore the ancestry the squash removed. One replacement keeps the driver and the integrity
  tests that the review of the lower change required to be qualified with it in one squash, and the tree that the
  squashes give is the one that the earlier combined train run on PR 336 (45753065806) already passed.
- *Not chosen.* Splitting the change again, with both heads frozen and qualified together, would keep the change
  smaller but needs new construction and a new qualification; a merge commit for PR 324 alone would keep its ancestry
  but departs from the squash convention.
- *Conditions that stand.* They come from the decision to replace two reviewed changes with one, not from the size. The
  whole new delta gets independent code, security, resilience and documentation review. The replacement and a freshly
  built combined train each need successful hosted Linux check and test on the exact head, CLEAN, with the executed
  parents and trees verified; each single-parent squash is rehearsed; and the lead writes a separate recommendation
  naming the qualified heads before the first squash. PR 324, PR 326, the draft train PR 336 and every failed or
  cancelled run stay on record. The owner alone merges, one member per green main, and drift stops the sequence for
  requalification.
- *What it does not do.* It changes no merge method and lifts none of the holds on Storage composition, issue 127 and
  R140, issue 149 and issue 167, cursors and authorization, garbage collection, import, export, backup and restore, the
  two reference suites, the writer release, full T10 and T24, and it does not release the conditions that the reviews of
  these drivers set for their consumption. The corrected wording of D1 (the caller-binding prerequisite of the
  four-family driver, in the spec's as-built paragraph and its open item 6) is not touched by this note or by the time
  rule above.
- *State when this was written.* PR 338 was a draft and its own review and hosted Linux check and test were pending;
  the fresh combined train that qualified it was the draft PR 339. Nothing of it was qualified or merged, and the file
  backend served the daemon. Since then PR 338 has landed as `7aaaff7b2` (see above); the corrected combined train that
  qualified the landed tree was the draft PR 346, and the file backend still serves the daemon.

### T23 backup and recovery admission

The 2026-12-25 policy decisions govern the [active backups mount](../specs/2026-11-20-sqlite-storage.md#data-directory),
[standalone backup](../specs/2026-11-20-sqlite-storage.md#standalone-backup) and
[stop deadline](../specs/2026-11-20-sqlite-storage.md#writer-lanes).
The contract is ready for documentation review. The work below needs implementation and proof
before serving either operation. T23 implementation starts switched off after review.
Apply the R138 ordering below to TV-4 through TV-6. Those installed proofs remain due.

| Boundary | Required Linux proof |
|---|---|
| Common mount | Pair an ordinary layout with a separate mount and a bind mount at the active `backups/` parent. Cover substitution and unsupported mount lookup. Preserve existing lock and marker refusal precedence. Check startup, migration, backup, export, restore and recovery before storage or output changes. Assert that the refusal itself names `backups/` and the actual cause, tells the owner to correct the layout while stopped and idle, and directs the owner to export to another disk after that correction. Compare recovery state as in the R138 row. Show that an external export destination can be on another disk. |
| R75 and R85 | With available bytes equal to the floor plus the remaining backup size, admit; one byte below, refuse with `quota_exceeded`. Exercise both checkpoints, before the first database page and before the manifest, with fresh values. Cover invalid per-size input, overflow and failed measurement with separate refusal reasons, and failed removal or sync with separate cleanup evidence. Put workspaces below their floor on a separate filesystem and prove backup admission uses only the data filesystem while new runs still refuse. Exercise the shared filesystem case with one measurement per checkpoint. Prove export still measures its four subjects at its existing checkpoints and that standalone backup remains available outside packed archive limits. |
| Retry completeness | Bind the project before inspecting the row for disclosure, and refuse before copying a page on proven damage. Cover an exact accepted ID, a dotted imported ID, an oversized or unreadable key and native SQLite failure. Preserve the refusal and shared `Unavailable` precedence. |
| R139 | Hold a filesystem call before the export link and separately after it. For each daemon case, assert it logs the pending operation and step and initiates process exit at the deadline without extending it. Assert the kernel retains the lock while the process remains alive, then release the call and verify actual exit and immediate lock reacquisition. For each joined in-process case, assert the stop returns incomplete at the deadline and retains the lock with the unsettled work. Release the call and check the cancellation checkpoint or publication and cleanup as appropriate, then verify immediate lock reacquisition after settlement. Keep the snapshot, live failure attribution and copy ID custody through settlement. Apply the [durable copy ID proof](#durable-copy-id-proof) at T24. |
| R138 recovery | Before use require the P1 noncreating lock. Check for unchanged holder bytes when acquisition or the identity checks refuse. After acquisition and identity checks, verify immediate publication on the same inode before the long checks or hash. Preserve R30's no-write contender behavior, exit 4 and holder fields. With an incomplete record assert an unknown holder and no guessed PID. Under the same lock, validate the bounded standing marker before secondary entry permissions, then validate direction, confined parents, member types, layout and all cleanup candidates before cleanup. For malformed markers, wrong direction, unexpected layout, mount refusal and step 5 read-only failure, compare restore state byte for byte, including marker, temporaries, scratch, pre-restore entries and members. Exclude only the holder record inside `orch.lock` by name. |
| R138 cleanup | In the inactive helper, assert classification only for `FinalCheck` and unchanged restore state with no standing marker. The caller's no-marker sweep decision is separate. For eventual continuation with empty or absent staging, prove that step 5's read-only check passes before cleanup. For admitted forward work and abandonment, check unread eligible removal, no promotion, preservation of nonmatching entries, root sync even with zero removals, and re-admission after a partial removal or sync failure. Include terminal `back` and retain the installed interruption and startup proofs. |

Apply the ordering in the existing recovery cases
`a_leftover_temporary_marker_is_removed_unread`,
`an_unexpected_layout_keeps_the_marker_and_is_refused`,
`a_marker_that_fails_its_check_refuses_every_command_and_changes_nothing`,
`a_restore_stopped_inside_its_final_check_is_finished_by_continue` and
`an_abandonment_stopped_in_its_cleanup_is_finished_by_abandon`.

#### Durable copy ID proof

Keep the [durable copy ID contract](../specs/2026-11-20-sqlite-storage.md#durable-copy-id) and its
implementation in the same PR. Before serving backup or export, use fresh synthetic projects to
prove first initialization on new, imported and existing databases, no writes on a refused startup,
file-before-row ordering, recovery using the same ID after interruption or sync failure, and
resolution of an uncertain row commit. Show that a normal restart keeps a matching pair and makes
no writes to either record.

Prove that backup and export work with a matching pair and refuse when it is missing, inconsistent
or unsafe. Check that a mismatch leaves both records intact and that the startup warning names
backup and export and directs the owner to restore an older backup. After completing a restore,
restart and take another backup with the rotated ID. Prove that abandoning a restore returns the
original pair or its original absence. Joined cases are not run locally. The integration owner
runs the required checks on the combined head.

Keep R41 recovery, cursor freshness and R77 lineage and epoch fencing separate. For the SQLite
switch, prove R138 separately with a synthetic standing marker and evidence that startup
refused before any SQLite open.

## Test plan

- The spec's acceptance checks, by name, are the proof of each requirement. The gate lines map to them in the
  spec's "Gate lines" table.
- The conformance suite runs on the file adapter from T2 and on both adapters from T10 to the end. Engine and
  daemon tests added by this stack run on both adapters until T25.
- Crash points (process kill; issue 149). T10's two crash test files each start a child process that reaches a
  boundary, sends one marker byte over a private socket pair and blocks; the parent waits for that marker, requires
  the expected one, sends `SIGKILL`, requires the child's status to be signal 9, reopens the data directory and
  compares the complete rows. `sqlite_crash` does this to the production writer with two tables: (S) between two
  statements, (B) with both statements run and the callback not yet returned to the writer's commit (both before
  `COMMIT`, so nothing survives), and (C) after the successful receipt, which the writer sends only after its commit
  returned (both rows survive). `sqlite_storage_crash` does it through the public `Storage::write` with a config
  and a template: (S) the config is created, the template is not and the callback is blocked; (B) both are created
  and the callback has not returned; neither family survives either. (C) is a successful receipt and both records
  survive; (N) is a following write that has created both of its records and has not returned, and only the earlier
  receipted records survive. The marker shows that the child reached the phase. The signal rules out a normal exit.
  Neither shows that the transaction was still active at the instant of the kill: the child's wait for the release
  is 10 seconds, so a parent delayed past it lets the callback start unwinding before the signal arrives, and the
  parent's marker wait is bounded by the same 10 seconds. Not verified, and no case claims them: an interruption
  inside SQLite's `COMMIT` call and a power loss (with `synchronous = FULL`, hardware or file system recovery).
  T12 and T13 inject a stop before and after every statement of each multi-entity operation and assert
  all-or-nothing on SQLite.
- Sensitivity of the crash cases to timing. A deliberately premature receipt was caught in 31 of 31 macOS trials.
  That is history, recorded from issue 149; further macOS timing and recovery measurements are issue 181 in the
  After 2.0 milestone, and none of it is a release gate. On Linux, at `24c40bcf4`, one development measurement exists: a
  temporary change to the writer alone made it send its receipt from inside the callback, before `COMMIT`, with no
  added delay, and the public case (C), `public_kill_after_receipt_preserves_both_families`, failed in 31 of 31
  separate runs at its complete-reopened-records check (exit status 101 each; the change is not in the tree). It is
  a timing-dependent sample from one host. It does not guarantee that every premature receipt is caught.
- The lanes' order is tested with a fake clock (T10). Their budgets are only measured, under load: by T4
  against the first budget, by T4b against the revised one, and by T16 on the path that ships. Every counted
  repetition of T4b and T16 holds checkpoints by the production rule. A green suite is not a performance
  result, and neither is a run on a container that stands in for a host. Since 2026-11-21 none of those
  measurements is part of 1.1 (the spec's record I): T4b is not run and T16 measures nothing, so 1.1 states
  no performance result at all, and the order is what its tests prove.
- A real suspend and resume on an isolated macOS machine (spec R42) was a recorded check. The owner's ruling of
  2026-11-23 (the spec's record K) withdraws that macOS check for every release through 2.0 (the physical macOS
  observation is issue 178), and the prototype's passes on macOS arm64 stay as history. The Linux check stays: a
  supervised process through a real suspend and resume of an isolated Linux host that the owner has authorized,
  tracked in issue 110 and pending. The clock-seam test injects the clock and proves renewal ordering only; it
  does not stand for that check.
- Processes (spec R100, R119): every test that could signal uses a fake process table that records each call,
  and asserts that a pid read from a source or a backup is never signalled.
- A restore's steps (spec R138): a child process is stopped before and after every copy, sync and rename,
  and so are `--continue` and `--abandon`. After each stop the test asserts one of three states and no
  other: the live state unchanged; the marker present and every start refused; or the restore complete.
  A continued restore is compared with an uninterrupted one, and an abandoned one with the replaced state
  byte for byte. Free space is set one byte under the need, and a copy is made to fail while staging.
  The stops include each step of the marker's publication (create, write, sync, rename, directory sync),
  for `forward` and for the change to `back`, and each rename of `orch.db`, `orch.db-wal` and
  `orch.db-shm` where the replaced state has the two companions and the staged state has none. Each
  command is also run a second time. A layout that the steps cannot leave, a marker that fails its check
  and, while the direction is `forward`, an abandonment after the staging directory is gone are each
  refused with the marker and temporaries kept. The restore admission checks above cover cleanup ordering.
  The stops also include each read of the last check, which opens no
  database, and each removal of an abandonment's cleanup: a part of the staging directory gone, all of
  it gone, and the `pre-restore` directory gone as well. After each of those the test asserts more than
  a refusal: `--continue`, or under `back` `--abandon`, runs to its end, and a state that both commands
  refuse fails the test unless the spec's table of stops calls it unexpected. No `-wal` or `-shm` may
  appear at a live name while the marker exists. These are stops of the process. No test cuts the
  power, and the spec's "What a sync promises" says what is therefore not proved.
- A stop (spec R139): with a second connection holding the write lock and a fake clock, the stop ends at
  its bound in that case. The backup and export cases above cover daemon exit initiation and the joined
  stop result at the same deadline. Each step is recorded in order; events handed over and not
  committed are a gap row after the next start, or are named by the stop when their record could not
  be written. An event has its number
  at handover; a start continues above the committed and the recorded numbers; a second stop keeps the
  first record's ranges; the record is removed only after its gap rows are durable (a fake reports the
  commit as not yet synced); a start that is killed and run again writes each gap once. The ranges are taken after the writer's
  last transaction, and a start writes no gap row over a committed event (a record with such a range
  is planted).
- Task corruption and the writer (spec R140, R141): each check of the format's read is planted in turn, and a get, a page,
  a snapshot, a unit of work and a live backup or verification each return `TaskCorrupt` with no partial page and fail the
  writer. An absent task, a stale revision, a refused value and an admission timeout do not. A callback that catches a fatal
  cause still fails the writer and aborts the transaction; a failed operation rollback is classified in both causes and a
  fatal one wins; a failed savepoint rollback forbids the commit; an ordinary failure rolled back successfully may be
  caught and unrelated work commits. A corrupt backup, export or import file refuses its command and leaves the writer
  usable.
- A failed top-level rollback (spec R128, record L): a connection whose `ROLLBACK` is refused (a test authorizer
  stands for it) ends a request in an error. The cause is latched; the next request on each lane, a claim and a
  checkpoint are answered `storage_unavailable`; the report names the writer connection and the cause; and after the
  process stops the file holds no row of the failed request. A rollback that returns an injected ordinary (non-fatal)
  error while the connection is outside a transaction latches nothing for this cause, and the writer serves the next
  request. With the latch set and the transaction ended by SQLite (a `RAISE(ROLLBACK)` trigger), the answer is
  `storage_unavailable` and not `TransactionAborted`, and a write made after the latch is not durable. A callback
  panic is not mapped.
- The callback boundary (spec Amendment 3, records N and O; issue 149): five cases, each kept apart, none standing for
  another.
  (1) A callback that panics: rolled back, the panic resumed on the caller, nothing latched, and the worker serves the
  queued request and the next write (A3-W2). (2) A leaf whose savepoint cleanup fails with no fatal cause, the
  operation's cause being ordinary too (the ordinary pair, decided by record O): the worker ends, the running and the
  queued receipt are `WriterClosed`, nothing is latched and a later submission is refused (A3-W7). (3) The same with
  `SQLITE_CORRUPT` or `SQLITE_NOTADB` on the operation's side, which a successful outer rollback would not have shown,
  and with a fatal result on the cleanup's side (the other side ordinary in each case): the cause is latched before the
  unwind is raised again, and the receipts are `storage_unavailable` (A3-W8). (4) A callback panic with a refused outer
  rollback: the payload reaches the caller, the `RollbackLeftTransactionOpen` latch is set and the worker ends (A3-W9).
  (5) A panic of the adapter's own code outside the callback (A3-W10). Issue 149 carries (1) to (4) separately on the
  combined adapter, and each ends with a reopen that shows no row of the failed request (for (1), none of the panicking
  callback; the queued request's row is present). Case (2), the ordinary pair, and its reopen are evidence that issue 149
  owes through `Storage::write`: the receipts are `WriterClosed`, no cause is in the failure state, a later submission is
  refused, and after reopening on the same data directory neither request's rows are present and a new write commits.
  **Now:** issue 149 is closed by PR #442 (`77376bc6c`), whose tests of cases (1) to (5) are listed in the spec's record O
  ("Evidence delivered"); they are in `sqlite::storage::containment_tests` and passed at `8df7ba9a0`.
  A real `SQLITE_CORRUPT` on the cleanup statement itself cannot be produced through SQL while `rusqlite`'s `functions`
  feature is off, so the draft injects that one directly at the leaf's cleanup call; the operation-side corruption is a
  damaged page.
- Other connections (spec R137, R140): a result is injected at the checkpoint, read, query and backup
  connections in turn. Corruption fails the writer from each; other failures are counted and reported at
  their thresholds and do not fail it; each outcome of a checkpoint call is produced from injected counts,
  and a running total repeated by the next call credits no second copy. As of 2026-11-27 (issue 430) this is not built as written: results are injected at the shared
  state for the checkpoint and tool sources and at a pooled reader, no real checkpoint call, query or backup connection is made to fail, and
  R137's outcomes of a checkpoint call have no code (T15). The spec's "R140's tests" lists what exists.
- Deferred on 2026-11-21 with T4b, kept as a record and not due in 1.1, where no verifier is built.
  The verdict (spec "The verdict", "What a miss selects"): the verifier of T4b gives every row of the
  spec's table of cases as written, from recorded inputs made for the purpose, the mixed cases included
  (a defect beside a miss, an unknown correctness or a backend not shown beside a miss): a verifier that
  selects any path for them is wrong. So is one that selects a path when the two platforms miss different
  kinds of limit in one cell (the owner's answer of 2026-11-21). The kinds are operative (the spec's
  record H): the verifier reads the kind of every miss and matches on the cell, the population and the
  kind together. One that matches by cell alone is wrong; one that names the kinds in its report and
  selects without them is wrong; one that selects a path while a miss of steps 2 to 4 stands anywhere in
  the data set is wrong; and one that selects nothing for an eligible data set in which every miss is a
  valid miss in a population that holds events, shown by both platforms in the same cell, population and
  kind, is wrong as well: the fallback is selected there, for one such miss and for two kinds of miss that
  are each matched. The verifier gives the headline and the exit of every row of the spec's table of what
  may follow a data set as well: one that gives `FAIL, INCOMPLETE` or `INCOMPLETE` where a repetition has
  a defect, beside an absent platform or an `invalid` set, is wrong. No repetition of the
  measurement is shortened or run again to make such an input. The rows of what may follow a data
  set are a rule for whoever starts one under the spec's "Event measurement": after a mandatory miss none
  is started without the owner's recorded word, the fix of a defect included; nor is the second
  platform's block, nor the replacement of an `invalid` or `host_not_idle` set of five. A selection
  starts no measurement of the path it selects. A method that proposes a campaign (T4b) carries, with
  whatever it proposes for a block that is already running: a check at every start of a second block or
  of a replacement, which reads the recorded budget axis and the owner's recorded word and refuses with a
  record; and for any stop a bound within which the processes it owns are ended and the host's lease is
  given back, an end record is written or the coverage is marked incomplete, and partial output is kept,
  with a control test (the resilience review of `ec68890`, N17). That is not due before a campaign is
  proposed, and none is authorised.
- The importer is tested on generated projects of the live project's shape and on a hand-written corpus of
  damaged input (T21), then once on a copy of the live project (T27).
- Names and paths (spec R101 to R108, R117, R118): every test that plants a hostile name, link or special file
  also plants a canary outside its root and asserts that the canary's bytes and metadata are unchanged and that
  its contents appear in no row, blob or report. The vectors of the spec's "Filesystem names" are tested as
  written, by T9 for the confined directory, T11 for blobs, T12 and T13 for the finish file, T21 for a 1.0
  source and T23 for backups and exports. Since 2026-11-21 no task tests an event file: its vectors, the
  name's included, are due only with the event fallback, which 1.1 does not build (spec R63). The run ids of
  those vectors are tested on the finish file instead, by T12 through the write and the removal after the
  commit and by T13 through recovery, each with the canary (spec R129).
- Two ids on one workspace (spec R117, R118): the pair `tsk_Case` and `tsk_case` and a foreign directory and
  branch under the other spelling, each with a canary, are tested as the spec's vectors say: by T8 and T9
  for the storage, T21 for a 1.0 source, T23 for an export and a backup, T12 and T13 for prepare, reuse,
  merge, cancel, failure and cleanup. R117's tests do not depend on the filesystem. R118 is accepted on Linux
  through three paths, none inferred from another: the injected folding listing, the native exact-name,
  device-and-inode and canary checks on the Linux filesystem the test uses, and the real folding branch wherever
  that filesystem folds case. Each test says which paths it ran and which it did not and why. No folding
  filesystem is required or provisioned (the spec's record K). At the time of this revision none of the R118 tests
  exists, so every path is pending implementation in T12 and T13. The claim, fill and removal vectors WV1 to WV32 of the spec's "Claiming, filling and removing a task's directory" are tested by T12 (W2 and W3) in the same way, each with its canary, and each says which of its paths ran.
- Hostile input (spec R109 to R116): the vectors of the spec's "Import bounds" are tested as written, each
  limit at its value and at one over. T21 owns the 1.0 source documents. Each legacy entry runs in a child process and must end with its stated refusal within 30 s and with measured peak RSS at most the default 1 GiB under escalation 26 (R116, amended through 2026-12-02), with
  the source byte-identical and the destination as the spec says for that refusal. T23 checks archive layout
  and hashes under R113 to R115. The escalation 15 section above also requires
  the scratch lifecycle and failure checks, escalation 26 enforcement/measurement coverage and a linear importer-work proof as qualified by escalation 19, including
  long common prefixes and comparator work; neither measurements nor this plan supply that proof. The
  escalation 16 exception above requires successful complete write and retained resume within 60 s only on
  its 48-key synthetic native Run fixture; dry run and every other case retain their prior criteria. Partial-stage
  exit 1 cannot establish completion, and the original measurements and verdicts remain unchanged. Escalation 18
  requires the locked destination-read checks and all 18 corrected-freeze release cases above, with a verified
  nonempty unfinished prefix before every resume; only the destination housekeeping expressly authorized above may occur during
  either read, and every table and row must remain logically identical. Acceptance and publication stay held.
- `./xtask/gate.sh full`: T18, T23 and T24 (security-relevant and process handling), and once for the goal in T27,
  on native Linux. Every PR: `fast` after each commit, the pre-PR check before opening, Linux CI
  green at the final head.
- No dashboard behaviour changes, so no new tmux test; the existing ones must stay green through T17 and T24.

### Archive import proof plan

T23 runs these `db_export_import` cases on Linux with synthetic backups and isolated destinations.
They are required checks, with implementation and results pending. Qualify plain recovery first.
Keep archive recovery switched off through implementation and independent review. Before archive
import may publish a marker, require complete archive recovery and independent restart and installed
proofs. See the [archive recovery contract](../specs/2026-11-20-sqlite-storage.md#archive-import-destination-and-recovery).

| Named test | Required evidence |
|---|---|
| `archive_import_refuses_discovery_collisions_before_installation` | Refuse wrong-project pointers, records naming another directory, malformed or linked entries and unsafe destination parents. No database or discovery entry is published and occupied entries and canaries are unchanged. Accept an exact pre-existing mapping without overwriting it. Keep the existing-database refusal even when both mappings match. |
| `archive_import_binds_the_destination_without_using_the_source_path` | The snapshot still records the source path. Restore to a different selected directory while the old path has a same-id pointer. Leave the old project untouched. Check aliases and exact-name adoption only at the destination, confirm before installation, and start there through the published discovery files. A subsequent start from a copy still refuses under R34. |
| `archive_import_recovers_discovery_at_every_publication_step` | Cover each distinct boundary once: member moves, the discovery transition, staged discovery writes and their syncs, exclusive publication and parent sync, final verification and staging removal. Continue to the uninterrupted installation. Verify both discovery files and both parents are synced before staging removal and staging removal is synced before marker unlink. At the same member layout before and after the transition, require permitted abandonment before it and refusal once the transition is visible. Exercise interrupted `back` and both commands using the existing destination and project selection. |
| `archive_import_recovery_refuses_identity_drift` | Check destination, archive or installed-state binding, workspace adoption and discovery or parent drift with the marker retained at refusal. For entry-only drift before the transition, `--continue` refuses and `--abandon` succeeds leaving both discovery entries as found. After the transition, repeat refusal when discovery drifts, including with staging gone. Include an exclusive publication collision. |
| Archive marker and writer | On every publication check the archive type, project id and admitted archive digest through `forward`, `discovery` and `back`. The archive writer cannot emit a plain marker. Refuse missing number, unknown number and missing binding with the marker kept. The unknown-number refusal attributes the marker to a newer orch and omits manual recovery guidance. These are the three marker damage cases. |
| `archive_import_reclaims_unmarked_recovery_scratch` (IR-9) | Use the restart outcomes below in both applicable directions. Keep the cleanup bounds and the ordinary sweep exclusion check. |
| `export_then_import_reproduces_every_row_and_hash` (G4) | Complete E1, E2 and E3 from the [G4 comparisons](../specs/2026-11-20-sqlite-storage.md#g4-comparisons). Use the installed database and files for E3. Keep G9 fencing and confirmation evidence separate. |

#### G4 evidence

1. **E1, transport.** Before the restore transition, compare the source backup with the unpacked input. Match member names and the SHA-256 of `orch.db`, `manifest.json` and every blob.
2. **E2, pre-transition database.** Before migration or stamping, compare `PRAGMA user_version`, the schema definitions in `sqlite_schema` (including table and index SQL), and columns exactly. For every table, compare primary keys and rows in both directions and match each field's SQLite storage class and value. Include cases that distinguish integer `1` from text `'1'` and NULL from empty text.
3. **E3, installed database.** Repeat the exact version, schema and typed row checks against the baseline. Include a current-schema fixture and an older supported schema fixture. For the latter, migrate a separate copy of the original snapshot independently of restore and compare against that migrated copy. Build the expected rows from the baseline and assert only these changes:
   - The R115 `project-directory` row holds the confirmed canonical destination. `lineage` and `generation` hold the new R77 values. Check the affected `daemon_config` revisions.
   - All backup leases are gone. Check R100/R41 closure values for the runs and their owned task and agent rows, including column, detail and revision changes. Check the affected closed task's `retry_queue` and `retry_blob_refs` removals and any replaced `/error` and cleared `/current_task` blob references.
   - Pending `process.stop` rows have `done_at` equal to the stamp time. Check all other intent rows and fields for equality.
   - Saved dispatch is `off` with the expected revision. Cover an absent row, a saved `on` row and a saved `off` row.
   - `peer_reservations`: each reservation that is open in the snapshot, of any project, is `closed` with `state` as the only changed column. Each reservation already `closed` is reproduced byte for byte. Seed one open and one already closed reservation in the same project and compare both, so that a closure of the closed one, a change of another column and a missed open one are each drift.
   - `schema_migrations`: each `applied_at` that the snapshot already holds is reproduced byte for byte. For a step that only the restore applies (an older fixture), compare the same identity and content and accept an `applied_at` only inside the interval that the test itself measured around that step's migration, on each side for itself (the independently migrated baseline copy and the installed database), since two runs need not share an instant. A step with no measured interval or a time outside it is drift. No other column is compared by a window. Include steps 012 and 013 where they apply. No migration is added.

A restore ends every attempt recorded in the database, so all restart bindings are removed; every row outside the listed changes is reproduced.

Require equality everywhere else. The row comparison must detect drift in `identities` and `identity_tokens`. Check the installed blob set and each blob's hash, `repos/`, the empty spool, the generation file against the installed row, and both exact destination discovery mappings. Staged comparator results leave the installed G4 proof pending.

#### IR-9 restart outcomes

Use one check per distinct stop, with positive and refusal outcomes where the state calls for
them. Record operation order, sync results, directory identities, names and bytes. In this table
the scratch is the reserved archive directory and the data directory is its parent.

| Finding and stop | Evidence required |
|---|---|
| F1, F2, F6. Retirement interrupted while only the record remains, after its removal with an empty scratch directory, or after directory removal before the parent sync | Under the lock, require marker absence and a successful data-directory sync in this process. Require actual reclamation of proven scratch. Sync scratch in this process before deleting the last record, even if only the record remains. Reclaim the empty recordless directory when its exact name, type, owner and mode prove it under the lock. If the directory is absent there is nothing to remove. A parent-sync failure prevents reporting retirement. |
| F3. Independent persistence model at marker unlink and during cleanup | Model name changes and file contents, including both discovery parents. Emit a returning marker with its complete matching recovery record and verified input. Recover to the uninterrupted forward result or to the restored back state. Once either protected file is removed, require durable marker absence and the corresponding final state in the model. Keep the record reachable while removals of other contents are unsynced. Require a wrong-order control to fail. |
| F4. Original process fails the post-unlink data-directory sync, or a later importer fails its own guarding sync | The failing process deletes nothing from scratch. With a successful sync and proven scratch on a subsequent attempt, require actual retirement. If the model treats that success as covering the earlier failed sync, label the assumption. Process-stop readback and traces leave the medium state after an earlier failed sync unproven. |
| F5, F6. Stop before record or marker publication, or find unknown or replaced scratch | Reclaim a proven empty directory, a proven interrupted extraction before the record, and a proven unpublished record with its input. For a missing record, apply the specified name, type, owner and mode proof and check the known entries and bounds. Refuse and name unproven scratch, preserving it and canaries. |
| F7. Marker unlinked, with or without a prior successful directory sync, or marker lookup does not establish absence | The later import must make its own successful sync and actually retire proven scratch when no marker stands. Forward completion then refuses the existing database. After abandonment fresh extraction may follow retirement and ordinary admission. Compare the database, both discovery files and source archive across reclamation. Marker presence or a lookup error prevents both deletion and new extraction. Markerless recovery commands exercise ordinary sweep exclusion and leave archive scratch alone. |
| F7. Visible `forward`, `discovery` or `back` rename before data-directory sync | An admitted restart syncs the data directory before its first move, discovery write, undo or removal. Include zero-move `back` whose first action is removal. `--abandon` refuses under `discovery` and `--continue` refuses under `back`. Verify actual discovery checks and syncs, including after staging is gone. |

Ordinary sweep exclusion alone covers only that sweep. The model assumes no intervening write by
another command. Record installed process-stop observations separately from model results. Neither
provides power-loss evidence.

**T26 handoff.** Give recognized archive recovery its own manual section. Use the existing project
and data directory selection, document when abandonment is available, and require the operator to
finish and verify both discovery mappings before removing a marker by hand. For an unknown format,
report that a newer orch wrote it. Keep that refusal separate from the manual procedure.

### Packed container proof plan

R113's reader follows the spec's
[Packed archive container](../specs/2026-11-20-sqlite-storage.md#packed-archive-container) and
[ADR 0037](../decisions/0037-packed-archive-container.md). It is built switched off, in this order: these
documents, the dependency with the reader, then the reviews. All checks run on Linux with synthetic
archives. Every row is pending. Results from the earlier handwritten reader do not count for this one.

| Check | Required evidence | Needed before |
|---|---|---|
| Dependency | `tar` 0.4.47 in `[workspace.dependencies]` with default features off, used by `orch-infra` only. The lockfile gains the packages that ADR 0037 expects, with the registry's checksums and without `xattr`. The pinned toolchain builds it. `cargo deny` passes with no new exception. | Landing |
| Container vectors | The spec's container vectors pass on the reader that uses `tar`, with the order of admission, the limits and the refusals unchanged. | Landing |
| Memory | Peak resident memory at both E539 limits is at most 1 GiB. Above that, stop the slice and record the result for E539 disposition. | Landing |
| Reviews and CI | Independent code and security reviews of the same head, then hosted Linux `check` and `test` on the actual merge. | Landing |
| Independent archive | The reader accepts a conforming archive that a separately sourced tool wrote. None has been read so far. | First use |
| Inactive export writer | R80's writer passes the limit, framing, source, space callback, staged readback and publication vectors with seeded failure controls. Measure peak resident memory at both real E539 limits and stop above 1 GiB. | Landing of the writer |
| Export writer | Exercise a real archive past 8 GiB, check interoperability in both directions with an independent tool and prove publication on each supported filesystem. | First use |
| Extraction | Confined extraction verifies again what it writes (R113, R114), and the [archive import proof plan](#archive-import-proof-plan) passes. | First use |

## Rollback / compatibility

- **A user's data.** `orch import` never writes `.orchestry/`, so going back to 1.0 is: stop the 1.1 daemon,
  install the 1.0 binary, start it. Work done under 1.1 is not carried back. The 1.1 daemon holds the 1.0
  owner lock while it runs, so the two cannot run on one project at once.
- **The stack.** T8 to T23 can each be reverted alone: until T24 the product runs on files. T24 is the point
  of no easy return for a developer's project on `main`; it is reverted together with T25 or not at all.
- **Packed archives.** Until the first export ships, the R113 reader and its `tar` dependency can be
  reverted together, and no stored data depends on them. After that, a change must still read the archives
  already written or give their owners another way to restore.
- **Protocol.** T17 raises `LOCAL_PROTOCOL` to 3: clients and daemon must be the same build, as today; the
  stop intent still crosses the skew.
- **Peers.** The peer protocol does not change; a 1.0 peer and a 1.1 daemon are expected to interoperate, and
  T27 records the check.
- **Amendment 3.** A source-level change with no on-disk effect; see "Amendment 3: the unit of work on the writer's thread".
- **Schema.** Forward-only. A newer database refuses an older binary. The copy the daemon makes before each
  migration (spec R124) is the way back; a scheduled backup is not in 1.1 (AP9). That copy holds the database alone, loses
  every write made after the migration and may name blobs that a later sweep has deleted; restoring it is `orch db
  restore` and nothing else, and which binary restores a copy of one version over a state of the next is T23's to specify
  ("Retry diagnostic format v2 (issue 546)"). Take `orch db backup` before an upgrade that migrates.

## Docs to update

README (upgrade notes: one import per project, the data directory, rollback and what it loses, keeping the
1.0 binary), RUNBOOK (lock holder, unfinished import, a 1.0 state that changed after the import, disk floor,
backup and restore, the copy before a migration (and what it does not recover), a damaged retry diagnostic that holds a sweep, a failed writer, never writing to `orch.db`, stale
revision, the removed file procedures), ARCHITECTURE (§1, §2.1,
§3.1 and §3.3, §4, §5.1 to §5.3, §6.1), `docs/TRAITS-FROZEN.md` §2, the manual (storage, import, `orch db`,
attention, the plain statement about `preapproval`), a new `docs/storage.md` (schema, data directory, export
format), CHANGELOG, ADR 0017, ADR 0023, `docs/decisions/README.md`.

## Open questions

- The owner has answered all 38 ids of the spec (O1 to O10, AP1 to AP20, D1 to D8): 37 as recommended, and
  AP13 in its direction. No id is pending. The spec's "Owner's answers" gives the record for each and
  what each answer does not settle. An answer is not a proof, a review or a delivery.
- Four importer points from 2026-11-22 still use their drafted defaults: T21-C1, T21-C2, T21-X1 and
  T21-X2 (spec record J). PR 158 supplied the text for the initial caller. The owner answered T21-O1 on
  2026-12-26. PR 1373 implemented it on `main`. The evidence and open first-use work are tracked below.
- Permission to use the live copy for T4c (AP8) remains a separate owner decision.
- The owner deferred the numbers and results of AP13 (T4b) with the measurement on 2026-11-21
  (the spec's record I). They are outside the 1.1 gate.
- The owner chose option one of AP14 on 2026-12-23. The decision releases the switched-off T23 slice
  and its synthetic test. Implementation and release proof remain due.
- By the answer D8 the spec is approved only after the validation and the PRs of the entry steps (T2 to
  T5) and the reviewers' conditions, and its PR stays a draft until then. That answer was given while PR 1
  was an open draft. The owner merged PR 1 on 2026-11-21 at its first-review text (`f5637805`), so `main`
  holds the spec, this plan and ADR 0017 as they stood before the review corrections and the answers, and
  this corrected text reaches `main` only through a follow-up PR. The record does not say that the merge
  approves the spec, changes D8 or releases a product task, and this plan reads it as none of those: the
  spec stays `draft`, this plan `proposed` and ADR 0017 proposed, D8's conditions are unmet, and D8 is read
  as standing for the follow-up PR. By an answer of 2026-11-21 given under the owner's delegation (the
  spec's record H) one new follow-up PR may be opened as a draft from the reviewed correction once its
  publication checks and its disclosure package are ready. A draft is not accepted content: D8's conditions
  stand before the
  spec is approved and before that PR merges, and merging it chooses no proposal that is still pending,
  accepts no number or result and releases no product task. When it merges is the owner's to rule;
  nothing in this plan depends on when. Showing the owner the corrected text does not wait for the entry
  steps.
- The owner has answered AP11: a restore lineage is carried beside the epoch (ADR 0017 decision 16, spec R77
  and R132). T5 still has to confirm the mechanics and settles how a process is held until its pid is
  committed (R96). Nothing before T12 depends on either.
- **Deferred by the owner on 2026-11-21** (the spec's record I): this item is no longer open for 1.1. T16
  stores events in SQLite by the batched design, no fallback is built, T4b is not run and nothing is measured
  as built. The rest of the item is kept as a record; the rulings in it are not withdrawn and have nothing to
  act on until latency is taken up again.
  T4 missed the first budget on macOS and has no figure from native Linux; that result is kept. The owner
  directed a revised workload and budget (spec AP13), and T4b measures it by the method the spec states. The
  numbers of that budget are proposed and not accepted: T4b's results and the numbers go to the owner
  together, with what the spec proposes for the three numbers that do not agree with them (lane 1's 50 ms,
  lane 3's 1 s, the collector's 256 events or 250 ms), and the owner's ruling chooses T16's path. By the
  owner's ruling of 2026-11-21 every miss is kept, a miss selects the fallback only when it is attributable
  to events, and a miss without events or on one platform alone selects no event path and goes back to the
  owner (the spec's "What a miss selects"). By the owner's two answers of 2026-11-21 that followed, "one
  platform alone" is judged by kind of limit and population, so two different kinds of miss in one cell,
  one on each platform, select no path; and after a mandatory miss in a `valid` or `host_not_idle`
  repetition no further data set is started without the owner's word, whatever the headline, a data set
  that only fixes a defect included (the spec's "The verdict"). By four answers of 2026-11-21 given
  under the owner's delegation (the spec's record H) the five kinds are operative in that judgment, with
  the cell and the population kept in the match; a miss of steps 2 to 4 anywhere in a data set keeps it
  from selecting an event path, while an eligible data set in which every miss is a valid miss in a
  population that holds events, shown by both platforms in the same cell, population and kind, still
  selects the fallback; and starting the second platform's block after a mandatory miss on the first, or
  replacing an `invalid` or `host_not_idle` set of five while such a miss stands, is further measurement
  that needs the owner's word. Selecting a path is not permission to measure it and does not qualify it
  to ship. Settled by no answer, and open: what is done with a block that is already running when a
  mandatory miss is seen, and whether the blocks of two platforms may overlap or be run in turns; no
  measurement campaign is started before those two are settled. Open as well: which data set a block that
  the owner allows belongs to. The path that ships is measured as built
  before T16 merges.
  T16's scope is written for either.
- This revision proposes, and nobody has yet reviewed or approved: the limits for an idle host and the
  platform classes; the times of a stop (10 s, 5 s, 20 s); the counts and times of the reports for other
  connections (three in a row, 5 minutes); the 1 s before a failed checkpoint call is tried again; the
  4 KiB bound of the restore's marker; the names `restore-in-progress`, `restore-staging-<random hex>/`,
  `--continue`, `--abandon`, `spool/events-at-stop` and their temporary files; the SHA-256 of the
  staged database as a field of that marker; the sync call named for each platform in the spec's
  "What a sync promises"; the names of the verdict's
  axes and values, its headline words and its exits 0, 1, 2 and 3; and, under the spec's "What a miss
  selects", the eligibility rule, the reading of "a burst alone" and the step taken from "The host". The
  kind reading itself and the rule on a further data set after a miss are no longer among the proposals:
  the owner chose both. Nor are the list of kinds, the rule for the whole data set and the two questions
  on what counts as further measurement: they were answered on 2026-11-21 under the owner's delegation
  (the spec's record H).
  The coverage rule of the measurement is unchanged, and a valid run of the production rule can leave a
  repetition without it; whether the rule changes is a question for a reviewed revision of the method.
  The mandatory cells C24, H32 and B24 may be exposed to that as well as the diagnostic, so whether the
  method can produce a complete data set at all is open, and it is the performance engineer's to settle
  before the cells are frozen. An incomplete data set selects no path and is not run again without the
  owner's direction or an approved revision.
  Since 2026-11-21 the proposals of this item that belong to the measurement alone are deferred with it and
  are not due in 1.1: the limits for an idle host and the platform classes, the names of the verdict's axes
  and values with its headlines and exits, the three things under "What a miss selects", and the coverage
  rule. The other proposals of this item are unchanged.
- No task yet owns a native Linux host: the owner's answer D6 allows the evidence, the spec's "Verification
  environment" lists the host as not yet named, and until one exists T4b is incomplete and R5 and R63
  cannot be met. Since 2026-11-21 neither measurement is due in 1.1 (the spec's record I); T27's cold gate
  on native Linux is unchanged.
- The task graph does not yet match this table (red-team condition C2): it has no task for T4b or T4c, its
  events task does not wait for T4b, and its qualification task still names the fallback. The lead repairs
  it before any product task is released; this plan changes no task. Since 2026-11-21 the graph needs no
  task for T4b, and its events task waits for T10, T11 and T13 alone.
- Two proofs are carried from the closure reviews and are not yet made: the command that installs 1.0
  beside 1.1 (T26, spec R136, a recorded check on a Linux host), and the read-only lock against a 1.0 daemon on Linux (T9, spec
  F9 and R31; the macOS half is not required before 2.0, record K).
- T24 and T25 could be one PR if the wiring is small. They are planned as two so that the switch is reviewed
  as behaviour and the removal as a move.

### T21 config and index contract (issue 146)

The compatibility evidence on the bounded reader ([issue 146](https://github.com/yuxhuang/r-orch/issues/146))
left two questions to the spec owner before the reader gets a caller: what the import does with a `config.yml`
that 1.0 ran on its defaults, and what it does with an index array that holds an entry without a string
identity, or one identity twice. The spec now carries the contract for both: R65, R70, R109, R110, R122 and
R123, the tables under "Import rules" ("Order", `config.yml`, "Import problem classes"), the row of the
document count in "Compatibility with 1.0", and the vectors C-V1 to C-V14 and X-V1 to X-V14 with a test name
each. It also corrects three statements of the spec and one of ADR 0017 decision 21 that were wrong in fact
for an empty `config.yml` (the spec's fact F18).

The first four points from 2026-11-22 (T21-C1, T21-C2, T21-X1 and T21-X2) still use the drafted
defaults, which keep their existing stops. The fifth, T21-O1, was decided on 2026-12-26. PR 1373
landed the amendment to R65, R70 and record J with the corresponding implementation.

What follows for T21, and nothing here is built by this text:

1. T21 gives the `config.yml` path and the index reconciliation no caller before the owner has merged that
   PR. The rest of T21 is not held by it.
2. With the wiring, T21 implements the whole-array examination of an index (the reader returns at the first
   problem today, which names the class by the order of the entries), the name `index_duplicate`, the
   statements of what 1.0 did with a file, and the tests of the C-V and X-V vectors. X-V13 is a unit test of
   the `import` module, where a reader can be injected. The statement for `index_duplicate` gives both of
   1.0's cases and claims neither (the spec's F19 and R122): 1.0 used the index as it stood only where
   every entry was a complete entity of the directory's type, and otherwise rebuilt it. The import stops
   on identities alone in both cases, and T21 adds no decoding of an entry as its entity type. X-V5's test
   runs 1.0's own reader beside the import, on disposable copies, to show the two cases.
3. Three things the vectors pin are unverified until then: whether the bounded pass counts a bare `---` as
   one document (C-V6); the bounded reader's refusal of a stream of no document for an agent, a goal and a
   team (C-V11); and what 1.0's reader does with a repeated identity in each directory that has an index,
   which is read from the code and was run once outside the repository (X-V5).
4. The evidence of issue 146 is on `main` since 2026-11-22: its tests, the section "T21 reader compatibility
   evidence" of this plan, and a record of its own, `docs/internal/import-reader-compatibility.md`. This
   contract changes none of the three. T21 brings the record and that section up to date with this
   contract, or folds the record into this plan, in the PR that does the wiring. Two of their statements
   are then out of date. They say that the spec owner must reconcile R109 with the compatibility table
   before the first caller; this section and the spec rows it names are that reconciliation, once the
   owner has merged them. And the record's row on damaged indexes says that decoded duplicates survive
   1.0's reader. That is so for the test type of one field that the test uses. In a real directory an
   array of identities alone does not decode, and 1.0 rebuilds it (the spec's F19).

PR 158 supplied the original contract text and the read-side wiring below gave it a whole-source caller.
The spec describes the reachable offline command under "Offline importer first caller (as built)".

### T21-O1 effective agent limit

The owner's 2026-12-26 ruling is implemented on `main` by
[PR 1373](https://github.com/yuxhuang/r-orch/pull/1373) (`af5c46ae`). Before that change,
`orch import` stored `run_cap = 6` when the source omitted `scheduling.max_concurrent_agents`.
The importer now leaves the row absent and reports `run_cap: 6` with `run_cap_default: true` as
dedicated fields, with no problem class for the omission. An explicit valid setting, including six,
is copied exactly and reports `run_cap_default: false`. When an unfinished destination holds a cap
that the source leaves unset, resume and its dry run refuse before writing. The
[recovery runbook](../RUNBOOK.md#resume-refuses-a-stored-agent-limit-that-the-source-does-not-set)
describes how to start again into a new destination. Rolling back the code restores the old import
behavior for subsequent invocations. Retained destination rows keep their values, and the original
source remains the 1.0 rollback path (R136).

The shared `orch-engine::run_cap` resolver supplies six for an absent row in both imported and new
1.1 projects, honors a stored cap and refuses a damaged value. The inactive stored scheduler reads
the cap in its selection snapshot and rechecks it on the writer. Local lifecycle admission,
including retry starts, checks the cap on the claiming writer. The coordinator's worker bound uses
the same resolver, and the inactive assembly no longer sizes launch permits from the 1.0 setting.
The cap counts local runs only. The scheduler checks the reservation for a held peer claim before
looking up its agent row, and the outbound claim admits peer runs independently of the local cap.
The 1.0 file daemon keeps its existing limit.

The tests on `main` cover the following behavior.

1. `import_reader_full_caller::c_v1_v7_v8_v14_defaults_and_explicit_caps_are_persisted` covers the
   C-V14 missing-key inputs and explicit 2, 6 and 12, including dry-run report parity, the stored
   row and preservation of the source. `import_offline::written_agent_limit_recovery_finishes_after_an_early_and_a_late_stop`
   covers retained-cap refusal and new-destination recovery at early and late stops. The
   [first offline caller evidence](#t21-first-offline-caller-slice) records the separate retained
   hash, ordering and replay checks.
2. `start_holds_six_when_no_limit_is_stored_and_the_stored_limit_otherwise` checks room one below
   each limit and refusal at the limit, with another project's setting present. Resolver tests
   cover malformed values. The stored scheduler tests cover snapshot selection and writer recount,
   and the lifecycle tests cover outbound admission under a full local cap.
   `a_held_peers_run_leaves_the_stored_scheduler_its_local_place` covers the collision case: a
   matching peer reservation takes precedence over a local agent row with the same ID. The test
   inserts that row before its first snapshot.

[Issue 1377](https://github.com/yuxhuang/r-orch/issues/1377) remains open. Before enabling this path,
add a storage-only case with the peer reservation held and no matching agent row. Exercise snapshot selection
and writer recheck, show that the peer leaves the local place free, and retain the collision case.
Use storage or inspection for the nothing-given-out assertion. Hosted CI is the first counted
execution. No dispatch execution. Also clarify the local-only wording in
[the import reader compatibility notes](../internal/import-reader-compatibility.md).

T17 rows 27, 28 and 33 retain their own read proofs and first-use gates. Their handlers must use
the shared resolver for `scheduling.max_concurrent_agents` and `ui.bootstrap.max_concurrent` and
identify the default where supported. Prior partial B evidence does not qualify the rows.

T21-O1 grants no credit for activation, cutover or first use.

### T21 bounded reader slice

The private `orch-infra::import` module compiles the read-only YAML/JSON budget pass,
streaming event decoder and index reconciliation. Its unit tests use the landed synthetic
generator and index-recovery corpus. This is document-level evidence only: whole-source
preflight, path confinement, reports, writes, resume and live-copy verification remain T21 work.
The v1 daemon remains file-backed.


### T21 whole-source check slice

`orch-infra::import::preflight` is the check that comes before every write (R112), built read-only and
without a caller. It opens the source `.orchestry/` once without following a link, lists each directory of
the "Import rules" table through the confined-directory module (a bounded listing, so the entry limit is
met before a document is read), refuses a listed entry that is not the kind the table expects before any
of its bytes is read (R103), applies the id rule (R104) and the fold-key rule for task ids and the names of
`workspaces/` (R117), measures every document on the bytes that are then decoded (R109), streams each event
file (R111), and asks of each recorded in-flight run only whether its process or process group exists
(R119, through a probe that a test can replace). It reports at most 1,000 refusals and 1,000 notes, each
path, rule and message escaped and cut, and it runs on a blocking thread that a flag can stop between reads.
It creates, changes and removes nothing. The hostile-document corpus of "Import bounds" runs against it in
a child process under a time and a resident-memory ceiling (`crates/orch-infra/tests/source_budget.rs`).

Report paths are relative to the source `.orchestry/`; the layer that prints a report adds the prefix that
the spec's "relative to the project" asks for. The check takes no lock: whoever calls it holds the 1.0 owner
lock for as long as it relies on an answer (R119 means something only while no 1.0 daemon can rewrite
`state.json`), and stops it by setting its cancel flag and awaiting the result, because dropping the future
does not stop the blocking thread. The YAML decode runs on a runtime of the check's own, so a caller's
blocking pool of one is enough. A task id of `.` or `..` stops the check (R104); a template stem is stored as it is when it
is UTF-8 and stops the check when it is not (issue 192). The check on `main` does not yet refuse one, nor a template
body that is not UTF-8; the first importer caller of issue 192 adds both refusals (see "T21 first offline caller slice" below), and the spec's R99 names its test.

Where the check goes beyond the spec's wording, it is stricter and says so: a `running` set of `state.json`
that 1.0 would read as empty because one entry does not decode stops the check, because that set is what
R119 asks about.

Not in this slice: the `config.yml` and `_index.json` classes (C-V1 to C-V14, X-V1 to X-V14), which the
read-side wiring slice below adds; every write (rows, blobs, `.orch-project`, the manifest), `orch import` and
its dry-run report, `--resume`, the second reading of each file at the load, and any use of a copy of a live
project. The check has no caller outside its tests.

### T21 reader compatibility evidence (issue 146)

The inactive reader now pins ordinary config, blank event lines and damaged indexes
against the real file readers in `import::tests::compatibility`. It retries interrupted
buffered event reads and propagates terminal I/O failures. The document-count rule,
physical gap semantics and index disposition are unchanged. JSON's effective depth
ceiling remains 64, even when a caller requests more.

The effective legacy config reader supplies defaults for missing, empty, space/newline-only,
comment-only and explicit-null config; the bounded reader refuses the three zero-document
streams, and explicit null passes the budget check but is not a typed entity. Multi-document
config is refused by both readers. The contract that reconciles this with R109 is the one of
"T21 config and index contract" above, and the read-side wiring slice below applies it. See
[the compatibility record](../internal/import-reader-compatibility.md) for the table and the
individually tracked conditions. Full T21 still requires its actual writer, reporting, dry run,
resume and acceptance evidence.

### T21 read-side wiring slice (issue 146)

The whole-source check now classifies `config.yml` and the five `_index.json` files by the contract of
"T21 config and index contract", on the bytes it already measured, and still writes nothing. Nothing outside
its tests calls it, and there is still no `orch import` command.

- `config.yml`: a missing file is the empty mapping; a stream of no document is refused under `documents` and a
  null, scalar or sequence document as `unreadable`, each saying that 1.0 read the file as its defaults; a stream
  that 1.0's scanner rejects, such as one with a tab at the start of a line (C-V5), is refused as `unreadable`
  without that statement and is never counted as a stream of no document (the bounded reader checks the scan
  before it refuses for the count, PR 239); two
  documents are refused under `documents` without that statement; the mapping is merged over a private copy
  of 1.0's defaults that no later default changes. A key the defaults do not hold is noted as `unknown_config`
  by its bounded dotted path, its value never reported, and the compact JSON of those keys above 65,536 bytes
  is refused under `legacy_config_bytes`. The pre-T21-O1 report carried the merged `run_cap` and used a
  `config_default` note for omission. The current report uses the dedicated fields described under
  [T21-O1 effective agent limit](#t21-o1-effective-agent-limit). The report also carries
  `preapproval_requires_confirmation`, true when an
  agent is `auto` or inherits an `auto` project default. That flag, with its note, is a preview: input never
  grants trust (R93, R133), and nothing sets a policy.
  A numeric or boolean mapping key reads as the string 1.0 reads (`200` and `true`), at the top and in a nested
  mapping, and a null key is refused as `unreadable`, as 1.0 refuses it.
- `_index.json`: the array is examined whole, so a bad entry anywhere is `index_entry` before any
  `index_duplicate`, which holds for bare identities and for whole entities alike. A missing, unparsable,
  object or `null` index is a note `index_unreadable` and the files go in id order; the budget, file-kind and
  I/O stops stay terminal and are never `index_unreadable`. `index_unlisted`, `index_missing_file` (an entry with
  no file, never opened as a path; a present file that is refused gets its own refusal and is not also reported
  as missing) and `index_differs` are notes, and the file's content wins. The report's `order` previews at most
  1,000 positions for all stores together and counts the rest in `more`; it is not a load manifest.
  Files with no index entry are ordered by id, which is the file name without its document extension, in all five
  directories, so `a` precedes `a-b`, `a.b` and `a_b` although `a-b.json` sorts before `a.json` as a file name. A
  field of an index entry that the check does not read stays raw JSON: a number outside the range of a JSON value
  (`1e999`) in an ignored field neither refuses the entry nor changes the whole-array precedence, and the comparison
  with the file for `index_differs` is structural (objects by member, arrays in order, such a number by its text).
  A file that the typed reader accepts is accepted whatever such an ignored field holds.
- Tests: `crates/orch-infra/tests/import_preflight_compat.rs`, named in the compatibility record. The same
  test that pins C-V11 runs 1.0's task, agent, goal and team readers on a separately created zero-byte file
  for each, and X-V5 and X-V7 run 1.0's `IndexManager` on a second, disposable source for each of the five
  directories. X-V13 is the unit test `an_index_read_error_stops_and_an_interrupted_read_is_retried`, which
  injects the read fault into the method the whole-source check reads every index through. The tests also
  pin that a JSON message or context document with a repeated field the entity type knows is refused as before, and that a YAML
  entity keeps an ignored YAML-only key. C-V5 is the unit test `a_config_that_does_not_scan_stops_before_its_documents_are_counted`
  (PR 239), which runs six tab-only streams through 1.0's `FileConfigStore::read_merged` beside the bounded reader. Four later
  regression vectors of the caller are named in the same test file (issue 270, `docs/internal/import-reader-compatibility.md`):
  `numeric_and_boolean_yaml_keys_follow_the_effective_legacy_reader`,
  `prefix_id_order_is_independent_of_the_document_extension_in_every_store`,
  `opaque_ignored_json_numbers_preserve_acceptance_order_and_structural_comparison` and
  `opaque_index_members_do_not_change_whole_array_precedence_in_any_store`. All of them run on synthetic sources.

Held, and not claimed by this slice: the writer, the importer and its command, integrated dry run, resume and
zero-write acceptance (issue 146), and the lock held across the check and the cancellation of a blocked read
(issue 192). The reader-level `import::index::reconcile` is unwired, is kept as historical evidence and still
names a repeated identity `index_entry`; it is not the preflight's classifier, and it takes every entity
document of a directory at once, which the check does not gather. No changelog fragment is added: nothing a user can run or notice changes, and
the check has no caller outside its tests (AGENTS.md, "Changelog fragments"). The first offline caller below is the
first to run it outside its tests.

### T21 first offline caller slice

Issue 541 reconciliation. Status: the template-only first slice has been superseded by the landed directory caller. Native config and
five indexed families (#536), teams, Runs, staged Tasks, state, events, attachments and completion now have
production callers. The spec's [offline caller contract](../specs/2026-11-20-sqlite-storage.md#offline-importer-first-caller-as-built)
describes the current behavior. A successful import can exit 0 and publish discovery; unfinished prefixes
and failed/unknown writes remain resumable or require the recovery named by their diagnostic.
This is documentation reconciliation, not full T21 acceptance, cutover or release.

| Surface | As built | Source / focused verification target |
|---|---|---|
| CLI and facade | Container-less, owner-only, no daemon startup; `--yes` confirms implicit trust; `--memory-limit-bytes` selects an invocation-local limit, default 1 GiB | `orch-cli/src/commands/import.rs`, `orch-daemon/src/import.rs`; `import_offline`, `import_full_family` |
| Native settings | Compact JSON dotted leaves; only `run_cap` represents the legacy concurrent-agent setting. Since PR 1373, an omitted limit leaves no row (the pre-T21-O1 baseline stored six). Unknown keys remain inert in `legacy.config`. An absent prompt is a null parent row, and a present object has only present known child rows | `orch-infra/src/import/preflight/compatibility.rs`; `import_reader_full_caller::known_config_values_keep_json_types_and_unknown_policy_keys_stay_inert` |
| Source order and resume | Five indexed families retain dense source ranks; additions must preserve retained hashes, values and ranks. Adding an unlisted identity before a retained unlisted identity refuses rather than reorders it. Baseline and prefix checks impose additional conditions | `orch-infra/src/import/mod.rs` (`ImportInventory`), `preflight/check.rs`, `sqlite/storage/import_batch.rs`; `import_reader_full_caller` |
| Remaining source families | Teams, Runs, staged Tasks, state recovery, events and attachments have bounded checkpoint paths and final validation | `orch-cli/tests/import_full_family/`, `import_native_teams.rs` |
| Completion and replay | Final transaction validates its own writes; writer drain, durability and full destination verification precede pointer publication. A healthy replay repairs only a missing pointer; it does not reimport added source rows or reset policy | `orch-daemon/src/import.rs`, `orch-infra/src/import/completion.rs`; `import_full_family::completion` |

Issue 541 retires the old template-only exit table and unsupported-family list and reconciles the
`ImportInventory` comment with the necessary source-rank rule. The existing comment already states the
append/no-reorder condition; the clarification makes the unlisted-ID boundary explicit. Tests listed here
are code pointers, not evidence that this documentation pass ran them. Hosted Linux check and test on the
actual merge remain required unless CI classifies the complete change docs-only; the shared spec is read
by `import_index_reference`, so do not assume that exemption.

Still owed by acceptance: the complete T21 evidence and issue 146 disposition, the bounded allocation
proof (E26 / issue 680), issue 192's integrated obligations, and the separately authorized live-copy dry run
and resume. The template-only unsupported-family list is no longer an implementation status. The R30
held-lock divergence, export-file input and T24 activation/startup behavior remain open. Issue 104's
remaining acceptance belongs to T23; this text grants no live-copy access, activation or release and changes
none of the outstanding approval holds.

### T21 R119 owner statements (issue 1152)

The [manifest family and rollback](../specs/2026-11-20-sqlite-storage.md#r119-owner-statement-manifest)
are approved for R119. Draft #1156 implements read-only session begin, daemon admission of
each catch-up transaction and persisted verification. On an unfinished resume, including
one with state already complete, each catch-up write must pass cancellation, source
identity and disk-floor checks. The first state write also requires a full state-byte
observation. The importer advances after a successful committed receipt and enforces the
1,000-physical-change bound for each catch-up transaction.

Completion reads back the statements for the current names after its writes. The completed
integrity check uses the same project's retained `state.json` hash, its `state_run` proof
for each statement's run and a positive recording time. A missing historical statement
cannot be inferred. Completed replay remains pointer repair only.

Linux CI qualification is pending. Verify cancellation, source changes and disk-floor
refusals before and between writes, including state-complete resume. Exercise suppressed
inserts, the physical-write bound, association, hash and first timestamp, mixed named and
unnamed recovery, rollback, cold reopen, replay and invalid retained statements. Live-local
confirmation accepts `--yes` or the Linux CLI's fixed phrase after the initial refusal
releases its locks. Verify one fresh pass with identical explicit names, the changed named
PID limit, new unnamed live or remote runs and missing names, R133 disclosure, terminal
redirection, deadline and cancellation, and unfinished resume. Hosted qualification and
integrated T21 acceptance remain open.

### T21 issue 680: E104 signed Task-identity refusal and qualification

Status: owner-signed option 1 (A-broad), OC-A1–OC-A6, 2026-12-08; current-main integration and
qualification pending. Preserve the issue-541/#683 reconciliation above. The candidate contains the
E104 gate; this plan does not assert that it has landed or passed integrated acceptance. The
[spec's E104 contract](../specs/2026-11-20-sqlite-storage.md#escalation-104-fixed-heap-task-identity-refusal-2026-12-08)
is authoritative for the boundary, report, precedence and amended matrix.

The T0 check refuses decoded Run `task_id` lengths **≥ 12,237,332 UTF-8 bytes**; 12,237,331 is
admitted by this check only. It runs after the existing prediction/ledger probes and before the dry-run
return, so dry and write agree. Earlier source/schema/baseline/ledger refusals retain precedence;
preapproval, missing `--resume`, later destination/prefix and row-corruption checks yield to this
source-only refusal. Fresh refusal creates no destination; retained refusal preserves the logical prefix
and reports `unfinished = true`. Broad refusal of native-created and other out-of-policy destinations is
explicit policy, not a fresh-key proof for all updates. Completed replay takes an earlier branch.
Keep the 1 GiB default shared ledger, 128 MiB heap maximum, 192 MiB log allowance, spill off, unchanged
key bytes/schema/dependencies and every inherited boundary. A larger selected limit cannot remove the
fixed-heap refusal; post-write SQLite-heap text must explain the cap rather than promise that retry helps.

| Work | Scope / dependencies | Required verification | Delivery |
|---|---|---|---|
| Integrate bounded candidate | Original eight-path E104 grant plus explicitly admitted SQLite conflict hunks; preserve candidate custody/accounting and landed compiled preparation/session support | Record both-parent provenance, protected-file candidate/main/final blobs and permitted exact-main substitutions | One combined issue-680 draft on #683, with this spec/plan overlay applied before final-tree qualification |
| Qualify amended E26 | Integrated frozen head/tree; deterministic public-safe fixtures, retained predecessor binary | All 30 cases: nine opaque successes, nine original long-Task refusals, three RW retained-prefix refusal witnesses, nine AT admissible Task cases. Require six genuine nonempty resumes (three opaque + three AT); neither RW nor zero-row markers count | Per-case Linux identity, RSS/time/exit/report and source/prefix evidence; earlier reds retained |
| Close security execution conditions | S O1–O4; signed design v2 §§7–12 | TV-1–12, especially TV-7 precedence, TV-8 out-of-policy policy states, TV-11 native counter/epoch continuity; exact boundary, saturation, tiny lengths, diagnostic parity and cap pin | Results and dispositions on the exact integrated head, not static assertions |
| Retain inherited acceptance | Same frozen implementation | Four fixed successes/six refusals, 27 issue-146 outcomes (8/19), issue 271, 12 MiB Run, full family, compatibility, ordinary replay/resume controls and same-tree fast | Code and security review; successful actual-merge Linux check/test under the current merge rules |

Historical E26 remains 10 passed, 1 failed and 7 unexecuted on predecessor `c5b93443` / binary
`3d509ef5`. The 30-case amendment changes expectations; it does not turn that failure into a pass.
RW must use that frozen binary to commit short-ID Runs before the unchanged long-Task source fails,
then prove both amended refusal modes preserve its logical dump. AT uses 48 Runs (two multibyte IDs,
65,537 and 1,000,000 UTF-8 bytes, 24 Runs each) and the opaque SIGKILL rule. Record db/WAL hashes
without promising byte equality after inherited baseline opens. Keep the existing 1 GiB RSS and timing
limits. T23 owns the potential export/re-import impact; live-copy access, T24 activation and full T21
acceptance remain outstanding. A published freeze, not this overlay or a blocked receipt, is the event
for the supervisor to consider releasing held sibling work. No separate documentation PR is planned.

### Retry diagnostic format v2 (issue 546)

[ADR 0020](../decisions/0020-storage-consumer-contracts.md) decision 11 records the lead's rulings of 2026-11-29, and the
spec's "Retry diagnostic format v2 (SQLite, issue 546)" states the contract. This section is the work, the owners and
the acceptance. **Everything in it is approved and steps 1 to 6 are built** by PR #578 on `main`
`aa7cb89c1`; before it, at the pin `55cc79e06` (tree `604e5a781`), the retry text module wrote the chunk list into
`retry_queue.error` and refused a document over 4 MiB. Issue 546 stays open until the implementation is qualified: one independent code review passed with conditions
on 2026-11-29, and hosted CI on the actual merge is required. Nothing here releases the
first-use hold of T12 or any condition of T24. The migration is number 007 (`007_retry_occurrences.sql`).

| Kind | State |
|---|---|
| Approved contract, built | L1 (rows and a 121-byte header), L2 option A (the migration converts and verifies itself), L3 option A (the pull-based verifier), LD1 (migration on `main` before T24 activation), LD2 (fail-closed naming), LD3 (owners) |
| Implemented in PR #578 | The migration, the v2 header and reader, the write path, `check_named_complete`, `named_objects_page`, `verify_retry_object_stream`, and a committed test for every vector below except the process-kill case of G6(b) ("Where each vector is carried") |
| Unimplemented consumers | The blob sweep (T15), `orch db verify` (T22), backup, export and restore (T23), the activation (T24), the due-read stall (T12) |
| Observed proof | At the pin: source reading, a Python model and a scratch-database probe. For the change: the integrated runs, the first red and the unchanged-head pass of the fast gate, the independent review, the historical hosted CI of the first head and the invalid-UTF-8 probe, each labelled as builder, reviewer or pending in the spec's "Evidence for the migration 007 change". The process-kill case of G6(b) is a private driver, not CI. Pending: hosted CI on every later head and on the actual merge |

**Work split** (one pull request if the verifier goes with it, estimated at under 1,800 changed lines; otherwise the
format first and the verifier second). Steps 1 to 6 are code; step 7 is this documentation, written by the
documentation owner and not by the builder.

0. Before any edit of the code, capture the golden v1 documents of G0 and G1 from the existing encoder, and
   confirm C2. Keep them as constants.
1. Migration: the SQL file, the raised `SCHEMA_VERSION`, the frozen v1 reader and header formatter in the migration's
   module, the hook with its verification and its `cfg(test)` fault point, the schema snapshot and the project-table
   tests. Vectors G0 to G8, G2b, C3 and F9.
2. `retry_message/text.rs`: the v2 `Header`, acceptance as the spec's table says, `Unrepresentable` removed, the split
   size as a private parameter (`MAX` in production, settable only under `cfg(test)`), the array readers of the
   streaming parser removed. Vectors W1, C1, C2 and F8.
3. `retry_message/retries.rs` write side: `encode` plus a crate-private `store` that a test can call with a synthetic
   list, delete-then-insert, `delete_retry`. Vectors W2 to W6.
4. `retry_message/retries.rs` reads and naming: whole-value reads, `check_named_complete`, `named_objects_page`. Vectors
   E1, F1 to F7, F10, F11 and N1, and the existing `large.rs` and `damage.rs` tests with their edits moved from JSON to
   rows and their naming assertions kept.
5. `orch-core` pull verifier and `bounded_retry_page` on it. Vectors R1, R2 and E2; the existing `retry_stream.rs`
   suite unchanged.
6. The evidence worker's three `cfg(test)` tests are replaced: the refusal test becomes W3, the inline test stays as W1,
   the public rollback test is dropped because no serializer refusal exists to inject.
7. Documentation: the spec section, ADR 0020 decision 11, the rows below, `docs/TRAITS-FROZEN.md` ("Approved for
   issue 546"), ARCHITECTURE, the RUNBOOK section "Retry diagnostics and the pre-upgrade backup", the README upgrade note
   and one changelog fragment. Written first as a contract, then refreshed against the built code and corrected
   after the independent review (the evidence, and the invalid-UTF-8 rule): the frozen-surface record in
   `docs/TRAITS-FROZEN.md` states the verifier's signature as read from the code, and the changelog fragment `retry-diagnostic-format.fixed.md` replaced the docs-only note.

Review: one independent code review. The hook parses stored documents and touches no request input, path,
authorisation, importer, restore or process spawn, so the owner's rule of 2026-11-27 does not require a security review.

**Obligations, by task.** The proof is owed by the task, and none of it is claimed by this issue.

| Task | Owes | Check |
|---|---|---|
| T12 | The whole-value `read_due_retries` still fails the page that selects a damaged due row. Dispatch uses decision 13's metadata instead | The T12 tests |
| T15 | `blobs.sweep` counts `retry_blob_refs.sha256` as a naming row (R60), beside `task_blob_refs.sha256`, and holds the naming rules: `check_named_complete` and the enumeration in one snapshot; on a failure it deletes nothing and marks nothing in that project | A test at the real sweep boundary with the duplicated one-object manifest of F11 |
| T22 | `orch db verify` runs `check_named_complete` per project and reports every failing retry row, every chunk row with no header and every orphan reference, instead of stopping at the first | `db_commands` |
| T23 | Backup and export refuse, naming the task, on a failing project check. A restore of the pre-migration copy over a newer state is specified and tested under R77, R100 and R78 against the replaced state, and does not migrate the copy again | `db_backup_restore`, `db_export_import` |
| T24, #104, T21 | Activation needs a verified commit of `main` that contains the migration (LD1). T24 owns the rollback statement for this migration. With #104 and T21 it owns the growth of database copies: a failing migration adds one copy per start until the disk floor refuses the start | The T24 acceptance record |
| T26 | The RUNBOOK and the README upgrade notes state the boundaries in operator terms (written; see "Docs to update") | The documents |

**Vectors.** All are synthetic. `MAX` is 67,108,864. The frozen v1 reader has no seam and always uses `MAX`; fixtures
of the G vectors are literal v1 documents captured at step 0. G0 is derived from the source's member order and the
capture must confirm it. In PR #578 each vector has a committed test, except the process-kill case of G6(b), which
a private driver ran ("Where each vector is carried" below). The recorded runs of those tests, the first red of the
fast gate and its pass on the unchanged head are in the spec's "Evidence for the migration 007 change"; they are
development runs, not hosted CI.

Must succeed:

| # | Vector | Expect |
|---|---|---|
| W1 | Inline text of 65,536 NUL bytes | Document of 393,235 bytes, v1, no chunk row, byte-identical to the v1 writer's output at the pin |
| W2 | 65,537 bytes; exactly `MAX`; `MAX` + 2 with a character across the boundary; `a`+`a`+`z` with repeats | Header v2; 1, 1, 2 and 3 rows; ordinals from 0; sizes `[…, remainder]`; every read returns the whole text |
| W3 | `store` of a synthetic list: 49,999 entries of `MAX` with hash F, then one entry of 10 bytes with hash T. F is registered with size `MAX`, T with size 10. No object bytes | `Ok`; 50,000 rows; header `bytes` = 49,999 × 67,108,864 + 10 = 3,355,376,091,146; two registrations; never `Unrepresentable` |
| W4 | Replace a 3-chunk row by a 1-chunk row, then by inline text | 1 row, then 0 rows, for that project only; old registrations remain |
| W5 | Delete an indirect row | `true`; 0 chunk rows; `check_named_complete` passes; the page is empty |
| W6 | A caught failure (a) after the registrations and before the row, (b) at the insert of chunk row *k* > 0. The caller catches it and then commits other work in the outer transaction | Previous row, previous chunk rows and previous registrations exactly as before; the other work is committed |
| R1 | Preflight of W3's row | 50,000 rows validated; declared bytes exact; admission high-water mark independent of the count |
| R2 | Bounded page over W3's row | Passes every metadata check, then fails at the first object with the pin's missing-object error. Never `Resource` from the list's size |
| E1 | Split size 16: an 800,010-byte text through the real `put_retry` and `read_retry`, with the in-memory object store | 50,001 chunk rows (50,000 of 16 bytes and one of 10); the text is returned byte for byte |
| E2 | Split size 16: five small objects on the real disk store, `store` of a 50,001-entry list that cycles them, then `bounded_retry_page` | 50,001 objects opened in order; the sink receives the exact bytes; the whole hash matches; admission high-water mark independent of the count |
| C1 | `{"v":1,"inline":"a","blob":null}` in a database of the previous version, then migrate | Bytes unchanged. Every read returns `a`; `check_named_complete` passes. The pin's test `sqlite_stream_preserves_existing_decoder_acceptance_of_optional_null_members` stays and passes |
| C2 | A v1 inline document with whitespace between tokens, and one with an escaped member name | The same result before and after the change on every read. Expected: accepted (read from the two parsers, to be confirmed at the frozen head) |
| C3 | `{"v":1,"inline":null,"blob":{…valid one-object list…}}` before migration, then migrate | Converted like any valid manifest |
| G0 | Golden: the text is 65,537 bytes of `a`. Whole hash H = `008ffc88d3c96a9f307524eb361e47c5222a887fc45fa0c1fb8d429c5c23b430` (verified here with SHA-256). v1: `{"v":1,"blob":{"sha256":"H","bytes":65537,"chunks":[{"sha256":"H","size":65537}]}}` | After migration: `{"v":2,"refs":{"sha256":"H","bytes":65537}}` byte for byte, and one row (0, H, 65537). With the real object present, every read returns the text |
| G1 | Migrate a database holding: a v1 inline row; G0's row; a list A, B, Z (sizes `MAX`, `MAX`, 10); a list A, B, A, Z (a repeat, and two equal-size chunks of different hash); the same task id in a second project | Inline unchanged; each list becomes a header with rows in list order, per project; the logged counts match. For rows whose objects exist, every read returns the text it returned before |
| G2 | A v1 document of 44,619 entries for 44,618 × `MAX` + 1 bytes: exactly 4,194,304 bytes | Converted, 44,619 rows |
| G4 | A valid v1 list whose registration is missing, and one whose registration belongs to another project | Converted; a read reports `blob registration` as before; the hook wrote no registration |
| G6 | (a) An injected statement failure in the hook after two rows were converted. (b) The process killed inside the hook, with the existing crash harness. (c) Start again without the fault | (a), (b): `user_version` is the previous one; no new row in `schema_migrations`; no `retry_blob_refs` table; every `retry_queue` row and every `blobs` row byte-identical; `integrity_check` ok; the previous binary's migration list opens it. (c): converts as G1 |
| G7 | A row whose task id is the empty string and whose document is a valid v1 list, beside normal rows | The row is walked and converted. It still reads `Corrupt("task id")` |
| N1 | A project with inline rows, a 1-chunk row and a 3-chunk row; page size 2 | `check_named_complete` passes; pages return (task, ordinal) in key order across the page boundary inside one row; another project's rows never appear |
| P1 | Public `put_retry` then `read_retry` through `Storage` for a text over 64 KiB | Unchanged behaviour; `permanent_input.rs` still passes |

Must fail, each with the named error and nothing partial:

| # | Vector | Expect |
|---|---|---|
| F1 | Remove a middle chunk row | `Corrupt("chunk order")` |
| F2 | Remove the last chunk row | `Corrupt("chunk count")` |
| F3 | Add a row at ordinal *n* | Exactly `Corrupt("chunk count")` on `read_retry`, the due read, the page read, the bounded read and `check_named_complete`. `chunk size` here is a failure of the test. No arithmetic underflow |
| F4 | Swap the hash and size of two rows of different size | `Corrupt("chunk size")` |
| F5 | Swap two rows of equal size and different hash | Passes metadata, then `Corrupt("whole length or hash")` |
| F6 | Point a row at an unregistered hash, or at another project's registration | `Corrupt("blob registration")` |
| F7 | Header `bytes` changed so that the count differs; so that only the tail differs; header hash changed | `chunk count`; `chunk size`; `whole length or hash` |
| F8 | v2 header with `bytes` at most 65,536; v2 with `inline`; v2 with `"refs":null`; v1 with `refs`; `{"v":1,"inline":"x","refs":null}`; a v1 `blob` after migration; both members | `Corrupt` before any object is opened. The fifth case is refused at the pin and must stay refused |
| F9 | Insert rows with ordinal -1, size 0, size `MAX` + 1, upper-case hash, short hash, duplicate ordinal | Refused by the table |
| F10 | A damaged row beyond the page or after the due deadline | The read that does not select it succeeds |
| F11 | One project holds one of: a NULL document; text that is not JSON; a v1 list with a wrong count; a 65,537-byte one-object v1 list with its entry twice; a document over 4 MiB; attempt 0; an empty task id; a header with its last chunk row missing; a header with a missing registration. For the first five, migrate first | `check_named_complete` fails with the label a read of that row gives. `named_objects_page` holds no row for the first five. A second project's check passes. A read that does not select the row succeeds. After `delete_retry` or `put_retry` of that task, the check passes |
| G2b | A v1 document of 44,619 entries for 44,618 × `MAX` + 10 bytes: 4,194,305 bytes | Migration succeeds; the row is unchanged; reads give `document size`; F11 applies |
| G3 | Migrate a document that is not JSON, one with a wrong chunk count, one NULL and one over 4 MiB | Migration succeeds; each row is byte-identical; each read is `Corrupt`; the log counts them as left |
| G5 | Open a database of the new version with the previous binary's migration list | `NewerSchema` |
| G8 | A `cfg(test)` fault between convert and verify that (a) swaps two equal-size rows, (b) drops a repeated row, (c) rewrites the header's `bytes` | The migration fails with "retry format v2 conversion differs"; the state is G6's |

**Where each vector is carried.** Paths are under `crates/orch-infra/src/sqlite/` unless a crate is
named; "retry tests" is `retry_message/tests/`, "hook tests" is `migrations/retry_occurrences/tests.rs`. Read from the
source of PR #578. A name here says which test carries the vector, not that it passed on a given head: the runs are
in the spec's "Evidence for the migration 007 change".

| Vectors | Test |
|---|---|
| W1 | retry tests, `occurrences.rs::inline_nul_bytes_match_the_frozen_writer_exactly` |
| W2 | retry tests, `mod.rs::text_one_byte_over_the_threshold_is_one_published_object`; `large.rs::text_of_exactly_64_mib_is_one_object_named_by_the_whole_hash`, `a_split_value_names_no_object_and_a_failure_on_a_later_chunk_names_nothing`, `repeated_chunks_keep_every_position_and_a_reorder_or_a_lost_one_is_refused` |
| W3, R1, R2 | retry tests, `occurrences.rs::fifty_thousand_occurrences_have_constant_metadata_admission_and_native_missing_object` |
| W4, W5 | `occurrences.rs::replacements_and_deletion_remove_only_this_projects_occurrences` |
| W6 | (a) `damage.rs::a_row_failure_after_publication_rolls_back_the_registrations_even_when_caught`; (b) `occurrences.rs::caught_occurrence_insert_failure_restores_old_value_while_outer_work_commits` |
| E1 | `occurrences.rs::real_write_and_whole_read_preserve_fifty_thousand_small_chunks` |
| E2 | `occurrences.rs::real_disk_bounded_read_streams_every_occurrence_with_constant_admission` |
| C1, C2, C3 | hook tests, `frozen_grammar_preserves_inline_and_damage_and_converts_optional_null_inline`; `crates/orch-infra/tests/retry_stream.rs::sqlite_stream_preserves_existing_decoder_acceptance_of_optional_null_members` stays |
| G0, G1 | hook tests, `golden_conversion_keeps_order_multiplicity_projects_inline_and_registrations`; retry tests, `occurrences.rs::frozen_inline_acceptance_and_real_object_manifests_round_trip_after_migration` |
| G2, G2b | hook tests, `exact_document_cap_converts_and_one_byte_over_remains_byte_identical` |
| G3 | hook tests, `wrong_counts_and_duplicate_one_object_manifest_are_preserved_without_refs` |
| G4, G7 | hook tests, `missing_and_cross_project_registration_stay_missing_and_empty_keys_are_walked` |
| G5 | hook tests, `shipped_runner_converts_and_predecessor_list_refuses_newer_schema`; `crates/orch-infra/tests/sqlite_migrations.rs::registry_reaches_seven_and_repeats_without_changes` |
| G6 | (a) and (c) hook tests, `statement_failure_after_two_conversions_rolls_back_and_next_attempt_succeeds`; (b) **no committed test**: a private driver (not committed, so a recorded check and not CI) that kills the process inside the hook, with only its helper `retry_migration_crash_child` committed and `#[ignore]`d |
| G8 | hook tests, `comparison_faults_abort_header_rewrite_swapped_equal_chunks_and_lost_repeat`; `only_document_refusals_are_left_type_failures_abort` for a statement or type failure |
| F1, F2, F4, F5, F6 | retry tests, `occurrences.rs::occurrence_damage_obeys_order_count_size_and_whole_value_precedence`, with `damage.rs` and `large.rs` moved from JSON chunks to rows |
| F3 | `occurrences.rs::extra_occurrence_is_count_damage_on_all_selecting_reads` |
| F7 | `occurrences.rs::changed_header_count_precedes_tail_size_damage_on_every_read` |
| F8 | `occurrences.rs::v2_members_and_legacy_manifests_are_refused_before_object_access`, with `fallible_reader_matches_existing_writer_and_reader_for_escaped_text_and_manifests` in `retry_message/text.rs` |
| F9 | hook tests, `table_enforces_f9_and_index_and_has_no_foreign_keys`; `crates/orch-infra/tests/sqlite_schema.rs` lists `retry_blob_refs` |
| F10 | the existing selection and order tests of `damage.rs` and `order.rs` |
| F11 | `occurrences.rs::f11_null_holds_only_its_project_until_repaired` and eight siblings (`f11_syntax`, `f11_wrong_count`, `f11_duplicate_manifest`, `f11_oversize`, `f11_attempt`, `f11_empty_task`, `f11_last_missing`, `f11_registration`, each ending `_holds_only_its_project_until_repaired`) |
| N1 | `occurrences.rs::naming_pages_cross_rows_and_keep_orphans_as_conservative_pins`, `complete_check_and_name_enumeration_share_the_pinned_snapshot` |
| P1 | `crates/orch-infra/tests/permanent_input.rs` (66 tests) |
| Pull verifier (R2, native errors) | `crates/orch-core/src/store/retries/stream/pull_tests.rs` (14 tests), `occurrences.rs::sqlite_cursor_interrupt_is_latched_as_native_sql_after_pull_verification` |

Mutants a reviewer should see killed: M1 no delete of old rows on replace (W4); M2 no delete on `delete_retry` (W5); M3
count check removed or moved after the size check (F2, F3); M4 ordinal check removed (F1); M5 registration join made
inner (F6); M6 hook converts nothing (G1); M7 reader accepts a v1 `blob` after migration (F8); M8 size check restored in
`serialize` (W3); M9 the hook writes ordinals from the distinct list, swaps two equal-size rows, or takes `bytes` from
the last chunk, each killed by the hook's own check so that G1 fails at the migration and not at a later read, and the
check itself removed (G8); M10 `check_named_complete` skips the document or returns `Ok` for a v1 `blob` (F11); M11 the
hook treats a statement failure as "left" (G6a); M12 the hook's keyset starts at the empty string (G7).

The builders report each of M1 to M12 killed, on their own component heads (adapter 10 variants, migration 7, pull
verifier 8). M8's original form, a size check in `serialize`, has no seam now that the serializer carries no list; the W3
test is its gate at the write seam. The builders' campaign is 26 runtime variants (adapter 10, migration 7, pull verifier 8, the `Corrupt` mapping 1), each
killed by a test; the reviewer ran six more of its own against `retries.rs` (four killed, one equivalent, one for the
private label order that no test pins). None of these runs was repeated for this documentation.

**Not carried by a committed test (the review's I2, ruled 2026-11-29).** A retry `error` value of at most 4 MiB that
is not valid UTF-8 aborts migration 007 (version stays 6, all writes roll back). No vector covers it:
`only_document_refusals_are_left_type_failures_abort` pins the same rule only for an integer value. The spec's
"Invalid UTF-8 in a stored diagnostic" gives the rule and the probe that observed it; the RUNBOOK carries the operator
consequence and #104 the repeated-copy growth. A committed test is the lead's decision, not part of this correction.

Not provable in this issue, and owed by its consumers: the sweep deletes nothing in a project whose check fails (T15);
a backup or an export refuses it (T23); verify lists every failing row and every chunk row without a header (T22).

**Evidence at the pin.** The arithmetic of W3, G2 and G2b, the golden hash of G0 and the 4,194,304 and 4,194,305 byte
document sizes were recomputed for this documentation. A Python model on the system SQLite 3.46.0 reproduces the
arithmetic, F1, F2, F3 as `chunk count`, F6, the naming counterexample and two conversion mutants that abort to the
previous version; it runs no product code. A scratch-database probe measured about 184 bytes per chunk row, and its
logged result for F3 is a chunk-size error, so it is no evidence for F3. The product bundles SQLite 3.54.1, not 3.46.0.

**Not in scope.** The admission of 1,000 inline rows (#554), the read-side fixtures (#511, #512), the sweep, verify,
backup and export themselves, the restore procedure, copy retention on a failed start (#104), the due-read stall (T12),
and any change to the references, the thresholds or the blob store.

### T8c complete retry enumeration follow-up

The landed retry port is extended, without replacing its point/due/write contracts,
by `RetryCursor`, `RetryPage`, `read_retries` and transaction-local `list_retries`.
Both references enumerate all rows, including future rows, ordered by UTC-ms
`due_at` and UTF-8 task bytes in pages of 1..=1,000 on one snapshot. Recovery and
export must follow `next` until absent without deleting rows or capping totals.
For T10 the existing SQL names require `WHERE project_id = ?` and the exclusive
`(due_at, task_id)` key, `ORDER BY due_at, task_id COLLATE BINARY`, fetching limit+1.
No index migration is required by this reference change. The shared retry suite
covers 2,500 rows and a 2,501-row restore containing a whole 65,536-byte UTF-8 error.
The reference's larger-error refusal does not satisfy or weaken whole-text R97:
[ADR 0020](../decisions/0020-storage-consumer-contracts.md) decides that a retry keeps its whole `error`
text; the references of `main` at `07b5f967` refused it, and the change that carries this plan changes them to meet it
(see "T8 consumer contracts (issue 109)").
T10 owns the SQLite representation of the blob mapping. T12 retains first-wins enqueue, T21
legacy invalid-deadline handling, and T14 dispatch/rotation order. The historical
builder's due-only limitation is superseded by the reviewed module contract.

T8 reference acceptance is separate from runtime acceptance, and each runtime check has one owner:

- T12 owns lease-bound finish and restart lease fencing (R36, R132; the runtime proof is issue 110).
- T13 owns generations and recovery (R41) and the Linux sleep and wake fencing check (R42, issue 110: a real
  suspend and resume of an isolated Linux host that the owner has authorized; pending).
- T23 owns durable restore, including a new lineage, and the synthetic proof of the AP14 workspace
  adoption decision.
- T27 owns the second-host peer check on Linux (R89).

macOS compatibility is deferred to After 2.0 and is not a release gate.

### T10 attention mapping (#183)

Implement the spec's migration-2 facts JSON and numeric TEXT-ID queries as an
internal SQLite module; T10 composes it once into Storage. Verify reopen of both
kinds and disk subjects, scope isolation, bounded pages and strict expiry across
9/10/11. References retain the same scenarios. I2/N1/N2 reference coverage and
N3/N4 consumer follow-ups remain separately accountable under issue 183.
Reference no-op writes are tracked in [#204](https://github.com/yuxhuang/r-orch/issues/204);
T19 observation wording in [#205](https://github.com/yuxhuang/r-orch/issues/205);
T15/T19 clock handling in [#206](https://github.com/yuxhuang/r-orch/issues/206).
[ADR 0019](../decisions/0019-sqlite-storage-attention.md) records the mapping.

### R36 finish port (T12; ADR 0020 decision 12)

The contract is the spec's "The finish operation on the port" and ADR 0020 decision 12 (the lead's decision of
2026-11-29, with its rulings of gaps G-1 and G-2, of the review's issues I3 to I5 and nit N5, its decision on the
write entry and its ruling on the fence of an unknown commit). This section is the order of work and who owns it. This text is a plan: no change of this section is evidence that anything is built, and no row records a
result.

**Order.**

1. *Prerequisite (P-1).* The claimed-run allocation of ADR 0020 decision 10 (PR #573) is in the producer's base.
2. *Rulings (done, 2026-11-29).* The lead ruled gap G-1 (the five token columns: the finish owns them, and Entity
   format v1 is amended in "Run observed token counts") and gap G-2 (a result summary is inline, at most 65,536 bytes,
   and longer is refused before any write), option A each, with no migration and no change of `orch-domain`. The
   spec carries both rulings, and the exception that G-2 makes to R97 and R129 for result summaries. The lead also
   ruled the review's issues I3 (usage goes with a deleted run, the result stays, and a later finish under a reused id
   keeps the first result), I4 (the source of replay observations, detailed for checked and legacy records under R129), I5
   (the five token deltas come from the finish's usage, once, by the whole finish) and N5 (the id bound of a result,
   checked at row 7 only when a result is to be stored), each with the boundary that the spec's "Rulings on the review's
   issues I3, I4 and I5 and nit N5, and on the fence design" states. A further ruling of the same day settles the fence
   of an unknown commit and the closure of a permanently refused run (steps 3a, 3b and 4). A second correction of the same
   day, after two reviews of that text, settles four things for step 4: a valid `EarlierLineage` file takes precedence over
   every removal at a start; every `Err(Backend)` is one case, resubmitted by a bounded and paced rule whose budget the
   consumer owns; the closure writes a task and an agent only under a stored ownership test; and a finish that waits
   within its budget holds claims, as does a submission admitted within it until it answers. R129 also retains
   the independent unspooled and protected refusal holds.
3. *Producer, one storage-port builder.* `orch_core::store::finish` (the two traits, the types, `InvalidFinish`), the
   memory fake, the file reference and the SQLite adapter, with the shared `finish_suite` registered three times and
   the adapter-only tests of the spec. The two rulings of step 2 are built with the rest: the native
   persistence of the five token counts, the bound of 65,536 bytes on a summary, the bound on the ids of a result
   (row 7 only, V12) and the deletion rule of a run's usage and result (case V14: the usage goes with the run, the
   result stays and is read by project and run id). The id bound is a separate, small change of the producer's source,
   to the finish's checks of row 7, owed by the builder named for N5.
3a. *Write entry (the lead's decision B and its fence ruling of 2026-11-29).* The spec's "The daemon-owned write entry"
   is specified before any source. A separate builder implements it on the verified producer freeze:
   `Storage::write_daemon_owned` with its `CommitEvidence` parameter in `crates/orch-core/src/store.rs`, the memory fake
   (`store/fake.rs`), the file reference (`crates/orch-infra/src/storage/v2.rs`), SQLite
   (`crates/orch-infra/src/sqlite/storage/`: the operation task, the commit-attempt guard, the settlement loop and the
   latch), the forwarding test doubles of `crates/orch-engine/tests/storage_contract/` and of the engine's own tests, and
   the shared `daemon_write_suite` (D1 to D6) with its SQLite tests (S1 to S16). The builder verifies U-6 and U-7 (S16 and
   S12) before the entry is trusted. No engine consumer and no first use come with it. Step 4 needs it.
3b. *Writer registration (a landed component).* `crates/orch-infra/src/sqlite/writer.rs` and `writer/` register every
   unknown outcome, a result without a retry code included, on the writer's own thread before the reply, with no retry
   code, no backoff step, no `SQLITE_IOERR` count and no rebuild right. It has its own owner, scope and review, because it
   changes a component that landed. Its red is S3a, written at the writer's retained seam (`Storage::retained_write`, which
   exists today), committed first and seen failing on the writer as it stands before the change, with the failing run kept
   as the evidence; the entry is not needed for it. S3b through the entry, and S13, need the change, so it lands with or
   before the entry.
4. *Consumer, the T12 engine owner.* The finish and replay transactions on a verified producer commit, with R36's
   three engine tests, the collector, the spool (R129) and recovery; the evidence of the finish; the states, the closure
   and the table of removals in [A spooled finish and its errors](../specs/2026-11-20-sqlite-storage.md#a-spooled-finish-and-its-errors).
   Keep the finish's retry budget and claim hold through settlement of a submission admitted within it (C1 to C14).
   T13 adds the protected refusal and pre-sync evidence (C15 and C16), with its separate startup and claim gates.
   R41 startup judgement and eligible root closure share a function (U-5) with the ownership test intact.
   Apply the [proven assignment transfer exception](#proven-assignment-transfer-exception) within that judgement.
5. *Shared documents.* `docs/TRAITS-FROZEN.md` and the spec's "Storage port v2" table gain the signatures in the
   producer's change, written by the one writer of the wave; `docs/ARCHITECTURE.md` gains the trait in its port list.

**Scopes.** Producer: `crates/orch-core/src/store.rs`, `crates/orch-core/src/store/finish*`,
`crates/orch-core/src/store/fake*`, `crates/orch-infra/src/storage/v2*`, `crates/orch-infra/src/sqlite/storage/`,
a new `crates/orch-infra/src/sqlite/finish*`, `crates/orch-infra/src/sqlite/leases/mod.rs` (the visibility of the
lineage read only), `crates/orch-engine/tests/storage_conformance.rs` and
`crates/orch-engine/tests/storage_contract/`, and V14's test, `crates/orch-infra/tests/sqlite_storage_bridge.rs`. Run
deletion on the memory fake and the file reference removes the usage entry and leaves the result; the SQLite `runs` row
takes its usage columns with it and the `results` row stays, so the Run `delete` of SQLite needs no change. The result
readers of the file reference and of SQLite stop asking whether the run exists. No migration, no schema file and no
change of `orch-domain`. Under the
ruled G-1 the producer also changes the Run read check and write list of
`crates/orch-infra/src/sqlite/agent_team_run/mod.rs` for the five columns, and the
permanent tests that pin them: for exactly those five columns, the regression
`native_every_scalar_projection_and_invalid_utf8_are_checked_on_read` and the R142 physical regressions that still assert
the former derivation. The Run codec and those regressions are a task of their own, and the producer integrates its
verified artifact before the parity freeze.

**Verify.** Each selection must run a nonzero number of tests, with 0 failed and 0 ignored:

- `cargo test -p orch-engine --test storage_conformance -- finish_v2` (13 cases on each of `memory_finish_v2`,
  `file_finish_v2` and `sqlite_finish_v2`: 39; V12 includes the ids of 65,536 and 65,537 bytes of row 7, and its stale-epoch
  and release-only cases);
- `cargo test -p orch-infra --test sqlite_storage_bridge -- finish_run_deletion_reads_have_adapter_parity` (V14: one test
  that drives the three adapters side by side, so it counts once, and a fourth adapter would not inherit it as it would a
  registered case; it includes the second sequence that finishes a re-created id and reads the first result);
- `cargo test -p orch-engine --test storage_conformance -- daemon_write_v2` (6 cases, D1 to D6, on each of the three
  registrations of the write entry: 18) and `cargo test -p orch-infra --lib -- sqlite_daemon_write_` (the SQLite tests, S1
  to S16; the builder records the count when they exist), which belong to the entry's builder and not to the finish
  producer. S3a is run first, at the retained seam and before the writer's registration change, and must fail there;
- `cargo test -p orch-infra --lib -- native_run_token_observation_columns_are_not_projections`, and the permanent
  regression of Entity format v1 that now omits the five columns;
- `cargo test -p orch-infra --lib -- sqlite_finish_` (the four SQLite tests) and
  `cargo test -p orch-infra --lib -- file_finish_` (the two file tests);
- `cargo test -p orch-core --features test-support -- finish_refuses_a_lease_of_another_lineage` (the memory fake's
  private test of row 6);
- `cargo test -p orch-engine --test storage_conformance` whole, to show that no existing registration changed.

The producer also shows, by a change of the code that each named test then fails on, that these five guards are
tested and not only present: the lineage comparison (row 4), the comparison of the epoch with the lease's (row 7) and
with the claim's (row 8),
the requirement of an unfinished run before a total is added (the release-only case), and the rule that a finished
run's outcome is kept.

**What each task owes.**

| Task | Obligation |
|---|---|
| Writer registration | Every unknown outcome registers an episode on the writer's thread before the reply, with no retry code, backoff step, `SQLITE_IOERR` count or rebuild right, on every path that takes a retained or daemon-owned write, an ordinary `write` unchanged; S3a at the retained seam red first and then green, S3b through the entry, S13 for the event producer (step 3b) |
| Write entry | `write_daemon_owned` with its `CommitEvidence`; the settlement of an unknown commit as the same caller with every lane held; the commit-attempt guard; fresh read-only snapshots, bounded reads, R128's waits and the fail-closed latch; every ask interruptible at a failure and a shutdown; no callback rebuild; a failed writer admits nothing; D1 to D6 and S1 to S16 (S12 in both admission orders), with U-6 and U-7 verified and not assumed; an adapter's failed or closed writer answers `Backend` at the port and the entry adds no variant |
| T12 (engine) | One daemon-owned `Lane::Entities` write per finish and one per closure, through `Storage::write_daemon_owned` with its evidence and never `write`; policy computed from reads of the same unit of work; the consumer's rule of ADR 0020 decision 12; one lease per run, never a second claim for an existing run; the remaining events or their gap written before the finish; `remove_workspace` only for a task whose id is an intent name; R36's three tests, R129 and R41's order; a summary bounded at a character boundary to 65,536 bytes before the spool record is built, no `FinishResult::Blob`, long failure text in `Run.error` and `Retry.error` (G-2); checked replay from captured finish observations, with legacy classification kept separate (R129); the five token deltas taken from the finish's usage and applied once by the whole finish (I5); the evidence of the finish, authored against the producer's source, with the no-effect rule that covers cascades (C1); the states and table of removals of "A spooled finish and its errors", the two origins of `EarlierLineage` (kept and parked unless the restore's footprint is proven, and kept before any removal at a start), every `Err(Backend)` handled by one rule with no error text read, the finish's retry budget owned by the consumer (50 ms doubling to 2 s counted over the finish, 60 s from the first retry answer, never restarted by a submission, parked when spent), `CounterExhausted` parked and reported for the project, and the gate on claims while a finish waits within its budget, and through the answer of a submission admitted within it, (C1 to C14), alongside the independent unspooled and protected refusal gates (C15 and C16); eligible root closure under R41, including the [proven assignment transfer exception](#proven-assignment-transfer-exception), without automatic retry, one function with T13 (U-5), writing a task and an agent only when the stored task is in progress and the original agent's current task names it; the processes reaped before the unit is built (a precondition, not a transaction test) |
| T13 | Cancel, pause and permanent failure keep "run finished and lease released together", which the finish relies on; recovery closes a run of an earlier lineage by its own path, not through a caller's finish; R41 shares its judgement of one eligible run with the live root closure (U-5). Protected and incompletely classified records retain custody before that judgement under E386. T13 owns any later rejudgement of other kept files after R41. Recovery also owes, with R41, what ends the three states that the closure leaves (the spec's "How run and lease converge"): a lease that names a finished run with its task and agent still claimed; a task in progress and an agent that no run and no lease names, after an absent run; and a task still in progress that no run and no lease names, after a run that was not owned (its agent missing, cleared or reassigned), which a start inherits because R41's judgement and the closure are one function (U-5). T13 owns proving that recovery, and establishing whether a remote run reaches the function (the spec's open point 9); no ownership of a remote run is assumed. 1.0 also ended the third state on a tick (`reconcile_orphaned_tasks`, `orchestrator/tick.rs`: `failed`, no ownership test, a `remote-ctl:` task to the mirror quarantine path), apart from its start-time sweep: T13 with T14 settles and proves whether the 1.1 tick keeps such a rule, which status it writes and under which ownership test, distinguishing a start from a tick and granting no new sweep authority to the closure, R41 or the tick. T13 also pins, with the builder of R35 and `process.start` (T12), when `Agent.current_task` is written relative to R35's commit, and proves the start case of C13 (i), a `preparing` run whose agent does not yet name the task, in its two parts: the crash at the boundary (the agent named inside R35's transaction leaves an owned run and a cancelled task; written later, a stop in the window strands the task) and the seeded snapshots (an agent with no current task or naming another task keeps its task, retry row and agent under either order). A local 1.0 run had no running entry in this window (the pid-zero entry is the remote branch's), so 1.0 is no source for the order or the outcome; no atomicity is assumed from it. The T15 contract covers only the guarded expiry effects specified above. The separate T13 startup and T13/T14 tick dispositions remain pending |
| T15 | The [lease expiry qualification](#lease-expiry-qualification) covers the signed O-5 effects, including a positively ordinary row 9 residue. Preserve both no-lease residues. Implementation and runtime qualification remain separately held. |
| T20 | The usage that the collector hands to the finish (R86, R87), and its tests through `read_run_usage`; a run that the closure ends gets no usage from the finish, so any usage and model that the collector learned independently are recorded by a path of their own, or the missing coverage is disclosed to the owner. The CLI version remains NULL under E401 B |
| T21 | The totals of `state.json` under the same nine names; the import of a 1.0 directory writes no result row and no usage for an imported run, so the five observed token columns of an imported run are NULL and its `tokens_total` is the projection of its detail; T23 preserves result rows, including orphans, through packed backup (R80, R115) |
| T22 | `orch db verify`: a result row is not required to name a run and none is reported as damage (a deleted run's result stays, I3), the totals are not negative, a finished claimed run holds no lease (the finding that a closure at row 9 leaves behind, reported and not repaired by `orch db verify`; whether it also reports a task in progress that no run and no lease names, the state left after an absent run and after a run that was not owned, is T22's to specify, and it is silent on it today); the five observed token counts are checked for range only and never against `Run.tokens` or a sum, and a total is not compared with the run rows |
| T23 | A backup and an export carry `results` (rows that name no run included), the totals and the five observed token columns as they are, each independently; a restore ends every lease in the transaction that sets the new lineage, which is what makes a finish of the earlier lineage find no live lease |
| 1.5 | Before any principal but the owner may finish a run, the lineage of a claim is made durable (gap G-3) |

**Open.** G-1, G-2, the review's I3, I4, I5 and N5, and the fence design are ruled; their boundaries are in the spec. The
spec's "What stays open after the 2026-11-29 rulings" lists what no test has yet verified or what belongs to another owner:
the evidence against the producer (U-1), one judgement of a run for R41 and the closure (U-5), the two writer properties
that the builder verifies (U-6, U-7), the expiry of an unrenewed lease (T15, O-5), the rows that the closure leaves in three states and who ends them (T15 for the lease, T13 with
R41 for the task and the agent, a start included, T13 with T14 for 1.0's per-tick rule and for the order in which the agent names a task relative to R35 (a restart that finds a `preparing` run), T13 for proving that recovery and whether a remote run reaches the function, T22 for what verify reports), the usage of a closed run (T20, O-3) and
G-3 and G-4. G-3 stays recorded for 1.5. The names of the nine totals (G-4), with the other names of this goal, and the names
`write_daemon_owned` and `CommitEvidence`. Whether `runs.worker_id` is written for a claimed run: the spec's difference 6
says it holds the built-in local worker, and the allocation as built leaves it NULL; the finish does not read it.

#### Proven assignment transfer exception

Record [R41's D1 exception](../specs/2026-11-20-sqlite-storage.md#proven-assignment-transfer-exception) and
[ADR 0020, decision 12](../decisions/0020-storage-consumer-contracts.md) before repairing PR #1595. Implement the
exception in the shared closure judgement. In the writer unit, check the active attempt, exact fence, original
ownership pair and absence of a newer claim. Resolve the current assignee to a different canonical identity.
Then close the old run once, release only its lease, idle and clear only its original agent, and free the task as
`todo` with its reassignment, edits and attempt history. For uncertain effects or ownership, keep custody and record
a diagnostic before redispatch. Keep R37 task cancellation and the ordinary V25 finish.

The repair keeps the negative durable-footprint check in
`rq12_completed_close_footprints_follow_the_run_ownership_predicates` with a genuinely absent original pair.
Add a separate Linux transfer case with a resolvable new assignee, the original pair intact, and an exact fence.
Compare durable snapshots after closure and repetition for the release, preserved task data, untouched new agent
and unrelated rows, and absence of synthetic results, new attempts, retry scheduling or a second merge. Cover
alias, absent and unresolved assignees, unleased, stale, superseded and terminal cases, and the custody diagnostic
as specified in the D1 acceptance cases. Carry the two prior outcomes and the rationale into the repair PR
description. Verification is pending the repair.

### Proposed F-2 constructing-decoder and C1 documentation slice

Status: **proposed; contract approved for implementation, qualification pending**. Follow the spec's
[constructing-decoder amendment](../specs/2026-11-20-sqlite-storage.md#proposed-constructing-decoder-amendment-f-2). It supersedes event-only assurances in the
T21 bounded-reader description for decoder construction; the preliminary check remains necessary.

The validation-order amendment approved on 2026-12-05 requires directive/name policy admission at each
carrying event, before orch uses it or requests a later event, across every reader and preliminary or
correction pass named in the spec. Only the pinned dependency's scanner/parser work through that event
may precede refusal, charged against the enforced memory limit; orch must not copy prefixes per tagged
event before refusal. Verify refused-prefix cases for `%TAG`, `%YAML` where already refused, and every
invalid name form on every reader, with unchanged recorded outcomes/diagnostics and measured peak within
the selected limit. Stop and return any changed recorded outcome to the supervisor. Independent delta
review must confirm implementation/wording agreement.

| Step | Scope | Dependency | Verification / completion condition |
|---|---|---|---|
| Contract and C1 handoff | Spec, this plan, [ADR 0027](../decisions/0027-yaml-construction-budgets.md), manual YAML reader guide, organization template guide | Approved option A contract | Verify the reviewed spec and plan, then the manual and template guidance at cutover |
| Constructing decoder | Shared/strict YAML and importer YAML reader | Contract | Checked charges before construction/copy/traversal, bounded pre-visitor allocation and refusal prefixes, lexical restrictions, per-document identity reset and strict table drop |
| Compatibility and boundaries | Disjoint integration tests and actual writer-generated fixtures | Contract; integrate with decoder | All three entry paths; inclusive thresholds and one over using small limits; ordinary writer semantic equality; stricter importer rules; BOM/LF/CRLF/CR; tags/names/document reset; refusal rules and overflow |
| Integrated freeze and reviews | Exact source, test and documentation commit/tree | Decoder, tests, contract | Focused Linux compatibility/boundary runs and development fast check; independent code and importer-security dispositions; documentation thresholds equal enforcement |
| Commissioning evidence | Linkage, caller reservations and complete resource ledger | Reviewed successor | Return exact identities and affirmative applicable evidence for supervisor commissioning decision; do not infer admission from docs or source task completion |
| Separate execution evidence | Candidate/paired harness custody and final amended plan | Their existing independent gates | Separate signed execution admission binding digests, synthetic inputs, limits, observations and stops before execution |

All numerical YAML thresholds and units are centralized in the amendment table; importer JSON state-size
acceptance stays 16,777,216 bytes / depth 64 / 1,000,000 nodes. The selected-limit enforce-and-test ruling
remains; the withdrawn universal state ceiling remains withdrawn. No fixture or static source review is
promoted to a completed numeric resource/RSS envelope or linked successor test.

At cutover, verify the installed commands, rollback instructions and final reader behavior before publishing the manual and organization-template guidance as shipped.

## T17 AP1 optional filters

Integrate the AP1 documentation patch before code in one inactive slice.
Update all retained constructors to supply `None` and preserve absent filter
serialization and cursor binding byte for byte. Implement the three
predicates on SQLite, the file reference and the in-memory fake. Reuse the
qualified shared time-prefix helper for timed wire cursors. Keep the existing
native projection semantics and dependencies, schema, storage formats and
protocol 2. The consumer slice adds
`docs/changelog/unreleased/t17-optional-filters.changed.md`.

Require these named Linux checks before accepting this slice. Run the
membership and binding checks against all three stores.

| Test | Required observations |
|---|---|
| `optional_filters_omitted_preserve_encoding_and_results` | Omitted fields preserve exact filter bytes, existing page results and untimed cursor compatibility. |
| `finished_since_uses_native_projection_before_paging` | Before, at and after cutoff, absent finish, canonical, offset and unprojectable imported times. Combine task and agent with the run predicate. Use small pages and compare totals and order. |
| `message_participant_matches_once_before_paging` | Sender, recipient, self, broadcast and unrelated rows. Refuse simultaneous recipient and participant before reads. Verify page positions and count. |
| `context_live_at_uses_inbox_lexical_expiry_before_paging` | Missing expiry, before, equal and after, and odd imported expiry strings that distinguish lexical from parsed comparison. Resume with a moved clock and verify the original instant on every page. |
| `optional_filter_cursor_rejects_changed_query` | Resume the original query, then change presence or any new field. Change original run interval or instant independently, including when the derived cutoff is equal. Cover supported cursor forms and preserve existing family, order and scope refusals. |
| `timed_next_cursor_over_wire_limit_is_refused` | Exercise both 512-byte limits. With real inline ID ordering, cover a 221-byte identity that fits and a 222-byte identity that causes an oversize refusal. Verify the refusal terminates a full walk without restarting or emitting partial rows. |
