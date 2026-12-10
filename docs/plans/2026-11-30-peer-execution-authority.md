# T12 peer execution authority implementation plan

status: proposed
owner: peer producer; exclusive contract writer for these three documents
date: 2026-11-30
spec: [peer authority spec](../specs/2026-11-30-peer-execution-authority.md)

## Goal

Deliver additive original-execution evidence from a live worker and preserve both directions of legacy
peer operation. The dedicated docs land with or before the first source slice. This plan grants no new
consumer admission on the baseline or successor.

## Context and design

Use protocol-1 optional fields in [ADR 0031](../decisions/0031-peer-execution-authority.md), an independent
worker-owned supervision observation and a trusted one-use provider for native lease transitions. Keep
`RemoteBridge::submit` and `rehydrate` legacy registration behavior; a registered stream never grants
custody. Add a separate authority interface beside the bridge so a missing provider fails closed while
old callers work. Do not change `RemoteRunEvent` merely to make old stream consumers carry authority.

Architecture: the worker binds its own session at submit, observes actual current ownership, and answers
a fresh Attach challenge. The link validates original routing/binding and freshness. Runtime's native
backend validates and consumes the resulting capability in its existing fenced transition. No network
wait occurs inside a SQLite write. Rust, existing serde/NDJSON and current ownership boundaries suffice;
any dependency or format change needs its separate existing approval process.

## Global constraints

- No public protocol-number bump, new variant, mandatory field, schema migration, dependency change or production switch is authorized.
- Existing operations and optional-field omission remain unchanged in both legacy directions.
- Linux only, synthetic private projects, refusing AI shims and isolated home/runtime directories.
- One exclusive writer owns central SQLite docs; this task touches only the dedicated spec/plan/ADR.
- No physical/second-host action, restore/AP14, activation, relay, publication or release is authorized here.

## Tasks and boundaries

These are implementation slices in the existing producer/runtime pipeline, not new autonomous assignments.
A row requiring additional paths needs a named substantive producer. Native acceptance requires the
composed runtime and its own verification.

| Id | Deliverable | Covers | Files / owner | Dependency | Verification / landing |
|---|---|---|---|---|---|
| P1 | Optional-field skeleton and unchanged old frame behavior | R1, R9, R10 | Peer producer: `crates/orch-peer/src/protocol.rs`, `codec.rs`, `tests/execution_authority.rs` | Writer contract | Focused new tests plus existing protocol/codec tests; source slice 1 |
| P2 | Immutable submit binding, actual live observation and link verification | R2–R7 | Peer producer: `crates/orch-core/src/remote.rs`, `crates/orch-peer/src/worker.rs`, `link.rs`, `lib.rs`, `tests/execution_authority.rs` | P1; required worker ownership hook below | Focused authority tests and complete peer suite; source slice 1 |
| P3 | Actual old/new binary compatibility receipt and signed source freeze | R8, R11, R12 | Peer producer: synthetic fixtures/tests within `crates/orch-peer/tests/**`; private receipts elsewhere | P1, P2 | All matrix rows, exact binaries and source digests; same source slice, reviewed actual head |
| P4 | Native typed verification and runtime startup/renewal/settlement wiring | R2, R4–R7, R11–R15 | Runtime plus named upstream owners for out-of-scope lease/engine/worker process code | Reviewed P3 source and granted upstream artifacts | Runtime executable controls; no downstream release inferred |
| P5 | As-built evidence and central-doc alignment | R1–R15 | Exclusive dedicated writer; central writer separately | Actual reviewed successor and recorded checks | Fill spec verification only from actual evidence; normal PR/CI/merge policy |

### P1: wire compatibility before authority

- [ ] Add failing `optional_authority_fields_round_trip_with_v1_shapes` covering every ADR field, old-to-new omission, new-to-old ignore, and unchanged old operation bytes when fields are unused. Derive legacy shapes from actual `v1.0.0`, record its commit, and repeat on b82.
- [ ] Add `missing_or_unknown_capability_keeps_legacy_and_refuses_authority` for missing/unknown integers, one-sided support and negotiated disconnect. Assert a visible unavailable reason, with no native fallback into legacy authority.
- [ ] Implement only the optional fields, both-sided negotiation and default refusal; do not add frame variants or infer support from `version`.
- [ ] Add `authority_limits_and_chunking_fail_closed_without_legacy_drift`: token/session/key boundaries, invalid/control bytes, 5-second expiry including suspend-aware elapsed advancement, clock regression/failure, 1,024 outstanding challenges and one over, superseded challenges, skipped/oversize and independently chunked replies. Assert no truncated identity matches and no legacy size regression.
- [ ] Run `cargo test -p orch-peer --test execution_authority` and `cargo test -p orch-peer protocol::tests`; retain actual inventory and failure/pass output. New names in this plan are proposed tests, not existing commands proven to pass.

### P2: original session, not a mirror token

- [ ] Add `submit_binds_original_worker_session_before_native_release`: worker issues one session for the controller/key, controller binds original alias/key/session durably, duplicate submit reports the same original binding without another child, cross-controller reuse refuses, and approval-held work has no running observation.
- [ ] Add `running_mirror_without_owned_collector_supplies_no_evidence`: saved running/claimed state, a reloaded session, a PID and an existing event ring each fail independently without live supervision/stream custody. Kill/drop the actual supervisor in a synthetic control; a surviving child alone cannot pass.
- [ ] Bind the submit session to actual owned execution through the pre-execution/collector ownership path. Identify the concrete owner and source hook before declaring this step implemented. Current worker tap/task lookup is not a supervision capability. If an engine/process change is necessary outside this task's paths, hand off that exact hook and wait for substantive source; do not emulate it in a fixture or use stored labels as authority.
- [ ] Add `fresh_observation_of_original_execution_allows_one_transition` using actual owned synthetic execution. Match controller, worker, alias/key/session and mirror; show continuity across socket loss and controller restart while the original worker collector survives. The second consumption must refuse.
- [ ] Add `invalid_observations_leave_lease_and_effect_counts_unchanged`: absent/sessionless, stale, replaced worker/reservation, mismatched alias/key/session/mirror, replayed challenge, unsolicited reply, prior socket/takeover and cross-controller response. Snapshot lease/binding and count submissions, child launches, releases and settlements before/after each refusal.
- [ ] Add `authority_reconnect_observes_without_resubmit_or_orphan_cancel`: restart with all original keys in initial Sync; observe one key using Attach while another runs. Assert no new Submit for an attempted execution and neither mirror is cancelled to obtain evidence. Keep existing rehydrate-stream test unchanged as legacy coverage.
- [ ] Add `terminal_races_observation_and_renewal_settle_once`: finish/cancel and collector-loss races, dropped callers and stale evidence reaching the native transition. Assert no renewal after terminal settlement, one release, one durable settlement, and acknowledgement only after durable completion.
- [ ] Implement the minimal trusted authority path beside the unchanged legacy bridge. Preserve submit/cancel order, event sequence resume and completion acknowledgements.
- [ ] Run `cargo test -p orch-peer --test execution_authority` and `cargo test -p orch-peer`; record actual positives and negatives. Producer tests cover its own behavior; native SQLite mutation assertions require P4.

### P3: mixed binaries and actual source handoff

- [ ] Build the actual `v1.0.0` source and actual new producer source in separate private Linux checkouts, with no shared home, runtime directory, daemon, target or real CLI. Record both commit/tree, executable SHA-256, invocation, temporary configuration and exit statuses. Add b82 as an additional pre-extension counterpart.
- [ ] Execute the spec matrix in both directions: submit one synthetic task, observe numbered events, disconnect/reconnect and resume after the last sequence, then complete and acknowledge. Compare child launch/mirror/settlement counts to reference. Include queued/approval-held and cancellation/terminal cases; new capability fields may not bypass approval.
- [ ] Separately execute new/new capability and refusal rows. A legacy peer's absence of evidence must leave its legacy flow usable and the native binding unchanged. A fixture enum, mock socket or same-version pair does not satisfy R8.
- [ ] Preserve a private `mixed_version_peer` record with every row, old/new binary identity, actual output and verdict; mark every unrun row pending, including the separately authorized second-host row. No new CLI subcommand of this name is proposed.
- [ ] Freeze the successor including the exact three writer blobs unchanged; produce a reversible patch, reconstructible bundle, SHA/tree/digests and reconstruction result. `peer_successor_freeze` is the name of that recorded check, not a product command.
- [ ] Existing independent code/security reviewers inspect that actual artifact and dispose findings. Changed source or writer blobs require a new exact freeze and applicable delta review/CI. Runtime composes the reviewed producer source unchanged; baseline review cannot approve the new fields.

### P4: native authority has separate owners

- [ ] Name the trusted provider installation, original-binding persistence and backend verification producers if peer source alone cannot supply them. Existing `ExecutionIdentity::Peer` serialization is discovery only; current `verify_execution` refuses it. Do not turn string equality into backend verification.
- [ ] Runtime observes outside the writer, then rechecks and consumes within the mutation: original durable tuple, lease/epoch, current daemon session, freshness and terminal arbitration. Unavailable provider has fail-closed defaults. Lost submit acknowledgement retains reservation and never starts another execution as a recovery shortcut.
- [ ] Run executable positive continuity and negative controls on the actual composed head. Record native rows separately from producer rows. Controller restart and worker supervisor death are distinct controls; worker death cannot be called successful reattachment without recovered custody.
- [ ] Preserve local-process death/startup closure obligations. Peer evidence does not repair or waive them. Fresh authorizations and exact-head reviews precede any downstream admission.

### Terminal proof, storage and transport slice

The bounded point lookup precedes this slice. It validates the selected reservation within the
caller project. The slice adds terminal proof and finish projection at the SQLite writer, native
active-set and terminal lookup handling at the transport seam, and retirement on known closure.
See the spec verification table for the R13–R15 local controls, including the outstanding-lookup
eviction witness and generation-scoped acknowledgements. The native facade and runtime consumer
remain pending.

- [ ] At the production facade, verify Owner authorization, caller project, original controller/alias/key
  and complete pre-dial Bound/Uncertain discovery. Carry exact Closed readback or known commit
  through to retirement and acknowledgement.
- [ ] At the native finish caller, verify correlated original outcome, controller finish time,
  usage provenance, Review and workspace policy, stale-policy reset and retry recomputation.
  When the outcome does not force Review, the ordinary receiver policy still applies.
- [ ] Verify that known closure retires custody if acknowledgement delivery fails, and that a
  missing original stays held. Exercise these cases with the actual native runtime and preserve
  separate evidence for that consumer.

## Review focus

| Failure mode | Owning checks |
|---|---|
| Partial Sync used as a read cancels a different live mirror | P2 reconnect test retains every active key; authority uses Attach |
| Optional field pushes a previously valid legacy frame over its limit | P1 size/omission boundaries; P3 actual legacy binaries |
| Worker restart reloads session labels and invents custody | P2 no-owned-collector control; P4 actual death recovery |
| Proof is fresh at read but lease finishes before mutation | P2 terminal race plus P4 native transaction assertions |
| Missing capability silently routes native restart to the legacy bridge | P1 explicit refusal plus P3 mixed-version native checks |

## Rollback, documentation and status

Reverting the extension preserves legacy protocol-1 operations but removes native peer authority; retain
original bindings/recovery records and fail closed rather than redispatching uncertain work. Do not give
an old consumer new recovery records as authority. There is no database migration or production cutover.
The central writer must align R89/“orch-peer”, central plan compatibility wording and ADR index before
landing. The [terminal proof fragment](../changelog/unreleased/peer-terminal-proof.changed.md) describes
the storage and transport slice.

| Item | State |
|---|---|
| Dedicated contract, spec and plan | Written with local R13–R15 evidence in the spec |
| R13–R15 storage and transport | Locally exercised; native consumption pending |
| P1–P4 broader acceptance checks | Pending, including actual mixed binaries and native runtime qualification |
| P5 central docs and evidence update | Pending under existing owners |
| Physical/second-host/restore and downstream gates | Held; no release here |

## Open questions

Any incompatibility or required storage-format change goes to the owner before implementing the break.
Out-of-scope ownership/persistence hooks require a named substantive producer before runtime consumption.
No production interface or upstream approval is inferred from this proposed plan.
