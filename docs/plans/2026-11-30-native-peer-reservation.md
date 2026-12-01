# Native uncertain peer reservation implementation plan

status: inactive draft; qualification pending
owner: contract `tsk_11M4MUJ`; native source `tsk_rNuW9LC`; controller `tsk_TM-hvsD`
date: 2026-11-30
spec: [native reservation addendum](../specs/2026-11-30-native-peer-reservation.md)
ADR: [additive reservation decision](../decisions/2026-11-30-native-peer-reservation.md)

## Goal and limits

Implement decision `tsk_TM-hvsD` on admitted `b40314d89662fc38e3a306b58640416ef3a66173`, tree
`c20e6c345cd50a9153caecc25d7e23d79e785e37`: persist the original uncertain attempt before first Submit,
protect every durable active key before first dial, and atomically promote or close under native fencing.
Only private inactive Linux source and synthetic proofs are authorized. Existing signed companions remain
byte-for-byte inputs. No protocol/dependency change, live project use, production migration, release,
publication, activation, physical suspend or second-host operation is authorized by this plan.

## Design

Extend the existing numbered migration list after 008 with one STRICT additive reservation relation.
Keep migration 008, `restart_bindings` and all existing evidence codecs unchanged. The producer owns the
concrete SQL, typed signatures and final test inventory; freeze those before consumption. No generic
context/intent/run-text field substitutes for this relation. Use existing single-writer UnitOfWork,
caller scoping, savepoint/rollback and retained commit-receipt mechanisms.

The relation records the original project, controller, alias/key, task/agent/run, lineage/epoch, daemon
restart session and lease association. The worker mirror and worker session are absent until correlated
original evidence exists; they must not be fabricated. Enforce one immutable association per native
attempt and unique discovery routing `(project, alias, execution_key)`; differing controllers/attempts
must not collide on that routing tuple. Preserve exact validated bytes. An exact repeated reserve is
inert, and its return must not grant another Submit authorization.

Retain the association after promotion/closure in the same relation as retired state, or provide equally
durable evidence that prevents key reassignment and repeat effects. Retirement excludes it from active
Uncertain discovery; the existing complete binding is the sole source of Bound evidence. This is a
correctness obligation, not permission for a second relation, new retention job or rewritten binding codec.
The producer must identify its concrete duplicate/late-response arbitration in the frozen interface.

Typed port semantics (these labels describe operations, not invented Rust signatures):

| Operation | Required semantics |
|---|---|
| Reserve uncertain | Owner/current-session fenced, exact live native attempt, no complete binding for that attempt. Persist association with the launch transition. Submit only after known commit and only for this first authorized enqueue. |
| Enumerate discovery | One consistent project snapshot covers all active native peer attempts, joining complete bindings with unresolved reservations. Return validated typed Bound/Uncertain records in deterministic order, or an error for the whole set. Never skip corrupt rows or page only a prefix into startup. |
| Promote | Match exact stored original association and current fence. Observe original worker mirror/session and real custody outside writer; consume existing current-link authority inside it. Install complete binding and retire uncertainty within one savepoint and enclosing transaction. |
| Close | Compose retirement with existing authorized native terminal settlement and lease release in one enclosing transaction, including a savepoint that rolls back the whole operation if its error is caught. It is not a generic delete/unfenced release or a new source of worker outcome authority. |

Unsupported adapters default-refuse; file/fake support cannot manufacture native custody. Add declarations
and default refusal through existing lease traits; SQLite storage `ports.rs` and `view.rs` expose substantive
implementations. Preserve current held-owner initialization and known-commit session activation rules.
Mutation requires active owner/session and exact tuple; old-session discovery does not bypass predecessor
rules. Complete promotion retains the existing provider's link generation, revocation, one-use proof,
five-second suspend-aware deadline and nonterminal-state checks. Reservation before Submit cannot require
a complete worker binding; it authorizes discovery persistence only.

At each write boundary, prevalidate, use SQL constraints plus conditional updates, and preserve the whole
operation on caught error and outer rollback. A partial promotion, terminal write without retirement,
or release without terminal write is forbidden. Retry races re-read durable arbitration, never overwrite
an incompatible winner. Late Submitted after close cannot reactivate it. Stable refusal counts include
rows/revisions, epochs/counters, leases, intents, Submit, release and settlement/ack effects. Do not
introduce a new holder self-deadline or lease expiry authority.

Unknown reserve commit means no Submit, even if the relation is subsequently found committed. Lost worker
acknowledgement means retain Uncertain and reconcile through existing discovery/Attach, never resend
Submit. Unknown promotion/close outcome means no assumed rollback or Finished ack: recover actual durable
state and preserve uncertainty until resolved. A committed terminal duplicate may be acknowledged through
the existing idempotent completion path; transport may retry, but the native effect occurs once.

## Tasks and order

Existing assigned tasks are the owners below; these rows do not create helpers or broaden task scopes.
Native source depends on the frozen contract; both independent reviewers then inspect its same frozen
source concurrently. Admission waits for both dispositions. FULL consumes actual admitted source, followed
by its checkpoint. Independent timeout/stall/mail work may proceed on its own admitted source meanwhile.

| Step / task | Covers | Scope / input | Dependency and done condition | Verification / PR |
|---|---|---|---|---|
| Contract `tsk_11M4MUJ` | R1–R13 | Three `2026-11-30-native-peer-reservation.md` addenda only | Decision + exact admitted base; signed manifest, reversible overlay and original-blob equality | Reconstruct tree, hash all paths, check links/whitespace; private only |
| Native `tsk_rNuW9LC` | R1–R11 | Core `store/leases.rs`, `store/leases/**`; infra `sqlite/{leases,storage,migrations}/**`, `sqlite/migrations.rs`, `storage/v2/leases.rs` | Frozen contract before code; typed reserve/enumerate/promote/close and migration, synthetic proofs, exact source/interface receipt | Commands and inventory below; private only |
| Code `tsk_0K4faUH` and security `tsk_aGB1vH6` | R12 | Frozen substantive producer, including migration and authorization/decoding boundaries | Both inspect same SHA/tree, independent dispositions; changed candidate needs delta review | Existing assigned review receipts; no new review board |
| Admit `tsk_oJN-P2f` | R12 | Actual source, manifests, raw tests and both reviews | Findings disposed; written exact-source admission | Independently reconstruct source and verify review identities; private only |
| FULL `tsk_pLykfCr` | R13 | Admitted producer plus preserved actual FULL runtime source and all unfinished obligations | Normal consuming runtime, complete inherited matrix and signed receipt; no storage-only completion | Runtime commands frozen by FULL owner against its composition; private only |
| Checkpoint `tsk_uBpxoau` | R12–R13 | Substantive FULL successor + all original relay prerequisites | Verify actual evidence; partial receipt keeps relay held | Signed checkpoint; no acceptance by tracker status |

## Required Linux tests

Names below are proposed acceptance tests, pending implementation. The native producer must supply actual
names if different and map each requirement without dropping a case. Suggested homes are its existing
`crates/orch-infra/src/sqlite/storage/restart_tests.rs`, `leases/restart_tests.rs`, and migration tests;
private runtime pre-submit/dial tests belong to the FULL owner's actual consuming source.

- `reservation_upgrade_preserves_prior_bindings`: upgrade populated schema-8 local/legacy-peer/PeerV2
  fixtures; compare all old rows and codec bytes, new relation empty; reopen and exercise unrelated operations.
  Fail the late migration ledger write; no new relation/version/ledger fragment may survive rollback.
- `reservation_duplicate_and_conflicting_keys_are_inert`: exact retry, differing controller, key/alias,
  run/task/agent, session, project and epoch; race duplicate reserves; one original attempt and no overwrite.
- `reservation_each_wrong_fence_refuses_without_effects`: missing/default provider where required,
  wrong/released held owner, unauthorized caller, old/current/predecessor session, lineage, epoch, expiry
  association, task/run/agent and original key; terminal state, malformed stored values, missing rows.
- `reservation_promotion_is_atomic_and_correlated`: real consuming SQLite positive with trusted installed
  provider; mismatch each original/correlated worker field; disconnected/replaced link, expired/replayed
  challenge and lost custody refuse; exact duplicate inert; reopen exposes whole binding or whole uncertainty.
- `reservation_bind_close_races_settle_once`: duplicate close, concurrent promote/promote and promote/close,
  late Submitted/completion, replacement lease and repeated acknowledgement; native terminal/release once,
  no retry/extra Submit or duplicate side effect. Use existing finish semantics, not a second terminal model.
- `reservation_write_boundaries_rollback_whole_transition`: inject failures after reserve, binding insert,
  retirement, terminal entity write and lease release; catch each operation error and commit its enclosing
  Unit, then separately roll back the Unit; prove prior or whole committed state with unchanged refusal counts.
- `reservation_unknown_commit_and_lost_ack_never_resubmit`: caller-drop retained receipt, known rollback,
  commit/ack uncertainty and actual child death/reopen with cleared environment; enumerate committed key
  without Submit replay, fabricated custody or ack of unknown terminal settlement.
- `reservation_complete_discovery_blocks_partial_startup` and
  `reservation_discovery_cannot_authorize_mutation`: mixed Bound/Uncertain/local/legacy rows, malformed and
  conflicting cross-relation keys, missing coverage and read failure; zero dials on failure; no active peer
  key omitted; discovery-only values cannot reserve a complete binding, renew, reattach or settle work.
- FULL's `reservation_commit_precedes_submit`: real native writer + peer runtime record first durable
  commit before first Submit and full recovery registration before first dial; lost Submitted and restart
  must retain actual stream custody and fenced release/ack behavior. Storage tests alone cannot prove ordering.

Native focused command: `cargo test -p orch-infra reservation_ -- --nocapture` on the final candidate,
plus `cargo test -p orch-infra restart_ -- --nocapture` for inherited local/complete-binding controls.
Expected: nonzero named inventory, all pass, and explicit requirement mapping in the raw receipt. Zero
matching tests is not evidence. Freeze actual old/new binary compatibility commands and identities in
the producer receipt; never substitute codec fixtures for the required full peer binary matrix.

## Compatibility, rollback and documentation

The additive migration uses the next number on the exact candidate (009 on this base). Do not rewrite
old scripts or downgrade `user_version`. Run actual old/new native binaries on disposable upgraded copies,
record newer-schema refusal and unchanged state, and retain the original full peer mixed-version matrix.
Any incompatible required operation blocks admission for an explicit ruling. No production rollback or
repair is authorized. Retain unique source and evidence before removing build output; preserve checkout
until landing/abandonment is verified. Publication still requires the goal's current-merge Linux CI and
review/owner-merge rules; local checks do not release publication.

Later publication integration must align the central SQLite spec/plan, TRAITS-FROZEN if required by actual
signatures, ADR index, architecture, operator recovery wording and changelog with their exclusive owners.
This scoped private addendum edits none of those files and claims no implementation behavior as shipped.
Keep full inherited matrices, 95/1 UNKNOWN, earlier reds/cancellations, physical suspend/second host,
T23/AP14, #584, ko1/Za/Z9/T24, FULL, activation and publication holds. File daemon stays active.

## Status and open work

| Item | State |
|---|---|
| Separate contract | Written; signed private artifact verification recorded in the manifest/receipt |
| Native migration, typed ports and test inventory | Extracted as an inactive draft on landed finish and restart foundations; qualification pending |
| Previous/new binary compatibility and rollback | Pending actual binary evidence; no waiver |
| Independent reviews and written source admission | Pending frozen substantive producer |
| Normal runtime FULL and inherited gates | Pending; no hold released |

Balanced stance 0.5: extend the existing transactional lease pattern with one explicit relation; avoid
repacking complete evidence or adding a parallel authority system. Concrete signatures/schema/test names
remain source-first producer work; a required semantic change needs a separately recorded disposition.

## Public extraction

The inactive reservation draft follows the landed atomic finish and restart-session foundations.
It contains only reservation ports, migration 009, SQLite behavior and synthetic controls.
The restart foundation's instance-local commit fixture supplies the same real commit/rollback
observations; no daemon-owned write implementation or runtime assembly is imported.
Peer authority must land before reservation. Independent code and security review and the
goal's current-merge Linux CI remain required; this draft does not activate the feature.
Retain full-set refusal, including contradictory Bound/Local evidence, and all tombstones.
Query plans and representative retained-history costs, including per-row session lookups,
remain deferred to the long-lived activation review (C3).
