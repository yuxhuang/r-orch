# T12 peer execution authority and mixed-version compatibility

status: draft
owner: exclusive peer-contract writer; implementation by the peer producer
date: 2026-11-30
plan: [peer authority plan](../plans/2026-11-30-peer-execution-authority.md)

## Goal and authority

Add independently worker-observed continuity evidence for the original peer execution, while preserving
protocol-1 legacy operations. Compatibility qualification and activation have separate gates.
[ADR 0031](../decisions/0031-peer-execution-authority.md) records the additive wire design. The
verification table gives the scope of the current storage and transport evidence.

## Source

Controlling requirements from the 2026-11-30 authority decision, numbered for traceability:

1. > Option 2 granted for private, backward-compatible source development.
2. > The producer must bind the original durable alias, execution key and worker-observed execution session at submit and obtain fresh independent evidence for the same running execution before reattachment or renewal. Reconnect must avoid resubmission.
3. > Exercise positive continuity and reject absent, stale, replaced, mismatched and replayed observations without lease changes, duplicate release or duplicate execution. No PID, caller assertion, connection identity or controller mirror alone supplies custody.
4. > Preserve existing 1.0 peer operations in both mixed-version directions. New evidence must be optional or capability-negotiated and fail closed for restart when unavailable. Prove legacy submit, events, completion and reconnect behavior against old and new binaries.
5. > No mandatory new field, silent downgrade, public protocol bump, schema change or breaking peer behavior is authorized. If additive coexistence fails, record exactly which pairing and operation break and obtain explicit owner approval of the spec change before implementing the break.
6. > Runtime may compose the reviewed producer source unchanged and owns normal runtime wiring and executable verification.
7. Physical isolated Linux suspend, authorized second-host peer proof, actual T23 restore and AP14 remain separate owner gates.

## Background: verified source behavior

Baseline: `b82f47ed6ee5ea9716c6c7aeb001b9026922ffd3`, tree
`bd4cd4a8ce07f254ae62a7b3b57632c69a9c5a47`. These are source observations, not test results.

| Source | Existing behavior |
|---|---|
| `crates/orch-peer/src/protocol.rs` | `PROTOCOL = 1`; internally tagged `t` frames; optional fields use serde defaults and omission. Its compatibility rule permits added fields, not added variants or changed meanings. `version` is release text, not a capability. |
| `crates/orch-peer/src/codec.rs` | Bounded NDJSON, 1 MiB frames; plain serde decoding. Large SyncState frames can split into independent items. Local oversize frames may be skipped. |
| `crates/orch-core/src/remote.rs`, `RemoteBridge` | Submit registers/enqueues synchronously after a durable pid-less reservation. Rehydrate returns a stream registration, not a worker acknowledgement. |
| `crates/orch-peer/src/link.rs`, `rehydrate`, `session` | Rehydration registers `submit: None` before any reply; first Sync carries all active keys, then Ping fences replies before new submissions. Attach resumes events after a sequence. Losing a socket keeps streams and makes attempted work unknown. |
| `crates/orch-peer/src/worker.rs`, `handle`, `read_item` | Submit deduplicates a key for its original controller; another controller is refused. Sync can cancel mirrors absent from the full active set. `running` can mean saved running/claimed/task state, not an owned live collector. Submitted identifies the mirror, not custody. |
| `crates/orch-core/src/store/leases/restart.rs`; `crates/orch-infra/src/clock.rs`, `verify_execution` | Existing durable Peer data is alias/execution_key/session. The Linux verifier accepts verified Local identity only; Peer strings refuse. No peer observation capability exists here. |

The central [SQLite spec](2026-11-20-sqlite-storage.md), R89 and “orch-peer”, and its
[plan](../plans/2026-11-20-sqlite-storage.md), “Rollback / compatibility”, remain under their existing
writer. This supplement interprets “protocol unchanged” as unchanged protocol number and existing operation
semantics with optional negotiated fields. It grants no waiver of B15/R89 or of their recorded second-host check.

## Requirements

R1–R12 list planned Linux acceptance checks. R13–R15 name the remaining acceptance scope;
the verification table names the existing Linux controls for the storage and transport slice.

| Id | Requirement | Source | Priority | Acceptance check |
|---|---|---|---|---|
| R1 | When either endpoint lacks explicit authority capability 1, the new endpoint shall preserve legacy operations and refuse native T12 restart/renewal authority with a visible unavailable reason. | 1, 4, 5 | must | `missing_or_unknown_capability_keeps_legacy_and_refuses_authority` |
| R2 | When a negotiated submit is accepted, the worker shall bind one immutable worker-issued session to the original controller/key/reservation, return it, and let the controller durably bind its original alias/key/session before native authority is released. | 2, 3 | must | `submit_binds_original_worker_session_before_native_release` |
| R3 | When observing a running execution, the worker shall answer a fresh challenge only from the original reservation's currently owned supervision and streams, never from stored labels, task state, PID or the request's session alone. | 2, 3 | must | `running_mirror_without_owned_collector_supplies_no_evidence` |
| R4 | Before reattachment or renewal, the controller/backend shall verify the exact original binding and a fresh single-use observation, with mutation-time lease/session fencing. | 2, 3 | must | `fresh_observation_of_original_execution_allows_one_transition` |
| R5 | When evidence is missing, malformed, expired, replayed, replaced, mismatched or from a disconnected/replaced link, the native authority path shall refuse without changing a lease, releasing again or executing again. | 3 | must | `invalid_observations_leave_lease_and_effect_counts_unchanged` |
| R6 | On reconnect/restart, the controller shall retain the original reservation in the full active set and shall never resubmit an already attempted execution to obtain evidence. | 2, 4 | must | `authority_reconnect_observes_without_resubmit_or_orphan_cancel` |
| R7 | When completion, cancellation and observation race, the worker and controller shall serialize ownership/terminal settlement so that a terminal execution grants no renewal and settlement/release occurs at most once. | 3 | must | `terminal_races_observation_and_renewal_settle_once` |
| R8 | For each mixed-version direction, submit, event resume, completion/ack and legacy reconnect shall retain their original meanings and work against actual pinned old/new binaries. | 4, 5 | must | Recorded `mixed_version_peer` check; matrix below |
| R9 | Every new field shall be optional and omitted when unused; protocol 1, frame variants, existing required fields, schema and legacy field meanings shall stay unchanged. | 5 | must | `optional_authority_fields_round_trip_with_v1_shapes`; frozen-schema diff |
| R10 | When parsing authority data, endpoints shall reject invalid identities without truncating them, respect existing frame/admission limits and bound challenges and observation lifetime as the ADR specifies. | 3, 5 | must | `authority_limits_and_chunking_fail_closed_without_legacy_drift` |
| R11 | Before consumption, the producer shall freeze reconstructible source with writer inclusion and independent code/security dispositions, and runtime shall use that actual successor unchanged. | 6 | must | Recorded `peer_successor_freeze` check; runtime compare to signed manifest |
| R12 | This work shall leave physical tests, second-host authorization, restore/AP14, production activation and downstream acceptance/publication to their existing gates. | 1, 7 | must | Receipt explicitly retains holds; no gate marked passed here |
| R13 | A held native key shall close only from a fresh, single-use finished observation on the issuing generation with the exact original session, mirror and nonce. Finish shall use that observation’s outcome. A terminal hint shall trigger observation and grant no finish or ack. | E143 D1 | must | Native consumer finish with purpose separation, mismatched hint and proof outcomes, and settled worker readback |
| R14 | Native keys shall remain active through UNKNOWN, EOF and reconnect. A negotiated link shall refuse a Sync whose complete active set exceeds one frame. Untracked and unclassified terminal delivery shall consult an Owner snapshot before selecting a native or legacy path. | E143 D2 | must | Complete active Sync and no orphan cancellation or early acknowledgement at the native caller |
| R15 | A known commit or exact Closed readback shall evict retained terminal and transport state and permit key-only acknowledgement. Readback shall use the existing project, alias and key index, validate the selected row and its session lineage, and match the controller ID. Limit outstanding lookups to one per alias and key within 1,024 per link. A Closed row suppresses further delivery, including a later outcome after generic closure. | E143 D3, F4 option A | must | Native caller retirement on known commit or reopened exact Closed with pending/failed commit and acknowledgement-delivery controls |

## Compatibility matrix

C is controller, W worker; O is the actual pinned `v1.0.0` binary, N the actual new producer binary.
Repeat the legacy rows using baseline b82 as the pre-extension peer; a copied serde shape alone is insufficient.

| Pair | Submit / events / completion | Legacy reconnect | Native T12 continuity |
|---|---|---|---|
| O C → O W | Unchanged reference control | Existing Sync/Attach behavior | Unavailable |
| N C → O W | Legacy path, optional evidence absent | Keep original key active; Sync/Attach; no duplicate execution | Refused, capability unavailable |
| O C → N W | Legacy path; no mandatory session field | Original active-set/orphan semantics | No authority inferred or requested |
| N C → N W, capability absent on either side | Same legacy path | Same legacy path | Refused, no silent downgrade |
| N C → N W, capability 1 both sides, original bound session | Legacy outcomes/acks retained alongside evidence | Fresh independent observation; no Submit replay | Allowed only after all R2–R7 predicates |
| N C → N W, capability 1 but no original binding/custody | Legacy observations may still be displayed | Discovery/registration only | Refused; never bootstrap authority from a mirror |

“Legacy reconnect works” does not assert that 1.0 proves T12 custody. “Native refused” must not disable
legacy file-backed operations. A failure of any legacy pairing/operation is an owner decision before a break,
not a reason to mark the row waived or silently route native work into legacy authority.

## Constraints and security

- No public protocol-number bump, new variant, mandatory field, schema migration, dependency change or production switch is authorized.
- Existing owner-only peer transport exposure and approval policy stay in force; this adds no TLS, authentication or protection against a malicious authorized worker or an on-path attacker. Running and terminal observations provide worker provenance within this trust boundary. Transport and identity authentication in 1.3 and 1.4 is the release event for addressing the residual.
- Input size/count/rate: existing 1 MiB frame and worker admission limits; exact evidence bounds in the ADR. Partial/chunked/missing replies do not grant authority.
- Durable mirror metadata remains owner-only. After worker restart, an exact session-labelled mirror with a settled and drained outcome can answer a terminal challenge. A running response still requires independently verified live supervision and streams. The existing on-disk format supplies this evidence.
- No secrets, credentials, process handles or environment enter observation fields; no real AI CLI is used by tests. Wire text is never evaluated as a path or shell command; rejected identity bytes are not normalized into a valid identity.
- No dashboard/CLI command changes; existing hints remain display data.

## Verification environment and status

Producer owns synthetic Linux tests in private isolated projects. Actual-binary mixed pairings require separate admission.
Runtime owns native SQLite binding, renewal and startup arbitration tests on the reviewed successor.
Existing `protocol::tests` and `link::tests` remain regression coverage; none alone proves mixed binaries.
Second-host Linux proof stays with its separately authorized owner. Physical suspend requires its own check.
The R13–R15 local controls below are on P1 code `03be2b51` over the bounded lookup squash
`270f05cdc`.

| Requirements | Result | Commit | Platform |
|---|---|---|---|
| R1–R12 | Acceptance remains open, including actual-binary compatibility and native continuity. | Baseline source inspection | Linux |
| R13 | Storage checks exact, one-use terminal proof, projected fields and workspace/Review policy; transport distinguishes terminal from running and retains custody when Rejected lacks an original outcome. | `terminal_close_requires_its_exact_outcome_and_burns_proof_on_refusal`, `terminal_proof_instance_and_review_policy_are_fenced`, `terminal_response_is_bound_to_its_challenge_purpose`, `rejected_without_original_keeps_native_key_held` | Linux, storage and transport |
| R14 | Transport retains native keys through UNKNOWN and disconnect, refuses oversize complete Sync before the Ping fence and has inactive negotiated Attach fixture coverage. The transport lookup seam is exercised locally; production caller wiring and complete pre-dial discovery remain pending. | `recovered_native_key_remains_active_after_unknown_and_disconnect`, `detached_native_key_remains_active_after_unknown`, `oversized_native_sync_refuses_before_the_ping_fence`, `native_transport.rs` | Linux, local controls |
| R15 | `KnownPeerClosure` requires a known commit or exact Owner Closed readback. The local SQLite-and-caller harness shows that known close evicts even while a lookup is outstanding. The native transport fixture refuses acknowledgement before close and rejects a Closed readback for a different controller. Transport drains queued acknowledgements only for the issuing generation. Production retirement when delivery fails stays with the native consumer. | `known_close_evicts_while_held_lookup_is_outstanding`, `closed_acknowledgements_drain_only_for_the_issuing_generation`, `native_transport.rs` | Linux, local controls |

Native consumption remains pending for R13–R15. The first production facade caller still owes Owner
and caller-project binding, original controller/alias/key checks and complete pre-dial discovery.
The native runtime also owes correlated finish provenance, workspace retention, retry recomputation
and closure retirement across acknowledgement failure. These controls belong to the composed native
runtime and receive their own verification.

## Open questions

No compatibility break is selected. If the producer cannot implement an additive binding/custody path without
changing the old operation or storage contract, stop that change and request an owner decision with the exact
pairing, operation, expected/actual behavior and narrow alternatives. This draft fixes the proposed wire fields;
producer changes to them require the exclusive writer's successor and fresh applicable reviews.
