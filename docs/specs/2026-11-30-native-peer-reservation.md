# Native uncertain peer reservation addendum

status: inactive draft; source extracted on landed finish and restart foundations; implementation acceptance pending
owner: contract writer `tsk_11M4MUJ`; native producer `tsk_rNuW9LC`
date: 2026-11-30
plan: [native reservation plan](../plans/2026-11-30-native-peer-reservation.md)
ADR: [additive native reservation](../decisions/2026-11-30-native-peer-reservation.md)

## Goal and source

Make the original native peer attempt discoverable before its first Submit, including when no Submitted
acknowledgement ever arrives. This separately frozen companion changes only the earlier prohibition on
an additive native reservation relation and the typed lease ports necessary to use it. Preserve the
[complete binding spec](2026-11-30-native-peer-binding.md), its [plan](../plans/2026-11-30-native-peer-binding.md)
and [ADR](../decisions/2026-11-30-native-peer-binding.md), [ADR 0031](../decisions/0031-peer-execution-authority.md)
and the earlier restart/authority companions byte-for-byte. Their remaining requirements continue.

Decision `tsk_TM-hvsD`, verbatim (paragraph numbers added for traceability):

1. > Option 1 is authorized for private inactive development on b40314d89662fc38e3a306b58640416ef3a66173, tree c20e6c345cd50a9153caecc25d7e23d79e785e37. The exception to the earlier format stop covers one forward-only additive native SQLite reservation relation and the typed lease ports required to use it. Existing complete bindings remain authoritative for bound discovery. The source request documents why an uncertain submit cannot populate that record.
2. > The native writer must persist the original project, controller, lease/run and epoch association with the alias and execution key under the current fence before the first submit. Enforce one reservation per attempt and unambiguous discovery keys. Unknown commit outcome or lost acknowledgement retains uncertainty across reopen. Enumerate the complete Bound and Uncertain set consistently before the first dial. A partial or unreadable set blocks dialing. Discovery alone grants no custody. Promote only on correlated original worker evidence, atomically installing the existing complete binding and retiring the uncertain record. Fenced terminal closure settles and releases at most once. An uncertain key cannot cause another submit. Preserve same-owner provider installation, current session and epoch checks, peer protocol and mixed-version behavior.
3. > The contract writer owns a separate signed spec, plan and ADR addendum. Preserve previously signed blobs. The native producer owns the migration, typed operations, SQLite implementation and synthetic proofs. Verify upgrade/reopen with prior local and complete peer rows, rollback at write boundaries, lost acknowledgement, wrong owner/session/epoch/key, duplicate and racing bind/close, and stable effect counts on refusal. Deliver exact SHA/tree, checksummed reconstructible bundle and raw Linux test results. Independent code and defensive security reviewers must examine that same frozen source. A changed candidate requires delta review and fresh written admission.
4. > J7cjF2H continues independent timeout, stall and mail settlement on its admitted base. Its handoff must preserve actual source and all unfinished rows. FULL consumes the reviewed producer in normal runtime, then proves durable pre-submit ordering, complete discovery before dial, stream custody, and exactly-once fenced release/ack on the actual composition. Preserve the full inherited matrix, 95/1 UNKNOWN, physical suspend/second host, T23/AP14, #584, ko1/Za/Z9/T24, activation and publication holds. File daemon stays active.

## Verified baseline

Source inspected: `b40314d89662fc38e3a306b58640416ef3a66173`, tree
`c20e6c345cd50a9153caecc25d7e23d79e785e37`. These are static observations, not runtime acceptance:

- `crates/orch-core/src/remote.rs` requires durable unbound reservation before `submit_original` and
  defines separate `RemoteRecovery::Bound` and `Uncertain` discovery values.
- `crates/orch-core/src/store/leases/restart.rs` requires worker mirror and worker session for `PeerV2`.
  `leases.rs` has complete-binding operations but no uncertain reservation operation.
- `crates/orch-infra/src/sqlite/migrations.rs` has schema version 8 and rejects newer schema versions.
  Migration 008 defines `restart_bindings`; its strict evidence codec cannot represent uncertain Submit.
- `crates/orch-peer/src/lib.rs::PeerRuntime::prepare_native` receives a recovery vector from its caller;
  that vector alone does not establish complete durable native enumeration or custody.

## Requirements

Acceptance names below are **required future tests**, not tests reported to exist or pass on this base.
The plan maps each name to an intended test file and exact command. All checks use Linux and synthetic data.

| Id | Must requirement | Source | Acceptance check |
|---|---|---|---|
| R1 | Add one numbered forward-only relation without rewriting existing migration scripts, local evidence or complete peer bindings; upgrade and reopen preserve their values and operation. | 1, 3 | `reservation_upgrade_preserves_prior_bindings`; migration failure/reopen controls |
| R2 | Before first Submit, the native writer shall commit original project, controller, task, agent, run, lineage, epoch, lease association, daemon restart session, alias and execution key under current held ownership and fence. | 2 | `reservation_commit_precedes_submit`; exact tuple comparison after reopen |
| R3 | One attempt shall have one immutable original association; an exact duplicate is inert and a conflicting attempt or discovery key refuses without overwrite or extra Submit. | 2 | `reservation_duplicate_and_conflicting_keys_are_inert` |
| R4 | Unknown reserve commit outcome or lost acknowledgement shall forbid Submit/re-Submit and retain any committed uncertainty across reopen; absence is not permission to repeat an already attempted key. | 2, 3 | `reservation_unknown_commit_and_lost_ack_never_resubmit` |
| R5 | Before first dial or Sync, native startup shall enumerate and validate the entire active Bound and Uncertain set in one consistent project snapshot; missing coverage, malformed rows, ambiguity or read failure shall block dialing. | 2, 4 | `reservation_complete_discovery_blocks_partial_startup` |
| R6 | Discovery shall grant no execution custody, lease renewal, epoch, retry, session activation or permission to invent worker mirror/session evidence. | 2 | `reservation_discovery_cannot_authorize_mutation` |
| R7 | Only live Reserve proof for the correlated original worker shall promote the exact uncertainty. It shall install the complete PeerV2 binding and retire the uncertainty atomically. Conflicting or stale evidence shall refuse. | 2 | `reservation_promotion_is_atomic_and_correlated` |
| R8 | Terminal closure shall atomically settle the exact attempt and release its fenced lease at most once. An Uncertain attempt may close directly when the current controller session captured the complete PeerV2 identity from the first Submitted on the original Submit link and a fresh, one-use terminal challenge confirms that identity. If that Submitted was lost or the controller restarted before binding, owner cancellation remains the route out of Uncertain. Duplicate or racing operations shall preserve terminal state and replacement leases. | 2, 3 | `reservation_bind_close_races_settle_once`, `original_terminal_directly_closes_both_reserve_races` |
| R9 | Every mutation shall recheck held storage owner, authorized principal, active daemon session and applicable predecessor, exact project/attempt/lease/lineage/epoch/key and nonterminal state; promotion additionally requires the existing live peer authority checks. | 2, 3 | `reservation_each_wrong_fence_refuses_without_effects` |
| R10 | Refusal, caught SQL failure, outer rollback and unknown outcome shall preserve atomicity at reserve, promote and close boundaries, with stable lease/counter/entity/intent/effect counts on refusal. | 3 | `reservation_write_boundaries_rollback_whole_transition` |
| R11 | New readers shall preserve old local/legacy-peer/complete-peer behavior and mixed-version peer protocol; prior native binaries shall refuse a newer schema without mutation, with actual binary behavior recorded before admission. | 1, 2, 3 | `reservation_upgrade_preserves_prior_bindings`; actual previous/new binary compatibility matrix below |
| R12 | Producer shall freeze substantive source, SHA/tree, reconstructible bundle/digests and raw Linux evidence for same-source independent code/security review and written admission before FULL consumes it. | 3, 4 | Artifact reconstruction, same-tree verdicts/dispositions and admission record |
| R13 | FULL shall prove normal runtime reserve-before-submit, complete pre-dial discovery, actual stream custody and fenced exactly-once settlement/release/ack on its composition, preserving every inherited obligation and hold. | 4 | Actual composed FULL receipt; storage unit tests cannot satisfy this row |

## Compatibility, refusal and recovery

The new binary must read an upgraded copy with preexisting local, legacy peer and complete `PeerV2`
rows without fabricating uncertainty or changing their bytes. A preexisting lease without peer discovery
evidence does not justify guessing an alias/key: startup must retain the affected native peer refusal.
The single additive migration follows existing migration-ledger, checked-copy, disk-floor and rollback
rules. It does not change peer protocol 1, existing evidence codecs or dependencies.

The inspected prior binary rejects `user_version` above 8 with `SqliteError::NewerSchema` at migration
entry. This predicts safe schema refusal, **not a measured downgrade result**. The producer must exercise
actual previous/new binaries on disposable copies: upgrade, reopen, ordinary local/unrelated operations,
complete peer rows, uncertain rows and prior-binary refusal with unchanged data. Preserve the full actual
v1.0.0/new and b82/new mixed-peer matrix in both directions from the earlier authority spec, including
submit, event resume, reconnect, completion/ack and missing/one-sided capability. No compatibility waiver
is implicit; an incompatible required operation stops admission for an explicit ruling.

A code revert cannot remove the additive schema. No down migration, row deletion, evidence rewriting,
private-state backfill, key reassignment or automatic redispatch is a rollback procedure. Preserve the
upgraded copy and pre-upgrade checked copy; restoring a real system remains outside this authorization.
On unknown commit, keep dispatch and acknowledgement held until authoritative resolution. A committed
reservation found later remains Uncertain; it never supplies a second permission to submit. Known rollback
before any first send may permit a fresh authorized attempt, but never repetition of an attempted key.

Promotion requires exact original controller/alias/key and correlated worker mirror/session with current
owned worker custody through the existing trusted same-owner provider. Persisted string equality, a phase
label, a live PID, successful discovery or absent worker state is insufficient. Startup may discover old
incarnations for protection from orphan cleanup; only the applicable existing predecessor/session rules
can authorize a transition. Multiple restarts do not make old reservations current by enumeration.

An unresolved worker response is not a terminal outcome. Fenced closure may settle only through the
existing authorized terminal path; discovery/closure must not invent worker success, failure or custody.
Retain enough durable settlement/acknowledgement state for late response and duplicate completion handling.
Send Finished acknowledgement only after known committed native settlement. Network acknowledgement is
outside SQLite: retries must be semantically idempotent, not claimed as physically one packet exactly once.

## Constraints and security

- Exposure: no new listener, dispatcher operation, authority installer or peer capability. Existing same-owner
  installation, current-link proof, revocation, one-use consumption and five-second suspend-aware window remain.
- Bounds: reuse existing validators without normalization/truncation: controller id at most 128 bytes,
  alias at most 1024 bytes and execution key 1–256 bytes without control characters. Reject invalid/empty,
  duplicate or ambiguous keys; validate stored rows as well as inputs. Enumerate the entire set or refuse;
  a collection bound must never silently truncate it.
- Permissions: existing exclusive private data-directory guard and SQLite writer; caller-scoped project access.
- Children/secrets: no child execution, secret capture, arbitrary SQL or shell interpolation is added here.
- Untrusted text: identifiers stay data; no new terminal rendering or command construction.

## Verification environment and status

Private Linux synthetic SQLite fixtures and explicitly bounded development checks belong to the native
producer. Prior/new binary and full peer compatibility proofs belong to producer/FULL as mapped in the plan.
No UI change needs tmux. Physical suspend and authorized Linux second-host evidence retain their existing
owners and holds; this addendum does not authorize either operation. Actual T23 restore/AP14 remains held.

| Scope | Result | Commit / platform |
|---|---|---|
| Contract source observations | Static inspection only | `b40314d89662fc38e3a306b58640416ef3a66173` / Linux |
| R1–R11 implementation checks | Pending producer source and raw evidence | None claimed |
| R12 source review/admission | Pending frozen producer and both reviews | None claimed |
| R13 integrated FULL | Pending actual composition and inherited matrix | None claimed |

Open: no new implementation acceptance or compatibility waiver. Retain 95/1 UNKNOWN, earlier reds and
cancellations, physical suspend/second host, T23/AP14, #584, ko1/Za/Z9/T24, FULL, activation and publication
holds and every inherited matrix row. The file daemon stays active. No release, publication or activation.
