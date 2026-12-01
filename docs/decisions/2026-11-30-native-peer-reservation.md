# Persist native uncertainty before peer Submit

- Status: inactive draft on landed finish and restart foundations; implementation acceptance pending
- Date: 2026-11-30
- Spec: [native reservation addendum](../specs/2026-11-30-native-peer-reservation.md)
- Plan: [native reservation plan](../plans/2026-11-30-native-peer-reservation.md)
- Companion: [complete binding decision](2026-11-30-native-peer-binding.md) and [ADR 0026](0026-peer-execution-authority.md), unchanged

## Context

On inspected `b40314d89662fc38e3a306b58640416ef3a66173`, native restart evidence is a closed
`ExecutionIdentity` and complete `PeerV2` needs a worker mirror and worker-issued session. Those values
do not exist before the worker acknowledges the original Submit. `RemoteExecutionAuthority` nevertheless
requires a committed unbound reservation before sending, and startup needs all Bound and Uncertain keys
before dialing. Context, run error/prompt fields and process-start intents cannot supply this authority.

## Decision

Add one numbered forward-only SQLite reservation relation and typed lease read/write/closure operations.
Store the immutable original project/controller/attempt/lease/session/alias/key association under the
existing owner, single writer and current fence. Keep `restart_bindings` and its strict codecs unchanged:
it remains the source for complete Bound discovery. An uncertain row has no invented mirror/session.

Use one consistent complete discovery snapshot, validating cross-relation ambiguity and active native
peer coverage before the first dial. Discovery grants no custody. Reserve commits before first Submit;
unknown commit and lost acknowledgement retain uncertainty and prohibit another Submit. Promote only
with correlated original worker evidence under the existing live authority checks, installing the complete
binding and retiring uncertainty in one transaction. Closure uses existing fenced terminal authority and
settles/releases at most once. Keep durable association/settlement evidence sufficient to prevent a
retired key naming a different attempt or a late response reviving closed work.

The producer owns concrete SQL and typed signatures; the [plan](../plans/2026-11-30-native-peer-reservation.md)
sets their semantics. Default implementations refuse. No new caller-supplied provider, session activation,
wire field, dependency or worker authority is granted. Validate owner, exact native fence, current session
and applicable predecessor at mutation; promotion preserves current-link correlated custody, revocation,
one-use consumption and the existing suspend-aware validity window. Perform network observation outside
the writer. Unknown native settlement never authorizes Finished acknowledgement.

Decision `tsk_TM-hvsD` narrowly supersedes earlier no-schema/no-format-change restrictions only for this
relation and the necessary typed lease ports. This separate companion preserves all prior signed blobs.
Its dated filename follows the assigned exclusive companion scope; it allocates no global ADR number or
index edit. Publication integration must reconcile the index/naming with its documentation owner.

## Alternatives considered

- Put uncertainty in `restart_bindings.evidence`: rejected; weakens a complete identity or invents missing
  worker fields and changes a previously signed codec.
- Recover from mutable peer configuration, file reservations, generic context, run text or intent payloads:
  rejected; cannot establish the exact original fenced native attempt atomically.
- Submit first and persist the acknowledgement: rejected; controller death/lost ack leaves no durable key
  to protect the live worker execution during startup Sync and risks duplicate execution.
- Continue default refusal: required until substantive source is admitted, but cannot satisfy FULL's peer row.

## Consequences

Migration extends schema version 8 on this source, preserving all earlier scripts and rows. Previous
native binaries are expected to reject the newer schema at migration entry; actual previous-binary proof
is required. Additive schema does not imply binary downgrade. Retain checked copies; do not erase evidence,
rewrite `user_version`, redispatch a key or authorize a production restore to make downgrade appear safe.
Peer protocol 1 and the existing full mixed-version matrix remain binding.

Producer source/tests, same-source independent code and defensive security reviews, written admission
and actual FULL composition evidence are still required. Storage proofs alone cannot prove pre-submit
ordering, stream custody or external acknowledgement semantics. All inherited matrices, 95/1 UNKNOWN,
earlier reds/cancellations, physical suspend/second host, T23/AP14, #584, ko1/Za/Z9/T24, activation and
publication holds remain. The active file daemon continues. No runtime or compatibility acceptance is claimed.
