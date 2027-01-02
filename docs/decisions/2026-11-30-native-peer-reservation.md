# Persist native uncertainty before peer Submit

- Status: inactive draft on landed finish and restart foundations; implementation acceptance pending
- Date: 2026-11-30
- Spec: [native reservation addendum](../specs/2026-11-30-native-peer-reservation.md)
- Plan: [native reservation plan](../plans/2026-11-30-native-peer-reservation.md)
- Companion: [complete binding decision](2026-11-30-native-peer-binding.md) and [ADR 0031](0031-peer-execution-authority.md), unchanged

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

## Addendum: the reservation is for one link

A reservation names an alias and a key but not the worker behind the alias, and the alias can be taken by
another worker instance between the commit and the Submit. Observed before the repair: with the reservation
committed against one worker, a replacement worker under the same alias received the original Submit (the
`replaced_link_cannot_receive_a_previously_reserved_original_submit` test failed on its Submit assertion).
`RemoteExecutionAuthority::pin_original` therefore captures the live link's controller and worker instance
before the reservation commits, and `submit_original` is accepted only for a pinned key whose pinned
controller and worker instance still hold the ready link. The same worker instance reconnecting is the same
worker. A different instance refuses permanently, drops the pin and leaves the committed reservation held:
discovery reports it Uncertain and it is never submitted. A refusal at pin time precedes the commit and holds
no lease. A pin is memory only, is cleared when the transport stops, and grants no custody.

## Addendum: the remote claim commits the reservation

The outbound claim for a remote agent (`Outbound::dispatch`, `PeerRuns::claim`) is the second, and the only
production, writer of an original reservation. The grant is the projection-preserving atomic claim: no local
Agent row exists for the worker's agent; the selection is rechecked and the task, the Run, the fenced lease, the
`run.start` request key and the original reservation commit together in one claims transaction. Order is
`pin_selected` (outside the writer, before the commit) -> that transaction -> `submit_original`, which runs only
when the commit is known and created the reservation. A refused pin sends nothing and holds no lease. A refused,
rolled back or unknown commit sends nothing; a committed claim whose Submit cannot be enqueued, or whose link was
replaced, stays held and Uncertain and is never submitted again. The same request key replays the stored Run and
sends nothing; the same Run key is refused before any pin. A stored local Agent with the projected id refuses the
claim. Closing the Run releases the lease with no agent (`RunFinish.agent = None`).

Known limits, held for later rows: a pin on a claim refused after pinning stays in memory until the transport
stops (releasing it needs a trait method in `orch-core`/`orch-peer`, which this slice does not own); custody,
restart/orphan policy, native liveness publication, spool/v3/collector, cancellation and mail are not part of
this addendum, and no compatibility or activation acceptance is claimed.

Narrowing recorded by the replaced-link reviews. The pin compares the worker instance id the peer declares in
its Welcome over an unauthenticated transport; it detects a different declared instance, not an impostor, and
does not authenticate the worker. "Refuses permanently" means for the pinned key within one transport
lifetime: a pin is memory only and is not a single-assignment tombstone, so a key pinned again after a
refusal could be pinned for whichever instance holds the link then. The outbound claim never repins a key (a
Run key is fresh and `PeerRuns` refuses a key it has already admitted before any pin), so nothing in this
slice relies on the stronger reading. A single-assignment pin with a refusal tombstone, and registering
`PeerRuntime::prepare_native` recoveries with the no-resubmit tombstone (`rehydrate_uncertain`), are
`orch-peer` changes carried to the owner of that crate; no caller in `orch-engine` uses `prepare_native`.

## Addendum: the outbound claim pins the instance it selected

Selection observes a directory record that carries the worker instance the peer declared in its Welcome, but the
pin used to capture whichever instance held the alias at pin time, so a different worker could take the alias
between selection and pin and receive a Submit selected under another worker's advertisement. The directory now
reads each agent together with the instance of the same status record; selection and the last recheck require
that instance (a record with none is unavailable); and `Outbound::dispatch` passes it to `PeerRuns::claim`, which
calls `RemoteExecutionAuthority::pin_selected(alias, key, worker)`. In one step under the hub mutex that call
refuses, storing nothing, when no ready link holds the alias, when the key already has a pin or an original, or
when the instance on the link is not the one selected. A refusal is `Blocked("remote")` before any commit: no
Run, lease, request key or reservation, and no Submit. The same instance reconnecting between selection and pin is
accepted, as above. A pin made this way is single-assignment and `pin_original` never overwrites it; `pin_original`
itself keeps its overwriting retry behaviour for the legacy submit path. A refused selected pin is not a
tombstone: nothing is stored, and a terminal refusal for a key remains a separate row. Wire frames and persistent
formats are unchanged. The declared instance is still not authenticated (enrolment is 1.4); two workers declaring
one instance id remain indistinguishable.

## Addendum: first terminal observation

Automatic and manual starts reserve one controller consumer with the original claim before Submit. The
consumer attempts to bind on queued or running progress using live Reserve proof. It publishes Running
after binding and only on matching worker running evidence. Stop joins the consumer.

Finished can arrive before binding. It prompts a fresh terminal challenge for the exact PeerV2 identity
the current controller session captured from the first Submitted on its original Submit link. The
SQLite writer consumes the proof once before it reaches 5,000 ms on the suspend-aware clock. It rechecks
the controller session, attempt, fenced lease, reservation without a binding and projected finish before
settling the run and closing the reservation in one transaction. Direct closure adds no binding, Running
state or lease renewal. The controller acknowledges only after it knows the close committed.

If the original Submitted was lost or the controller restarted before binding, Uncertain stays held for
owner cancellation. An unknown close commit retains custody pending authoritative resolution. Neither
case authorizes a second Submit.
