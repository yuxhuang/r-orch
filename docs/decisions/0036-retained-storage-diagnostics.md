# 0036: Limit storage-unavailable detail to genuine retained writer replies

## Status

Approved design under E454 AP5 revision 2. Implementation and runtime proof are pending.
This supplements [ADR 0020](0020-storage-consumer-contracts.md) decision 8 for issue #441.

## Context

The shared SQLite port conversion emits the exact bare `storage_unavailable` token. The
retained daemon path uses that exact token for a proven refusal before admission.
A genuine reply from an admitted job carries a separate typed `WriteOutcome`. Today
`WriteReceipt::wait` can synthesize the same structured failure from the latch on
channel disconnect that it would return from a genuine reply.

## Decision

Keep the shared port conversion bare. Allow optional detail only in the retained
result conversion after a genuine typed writer reply. Carry actual response provenance
privately through the retained wait and distinguish it from disconnect before fallback
conversion. Preserve the latch's public-category precedence on fatal failures and use
only a structured live failure as the source of detail. A matching error variant by
itself is insufficient evidence of reply provenance.

The only eligible carrier is `Backend(Error::Domain(DomainError::Other))` with the
exact `storage_unavailable: ` prefix. After that prefix the grammar is one canonical
source, the exact ` connection: ` separator, then one to four side/cause pairs joined
by the exact `; ` separator. A pair uses one ASCII space between the side and cause.
The [diagnostic reference](../internal/retained-storage-diagnostics.md#message-format)
lists every literal and the exact public messages. Consume the entire suffix and
reconstruct detail from canonical literals. A bare token or any invalid suffix within
the recognized category uses the whole fixed fallback `storage unavailable; restart the daemon`.
Keep the same restart hint in either case and preserve Record N leading-token classification.

Availability and submission refusals, including a latch racing admission, use the bare
token and fixed fallback. Missing or disconnected receipts use the existing fallback
category and disposition, with no detail. A failed waiter join follows the outer error
path with `Unknown`. A channel disconnect with an episode snapshot keeps the current
snapshot-based disposition. Evidence lost without an established disposition stays
`Unknown`.

## Consequences

The exact daemon admission match and the typed execution mapping remain in force.
The message contributes no execution evidence and cannot control a consumer safety
decision. The payload-free `Unrepresentable` contract, other bare producers, signatures,
containment, R51 public codes and exits, request-key behavior and retry rules remain in
force. AP4 stays reserved to the owner.

The [runtime acceptance matrix](../internal/retained-storage-diagnostics.md#runtime-acceptance)
is required before accepting the implementation. Return for a decision if actual reply
provenance cannot be preserved within scope or no genuine detailed path can be demonstrated.
