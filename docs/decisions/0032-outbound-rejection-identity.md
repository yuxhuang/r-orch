# 0032. Store outbound rejection identity

- Status: B1 option 1 authorized for private source production. Review of this revision is pending.
- Date: 2026-12-10
- Spec: [Durable outbound rejection identity](../specs/2026-12-10-outbound-rejection-identity.md)

## Context

Rejection mutates visible subject/body, so a Message cannot itself establish its
original identity.

## Decision

Keep a permanent per-message SHA-256 commitment in native
storage. The existing sha2 dependency supplies hashing; no new dependency.
Length/presence framing prevents concatenation and null/empty aliases. This uses
the same cryptographic identity assumption as the existing blob format.

A duplicate full Message/detail would retain original large diagnostic text and
require a second blob family and lifecycle. A request key expires and a volatile
map loses unknown commits/restarts. Neither is suitable. Diagnostic stripping is
ambiguous and forbidden. The fixed commitment is the minimal authorized record.

Amend the additive v2 trait surface with default-refusing typed outbound methods
on UnitOfWork and ReadSnapshot. Existing backends compile but must refuse these
methods until implementing this contract. No legacy storage trait changes.
## Consequences

Migration 011 adds the commitment table without backfilling existing messages.
Existing rows without provenance remain blocked. The [spec](../specs/2026-12-10-outbound-rejection-identity.md) covers compatibility and rollback.

The runtime successor alone changes the facade and actual peer waiter test after
written storage admission. No old review verdict transfers to these bytes.
