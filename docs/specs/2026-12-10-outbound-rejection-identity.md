# Durable outbound rejection identity

status: draft
date: 2026-12-10
plan: [Outbound rejection identity implementation plan](../plans/2026-12-10-outbound-rejection-identity.md)
decision: [ADR 0032](../decisions/0032-outbound-rejection-identity.md)

The B1 option 1 ruling authorizes private source production. Independent review
and written admission are required before runtime consumption.

A logical outbound enqueue binds the selected project and exact message ID to an
immutable version-1 SHA-256 commitment. Fields are ID, channel, sender, nullable
recipient, subject, body, nullable team and nullable reply-to, in that order.
Strings use original UTF-8 bytes with u64 big-endian byte lengths; optionals have
an explicit presence byte. A domain separator and selected project precede them.
Status, delivery time, creation time and expiry are scheduling/state metadata,
not logical retry inputs (matching the existing facade comparator). Retries must
not renew them, revisions, position or TTL. No text normalization occurs here.

`UnitOfWork::enqueue_outbound(Message) -> Result<Record>` creates both the ordinary
message and commitment in a single operation/transaction, or returns the existing
record inertly for an exact commitment. Any conflicting input refuses unchanged.
`ReadSnapshot::outbound_identity(&Message) -> Result<OutboundIdentityMatch>` reads
committed evidence: Missing, Match, Conflict or LegacyAmbiguous. UOW has the same
read. An unsupported backend refuses; it cannot silently claim absence.
The caller is an Owner; worker/task callers refuse before reads or writes.
The runtime owner uses enqueue in its existing retained transaction and snapshot
read for unknown-commit evidence. Match is evidence only for canonical identity;
relevant message state must still be inspected for the operation being reconciled.

Migration 011 adds one STRICT table, keyed by the existing project/id-form/id
message key, with FK cascade on delete, a 32-byte digest and version=1. The
message format, domain type, peer wire, detail, blobs and reference format do not
change. A fresh enqueue uses the existing message encoder and limits. The fixed
commitment retains no extra original blobs. Updates to diagnostic state preserve
identity. Deletion removes it atomically; recreating an ID starts a new lifetime.

No automatic backfill: provenance cannot be recovered from diagnostics. All old
rows lacking a side record refuse enqueue (even a request literally equal to the
display). This deliberately includes apparently undecorated rows: their original
provenance has not been established. No prefix stripping or match is authority.

The regular migration checked DB copy and disk floor apply. Binaries that support schema 10 or earlier
refuse schema 11. Rollback uses the checked pre-migration DB copy under the
existing offline recovery procedure, never a down migration; later writes are
not retained by that rollback. SQLite DB copies retain the side record. A future
project export/import must carry the typed side record with its message or
refuse export; exporting only Message cannot represent it. The current legacy
importer produces no authority and its rows remain LegacyAmbiguous. T23 physical
backup/restore and project export are unimplemented here and remain held; this
slice cannot claim their acceptance or authorize a lossy fallback.

Verification uses synthetic fixtures: original/rejection/retry, field conflicts,
legacy literal-display ambiguity, restart, callback rollback, committed and
rolled-back unknown outcomes, access, large text, independent project and delete
reuse. No activation, publication, merge or FULL acceptance is authorized.
