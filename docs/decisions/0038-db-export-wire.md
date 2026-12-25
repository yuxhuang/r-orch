# 0038. Define the inactive protocol 3 database export wire contract

- Status: accepted for the inactive wire codec
- Date: 2026-12-25

## Context

T23 needs a request for the export destination and a result that tells the owner what happened to the
archive and its temporary backup. [R80](../specs/2026-11-20-sqlite-storage.md#an-export-file) describes
the export, and [ADR 0037](0037-packed-archive-container.md) covers the archive's contents and format.
The request and settlement travel separately from the archive.

## Decision

- Define one closed `db.export` request with a single destination and no request key. R80 requires
  exclusive creation, so the request has no replacement option. The sender already has the destination,
  so the result carries no destination path.
- Preserve the absolute Unix path byte for byte. Use a JSON string for UTF-8 and the shared raw-byte
  form for other paths. Check the raw final component because path iteration can hide a trailing
  slash or dot. Preserve internal parent components for the destination opener.
- Carry the archive byte count and manifest digest with the publication and backup states.
  An unconfirmed publication is a result because an archive may be present and the owner needs its
  digest and the retained backup name. The [wire reference](../reference/protocol-3-db-export.md)
  lists the three accepted state pairs.
- Define the fixed privacy notice alongside the codec. Delivery before sending the request belongs to
  the client and CLI wiring.

## Consequences

The standalone codec remains inactive. The live operation catalogue and protocol negotiation are
unchanged. Before first use, test equivalent raw-path spellings and prove the result converter emits
only accepted state pairs, including retained-backup cases. Authorization, destination admission,
filesystem behavior and the export and import proofs are first-use work.

While the codec is disconnected, reverting the wire slice and this documentation removes the contract
without a data migration.
