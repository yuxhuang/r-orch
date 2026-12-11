# Outbound rejection identity implementation plan

status: active
date: 2026-12-10
spec: [Durable outbound rejection identity](../specs/2026-12-10-outbound-rejection-identity.md)
decision: [ADR 0032](../decisions/0032-outbound-rejection-identity.md)

Produce the durable B1 storage contract on the refused development baseline.
Linux private inactive only; no new dependencies, domain/wire edits or publication.

The checked items describe work on the private source baseline.

- [x] Record contract, forward migration, absent backfill, rollback and consumer boundary before code.
- [x] Add synthetic native regression first; preserve its initial failure.
- [x] Add typed default-refusing core methods and identity match enum.
- [x] Add the outbound identity migration and native transactional producer/snapshot methods.
  Catching an operation error must not leave the created message or counter.
- [x] Exercise original rejection retry, genuine field conflicts, old rows,
  restart, unknown outcomes, atomic rollback, access, large blobs and delete/reuse.
- [x] Format and focused checks, then appropriate development fast check.
- [ ] Freeze complete bundle, exact head/tree/digest, reversible delta and command
  records. Hand off to existing code/security/admission tasks without releasing holds.

Files: orch-core/src/store.rs and store/outbound.rs; sqlite/migrations.rs and
migrations/011_outbound_identity.sql; sqlite/storage/outbound.rs and its tests;
sqlite/storage/mod.rs and view.rs. Existing message key helper may be made
crate-SQLite-visible without changing its bytes or behavior.

Review focus: commitment framing and optional distinctions; identity/state atomicity
including caught errors; no identity invention for legacy/import; project/principal
isolation; preservation across diagnostics and deletion. DB-copy tests are not
physical T23 restore or export acceptance. Final plan status records actual checks.

## Verification status

Storage consumption remains blocked pending written admission. Run the focused
outbound storage, schema and migration tests and the fast gate on the frozen S1
code head. The private source results are recorded with that source.
