# Offline import fixed points

The owner ruling of 5 December 2026 permits one locked invocation to rely on
values it has already read or committed. A new invocation starts cold.
Persistent detectable faults prevent completion; a fault that clears may be
observed later or may not be observed.

Recovery validates the full retained prefix on entry, after native-entity work,
at the state-loop boundary before events and attachments, and in the final
transaction. Between those points it advances from confirmed commit receipts.
A failed or unknown attempt invalidates its session; it cannot resume warm.
Task staging checks its first observed prefix, binds subsequent stages to the
same immutable input and storage owner, and performs strict hydration at seal.
Standalone importer helpers continue to check cold.

Whole-state source hashes run at fixed points. Between groups the source checks
retain directory/file identity and size, and each loaded entity still matches
its authenticated source hash. State lookup and group loading use charged radix
catalogues instead of searching the plan or source list for each row. The state
plan digest streams the existing JSON tuple, preserving persisted digests.

Before initial completion, every native value is compared with the authenticated
source or deterministic recovery target; events and attachments are rechecked.
The final transaction checks native hydration, blob references, retries, events,
attachments, the state checkpoint and inventories, plus SQLite `quick_check` and
`foreign_key_check`. Current-schema completed pointer repair uses a read-only snapshot and the
same logical/integrity check, without replaying legacy files or migrations.

Session and index reservations use the selected invocation budget. Import writer
and completed-snapshot connections use that same budget. Development work
counters retain no source data and do not influence acceptance or publication.

## Memory-limit compatibility

For the previously measured case A, the parent reported dry-run success and then refused the full import after writes began. E77 conditionally accepts the earlier refusal in that case: “dry run and import now refuse together, before writes, when the selected memory limit cannot hold the import”. At other measured limits both versions can still report dry-run success and refuse the full import after writes begin. The composed candidate still needs compatibility verification.

An import within about 6 MiB of the selected limit, including the default 1 GiB, may now need a larger `--memory-limit-bytes` than the previous importer. Resume with a larger limit if the importer refuses. The allowance is bounded by the actual live size of the config rows plus the retained state plan. The selected limit, source ceilings and live-byte accounting still apply. Earlier release of those allocations is tracked separately in [issue #660](https://github.com/yuxhuang/r-orch/issues/660).

These case-specific statements qualify earlier default-success wording. The default
remains 1,073,741,824 bytes; default-limit compatibility is subject to the same
actual-live-size allowance as any selected limit. No universal dry/full parity or
success for every input within the source ceilings is promised.

## Resuming after a refused import (E84)

The owner accepted a measured resume regression on 6 December 2026 (E84, option
1; repair is deferred past PR-1). A fresh import and a resume after a refusal
need different amounts of memory. A resume can need a larger
`--memory-limit-bytes` than the fresh import that was refused needed, and
larger than the previous importer needed to resume. Fresh imports stay within
the E80 allowance. Measured by the private resume trials on the revisions
b2f827a1 and 52f98e3c; this document does not claim the same figures on later
heads, and a larger gap there goes back to the owner:

| Unfinished import after a refusal | Previous importer, least limit (bytes) | b2f827a1 and 52f98e3c, least limit (bytes) |
|---|---:|---:|
| about 1 MiB task document, excluding comb55k (four shapes) | 809,422,003 to 1,010,711,758 | 1,114,944,820 to 1,114,948,481 |
| comb55k | 1,072,063,430 | 1,176,105,584 |
| run0 or run200 with state and config | 759,789,252 | 52f98e3c: 1,074,781,390 and 1,074,991,233 (b2f827a1: 759,789,252) |

The default is 1,073,741,824 bytes, so a resume at the default can be refused
for these shapes; resume with a larger `--memory-limit-bytes`. comb55k needed
1,176,105,584 bytes (1.095 GiB); a single figure of about 1.115 GB understates
it. All 44 measured recovery states completed with a marker and passed
integrity checks at 2 GiB. Charging the destination catalogues and the source parse window
sequentially, where their lifetimes are sequential, is the deferred repair.

## Supported schema-10 destinations (E94)

The supported resume input is a destination created with corrected migration
010, `010_import_position_indexes.sql`, which installs all eight indexes on
`(project_id, position)` before importing rows:

- `tasks_by_position`
- `runs_by_position`
- `agents_by_position`
- `teams_by_position`
- `context_entries_by_position`
- `project_config_by_position`
- `templates_by_position`
- `goals_by_position`

The unreleased pre-index form of migration 010 also reports schema 10 with a
migration ledger of 1–10. The binary still admits an incomplete destination
created by that build: its schema admission checks the version and ledger,
not the full index set, and migration does not rerun 010 at version 10. That
destination is unsupported for resume; admission does not establish support
or the corrected indexed-work bound. E94 (signed 7 December 2026, option 1)
retires that private generation from supported resume inputs. There is no
compatibility repair and no new refusal.

Preserve the original private fixtures as historical evidence. Recreate
synthetic prefixes separately using corrected migration 010, then verify both
fresh and reopened paths. Earlier E54/E89 and six-family fresh/resume evidence
must be rebound to the final composition; documentation supplies no such
qualification.

For an operator's unsupported pre-index destination, remove the destination,
its matching project record under the data home, and the import-created
source-root `.orch-project` pointer if present, then import again. Follow the
manual E89 steps below even though this schema-10 case has no schema refusal
to name those paths. Keep the source `.orchestry/` and original project files.

## Destination schema refusal

The owner ruling of 6 December 2026 (E83) requires `orch import`, including
`--dry-run` and `--resume`, to refuse an existing destination whose schema is
not the current binary's schema, whether the import is finished or unfinished.
Check under the import lock, before any write or pointer publication. The
refusal exits 2, changes nothing (apart from the SQLite `-wal` and `-shm`
sidecars that opening a database can create, which escalation 18 permits) and
tells the owner what to delete before importing again from the untouched
source.

Recovery (E89, signed 6 December 2026, option 1). "The import destination" in
the E83 ruling means everything the import itself created. Remove these, and
nothing else, then run the import again:

1. the import destination named in the refusal;
2. its project record under the data home (`<data home>/projects/<hash>`, a
   file; the refusal names the exact path), because it still names the removed
   destination and the importer will not retarget it;
3. the import-created `.orch-project` pointer in the source root, if present.
   A finished import leaves one; an unfinished import has none, and the refusal
   names the pointer only when it exists.

Keep the source `.orchestry/` directory and the original project files; this
recovery never deletes or alters them. The cleanup is manual: the importer
does not remove the existing destination, its record or pointer. Removing the
destination alone does not recover, because the record and the pointer each
refuse the next import. Measured on genuine
schema-9 destinations (private matrix, composed importer, source unchanged in
every case):

| Import state | Removed before importing again | Exit | Reason |
|---|---|---:|---|
| finished | destination | 2 | `project record is invalid; refusing to retarget it` |
| finished | destination, record | 2 | `source already has a pointer or an invalid pointer entry` |
| finished | destination, pointer | 2 | `project record is invalid; refusing to retarget it` |
| finished | destination, record, pointer | 0 | `import complete` |
| unfinished | destination | 2 | `project record is invalid; refusing to retarget it` |
| unfinished | destination, record | 0 | `import complete` |
| unfinished | destination, pointer (none exists) | 2 | `project record is invalid; refusing to retarget it` |
| unfinished | destination, record, pointer (none exists) | 0 | `import complete` |

This recovery adds no rule. The identity guards that refuse to retarget an
unreadable project record and to import over an existing source pointer stay
as they are; a record or pointer whose destination is gone is not treated as
absent.

There is no predecessor migration-and-resume path or completed-predecessor
pointer repair. Schema 9 was never released. Migration 010 is for fresh
import destinations only; the bans on a pre-migration database copy and index
construction over populated tables on the import path remain in force.
Supported current-schema unfinished resume and completed replay, including
missing-pointer repair, retain their existing checks. Schema 10 alone does not
establish the corrected index set; the E94 support limit above applies.

This is the signed contract; the recovery matrix above is its measured evidence
and the implementation qualification stays open: exercise the
real importer on synthetic schema-9 finished and unfinished destinations in
ordinary import, dry-run and resume modes; prove refusal without mutation or
pointer publication and an unchanged source. Also prove current-schema resume
and completed replay. Documentation alone supplies none of those results.
