# 0025. Import preservation excludes access time

- Status: accepted
- Date: 2026-11-28

## Context

The destination snapshot assertion in issue #563 observed an access-time change alone.
Ordinary reads can advance access time without changing bytes or write metadata. Source
preservation checks already exclude access time. The owner chose "Access time not guaranteed"
on 2026-11-28 and released the repair without a further attribution run.

## Decision

A refused or dry-run `orch import`, including `--resume`, preserves destination bytes,
entries, sizes, modes, ownership, device and inode identity, link counts, and modification
and change times. Neither source nor destination access time is guaranteed. No timestamp
is restored to make a preservation check pass. This also applies to a refused destination
that is itself a symbolic link.

The [storage spec](../specs/2026-11-20-sqlite-storage.md),
[plan](../plans/2026-11-20-sqlite-storage.md) and
[compatibility checks](../internal/import-reader-compatibility.md) carry this rule.

## Consequences

Tests exclude access time from preservation comparisons and keep every other field and
byte check. Their observer retains `O_NOATIME`. Importer behavior and refusal decisions
are unchanged. This decision explains why an access-time-only difference is allowed;
it does not identify the historical reader or establish the cause of any failure whose
assertion was not captured, including the earlier `x_v4` failures in issue #563.
