# 0035: Persist stranded lease findings as typed attention

## Status

Accepted for inactive storage. This supplements [ADR 0019](0019-sqlite-storage-attention.md).
The [expiry spec](../specs/2026-11-20-sqlite-storage.md#lease-expiry-contract) governs
integration and activation.

## Context

A lease release can leave a Task in progress or the Run's Agent busy. The owner
needs a finding that survives lease removal and can be read and acknowledged
through the existing attention queue.

## Decision

Add the project-scoped `stranded_lease` warning with a Run subject and the title
“A released lease left stranded work”. Typed facts carry the Run and Task IDs
(1–128 checked ASCII bytes each), a 32-byte lowercase hexadecimal lineage, a
positive epoch through SQLite's signed integer maximum, and the
`task_in_progress` and `agent_busy` flags. At least one flag must be true.
The largest compact facts record is 416 bytes within the existing 512-byte
limit. The preserved Run identifies the Agent.

Keep one open row per project, kind and Run subject. Reopening returns the
original row with its original facts, including after acknowledgement. Owner
acknowledgement records consumption and leaves the warning open. Resolved-row
retention leaves it in place. Resolution would require separate authority.
R81 reserves resolution on acknowledgement for the separate
`retry_diagnostic_deleted` kind.

## Consequences

When the expiry writer is integrated, verify the returned finding's project,
kind, Run, Task, lineage, epoch and both flags before linking its ID. A mismatch
refuses the step and rolls back staged release and effects. Release, effects,
finding and expiry evidence must commit in one transaction. Storage reopen
evidence covers the finding's lifecycle; the
[expiry plan](../plans/2026-11-20-sqlite-storage.md#lease-expiry-qualification)
requires a separate integrated rollback and process-cut proof.
