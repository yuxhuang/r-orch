# Atomic finish with independently retained results

## Status

Accepted for the authorized inactive foundation. Runtime activation remains held.

## Context

Finishing a supervised claim updates several entities. A caller catching a late failure must not accidentally commit a partial finish. Run cleanup must not prune results, and result identity bounds must precede writes.

## Decision

Expose FinishRead and FinishWrite through the storage port. Native SQLite encloses finish in a savepoint and rolls back every finish write on error. Memory and reference file adapters restore their pre-operation project state on error. Preserve existing claim, lineage, revision, usage-fill, retry-first-wins and rotation semantics.

Use the existing results table independently of run rows, preserve the first result after run recreation, and delete only run usage when deleting a run. Validate result identities at 65,536 UTF-8 bytes before full finish mutation. Keep exceptions and intent validation order from the corrected implementation.

## Alternatives and consequences

Independent entity updates allow partial completion and are rejected. Retaining result only in run JSON loses it during pruning and is rejected. No library or schema addition is needed: existing transaction, serialization and result primitives suffice. This adds inactive port methods and implementations, not daemon execution, restart/session authority or process wiring.

## Captured finish decisions

The inactive SQLite lifecycle stores the decision alongside the finish facts in version 3 of the checked spool record. A replay can compare captured criteria with current criteria before it commits the finish. Reconstructing the original decision from current settings alone loses that distinction. Historical records keep their existing read paths. Runtime adoption and downgrade qualification require separate verification.

## Coordinator replay identity

Use the existing held-launch request hash for the coordinator's logical start
request. Bind the task, agent and explicit-dispatch flag so a repeated key
cannot silently change those inputs. Keep the request key in the existing
receipt lookup and bind mutable task and agent records separately when preparing
a new start. Completion uses the version 3 finish spool described above.
