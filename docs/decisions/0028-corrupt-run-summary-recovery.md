# 0028: Preserve corrupt run evidence while recovering dead reservations

## Status

Accepted and implemented, 2026-12-06; review and hosted qualification pending.

## Context

Issue #657 exposed an empty run summary that prevented unrelated dispatch and stranded a local reservation. Cancellation could commit its task state before failing on history, yielding a misleading reply. A saved PID or a parse error cannot establish process identity.

## Decision

Direct lookup and unfiltered operator history stay strict. Task-filtered execution reads may skip serialization failures with visible path-bearing warnings, while I/O errors propagate. Preflight cancellation history before committing and disclose persisted state on subsequent failure.

Maintenance and startup may release only a current local reservation with no active/finishing collector and a valid local PID observed dead, rechecking ownership before release. Before release, persist task feedback identifying the original run and unknown outcome. Preserve malformed summaries and their event logs byte-for-byte. Keep live/unknown and remote reservations under existing ownership rules. Never infer signal authority or missing summary fields; retry remains separate.

## Consequences

Independent dispatch can proceed, diagnostics remain actionable, and dead reservations can recover through existing maintenance. Corrupt evidence requires owner investigation; this change does not repair it. Execution snapshot fallback uses existing task-filtered ports without a trait change and is more expensive while history remains corrupt. Additional contracts or product paths require a new decision.
