# Corrupt run summary recovery

status: implemented; qualification in progress
owner: engine
date: 2026-12-06
spec: [requirements](../specs/2026-12-06-corrupt-run-recovery.md)

## Goal

Independent work proceeds despite malformed history, and owner maintenance safely reconciles a dead local reservation without inventing a run outcome.

## Design

Keep strict direct/unfiltered history. Task-filtered file scans warn on serialization errors only. Execution snapshots first use the normal history scan; after corruption they use task-filtered reads without changing a frozen port. This fallback costs one scan per task only while history remains corrupt, and cannot recover orphan summaries whose task was deleted. When no tasks exist, an unmatched task-filtered validation scan still propagates I/O failures; valid orphan runs remain omitted. Preserve strict operator diagnostics so the owner can investigate the original files.

Reorder cancellation preflight before its task write. Annotate subsequent failures with persisted state. Use one corrupt-reservation recovery helper before generic mirror/crash handling, including startup and dispatch-off maintenance. Persist task cancellation with original run identity and unknown outcome before releasing a still-current dead local reservation. Never finish or save the corrupt run. Retain valid mirror and remote recovery policies.

## Tasks

| Id | Task | Covers | Scope | Depends on | Verify | PR |
|---|---|---|---|---|---|---|
| T1 | Preserve socket reproductions and write contract documents | R1–R5 | daemon tests; spec/plan/ADR | — | preserved failing tests | 1 |
| T2 | Implement filtered reads and cancellation ordering | R1,R2,R5 | infra run store; daemon ops; engine orchestrator | T1 | focused store and socket tests | 1 |
| T3 | Implement conservative corrupt-reservation reconciliation | R3,R4 | engine orchestrator; daemon tests | T2 | dead/live/unknown/remote, restart and byte preservation | 1 |
| T4 | Update operator guidance and changelog; freeze for reviews | R1–R5 | RUNBOOK; changelog fragment | T3 | fmt, focused tests, independent code/security reviews, hosted Linux check/test | 1 |

## Status

T1–T3 implemented. The approved startup integration uses execution history for the final run scan before READY; other startup store scans remain strict. Both original regressions and the extended socket cases pass (11 corrupt recovery, 2 preparation cleanup). T4 documentation updated; focused engine/infra, fast checks and independent code/security review precede publication qualification. Earlier failures and fixture corrections remain in the private receipts; no success is inferred from them.

## Test plan

Use the isolated Linux daemon harness and fake shell agents. Cover independent agents/scopes, queued cancel preflight, post-commit errors, dead/live/unknown reservations, no signalling, repeated maintenance/ticks/restart and exact evidence bytes. Replace malformed-summary preparation-release injection with a real I/O failure, so those tests still exercise retained obligations. Run focused engine and infra suites and development fast checks; hosted Linux CI is the publication gate.

## Rollback / compatibility

No new data format, schema, trait or dependency. Previous binaries can read the task feedback and existing state. Original malformed summary and event bytes stay untouched. Operator lookup remains strict. Live incident cleanup is owner-only.

## Docs to update

This spec and plan, ADR 0028, RUNBOOK and issue-657 changelog fragment. No wider documentation edits authorized.
