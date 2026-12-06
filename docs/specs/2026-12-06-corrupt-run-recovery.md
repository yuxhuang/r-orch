# Corrupt run summary recovery

status: implemented; qualification in progress
owner: engine
date: 2026-12-06
plan: [implementation plan](../plans/2026-12-06-corrupt-run-recovery.md)

## Source

Issue #657 and the approved corrupt-summary recovery contract:

1. Keep direct run lookup and unfiltered operator history strict. Task-filtered execution reads may skip malformed summaries with a visible path-bearing warning. Propagate I/O errors distinctly. An unrelated malformed summary must allow independent explicit dispatch to proceed.
2. Preflight fallible history reads before committing queued cancellation. The reply must accurately report the persisted task state and any subsequent failure.
3. Provide an existing owner operation for reconciliation and cover restart. Release a current local reservation only after confirming that no active or finishing collector owns it and its valid local PID is observed dead. Recheck ownership before release. Preserve live, unknown and remote reservations under their existing ownership rules. Corruption and PID liveness confer no authority to signal.
4. Durably record the original run identity and unknown outcome in task feedback before releasing the reservation. Preserve JSON and JSONL byte-for-byte across repeated maintenance, tick, cancel and restart. Never synthesize missing summary fields. Retry stays a separate operation for failed or cancelled tasks.
5. Exercise both preserved socket regressions, dead and retained reservations, repeated recovery and restart using isolated Linux fixtures. Retain the existing preparation-cleanup failure coverage with meaningful failure injection.

## Requirements

| Id | Requirement | Source | Priority | Acceptance check; Linux |
|---|---|---|---|---|
| R1 | Execution reads skip only malformed summaries, warn with their paths, and propagate I/O failures; direct lookup and unfiltered history fail. Independent explicit dispatch proceeds. | 1 | must | file-run unit tests; daemon_corrupt_run_recovery |
| R2 | Cancellation reads history before committing; failures after cancellation report persisted state and the subsequent error. | 2 | must | daemon_corrupt_run_recovery |
| R3 | Maintenance with dispatch off, normal ticks and startup reconcile corrupt local summaries only after collector, current-entry and valid dead-PID checks. Live, unknown and remote ownership stays reserved; no signal is sent. | 3 | must | daemon_corrupt_run_recovery; engine recovery tests |
| R4 | Task feedback durably preserves the original run identity and unknown outcome before reservation release. Summary and event bytes remain unchanged, including repeated recovery/restart. Retry remains separate. | 4 | must | daemon_corrupt_run_recovery |
| R5 | Preparation cleanup still retains failed release obligations until storage recovers. | 5 | must | daemon_preparation_cleanup |

## Non-goals

Live incident cleanup, reconstructing summaries, changing retry transitions, dependencies, storage traits, schema or protocol.

## Constraints

Use existing file-backed ports and operations. No process signal is authorized by corrupt metadata. Execution snapshots can fall back to task-filtered history after a serialization failure; operator scans remain strict. No changes to stored run/event formats.

Security: existing local owner socket exposure and file permissions remain; existing input bounds apply. Diagnostics include the original parse path. Saved run identifiers in durable feedback are escaped for display. No diagnostic becomes a shell argument; no child environment changes.

## Verification environment

Synthetic Linux file-backed daemon projects, private test homes and scripted shell agents. Hosted Linux check/test qualify the reviewed merge. No real AI CLIs or live project state. No dashboard change.

## Open questions

None within this contract. Additional product paths or contract changes require a checkpoint.

## Verification

Preserved original reproduction: 0 passed, 2 failed before the repair. Linux focused socket suites: 10 corrupt-recovery tests and 2 preparation-cleanup tests passed. These cover independent dispatch, strict operator reads, truthful cancellation, dead/live/invalid PID and registered remote reservations, repeated recovery/restart, evidence preservation and startup I/O refusal. The engine suite also checks active/finishing collector and current-entry guards. Focused engine/infra and development fast results are recorded in the PR; hosted Linux check/test and independent code/security review remain required.
