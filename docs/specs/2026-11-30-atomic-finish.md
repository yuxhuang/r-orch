# Inactive atomic supervisor finish

status: approved
owner: backend engineering
date: 2026-11-30
plan: [Implementation plan](../plans/2026-11-30-atomic-finish.md)

## Source

The supervising extraction decision authorizes the following scope:

> 1. Extract two inactive foundations as normal drafts.
> 2. Qualify atomic finish across native and reference adapters. Prove late failure rolls back the full savepoint, retained results survive run removal, and invalid result identities fail before writes.
> 3. Keep transport, engine assembly and process activation outside this draft.

This specifies the already authorized foundation; it does not authorize runtime activation.

## Requirements

| Id | Requirement | Source | Priority | Acceptance check; Linux |
|---|---|---|---|---|
| R1 | Matching current claims atomically finish run, task, agent rotation, retry, totals and workspace intent. Other claims retain the donor refusal/run-only semantics. | 2 | must | `finish_matching_claim_commits_every_part_together`, `finish_judges_a_token_by_the_lease_then_by_the_claim` |
| R2 | A caught late failure restores all finish writes while the surrounding unit can continue. | 2 | must | `finish_caught_failure_restores_every_part`, `sqlite_finish_caught_failure_leaves_every_table_identical` |
| R3 | The first result survives run deletion and recreation, scoped to its project; usage disappears with the run. | 2 | must | `finish_run_deletion_reads_have_adapter_parity`, `finish_recreated_run_keeps_the_first_result` |
| R4 | Result run/task/goal identities are at most 65,536 UTF-8 bytes before full finish writes; preserve intent precedence and run-only/release-only exceptions. | 2 | must | six `finish_result_*` cases on each backend |
| R5 | The file daemon stays active. No runtime wiring, restart sessions, reservation, activation or new schema migration. | 3 | must | Review changed-file list and daemon wiring; Linux build |

## Non-goals

Daemon-owned write settlement, restart authority and clocks, reservation, transport, custody and activation. Existing full-set refusal and Bound/Local consistency remain obligations of their later slices. C3 query-plan/retained-history assessment stays at long-lived activation. No new dependency.

## Constraints and security

Existing public schema stores results independently of runs. Only the supervisor principal can finish. Project scoping applies to all reads. Usage and result text are bounded; result identities use byte limits. No socket, process, shell or new file-permission surface. Reference storage uses its existing persistence/atomic publication. Keep all private infrastructure and source-history records outside the repository.

## Verification environment

Synthetic fixtures only, native SQLite, reference file and memory adapters on Linux. Development fast plus targeted finish tests locally; required Linux CI check/test and independent reviews before landing. No real project, home or AI CLI access.

## Open questions

None within this foundation; downstream activation holds are unchanged.

## Verification

Pending implementation and exact-head Linux checks. The draft must retain failed checks and may not claim downstream acceptance.

## Checked finish-spool version 3

The JSON envelope contains `version` (3), `finish`, and `checksum`. The finish object pairs version 2 `facts` with a required `decision`. Its `origin` is `ordinary`, `explicit_override`, `criteria`, or `auto`. Criteria and auto decisions carry the ordered configuration and observation. The checksum is lowercase hexadecimal SHA-256 of the serialized finish object. The checked reader validates the decision against the facts, the project/run filename, the checksum, and any referenced error content. Versions 1 and 2 keep their existing read paths. The legacy entry point refuses version 3.

## Inactive coordinator start and finish

The Linux coordinator hashes the compact JSON array
`["run.start", task_id, agent_id, explicit]` with the existing held-launch
request hash. The request key selects the stored start receipt. The hash binds
the request fields for replay. Prompts are rendered from the bound task and
agent records when admitting a new start.

The coordinator submits captured completion criteria and their observation
through the existing version 3 finish-spool record. This slice uses the current
start receipt and finish record layouts. The file-backed daemon continues to
use its existing execution path.
