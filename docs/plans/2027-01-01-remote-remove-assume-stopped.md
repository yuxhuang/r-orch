# Owner-confirmed removal of a remote

status: approved
owner: senior engineer
date: 2027-01-01
spec: [../specs/2027-01-01-remote-remove-assume-stopped.md](../specs/2027-01-01-remote-remove-assume-stopped.md)

## Goal
The owner can remove a remote whose runs are all closed although orch could not check that they ended.

## Non-goals
See the spec.

## Context
The joined daemon refuses a removal while any stored run of the alias has no confirmed end, and nothing stored
confirms one, so such a remote stayed for good (#1573). Decision:
[0041](../decisions/0041-owner-confirmed-remote-removal.md).

## Design
The alias history says of each run whether it is open (`orch-infra`). The removal job keeps the open ones and,
unless the request assumes them stopped, the closed ones too (`orch-engine`). The flag travels with the request
from `orch remote remove --assume-stopped` through `RemoteRemoveArgs` to that one line. It is never stored.

Rejected: a column for confirmed ends (needs a migration, not decided); naming each run in the request (the
owner's decision excludes it).

## Tasks

| Id | Task | Covers | Scope (paths) | Depends on | Verify |
|---|---|---|---|---|---|
| T1 | Wire field and CLI flag | R1, R7 | `crates/orch-proto`, `crates/orch-cli` | — | crate tests |
| T2 | Open and closed runs; the removal decision | R2 to R6 | `crates/orch-infra`, `crates/orch-engine`, `crates/orch-daemon` | T1 | crate tests |
| T4 | The file daemon refuses the field | R8 | `crates/orch-daemon`, `crates/orch-cli` | T1 | crate tests |
| T3 | Manual, RUNBOOK, changelog fragments | R7 | `docs` | T2, T4 | `cargo xtask changelog check` |

## Status

| Item | State |
|---|---|
| T1 to T3 | implemented, in the inactive joined daemon |
| T4 | implemented, in the file daemon |

## Test plan
The spec's checks, the existing removal and alias-history tests, workspace clippy, and the Linux CI jobs.

## Rollback / compatibility
No data changes. Reverting the commit removes the flag. An older daemon refuses a request that carries it.

## Docs to update
Manual chapters 11 and 14, RUNBOOK, changelog fragments, ADR 0041.

## Open questions
- How the owner sees runs past the 64 KiB message limit.
