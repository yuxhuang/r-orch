# Land the checked workspace in slices

status: active
owner: backend-eng
date: 2026-12-10
spec: none: no behaviour a user or operator will notice changes. The requirements are R145 (2), (4) and (7), R118 and R106 of the [SQLite storage spec](../specs/2026-11-20-sqlite-storage.md), "Claiming, filling and removing a task's directory"; nothing here adds or edits a row.

## Goal

The T12 checked workspace (the task-aware workspace manager that claims, fills and removes a task's directory under
R145, with no caller yet) reaches `main` as reviewable PRs, each green and each leaving every existing caller
unchanged, each landing on the squash of the one before, instead of one 12-file, +5,768/-43 change of about 5,800
lines. The first slice settles the one frozen-surface change the whole stack depends on. This plan has two slices.
The supervisor decided on 2026-12-10 that the second is one integrated PR, not cut further (see "Decision for the
remainder"), and it is not built until the first has landed.

## Non-goals

No caller, activation or first use of the workspace code, no change to the daemon, `orch-engine`, `orch-peer`, the
wire or the schema, and no change to any requirement, hold or condition of T12.

## Context

The frozen candidate is one commit on `main` at `cc6d7ffb` (four reviewed inputs stacked on the #719 squash). The
supervisor declined to sign its publication on 2026-12-10 for two reasons: it extends `ExitSignal`, a type listed in
`docs/TRAITS-FROZEN.md` (§4) with no ADR, and AGENTS.md asks that a PR over about 5,000 changed lines be split or
that the plan explain why it cannot. The owner accepted the `ExitSignal` extension on the condition of an ADR
([ADR 0030](../decisions/0030-exit-signal-owner-only-group-signal.md)). This plan is the answer to the size rule.

## Design

The split follows what depends on what, so that each slice builds and passes alone.

- **A. Owner-only signalling (this PR).** The `ExitSignal` ownership surface in `orch-core` and the system process
  managers' owner in `orch-infra` (`supervise`, `deliver_group`), their five tests, ADR 0030, the `TRAITS-FROZEN.md` and
  `ARCHITECTURE.md` entries, this plan and a changelog fragment. Existing methods are unchanged and `kill` stays
  pid-keyed. Production does use part of the new surface: `SystemProcessManager` and `SnapshotEnvProcessManager` create every
  child they spawn, ordinary children included, with `owned_channel` and reap it through `supervise`. What has no
  production caller is the request side, `signal_group` and `state`, and no workspace caller is touched.
  `group_empty`, the group-drain check that settlement needs beside an affirmed exit, belongs to the consumer and is
  not in this slice: with no caller it would be dead code. A `Delivered` answer starts a stop and never settles it
  (ADR 0030, decision 7).
- **B. The checked workspace (the remainder).** Everything else in the candidate: `checked.rs` and `checked_tests.rs`,
  `owned_refs.rs`, the `GitWorkspaceManager` wiring, the confined directory's mount-refusing open, `merge_back_at`,
  the test process manager that serves owner requests, `group_empty`, and the two registration rows. It consumes A
  (`state`, `signal_group`, `owned_channel`, `is_affirmed`).

**The owned-references-only attempt failed.** The first idea was a three-PR train: this slice, then `owned_refs.rs`
alone, then `checked.rs` and the rest. It was tried and does not build. `owned_refs.rs` has no non-test caller
outside `checked.rs`, so with only it added to the tree, `cargo clippy --offline --locked -p orch-infra --lib --tests
-- -D warnings` stopped with three errors in the library (`check_branch`, `find_ref` and `refusal` are never used) and
17 errors in the library tests (nine calls to `merge_back_for_task` and eight to `changed_files_for_task`, methods
that exist only with the checked workspace). 471 of its 643 lines are those tests. The attempt was recorded on the
base commit before this slice existed; neither failure involves `ExitSignal`, and the same failure was confirmed
with this slice underneath (the output is kept in the private task receipt, not in the repository). Making it build
would need either `allow(dead_code)` lines and removed tests that are not in the reviewed bytes, or the checked
workspace itself.

**Decision for the remainder (supervisor, 2026-12-10).** The remainder is one integrated slice B of 5,405 changed
lines, about 8% over the 5,000 limit of AGENTS.md, and it is not cut further. This is the plan's explanation of the
size exception that AGENTS.md allows: `owned_refs.rs` and `checked.rs` share one module, one test process manager and
one custody model, which is why the four reviewed inputs were stacked into one candidate. B's types are consumed
only by the checked workspace and its tests, so cutting B any other way leaves dead code and tests that do not build,
or adds lines that are not in the reviewed bytes, and either needs a new review and a new qualification of bytes that
have both passed. The alternative, a different split that builds on each actual predecessor squash, was not chosen;
the least harmful such cut, production against tests, was only estimated by line count and has not been built,
reviewed or registered. B stays unbuilt and unpublished until A has landed, and then needs its own freeze on the
actual squash of A and a green `main`, a fresh stock fast run, independent correctness and security reviews, and its
own signed request. If the frozen B is materially over 5,405 lines, its request says why. The earlier three-slice
plan (A, `owned_refs.rs`, then the rest) is retired.

**Extraction ledger.** Each of the 12 paths of the frozen candidate (`5ff805f9`, tree `952aee53`) is in exactly one
slice, except `process/manager.rs`, which is split by hunk. Lines are added/removed against `cc6d7ffb`. **The table is
the original extraction baseline:** the A column is the candidate's A portion exactly (406 code and test lines), and B
is the rest of the candidate. It is not this PR's size. This PR carries the same runtime and test lines plus 48 added
doc-comment lines in `orch-core/src/process.rs` that state the contract exactly (`process.rs` +297/-2, `manager.rs`
+138/-17, 454 Rust lines), and the `///` lines are the only difference between this PR's `process.rs` and the
candidate's.

| Path | A | B |
|---|---|---|
| `orch-core/src/process.rs` | +249/-2 (whole) | |
| `orch-infra/src/process/manager.rs` | +138/-17 | +54 (`group_empty` and its test: two hunks) |
| `orch-infra/src/data_dir/confined.rs` | | +153 |
| `orch-infra/src/workspace/checked.rs` | | +1,882 |
| `orch-infra/src/workspace/checked_tests.rs` | | +2,375 |
| `orch-infra/src/workspace/manager.rs` | | +84 |
| `orch-infra/src/workspace/merge.rs` | | +8/-2 |
| `orch-infra/src/workspace/mod.rs` | | +1 |
| `orch-infra/src/workspace/owned_refs.rs` | | +643 (whole) |
| `orch-infra/src/workspace/test_support.rs` | | +168/-22 |
| `orch-infra/tests/spawn_gate.rs` | | +5 |
| `xtask/tests/nextest_isolation.rs` | | +8 |
| Docs and fragment | ADR 0030, TRAITS-FROZEN, ARCHITECTURE, this plan, one fragment | its own fragment and notes |
| **Changed code and test lines** | **406** | **5,405** |

The columns add to 5,811, the candidate's +5,768/-43.

## Tasks

| Id | Task | Covers | Scope (paths) | Depends on | Verify | PR |
|---|---|---|---|---|---|---|
| T1 | ADR 0030, frozen-trait and architecture entries, this plan; owner-only `ExitSignal` surface and the system manager's owner | R145 (7) | `crates/orch-core/src/process.rs`, `crates/orch-infra/src/process/manager.rs`, `docs/**` | none | `cargo nextest run -p orch-core -p orch-infra -E 'test(process)'` | A |
| T2 | The checked workspace, inactive, with its tests and registration rows | R145 (2), (3), (4), (7), R118 | `crates/orch-infra/src/workspace/`, `crates/orch-infra/src/data_dir/confined.rs`, `crates/orch-infra/src/process/manager.rs` (`group_empty`), `crates/orch-infra/tests/spawn_gate.rs`, `xtask/tests/nextest_isolation.rs` | T1 | `cargo nextest run -p orch-infra -E 'test(workspace::) \| test(data_dir::confined) \| test(process::manager)'` | B |

## Status

| Item | State |
|---|---|
| T1 | implemented; verified on Linux (local fast on the exact head); unpublished; hosted Linux `check` and `test` on the actual merge pending |
| T2 | held: frozen in the candidate; the integrated remainder is selected (decision of 2026-12-10); to be rebuilt on the squash of T1 and a green `main` after T1 lands, with its own qualification and reviews |

## Test plan

Each slice runs the fast gate locally on Linux, which is development evidence and never merge evidence, and is
qualified by the hosted Linux `check` and `test` jobs on the actual merge: a merge commit whose first parent is the
current `main` tip and whose tree is the expected squash tree, with a `CLEAN` merge state. A runs the
unit tests of the new surface (the evidence states, the owner's decision after a request was made, a request to an
absent or dropped owner, the real process group signalled only while unreaped, and a finished handle never reported
as signalled). B runs the checked workspace's suite. B is rebuilt on A's squash and its patch is compared with the
reviewed bytes.

## Rollback / compatibility

Each slice is additive; reverting a PR removes only its own files and hunks. Slice A is not inert: it changes how both
system process managers reap every child they spawn (one more `select` arm and one unbounded channel per child), and
reverting it restores the earlier reaper. No caller requests a signal. `.orchestry` data, peers and the wire do not
change.

## Docs to update

ADR 0030, `docs/TRAITS-FROZEN.md` (§4) and `docs/ARCHITECTURE.md` (§5.5) in slice A; a changelog fragment in each
slice.

## Open questions

- None on the split: B is one integrated slice (see "Decision for the remainder"). B and every later slice stay held
  until A has landed.
- Before the first consumer requests a signal: a deterministic test that the supervisor reaps first when its wait and
  a queued request are ready together (it is covered by source order here, not by a test); a bounded, trusted
  submission path, because requests are unbounded and a timed-out pending answer leaves its request queued; and
  a fixture that does not resolve `sh` and `sleep` from the ambient `PATH`.
