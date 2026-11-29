# Fenced lease prototype implementation plan

status: done
owner: senior engineer
date: 2026-11-20
spec: [experiment spec](../specs/2026-11-20-fenced-lease-prototype.md)

## Goal and design

Produce executable evidence for entry step E, outside all product crates. One standalone
Cargo workspace under `prototypes/fenced-lease/` uses the library recommendation
rusqlite 0.41.1, bundled SQLite and its online backup API. Dependencies are declared in
that workspace's dependency table, never the product workspace. No application imports it.

The schema and database operations live in `src/lib.rs` and `src/schema.sql`;
`src/holder.rs` models holder deadlines; `src/tests.rs` exercises concurrent connections,
transaction rollback, and deterministic virtual elapsed/wall clocks. No new clock library
is needed because no real clock is read. `docs/fenced-lease-prototype.md` is the report.
[ADR 0018](../decisions/0018-fenced-lease-prototype.md) records experimental choices.

Only current attached leases accept writes. Restart creates a new session and marks all
leases recovering, reserving both task and agent until a monotonic 120 s grace deadline.
Reattachment proves the existing run token and returns the new session token; it does not
create a run or an attempt. Restore instead invalidates all old leases and selects a new
lineage; counters are repaired to at least restored run/lease maxima before new claims.

## Tasks

| Id | Task | Covers | Scope | Depends on | Verify | PR |
|---|---|---|---|---|---|---|
| T1 | Write experiment spec, plan and proposed ADR before code | R1–R7 | named docs | — | source/acceptance trace | this PR |
| T2 | Test constraints and claim transaction, including every rollback point | R1,R2 | prototypes/fenced-lease | T1 | standalone cargo test | this PR |
| T3 | Model holder, restart and restore; test counterexamples and corrections | R3–R6 | prototypes/fenced-lease | T2 | standalone cargo test | this PR |
| T4 | Record results, dependency check, limitations and spec corrections | R1–R7 | docs/fenced-lease-prototype.md | T3 | fmt, clippy, deny, fast after commit, pr before PR | this PR |

## Execution and review focus

- [x] Author design documents before implementation; build only the explicitly requested spike.
- [x] Write behavioral tests first; verify missing behavior, implement, then rerun.
- [x] Cover stale result/renewal, same-agent different-task race, rollback at every write,
  exact expiry/grace boundaries, delayed acknowledgement and counter overflow.
- [x] Compare snapshot counterexample to corrected lineage fencing; do not label numeric
  epochs globally unique when only the compound identity is unique.
- [x] Commit, run development fast and report failures and limitations; the owner accepted
  GitHub Linux check/test in place of the unrun final repository PR tier for this
  standalone experiment (see [delivery disposition](#delivery-disposition)).

## Review correction round

F1 adds the proven-terminated-holder restore precondition, not product enforcement.
F2/F3 add two tests and reuse the session label across restore; M1 and M10 must fail
under mutation. F4 exposes the 90 s whole-system-sleep consequence for owner choice.
The prototype-only input at `0d5e91d` supplies 21/21 macOS cases and development
fast (7,568 passed, 0 failed, 7 ignored). Identical prototype bytes need no replay
without a reason. The original next step was integrated-docs qualification, one
independent review and Linux CI; the final disposition is recorded below. Historical
failures remain in the [experiment report](../fenced-lease-prototype.md#repository-delivery-status).

## Delivery disposition

[PR #108](https://github.com/yuxhuang/r-orch/pull/108) delivered T1–T4 at head
`e934ca22980c018420483071a7a7bbb1553e3018`. The owner merged it as
`70c182620f41abd00ab88bb53f5e5d57d7a2f5e8` on 2026-11-22 at 06:48:49 UTC.
The PR's final testing record states:

- The repository PR tier was **not run** on that head. For this standalone experiment,
  the owner accepted successful GitHub Linux `check` and `test` jobs in its place.
  [Run 44992449892](https://github.com/yuxhuang/r-orch/actions/runs/44992449892)
  passed both jobs; `changes` passed and `ambient` was skipped. Root CI excluded
  the standalone prototype, so this is not a Linux prototype-test result.
- All seven prototype files matched independently code-reviewed `ec175420`.
  The independent code reviewer passed 21 prototype tests, formatting, Clippy and
  dependency checks on macOS. Security review passed on the integrated head,
  including two additional macOS probes. Integrated documentation resolved the
  code review's scoping and editorial notes; product regressions remain in issue #110.
- Development fast at predecessor `0d5e91d` passed 7,568 tests with 7 ignored.
  Earlier admission attempts exited 137 and 75; fast at `ec17542` had 7,539 passed,
  4 failed and 7 ignored. The later pass does not establish the earlier failures' cause.
  No successful final-head local PR-tier run is claimed.

This completes the prototype documentation and delivery only. The product regressions
and real Linux suspend/resume and restore-termination checks in
[issue #110](https://github.com/yuxhuang/r-orch/issues/110) stay open. The prototype
uses injected elapsed time; its 90 s self-deadline is not the co-located 1.1 policy
approved in AP12. AP11 approves compound lineage/counter fencing, not global numeric
no-reuse. See the storage spec's [approved answers](../specs/2026-11-20-sqlite-storage.md#owners-answers).
Original measurements, failures and experiment limitations remain historical evidence.

## Rollback and documentation

Delete the experiment directory and documents to remove it. Existing data, peers, CLI,
product manifests and runtime behavior stay as on main. README/RUNBOOK/ARCHITECTURE/
CHANGELOG need no changes because no product behavior changes. Future product code is
governed by the accepted storage spec and current owner direction; this experiment
does not itself authorize a product contract.
