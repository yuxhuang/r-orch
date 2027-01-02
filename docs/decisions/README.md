# Decision records

Short records of choices that are costly to reverse or that others will later ask about. Adopted in
[0001](0001-plans-and-decision-records.md); the current process is [0004](0004-spec-driven-development.md).

## When to write one

- An irreversible or cross-cutting choice (storage layout, protocol, crate boundaries).
- Adopting or replacing a load-bearing dependency (see ARCHITECTURE §4.8).
- A change to an on-disk, CLI, `--json` or peer-protocol contract.
- Any change to `docs/TRAITS-FROZEN.md`.
- Dropping a requirement the project previously held.

Not needed: bug fixes, refactors inside one crate, routine dependency bumps. If in doubt, write five lines
rather than none.

## Format

File `NNNN-<slug>.md`. Keep it to about one page.

```markdown
# NNNN. Title

- Status: proposed | accepted | superseded by NNNN | rejected
- Date: YYYY-MM-DD

## Context
What forced the decision; the facts and constraints, with links.

## Decision
What we will do, in the active voice.

## Consequences
What gets easier, what gets harder, what must change as a result.
```

## Numbering and lifecycle

- Four digits, sequential, taken from the highest number on `main` plus one. If two PRs collide, the later one
  renumbers before merge.
- Never reuse or renumber a merged ADR.
- Do not rewrite an accepted ADR's decision. Supersede it with a new ADR and change the old status line to
  `superseded by NNNN`. Typo and link fixes are fine.
- Land the ADR in the same PR as the change it justifies, or before it.

## Index

| # | Title | Status |
|---|---|---|
| [0001](0001-plans-and-decision-records.md) | Plans and decision records | superseded by 0004 |
| [0002](0002-parity-is-no-longer-a-goal.md) | Parity with the TypeScript original is no longer a goal | superseded by 0009 |
| [0003](0003-tui-focus-viewer-and-clipboard-boundaries.md) | TUI focus, snapshot viewer and clipboard transport boundaries | accepted |
| [0004](0004-spec-driven-development.md) | Spec-driven development with bounded design loops | accepted |
| [0005](0005-file-mutations.md) | File-based update and patch: RFC 7396 via `json-patch` | accepted |
| [0006](0006-org-templates.md) | Versioned directory org templates and portable rule expansion | accepted; Decision ¶3 YAML-output sentence superseded by 0008 |
| [0007](0007-hand-written-yaml-output-emitter.md) | A hand-written emitter for `--yaml` output | proposed |
| [0008](0008-yaml-output-has-no-stream-form.md) | `--yaml` output has no stream form | accepted |
| [0009](0009-remove-parity-tooling.md) | Remove parity validation and tooling | accepted |
| [0011](0011-mcp-server.md) | A stdio MCP server in `orch-cli`, built on rmcp | accepted; decision 7 and the concurrent-sessions consequence superseded by 0012 |
| [0012](0012-daemon-owned-state.md) | One explicit project daemon owns state | accepted |
| [0013](0013-tiered-verification-gates.md) | Tiered verification gates with one folded suite run | accepted; named clauses of decisions 30 and 31 superseded by 0014, which also qualifies decisions 14, 15, 17 and 21; decisions 24 and 25 amended by 0022 |
| [0014](0014-gate-target-recovery-and-selection-coupling.md) | Gate targets change only after their writers have ceased; a selected `orch-cli` couples `orch-infra` | accepted; a partial successor of 0013: supersedes only named clauses of its decisions 30 and 31 and qualifies its decisions 14, 15, 17 and 21. The clauses of its decisions 32–38 that demand independently established cessation are overridden by the owner's decision recorded in 0015 (decision 41) |
| [0015](0015-cooperative-gate-target-recovery.md) | A use of a gate target is finished when the processes the gate started have exited under the cooperative lease | proposed. Decision 41 records the owner's decision of 2026-11-15 and is binding; decisions 42–47, the implementation contract, are proposed and would supersede named clauses of 0014 decisions 32–36 and 38 |
| [0016](0016-partial-gate-receipts.md) | Partial gate receipts verify diagnostics separately from qualification | proposed |
| [0017](0017-sqlite-storage.md) | SQLite is the only storage backend from release 1.1 | proposed. Decisions 1 to 6 and 14 restate the owner's binding decisions for the goal; the rest await the approval gate. On acceptance it supersedes named clauses of 0012 decisions 1, 8 and 9 and `docs/TRAITS-FROZEN.md` §2 |
| [0018](0018-fenced-lease-prototype.md) | Model fenced leases independently of the product | proposed. Records the throwaway experiment delivered in PR #108; product contracts follow the storage spec's approved AP11/AP12 answers |
| [0020](0020-storage-consumer-contracts.md) | Storage port v2 consumer contracts: pending messages, per-task run order and whole retry text | proposed. Adds to the port of 0017 decision 3 and applies its decisions 7 and 11 to the retry row; supersedes no accepted ADR |
| [0022](0022-adopt-cargo-nextest.md) | cargo-nextest, pinned to 0.9.152, is the one test runner of the gate and the ambient run | accepted. Amends 0013 decisions 24 (the owner's reversal of the 2026-11-17 deferral and the 5-run Linux bar) and 25 (the ambient command); replaces no other word of 0013 |
| [0023](0023-unit-of-work-on-the-writer-thread.md) | The unit of work stays on the writer's thread: Amendment 3 of the frozen port | accepted. Removes the `Send` bound from `UnitOfWork` and its six write traits (the owner's ruling of 2026-11-26); adds to 0017 decision 3 and 0020, supersedes no accepted ADR |
| [0024](0024-non-task-cursors.md) | Cursors of the eight families other than Task: inline, retained and by lookup | accepted. The owner's rulings of 2026-11-26 on option P, large anchors and inline expiry; amends the `Cursor` contract of 0017 decision 3 and of 0020 for the families other than Task; Task keeps issue 277 |
| [0025](0025-import-access-times.md) | Import preservation excludes access time | accepted |
| [0026](0026-owner-selected-import-memory.md) | Owner-selected import memory ceiling | proposed. Records the binding owner ruling of 2026-12-02; CLI/JSON details await independent dispositions; adds to 0017 and supersedes no accepted ADR |
| [0027](0027-yaml-construction-budgets.md) | Budget YAML value construction | proposed. Records the approved constructing-decoder contract and validation-order amendment; qualification pending; supersedes no accepted ADR |
| [0038](0038-db-export-wire.md) | Define the inactive protocol 3 database export wire contract | accepted for the inactive wire codec |
| [0039](0039-attention-expiry-deadlines.md) | Store separate deadlines for attention expiry queues | accepted for the inactive due-time adapter |
| [0041](0041-owner-confirmed-remote-removal.md) | The owner may confirm that a remote's closed runs ended | accepted |
| [0042](0042-project-git-identity-for-checked-merges.md) | A checked merge without a project Git identity is its own error kind | accepted |

`docs/reviews/` holds historical gate reviews from the early port-era work; new material does not go there.
