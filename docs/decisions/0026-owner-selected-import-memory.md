# 0026. Owner-selected import memory ceiling

- Status: proposed. Records the binding owner memory and verification ruling of 2026-12-02;
  CLI/JSON details await independent contract dispositions. No implementation is attested.
- Date: 2026-12-02

## Context

The owner answered the launch-coverage and host-library questions (MD-1 and MD-2) with:

> Instead of a hard coded limit, allow user to set an upper limit in argument and default to 1GB

The owner's verification choice was:

> Enforce + test (Recommended)

The [storage spec, escalation 26](../specs/2026-11-20-sqlite-storage.md#escalation-26-owner-set-import-memory-ceiling-2026-12-02)
and [delivery plan](../plans/2026-11-20-sqlite-storage.md#escalation-26-owner-set-import-memory-ceiling-2026-12-02)
carry the full contract and verification obligations. This record adds the CLI/JSON and dropped-proof
decision to [ADR 0017](0017-sqlite-storage.md); it supersedes no accepted ADR. Prior ADRs, including
[ADR 0025](0025-import-access-times.md), retain their decisions. Only the fixed unconditional 1 GiB
memory terms and universal launch/library proof obligations of spec escalations 15, 19 and 25 are
amended. Neither an escalation-26 option nor an earlier allocator proof was adopted. Historical failed
attempts, measurements and blocked verdicts remain evidence of their original heads and criteria.

## Decision

The 2026-12-24 [packed-backup decision](0017-sqlite-storage.md#packed-backup-for-export-owner-2026-12-24)
supersedes only this ADR's export-import clauses. The export SQLite heap cap, its diagnostic tie
rule, the atomic/no-resume rule, T23's use of this budget and the export-specific proof
obligations below are historical. Archive import follows R113–R115 and R138. The selected limit,
default, diagnostics, resume and verification rules for legacy directory import still apply.

1. Propose `orch import --memory-limit-bytes <BYTES>` for import, dry run and resume. Omission selects
   1,073,741,824 bytes (1 GiB); keep the owner's `1GB` wording above. Accept one ASCII decimal integer
   in 1..9,223,372,036,854,775,807, with checked parsing/conversions. Invalid arguments exit 2 before
   destination access or scratch; there is no unlimited sentinel, truncation or silent increase.
   Resume may choose another limit and defaults afresh when omitted, without weakening source checks.
2. Enforce one shared selected budget in safe orch code before allocation or SQLite work, across
   SQLite heap, log admission, listing metadata, orch buffers/planner and concurrent reporting/cleanup.
   Existing input and metadata maxima remain independent. Export SQLite heap is capped by both
   268,435,456 bytes and the remaining shared budget; zero remainder refuses rather than disabling the
   cap. Greater selections never enlarge independent limits. Low valid selections promise safe refusal,
   not successful import. No unsafe code, FFI, custom VFS or lint relaxation is authorized.
3. Propose stable JSON `memory_budget` for selected-budget exhaustion. `limit` is the selected integer
   byte count; `observed` is a checked accounted required-byte decimal string or JSON `null` when
   overflow or opaque heap failure prevents a trustworthy count. It is never invented RSS. Fixed enum
   `mechanism` and `phase` fields distinguish the limiting work and this invocation's write boundary;
   a bounded escaped relative `path` is empty when no single source item exists. The spec defines the
   exhaustive field values, export-cap tie rule and diagnostic tests. Keep bounded private reporting
   and reserves inside the shared budget. Before destination table/row writes, exit 2 without logical
   mutation under R112. After writes, exit 1 with rollback and complete durable native units available
   to resume. Export import remains atomic, discards unpublished staging and has no resume (R115).
4. Retire universal pre-main/startup and per-glibc paper proofs; do not report them as passed. Require
   enforcement review and lower-limit mechanism/boundary tests plus measured whole-process peak RSS
   on the supported Linux image. The default release matrix remains 18 successful runs: three repeats
   × two fixture families × dry run/fresh write/retained resume, at most 1,073,741,824 RSS bytes and
   30 seconds, with the signed 48-key writing/resume exception of 60 seconds. Ordinary 4,063-frame
   replay and 4,216-frame resume must succeed at default. Keep hostile-source/export and large-project/
   large-export obligations. The spec/plan provide the complete pass/fail checks; this ADR supplies none
   of their results.

## Consequences

T21 implements native argument/budget/refusal behavior; T23 consumes it for export import. Keep the
order: reviewed contract, scoped implementation, independent code/security dispositions, frozen Linux
qualification evidence, existing acceptance chain. Neither this proposal nor the owner ruling qualifies
product enforcement or releases consumer, activation, live-copy or publication holds. Normal actual-merge
Linux CI and merge rules still apply. Escalation 17's safe built-ins, escalation 18's narrow sidecars,
escalation 25's read/heap/log protections and the 01:33 safety restrictions remain; there is no extra
snapshot scratch or source-write permission. Preserve escalation 21's authenticated source passes and
complete pre-writer destination admission, Q2 identity, and linear orch work with only SQLite's internal
B-tree costs exempt. Further policy changes return to the supervisor.
