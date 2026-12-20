# 0033. Observe silent Codex usage through the Adapter port

- Status: proposed
- Date: 2026-12-20

## Context

The Codex adapter drops `thread.started` and `turn.started`. When a start
is the only report of a count or model, the local observer can publish a
missing or stale value at EOF. Synthetic inputs establish the gap. They
do not establish which fields every Codex CLI version emits.

[#123](https://github.com/yuxhuang/r-orch/issues/123) excludes counts and
model supplied solely by those starts. It proceeds independently.
[T28 (#887)](https://github.com/yuxhuang/r-orch/issues/887) covers lifecycle
accounting under [R86 and R87](../specs/2026-11-20-sqlite-storage.md#attention-queue-disk-floor-usage).
T28 may land before or after release 1.1.

## Decision

Add a provided synchronous `Adapter::execute_observing` and an engine-owned,
per-run `UsageFeed` under [frozen Adapter §3](../TRAITS-FROZEN.md#3-orch_coreadapter).
The default delegates to `execute`. Codex feeds only decoded records that
its existing parser suppresses. Use the existing Codex usage validation on
the original top-level record. Retain one pending delta of five nullable
counts and one model, limited to 65,536 UTF-8 bytes. Later valid values
replace earlier values per field. Follow the same observation order as the
stream, including suppressed repeats after starts.

Preserve the parser's event stream and diagnostic deduplication. An in-band
event would consume a stored event and a retry slot, reach the event tap,
and refresh activity. Deferring usage to the next event would lose it at EOF.
A separate raw-stream fold would replace existing event accounting, including
its treatment of nested item carriers. Keep the existing event fold and
supplement it only at suppression points.

The consumer drains before observing each yielded event and performs
exactly one final accounting drain on every exit once observation begins.
Correct order depends on the parser suspending at each yield and the
consumer processing that item before polling again. A drain only applies
accounting metadata and supplies no activity signal.

The legacy collector publishes the drained usage once to its installed
observer on every exit. The v2 coordinator transfers the drained usage
once into the existing finish record when completion is authorized. An
exit that refuses finish still owes evidence of the consumed usage prefix
after its final drain and must submit zero finishes. The existing return,
custody, event order and finish behavior govern both paths, including
retention of the running row and lease for restart when a stop wins.
Refusal creates no substitute publication or completion authority.

## Consequences

The frozen amendment and its architecture and plan updates land through
review before code. Qualify the legacy collector first. OB-1 requires
separate v2 launch-to-exit accounting, finish admission and paused-time
stall evidence. T28 acceptance requires the landed implementation and
accepted Linux evidence, including OB-1. See the
[qualification plan](../plans/2026-11-20-sqlite-storage.md#t28-codex-lifecycle-usage-accounting-887).

This decision adds no dependency, storage format or wire change. Its
implementation can be reverted without a migration, restoring the prior
observation behavior. Framing, nested carriers, remote accounting and
durable finish qualification remain separate.
