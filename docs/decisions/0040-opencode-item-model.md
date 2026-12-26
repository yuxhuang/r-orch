# 0040. Carry the OpenCode terminal model with its event

- Status: accepted for inactive implementation
- Date: 2026-12-26

## Context

OpenCode's terminal `step_finish` can name the model on the outer record.
Its `Done` and failed-step `Error` events carry the original `part` as
diagnostic data. When that part lacks a valid model, event observation
cannot recover the wrapper's model. This is the OpenCode attribution slice
of [#123](https://github.com/yuxhuang/r-orch/issues/123) under R87.
The [SQLite storage spec](../specs/2026-11-20-sqlite-storage.md#attention-queue-disk-floor-usage)
and [T20 plan](../plans/2026-11-20-sqlite-storage.md) retain the broader
usage and model obligations.

Putting the wrapper into the diagnostic changes stored bytes. Emitting a
separate event changes event counts and activity. Putting the wrapper into
the [suppressed-record feed](0033-codex-lifecycle-usage.md) lets a final
drain attribute a model from a discarded terminal item.

## Decision

Add exactly one provided, synchronous method to `Adapter`, as specified in
[frozen Amendment 7](../TRAITS-FROZEN.md#amendment-7--model-attribution-for-opencode-terminal-items).

```rust
fn execute_observing_items(
    &self,
    params: ExecuteParams,
    usage: UsageFeed,
) -> std::result::Result<
    (u32, BoxStream<'static, std::result::Result<(AgentEvent, Option<String>), AdapterError>>),
    AdapterError,
>;
```

The default calls `execute_observing(params, usage)` once, returns its PID
synchronously and pairs each successful item with `None` without polling
ahead. Launch errors still return from the call. Stream errors still arrive
as the same error items in the same order. A yielded `AgentEventKind::Error`
remains an event. Existing implementations need no new method.

Only OpenCode supplies a companion, and only on a terminal `step_finish`
item when the part lacks a valid model. Reuse the existing OpenCode model
validation for the part and wrapper. A valid model is a JSON string with
nonblank content and at most 65,536 UTF-8 bytes. Keep its bytes as
reported. The order is valid part, valid wrapper, prior model if known,
then unknown. The adapter owns the companion until yield. The stream
transfers the owned string with its event to the inactive collector.

The collector folds the event and applies the companion once at the same
consumption boundary. An item discarded at cutoff loses its event and
companion together, including during final drain. Preceding suppressed
records still follow Amendment 6's feed and drain rules. The feed carries
only suppressed records, and the companion updates only the model. It
creates no event, activity, finish request or authority to finish.

## Consequences

The installed file-backed path continues to call `execute_observing` and
produces byte-identical persisted records. The new method is for inactive
collection. This amendment keeps the existing handles, event shapes,
record formats, protocol and counters. Any further frozen change requires
separate owner approval. Activation requires both the switch from file
storage to SQLite and separate owner approval. Release 1.1 has no
dependency on this work. #123 stays open.

Before implementation, verify the frozen docs commit. Qualify the combined
change with isolated synthetic Linux inputs. Use a spy that distinguishes
the two entry points and compare the file path's actual persisted records
byte for byte. Pin default delegation, PID, synchronous launch errors,
and stream item order and errors. Run separate baseline and candidate
controls for terminal `Done` and terminal `Error`:

- Cover wrapper-only, invalid part with valid wrapper, competing valid
  models, and neither valid with and without a prior model. Exercise blank,
  non-string and oversized input and the inclusive 65,536-byte boundary.
- Cover consumption, cutoff discard and final drain, including preceding
  suppressed usage. Count one companion application on consumption and
  zero on discard for an item that carries one.
- Compare original diagnostic bytes, event counts, five nullable counters
  including zero, missing and invalid inputs, and legacy totals. Check
  classification and recovery at exits 0 and 1 with missing and string
  diagnostics.

Require independent code and defensive security reviews and hosted Linux
qualification of the combined change. To roll back, discard the private
series or, after landing, revert the implementation, this ADR, Amendment 7
and the accompanying architecture text together. The earlier observation
behavior returns without a migration.
