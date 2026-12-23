# Protocol 3 retained storage-unavailable diagnostics

[ADR 0036](../decisions/0036-retained-storage-diagnostics.md) records the approved AP5
design for #441. The detailed message and fixed fallback below are proposed behavior
with runtime acceptance pending.

## Message format

For a structured live failure backed by a genuine typed retained writer reply, the
adapter may emit this canonical text in `Backend(Error::Domain(DomainError::Other))`.

```text
storage_unavailable: <source> connection: <side> <cause>[; <side> <cause>]...
```

The bracketed portion denotes optional repetitions. The entire suffix must consist
of a source followed by one to four complete pairs. The prefix is exactly
`storage_unavailable: `. The separator after the source is exactly ` connection: `.
Pairs use one ASCII space between side and cause and exactly `; ` between pairs.
Literal matching is byte-for-byte and consumes the entire suffix.

| Field | Exact literals |
|---|---|
| Source | `writer`, `reader`, `checkpoint`, `tool` |
| Side | `operation`, `rollback` |
| Cause | `SQLITE_CORRUPT`, `SQLITE_NOTADB`, `second consecutive SQLITE_IOERR`, `write settlement failed`, `sixty seconds of retry without a commit`, `proven logical corruption of live data`, `rollback left the writer connection inside a transaction` |

Record N still determines the category from the leading token before the first ASCII
space or colon in the typed carrier. If the category is `storage_unavailable` and the
entire diagnostic is valid, the daemon reconstructs the message from the canonical
literals as `storage unavailable: <source> connection: <pairs>; restart the daemon`.
A bare token or any invalid suffix in that category gives the exact message
`storage unavailable; restart the daemon`. Both carry the hint `restart the daemon`.
Other categories keep their existing mapping.

The grammar has no fields for stored values, keys, paths, raw SQL diagnostics or
control bytes. `artifact` is outside the live source set. Reject the entire diagnostic
when any part fails validation. Zero pairs or more than four pairs fall back without
changing the native latch or imposing a new producer cap.

## Runtime acceptance

The current source establishes a candidate path through the writer-side episode check
after enrolment. The writer can send a structured latched failure on the actual
response channel with `NotStarted` already recorded. A fatal job can also latch while
returning its original native error. The retained converter must preserve the latch's
existing precedence in the first public reply. The source trace establishes feasibility.
These runtime checks are still required.

- Trigger a real latch at the initial retained availability check and during
  `submit_episode`, including after its first check and before admission under the
  lock. Assert exact bare `storage_unavailable` before daemon rendering, the fixed
  public message and restart hint, and the existing `NotExecuted` disposition.
- Demonstrate the first detailed response with a real structured writer failure sent
  over the retained response channel. Assert its canonical public message, code and
  hint and the independently recorded typed outcome. Exercise the fatal-job path
  to confirm latch precedence over the original native error in the first public reply.
- Cover both latched and ordinary channel disconnects, a missing receipt and a failed
  waiter join. Assert fallback without detail, the existing fallback categories and
  retry handling, and the snapshot-based disposition where an episode snapshot
  supplies it. Assert `Unknown` when disposition evidence is lost, including the
  failed join's outer error path.
- Exercise each allowed source, side and cause, with one and four pairs and both
  repeated and mixed sides. Assert the exact canonical message and restart hint.
  Cover the bare token, wrong separators or prefix spacing, invalid source, side and
  cause, zero or five pairs, incomplete pairs, trailing or control bytes, unrelated
  backend categories and errors outside the typed carrier. Assert the whole fixed
  fallback for malformed diagnostics in the recognized category and the existing
  mapping outside it.
- Check `NotStarted` and `RolledBack` map to `NotExecuted`, `Unknown` to `Unknown`,
  and `Committed` to `Completed`. Compare bare, valid and malformed detail for
  identical underlying execution evidence and assert the same disposition in every
  comparison. Preserve the exact admission match and request-key and retry behavior.

If either genuine response provenance or a real detailed path cannot be demonstrated
within scope, return for a decision.
