# Protocol 3 list position

This contract applies to the inactive protocol 3 list projection and client ordering helper. The helper
has no production caller.

## List rows

Only `task.list`, `goal.tasks`, `goal.list`, `agent.list`, `message.list` and `message.inbox` can carry
`position`. It is read-only metadata on each object in `items`, alongside the entity's fields and
`revision`. Requests have no new argument. A successful page from this projection takes the entity,
revision and position of each row from the same stored record. The encoded position counts toward
the existing reply size bound. Other list replies, point reads (including tasks embedded in
`goal.get`), keyed replies and protocol 2 keep their existing shapes.

| Wire value | Meaning |
|---|---|
| Integer from 1 through 18,446,744,073,709,551,615 | The record's stored position, encoded as a JSON number. |
| Field omitted | The sender supplied no position. The whole-walk fallback applies. |
| Zero, a negative number, a number with a decimal point, a string, `null`, a boolean, an array, an object or an integer above the maximum | The row fails to decode. |

The decoder rejects malformed data before the fallback can apply. The encoder refuses an entity
that already contains a `position` field. The daemon projection refuses a zero stored position.

## Order after a complete walk

The client walks by `id` using the existing cursor rules. When all rows in the completed walk have a
position, the helper sorts them stably using these keys. The keys use the original timestamp text.

| Operation | Ordering keys |
|---|---|
| `task.list`, `goal.tasks` | Status in the order in-progress, retrying, review, todo, done, failed, cancelled. Then `updated_at` descending, then position ascending. |
| `goal.list` | 1.0 goal status rank, then `updated_at` descending, then position ascending. An omitted timestamp compares equal to empty text. |
| `agent.list` | Position ascending for stored agents. A full CLI consumer appends remote agents once afterward. |
| `message.list`, `message.inbox` | `created_at` ascending, then position ascending. |

Rows that compare equal keep their received order. If any row in the completed walk omits
`position`, the helper returns `Restored::Received` and keeps the received order of all rows,
including across pages with mixed metadata. The helper uses only the rows in that completed
walk. An existing cursor restart discards the earlier buffer before the helper runs. The helper
returns plain entities without the wire `position` or `revision`, preserving the CLI JSON shape.

Pages can observe different committed states. Ordering uses the keys observed with each row.
A walk can therefore produce an order that never existed at one instant. Compatibility at first use
also depends on the writers maintaining the positions that 1.0's save order requires.

See [R49 and the wire changes](../specs/2026-11-20-sqlite-storage.md) and
[ADR 0017, decision 15](../decisions/0017-sqlite-storage.md).
