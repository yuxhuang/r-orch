# Protocol 3 timed pages

This reference describes the inactive T17 contract. The storage predicates
are defined in [ADR 0020](../decisions/0020-storage-consumer-contracts.md#amendment-for-t17-optional-filters).

| List | Request and selection | Cursor |
|---|---|---|
| `run.list` | Optional `since_ms` supplies the unsigned interval for the finish filter. Task and agent filters still apply. | Timed when `since_ms` is present. Repeat the same interval and filters on resume. |
| `message.list` | Optional `agent_id` selects messages sent or received by that agent, once per message. | Ordinary storage cursor. |
| `context.list` | Selects entries live at the walk's captured instant by lexical comparison. | Timed. |
| `message.inbox` | Selects pending messages for the recipient that are live by lexical comparison. | Timed. |

The daemon captures UTC milliseconds once on the first page of a timed
walk. Each timed cursor has the shared 17-byte prefix, lowercase `a`
followed by 16 lowercase hexadecimal digits for the signed instant's
64-bit representation, then the unchanged nonempty storage cursor. The
interval remains in the request. The storage query verifies the captured
instant and, for a timed run list, the original interval as separate inputs.
Untimed cursors pass through unchanged.

Send cursors back unchanged. A malformed prefix or mismatched query is
refused. Existing R10 rules still govern valid positions, lifetime and
restart. A restarted walk captures a new instant. The storage cursor and
the complete wire cursor each accept up to 512 UTF-8 bytes. If the next
timed cursor would exceed the wire limit, the daemon returns
`invalid_arguments` with an explicit size error. The full walk ends with
that error and emits no partial rows.
