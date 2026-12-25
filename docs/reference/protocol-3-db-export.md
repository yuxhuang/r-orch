# Protocol 3 database export

`db.export` is a planned mutation with a standalone codec. It has no live catalogue entry or
dispatcher route. The generic protocol 2 and 3 request parsers refuse it, and the production local
protocol remains 2.

## Request

```json
{"id":1,"req":{"op":"db.export","args":{"to":"/a/b"}}}
```

`id` is a nonzero unsigned 64-bit integer. The frame, `req` and `args` are closed JSON objects.
Every shown member is required. Extra members, including a request `key`, a caller-supplied
`generation`, or a replacement flag, are refused.

| Path bytes | Accepted JSON form | Emitted JSON form |
| --- | --- | --- |
| Valid UTF-8 | String, such as `"/a/b"` | String |
| Invalid UTF-8 | Single-member object `{"hex":"2f612fff"}`, decoded by the shared `WirePath` parser | Single-member `hex` object with two lowercase hex digits per byte |

The `hex` form must decode to bytes that are invalid UTF-8. A tagged `utf8` object is refused.
The shared parser reads two bytes at a time with unsigned radix-16 parsing. It accepts
uppercase and mixed-case digits, and a plus sign followed by one hex digit within a pair.
Serialization emits the same path bytes using lowercase hex.

Both forms must yield an absolute Unix path of at most 4,096 bytes with no NUL. The bytes after
the last slash must be nonempty and cannot be `.` or `..`. The decoder therefore refuses `/`,
`/a/`, `/a/.` and `/a/..`. It preserves internal components as supplied, including `..` in
`/a/../b`. This is a check of the supplied bytes. The codec neither resolves nor opens paths.

`DbExportFrame::decode` takes a line with the terminating LF removed. Checks run in this order.

| Check | Error on failure |
| --- | --- |
| At most 1 MiB of input bytes | `TooLarge` |
| At most 64 levels of JSON nesting | `TooDeep` |
| JSON and the closed frame and `req` shapes, including the request ID | `Shape` |
| Exact operation name, then the closed export arguments and path | `Arguments` |

These request decoder errors carry no input values.

## Result

The result object is the body for the protocol 3 terminal `ok` frame. It has four required members.

| Member | JSON value |
| --- | --- |
| `publication` | `"durable"` or `"unconfirmed"` |
| `bytes` | Archive length as an unsigned 64-bit integer, including zero at the wire level |
| `manifest_sha256` | Exactly 64 lowercase hex digits |
| `backup` | Closed object with required `state` and `name` members |

| `publication` | `backup.state` | `backup.name` |
| --- | --- | --- |
| `durable` | `removed` | `null` |
| `durable` | `cleanup_failed` | Backup name string |
| `unconfirmed` | `retained` | Backup name string |

A backup name is 1 to 96 ASCII bytes using letters, digits, `.`, `_` or `-`, with no leading dot.
The codec treats it as an opaque name. An unconfirmed result still carries the length and digest.

Result deserialization checks the two object shapes and their fields, then checks the publication
and backup pair. Serialization of a constructed result does not check that pair. The converter
must enforce it before first use. Decoding establishes the shape of a reported settlement. Proof
of archive contents, durability and backup cleanup comes from the export implementation.

## Privacy notice

The codec defines this single-line constant without a newline. Client and CLI wiring must deliver
it before sending the request.

> note: the export holds private project data, including historical machine details (paths, process ids, boot ids); anyone who can read the file can read them

See [ADR 0038](../decisions/0038-db-export-wire.md), the
[codec](../../crates/orch-proto/src/v3/db_export.rs) and
[integration tests](../../crates/orch-proto/tests/db_export.rs).
