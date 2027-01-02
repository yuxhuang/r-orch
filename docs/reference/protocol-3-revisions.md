# Protocol 3 revisions

The [protocol 3 specification](../specs/2026-11-20-sqlite-storage.md#protocol-3-and-errors)
lists the single-entity changes that reject `expected_revision` and gives
the checked alternatives for prompt mode and the listen address.

With `config.set` and `context.set`, use a revision only for the same
incarnation of a key. If the row is removed and recreated, its revision
starts at 1 again. A revision from the removed row can match the recreated
row's revision and silently overwrite a value the caller has never read.
