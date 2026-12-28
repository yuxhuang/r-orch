# db_export_import fixtures

Invented, inert data. `orch-infra`'s `sqlite/restore/recover/archive/s8_tests.rs`
reads it, and holds an import as far as its member moves to these rows. It gives
no export, discovery, recovery-command or installed credit. That test writes the
rows of a migrated schema 7 or 10 source from `expected/` alone, not from a
separately migrated copy.

| Path | Holds |
|---|---|
| `seed/base.sql` | Rows of the plain-column tables, identities and tokens. Schema 7, 10 or 13 |
| `seed/schema13.sql` | One maintenance row, schema 13 only |
| `seed/{directory,generation}-present.sql`, `seed/dispatch-{on,off}.sql` | Overlays for the "present" cases. Leave one out for "absent" |
| `blobs/sha256/ab/cd/<hash>` | Five objects, each named by the SHA-256 of its bytes: text, binary, empty, event payload, awaiting sweep |
| `expected/source.json` | Every row after `base.sql`, and each overlay's rows |
| `expected/installed.json` | The only changes E3 allows, files and discovery entries |
| `controls/row-drift.json` | One SQL change each, with the exact differences a comparison must report |
| `controls/refusals.json` | Inputs that archive import must refuse |

## Using it

- Apply `base.sql` to a database that the shipped migrations made and that holds
  **no project yet**. A database from `orch init` already has one.
- **Never start a daemon on seeded data before comparing.** It holds pending
  `process.stop` intents, expiring request keys and ids that name no task or run.
- Git keeps no 0600 mode. Set file and directory modes after copying, and keep
  end-of-line conversion away from `blobs/`.
- `orch.db`'s size and hash differ per build. Take them from the manifest the
  export writes; no fixed value is stated here.
- For schema 7 and 10, build E3's baseline by migrating a separate copy (spec,
  G4 comparisons). `$migration_ms` applies to the added `schema_migrations` rows.

## Not in these files

Tasks, runs, agents, teams, goals, templates, config (so `preapproval`), context,
messages, leases and retries. Their detail documents have to come from the
product's writers. So the closure of a leased run (R100, R41), its retry and
blob reference removals, `restart_bindings`, `peer_reservations`, task id and
workspace checks (R117) and the preapproval confirmation are not covered here.
