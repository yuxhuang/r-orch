# Synthetic public E54 corpus

`generate.py <empty-dir>` writes the package that `../verify.py` and `../run.py` read: `blobs/<sha256>`,
`plan.tsv`, `plan-importer.tsv`, `expected-rows.tsv`. It needs Python 3 and its own files only (about 8
seconds); no network, clock, environment, capture or private checkout. The package has 85,956 documents and
601,976 keys (seven default readers per document: 601,692; plus the 284 explicit controls: shared.with 75,
shared.scratch 58, organization.scratch 40, strict.scratch 78, importer_check.with 31, importer_decode.with 2).

```
python3 -I scripts/ci/t21-e54/corpus/generate.py <empty-dir>
python3 -I scripts/ci/t21-e54/corpus/test_corpus.py        # needs ../verify.py, or E54_VERIFY=<path>
```

## Where each document comes from

| Source | Documents (first recipe to produce one claims it) | What it is |
|---|---|---|
| `recipes/infra_lib.py` | 45,225 | the orch-infra library tests: the seeded 40,000-round matrix, the line-break matrices, the 1.0-writer shapes, import preflight, anchors, org templates |
| `recipes/core_lib.py` | 27,605 | the orch-core library tests (`definition_yaml` line-separator corpus, elision, budgets) |
| `recipes/e47.py` | 7,747 | `e47_line_breaks` and `e47_import_shapes` |
| `recipes/e48.py` | 2,142 | `e48_line_separators` (the 179 templates times four breaks, headers, soak) |
| `recipes/f2.py` | 487 | `f2_parity_readers`, `f2_decoder_contract`, E50 BOM matrix, budgets, index recovery |
| `fixtures/` | 92 | verbatim copies of tracked public YAML files (`INDEX.tsv`, 95 rows: name, sha256, source path and commit; the three `f2_decoder` task files cite the head of the open PR 631, where they are public, until it merges) |
| `recipes/tail.py` | 2,658 | synthetic engine fixtures (below) |

"First" is the order of `FAMILIES` in `generate.py` (`core_lib`, `e47`, `infra_lib`, `e48`, `f2`, `tail`, then
`fixtures/`), not the order of this table, which is sorted by count. `infra_lib` precedes `e48` in that order, so the 32
documents that `e48` yields and neither `core_lib` nor `e47` does are `infra_lib`'s: `infra_lib` claims 45,225 of its
45,729 distinct documents (195 are `core_lib`'s, 309 more `e47`'s), and `e48` claims 2,142 of its 2,676 (502 are
`core_lib`'s or `e47`'s, 32 more `infra_lib`'s). The two documents `f2` yields and no plan row names are the unused
neighbours that `generate.py` counts and drops.

Every recipe is a Python port of public Rust test generators, with one exception (below). A module header names
the Rust files and items it ports; `recipes/rust_source_pins.tsv` pins every named file by git blob id (see "Rust
source lineage"). A port is correct only if its documents hash to the identities of the 1.0-era capture: 83,298 of
the 85,956 documents are byte-for-byte what the capture saw, so their keys and expected rows are unchanged. The
generators are deterministic (fixed seeds, literal tables); they also emit two neighbouring documents (the
1 MiB + 1 byte budget cases) that no reader ever receives, which `generate.py` counts and drops. A document
that no plan row names is never written.

## Rust source lineage

No recipe cites a commit that is on no public ref. `recipes/rust_source_pins.tsv` has one row per (recipe, Rust
file): recipe, repository path, git blob id, a public commit that carries that blob at that path, its ref (`main` or
`pull/<n>`: an open draft PR), and the items (`fn`, `const`, `static`, `struct` names) the recipe ports from it
(`-`: the whole file feeds the recipe). The blob id is the citation that survives a rebase, a squash or a force
push; the commit says where it was fetched. The pins are on `main` where the item is there, else on the open
reader PRs (627, 632, 633, 635), so a slice that carries a recipe should land after or with the PR its rows name,
or accept that citation. `test_corpus.py` (`RustPins`) reads each row from a clone (`E54_SOURCE_REPO`; skipped
when neither the commit nor the blob is in it) and fails when a blob is not the blob at the cited path or an item
is not defined in it.

Two facts that a reader of the old headers would not find:

* `f2_fixture_parity.rs`, which earlier headers named, is not a public file. Its generators are public under the
  split name that the reader PRs use, `crates/orch-infra/tests/f2_parity_readers.rs` (the shapes, boundary and
  organization-reader documents, the writer entities); the cited items are text-equal there.
* `crates/orch-infra/tests/e50_yaml_memory_enforcement.rs` is not public on any ref, and no public file has
  `project_with_big_task`. The two documents it built (`project_with_big_task#1000` and `#190000`: a Task file
  whose `labels` list holds that many one-letter entries) are therefore **defined in `recipes/f2.py`**
  (`_f2_big_task`), from public facts only (the public `Task` fields, the public test instant, the public 1 MiB and
  200,000-node bounds); the test `BigTask` recomputes their sizes and node counts and checks those constants against
  the pinned public blobs. Their signed identities (not Rust text) are what make them the documents the readers saw.

## Tail: the documents no public generator can reproduce

The engine, daemon, CLI and peer tests write small agent, task, team, goal, config and peer-list files whose
bytes carry machine paths, clock timestamps, random identifiers, process ids, measured run times, ephemeral
ports and uuids. 2,658 documents are of this kind. `recipes/tail_templates.jsonl.xz` holds each as a template in
which every such token is a numbered slot with only a *shape* (length and character classes, never the original
characters); `tail_docs.tsv` gives (template, seed); `recipes/_tail_render.py` turns them into the document.
Rendered tokens have the same length and classes, so line/column positions, byte limits and YAML structure do not
move. 582 documents have no slot at all: they are the deterministic fixtures of those tests, unchanged. Replaced:
2,076 documents (2,075 from engine tests plus the public `ci.yml`, whose create-home option for the CI user trips the
validator's path guard).

### Every retained byte has a public source, except small counters

The text between slots is *retained*, so it is the part that has to be public. A scan for known private strings
cannot show that, and the capture manifest cannot either (it names a test for only some of these documents), so the
proof is positive: `audit_tail.py` splits every template into lines, a line into key and value, a value into
fragments at the slots, and explains each fragment from the public sources of one pinned commit
(`recipes/tail_source_pins.tsv`):

| Rule | Fragment |
|---|---|
| `structure` | punctuation and white space only (no letter, no digit) |
| `pair` | the whole value of a `key: <digits>` line, whatever its width: the same key and the same number stand together on one line of a source file (`"retry_base_delay_ms"] = json!(100)`, `max_attempts: 3`), with only quotes, brackets, `:`, `=` or `json!(` between them |
| `verbatim` | occurs word-bounded in a source file |
| `composed` | built from word-bounded source pieces of two files or fewer, plus counters of up to 3 digits (the 13 of a `worker-{i}` format string) |
| `assembled` | the same from three or more files (JSON serializer output, prompt lines built from helpers) |
| `stamp` | an ISO instant equal to a source instant or epoch literal plus whole seconds (the fixed test clock, plus 5 s) |
| `external` | text of a tool the tests run, with its upstream file and line (two git messages) |

`recipes/tail_sources.tsv` is the source map: one row per distinct fragment, with its rule and the (path, line) of
every piece. `recipes/tail_template_sources.tsv` lists, per template, the fragments it retains.
`recipes/tail_source_pins.tsv` pins every cited path to its git blob. A fragment no rule explains fails the audit, so
a runtime identifier (`tsk_` plus seven random characters of any class, a process id, a measured run time of any width,
an instant of a generator seed) cannot stay in a template: it must become a slot. A plain number is never audited
alone (the digits of `105` are in some source file whatever they stand for): it is audited together with its key, and a
number that no source line pairs with its key is a slot. The only retained numbers are those the sources themselves
write beside that key (a default such as `max_attempts: 3`, a counter such as `total_runs: 1`, the zero of
`total_runtime_ms: 0`). This audit found, and the templates now slot,
the runtime identifiers that the earlier mixed-class heuristic kept (all-lower-case, all-upper-case and trailing
`-` bodies), the process ids in the worker-collector messages, the measured `total_runtime_ms` values (including the 37 distinct values of one to three digits that an earlier
"at most 3 characters" rule kept as structure), the other numbers no source pairs with their key (`max_turns: 13`,
`stall_timeout_ms: 500`, `max_attempts: 9`, a `Priority: 2` prompt line, the `1` and `2` of one config list), and a few
instants and ids of tests that are not on `main`.

### Counters inside composed fragments

The `composed` rule lets a run of at most three digits stand without a source (a counter, not a name). 383 fragments
have one, in 18 families (the fragment with the counter replaced by `#`). Ten families are a complete run of
consecutive integers from 0 or 1 (a loop index looks like that), and `worker-#` is a subset of the loop `0..32`.
Eleven families are the output of a public `format!` loop on `main` (file:line at f01282a8, `crates/` unless noted;
the numbers are documents):

| Family | Documents | Range | Public loop |
|---|---|---|---|
| `burst #` | 100 | 0..99 | `orch-daemon/tests/daemon_dispatch_wake.rs:397` |
| `traffic #` | 30 | 0..29 | `orch-daemon/tests/daemon_dispatch_wake.rs:425` |
| `orig #`, `edited #` | 40 + 40 | 0..39 | `orch-daemon/tests/daemon_engine.rs:422`, `:428` |
| `scan #` | 2 | 0..1 | `orch-daemon/tests/daemon_lifecycle.rs:268` |
| `task #` | 12 | 0..11 | `orch-engine/tests/sync_bridge.rs:136` |
| `goal_#`, `team_#` | 1 + 103 | goal 0; team 0..102 (the loop is `0..103`) | `orch-engine/tests/storage_contract/mod.rs:761`, `:763` (`{n:03}`) |
| `worker-#` | 30 | 0 and 3..31 (of the loop `0..32`; `worker-1` and `worker-2` are public strings, not counters) | `orch-cli/tests/remote_peers.rs:2858` |
| `scope-worker-#` | 2 | 1..2 | `orch-engine/tests/scope_index_e2e.rs:69` |
| `synthetic-seed-#` | 1 | 2 | `xtask/src/fixture_gen/script.rs:232` |

The seven other families are not tied to a public line, and the claim for them is weaker: `new-worker-#` (14, 0 and 3..15) and
`exec:large-#` (2, 0..1) are built from public words, but no public source has those names; `Title of tsk_#` (2, 2..3),
`cancelled by controller C#` (1), `remote:C#` (1), `agt_#` (1, 0) and `goal_#_` (1, 7) have a public stem and one
counter. No counter is a duration, size, port, process id or other measured value (the `N` slots take those): the
largest is 102, and a `{n:03}` family writes it three characters wide (`team_007`).

```
python3 -I scripts/ci/t21-e54/corpus/audit_tail.py check [<git-dir>]       # map vs templates; with a clone, every cited line
python3 -I scripts/ci/t21-e54/corpus/audit_tail.py write <git-dir> <commit> # rebuild the map for a new pinned commit
```

## Expected rows for replaced documents

`expected-rows.tsv.xz` is the frozen E54 expected manifest, re-keyed for the 2,065 replaced documents. It was
never produced from a reader run. The 14,455 rows of the replaced documents were derived from the frozen rows
of their originals:

* refuse rows keep rule, limit, observed and diagnostic (2,294 rows; every original token is substituted in the
  diagnostic, and a check refuses any row in which an original token of 5 characters or more survives);
* accept rows with a value (8,146) were recomputed by an independent Python renderer of the value hash
  (Debug text of the YAML value for shared/importer_decode, compact JSON for strict/organization). A row was
  accepted only after the renderer first reproduced the *frozen* value of the original document, so the
  renderer is validated against signed data, not against a reader;
* accept rows without a value (4,015) are unchanged.

No row was unresolved. The old-to-new identity and key map is kept with the producer's private receipt; it is
not published (the originals are private). The per-key coverage numbers are in this file's tables.

## Contract

`contract.delta.json` proposes the three replacement digests for `../contract.json` (`plan.tsv`,
`plan-importer.tsv`, `expected-rows.tsv`: keys of replaced documents change with their identity). Counts,
entries, controls and coverage fields are unchanged. `test_corpus.py` runs the exact validator with these
digests substituted. Applying the delta to `contract.json` is a separate step owned by release engineering.

What `generate.py` writes, and what `test_corpus.py` pins (the SHA-256 of each file):

| File | Rows | SHA-256 |
|---|---|---|
| `plan.tsv` | 430,031 | `f1ea5e1706660db3f7951e1c5549dd9756b155460c658df985d77a2df349c2b7` |
| `plan-importer.tsv` | 171,945 | `cfd104d7542719e319477d58203f7639f7d28b6c2b64a1fda1f082020975d9f4` |
| `expected-rows.tsv` | 601,976 | `b884bb021b9e99358bcf8bd7dae1709b6e75a31ec0a7af0558917834d7f759d0` |

`expected-rows.tsv` is `expected-rows.tsv.xz` decompressed (3,583,280 bytes compressed, 86,032,209 bytes): one row for each key of the two plans, in key order.
`blobs/` holds the 85,956 documents, each named by its SHA-256.

## Not claimed

No Rust replay has been run on this package: the reader prerequisites (F-2 budgeted APIs and the importer
document and preflight APIs) are separate pending commits. Package validity (`verify.py` without results),
determinism, privacy scans and the negative controls are proven here; the nightly dispatch proves the readers.
`test_corpus.py` is not run by the repository's CI workflow; it is run by hand with the command above.

`recipes/f2.py` reads the tracked `fixtures/storage/index-recovery` tree of the repository it runs in, as the
Rust test does; `recipes/infra_lib.py` reads `fixtures/` here. Both fail loudly if a file changes, because the
planned documents then have no recipe.
