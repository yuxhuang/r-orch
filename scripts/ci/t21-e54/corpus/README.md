# Synthetic public E54 corpus

The E54 replay feeds the YAML readers a fixed set of documents and compares what each reader does with frozen
expected rows. This directory holds the generators for those documents, so the corpus is built from public bytes
instead of being shipped as a capture. It is landed in slices, each independently checkable; this one carries
the generator conventions, the recipe families `core_lib`, `e47`, `e48`, `infra_lib` and `f2`, which stack on one another,
the explicit-limit rows `controls.tsv`, and `tail`, the engine-fixture family that no public generator can reproduce
(templates, their rows, the renderer and the source audit of its retained text, see "Tail").

## Layout

| Path | Role |
|---|---|
| `recipes/<family>.py` | one module per family; `generate()` yields `(label, document-bytes)` deterministically |
| `recipes/rust_source_pins.tsv` | one row per (recipe, Rust file): where the public source of a port lives, by git blob id |
| `recipes/tail_templates.jsonl.xz` | xz-compressed JSON lines, one per `tail` template: `t` the document text with slots, `s` the shape of each slot |
| `recipes/tail_docs.tsv` | one row per `tail` document: template index and seed (the seed is the row number from 0) |
| `recipes/_tail_render.py` | turns (template, seed) into the document bytes; private to `tail` |
| `audit_tail.py` | the positive audit of the text the `tail` templates retain: `check` verifies the map (and, with a clone, every cited line), `write` rebuilds it for a pinned commit |
| `recipes/tail_sources.tsv` | the source map: one row per distinct retained fragment, its rule and the (path, line) of every piece |
| `recipes/tail_template_sources.tsv` | per template, the fragments it retains |
| `recipes/tail_source_pins.tsv` | every cited path pinned to its git blob in one public commit |
| `controls.tsv` | the 284 explicit-limit rows that follow the default rows of the plans: key, document SHA-256, entry, variant, parameters |
| `family_identities.tsv` | one row per family: `family`, `outputs` (documents yielded), `documents` (distinct), `identity` |
| `fixtures/` | 95 verbatim copies of tracked public YAML files and `INDEX.tsv` (name, SHA-256, `<path>@<ref>`) |
| `test_recipes.py` | determinism, the pinned identities, the structure each family's Rust test relies on, provenance, privacy |
| `test_fixtures.py` | the fixture copies: index digest, file set, per-file digests, citations, and (with a clone) the public bytes |

A document's identity is the lower-case hex SHA-256 of its bytes. A family's `identity` is the SHA-256 of its
distinct document identities, sorted, each followed by a line feed. The pinned value is the one the 1.0-era
capture produced for the same documents: a recipe is correct only if it reproduces those identities, not because
it reads like the Rust test it ports.

## Families in this slice

| Family | Outputs | Distinct documents | Rust sources |
|---|---|---|---|
| `core_lib` | 28,692 | 27,605 | the `orch-core` `definition_yaml` tests (cited by blob id in the module header) |
| `e47` | 7,951 | 7,924 | `e47_line_breaks.rs`, `e47_import_shapes.rs` and `line_breaks.rs` (rows `e47` of `recipes/rust_source_pins.tsv`) |
| `e48` | 3,323 | 2,676 | `e48_line_separators.rs` (rows `e48`) |
| `infra_lib` | 46,175 | 45,729 | the `orch-infra` library tests: the seeded 40,000-round matrix, the line-break matrices, the 1.0-writer shapes, import preflight, anchors, org templates (rows `infra_lib`) |
| `f2` | 563 | 530 | the `orch-infra` reader tests: `f2_parity_readers`, `f2_decoder_contract`, the E50 BOM matrix, `source_budget`, import preflight and index recovery (rows `f2`) |
| `tail` | 2,658 | 2,658 | none: engine, daemon, CLI and peer test files whose bytes no public generator reproduces (see "Tail") |

`e47` and `e48` also use two private modules, `_e48_writer.py` (the repository's own task-file writer, from
`fs_utils.rs` and `task.rs`) and `_e48_libyaml.py` (the emitter that `serde_yaml_ng::to_string` drives). `infra_lib`
uses a third, `_infra_emit.py`: a wider port of the same emitter (block sequences, nested and flow collections, the style
`serde_yaml_ng` infers for a string that would read back as a number, a bool or null) with the repository's writer on top
(rows `_infra_emit`); `f2.py` carries its own copy of that writer. They are Python ports of third-party code and are listed in `THIRD-PARTY-NOTICES.md`.

No module reads a clock, the environment or the network. `tail` reads `tail_templates.jsonl.xz` and `tail_docs.tsv` beside its
recipe, and nothing else. `e47` and `e48` import only the private helper modules above and the standard library; `infra_lib` also reads the verbatim copies in `fixtures/` (the 27 authored `a-team` agent definitions that
build the organization-template bundle) and no other file.

### Documents more than one family yields

A document is one document whatever family yields it, and the capture assigned each to the first family that yielded
it. `e47` yields 177 documents that `core_lib` yields; `e48` yields 502 that `core_lib` and `e47` yield. That leaves
7,747 documents first yielded by `e47`, and 2,174 by `e48`. The capture assigns 2,142 to `e48`: `infra_lib`, which is published in a
later slice than `e48` but precedes it in the complete generator's family order (`core_lib`, `e47`, `infra_lib`, `e48`, `f2`,
`tail`), yields 32 of those 2,174 first. `infra_lib` itself yields 195 documents that `core_lib` yields and 309 more
that `e47` yields, which leaves the 45,225 of its 45,729 distinct documents that the capture assigned to it.
`f2` (the last family of this slice) yields 41 documents of earlier families (25 `core_lib`, 14 `infra_lib`, 2 `e48`) and 489 of its
own; the capture assigns 487 of those to `f2`, and the other two (the 1 MiB + 1 byte `import_preflight_compat` and `source_budget`
cases) are named by no plan row, so `generate.py` will count and drop them. `tail` shares no document with an earlier family:
the capture assigns all 2,658 to it. `test_recipes.py` pins the shared counts (`SharedDocuments`, `F2SharedDocuments`,
`TailDocuments`).

`f2` is the one family that reads a file outside this directory: the `import_index_reference` cases are the tracked task files
of `fixtures/storage/index-recovery` (and the `storage-v1` trees they point at) in the checkout it runs in, as the Rust test
reads them. They are not embedded; `F2Repository` checks that they equal the public copies in `fixtures/`, that a changed file
changes only the document built from it, and that a checkout without the tree fails instead of yielding fewer documents.
Two `f2` documents, `project_with_big_task#1000` and `#190000`, have no public Rust definition and are defined in `f2.py`
(`_f2_big_task`) from public facts only: the public `Task` fields, the fixed public test instant, and the public 1 MiB and
200,000-node bounds.

## Controls

`controls.tsv` has one row per explicit-limit run: `C:<ordinal>:<first 12 hex digits of the document>:<reader>`, the document's
SHA-256, the entry (`shared`, `strict`, `organization`, `importer_check`, `importer_decode`), the variant (`with` or `scratch`) and
the limits as `name=value` pairs. There are 284: shared.with 75, shared.scratch 58, organization.scratch 40, strict.scratch 78,
importer_check.with 31, importer_decode.with 2. Every control names a document that the five families of this slice generate.
The limits are the frozen ones the capture ran with; `Controls` checks the row grammar and, for the 15 `f2` boundary documents,
that each tested dimension has a control at the document's size (worked out by hand and by an independent counter) and one under it.
The expected result of each key is in `expected-rows.tsv.xz`, which a later slice carries.

## Rust source lineage

A module header names the Rust files and items it ports. `recipes/rust_source_pins.tsv` pins every named file by git
blob id: recipe, repository path, blob id, a public commit that carries that blob at that path, its ref (`main` or
`pull/<n>`, an open draft PR) and the items (`fn`, `const`, `static`, `struct`) the recipe ports from it. The blob id is the
citation that survives a rebase, a squash or a force push; the commit says where it was fetched. The rows of this
slice are on `main` (`task.rs`, `fs_utils.rs`, the storage, factory and import-preflight sources) or on the open reader PRs:
627 for `core_lib`, 628 and later for the `e47` test files, 629 and later for `e48_line_separators.rs`, all of them on 632 too;
the `infra_lib` rows also cite 633 and 635 (the import preflight and `import_batch` sources). A slice that carries these
recipes should land after or with those PRs, or accept the citation. The `_infra_emit` header also names two registry crates
(`serde_yaml_ng` 0.10.0, `unsafe-libyaml` 0.2.11) by version and checksum; `Provenance` compares them with the public `Cargo.lock`.

No module cites a commit that is on no public ref. A port is correct only if its documents hash to the identities in
`family_identities.tsv`, not because it reads like the Rust test.

The pin check against the public repository needs a clone and is off by default:

```
E54_SOURCE_REPO=<path of a clone of the public repository> python3 -I scripts/ci/t21-e54/corpus/test_recipes.py
```

`RustSources` then reads each row from that clone: the blob must be the blob at the cited path in the cited commit, and
every listed item must be defined in it. Without the variable that class is skipped and the run says so.

## Tail: the documents no public generator can reproduce

The engine, daemon, CLI and peer tests write small agent, task, team, goal, config and peer-list files whose bytes carry
machine paths, clock timestamps, random identifiers, process ids, measured run times, ephemeral ports and uuids. 2,658
documents are of this kind. `recipes/tail_templates.jsonl.xz` holds each as a template in which every such token is a
numbered slot (U+001F, the slot number, U+001F) with only a *shape*: one class letter per character (`U` upper case,
`l` lower case, `d` digit, `x` lower-case hex digit) and the punctuation of a path or name (`-`, `_`, `.`, `/`, `*`) as it is,
never the original characters. A digit run keeps its length and never starts with 0. A stamp keeps a rank (the order of a
document's instants, one minute apart) and the number of fraction digits. `tail_docs.tsv` gives (template, seed), and
`recipes/_tail_render.py` turns them into the document: every character of a token is a function of (seed, slot) only, so
equal slots of one document are equal and a document is a pure function of (template, seed). Rendered tokens have the length
and character classes of the token they stand for, so line and column positions, byte limits and YAML structure do not move.
582 documents use a template without a slot: they are the deterministic fixtures of those tests, unchanged. The other 2,076
are replaced; the capture's identity of each is therefore not the identity of the rendered document, and the frozen expected
rows of those documents are re-keyed by a later slice.

`TailTemplates`, `TailDocuments`, `TailRender` and `TailIsolation` in `test_recipes.py` check, without `tail.py`, that the
rows and templates are consistent (2,510 templates, all used, slot numbers exactly the declared slots, shapes that can keep no
letter or digit of an original token), that every document is its template with tokens of the declared length and classes
(an independent walk of the template against the document), the renderer against hand-derived vectors of its documented
rules, the stamp order, that no document of an earlier family is also a `tail` document, and that the order and identity do
not depend on the hash seed, the time zone, the locale or the files around the recipes directory.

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
| `goal_#`, `team_#` | 1 + 103 | 0..99 | `orch-engine/tests/storage_contract/mod.rs:761`, `:763` (`{n:03}`) |
| `worker-#` | 30 | 0..9, 30, 31 (of the loop `0..32`) | `orch-cli/tests/remote_peers.rs:2858` |
| `scope-worker-#` | 2 | 1..2 | `orch-engine/tests/scope_index_e2e.rs:69` |
| `synthetic-seed-#` | 1 | 2 | `xtask/src/fixture_gen/script.rs:232` |

The seven other families are not tied to a public line, and the claim for them is weaker: `new-worker-#` (14, 0..9) and
`exec:large-#` (2, 0..1) are built from public words, but no public source has those names; `Title of tsk_#` (2, 2..3),
`cancelled by controller C#` (1), `remote:C#` (1), `agt_#` (1, 0) and `goal_#_` (1, 7) have a public stem and one
counter. No counter is a duration, size, port, process id or other measured value (the `N` slots take those): the
largest is 99, and a `{n:03}` family writes it three characters wide (`team_007`).

```
python3 -I scripts/ci/t21-e54/corpus/audit_tail.py check [<git-dir>]       # map vs templates; with a clone, every cited line
python3 -I scripts/ci/t21-e54/corpus/audit_tail.py write <git-dir> <commit> # rebuild the map for a new pinned commit
```

## Public fixture copies

`fixtures/` holds documents the readers' tests take from tracked files of this repository: the
organization templates, the examples, the `storage-v1` and `storage/generated` trees, the index-recovery sources and
the three `f2_decoder` task files. Each is a byte-for-byte copy; `INDEX.tsv` names its source (`main`, or for the
`f2_decoder` files the head commit of the open PR 631, where they are public until it merges: land this slice after or
with that PR, or re-cite them on `main`). `infra_lib` reads these copies, not the live tree, so a
change to a tracked file does not move a document. `test_fixtures.py` pins the digest of `INDEX.tsv`, so editing a copy
and its row together fails; with `E54_SOURCE_REPO` it also compares every copy with the public bytes.

## Run

```
python3 -I scripts/ci/t21-e54/corpus/test_recipes.py
python3 -I scripts/ci/t21-e54/corpus/test_fixtures.py
```
`test_recipes.py` takes about 15 seconds. `f2` reads a tracked tree (above), so run the tests from a checkout or an archive of one.

The tests write nothing outside a private temporary directory.
