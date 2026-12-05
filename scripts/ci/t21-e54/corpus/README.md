# Synthetic public E54 corpus

The E54 replay feeds the YAML readers a fixed set of documents and compares what each reader does with frozen
expected rows. This directory holds the generators for those documents, so the corpus is built from public bytes
instead of being shipped as a capture. It is landed in slices, each independently checkable; this one carries
the generator conventions and the first recipe families (`core_lib`, then `e47` and `e48`, which stack on it).

## Layout

| Path | Role |
|---|---|
| `recipes/<family>.py` | one module per family; `generate()` yields `(label, document-bytes)` deterministically |
| `recipes/rust_source_pins.tsv` | one row per (recipe, Rust file): where the public source of a port lives, by git blob id |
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

`e47` and `e48` also use two private modules, `_e48_writer.py` (the repository's own task-file writer, from
`fs_utils.rs` and `task.rs`) and `_e48_libyaml.py` (the emitter that `serde_yaml_ng::to_string` drives). They are
Python ports of third-party code and are listed in `THIRD-PARTY-NOTICES.md`.

No module reads a file, a clock, the environment or the network; `e47` and `e48` import only the private helper
modules above and the standard library.

### Documents more than one family yields

A document is one document whatever family yields it, and the capture assigned each to the first family that yielded
it. `e47` yields 177 documents that `core_lib` yields; `e48` yields 502 that `core_lib` and `e47` yield. That leaves
7,747 documents first yielded by `e47`, and 2,174 by `e48`. The capture assigns 2,142 to `e48`: a later family of this
series, `infra_lib`, yields 32 of those 2,174 first. `test_recipes.py` pins the shared counts (`SharedDocuments`).

## Rust source lineage

A module header names the Rust files and items it ports. `recipes/rust_source_pins.tsv` pins every named file by git
blob id: recipe, repository path, blob id, a public commit that carries that blob at that path, its ref (`main` or
`pull/<n>`, an open draft PR) and the items (`fn`, `const`, `static`, `struct`) the recipe ports from it. The blob id is the
citation that survives a rebase, a squash or a force push; the commit says where it was fetched. The rows of this
slice are on `main` (`task.rs`, `fs_utils.rs`) or on the open reader PRs: 627 for `core_lib`, 628 and later for the `e47`
test files, 629 and later for `e48_line_separators.rs`, all of them on 632 too. A slice that carries these recipes
should land after or with those PRs, or accept the citation.

No module cites a commit that is on no public ref. A port is correct only if its documents hash to the identities in
`family_identities.tsv`, not because it reads like the Rust test.

The pin check against the public repository needs a clone and is off by default:

```
E54_SOURCE_REPO=<path of a clone of the public repository> python3 -I scripts/ci/t21-e54/corpus/test_recipes.py
```

`RustSources` then reads each row from that clone: the blob must be the blob at the cited path in the cited commit, and
every listed item must be defined in it. Without the variable that class is skipped and the run says so.

## Public fixture copies

`fixtures/` holds documents the readers' tests take from tracked files of this repository: the
organization templates, the examples, the `storage-v1` and `storage/generated` trees, the index-recovery sources and
the three `f2_decoder` task files. Each is a byte-for-byte copy; `INDEX.tsv` names its source (`main`, or for the
`f2_decoder` files the head commit of the open PR 631, where they are public until it merges: land this slice after or
with that PR, or re-cite them on `main`). `infra_lib` (a later slice) reads these copies, not the live tree, so a
change to a tracked file does not move a document. `test_fixtures.py` pins the digest of `INDEX.tsv`, so editing a copy
and its row together fails; with `E54_SOURCE_REPO` it also compares every copy with the public bytes.

## Run

```
python3 -I scripts/ci/t21-e54/corpus/test_recipes.py
python3 -I scripts/ci/t21-e54/corpus/test_fixtures.py
```

The tests take a few seconds and write nothing.
