# Synthetic public E54 corpus

The E54 replay feeds the YAML readers a fixed set of documents and compares what each reader does with frozen
expected rows. This directory holds the generators for those documents, so the corpus is built from public bytes
instead of being shipped as a capture. It is landed in slices, each independently checkable; this one carries
the generator conventions and the first recipe family.

## Layout

| Path | Role |
|---|---|
| `recipes/<family>.py` | one module per family; `generate()` yields `(label, document-bytes)` deterministically |
| `family_identities.tsv` | one row per family: `family`, `outputs` (documents yielded), `documents` (distinct), `identity` |
| `test_recipes.py` | determinism, the pinned identities, the structure each family's Rust test relies on, privacy |

A document's identity is the lower-case hex SHA-256 of its bytes. A family's `identity` is the SHA-256 of its
distinct document identities, sorted, each followed by a line feed. The pinned value is the one the 1.0-era
capture produced for the same documents: a recipe is correct only if it reproduces those identities, not because
it reads like the Rust test it ports.

## Families in this slice

| Family | Outputs | Distinct documents | Rust sources |
|---|---|---|---|
| `core_lib` | 28,692 | 27,605 | the `orch-core` `definition_yaml` tests (cited by blob id in the module header) |

`core_lib` has no dependency outside the Python standard library and reads no file, clock, environment or network.

## Run

```
python3 -I scripts/ci/t21-e54/corpus/test_recipes.py
```

The tests take a few seconds and write nothing.
