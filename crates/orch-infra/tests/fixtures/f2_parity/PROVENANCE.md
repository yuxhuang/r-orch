# F-2 fixture parity: provenance

Each `baseline_<cohort>.json` here holds what the four YAML readers (shared, strict, organization,
importer) made of every ordinary public YAML document of its cohort, recorded on the **baseline
decoder** (the `serde_yaml_ng`-based budgeted decoder that preceded the F-2 stack, with no vendor
tree and no dependency override). The tests `f2_parity_<cohort>.rs` use it as the oracle the
replacement reader must meet without being edited.

## Where the expected values come from

| Item | Value |
|---|---|
| Recorded on | the baseline decoder above. The `recorded_on` fields say its commit and tree are on a private line that is not in this repository. What this repository can show is that the F-2 reader reproduces every recorded value, which is what the cohort tests assert. |
| Recorded by | `record_baseline` in each cohort test, an `#[ignore]` test. Unless both `F2_PARITY_RECORD_COMMIT` and `F2_PARITY_RECORD_TREE` are set it returns without writing anything and still reports success, so check that `git status` shows the baseline file changed before trusting a recording. |
| Re-record | only on the baseline decoder. Re-recording on a replacement would make the expected values agree with whatever it does and prove nothing. |

Re-record one cohort on the baseline commit:

```text
F2_PARITY_RECORD_COMMIT=<commit> F2_PARITY_RECORD_TREE=<tree> \
  cargo test -p orch-infra --test f2_parity_<cohort> -- --ignored record_baseline
sha256sum crates/orch-infra/tests/fixtures/f2_parity/baseline_<cohort>.json
```

## The cohorts (48 documents), and what binds each

Each entry in a baseline has the SHA-256 and byte length of its source, its origin, its kind,
what each reader made of it, and, for an entity, its typed domain value. A test fails if the set of
documents differs from the set recorded or if any digest differs, so an expected value can never
outlive the bytes it was recorded from. Each cohort is one test binary with its own baseline file, so
each runs, and lands, on its own.

| Cohort (binary, baseline) | Root (relative to the repository root) | Documents | Origin |
|---|---|---:|---|
| `f2_parity_generated`, `baseline_generated.json` | `fixtures/storage/generated/small/.orchestry` | 20: 12 tasks, 4 agents, 2 goals, 1 team, 1 config | `cargo xtask fixture-gen` (spec R90, O10), seed 1. A seeded script drives the real 1.0 file backend in a private directory, so layout and bytes are what the 1.0 stores write; every value is invented. Marker: `fixtures/storage/generated/.orch-fixture-gen` (`orch fixture-gen corpus v1`). `cargo xtask fixture-gen --check` regenerates the corpus privately and compares exact bytes. |
| `f2_parity_storage_v1`, `baseline_storage_v1.json` | `fixtures/storage-v1` | 20: 10 tasks, 4 agents, 1 goal, 1 team, 4 configs, across five scenarios | hand-written, invented conformance corpus (spec O10, entry step B). One config (`merge-config`) carries an anchor and a merge key. |
| `f2_parity_examples`, `baseline_examples.json` | `crates/orch-infra/tests/fixtures/f2_decoder` and `examples/org-templates` | 3 tasks and 5 templates | `fs_utils::write_yaml` from invented tasks (its own `PROVENANCE.md` and `SHA256SUMS`), and the shipped organization-template and mutation examples |

No private project data is in any of them. Nothing is read from a home directory or from a real
`.orchestry`. The whole fixture trees are copied to a private temporary directory before the
importer reads them; the repository's directories are never written.

`fixtures/storage-v1/in-flight` is not read as a whole tree: its importer finding depends on whether
the invented pid in its `state.json` is alive on the machine that runs the test. Its YAML documents
are in the corpus.

## What else a baseline holds

* For every document, per reader: `value` (the JSON the reader built) or `accepted` (importer) or
  `refused` with the rule and limit when the reader carries one, or `not_applicable` (the importer
  has no kind for a template example). The corpus is ordinary, so nearly all outcomes are values;
  the one refusal is the organization reader on `examples/org-templates/mutations/org-patch.yaml`
  (a patch document that holds a null, which that reader does not admit).
* For every entity, `typed`: the value the entity's domain type (`Task`, `Agent`, `Goal`, `Team`)
  serialises back to. It is compared both through the strict reader and through `read_yaml`, the
  shared reader's typed entry that every store uses.
* For every whole tree: the importer's counts of tasks, agents, goals and teams, the run cap and the
  legacy-config bytes it read out of `config.yml`, the confirmation flag, and each refusal it listed.
* Config documents are also read through `FileConfigStore` (`read_raw` against the strict value;
  `read_merged` against the shared value laid over the current defaults, built at test time).

## Scalar spellings are written by hand, not recorded

A baseline holds only the spellings its documents happen to use. `f2_parity_generated.rs` therefore
also holds four tests whose expected values are written in the test from the YAML core schema, not
read from a baseline or from any reader: the six boolean spellings (`true`, `True`, `TRUE`, `false`,
`False`, `FALSE`) and the four null spellings (`~`, `null`, `Null`, `NULL`, and the empty value) as
plain scalars, near misses that stay text (`tRUE`, `nULL`, `yes`, ...), and quoted and block
controls (`'FALSE'`, `"Null"`, `|-` and `>-` blocks). Each is read by all four readers: the shared
and strict readers build the value, the organization reader builds it too but refuses every null,
and the importer accepts the document. Tagged spellings (`!!bool`, `!!null`, `!!str`) are applied by
the shared reader only; the other three refuse every tag (rule `tag` on the importer). They are
tested in `f2_parity_readers.rs`: the shared reader's value for each spelling, a refusal for a word
the tag does not admit (`!!bool tRUE`, `!!null nil`), and the refusal on the other three readers.

## What is not in here

Hostile documents (sizes at and over each real budget, alias and depth bombs, tags, directives,
anchor names, BOM and line endings at the real limits) are generated by the tests from a size or a
seed and are not stored. The tests in `f2_decoder_contract.rs` cover them on the shared, strict and
importer paths at the real limits; `f2_parity_readers.rs` adds the organization reader, small
injected limits, and stream-shape, spelling, per-document-identity, directive, BOM and line-ending
tables over all four readers, and the writer round trip.
