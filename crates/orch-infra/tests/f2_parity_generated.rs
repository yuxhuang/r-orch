//! F-2 reader parity, cohort `generated`: the 20 documents the 1.0 file backend wrote under
//! `fixtures/storage/generated/small` (invented content, `cargo xtask fixture-gen`), read by the
//! shared, strict, organization and importer readers against
//! `fixtures/f2_parity/baseline_generated.json`, and the importer's reading of the whole tree.
//! See `PROVENANCE.md` beside the baseline.

mod f2_parity_support;

use f2_parity_support::{self as support, GENERATED, Kind, Read, Reader};
use serde_json::{Value as Json, json};
use std::fs;

#[test]
fn the_baseline_binds_exactly_the_public_documents_it_was_recorded_from() {
    support::the_baseline_binds_exactly_the_documents_it_was_recorded_from(&GENERATED);
}

#[tokio::test]
async fn every_corpus_document_reads_as_recorded_on_the_shared_reader() {
    support::corpus_reader_matches_baseline(&GENERATED, Reader::Shared).await;
}

#[tokio::test]
async fn every_corpus_document_reads_as_recorded_on_the_strict_reader() {
    support::corpus_reader_matches_baseline(&GENERATED, Reader::Strict).await;
}

#[tokio::test]
async fn every_corpus_document_reads_as_recorded_on_the_organization_reader() {
    support::corpus_reader_matches_baseline(&GENERATED, Reader::Organization).await;
}

#[tokio::test]
async fn every_corpus_document_is_accepted_or_refused_by_the_importer_as_recorded() {
    support::corpus_reader_matches_baseline(&GENERATED, Reader::Importer).await;
}

#[tokio::test]
async fn every_entity_reads_to_its_recorded_typed_value_through_the_store_reader_and_the_strict_reader()
 {
    support::every_entity_reads_to_its_recorded_typed_value(&GENERATED).await;
}

#[tokio::test]
async fn every_config_reads_through_the_store_to_the_recorded_value_merged_over_the_defaults() {
    support::every_config_reads_through_the_store_to_the_recorded_value_merged_over_the_defaults(
        &GENERATED,
    )
    .await;
}

#[tokio::test]
async fn the_importer_reads_each_whole_fixture_tree_as_recorded() {
    support::the_importer_reads_each_whole_fixture_tree_as_recorded(&GENERATED).await;
}

// Re-recording the baseline. Not a check. Run it only on the baseline decoder:
//
//   F2_PARITY_RECORD_COMMIT=<commit> F2_PARITY_RECORD_TREE=<tree> \
//     cargo test -p orch-infra --test f2_parity_generated -- --ignored record_baseline
//
// then refresh the digest in PROVENANCE.md.
#[tokio::test]
#[ignore = "rewrites the committed baseline; run by hand on the baseline decoder, see its comment"]
async fn record_baseline() {
    support::record(&GENERATED).await;
}

#[test]
fn the_orch_written_files_are_marked_as_generated() {
    // The root is only that when the generator's marker says so; `cargo xtask fixture-gen --check`
    // is the byte-for-byte proof, recorded in PROVENANCE.md.
    let marker =
        fs::read_to_string(support::repo().join("fixtures/storage/generated/.orch-fixture-gen"))
            .expect("the generator's marker");
    assert_eq!(marker, "orch fixture-gen corpus v1\n");
    assert_eq!(
        support::corpus(&GENERATED).len(),
        20,
        "12 tasks, 4 agents, 2 goals, 1 team, 1 config"
    );
}

// ---------------------------------------------------------------------------------------
// Scalar spellings, written by hand.
//
// The recorded baselines above hold only the spellings the corpus happens to use. These tables
// do not come from a baseline or from any reader: the expected value of each spelling is written
// here from the YAML core schema as the 1.0 decoder reads it, so a reader that stops (or starts)
// resolving one spelling fails a named case on the readers it applies to. Tags are the readers'
// own business and are exercised in `f2_parity_readers.rs`.

/// An ordinary task, so the importer has a document it can only accept or refuse by the budgets.
const TASK: &str = "id: tsk_a\ntitle: t\ndescription: d\nstatus: todo\npriority: 1\n\
    created_at: '2025-01-01T00:00:00.000Z'\nupdated_at: '2025-01-01T00:00:00.000Z'\n\
    attempts: 0\nmax_attempts: 3\n";

fn task_json(flag: &Json) -> Json {
    json!({
        "id": "tsk_a", "title": "t", "description": "d", "status": "todo", "priority": 1,
        "created_at": "2025-01-01T00:00:00.000Z", "updated_at": "2025-01-01T00:00:00.000Z",
        "attempts": 0, "max_attempts": 3, "flag": flag
    })
}

/// The shared and strict readers build `want`; the organization reader builds it too, except that
/// it refuses any null; the importer accepts the document.
async fn flag_reads_as(source: &str, want: Json) {
    let doc = format!("{TASK}flag: {source}\n");
    for reader in Reader::ALL {
        let got = support::read(reader, doc.as_bytes(), Kind::Task, "tsk_a.yml").await;
        let ctx = format!("`flag: {source}` on the {} reader", reader.name());
        match (reader, &got) {
            (Reader::Importer, _) => assert_eq!(got, Read::Accepted, "{ctx}"),
            (Reader::Organization, Read::Refused { text, .. }) if want.is_null() => {
                assert!(text.contains("Explicit null is invalid"), "{ctx}: {text}");
            }
            (Reader::Organization, _) if want.is_null() => panic!("{ctx}: not refused: {got:?}"),
            _ => assert_eq!(got, Read::Value(task_json(&want)), "{ctx}"),
        }
    }
}

#[tokio::test]
async fn every_plain_boolean_spelling_reads_as_its_boolean_on_all_four_readers() {
    for (source, want) in [
        ("true", true),
        ("True", true),
        ("TRUE", true),
        ("false", false),
        ("False", false),
        ("FALSE", false),
    ] {
        flag_reads_as(source, json!(want)).await;
    }
}

#[tokio::test]
async fn every_plain_null_spelling_reads_as_null_and_the_organization_reader_refuses_it() {
    for source in ["~", "null", "Null", "NULL", ""] {
        flag_reads_as(source, Json::Null).await;
    }
}

#[tokio::test]
async fn a_spelling_that_is_not_one_of_the_six_booleans_or_four_nulls_reads_as_text() {
    // Near misses of every accepted spelling, and the YAML 1.1 words the 1.0 decoder never took.
    for source in [
        "tRUE", "TRue", "fALSE", "FaLSE", "nULL", "NuLL", "nuLL", "yes", "Yes", "no", "off", "on",
        "y", "n", "~~", "nil",
    ] {
        flag_reads_as(source, json!(source)).await;
    }
}

#[tokio::test]
async fn a_quoted_or_block_spelling_stays_text_on_all_four_readers() {
    for (source, text) in [
        ("'true'", "true"),
        ("\"True\"", "True"),
        ("'TRUE'", "TRUE"),
        ("'false'", "false"),
        ("\"False\"", "False"),
        ("'FALSE'", "FALSE"),
        ("'~'", "~"),
        ("\"null\"", "null"),
        ("'Null'", "Null"),
        ("\"NULL\"", "NULL"),
        ("''", ""),
        ("|-\n  FALSE", "FALSE"),
        (">-\n  Null", "Null"),
    ] {
        flag_reads_as(source, json!(text)).await;
    }
}
