//! F-2 reader parity, cohort `generated`: the 20 documents the 1.0 file backend wrote under
//! `fixtures/storage/generated/small` (invented content, `cargo xtask fixture-gen`), read by the
//! shared, strict, organization and importer readers against
//! `fixtures/f2_parity/baseline_generated.json`, and the importer's reading of the whole tree.
//! See `PROVENANCE.md` beside the baseline.

mod f2_parity_support;

use f2_parity_support::{self as support, GENERATED, Reader};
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
