//! F-2 reader parity, cohort `storage-v1`: the 20 documents of the hand-written conformance corpus
//! under `fixtures/storage-v1`, read by the shared, strict, organization and importer readers against
//! `fixtures/f2_parity/baseline_storage_v1.json`, and the importer's reading of each whole scenario
//! tree. See `PROVENANCE.md` beside the baseline.

mod f2_parity_support;

use f2_parity_support::{self as support, Kind, Read, Reader, STORAGE_V1, read, tree_summary};
use serde_json::json;
use std::fs;

#[test]
fn the_baseline_binds_exactly_the_public_documents_it_was_recorded_from() {
    support::the_baseline_binds_exactly_the_documents_it_was_recorded_from(&STORAGE_V1);
}

#[tokio::test]
async fn every_corpus_document_reads_as_recorded_on_the_shared_reader() {
    support::corpus_reader_matches_baseline(&STORAGE_V1, Reader::Shared).await;
}

#[tokio::test]
async fn every_corpus_document_reads_as_recorded_on_the_strict_reader() {
    support::corpus_reader_matches_baseline(&STORAGE_V1, Reader::Strict).await;
}

#[tokio::test]
async fn every_corpus_document_reads_as_recorded_on_the_organization_reader() {
    support::corpus_reader_matches_baseline(&STORAGE_V1, Reader::Organization).await;
}

#[tokio::test]
async fn every_corpus_document_is_accepted_or_refused_by_the_importer_as_recorded() {
    support::corpus_reader_matches_baseline(&STORAGE_V1, Reader::Importer).await;
}

#[tokio::test]
async fn every_entity_reads_to_its_recorded_typed_value_through_the_store_reader_and_the_strict_reader()
 {
    support::every_entity_reads_to_its_recorded_typed_value(&STORAGE_V1).await;
}

#[tokio::test]
async fn every_config_reads_through_the_store_to_the_recorded_value_merged_over_the_defaults() {
    support::every_config_reads_through_the_store_to_the_recorded_value_merged_over_the_defaults(
        &STORAGE_V1,
    )
    .await;
}

#[tokio::test]
async fn the_importer_reads_each_whole_fixture_tree_as_recorded() {
    support::the_importer_reads_each_whole_fixture_tree_as_recorded(&STORAGE_V1).await;
}

// Re-recording the baseline. Not a check. Run it only on the baseline decoder:
//
//   F2_PARITY_RECORD_COMMIT=<commit> F2_PARITY_RECORD_TREE=<tree> \
//     cargo test -p orch-infra --test f2_parity_storage_v1 -- --ignored record_baseline
//
// then refresh the digest in PROVENANCE.md.
#[tokio::test]
#[ignore = "rewrites the committed baseline; run by hand on the baseline decoder, see its comment"]
async fn record_baseline() {
    support::record(&STORAGE_V1).await;
}

#[tokio::test]
async fn the_merge_key_config_resolves_its_merge_on_every_reader_that_reads_it() {
    // Pinned by hand, not only by the baseline: `scheduling` takes the keys of
    // `scheduling_defaults` through `<<`, so a reader that built the value without merging
    // would show an empty `scheduling`.
    let bytes =
        fs::read(support::repo().join("fixtures/storage-v1/merge-config/.orchestry/config.yml"))
            .unwrap();
    let want = json!({
        "project": {"name": "synthetic-merge"},
        "scheduling_defaults": {"max_concurrent_agents": 3, "poll_interval_ms": 4321},
        "scheduling": {"max_concurrent_agents": 3, "poll_interval_ms": 4321},
        "legacy_extension": {"keep": ["alpha", "beta"], "nested": {"enabled": true}},
    });
    for r in [Reader::Shared, Reader::Strict, Reader::Organization] {
        assert_eq!(
            read(r, &bytes, Kind::Config, "config.yml").await,
            Read::Value(want.clone()),
            "{}",
            r.name()
        );
    }
    let tree = tree_summary("fixtures/storage-v1/merge-config").await;
    assert_eq!(
        tree["run_cap"],
        json!(3),
        "the importer's run cap, through the merge"
    );
    assert_eq!(tree["refusals"], json!([]));
}
