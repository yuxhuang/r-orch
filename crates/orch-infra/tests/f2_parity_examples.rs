//! F-2 reader parity, cohort `examples`: the three writer fixtures of `f2_decoder` and the five
//! shipped organization-template examples, read by the shared, strict, organization and importer
//! readers against `fixtures/f2_parity/baseline_examples.json`. See `PROVENANCE.md` beside the
//! baseline.

mod f2_parity_support;

use f2_parity_support::{self as support, COHORTS, EXAMPLES, Kind, Reader};

#[test]
fn the_baseline_binds_exactly_the_public_documents_it_was_recorded_from() {
    support::the_baseline_binds_exactly_the_documents_it_was_recorded_from(&EXAMPLES);
}

#[tokio::test]
async fn every_corpus_document_reads_as_recorded_on_the_shared_reader() {
    support::corpus_reader_matches_baseline(&EXAMPLES, Reader::Shared).await;
}

#[tokio::test]
async fn every_corpus_document_reads_as_recorded_on_the_strict_reader() {
    support::corpus_reader_matches_baseline(&EXAMPLES, Reader::Strict).await;
}

#[tokio::test]
async fn every_corpus_document_reads_as_recorded_on_the_organization_reader() {
    support::corpus_reader_matches_baseline(&EXAMPLES, Reader::Organization).await;
}

#[tokio::test]
async fn every_corpus_document_is_accepted_or_refused_by_the_importer_as_recorded() {
    support::corpus_reader_matches_baseline(&EXAMPLES, Reader::Importer).await;
}

#[tokio::test]
async fn every_entity_reads_to_its_recorded_typed_value_through_the_store_reader_and_the_strict_reader()
 {
    support::every_entity_reads_to_its_recorded_typed_value(&EXAMPLES).await;
}

// Re-recording the baseline. Not a check. Run it only on the baseline decoder:
//
//   F2_PARITY_RECORD_COMMIT=<commit> F2_PARITY_RECORD_TREE=<tree> \
//     cargo test -p orch-infra --test f2_parity_examples -- --ignored record_baseline
//
// then refresh the digest in PROVENANCE.md.
#[tokio::test]
#[ignore = "rewrites the committed baseline; run by hand on the baseline decoder, see its comment"]
async fn record_baseline() {
    support::record(&EXAMPLES).await;
}

#[test]
fn the_corpus_covers_every_entity_kind() {
    let docs: Vec<_> = COHORTS
        .iter()
        .flat_map(|cohort| support::corpus(cohort))
        .collect();
    assert_eq!(docs.len(), 48, "documents in all cohorts");
    for kind in [
        Kind::Task,
        Kind::Agent,
        Kind::Goal,
        Kind::Team,
        Kind::Config,
        Kind::Template,
    ] {
        assert!(
            docs.iter().any(|d| d.kind == kind),
            "no {} in the corpus",
            kind.name()
        );
    }
}
