use std::sync::atomic::AtomicBool;

use orch_proto::error::{ErrorCode, Execution};
use orch_proto::ops::args::DocumentInput;

use super::*;

#[test]
fn only_a_refused_publication_is_known_to_have_written_nothing() {
    let path = std::path::Path::new("invented");
    for unwritten in [
        orch_core::Error::invalid_arguments("invented refusal"),
        orch_core::Error::serde("invented parse", path, std::fmt::Error),
    ] {
        assert_eq!(
            publication_error(unwritten).execution,
            Execution::NotExecuted
        );
    }
    for unsure in [
        orch_core::Error::io("invented", path, std::io::ErrorKind::Other.into()),
        // What a lost publication task answers.
        orch_core::Error::other("Template publication task: invented"),
    ] {
        assert_eq!(publication_error(unsure).execution, Execution::Unknown);
    }
}

#[tokio::test]
async fn a_document_that_cannot_be_read_ran_nothing() {
    let staging = StagingChanges::default();
    let live = AtomicBool::new(false);
    for input in [
        r#"{"format":"json"}"#,
        r#"{"format":"json","document":"{}","input_transfer":"tok_invented"}"#,
        r#"{"format":"json","input_transfer":"tok_invented"}"#,
        r#"{"format":"json","document":"[]"}"#,
        r#"{"format":"yaml","document":"a: ["}"#,
    ] {
        let parsed: DocumentInput = serde_json::from_str(input).expect("a literal input");
        let error = read(&staging, 1, &live, &parsed)
            .await
            .expect_err("no document");
        assert_eq!(error.execution, Execution::NotExecuted, "{input}");
    }
}

#[test]
fn a_cancelled_request_starts_no_write() {
    check_live(&AtomicBool::new(false)).expect("a live request");
    let error = check_live(&AtomicBool::new(true)).expect_err("a cancelled request");
    assert_eq!(error.code, ErrorCode::Conflict);
    assert_eq!(error.execution, Execution::NotExecuted);
}
