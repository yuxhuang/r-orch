//! Inactive protocol-3 write outcomes (T17, R51). CLI commands still use v2.
//!
//! This module classifies the reply to a write and sends nothing. Sending, and
//! the one automatic resend, belong to [`orch_client::protocol3`], whose module
//! documentation states what must be proven before its first use.

use std::path::Path;

use orch_client::{ClientError, NoDaemon};
use orch_proto::error::{ErrorBody, ErrorCode, Execution, NoDaemonDetail, exit};
use orch_proto::v3::response::OkFrame3;
use serde::Serialize;
use serde_json::value::RawValue;

/// The receipt for a write, or the evidence explaining why it is unavailable.
/// A replay describes the stored logical request. The reply alone cannot
/// attribute it to an earlier invocation that lost its reply.
pub enum WriteOutcome {
    Applied(Box<RawValue>),
    Replayed(Box<RawValue>),
    ReplayTruncated,
    CompletedWithoutResult(ErrorCode),
    NotExecuted(ErrorCode),
    Unknown(Option<ErrorCode>),
    DaemonUnavailable,
}

impl WriteOutcome {
    /// Classify what the client returned for one write.
    pub fn from_reply(reply: Result<OkFrame3, ClientError>) -> Self {
        match reply {
            Ok(frame) => {
                // Keep the original result bytes, but reject duplicate members
                // before a downstream JSON reader can silently choose one.
                if frame.check().is_err()
                    || crate::document_input::parse_json(
                        Path::new("<daemon result>"),
                        frame.ok.get().as_bytes(),
                    )
                    .is_err()
                {
                    return Self::Unknown(None);
                }
                match (frame.replayed, frame.result_truncated) {
                    (_, true) => Self::ReplayTruncated,
                    (true, false) => Self::Replayed(frame.ok),
                    (false, false) => Self::Applied(frame.ok),
                }
            }
            Err(error) => Self::from_failure(&error),
        }
    }

    fn from_failure(error: &ClientError) -> Self {
        match error {
            ClientError::Remote(error) => match error.execution {
                Execution::Completed => Self::CompletedWithoutResult(error.code),
                Execution::NotExecuted => Self::NotExecuted(error.code),
                Execution::Unknown => Self::Unknown(Some(error.code)),
            },
            ClientError::InvalidArguments(_) => Self::NotExecuted(ErrorCode::InvalidArguments),
            ClientError::Connection(NoDaemon::NotInitialized) => {
                Self::NotExecuted(ErrorCode::NotInitialized)
            }
            ClientError::Connection(NoDaemon::NoDaemon {
                detail: NoDaemonDetail::RequestOutcomeUnknown,
                ..
            }) => Self::Unknown(None),
            ClientError::Connection(_) => Self::DaemonUnavailable,
        }
    }

    fn code(&self) -> Option<ErrorCode> {
        match *self {
            Self::CompletedWithoutResult(code) | Self::NotExecuted(code) => Some(code),
            Self::Unknown(code) => code,
            _ => None,
        }
    }

    fn execution(&self) -> Execution {
        match self {
            Self::Applied(_)
            | Self::Replayed(_)
            | Self::ReplayTruncated
            | Self::CompletedWithoutResult(_) => Execution::Completed,
            Self::NotExecuted(_) | Self::DaemonUnavailable => Execution::NotExecuted,
            Self::Unknown(_) => Execution::Unknown,
        }
    }

    /// Preserve typed daemon exits. A lost terminal still uses transport exit 7.
    pub fn exit_code(&self) -> i32 {
        self.code().map_or_else(
            || match self {
                Self::Unknown(_) | Self::DaemonUnavailable => exit::NO_DAEMON,
                _ => 0,
            },
            ErrorCode::exit_code,
        )
    }

    /// Fixed human diagnostic. The command can present a retained result
    /// separately using its own result formatter.
    pub fn diagnostic(&self) -> &'static str {
        match self {
            Self::Applied(_) => "Change completed.",
            Self::Replayed(_) => "Replayed the stored result of the logical request.",
            Self::ReplayTruncated => "Replayed the committed request. Its result was not retained.",
            Self::CompletedWithoutResult(_) => "Change committed. Its result is unavailable.",
            Self::NotExecuted(ErrorCode::Conflict) => {
                "Change not executed because it conflicts with existing state."
            }
            Self::NotExecuted(ErrorCode::StaleRevision) => {
                "Change not executed because the expected revision is stale."
            }
            Self::NotExecuted(ErrorCode::ShuttingDown) => {
                "Change was not executed: the daemon is shutting down."
            }
            Self::NotExecuted(ErrorCode::StorageUnavailable) => {
                "Change was not executed: storage unavailable."
            }
            Self::NotExecuted(ErrorCode::QuotaExceeded) => {
                "Change was not executed: storage quota exceeded."
            }
            Self::NotExecuted(_) => "Change was not executed.",
            Self::Unknown(Some(_)) => "The daemon could not establish whether the change ran.",
            Self::Unknown(None) => "Change outcome is unknown because no usable reply arrived.",
            Self::DaemonUnavailable => {
                "Could not open a usable daemon session. No change was sent."
            }
        }
    }

    /// The returned result, if available. An actual JSON null is still a result.
    pub fn result(&self) -> Option<&RawValue> {
        match self {
            Self::Applied(result) | Self::Replayed(result) => Some(result),
            _ => None,
        }
    }

    /// JSON presentation. Report the retained result separately from the
    /// diagnostic. Omit the result when unavailable, including on truncation.
    pub fn json(&self) -> impl Serialize + '_ {
        #[derive(Serialize)]
        struct Report<'a> {
            execution: Execution,
            #[serde(skip_serializing_if = "Option::is_none")]
            code: Option<ErrorCode>,
            message: &'static str,
            replayed: bool,
            result_truncated: bool,
            #[serde(skip_serializing_if = "Option::is_none")]
            result: Option<&'a RawValue>,
        }

        Report {
            execution: self.execution(),
            code: self.code(),
            message: self.diagnostic(),
            replayed: matches!(self, Self::Replayed(_) | Self::ReplayTruncated),
            result_truncated: matches!(self, Self::ReplayTruncated),
            result: self.result(),
        }
    }
}

/// The daemon's two admission refusals. Matching a whole message selects the
/// wording only: whether the write ran comes from the typed execution.
const QUEUE_REFUSAL: &str = "daemon operation queue is full or admission timed out";
const STORAGE_REFUSAL: &str = "storage overloaded";

/// Present a joined write failure through the CLI's and the MCP
/// bridge's existing typed error.
///
/// A refusal that proves the write did not run keeps the daemon's message and
/// hint, which say why. So does a transport failure, whose own text carries the
/// inspect-before-retry and agent stop guidance. Fixed text replaces only the
/// replies that do not tell the user what happened to the change.
pub(crate) fn joined_failure(error: ClientError) -> ClientError {
    let ClientError::Remote(refused) = &error else {
        return error;
    };
    let outcome = WriteOutcome::from_failure(&error);
    let message = match outcome {
        // Overload also answers a busy backup, export or repeated key. Only an
        // admission refusal may read as one a caller can send again.
        WriteOutcome::NotExecuted(ErrorCode::Overloaded) => match refused.message.as_str() {
            QUEUE_REFUSAL => return error,
            STORAGE_REFUSAL => "Change was not executed: daemon or storage overloaded.",
            _ => outcome.diagnostic(),
        },
        WriteOutcome::NotExecuted(
            ErrorCode::ShuttingDown | ErrorCode::StorageUnavailable | ErrorCode::QuotaExceeded,
        ) => outcome.diagnostic(),
        WriteOutcome::NotExecuted(_) => return error,
        _ => outcome.diagnostic(),
    };
    let mut body = ErrorBody::new(
        outcome.code().unwrap_or(ErrorCode::General),
        message,
        outcome.execution(),
    );
    // Keep the client's actual exit, which can differ from the code's default.
    body.exit_code = error.exit_code();
    if matches!(
        outcome,
        WriteOutcome::NotExecuted(ErrorCode::StorageUnavailable)
    ) {
        body = body.with_hint("restart the daemon");
    }
    ClientError::Remote(body)
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_proto::frame::RequestId;
    use serde_json::json;

    fn remote(code: ErrorCode, execution: Execution) -> WriteOutcome {
        WriteOutcome::from_reply(Err(ClientError::Remote(
            ErrorBody::new(
                code,
                "fixture-key-secret and fixture-request-body",
                execution,
            )
            .with_hint("fixture-key-secret and fixture-request-body"),
        )))
    }

    fn transport_unknown() -> WriteOutcome {
        WriteOutcome::from_reply(Err(ClientError::Connection(NoDaemon::no_daemon(
            "fixture-request-body",
            NoDaemonDetail::RequestOutcomeUnknown,
        ))))
    }

    fn report(outcome: &WriteOutcome) -> serde_json::Value {
        let json = serde_json::to_string(&outcome.json()).unwrap();
        for secret in ["fixture-key-secret", "fixture-request-body"] {
            assert!(!outcome.diagnostic().contains(secret));
            assert!(!json.contains(secret));
        }
        serde_json::from_str(&json).unwrap()
    }

    #[test]
    fn write_execution_depends_on_proof_not_the_error_category() {
        for (code, wire, exit) in [
            (ErrorCode::StorageUnavailable, "storage_unavailable", 1),
            (ErrorCode::Overloaded, "overloaded", 7),
            (ErrorCode::Conflict, "conflict", 1),
            (ErrorCode::StaleRevision, "stale_revision", 1),
            (ErrorCode::NotPermitted, "not_permitted", 2),
        ] {
            let refused = remote(code, Execution::NotExecuted);
            assert!(matches!(refused, WriteOutcome::NotExecuted(actual) if actual == code));
            assert_eq!(refused.exit_code(), exit);
            assert_eq!(report(&refused)["execution"], "not_executed");
            assert_eq!(report(&refused)["code"], wire);

            let ambiguous = remote(code, Execution::Unknown);
            assert!(matches!(ambiguous, WriteOutcome::Unknown(Some(actual)) if actual == code));
            assert_eq!(ambiguous.exit_code(), exit);
            assert_eq!(report(&ambiguous)["execution"], "unknown");
            assert_eq!(report(&ambiguous)["code"], wire);
            assert_ne!(refused.diagnostic(), ambiguous.diagnostic());
        }
    }

    #[test]
    fn transport_unknown_differs_from_a_typed_error_and_an_unsent_write() {
        let unknown = transport_unknown();
        let remote = remote(ErrorCode::Overloaded, Execution::Unknown);
        let unsent = WriteOutcome::from_reply(Err(ClientError::Connection(NoDaemon::no_daemon(
            "fixture-request-body",
            NoDaemonDetail::NoSocket,
        ))));
        for outcome in [&unknown, &remote, &unsent] {
            assert_eq!(outcome.exit_code(), 7);
        }
        assert!(matches!(unknown, WriteOutcome::Unknown(None)));
        assert_eq!(report(&unknown)["execution"], "unknown");
        assert!(report(&unknown).get("code").is_none());
        assert_eq!(report(&remote)["code"], "overloaded");
        assert_ne!(unknown.diagnostic(), remote.diagnostic());
        assert_eq!(report(&unsent)["execution"], "not_executed");
        assert!(unsent.diagnostic().contains("No change was sent"));
    }

    #[test]
    fn an_oversized_return_error_can_prove_commit_without_a_result() {
        let outcome = remote(ErrorCode::General, Execution::Completed);
        let report = report(&outcome);
        assert_eq!(report["execution"], "completed");
        assert_eq!(report["code"], "general");
        assert_eq!(report["replayed"], false);
        assert_eq!(report["result_truncated"], false);
        assert!(report.get("result").is_none());
        assert_eq!(outcome.exit_code(), 1);
        assert!(outcome.diagnostic().contains("result is unavailable"));
    }

    #[test]
    fn a_null_result_and_a_truncated_replay_remain_distinct() {
        let id = RequestId(std::num::NonZeroU64::MIN);
        for (frame, replayed, truncated, result) in [
            (
                OkFrame3::applied(id, serde_json::value::to_raw_value(&()).unwrap(), 0),
                false,
                false,
                Some(json!(null)),
            ),
            (
                OkFrame3::replay(id, serde_json::value::to_raw_value(&()).unwrap(), 0),
                true,
                false,
                Some(json!(null)),
            ),
            (OkFrame3::replay_without_result(id, 0), true, true, None),
            (
                OkFrame3::replay(
                    id,
                    serde_json::value::to_raw_value(&json!({"revision":7})).unwrap(),
                    0,
                ),
                true,
                false,
                Some(json!({"revision":7})),
            ),
        ] {
            let outcome = WriteOutcome::from_reply(Ok(frame));
            let report = report(&outcome);
            assert_eq!(outcome.exit_code(), 0);
            assert_eq!(report["execution"], "completed");
            assert_eq!(report["replayed"], replayed);
            assert_eq!(report["result_truncated"], truncated);
            assert_eq!(report.get("result"), result.as_ref());
            assert!(report.get("commit_seq").is_none());
            if replayed {
                assert!(outcome.diagnostic().contains("Replayed"));
            }
            if truncated {
                assert!(outcome.diagnostic().contains("not retained"));
            }
        }
    }

    #[test]
    fn duplicate_result_members_never_produce_a_completion_diagnostic() {
        let id = RequestId(std::num::NonZeroU64::MIN);
        let raw =
            RawValue::from_string(r#"{"record":[{"revision":1,"revision":2}]}"#.into()).unwrap();
        let outcome = WriteOutcome::from_reply(Ok(OkFrame3::applied(id, raw, 0)));
        assert!(matches!(outcome, WriteOutcome::Unknown(None)));
        assert_eq!(outcome.exit_code(), 7);
        assert!(report(&outcome).get("result").is_none());
    }
}
