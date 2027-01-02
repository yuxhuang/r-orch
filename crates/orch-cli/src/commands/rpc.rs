//! The CLI's serialized socket lane and typed error bridge.
//!
//! Commands retain the presentation layer's core `Result` while the single
//! exit boundary recovers the client error from its source. No error is
//! classified by parsing text, and unknown mutation outcomes are never retried.
pub mod write_reconciliation;

use std::path::{Path, PathBuf};

use orch_client::lane::{Connection, Protocol};
use orch_client::protocol3::call::{CancelError, OriginalOutcome};
use orch_client::{ClientConfig, ClientError, NoDaemon};
use orch_core::error::{Error, Result};
use orch_proto::ops::{Op, OpClass};
use serde::{Serialize, de::DeserializeOwned};
use tokio::sync::{Mutex, MutexGuard};

pub struct Rpc {
    pub project_root: PathBuf,
    pub agent_id: Option<String>,
    client: Mutex<Connection>,
}

impl Rpc {
    pub async fn connect(cli: &crate::tree::Cli, cwd: &Path) -> Result<Self> {
        let config = ClientConfig::from_env(cwd.to_path_buf())
            .and_then(|config| config.with_agent(cli.agent.as_deref()))
            .map_err(client_error)?;
        let agent_id = config
            .caller
            .agent_id
            .as_ref()
            .map(|id| id.as_str().to_owned());
        let client = Connection::connect(&config).await.map_err(client_error)?;
        let project_root = client.project().root.clone();
        Ok(Self {
            project_root,
            agent_id,
            client: Mutex::new(client),
        })
    }

    pub async fn request<A: Op>(&self, args: A) -> Result<A::Output> {
        let mut lane = self.client.lock().await;
        let joined_write = lane.protocol() == Protocol::V3
            && matches!(A::CLASS, OpClass::Mutate | OpClass::Destructive);
        lane.request(args).await.map_err(|error| {
            client_error(if joined_write {
                write_reconciliation::joined_failure(error)
            } else {
                error
            })
        })
    }

    /// Convert a presentation/domain input to a closed, bounded protocol DTO
    /// before it reaches the wire. This also rejects unrecognized fields.
    pub async fn call<A: Op + DeserializeOwned>(&self, input: impl Serialize) -> Result<A::Output> {
        self.request::<A>(arguments(input)?).await
    }

    pub(crate) async fn lane(&self) -> MutexGuard<'_, Connection> {
        self.client.lock().await
    }

    /// Wrap an already-open selected connection for an in-process peer.
    #[cfg(test)]
    pub(crate) fn from_connection(project_root: PathBuf, client: Connection) -> Self {
        Self {
            project_root,
            agent_id: None,
            client: Mutex::new(client),
        }
    }

    /// Wrap an already-connected client (the in-process daemon harness).
    #[cfg(test)]
    pub(crate) fn from_client(project_root: PathBuf, client: orch_client::Client) -> Self {
        Self {
            project_root,
            agent_id: None,
            client: Mutex::new(Connection::from_v2(client)),
        }
    }
}

/// Report the original operation using its typed outcome before retiring the call.
pub(crate) fn observation_failure<T: Serialize>(
    root: &Path,
    failure: CancelError<T>,
) -> (ClientError, Option<String>) {
    use orch_proto::error::NoDaemonDetail;
    let (mut error, original, report) = match failure {
        CancelError::OriginalRemote(body) => return (ClientError::Remote(*body), None),
        CancelError::Client { error, original } => (*error, original, None),
        CancelError::CancelRefused { refusal, original } => (
            ClientError::Connection(NoDaemon::no_daemon(
                &root.to_string_lossy(),
                NoDaemonDetail::RequestOutcomeUnknown,
            )),
            original,
            Some(format!(
                "Observation cancellation refused: {}",
                ClientError::Remote(*refusal)
            )),
        ),
    };
    if !original.is_unknown()
        && let ClientError::Connection(NoDaemon::NoDaemon { detail, .. }) = &mut error
        && *detail == NoDaemonDetail::RequestOutcomeUnknown
    {
        *detail = NoDaemonDetail::ConnectionLost;
    }
    let original = original_report(&original);
    (
        error,
        Some(match report {
            Some(report) => format!("{report}. {original}"),
            None => original,
        }),
    )
}

pub(crate) fn original_report<T: Serialize>(original: &OriginalOutcome<T>) -> String {
    match original {
        OriginalOutcome::Ok(value) => match serde_json::to_string(value) {
            Ok(payload) => format!("Original operation completed: {payload}"),
            Err(_) => "Original operation completed".to_owned(),
        },
        OriginalOutcome::Remote(body) => format!(
            "Original operation: {} ({:?})",
            orch_proto::path::escape_controls(body.message.as_str()),
            body.execution,
        ),
        OriginalOutcome::Unknown => "Original operation outcome is unknown".to_owned(),
        OriginalOutcome::NotExecuted => "Original read was not executed".to_owned(),
    }
}

pub fn arguments<T: DeserializeOwned>(input: impl Serialize) -> Result<T> {
    let value = serde_json::to_value(input)
        .map_err(|error| Error::other(format!("cannot encode daemon arguments: {error}")))?;
    serde_json::from_value(value).map_err(|error| Error::invalid_arguments(error.to_string()))
}

/// `agent.create` arguments for a domain create input. The domain keeps `env`
/// as a map; the wire carries it as a bounded list of `{name, value}` pairs.
pub fn agent_create_args(
    mut input: orch_domain::CreateAgentInput,
) -> Result<orch_proto::ops::args::AgentCreateArgs> {
    let env = input.env.take();
    let mut value = serde_json::to_value(input)
        .map_err(|error| Error::other(format!("cannot encode daemon arguments: {error}")))?;
    if let Some(env) = env {
        value["env"] = env
            .into_iter()
            .map(|(name, value)| serde_json::json!({ "name": name, "value": value }))
            .collect();
    }
    arguments(value)
}

pub fn argument_error(error: impl std::fmt::Display) -> Error {
    Error::invalid_arguments(error.to_string())
}

/// The display keeps the client's own text, so a command that reports a
/// failure inline (`Failed to create agent "x": …`) still says why.
pub fn client_error(error: ClientError) -> Error {
    Error::Io {
        context: error.to_string(),
        path: None,
        source: std::io::Error::other(error),
    }
}

pub(crate) fn recover_client_error(error: &Error) -> Option<&ClientError> {
    match error {
        Error::Io { source, .. } => source.get_ref()?.downcast_ref::<ClientError>(),
        _ => None,
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use orch_client::protocol3::ordinary::OrdinarySession;
    use orch_proto::error::{ErrorBody, ErrorCode, Execution, NoDaemonDetail};
    use orch_proto::frame::{MAX_FRAME_BYTES, RequestId};
    use orch_proto::handshake::{
        Caller, CallerKind, HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES, SessionMode, Welcome,
    };
    use orch_proto::ndjson::{FrameReader, write_frame};
    use orch_proto::ops::args;
    use serde_json::{Value, json};
    use tokio::io::BufReader;

    /// One session whose peer reads a single `A`, answers with `reply` and
    /// then sees the session close without a second request. `None` drops the
    /// connection instead. Await the script after the session is dropped.
    pub(crate) async fn scripted_lane<A: Op>(
        protocol: Protocol,
        reply: impl FnOnce(RequestId) -> Option<Value> + Send + 'static,
    ) -> (tempfile::TempDir, Connection, tokio::task::JoinHandle<()>) {
        let root = tempfile::tempdir().expect("an invented project");
        std::fs::create_dir(root.path().join(".orchestry")).expect("the fixture state directory");
        let project =
            orch_client::Project::discover(root.path(), None).expect("the fixture project");
        let (client, peer) = tokio::io::duplex(8192);
        let script = tokio::spawn(async move {
            let (reader, mut writer) = tokio::io::split(peer);
            let mut reader = FrameReader::new(BufReader::new(reader));
            let hello: HelloFrame = serde_json::from_slice(
                &reader
                    .read_line(MAX_HANDSHAKE_BYTES)
                    .await
                    .expect("read the hello")
                    .expect("one hello"),
            )
            .expect("decode the hello");
            let welcome = Welcome {
                protocol: hello.hello.protocol,
                binary: orch_proto::bounded::BoundedString::new(orch_proto::BINARY_VERSION)
                    .expect("the version fits"),
                project_id: hello.hello.project_id,
                project_root: hello.hello.project_root,
                instance: "fixture-instance".try_into().expect("the instance fits"),
                pid: 42,
                compatible: true,
                stop_state: None,
            };
            write_frame(
                &mut writer,
                &HandshakeReply::welcome(welcome),
                MAX_HANDSHAKE_BYTES,
            )
            .await
            .expect("write the welcome");
            let line = reader
                .read_line(MAX_FRAME_BYTES)
                .await
                .expect("read the request");
            let request: Value =
                serde_json::from_slice(&line.expect("one request")).expect("decode the request");
            assert_eq!(request["req"]["op"], A::NAME);
            let id = serde_json::from_value(request["id"].clone()).expect("request id");
            if let Some(frame) = reply(id) {
                write_frame(&mut writer, &frame, MAX_FRAME_BYTES)
                    .await
                    .expect("write the reply");
                assert!(
                    reader
                        .read_line(MAX_FRAME_BYTES)
                        .await
                        .expect("read to EOF")
                        .is_none()
                );
            }
        });
        let caller = Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        };
        let lane = match protocol {
            Protocol::V2 => Connection::from_v2(
                orch_client::Client::from_stream(project, client, caller, SessionMode::Normal)
                    .await
                    .expect("connect the file lane"),
            ),
            Protocol::V3 => Connection::from_v3(
                OrdinarySession::from_stream(project, client, caller, SessionMode::Normal)
                    .await
                    .expect("connect the joined lane"),
            ),
        };
        (root, lane, script)
    }

    async fn scripted_request<A: Op>(
        protocol: Protocol,
        args: A,
        reply: impl FnOnce(RequestId) -> Option<Value> + Send + 'static,
    ) -> Result<A::Output> {
        let (_root, lane, script) = scripted_lane::<A>(protocol, reply).await;
        let rpc = Rpc {
            project_root: lane.project().root.clone(),
            agent_id: None,
            client: Mutex::new(lane),
        };
        let result = rpc.request(args).await;
        drop(rpc);
        script.await.expect("the peer saw one request");
        result
    }

    fn context_write() -> args::ContextSetArgs {
        arguments(json!({"key": "fixture-key", "value": "fixture-value"}))
            .expect("valid context write")
    }

    pub(crate) fn fixture_error(
        id: RequestId,
        code: ErrorCode,
        execution: Execution,
        exit: i32,
    ) -> Value {
        let mut body = ErrorBody::new(code, "fixture-private-message", execution)
            .with_hint("fixture-private-hint");
        body.exit_code = exit;
        json!({"id": id, "err": body})
    }

    #[tokio::test]
    async fn joined_write_diagnostics_preserve_execution_and_exit() {
        for (code, execution, exit, expected) in [
            (
                ErrorCode::Overloaded,
                Execution::NotExecuted,
                7,
                "Change was not executed.",
            ),
            (
                ErrorCode::ShuttingDown,
                Execution::NotExecuted,
                7,
                "Change was not executed: the daemon is shutting down.",
            ),
            (
                ErrorCode::Overloaded,
                Execution::Unknown,
                7,
                "The daemon could not establish whether the change ran.",
            ),
            (
                ErrorCode::StorageUnavailable,
                Execution::Unknown,
                1,
                "The daemon could not establish whether the change ran.",
            ),
            (
                ErrorCode::General,
                Execution::Completed,
                6,
                "Change committed. Its result is unavailable.",
            ),
        ] {
            let failure = scripted_request(Protocol::V3, context_write(), move |id| {
                Some(fixture_error(id, code, execution, exit))
            })
            .await
            .expect_err("the write has no result");
            let typed = recover_client_error(&failure).expect("typed CLI error");
            assert!(matches!(typed, ClientError::Remote(body)
                if body.code == code && body.execution == execution && body.hint.is_none()));
            assert_eq!(typed.exit_code(), exit);
            assert_eq!(typed.render(false), format!("  ✕ {expected}"));
            assert_eq!(failure.to_string(), expected);
        }
    }

    #[tokio::test]
    async fn joined_write_without_a_terminal_reply_remains_unknown_at_exit_seven() {
        let args = args::ContextDeleteArgs {
            key: "fixture-key".try_into().expect("valid key"),
        };
        let failure = scripted_request(Protocol::V3, args, |_| None)
            .await
            .expect_err("the peer dropped the reply");
        let typed = recover_client_error(&failure).expect("typed CLI error");
        let ClientError::Connection(lost) = typed else {
            panic!("a lost reply stays a transport failure: {typed:?}");
        };
        assert!(matches!(
            lost,
            NoDaemon::NoDaemon {
                detail: NoDaemonDetail::RequestOutcomeUnknown,
                ..
            }
        ));
        assert!(matches!(
            write_reconciliation::WriteOutcome::from_reply(Err(ClientError::Connection(
                lost.clone()
            ))),
            write_reconciliation::WriteOutcome::Unknown(None)
        ));
        assert_eq!(typed.exit_code(), 7);
        let person = typed.render(false);
        assert!(person.starts_with("  ✕ Cannot confirm the orch request outcome for "));
        assert!(person.ends_with(
            " (request outcome unknown)\n    the request may have been applied; inspect state before retrying."
        ));
        assert_eq!(
            typed.render(true),
            format!("{person} Report this to the owner and stop.")
        );
    }

    /// The typed error a joined write reports for one daemon refusal.
    async fn joined_refusal(code: ErrorCode, message: &'static str) -> ErrorBody {
        let failure = scripted_request(Protocol::V3, context_write(), move |id| {
            let body =
                ErrorBody::new(code, message, Execution::NotExecuted).with_hint("invented hint");
            Some(json!({"id": id, "err": body}))
        })
        .await
        .expect_err("a refusal");
        match recover_client_error(&failure).expect("typed CLI error") {
            ClientError::Remote(body) => body.clone(),
            other => panic!("a daemon refusal stays one: {other:?}"),
        }
    }

    #[tokio::test]
    async fn a_proven_joined_refusal_keeps_the_daemon_message_and_hint() {
        for (code, message) in [
            (ErrorCode::InvalidArguments, "invalid title: it is empty"),
            (ErrorCode::NotFound, "Task not found: tsk_invented"),
            (ErrorCode::Conflict, "agent \"x\" inherits project eco"),
            (
                ErrorCode::StaleRevision,
                "stale revision for task tsk_invented",
            ),
            (
                ErrorCode::NotPermitted,
                "operation is not permitted for this session",
            ),
            (ErrorCode::LockConflict, "storage lock conflict"),
            (ErrorCode::General, "no agents configured"),
        ] {
            let body = joined_refusal(code, message).await;
            assert_eq!(body.code, code);
            assert_eq!(body.execution, Execution::NotExecuted);
            assert_eq!(body.exit_code, code.exit_code());
            assert_eq!(
                ClientError::Remote(body).render(false),
                format!("  ✕ {message}\n    invented hint")
            );
        }
    }

    #[tokio::test]
    async fn a_joined_refusal_without_a_clear_reason_says_the_change_did_not_run() {
        for (code, message, expected, hint) in [
            (
                ErrorCode::Overloaded,
                "storage overloaded",
                "Change was not executed: daemon or storage overloaded.",
                None,
            ),
            (
                ErrorCode::Overloaded,
                "a backup is already running",
                "Change was not executed.",
                None,
            ),
            (
                ErrorCode::ShuttingDown,
                "daemon is stopping",
                "Change was not executed: the daemon is shutting down.",
                None,
            ),
            (
                ErrorCode::StorageUnavailable,
                "storage unavailable",
                "Change was not executed: storage unavailable.",
                Some("restart the daemon"),
            ),
            (
                ErrorCode::QuotaExceeded,
                "free disk space is below the floor",
                "Change was not executed: storage quota exceeded.",
                None,
            ),
        ] {
            let body = joined_refusal(code, message).await;
            assert_eq!(body.code, code);
            assert_eq!(body.execution, Execution::NotExecuted);
            assert_eq!(body.exit_code, code.exit_code());
            assert_eq!(body.message.as_str(), expected);
            assert_eq!(body.hint.as_deref(), hint);
        }
    }

    #[tokio::test]
    async fn a_joined_queue_refusal_keeps_its_1_0_wording() {
        let queue = "daemon operation queue is full or admission timed out";
        let body = joined_refusal(ErrorCode::Overloaded, queue).await;
        assert_eq!(body.message.as_str(), queue);
        assert_eq!(body.execution, Execution::NotExecuted);
        assert_eq!(body.exit_code, 7);
    }

    #[tokio::test]
    async fn legacy_writes_and_joined_reads_keep_their_diagnostics() {
        let refusal = |id| {
            Some(fixture_error(
                id,
                ErrorCode::Overloaded,
                Execution::NotExecuted,
                7,
            ))
        };
        let write = scripted_request(Protocol::V2, context_write(), refusal).await;
        let read = scripted_request(
            Protocol::V3,
            args::ContextGetArgs {
                key: "fixture-key".try_into().expect("valid key"),
            },
            refusal,
        )
        .await;
        for failure in [write, read] {
            let error = failure.expect_err("a refusal");
            let typed = recover_client_error(&error).expect("typed CLI error");
            assert_eq!(typed.exit_code(), 7);
            assert_eq!(
                typed.render(false),
                "  ✕ fixture-private-message\n    fixture-private-hint"
            );
        }
    }

    #[tokio::test]
    async fn joined_write_success_keeps_its_result() {
        let result = scripted_request(Protocol::V3, context_write(), |id| {
            Some(json!({
                "id": id,
                "ok": {
                    "revision": 2,
                    "key": "fixture-key",
                    "value": "fixture-value",
                    "created_at": "2026-01-01T00:00:00Z",
                    "updated_at": "2026-01-01T00:00:00Z"
                },
                "commit_seq": 7
            }))
        })
        .await
        .expect("the successful result");
        let entry = result.expect("the retained entry");
        assert_eq!(entry.key, "fixture-key");
        assert_eq!(entry.value, "fixture-value");
    }

    #[test]
    fn the_exit_boundary_recovers_the_original_typed_no_daemon_error() {
        let failure = ClientError::Connection(orch_client::NoDaemon::no_daemon(
            "/tmp/project",
            NoDaemonDetail::NoSocket,
        ));
        let expected = failure.render(true);
        let error = client_error(failure);
        let recovered = recover_client_error(&error).unwrap();
        assert_eq!(recovered.exit_code(), 7);
        assert_eq!(recovered.render(true), expected);
        assert!(recover_client_error(&Error::other("daemon request failed")).is_none());
    }

    #[test]
    fn an_inline_report_of_a_daemon_refusal_keeps_the_daemon_text() {
        let refusal = ClientError::Remote(orch_proto::error::ErrorBody::new(
            orch_proto::error::ErrorCode::Conflict,
            "agent \"x\" inherits project eco",
            orch_proto::error::Execution::NotExecuted,
        ));
        let error = client_error(refusal);
        assert_eq!(error.to_string(), "agent \"x\" inherits project eco");
        assert_eq!(recover_client_error(&error).unwrap().exit_code(), 1);
    }

    #[test]
    fn cancelled_observation_reports_the_original_payload_and_certainty() {
        use orch_proto::error::{ErrorBody, ErrorCode, Execution};
        use orch_proto::ops::results::TickResult;
        let refusal = ErrorBody::new(
            ErrorCode::NotPermitted,
            "invented denial",
            Execution::NotExecuted,
        );
        let cancelled = |original| {
            observation_failure(
                Path::new("/invented"),
                CancelError::CancelRefused {
                    refusal: Box::new(refusal.clone()),
                    original,
                },
            )
        };
        let (failure, report) = cancelled(OriginalOutcome::Ok(TickResult {
            launched: vec!["tsk_invented".into()],
        }));
        assert_eq!(failure.exit_code(), 7);
        let report = report.expect("the confirmed result is available");
        assert!(report.contains("invented denial"));
        assert!(report.contains(r#"{"launched":["tsk_invented"]}"#));
        let (_, report) = cancelled(OriginalOutcome::Remote(Box::new(refusal.clone())));
        assert!(report.expect("remote outcome").contains("NotExecuted"));
        let (_, report) = cancelled(OriginalOutcome::Unknown);
        assert!(
            report
                .expect("write outcome")
                .contains("outcome is unknown")
        );
        let (_, report) = cancelled(OriginalOutcome::NotExecuted);
        assert!(
            report
                .expect("read outcome")
                .contains("read was not executed")
        );
    }

    #[test]
    fn presentation_inputs_are_bounded_and_closed_before_a_request_is_sent() {
        assert!(arguments::<args::TaskGetArgs>(serde_json::json!({"id":"tsk_1"})).is_ok());
        let invalid =
            arguments::<args::TaskGetArgs>(serde_json::json!({"id":"tsk_1","extra":true}))
                .unwrap_err();
        assert_eq!(invalid.exit_code(), 2);
        assert!(arguments::<args::TaskGetArgs>(serde_json::json!({"id":"a".repeat(257)})).is_err());
    }

    #[test]
    fn a_created_agent_env_map_crosses_the_wire_as_ordered_pairs() {
        let input = orch_domain::CreateAgentInput {
            name: "boss".into(),
            adapter: "claude".into(),
            env: Some(
                [("B", "2"), ("A", "1")]
                    .map(|(k, v)| (k.into(), v.into()))
                    .into(),
            ),
            skills: Some(vec!["boss-only".into()]),
            ..Default::default()
        };
        let wire = agent_create_args(input).unwrap();
        let env: Vec<_> = wire
            .env
            .unwrap()
            .into_inner()
            .into_iter()
            .map(|e| (e.name.into_inner(), e.value.into_inner()))
            .collect();
        assert_eq!(env, [("B".into(), "2".into()), ("A".into(), "1".into())]);
        assert_eq!(wire.skills.unwrap().into_inner().len(), 1);
        let bare = orch_domain::CreateAgentInput {
            name: "plain".into(),
            adapter: "claude".into(),
            ..Default::default()
        };
        assert!(agent_create_args(bare).unwrap().env.is_none());
    }
}
