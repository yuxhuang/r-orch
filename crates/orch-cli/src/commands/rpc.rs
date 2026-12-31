//! The CLI's serialized socket lane and typed error bridge.
//!
//! Commands retain the presentation layer's core `Result` while the single
//! exit boundary recovers the client error from its source. No error is
//! classified by parsing text, and unknown mutation outcomes are never retried.
pub mod write_reconciliation;

use std::path::{Path, PathBuf};

use orch_client::lane::Connection;
use orch_client::protocol3::call::{CancelError, OriginalOutcome};
use orch_client::{ClientConfig, ClientError, NoDaemon};
use orch_core::error::{Error, Result};
use orch_proto::ops::Op;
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
        self.client
            .lock()
            .await
            .request(args)
            .await
            .map_err(client_error)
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
mod tests {
    use super::*;
    use orch_proto::{error::NoDaemonDetail, ops::args};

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
