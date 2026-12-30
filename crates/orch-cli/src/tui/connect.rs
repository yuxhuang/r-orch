//! How the dashboard reaches the daemon: a [`Connector`] opens one fresh,
//! authenticated [`Connection`] session per call.
//!
//! The dashboard needs more than one session at a time — the request lane the
//! draw thread drives, a `logs.follow` stream feeding the activity pane, and a
//! short-lived session per background job (history, model catalogue, a
//! prompt-mode write, an observed `run`) — so it holds a way to *open*
//! sessions rather than one session.
//!
//! Opening a session is the only thing a connector does. It never starts,
//! forks or executes anything (goal row 3, spec R4): production connectors go
//! through [`Connection::connect`], which only dials the socket recorded for the
//! project and fails with the frozen NoDaemon error when nothing answers.

use std::future::Future;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;

use orch_client::lane::Connection;
use orch_client::{Client, ClientConfig, ClientError};
use orch_proto::handshake::CallerKind;

/// A boxed connect future.
pub type ConnectFuture = Pin<Box<dyn Future<Output = Result<Client, ClientError>> + Send>>;
type SelectedFuture = Pin<Box<dyn Future<Output = Result<Connection, ClientError>> + Send>>;

/// Opens daemon sessions for one project. Cheap to clone.
#[derive(Clone)]
pub struct Connector {
    open: Arc<dyn Fn() -> SelectedFuture + Send + Sync>,
    project_root: PathBuf,
    agent_context: bool,
}

impl std::fmt::Debug for Connector {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("Connector")
            .field("project_root", &self.project_root)
            .field("agent_context", &self.agent_context)
            .finish_non_exhaustive()
    }
}

impl Connector {
    /// The production connector: [`Connection::connect`] with `config`, opened as
    /// `kind` (the TUI, or `orch web`'s preflight).
    ///
    /// The project root is resolved once here (discovery reads only the
    /// directory tree, never the daemon), so every message names the real
    /// root even from a subdirectory; the cwd stands in when it cannot be.
    pub fn from_config(config: ClientConfig, kind: CallerKind) -> Connector {
        let config = Arc::new(config.with_frontend(kind));
        let agent_context = config.agent_context;
        let project_root = config
            .project()
            .map(|project| project.root)
            .unwrap_or_else(|_| {
                config
                    .project_root
                    .clone()
                    .unwrap_or_else(|| config.cwd.clone())
            });
        Connector {
            open: Arc::new(move || {
                let config = Arc::clone(&config);
                Box::pin(async move { Connection::connect(&config).await })
            }),
            project_root,
            agent_context,
        }
    }

    /// Any other way of opening a session — the in-process daemon harness in
    /// tests. `open` must itself never start a daemon.
    pub fn new(
        project_root: PathBuf,
        agent_context: bool,
        open: impl Fn() -> ConnectFuture + Send + Sync + 'static,
    ) -> Connector {
        Connector {
            open: Arc::new(move || {
                let future = open();
                Box::pin(async move { future.await.map(Connection::from_v2) })
            }),
            project_root,
            agent_context,
        }
    }

    /// Selected sessions from an in-process peer. Live discovery selects no
    /// SQLite project yet, so [`Connector::from_config`] cannot reach one.
    #[cfg(test)]
    pub(crate) fn selected(
        project_root: PathBuf,
        open: impl Fn() -> SelectedFuture + Send + Sync + 'static,
    ) -> Connector {
        Connector {
            open: Arc::new(open),
            project_root,
            agent_context: false,
        }
    }

    /// Open a session for a protocol-2-only consumer.
    pub async fn connect(&self) -> Result<Client, ClientError> {
        self.connect_selected().await?.into_v2()
    }

    /// Open the ordinary session selected for the configured project.
    pub(crate) async fn connect_selected(&self) -> Result<Connection, ClientError> {
        (self.open)().await
    }

    /// Whether failures render in the agent variant (RT4/SE-1).
    pub fn agent_context(&self) -> bool {
        self.agent_context
    }

    /// The project this connector was built for, as given.
    pub fn project_root(&self) -> &std::path::Path {
        &self.project_root
    }
}

/// Is this a failure of the *session* — no daemon, a lost connection, a
/// poisoned lane — rather than an ordinary refusal of one request?
///
/// A session failure ends the dashboard and brings back the no-daemon
/// screen; an ordinary refusal is shown as `Failed: …` and the dashboard
/// carries on.
pub fn is_session_failure(error: &ClientError) -> bool {
    matches!(error, ClientError::Connection(_))
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_proto::error::{ErrorBody, ErrorCode, Execution};
    use orch_proto::frame::MAX_FRAME_BYTES;
    use orch_proto::handshake::{
        Caller, HandshakeReply, HelloFrame, MAX_HANDSHAKE_BYTES, SessionMode, Welcome,
    };
    use orch_proto::ndjson::{FrameReader, write_frame};
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};

    #[tokio::test]
    async fn selected_connector_keeps_configured_caller_project_and_socket_on_refusal() {
        let fixture = tempfile::tempdir().expect("invented project");
        let root = fixture.path().canonicalize().expect("project root");
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(root.join(".orchestry"))
            .expect("invented state directory");
        let endpoint = root.join("fixture.sock");
        let listener = tokio::net::UnixListener::bind(&endpoint).expect("fake transport listener");
        std::fs::set_permissions(&endpoint, std::fs::Permissions::from_mode(0o600))
            .expect("restrict fake socket");
        let config = ClientConfig {
            cwd: root.clone(),
            project_root: Some(root.clone()),
            socket: Some(endpoint),
            test_socket_root: Some(root.clone()),
            caller: Caller {
                kind: CallerKind::Cli,
                agent_id: Some(orch_proto::bounded::Id::new("agt_invented").expect("agent id")),
                pid: None,
            },
            mode: SessionMode::Normal,
            agent_context: true,
        };
        let project = config.project().expect("selected project");
        let peer = tokio::spawn(async move {
            let (stream, _) = listener.accept().await.expect("open the explicit endpoint");
            let (read, mut write) = stream.into_split();
            let mut read = FrameReader::new(tokio::io::BufReader::new(read));
            let hello: HelloFrame = read
                .read(MAX_HANDSHAKE_BYTES)
                .await
                .expect("read hello")
                .expect("hello");
            let identity = hello.hello.session_identity().expect("caller identity");
            assert_eq!(identity.caller.kind, CallerKind::Tui);
            assert_eq!(
                identity.caller.agent_id.as_ref().map(|id| id.as_str()),
                Some("agt_invented")
            );
            assert_eq!(hello.hello.project_id, project.id);
            assert_eq!(hello.hello.project_root.as_path(), project.root);
            assert_eq!(hello.hello.protocol, orch_proto::LOCAL_PROTOCOL);
            let instance = orch_proto::bounded::Id::new("fixture-tui").expect("instance");
            write_frame(
                &mut write,
                &HandshakeReply::welcome(Welcome {
                    protocol: hello.hello.protocol,
                    binary: hello.hello.binary,
                    project_id: hello.hello.project_id,
                    project_root: hello.hello.project_root,
                    instance,
                    pid: std::process::id(),
                    compatible: true,
                    stop_state: None,
                }),
                MAX_HANDSHAKE_BYTES,
            )
            .await
            .expect("write welcome");
            let frame: serde_json::Value = read
                .read(MAX_FRAME_BYTES)
                .await
                .expect("read ordinary request")
                .expect("ordinary request");
            assert_eq!(
                frame,
                serde_json::json!({"id":1,"req":{"op":"dispatch.set","args":{"dispatch":"off"}}})
            );
            write_frame(
                &mut write,
                &serde_json::json!({"id":1,"err":ErrorBody::new(
                    ErrorCode::NotPermitted, "invented owner-only operation", Execution::NotExecuted
                )}),
                MAX_FRAME_BYTES,
            )
            .await
            .expect("write refusal");
            assert!(
                read.read_line(MAX_FRAME_BYTES)
                    .await
                    .expect("wait for EOF")
                    .is_none()
            );
        });
        let connector = Connector::from_config(config, CallerKind::Tui);
        let mut connection = connector
            .connect_selected()
            .await
            .expect("selected ordinary lane");
        assert_eq!(connector.project_root(), root);
        assert_eq!(connection.welcome().instance.as_str(), "fixture-tui");
        let refusal = connection
            .dispatch(orch_proto::ops::args::DispatchSwitch::Off)
            .await
            .expect_err("preserve daemon refusal");
        assert!(
            matches!(refusal, ClientError::Remote(body) if body.code == ErrorCode::NotPermitted
            && body.execution == Execution::NotExecuted)
        );
        drop(connection);
        peer.await.expect("one selected socket and one request");
    }
}
