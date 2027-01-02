//! Inactive protocol-3 agent changes (spec R45 to R48, R51, R134).
//! Active frontends still use the v2 client.
//!
//! Each change builds one request for [`protocol3::invoke`]. The caller supplies
//! the key, and the existing transport owns resend, the budget and outcome
//! classification. Its limits on keys that predate the call still apply.
//! The result body is returned undecoded, including a replay with no result.
//! Callers that decode a body must first refuse duplicate members.

use std::fmt;

use crate::{ClientConfig, ClientError, Project, Transport, protocol3};
use orch_proto::frame::RequestId;
use orch_proto::handshake::{Caller, SessionMode};
use orch_proto::ops::{
    Op, Request,
    args::{
        AgentAutonomousArgs, AgentCreateArgs, AgentDisableArgs, AgentEnableArgs, AgentRemoveArgs,
        AgentUpdateFieldsArgs,
    },
};
use orch_proto::v3::{
    key::RequestKey, request::RequestFrame3, response::OkFrame3, revision::Revision,
};

/// One change to an agent. Changes to a stored agent may carry an expected
/// revision. Creation has no stored revision to compare.
#[derive(Clone)]
pub enum AgentChange {
    Create(AgentCreateArgs),
    UpdateFields {
        args: AgentUpdateFieldsArgs,
        expected_revision: Option<Revision>,
    },
    Remove {
        args: AgentRemoveArgs,
        expected_revision: Option<Revision>,
    },
    Enable {
        args: AgentEnableArgs,
        expected_revision: Option<Revision>,
    },
    Disable {
        args: AgentDisableArgs,
        expected_revision: Option<Revision>,
    },
    Autonomous {
        args: AgentAutonomousArgs,
        expected_revision: Option<Revision>,
    },
}

impl AgentChange {
    fn operation(&self) -> &'static str {
        match self {
            Self::Create(..) => AgentCreateArgs::NAME,
            Self::UpdateFields { .. } => AgentUpdateFieldsArgs::NAME,
            Self::Remove { .. } => AgentRemoveArgs::NAME,
            Self::Enable { .. } => AgentEnableArgs::NAME,
            Self::Disable { .. } => AgentDisableArgs::NAME,
            Self::Autonomous { .. } => AgentAutonomousArgs::NAME,
        }
    }
}

impl fmt::Debug for AgentChange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AgentChange")
            .field("operation", &self.operation())
            .finish()
    }
}

/// One keyed agent change, including the caller's correlation id.
#[derive(Clone)]
pub struct KeyedAgentChange {
    pub id: RequestId,
    pub change: AgentChange,
    pub key: RequestKey,
}

impl fmt::Debug for KeyedAgentChange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeyedAgentChange")
            .field("operation", &self.change.operation())
            .field("id", &self.id)
            .finish()
    }
}

impl KeyedAgentChange {
    fn into_frame(self) -> RequestFrame3 {
        let (req, expected_revision) = match self.change {
            AgentChange::Create(args) => (Request::AgentCreate(args), None),
            AgentChange::UpdateFields {
                args,
                expected_revision,
            } => (Request::AgentUpdateFields(args), expected_revision),
            AgentChange::Remove {
                args,
                expected_revision,
            } => (Request::AgentRemove(args), expected_revision),
            AgentChange::Enable {
                args,
                expected_revision,
            } => (Request::AgentEnable(args), expected_revision),
            AgentChange::Disable {
                args,
                expected_revision,
            } => (Request::AgentDisable(args), expected_revision),
            AgentChange::Autonomous {
                args,
                expected_revision,
            } => (Request::AgentAutonomous(args), expected_revision),
        };
        RequestFrame3 {
            id: self.id,
            key: Some(self.key),
            req,
            expected_revision,
            page: None,
            agent_limit: Default::default(),
        }
    }
}

/// [`protocol3::invoke`] for one agent change.
pub async fn invoke(
    config: &ClientConfig,
    change: KeyedAgentChange,
) -> Result<OkFrame3, ClientError> {
    protocol3::invoke(config, change.into_frame()).await
}

/// [`protocol3::invoke_with_transport`] for one agent change.
pub async fn invoke_with_transport<T: Transport + 'static>(
    project: &Project,
    caller: &Caller,
    mode: SessionMode,
    change: KeyedAgentChange,
    connect: impl AsyncFnMut() -> Result<T, ClientError>,
) -> Result<OkFrame3, ClientError> {
    protocol3::invoke_with_transport(project, caller, mode, change.into_frame(), connect).await
}

#[cfg(test)]
#[path = "../tests/support/isolated_project.rs"]
pub(crate) mod isolated_project;

#[cfg(test)]
mod tests {
    use super::isolated_project::{self, isolated_project_case};

    use super::*;
    use orch_proto::bounded::{BoundedString, BoundedVec, Id, MAX_TEXT_BYTES, Text};
    use orch_proto::error::{ErrorBody, ErrorCode, Execution};
    use orch_proto::frame::MAX_FRAME_BYTES;
    use orch_proto::handshake::{
        self, CallerKind, HandshakeReply, HelloFrame, ProjectId, Session, Welcome,
    };
    use orch_proto::ndjson::{self, FrameReader};
    use orch_proto::v3::{PROTOCOL, response::ErrFrame3};
    use std::collections::VecDeque;
    use tokio::io::{AsyncWriteExt, BufReader, DuplexStream};

    const KEY: &str = "fixture-agent-change-key";

    #[test]
    fn debug_shows_only_change_metadata() {
        const MARKER: &str = "s6-debug-argument";
        let id = || Id::new(MARKER).unwrap();
        let revision = Revision::new(734);
        let cases = [
            (
                "agent.create",
                AgentChange::Create(AgentCreateArgs {
                    name: BoundedString::new(MARKER).unwrap(),
                    adapter: id(),
                    role: Some(BoundedString::new(MARKER).unwrap()),
                    command: Some(BoundedString::new(MARKER).unwrap()),
                    model: Some(id()),
                    effort: Some(orch_domain::ReasoningEffort::High),
                    approval_policy: Some(orch_domain::ApprovalPolicy::Manual),
                    max_turns: Some(731),
                    timeout_ms: Some(733),
                    stall_timeout_ms: Some(733),
                    env: Some(
                        BoundedVec::new(vec![orch_proto::ops::args::EnvVar {
                            name: id(),
                            value: BoundedString::new(MARKER).unwrap(),
                        }])
                        .unwrap(),
                    ),
                    system_prompt: Some(BoundedString::new(MARKER).unwrap()),
                    workspace_mode: Some(orch_domain::WorkspaceMode::Isolated),
                    skills: Some(BoundedVec::new(vec![id()]).unwrap()),
                    prompt_mode: Some(orch_domain::PromptMode::Eco),
                    role_summary: Some(BoundedString::new(MARKER).unwrap()),
                }),
            ),
            (
                "agent.update_fields",
                AgentChange::UpdateFields {
                    args: AgentUpdateFieldsArgs {
                        id: id(),
                        name: Some(BoundedString::new(MARKER).unwrap()),
                        adapter: Some(id()),
                        role: Some(BoundedString::new(MARKER).unwrap()),
                        command: Some(BoundedString::new(MARKER).unwrap()),
                        model: Some(orch_proto::ops::args::FieldPatch::Set(id())),
                        effort: Some(orch_proto::ops::args::FieldPatch::Set(
                            orch_domain::ReasoningEffort::High,
                        )),
                        approval_policy: Some(orch_domain::ApprovalPolicy::Manual),
                        prompt_mode: Some(orch_proto::ops::args::FieldPatch::Set(
                            orch_domain::PromptMode::Eco,
                        )),
                        role_summary: Some(orch_proto::ops::args::FieldPatch::Set(
                            BoundedString::new(MARKER).unwrap(),
                        )),
                    },
                    expected_revision: revision,
                },
            ),
            (
                "agent.remove",
                AgentChange::Remove {
                    args: AgentRemoveArgs { id: id() },
                    expected_revision: revision,
                },
            ),
            (
                "agent.enable",
                AgentChange::Enable {
                    args: AgentEnableArgs { id: id() },
                    expected_revision: revision,
                },
            ),
            (
                "agent.disable",
                AgentChange::Disable {
                    args: AgentDisableArgs { id: id() },
                    expected_revision: revision,
                },
            ),
            (
                "agent.autonomous",
                AgentChange::Autonomous {
                    args: AgentAutonomousArgs {
                        id: id(),
                        enabled: Some(true),
                    },
                    expected_revision: revision,
                },
            ),
        ];

        let request_id = RequestId(std::num::NonZeroU64::new(735).unwrap());
        for (operation, change) in cases {
            assert_eq!(
                format!("{change:?}"),
                format!("AgentChange {{ operation: {operation:?} }}"),
            );
            let keyed = KeyedAgentChange {
                id: request_id,
                change,
                key: RequestKey::new("s6-debug-request-key").unwrap(),
            };
            assert_eq!(
                format!("{keyed:?}"),
                format!("KeyedAgentChange {{ operation: {operation:?}, id: {request_id:?} }}"),
            );
        }
    }

    fn keyed(change: AgentChange) -> KeyedAgentChange {
        KeyedAgentChange {
            id: RequestId(std::num::NonZeroU64::new(7).unwrap()),
            change,
            key: RequestKey::new(KEY).unwrap(),
        }
    }

    // Independent wire expectations for every variant. One pass uses exact
    // revisions where allowed, the other exercises the absent revision.
    fn cases_with_revision(revision: Option<Revision>) -> Vec<(AgentChange, serde_json::Value)> {
        use serde_json::json;
        let id = Id::new("agt_fixture").unwrap();
        let args = |value: serde_json::Value| {
            let mut value = value;
            if let Some(revision) = revision {
                value["expected_revision"] = json!(revision.get());
            }
            value
        };
        let create = json!({
            "name": "fixture agent", "adapter": "shell",
            "role": "test role", "env": [{"name": "FIXTURE_FLAG", "value": "fixture value"}],
            "skills": ["fixture-skill"], "max_turns": 2
        });
        let update = json!({
            "id": "agt_fixture", "name": "renamed fixture",
            "model": "clear", "role_summary": {"set": "test summary"}
        });
        vec![
            (
                AgentChange::Create(serde_json::from_value(create.clone()).unwrap()),
                json!({"op": "agent.create", "args": create}),
            ),
            (
                AgentChange::UpdateFields {
                    args: serde_json::from_value(update.clone()).unwrap(),
                    expected_revision: revision,
                },
                json!({"op": "agent.update_fields", "args": args(update)}),
            ),
            (
                AgentChange::Remove {
                    args: AgentRemoveArgs { id: id.clone() },
                    expected_revision: revision,
                },
                json!({"op": "agent.remove", "args": args(json!({"id": "agt_fixture"}))}),
            ),
            (
                AgentChange::Enable {
                    args: AgentEnableArgs { id: id.clone() },
                    expected_revision: revision,
                },
                json!({"op": "agent.enable", "args": args(json!({"id": "agt_fixture"}))}),
            ),
            (
                AgentChange::Disable {
                    args: AgentDisableArgs { id: id.clone() },
                    expected_revision: revision,
                },
                json!({"op": "agent.disable", "args": args(json!({"id": "agt_fixture"}))}),
            ),
            (
                AgentChange::Autonomous {
                    args: AgentAutonomousArgs {
                        id: id.clone(),
                        enabled: Some(false),
                    },
                    expected_revision: revision,
                },
                json!({"op": "agent.autonomous", "args": args(json!({"id": "agt_fixture", "enabled": false}))}),
            ),
            (
                AgentChange::Autonomous {
                    args: AgentAutonomousArgs { id, enabled: None },
                    expected_revision: revision,
                },
                json!({"op": "agent.autonomous", "args": args(json!({"id": "agt_fixture"}))}),
            ),
        ]
    }

    fn cases() -> impl Iterator<Item = (AgentChange, serde_json::Value)> {
        cases_with_revision(Revision::new(12))
            .into_iter()
            .chain(cases_with_revision(None).into_iter().skip(1))
    }

    /// What the scripted daemon does with the one request of a connection.
    #[derive(Debug, Clone, Copy)]
    enum Reply {
        Drop,
        Applied,
        Replay,
        Line(&'static str),
        Refusal(ErrorCode, Execution),
    }

    /// One connection to a scripted daemon; the task returns the request line.
    fn peer(
        reply: Reply,
        project_id: ProjectId,
        caller: Caller,
    ) -> (DuplexStream, tokio::task::JoinHandle<Vec<u8>>) {
        let (client, server) = tokio::io::duplex(4096);
        let task = tokio::spawn(async move {
            let (reader, mut writer) = tokio::io::split(server);
            let mut io = FrameReader::new(BufReader::new(reader));
            let HelloFrame { hello } = io
                .read(handshake::MAX_HANDSHAKE_BYTES)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(hello.protocol, PROTOCOL);
            assert_eq!(hello.project_id, project_id);
            assert_eq!(
                hello.session_identity().unwrap(),
                Session {
                    caller,
                    mode: SessionMode::Normal
                }
            );
            let welcome = Welcome {
                protocol: PROTOCOL,
                binary: BoundedString::new(orch_proto::BINARY_VERSION).unwrap(),
                project_id: hello.project_id,
                project_root: hello.project_root,
                instance: Id::new("test-instance").unwrap(),
                pid: 1,
                compatible: true,
                stop_state: None,
            };
            ndjson::write_frame(
                &mut writer,
                &HandshakeReply::welcome(welcome),
                handshake::MAX_HANDSHAKE_BYTES,
            )
            .await
            .unwrap();
            let bytes = io.read_line(MAX_FRAME_BYTES).await.unwrap().unwrap();
            let id = RequestFrame3::decode(&bytes).unwrap().id;
            let body = || serde_json::value::to_raw_value(&"original result").unwrap();
            let ok = match reply {
                Reply::Drop => return bytes,
                Reply::Refusal(code, execution) => {
                    let frame = ErrFrame3 {
                        id,
                        err: ErrorBody::new(code, "fixture refusal", execution),
                    };
                    ndjson::write_frame(&mut writer, &frame, MAX_FRAME_BYTES)
                        .await
                        .unwrap();
                    return bytes;
                }
                Reply::Applied => OkFrame3::applied(id, body(), 42),
                Reply::Replay => OkFrame3::replay(id, body(), 42),
                Reply::Line(line) => {
                    writer.write_all(line.as_bytes()).await.unwrap();
                    return bytes;
                }
            };
            ndjson::write_frame(&mut writer, &ok, MAX_FRAME_BYTES)
                .await
                .unwrap();
            bytes
        });
        (client, task)
    }

    /// Run one change against one scripted connection per reply. Exactly that
    /// many dials must be made; the request line of each is returned.
    async fn run(
        change: KeyedAgentChange,
        replies: &[Reply],
    ) -> (Result<OkFrame3, ClientError>, Vec<Vec<u8>>) {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let project = Project::discover(root.path(), None).unwrap();
        let caller = Caller {
            kind: CallerKind::Cli,
            agent_id: Some(Id::new("agt_fixture_caller").unwrap()),
            pid: None,
        };
        let (mut connections, peers): (VecDeque<_>, Vec<_>) = replies
            .iter()
            .map(|&reply| peer(reply, project.id, caller.clone()))
            .unzip();
        let outcome =
            invoke_with_transport(&project, &caller, SessionMode::Normal, change, async || {
                Ok(connections.pop_front().expect("unexpected dial"))
            })
            .await;
        assert!(
            connections.is_empty(),
            "a scripted attempt was not made: {outcome:?}"
        );
        let mut sent = Vec::new();
        for peer in peers {
            sent.push(peer.await.unwrap());
        }
        (outcome, sent)
    }

    fn assert_unknown(error: ClientError) {
        assert!(
            matches!(
                error,
                ClientError::Connection(crate::NoDaemon::NoDaemon {
                    detail: orch_proto::error::NoDaemonDetail::RequestOutcomeUnknown,
                    ..
                })
            ),
            "{error:?}"
        );
    }

    #[tokio::test]
    async fn a_lost_reply_is_followed_by_one_identical_request() {
        for (change, req) in cases() {
            let wire = format!(r#"{{"id":7,"key":"{KEY}","req":{req}}}"#);
            let (outcome, sent) = run(keyed(change), &[Reply::Drop, Reply::Replay]).await;
            let ok = outcome.unwrap();
            assert_eq!(
                (ok.replayed, ok.result_truncated, ok.ok.get()),
                (true, false, "\"original result\""),
                "{wire}"
            );
            assert_eq!(sent[0], sent[1], "{wire}");
            assert_eq!(
                RequestFrame3::decode(&sent[0]).unwrap(),
                RequestFrame3::parse(&wire).unwrap()
            );
            // Omitted means absent from the arguments, not sent as null.
            assert_eq!(
                std::str::from_utf8(&sent[0])
                    .unwrap()
                    .contains("expected_revision"),
                wire.contains("expected_revision"),
                "{wire}"
            );
        }
    }

    #[tokio::test]
    async fn a_first_refusal_keeps_its_evidence_and_is_not_resent() {
        for (change, _) in cases() {
            for (code, execution) in [
                (ErrorCode::StaleRevision, Execution::NotExecuted),
                (ErrorCode::Conflict, Execution::NotExecuted),
                (ErrorCode::NotPermitted, Execution::NotExecuted),
                (ErrorCode::Overloaded, Execution::Unknown),
                (ErrorCode::StorageUnavailable, Execution::Unknown),
                (ErrorCode::General, Execution::Completed),
            ] {
                let reply = Reply::Refusal(code, execution);
                let (outcome, _) = run(keyed(change.clone()), &[reply]).await;
                let Err(ClientError::Remote(body)) = outcome else {
                    panic!("{change:?} {code:?}: {outcome:?}");
                };
                assert_eq!(body, ErrorBody::new(code, "fixture refusal", execution));
            }
        }
    }

    #[tokio::test]
    async fn after_one_resend_only_an_application_or_a_replay_settles_it() {
        for (change, _) in cases() {
            for second in [
                Reply::Drop,
                Reply::Refusal(ErrorCode::StaleRevision, Execution::NotExecuted),
                Reply::Refusal(ErrorCode::Conflict, Execution::NotExecuted),
                Reply::Refusal(ErrorCode::NotPermitted, Execution::NotExecuted),
            ] {
                // A third dial would panic: two connections are queued.
                let (outcome, sent) = run(keyed(change.clone()), &[Reply::Drop, second]).await;
                assert_unknown(outcome.unwrap_err());
                assert_eq!(sent[0], sent[1]);
            }
            let (outcome, _) = run(keyed(change), &[Reply::Drop, Reply::Applied]).await;
            assert!(!outcome.unwrap().replayed);
        }
    }

    #[tokio::test]
    async fn null_outcomes_preserve_the_frame_and_distinguish_truncation() {
        // The two replay frames differ only in the truncation flag.
        for (line, commit_seq, replayed, truncated) in [
            (
                "{\"id\":7,\"ok\":null,\"commit_seq\":41,\"replayed\":false,\"result_truncated\":false}\n",
                41,
                false,
                false,
            ),
            (
                "{\"id\":7,\"ok\":null,\"commit_seq\":42,\"replayed\":true,\"result_truncated\":false}\n",
                42,
                true,
                false,
            ),
            (
                "{\"id\":7,\"ok\":null,\"commit_seq\":42,\"replayed\":true,\"result_truncated\":true}\n",
                42,
                true,
                true,
            ),
        ] {
            for (change, request) in cases() {
                for replies in [
                    &[Reply::Line(line)][..],
                    &[Reply::Drop, Reply::Line(line)][..],
                ] {
                    let (outcome, _) = run(keyed(change.clone()), replies).await;
                    let ok = outcome.unwrap_or_else(|err| panic!("{request}: {line}: {err}"));
                    assert_eq!(
                        (
                            ok.id.0.get(),
                            ok.commit_seq,
                            ok.replayed,
                            ok.result_truncated,
                            ok.ok.get()
                        ),
                        (7, commit_seq, replayed, truncated, "null"),
                        "{request}: {line}, attempts={}",
                        replies.len()
                    );
                }
            }
        }
    }

    #[tokio::test]
    async fn an_oversize_agent_request_is_refused_before_dial() {
        // Escaping the role expands it beyond the frame limit.
        let (AgentChange::Create(mut args), _) = cases().next().unwrap() else {
            panic!("expected create case");
        };
        args.role = Some(Text::new("\u{1}".repeat(MAX_TEXT_BYTES)).unwrap());
        let (outcome, _) = run(keyed(AgentChange::Create(args)), &[]).await;
        let Err(ClientError::InvalidArguments(message)) = outcome else {
            panic!("{outcome:?}");
        };
        assert_eq!(message, "invalid protocol 3 request frame");
    }

    isolated_project_case!(
        over_the_project_socket_an_absent_daemon_is_reported,
        isolated_over_the_project_socket_an_absent_daemon_is_reported,
        false
    );

    #[tokio::test]
    #[ignore = "child entry, selected by the isolated fixture parent"]
    async fn isolated_over_the_project_socket_an_absent_daemon_is_reported() {
        isolated_project::create_discovery_run();
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        std::fs::write(
            root.path().join(".orch-project"),
            "proj_agent_change_fixture\n",
        )
        .expect("write the invented project pointer");
        let config = ClientConfig {
            cwd: root.path().to_path_buf(),
            project_root: Some(root.path().to_path_buf()),
            socket: Some(root.path().join("absent.sock")),
            test_socket_root: None,
            caller: Caller {
                kind: CallerKind::Cli,
                agent_id: None,
                pid: None,
            },
            mode: SessionMode::Normal,
            agent_context: false,
        };
        let (change, _) = cases().next().unwrap();
        let error = invoke(&config, keyed(change)).await.unwrap_err();
        assert!(matches!(error, ClientError::Connection(_)), "{error:?}");
        // Exit 3, a directory that is no project, is a connection failure too.
        assert_eq!(error.exit_code(), 7, "{error:?}");
    }
}
