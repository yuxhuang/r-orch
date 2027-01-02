//! The inactive message, context and goal change entry of protocol 3 (spec R45
//! to R48, R51, R134): `message.send`, `message.broadcast`,
//! `message.mark_read`, `context.set`, `context.delete`, `goal.create`,
//! `goal.update`, `goal.status` and `goal.delete`. Nothing calls it: active
//! frontends still use the v2 client.
//!
//! One request is built from typed arguments and handed to
//! [`protocol3::invoke`], so its resend rules, budget, frame limit and limits on
//! what a reply proves apply unchanged. The key is always the caller's: none is
//! generated or replaced here. To reconcile an unknown outcome the caller needs
//! that key and the same arguments and revision, and the parent's limits on a
//! key that predates a call apply.
//!
//! `context.delete` and `goal.delete` are destructive, and are built and resent
//! as the other changes are. A replay gives what the daemon stored under the
//! key, not that the entry is absent now. A key the daemon has dropped, after
//! the hour, is a new request that acts on what is stored then: an old
//! `context.delete` could remove an entry that was set again since.
//!
//! A reply to the only or first attempt is passed on as it came: a refusal keeps
//! its code and execution, which may itself be unknown. The result body of an
//! `ok` frame is returned undecoded, so whoever converts it has to refuse
//! duplicate members first.

use std::fmt;

use crate::{ClientConfig, ClientError, Project, Transport, protocol3};
use orch_proto::frame::RequestId;
use orch_proto::handshake::{Caller, SessionMode};
use orch_proto::ops::{
    Op, Request,
    args::{
        ContextDeleteArgs, ContextSetArgs, GoalCreateArgs, GoalDeleteArgs, GoalStatusArgs,
        GoalUpdateArgs, MessageBroadcastArgs, MessageMarkReadArgs, MessageSendArgs,
    },
};
use orch_proto::v3::{
    key::RequestKey, request::RequestFrame3, response::OkFrame3, revision::Revision,
};

/// One change to a message, a context entry or a goal. `context.set`,
/// `context.delete` and the changes of a stored goal may name the revision they
/// expect; without one they apply whatever the stored revision is. The other
/// operations compare no stored revision, so they have no place for one.
#[derive(Clone)]
pub enum CollaborationChange {
    MessageSend(MessageSendArgs),
    MessageBroadcast(MessageBroadcastArgs),
    MessageMarkRead(MessageMarkReadArgs),
    ContextSet {
        args: ContextSetArgs,
        expected_revision: Option<Revision>,
    },
    GoalCreate(GoalCreateArgs),
    GoalUpdate {
        args: GoalUpdateArgs,
        expected_revision: Option<Revision>,
    },
    GoalStatus {
        args: GoalStatusArgs,
        expected_revision: Option<Revision>,
    },
    ContextDelete {
        args: ContextDeleteArgs,
        expected_revision: Option<Revision>,
    },
    GoalDelete {
        args: GoalDeleteArgs,
        expected_revision: Option<Revision>,
    },
}

impl CollaborationChange {
    fn operation(&self) -> &'static str {
        match self {
            Self::MessageSend(..) => MessageSendArgs::NAME,
            Self::MessageBroadcast(..) => MessageBroadcastArgs::NAME,
            Self::MessageMarkRead(..) => MessageMarkReadArgs::NAME,
            Self::ContextSet { .. } => ContextSetArgs::NAME,
            Self::GoalCreate(..) => GoalCreateArgs::NAME,
            Self::GoalUpdate { .. } => GoalUpdateArgs::NAME,
            Self::GoalStatus { .. } => GoalStatusArgs::NAME,
            Self::ContextDelete { .. } => ContextDeleteArgs::NAME,
            Self::GoalDelete { .. } => GoalDeleteArgs::NAME,
        }
    }
}

impl fmt::Debug for CollaborationChange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CollaborationChange")
            .field("operation", &self.operation())
            .finish()
    }
}

/// One keyed change. A caller that may have to reconcile it keeps a clone.
#[derive(Clone)]
pub struct KeyedCollaborationChange {
    pub id: RequestId,
    pub change: CollaborationChange,
    pub key: RequestKey,
}

impl fmt::Debug for KeyedCollaborationChange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeyedCollaborationChange")
            .field("operation", &self.change.operation())
            .field("id", &self.id)
            .finish()
    }
}

impl KeyedCollaborationChange {
    fn into_frame(self) -> RequestFrame3 {
        let (req, expected_revision) = match self.change {
            CollaborationChange::MessageSend(args) => (Request::MessageSend(args), None),
            CollaborationChange::MessageBroadcast(args) => (Request::MessageBroadcast(args), None),
            CollaborationChange::MessageMarkRead(args) => (Request::MessageMarkRead(args), None),
            CollaborationChange::ContextSet {
                args,
                expected_revision,
            } => (Request::ContextSet(args), expected_revision),
            CollaborationChange::GoalCreate(args) => (Request::GoalCreate(args), None),
            CollaborationChange::GoalUpdate {
                args,
                expected_revision,
            } => (Request::GoalUpdate(args), expected_revision),
            CollaborationChange::GoalStatus {
                args,
                expected_revision,
            } => (Request::GoalStatus(args), expected_revision),
            CollaborationChange::ContextDelete {
                args,
                expected_revision,
            } => (Request::ContextDelete(args), expected_revision),
            CollaborationChange::GoalDelete {
                args,
                expected_revision,
            } => (Request::GoalDelete(args), expected_revision),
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

/// [`protocol3::invoke`] for one change.
pub async fn invoke(
    config: &ClientConfig,
    change: KeyedCollaborationChange,
) -> Result<OkFrame3, ClientError> {
    protocol3::invoke(config, change.into_frame()).await
}

/// [`protocol3::invoke_with_transport`] for one change.
pub async fn invoke_with_transport<T: Transport + 'static>(
    project: &Project,
    caller: &Caller,
    mode: SessionMode,
    change: KeyedCollaborationChange,
    connect: impl AsyncFnMut() -> Result<T, ClientError>,
) -> Result<OkFrame3, ClientError> {
    protocol3::invoke_with_transport(project, caller, mode, change.into_frame(), connect).await
}

#[cfg(test)]
mod tests {
    use crate::agent_change::isolated_project::{self, isolated_project_case};

    use super::*;
    use orch_proto::bounded::{BoundedString, BoundedVec, Id, MAX_TEXT_BYTES, ShortText, Text};
    use orch_proto::error::{ErrorBody, ErrorCode, Execution};
    use orch_proto::frame::MAX_FRAME_BYTES;
    use orch_proto::handshake::{self, CallerKind, HandshakeReply, HelloFrame, Welcome};
    use orch_proto::ndjson::{self, FrameReader};
    use orch_proto::v3::{PROTOCOL, response::ErrFrame3};
    use std::collections::VecDeque;
    use tokio::io::{AsyncWriteExt, BufReader, DuplexStream};

    const KEY: &str = "fixture-change-key";

    #[test]
    fn debug_shows_only_change_metadata() {
        const MARKER: &str = "s6-debug-argument";
        let id = || Id::new(MARKER).unwrap();
        let revision = Revision::new(734);
        let cases = [
            (
                "message.send",
                CollaborationChange::MessageSend(MessageSendArgs {
                    from_agent_id: id(),
                    to_agent_id: id(),
                    subject: BoundedString::new(MARKER).unwrap(),
                    body: BoundedString::new(MARKER).unwrap(),
                    ttl_ms: Some(733),
                    reply_to: Some(id()),
                }),
            ),
            (
                "message.broadcast",
                CollaborationChange::MessageBroadcast(MessageBroadcastArgs {
                    from_agent_id: id(),
                    subject: BoundedString::new(MARKER).unwrap(),
                    body: BoundedString::new(MARKER).unwrap(),
                    ttl_ms: Some(733),
                    team_id: Some(id()),
                }),
            ),
            (
                "message.mark_read",
                CollaborationChange::MessageMarkRead(MessageMarkReadArgs {
                    agent_id: id(),
                    ids: BoundedVec::new(vec![id()]).unwrap(),
                }),
            ),
            (
                "context.set",
                CollaborationChange::ContextSet {
                    args: ContextSetArgs {
                        key: id(),
                        value: BoundedString::new(MARKER).unwrap(),
                        ttl_ms: Some(733),
                    },
                    expected_revision: revision,
                },
            ),
            (
                "goal.create",
                CollaborationChange::GoalCreate(GoalCreateArgs {
                    title: BoundedString::new(MARKER).unwrap(),
                    description: Some(BoundedString::new(MARKER).unwrap()),
                    assignee: Some(id()),
                }),
            ),
            (
                "goal.update",
                CollaborationChange::GoalUpdate {
                    args: GoalUpdateArgs {
                        id: id(),
                        title: Some(BoundedString::new(MARKER).unwrap()),
                        description: Some(BoundedString::new(MARKER).unwrap()),
                        assignee: Some(id()),
                    },
                    expected_revision: revision,
                },
            ),
            (
                "goal.status",
                CollaborationChange::GoalStatus {
                    args: GoalStatusArgs {
                        id: id(),
                        status: orch_domain::GoalStatus::Achieved,
                        force: true,
                    },
                    expected_revision: revision,
                },
            ),
            (
                "context.delete",
                CollaborationChange::ContextDelete {
                    args: ContextDeleteArgs { key: id() },
                    expected_revision: revision,
                },
            ),
            (
                "goal.delete",
                CollaborationChange::GoalDelete {
                    args: GoalDeleteArgs { id: id() },
                    expected_revision: revision,
                },
            ),
        ];

        let request_id = RequestId(std::num::NonZeroU64::new(735).unwrap());
        for (operation, change) in cases {
            assert_eq!(
                format!("{change:?}"),
                format!("CollaborationChange {{ operation: {operation:?} }}"),
            );
            let keyed = KeyedCollaborationChange {
                id: request_id,
                change,
                key: RequestKey::new("s6-debug-request-key").unwrap(),
            };
            assert_eq!(
                format!("{keyed:?}"),
                format!(
                    "KeyedCollaborationChange {{ operation: {operation:?}, id: {request_id:?} }}"
                ),
            );
        }
    }

    fn keyed(change: CollaborationChange) -> KeyedCollaborationChange {
        KeyedCollaborationChange {
            id: RequestId(std::num::NonZeroU64::new(7).unwrap()),
            change,
            key: RequestKey::new(KEY).unwrap(),
        }
    }

    /// Each change with the request it must put on the wire. The text is written
    /// out so that the expectation does not come from the code under test.
    fn cases() -> Vec<(CollaborationChange, &'static str)> {
        let id = |value: &str| Id::new(value).unwrap();
        let short = |value: &str| ShortText::new(value).unwrap();
        let text = |value: &str| Text::new(value).unwrap();
        let revision = Revision::new(12);
        let context = |ttl_ms| ContextSetArgs {
            key: id("fixture-entry"),
            value: text("fixture value"),
            ttl_ms,
        };
        let update = |assignee| GoalUpdateArgs {
            id: id("goal_fixture"),
            title: Some(short("fixture title")),
            description: None,
            assignee,
        };
        let status = |force| GoalStatusArgs {
            id: id("goal_fixture"),
            status: orch_domain::GoalStatus::Achieved,
            force,
        };
        vec![
            (
                CollaborationChange::MessageSend(MessageSendArgs {
                    from_agent_id: id("agt_sender"),
                    to_agent_id: id("agt_recipient"),
                    subject: short("fixture subject"),
                    body: text("line one\nline \"two\" é"),
                    ttl_ms: Some(60_000),
                    reply_to: Some(id("msg_fixture")),
                }),
                r#"{"op":"message.send","args":{"from_agent_id":"agt_sender","to_agent_id":"agt_recipient","subject":"fixture subject","body":"line one\nline \"two\" é","ttl_ms":60000,"reply_to":"msg_fixture"}}"#,
            ),
            (
                CollaborationChange::MessageBroadcast(MessageBroadcastArgs {
                    from_agent_id: id("agt_sender"),
                    subject: short(""),
                    body: text("fixture body"),
                    ttl_ms: None,
                    team_id: Some(id("team_fixture")),
                }),
                r#"{"op":"message.broadcast","args":{"from_agent_id":"agt_sender","subject":"","body":"fixture body","team_id":"team_fixture"}}"#,
            ),
            (
                CollaborationChange::MessageMarkRead(MessageMarkReadArgs {
                    agent_id: id("agt_recipient"),
                    ids: BoundedVec::new(vec![id("msg_second"), id("msg_first")]).unwrap(),
                }),
                r#"{"op":"message.mark_read","args":{"agent_id":"agt_recipient","ids":["msg_second","msg_first"]}}"#,
            ),
            (
                CollaborationChange::ContextSet {
                    args: context(Some(1_000)),
                    expected_revision: revision,
                },
                r#"{"op":"context.set","args":{"key":"fixture-entry","value":"fixture value","ttl_ms":1000,"expected_revision":12}}"#,
            ),
            (
                CollaborationChange::ContextSet {
                    args: context(None),
                    expected_revision: None,
                },
                r#"{"op":"context.set","args":{"key":"fixture-entry","value":"fixture value"}}"#,
            ),
            (
                CollaborationChange::GoalCreate(GoalCreateArgs {
                    title: short("fixture title"),
                    description: Some(text("fixture description")),
                    assignee: Some(id("agt_recipient")),
                }),
                r#"{"op":"goal.create","args":{"title":"fixture title","description":"fixture description","assignee":"agt_recipient"}}"#,
            ),
            (
                // An empty assignee clears it, so it is not the same as none.
                CollaborationChange::GoalUpdate {
                    args: update(Some(id(""))),
                    expected_revision: revision,
                },
                r#"{"op":"goal.update","args":{"id":"goal_fixture","title":"fixture title","assignee":"","expected_revision":12}}"#,
            ),
            (
                CollaborationChange::GoalUpdate {
                    args: update(None),
                    expected_revision: None,
                },
                r#"{"op":"goal.update","args":{"id":"goal_fixture","title":"fixture title"}}"#,
            ),
            (
                CollaborationChange::GoalStatus {
                    args: status(true),
                    expected_revision: revision,
                },
                r#"{"op":"goal.status","args":{"id":"goal_fixture","status":"achieved","force":true,"expected_revision":12}}"#,
            ),
            (
                CollaborationChange::GoalStatus {
                    args: status(false),
                    expected_revision: None,
                },
                r#"{"op":"goal.status","args":{"id":"goal_fixture","status":"achieved","force":false}}"#,
            ),
            (
                CollaborationChange::ContextDelete {
                    args: ContextDeleteArgs {
                        key: id("fixture-entry"),
                    },
                    expected_revision: revision,
                },
                r#"{"op":"context.delete","args":{"key":"fixture-entry","expected_revision":12}}"#,
            ),
            (
                CollaborationChange::ContextDelete {
                    args: ContextDeleteArgs {
                        key: id("fixture-entry"),
                    },
                    expected_revision: None,
                },
                r#"{"op":"context.delete","args":{"key":"fixture-entry"}}"#,
            ),
            (
                CollaborationChange::GoalDelete {
                    args: GoalDeleteArgs {
                        id: id("goal_fixture"),
                    },
                    expected_revision: revision,
                },
                r#"{"op":"goal.delete","args":{"id":"goal_fixture","expected_revision":12}}"#,
            ),
            (
                CollaborationChange::GoalDelete {
                    args: GoalDeleteArgs {
                        id: id("goal_fixture"),
                    },
                    expected_revision: None,
                },
                r#"{"op":"goal.delete","args":{"id":"goal_fixture"}}"#,
            ),
        ]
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
    fn peer(reply: Reply) -> (DuplexStream, tokio::task::JoinHandle<Vec<u8>>) {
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
        change: KeyedCollaborationChange,
        replies: &[Reply],
    ) -> (Result<OkFrame3, ClientError>, Vec<Vec<u8>>) {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let project = Project::discover(root.path(), None).unwrap();
        let caller = Caller {
            kind: CallerKind::Cli,
            agent_id: None,
            pid: None,
        };
        let (mut connections, peers): (VecDeque<_>, Vec<_>) =
            replies.iter().map(|&reply| peer(reply)).unzip();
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
    async fn a_request_over_the_frame_limit_is_refused_before_any_dial() {
        // Within the type's bound, but six bytes a character once escaped.
        let change = CollaborationChange::MessageSend(MessageSendArgs {
            from_agent_id: Id::new("agt_sender").unwrap(),
            to_agent_id: Id::new("agt_recipient").unwrap(),
            subject: ShortText::default(),
            body: Text::new("\u{1}".repeat(MAX_TEXT_BYTES)).unwrap(),
            ttl_ms: None,
            reply_to: None,
        });
        let (outcome, _) = run(keyed(change), &[]).await;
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
            "proj_collaboration_change_fixture\n",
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
        let (change, _) = cases().swap_remove(0);
        let error = invoke(&config, keyed(change)).await.unwrap_err();
        assert!(matches!(error, ClientError::Connection(_)), "{error:?}");
        // Exit 3, a directory that is no project, is a connection failure too.
        assert_eq!(error.exit_code(), 7, "{error:?}");
    }
}
