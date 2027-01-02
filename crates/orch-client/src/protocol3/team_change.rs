//! The inactive team change entry of protocol 3 (spec R45 to R48, R51, R134):
//! `team.create`, `team.join`, `team.leave`, `team.add_task`,
//! `team.remove_task`, `team.set_lead` and `team.disband`. Nothing calls it:
//! active frontends still use the v2 client.
//!
//! As in [`super::task_change`], one request is built from typed arguments and
//! handed to the parent's send engine, so its resend rules, budget, frame limit
//! and limits on what a reply proves apply unchanged. The key is always the
//! caller's: none is generated or replaced here. To reconcile an unknown outcome
//! the caller needs that key and the same arguments and revision, and the
//! parent's limits on a key that predates a call apply.
//!
//! A reply to the only or first attempt is passed on as it came: a refusal keeps
//! its code and execution, which may itself be unknown. The result body of an
//! `ok` frame is returned undecoded, so whoever converts it has to refuse
//! duplicate members first.

use std::fmt;

use crate::{ClientConfig, ClientError, Project, Transport};
use orch_proto::frame::RequestId;
use orch_proto::handshake::{Caller, SessionMode};
use orch_proto::ops::{
    Op, Request,
    args::{
        TeamAddTaskArgs, TeamCreateArgs, TeamDisbandArgs, TeamJoinArgs, TeamLeaveArgs,
        TeamRemoveTaskArgs, TeamSetLeadArgs,
    },
};
use orch_proto::v3::{
    key::RequestKey, request::RequestFrame3, response::OkFrame3, revision::Revision,
};

/// One change to a team. A change of a stored team may name the revision it
/// expects; without one it applies whatever the stored revision is. Creation has
/// no stored revision, so it has no place for one.
#[derive(Clone)]
pub enum TeamChange {
    Create(TeamCreateArgs),
    Join {
        args: TeamJoinArgs,
        expected_revision: Option<Revision>,
    },
    Leave {
        args: TeamLeaveArgs,
        expected_revision: Option<Revision>,
    },
    AddTask {
        args: TeamAddTaskArgs,
        expected_revision: Option<Revision>,
    },
    RemoveTask {
        args: TeamRemoveTaskArgs,
        expected_revision: Option<Revision>,
    },
    SetLead {
        args: TeamSetLeadArgs,
        expected_revision: Option<Revision>,
    },
    Disband {
        args: TeamDisbandArgs,
        expected_revision: Option<Revision>,
    },
}

impl TeamChange {
    fn operation(&self) -> &'static str {
        match self {
            Self::Create(..) => TeamCreateArgs::NAME,
            Self::Join { .. } => TeamJoinArgs::NAME,
            Self::Leave { .. } => TeamLeaveArgs::NAME,
            Self::AddTask { .. } => TeamAddTaskArgs::NAME,
            Self::RemoveTask { .. } => TeamRemoveTaskArgs::NAME,
            Self::SetLead { .. } => TeamSetLeadArgs::NAME,
            Self::Disband { .. } => TeamDisbandArgs::NAME,
        }
    }
}

impl fmt::Debug for TeamChange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("TeamChange")
            .field("operation", &self.operation())
            .finish()
    }
}

/// One keyed team change. A caller that may have to reconcile it keeps a clone.
#[derive(Clone)]
pub struct KeyedTeamChange {
    pub id: RequestId,
    pub change: TeamChange,
    pub key: RequestKey,
}

impl fmt::Debug for KeyedTeamChange {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("KeyedTeamChange")
            .field("operation", &self.change.operation())
            .field("id", &self.id)
            .finish()
    }
}

impl KeyedTeamChange {
    fn into_frame(self) -> RequestFrame3 {
        let (req, expected_revision) = match self.change {
            TeamChange::Create(args) => (Request::TeamCreate(args), None),
            TeamChange::Join {
                args,
                expected_revision,
            } => (Request::TeamJoin(args), expected_revision),
            TeamChange::Leave {
                args,
                expected_revision,
            } => (Request::TeamLeave(args), expected_revision),
            TeamChange::AddTask {
                args,
                expected_revision,
            } => (Request::TeamAddTask(args), expected_revision),
            TeamChange::RemoveTask {
                args,
                expected_revision,
            } => (Request::TeamRemoveTask(args), expected_revision),
            TeamChange::SetLead {
                args,
                expected_revision,
            } => (Request::TeamSetLead(args), expected_revision),
            TeamChange::Disband {
                args,
                expected_revision,
            } => (Request::TeamDisband(args), expected_revision),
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

/// [`super::invoke`] for one team change.
pub async fn invoke(
    config: &ClientConfig,
    change: KeyedTeamChange,
) -> Result<OkFrame3, ClientError> {
    super::invoke(config, change.into_frame()).await
}

/// [`super::invoke_with_transport`] for one team change.
pub async fn invoke_with_transport<T: Transport + 'static>(
    project: &Project,
    caller: &Caller,
    mode: SessionMode,
    change: KeyedTeamChange,
    connect: impl AsyncFnMut() -> Result<T, ClientError>,
) -> Result<OkFrame3, ClientError> {
    super::invoke_with_transport(project, caller, mode, change.into_frame(), connect).await
}

#[cfg(test)]
mod tests {
    use crate::agent_change::isolated_project::{self, isolated_project_case};

    use super::*;
    use orch_proto::bounded::{BoundedString, BoundedVec, Id, ShortText, Text};
    use orch_proto::error::{ErrorBody, ErrorCode, Execution};
    use orch_proto::frame::MAX_FRAME_BYTES;
    use orch_proto::handshake::{self, CallerKind, HandshakeReply, HelloFrame, Welcome};
    use orch_proto::ndjson::{self, FrameReader};
    use orch_proto::v3::{
        PROTOCOL,
        key::{RETRY_TABLE, Retry},
        response::ErrFrame3,
        revision::accepts_expected_revision,
    };
    use std::collections::{BTreeSet, VecDeque};
    use tokio::io::{AsyncWriteExt, BufReader, DuplexStream};

    const KEY: &str = "fixture-change-key";

    #[test]
    fn debug_shows_only_change_metadata() {
        const MARKER: &str = "s6-debug-argument";
        let id = || Id::new(MARKER).unwrap();
        let revision = Revision::new(734);
        let cases = [
            (
                "team.create",
                TeamChange::Create(TeamCreateArgs {
                    name: BoundedString::new(MARKER).unwrap(),
                    description: Some(BoundedString::new(MARKER).unwrap()),
                    lead_agent_id: id(),
                    member_agent_ids: Some(BoundedVec::new(vec![id()]).unwrap()),
                    max_concurrent_tasks: Some(731),
                    auto_claim: Some(true),
                    message_ttl_ms: Some(733),
                }),
            ),
            (
                "team.join",
                TeamChange::Join {
                    args: TeamJoinArgs {
                        team_id: id(),
                        agent_id: id(),
                    },
                    expected_revision: revision,
                },
            ),
            (
                "team.leave",
                TeamChange::Leave {
                    args: TeamLeaveArgs {
                        team_id: id(),
                        agent_id: id(),
                    },
                    expected_revision: revision,
                },
            ),
            (
                "team.add_task",
                TeamChange::AddTask {
                    args: TeamAddTaskArgs {
                        team_id: id(),
                        task_id: id(),
                    },
                    expected_revision: revision,
                },
            ),
            (
                "team.remove_task",
                TeamChange::RemoveTask {
                    args: TeamRemoveTaskArgs {
                        team_id: id(),
                        task_id: id(),
                    },
                    expected_revision: revision,
                },
            ),
            (
                "team.set_lead",
                TeamChange::SetLead {
                    args: TeamSetLeadArgs {
                        team_id: id(),
                        agent_id: id(),
                    },
                    expected_revision: revision,
                },
            ),
            (
                "team.disband",
                TeamChange::Disband {
                    args: TeamDisbandArgs { id: id() },
                    expected_revision: revision,
                },
            ),
        ];

        let request_id = RequestId(std::num::NonZeroU64::new(735).unwrap());
        for (operation, change) in cases {
            assert_eq!(
                format!("{change:?}"),
                format!("TeamChange {{ operation: {operation:?} }}"),
            );
            let keyed = KeyedTeamChange {
                id: request_id,
                change,
                key: RequestKey::new("s6-debug-request-key").unwrap(),
            };
            assert_eq!(
                format!("{keyed:?}"),
                format!("KeyedTeamChange {{ operation: {operation:?}, id: {request_id:?} }}"),
            );
        }
    }

    fn keyed(change: TeamChange) -> KeyedTeamChange {
        KeyedTeamChange {
            id: RequestId(std::num::NonZeroU64::new(7).unwrap()),
            change,
            key: RequestKey::new(KEY).unwrap(),
        }
    }

    /// Each change with the request it must put on the wire. The text is written
    /// out so that the expectation does not come from the code under test. Every
    /// change of a stored team stands once with a revision and once without.
    fn cases() -> Vec<(TeamChange, String)> {
        let id = |value: &str| Id::new(value).unwrap();
        let short = |value: &str| ShortText::new(value).unwrap();
        let team = || id("team_fixture");
        let mut cases = vec![
            (
                TeamChange::Create(TeamCreateArgs {
                    name: short("fixture team"),
                    description: Some(Text::new("line one\nline \"two\" é").unwrap()),
                    lead_agent_id: id("agt_lead"),
                    member_agent_ids: Some(
                        BoundedVec::new(vec![id("agt_second"), id("agt_first")]).unwrap(),
                    ),
                    max_concurrent_tasks: Some(3),
                    auto_claim: Some(false),
                    message_ttl_ms: Some(60_000),
                }),
                r#"{"op":"team.create","args":{"name":"fixture team","description":"line one\nline \"two\" é","lead_agent_id":"agt_lead","member_agent_ids":["agt_second","agt_first"],"max_concurrent_tasks":3,"auto_claim":false,"message_ttl_ms":60000}}"#.to_owned(),
            ),
            (
                TeamChange::Create(TeamCreateArgs {
                    name: short("fixture team"),
                    description: None,
                    lead_agent_id: id("agt_lead"),
                    member_agent_ids: None,
                    max_concurrent_tasks: None,
                    auto_claim: None,
                    message_ttl_ms: None,
                }),
                r#"{"op":"team.create","args":{"name":"fixture team","lead_agent_id":"agt_lead"}}"#
                    .to_owned(),
            ),
        ];
        for expected_revision in [Revision::new(12), None] {
            let tail = if expected_revision.is_some() {
                r#","expected_revision":12"#
            } else {
                ""
            };
            let changes = [
                (
                    TeamChange::Join {
                        args: TeamJoinArgs {
                            team_id: team(),
                            agent_id: id("agt_member"),
                        },
                        expected_revision,
                    },
                    "team.join",
                    r#""team_id":"team_fixture","agent_id":"agt_member""#,
                ),
                (
                    TeamChange::Leave {
                        args: TeamLeaveArgs {
                            team_id: team(),
                            agent_id: id("agt_member"),
                        },
                        expected_revision,
                    },
                    "team.leave",
                    r#""team_id":"team_fixture","agent_id":"agt_member""#,
                ),
                (
                    TeamChange::AddTask {
                        args: TeamAddTaskArgs {
                            team_id: team(),
                            task_id: id("tsk_fixture"),
                        },
                        expected_revision,
                    },
                    "team.add_task",
                    r#""team_id":"team_fixture","task_id":"tsk_fixture""#,
                ),
                (
                    TeamChange::RemoveTask {
                        args: TeamRemoveTaskArgs {
                            team_id: team(),
                            task_id: id("tsk_fixture"),
                        },
                        expected_revision,
                    },
                    "team.remove_task",
                    r#""team_id":"team_fixture","task_id":"tsk_fixture""#,
                ),
                (
                    TeamChange::SetLead {
                        args: TeamSetLeadArgs {
                            team_id: team(),
                            agent_id: id("agt_lead"),
                        },
                        expected_revision,
                    },
                    "team.set_lead",
                    r#""team_id":"team_fixture","agent_id":"agt_lead""#,
                ),
                (
                    TeamChange::Disband {
                        args: TeamDisbandArgs { id: team() },
                        expected_revision,
                    },
                    "team.disband",
                    r#""id":"team_fixture""#,
                ),
            ];
            cases.extend(changes.map(|(change, op, args)| {
                (
                    change,
                    format!(r#"{{"op":"{op}","args":{{{args}{tail}}}}}"#),
                )
            }));
        }
        cases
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
    /// many dials must be made: one more panics, one fewer fails here. The
    /// request line of each is returned.
    async fn run(
        change: KeyedTeamChange,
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

    /// The cases name every keyed team operation of the frozen table, and give a
    /// revision only to those that may name one.
    #[test]
    fn the_cases_cover_every_keyed_team_operation_and_its_revision_rule() {
        let keyed_ops: BTreeSet<_> = RETRY_TABLE
            .iter()
            .filter(|(name, retry)| name.starts_with("team.") && *retry == Retry::Keyed)
            .map(|(name, _)| (*name).to_owned())
            .collect();
        let (mut with, mut without) = (BTreeSet::new(), BTreeSet::new());
        for (change, _) in cases() {
            let frame = keyed(change).into_frame();
            let name = frame.req.name().to_owned();
            match frame.expected_revision {
                Some(_) => with.insert(name),
                None => without.insert(name),
            };
        }
        assert_eq!(without, keyed_ops);
        let admitting: BTreeSet<_> = keyed_ops
            .into_iter()
            .filter(|name| accepts_expected_revision(name))
            .collect();
        assert_eq!(with, admitting);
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
            "proj_team_change_fixture\n",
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
        // The frontends spawn their calls, so the future must be `Send`.
        fn assert_send<F: Future + Send>(future: F) -> F {
            future
        }
        let error = assert_send(invoke(&config, keyed(change)))
            .await
            .unwrap_err();
        assert!(matches!(error, ClientError::Connection(_)), "{error:?}");
        // Exit 3, a directory that is no project, is a connection failure too.
        assert_eq!(error.exit_code(), 7, "{error:?}");
    }
}
