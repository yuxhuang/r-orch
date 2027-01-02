//! Message writes for the inactive joined writer, with 1.0's rules. A whole
//! broadcast or mark-read is one unit of work, so neither is left half written.

use std::future::Future;

use orch_core::clock::iso_from_epoch_ms;
use orch_core::ids::IdGenerator;
use orch_core::store::{
    self, Caller, Entity, EntityKind, Filter, StoreError, UnitOfWork, WriteWork,
};
use orch_domain::{
    AgentStatus, DEFAULT_MESSAGE_TTL_MS, MAX_MESSAGE_TTL_MS, Message, MessageChannel, MessageStatus,
};
use orch_engine::NativeReadError;
use orch_infra::ids::NanoIdGenerator;
use orch_infra::sqlite::WriteAttempt;
use orch_infra::storage::remote::RemoteAgentDirectory;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::ops::args::{MessageBroadcastArgs, MessageMarkReadArgs, MessageSendArgs};
use orch_proto::v3::revision::{Revision, Versioned};

use super::AdmittedChange;
use super::goal_changes::Refusal;
use super::team_changes::all;
use crate::ops::protocol3::{Executed, refuse};

/// The one sender that need not be a stored agent.
const CLI_SENDER: &str = "cli";
/// 1.0's subject default and caps. The engine keeps its own copies private.
const NO_SUBJECT: &str = "(no subject)";
const SUBJECT_MAX_UNITS: usize = 200;
const BODY_MAX_UNITS: usize = 4000;

impl AdmittedChange {
    /// Run one admitted message write. A result of `None` leaves a request
    /// outside this cut: it opens no writer.
    pub(in crate::ops::authorization) async fn run_message_change<F>(
        self,
        write: impl FnOnce(Caller, WriteWork) -> F,
    ) -> Result<Option<Executed>, ErrorBody>
    where
        F: Future<Output = Result<WriteAttempt, NativeReadError>>,
    {
        let change = match &self.request.req {
            Request::MessageSend(args) => {
                let recipient = args.to_agent_id.as_str();
                let peer = if recipient.contains('@') {
                    let Some(paths) = &self.peer_paths else {
                        return Ok(None);
                    };
                    RemoteAgentDirectory::new(paths.clone())
                        .accepts_recipient(recipient)
                        .await
                        .map_err(|_| {
                            ErrorBody::new(
                                ErrorCode::General,
                                "remote recipients could not be read",
                                Execution::NotExecuted,
                            )
                        })
                } else {
                    Ok(false)
                };
                Change::Send(args.clone(), peer)
            }
            Request::MessageBroadcast(args) => Change::Broadcast(args.clone()),
            Request::MessageMarkRead(args) => Change::MarkRead(args.clone()),
            _ => return Ok(None),
        };
        let now_ms = self.now_ms;
        self.run_ruled(write, move |unit| match change {
            Change::Send(args, peer) => send(unit, args, now_ms, peer),
            Change::Broadcast(args) => broadcast(unit, args, now_ms),
            Change::MarkRead(args) => mark_read(unit, args, now_ms),
        })
        .await
        .map(Some)
    }
}

enum Change {
    Send(MessageSendArgs, Result<bool, ErrorBody>),
    Broadcast(MessageBroadcastArgs),
    MarkRead(MessageMarkReadArgs),
}

fn send(
    unit: &mut dyn UnitOfWork,
    args: MessageSendArgs,
    now_ms: i64,
    peer: Result<bool, ErrorBody>,
) -> Result<String, Refusal> {
    let mut message = draft(
        unit,
        args.from_agent_id.as_str(),
        args.subject.as_str(),
        args.body.as_str(),
        args.ttl_ms,
        now_ms,
    )?;
    let to = args.to_agent_id.as_str();
    if to.is_empty() {
        return Err(refuse("to_agent_id is required for direct messages").into());
    }
    if !peer? && unit.get(EntityKind::Agent, to)?.is_none() {
        return Err(refuse(&format!("Recipient agent not found: {to}")).into());
    }
    message.reply_to = args.reply_to.as_ref().map(|id| id.as_str().to_owned());
    reply(&[create(unit, &message, to)?])
}

/// One message to every agent but the sender and the disabled ones. A team
/// narrows that to its members; as in 1.0, an unknown team narrows nothing.
fn broadcast(
    unit: &mut dyn UnitOfWork,
    args: MessageBroadcastArgs,
    now_ms: i64,
) -> Result<String, Refusal> {
    let mut message = draft(
        unit,
        args.from_agent_id.as_str(),
        args.subject.as_str(),
        args.body.as_str(),
        args.ttl_ms,
        now_ms,
    )?;
    message.channel = MessageChannel::Broadcast;
    message.team_id = args.team_id.as_ref().map(|id| id.as_str().to_owned());
    let team = match message.team_id.as_deref().filter(|id| !id.is_empty()) {
        Some(id) => unit.get(EntityKind::Team, id)?,
        None => None,
    };
    let members = match team.map(|row| row.entity) {
        Some(Entity::Team(team)) => Some(team.members),
        Some(_) => return Err(StoreError::Unrepresentable.into()),
        None => None,
    };
    let mut sent = Vec::new();
    for entity in all(unit, &Filter::Agents)? {
        let Entity::Agent(agent) = entity else {
            return Err(StoreError::Unrepresentable.into());
        };
        let outside = members
            .as_ref()
            .is_some_and(|members| !members.iter().any(|member| member.agent_id == agent.id));
        if outside || agent.id == message.from_agent_id || agent.status == AgentStatus::Disabled {
            continue;
        }
        sent.push(create(unit, &message, &agent.id)?);
    }
    reply(&sent)
}

fn mark_read(
    unit: &mut dyn UnitOfWork,
    args: MessageMarkReadArgs,
    now_ms: i64,
) -> Result<String, Refusal> {
    let delivered_at = iso_from_epoch_ms(now_ms);
    let mut marked = Vec::new();
    for id in args.ids.iter() {
        let row = unit
            .get(EntityKind::Message, id.as_str())?
            .ok_or_else(|| refuse("message does not exist"))?;
        let Entity::Message(mut message) = row.entity else {
            return Err(StoreError::Unrepresentable.into());
        };
        if message.to_agent_id.as_deref() != Some(args.agent_id.as_str()) {
            return Err(refuse("message belongs to another recipient").into());
        }
        // As in 1.0, an explicit acknowledgement can mark any retained row
        // addressed to this recipient, including one past its expiry.
        message.status = MessageStatus::Delivered;
        message.delivered_at = Some(delivered_at.clone());
        let record = unit.update(Entity::Message(message.clone()), row.revision)?;
        marked.push(versioned(*message, record.revision)?);
    }
    reply(&marked)
}

/// What every recipient's copy shares, after 1.0's checks in its order: body,
/// lifetime, sender.
fn draft(
    unit: &dyn UnitOfWork,
    from: &str,
    subject: &str,
    body: &str,
    ttl_ms: Option<u64>,
    now_ms: i64,
) -> Result<Message, Refusal> {
    if body.trim().is_empty() {
        return Err(refuse("Message body is required").into());
    }
    let ttl_ms = ttl_ms.unwrap_or(DEFAULT_MESSAGE_TTL_MS);
    if ttl_ms == 0 || ttl_ms > MAX_MESSAGE_TTL_MS {
        return Err(refuse(&format!(
            "TTL must be between 1ms and {MAX_MESSAGE_TTL_MS}ms"
        ))
        .into());
    }
    if from != CLI_SENDER && unit.get(EntityKind::Agent, from)?.is_none() {
        return Err(refuse(&format!("Sender agent not found: {from}")).into());
    }
    let subject = if subject.is_empty() {
        NO_SUBJECT
    } else {
        subject
    };
    Ok(Message {
        id: String::new(),
        channel: MessageChannel::Direct,
        from_agent_id: from.to_owned(),
        to_agent_id: None,
        subject: capped(subject, SUBJECT_MAX_UNITS),
        // Stored as sent, not trimmed.
        body: capped(body, BODY_MAX_UNITS),
        created_at: iso_from_epoch_ms(now_ms),
        // The lifetime is at most a week, so it fits.
        expires_at: Some(iso_from_epoch_ms(now_ms + ttl_ms as i64)),
        status: MessageStatus::Pending,
        delivered_at: None,
        team_id: None,
        reply_to: None,
    })
}

/// The first `max_units` UTF-16 units of `text`, without half a surrogate pair.
fn capped(text: &str, max_units: usize) -> String {
    let mut units = 0;
    text.chars()
        .take_while(|c| {
            units += c.len_utf16();
            units <= max_units
        })
        .collect()
}

fn create(
    unit: &mut dyn UnitOfWork,
    draft: &Message,
    to: &str,
) -> Result<Versioned<Message>, Refusal> {
    let message = Message {
        id: NanoIdGenerator::new().generate("msg"),
        to_agent_id: Some(to.to_owned()),
        ..draft.clone()
    };
    let record = unit.create(Entity::Message(Box::new(message.clone())))?;
    versioned(message, record.revision)
}

fn versioned(message: Message, revision: store::Revision) -> Result<Versioned<Message>, Refusal> {
    let revision = Revision::new(revision.get()).ok_or(StoreError::Unrepresentable)?;
    Ok(Versioned {
        entity: message,
        revision,
    })
}

fn reply(messages: &[Versioned<Message>]) -> Result<String, Refusal> {
    serde_json::to_string(messages).map_err(|_| StoreError::Unrepresentable.into())
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;

    use super::*;
    use crate::ops::authorization::session::{Authenticated, Served};
    use crate::ops::authorization::tests::{PROJECT, authority, owner, session, storages};
    use crate::ops::protocol3::dispatch_reference_change;
    use orch_core::store::{Lane, Storage, StorageExt};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_infra::storage::v2::FileStorage;
    use orch_proto::handshake::{CallerKind, SessionMode};
    use orch_proto::v3::request::RequestFrame3;
    use serde_json::{Value, json};

    const NOW: i64 = 1_768_003_200_000;
    const RECIPIENT: &str = "agt_recipient";

    #[tokio::test]
    async fn message_send_and_repeated_mark_read_return_file_row_revisions() {
        let root = tempfile::tempdir().expect("create a temporary file project");
        let storage = FileStorage::new(root.path().join("files"));
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let caller = owner(PROJECT);
        let authority = authority(&caller, &connection);
        assert_message_revisions(&storage, async |frame, now| {
            let request = frame.req.clone();
            dispatch_reference_change(&storage, &authority, &frame, now, move |unit| {
                let result = match request {
                    Request::MessageSend(args) => send(unit, args, now, Ok(false)),
                    Request::MessageMarkRead(args) => mark_read(unit, args, now),
                    _ => panic!("the reference fixture only sends or acknowledges messages"),
                };
                match result {
                    Ok(reply) => Ok(reply),
                    Err(Refusal::Store(error)) => Err(error),
                    Err(Refusal::Handler(error)) => panic!("message change refused: {error:?}"),
                }
            })
            .await
        })
        .await;
    }

    #[tokio::test]
    async fn message_send_and_repeated_mark_read_return_sqlite_row_revisions() {
        let root = tempfile::tempdir().expect("create a temporary SQLite project");
        let data = DataDir::acquire(
            &root.path().join("sqlite"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .expect("lock the fixture data directory");
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default())
            .expect("open the fixture SQLite store");
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let authenticated = Authenticated {
            session_id: connection.session_id,
            caller: owner(PROJECT),
            lease: None,
        };
        assert_message_revisions(&storage, async |frame, now_ms| {
            let served = Served {
                project: PROJECT,
                lease: None,
                now_ms,
            };
            AdmittedChange::admit(&served, &connection, Some(&authenticated), &frame)
                .expect("admit the fixture owner")
                .run_message_change(async |caller, work| {
                    storage
                        .retained_write(caller, Lane::Entities, None)
                        .attempt(work)
                        .await
                        .map_err(NativeReadError::Store)
                })
                .await
                .map(|reply| reply.expect("message change takes the inactive route"))
        })
        .await;
    }

    async fn assert_message_revisions(
        storage: &dyn Storage,
        run: impl AsyncFn(RequestFrame3, i64) -> Result<Executed, ErrorBody>,
    ) {
        let agent = serde_json::from_value(json!({
            "id": RECIPIENT, "name": "Recipient", "status": "idle", "adapter": "shell", "config": {},
            "stats": {
                "tasks_completed": 0, "tasks_failed": 0, "total_runs": 0, "total_runtime_ms": 0
            }
        }))
        .expect("decode a synthetic recipient");
        storage
            .transaction(owner(PROJECT), Lane::Entities, move |unit| {
                unit.create(Entity::Agent(Box::new(agent)))
            })
            .await
            .expect("store the local recipient");

        let sent = message_reply(
            run(
                frame(
                    "message.send",
                    json!({
                        "from_agent_id": CLI_SENDER, "to_agent_id": RECIPIENT,
                        "subject": "revision proof", "body": "synthetic message"
                    }),
                ),
                NOW,
            )
            .await,
        );
        let id = sent.entity.id.clone();
        assert_eq!(sent.entity.status, MessageStatus::Pending);
        assert_eq!(sent.entity.to_agent_id.as_deref(), Some(RECIPIENT));
        let mut previous = assert_stored_message(storage, &id, &sent).await;

        for now in [NOW + 1, NOW + 2] {
            let acknowledged = message_reply(
                run(
                    frame(
                        "message.mark_read",
                        json!({ "ids": [&id], "agent_id": RECIPIENT }),
                    ),
                    now,
                )
                .await,
            );
            assert_eq!(acknowledged.entity.status, MessageStatus::Delivered);
            assert_eq!(
                acknowledged.entity.delivered_at.as_deref(),
                Some(iso_from_epoch_ms(now).as_str())
            );
            let revision = assert_stored_message(storage, &id, &acknowledged).await;
            assert!(revision > previous, "each acknowledgement revises the row");
            previous = revision;
        }
    }

    fn frame(op: &str, args: Value) -> RequestFrame3 {
        RequestFrame3::parse(&json!({ "id": 7, "req": { "op": op, "args": args } }).to_string())
            .expect("decode an unkeyed message request")
    }

    fn message_reply(result: Result<Executed, ErrorBody>) -> Versioned<Message> {
        let Executed::Applied(result) = result.expect("commit the message change") else {
            panic!("the unkeyed message change must apply");
        };
        let [message] = serde_json::from_str(&result).expect("decode the single versioned message");
        message
    }

    async fn assert_stored_message(
        storage: &dyn Storage,
        id: &str,
        reply: &Versioned<Message>,
    ) -> u64 {
        let snapshot = storage.read(owner(PROJECT)).await.expect("open a snapshot");
        let stored = snapshot
            .get(EntityKind::Message, id)
            .await
            .expect("read the committed message")
            .expect("the message row exists");
        assert_eq!(
            stored.entity,
            Entity::Message(Box::new(reply.entity.clone()))
        );
        assert_eq!(
            reply.revision.get(),
            stored.revision.get(),
            "the reply carries the committed message revision"
        );
        stored.revision.get()
    }

    #[tokio::test]
    async fn mark_read_accepts_retained_messages_at_and_past_expiry_as_in_1_0() {
        const NOW: i64 = 1_768_003_200_000;
        let root = tempfile::tempdir().expect("create a temporary project root");
        for storage in storages(&root) {
            for (id, expiry_offset) in [("msg_past", -1), ("msg_equal", 0), ("msg_future", 1)] {
                let pending = Message {
                    id: id.into(),
                    channel: MessageChannel::Direct,
                    from_agent_id: CLI_SENDER.into(),
                    to_agent_id: Some("agt_recipient".into()),
                    subject: "synthetic".into(),
                    body: "synthetic body".into(),
                    created_at: iso_from_epoch_ms(NOW - 60_000),
                    expires_at: Some(iso_from_epoch_ms(NOW + expiry_offset)),
                    status: MessageStatus::Pending,
                    delivered_at: None,
                    team_id: None,
                    reply_to: None,
                };
                let entity = Entity::Message(Box::new(pending.clone()));
                storage
                    .transaction(owner(PROJECT), Lane::Entities, move |unit| {
                        unit.create(entity)
                    })
                    .await
                    .expect("store the pending message");

                let mut expected = pending;
                expected.status = MessageStatus::Delivered;
                // Repeat the acknowledgement of the already delivered, expired row.
                let instants: &[i64] = if expiry_offset < 0 {
                    &[NOW, NOW + 1]
                } else {
                    &[NOW]
                };
                for &now in instants {
                    let args = serde_json::from_value(json!({
                        "ids": [id], "agent_id": "agt_recipient",
                    }))
                    .expect("build the explicit acknowledgement");
                    let reply = storage
                        .transaction(owner(PROJECT), Lane::Entities, move |unit| match mark_read(
                            unit, args, now,
                        ) {
                            Ok(reply) => Ok(reply),
                            Err(Refusal::Store(error)) => Err(error),
                            Err(Refusal::Handler(error)) => {
                                panic!("retained message acknowledgement refused: {error:?}")
                            }
                        })
                        .await
                        .expect("commit the acknowledgement");
                    let snapshot = storage.read(owner(PROJECT)).await.expect("open a snapshot");
                    let stored = snapshot
                        .get(EntityKind::Message, id)
                        .await
                        .expect("read the message")
                        .expect("the delivered row is retained");
                    expected.delivered_at = Some(iso_from_epoch_ms(now));
                    assert_eq!(stored.entity, Entity::Message(Box::new(expected.clone())));
                    let reply: Vec<Versioned<Message>> =
                        serde_json::from_str(&reply).expect("decode the acknowledgement");
                    assert_eq!(
                        reply,
                        vec![
                            versioned(expected.clone(), stored.revision)
                                .ok()
                                .expect("the stored revision fits the reply")
                        ],
                    );
                }
            }
        }
    }
}
