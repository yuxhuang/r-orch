//! Inactive protocol 3 adapters for `message.list` and `message.inbox` (R49, T17).

use super::order::{self, Restored, Row};
use super::{ListFlagError, ListFlags, Listing, WALK_PAGE_LIMIT, WalkError, walk_all};
use orch_domain::Message;
use orch_proto::error::ErrorBody;
use orch_proto::ops::args::{MessageInboxArgs, MessageListArgs};
use orch_proto::v3::page::{Page, PageArgs, Sort};

/// The entire legacy-shaped list or one protocol 3 page in daemon order.
#[derive(Debug, Clone, PartialEq)]
pub enum MessageList {
    All(Vec<Message>),
    Page(Page<Row<Message>>),
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageListError {
    Flags(ListFlagError),
    List(WalkError),
}

impl std::fmt::Display for MessageListError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Flags(error) => error.fmt(f),
            Self::List(error) => error.fmt(f),
        }
    }
}

impl std::error::Error for MessageListError {}

/// List all messages or the messages sent or received by the given agent.
pub async fn list_messages(
    args: MessageListArgs,
    flags: ListFlags,
    mut fetch: impl AsyncFnMut(MessageListArgs, PageArgs) -> Result<Page<Row<Message>>, ErrorBody>,
) -> Result<MessageList, MessageListError> {
    list(flags, async |page| fetch(args.clone(), page).await).await
}

/// Read pending messages for the given recipient. The daemon evaluates expiry
/// at the instant it carries in the cursor. Reading does not mark delivery.
pub async fn list_inbox(
    args: MessageInboxArgs,
    flags: ListFlags,
    mut fetch: impl AsyncFnMut(MessageInboxArgs, PageArgs) -> Result<Page<Row<Message>>, ErrorBody>,
) -> Result<MessageList, MessageListError> {
    list(flags, async |page| fetch(args.clone(), page).await).await
}

async fn list(
    flags: ListFlags,
    mut fetch: impl AsyncFnMut(PageArgs) -> Result<Page<Row<Message>>, ErrorBody>,
) -> Result<MessageList, MessageListError> {
    match flags.plan().map_err(MessageListError::Flags)? {
        Listing::Walk => {
            let rows = walk_all(
                async |cursor| {
                    fetch(PageArgs {
                        limit: WALK_PAGE_LIMIT,
                        cursor,
                        sort: Sort::Id,
                        with_count: false,
                    })
                    .await
                },
                |row| &row.entity.entity.id,
            )
            .await
            .map_err(MessageListError::List)?;
            let (Restored::Legacy(messages) | Restored::Received(messages)) = order::messages(rows);
            Ok(MessageList::All(messages))
        }
        Listing::Page { limit, cursor } => fetch(PageArgs {
            limit,
            cursor,
            sort: Sort::Default,
            with_count: false,
        })
        .await
        .map(MessageList::Page)
        .map_err(|error| MessageListError::List(WalkError::Daemon(error))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_core::clock::iso_from_epoch_ms;
    use orch_core::store::{
        Caller, Entity, EntityKind, Lane, Principal, Revision as StoreRevision, StorageExt,
    };
    use orch_daemon::ops::protocol3::list_page_at;
    use orch_domain::{MessageChannel, MessageStatus};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    use orch_proto::bounded::Id;
    use orch_proto::v3::page::{Cursor, Position, Positioned, invalid_cursor_error};
    use orch_proto::v3::request::RequestFrame3;
    use orch_proto::v3::revision::{Revision, Versioned};
    use serde_json::{Value, json};
    use std::collections::VecDeque;
    use std::sync::Arc;

    const NOW: i64 = 1_768_003_200_000;

    fn message(id: &str) -> Message {
        Message {
            id: id.into(),
            channel: MessageChannel::Direct,
            from_agent_id: "agt_sender".into(),
            to_agent_id: Some("agt_recipient".into()),
            subject: "synthetic".into(),
            body: "synthetic message".into(),
            created_at: iso_from_epoch_ms(NOW - 60_000),
            expires_at: None,
            status: MessageStatus::Pending,
            delivered_at: None,
            team_id: None,
            reply_to: None,
        }
    }

    fn row(entity: Message, position: Option<u64>) -> Row<Message> {
        Versioned {
            entity: Positioned {
                entity,
                position: position.map(|p| Position::new(p).unwrap()),
            },
            revision: Revision::new(7).unwrap(),
        }
    }

    fn page(items: Vec<Row<Message>>, next: Option<&str>) -> Page<Row<Message>> {
        Page {
            items,
            next_cursor: next.map(|c| Cursor::new(c).unwrap()),
            total: None,
        }
    }

    fn flags(limit: Option<u32>, cursor: Option<&str>) -> ListFlags {
        ListFlags {
            limit,
            cursor: cursor.map(str::to_owned),
        }
    }

    fn walk_args(cursor: Option<&str>) -> PageArgs {
        PageArgs {
            limit: WALK_PAGE_LIMIT,
            cursor: cursor.map(|c| Cursor::new(c).unwrap()),
            sort: Sort::Id,
            with_count: false,
        }
    }

    fn inbox_args() -> MessageInboxArgs {
        MessageInboxArgs {
            agent_id: Id::new("agt_recipient").unwrap(),
        }
    }

    #[tokio::test]
    async fn a_walk_of_1001_returns_each_message_in_legacy_order() {
        let rows: Vec<_> = (0..=1000)
            .map(|n| row(message(&format!("msg_{n:04}")), Some(1001 - n)))
            .collect();
        let mut expected: Vec<_> = rows.iter().rev().map(|r| r.entity.entity.clone()).collect();
        // The timestamp outranks position, even across the page boundary.
        expected.last_mut().unwrap().created_at = iso_from_epoch_ms(NOW - 120_000);
        expected.rotate_right(1);
        let mut first = rows[..1000].to_vec();
        first[0].entity.entity.created_at = expected[0].created_at.clone();
        let mut script =
            VecDeque::from([page(first, Some("next")), page(rows[1000..].to_vec(), None)]);
        let mut asked = Vec::new();
        let participant = Id::new("agt_sender").unwrap();
        let result = list_messages(
            MessageListArgs {
                agent_id: Some(participant.clone()),
            },
            ListFlags::default(),
            async |args, page| {
                assert_eq!(args.agent_id.as_ref(), Some(&participant));
                asked.push(page);
                Ok(script.pop_front().unwrap())
            },
        )
        .await
        .unwrap();
        assert_eq!(result, MessageList::All(expected));
        assert_eq!(asked, [walk_args(None), walk_args(Some("next"))]);
        let MessageList::All(messages) = result else {
            unreachable!()
        };
        let printed = serde_json::to_value(&messages).unwrap();
        assert_eq!(printed[0], json!(messages[0]));
        assert!(printed[0].get("revision").is_none());
        assert!(printed[0].get("position").is_none());
    }

    #[tokio::test]
    async fn a_missing_position_on_the_last_page_keeps_all_rows_in_received_order() {
        let [a, b, c] = ["msg_a", "msg_b", "msg_c"].map(message);
        let mut script = VecDeque::from([
            page(
                vec![row(a.clone(), Some(3)), row(b.clone(), Some(1))],
                Some("more"),
            ),
            page(vec![row(c.clone(), None)], None),
        ]);
        let result = list_inbox(inbox_args(), ListFlags::default(), async |_, _| {
            Ok(script.pop_front().unwrap())
        })
        .await;
        assert_eq!(result, Ok(MessageList::All(vec![a, b, c])));
        assert!(script.is_empty());
    }

    #[tokio::test]
    async fn zero_sends_nothing_and_an_explicit_page_keeps_wire_metadata() {
        let zero = list_messages(
            MessageListArgs { agent_id: None },
            flags(Some(0), None),
            async |_, _| panic!("a refused limit must send no request"),
        )
        .await;
        assert_eq!(zero, Err(MessageListError::Flags(ListFlagError::Limit)));

        let agent = inbox_args().agent_id;
        let answer = Page {
            total: Some(17),
            ..page(vec![row(message("msg_a"), Some(9))], Some("next"))
        };
        let mut calls = 0;
        let result = list_inbox(
            inbox_args(),
            flags(Some(1), Some("held")),
            async |args, page| {
                calls += 1;
                assert_eq!(args.agent_id, agent);
                assert_eq!(
                    page,
                    PageArgs {
                        limit: 1,
                        cursor: Cursor::new("held"),
                        sort: Sort::Default,
                        with_count: false,
                    }
                );
                Ok(answer.clone())
            },
        )
        .await;
        assert_eq!(result, Ok(MessageList::Page(answer)));
        assert_eq!(calls, 1);

        let refused = list_inbox(inbox_args(), flags(None, Some("held")), async |_, page| {
            assert_eq!(page.limit, 100);
            assert_eq!(page.cursor, Cursor::new("held"));
            assert_eq!(page.sort, Sort::Default);
            Err(invalid_cursor_error())
        })
        .await;
        assert_eq!(
            refused,
            Err(MessageListError::List(WalkError::Daemon(
                invalid_cursor_error()
            )))
        );
    }

    #[tokio::test]
    async fn restart_discards_the_partial_walk_and_four_refusals_end_it() {
        let [a, b, c] = ["msg_a", "msg_b", "msg_c"].map(message);
        let mut script = VecDeque::from([
            Ok(page(vec![row(a, None)], Some("old"))),
            Err(invalid_cursor_error()),
            Ok(page(vec![row(b.clone(), Some(2))], Some("fresh"))),
            Ok(page(vec![row(c.clone(), Some(1))], None)),
        ]);
        let mut asked = Vec::new();
        let result = list_inbox(inbox_args(), ListFlags::default(), async |args, page| {
            assert_eq!(args.agent_id, inbox_args().agent_id);
            asked.push(page);
            script.pop_front().unwrap()
        })
        .await;
        assert_eq!(result, Ok(MessageList::All(vec![c, b])));
        assert_eq!(
            asked,
            [
                walk_args(None),
                walk_args(Some("old")),
                walk_args(None),
                walk_args(Some("fresh"))
            ]
        );

        let mut asked = Vec::new();
        let error = list_inbox(inbox_args(), ListFlags::default(), async |_, args| {
            let first = args.cursor.is_none();
            asked.push(args);
            if first {
                Ok(page(vec![row(message("msg_a"), Some(1))], Some("old")))
            } else {
                Err(invalid_cursor_error())
            }
        })
        .await
        .unwrap_err();
        let MessageListError::List(error) = error else {
            panic!("{error:?}")
        };
        assert_eq!(error, WalkError::RestartsExhausted { attempts: 4 });
        assert_eq!(error.exit_code(), 1);
        assert_eq!(asked.len(), 8);
        for attempt in asked.as_chunks::<2>().0 {
            assert_eq!(attempt, &[walk_args(None), walk_args(Some("old"))]);
        }
    }

    fn owner() -> Caller {
        Caller {
            principal: Principal::Owner {
                identity: "owner".into(),
            },
            project: "p".into(),
        }
    }

    async fn daemon(
        storage: &SqliteStorage,
        op: &str,
        agent_id: Option<&Id>,
        page: PageArgs,
        now_ms: i64,
    ) -> Result<Page<Row<Message>>, ErrorBody> {
        let mut args =
            json!({"limit": page.limit, "sort": page.sort, "with_count": page.with_count});
        if let Some(agent_id) = agent_id {
            args["agent_id"] = json!(agent_id);
        }
        if let Some(cursor) = page.cursor {
            args["cursor"] = json!(cursor);
        }
        let frame = json!({"id": 1, "req": {"op": op, "args": args}});
        let request = RequestFrame3::parse(&frame.to_string()).unwrap();
        let result = list_page_at(storage, owner(), &request, now_ms).await?;
        let wire: Value = serde_json::to_value(result).unwrap();
        Ok(serde_json::from_value(wire).unwrap())
    }

    #[tokio::test]
    async fn inactive_sqlite_lists_keep_participants_pending_state_and_cursor_time() {
        let root = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(
            &root.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic/orch".into(),
            },
        )
        .unwrap();
        let storage = SqliteStorage::open(Arc::new(data), StorageOptions::default()).unwrap();
        let [mut a, mut b, z, mut delivered, mut sent, mut other] = [
            "msg_a",
            "msg_b",
            "msg_z",
            "msg_delivered",
            "msg_sent",
            "msg_other",
        ]
        .map(message);
        a.created_at = iso_from_epoch_ms(NOW - 120_000);
        b.expires_at = Some(iso_from_epoch_ms(NOW + 5_000));
        delivered.status = MessageStatus::Delivered;
        delivered.delivered_at = Some(iso_from_epoch_ms(NOW - 1));
        sent.from_agent_id = "agt_recipient".into();
        sent.to_agent_id = Some("agt_other".into());
        other.to_agent_id = Some("agt_other".into());
        let z_id = z.id.clone();
        let inserted = [
            z.clone(),
            a.clone(),
            b.clone(),
            delivered.clone(),
            sent.clone(),
            other,
        ];
        let moved = storage
            .transaction(owner(), Lane::Entities, move |unit| {
                for message in inserted {
                    unit.create(Entity::Message(Box::new(message)))?;
                }
                unit.move_to_end(EntityKind::Message, &z_id, StoreRevision::ONE)
            })
            .await
            .unwrap();
        assert_eq!(moved.revision.get(), 2);

        let participant = list_messages(
            MessageListArgs {
                agent_id: Some(inbox_args().agent_id),
            },
            ListFlags::default(),
            async |args, mut page| {
                page.limit = 2;
                daemon(&storage, "message.list", args.agent_id.as_ref(), page, NOW).await
            },
        )
        .await
        .unwrap();
        assert_eq!(
            participant,
            MessageList::All(vec![a.clone(), b.clone(), delivered, sent, z.clone()])
        );

        let first = list_inbox(inbox_args(), flags(Some(1), None), async |args, page| {
            daemon(&storage, "message.inbox", Some(&args.agent_id), page, NOW).await
        })
        .await
        .unwrap();
        let MessageList::Page(first) = first else {
            panic!("{first:?}")
        };
        assert_eq!(first.items.len(), 1);
        assert_eq!(first.items[0].entity.entity, a);
        let cursor = first.next_cursor.unwrap();

        let later = NOW + 10_000;
        let resumed = list_inbox(
            inbox_args(),
            flags(Some(2), Some(cursor.as_str())),
            async |args, page| {
                daemon(&storage, "message.inbox", Some(&args.agent_id), page, later).await
            },
        )
        .await
        .unwrap();
        let MessageList::Page(resumed) = resumed else {
            panic!("{resumed:?}")
        };
        assert_eq!(resumed.items.len(), 2);
        assert_eq!(resumed.items[0].entity.entity, b);
        assert_eq!(resumed.items[1].entity.entity, z);
        assert_eq!(resumed.items[1].revision.get(), moved.revision.get());
        assert_eq!(
            resumed.items[1].entity.position.unwrap().get(),
            moved.position
        );
        assert!(resumed.next_cursor.is_none());

        // A fresh inbox read evaluates expiry again. Re-reading a and z also
        // checks that fetching the earlier pages did not consume either one.
        let fresh = list_inbox(
            inbox_args(),
            ListFlags::default(),
            async |args, mut page| {
                page.limit = 1;
                daemon(&storage, "message.inbox", Some(&args.agent_id), page, later).await
            },
        )
        .await
        .unwrap();
        assert_eq!(fresh, MessageList::All(vec![a, z]));
        storage.close().await.unwrap();
    }
}
