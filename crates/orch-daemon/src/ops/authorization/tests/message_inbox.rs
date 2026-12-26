use super::super::read_message_inbox::read_message_inbox;
use super::*;
use orch_core::clock::iso_from_epoch_ms;
use orch_domain::message::{Message, MessageChannel, MessageStatus};
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::v3::page::{MAX_LIMIT, invalid_cursor_error};

fn frame(op: &str, args: Value) -> RequestFrame3 {
    let text = json!({"id": 43, "req": {"op": op, "args": args}}).to_string();
    RequestFrame3::parse(&text).unwrap()
}

fn inbox(
    recipient: &str,
    sort: &str,
    cursor: Option<&Cursor>,
    limit: u32,
    with_count: bool,
) -> RequestFrame3 {
    let mut args =
        json!({"agent_id": recipient, "sort": sort, "limit": limit, "with_count": with_count});
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    frame("message.inbox", args)
}

/// A pending message. `to` of `None` is a broadcast row with no recipient.
fn message(
    id: &str,
    from: &str,
    to: Option<&str>,
    created_ms: i64,
    expires_ms: Option<i64>,
) -> Message {
    Message {
        id: id.into(),
        channel: if to.is_some() {
            MessageChannel::Direct
        } else {
            MessageChannel::Broadcast
        },
        from_agent_id: from.into(),
        to_agent_id: to.map(str::to_owned),
        subject: "synthetic".into(),
        body: "synthetic".into(),
        created_at: iso_from_epoch_ms(created_ms),
        expires_at: expires_ms.map(iso_from_epoch_ms),
        status: MessageStatus::Pending,
        delivered_at: None,
        team_id: None,
        reply_to: None,
    }
}

/// The page of a one-frame reply. A count that was not asked for is absent from
/// the wire, not null.
fn page(reply: ReadReply, commit_seq: u64, with_count: bool) -> Page<Versioned<Value>> {
    let mut lines = reply.lines();
    let line = lines.next().unwrap();
    assert!(line.len() <= MAX_FRAME_BYTES + 1);
    assert!(lines.next().is_none());
    let mut frame: Value = serde_json::from_slice(&line).unwrap();
    assert_eq!(frame["id"], 43);
    assert_eq!(frame["commit_seq"], commit_seq);
    assert_eq!(frame["ok"].get("total").is_some(), with_count);
    serde_json::from_value(frame["ok"].take()).unwrap()
}

#[tokio::test]
async fn message_inbox_session_walk_keeps_its_cutoff_positions_revisions_and_counts() {
    let root = tempfile::tempdir().unwrap();
    let connection = session(CallerKind::Mcp, SessionMode::ReadOnly);
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);

    for storage in storages(&root) {
        // The excluded rows come first in both orders. Of the rows in the inbox
        // of `agt_1`, creation order, time order and id order all differ.
        let expected = storage
            .transaction(caller.clone(), Lane::Entities, |unit| {
                for excluded in [
                    message("msg_0", "agt_2", Some("agt_1"), 0, Some(NOW - 1)),
                    message("msg_1", "agt_1", Some("agt_2"), 0, None),
                    message("msg_2", "agt_2", None, 0, None),
                    Message {
                        status: MessageStatus::Delivered,
                        delivered_at: Some(iso_from_epoch_ms(1)),
                        ..message("msg_3", "agt_2", Some("agt_1"), 0, None)
                    },
                ] {
                    unit.create(Entity::Message(Box::new(excluded)))?;
                }
                let direct = message("msg_c", "agt_2", Some("agt_1"), 30, Some(NOW));
                let created = unit.create(Entity::Message(Box::new(direct.clone())))?;
                let direct = unit.update(
                    Entity::Message(Box::new(Message {
                        subject: "revised".into(),
                        ..direct
                    })),
                    created.revision,
                )?;
                let self_mail = unit.create(Entity::Message(Box::new(message(
                    "msg_d",
                    "agt_1",
                    Some("agt_1"),
                    10,
                    Some(NOW + 50),
                ))))?;
                let addressed = unit.create(Entity::Message(Box::new(Message {
                    channel: MessageChannel::Broadcast,
                    ..message("msg_b", "agt_2", Some("agt_1"), 20, None)
                })))?;
                Ok([direct, self_mail, addressed])
            })
            .await
            .unwrap();
        assert_eq!(expected[0].revision.get(), 2);
        let port = Counted::new(storage.as_ref());

        for (sort, order) in [("default", [1, 2, 0]), ("id", [2, 0, 1])] {
            let mut cursor = None;
            for (i, index) in order.into_iter().enumerate() {
                // The clock is past both expiries from the second page on.
                let served = Served {
                    now_ms: NOW + 100 * i as i64,
                    ..served(None)
                };
                let commit_seq = 70 + i as u64;
                let with_count = i % 2 == 0;
                let request = inbox("agt_1", sort, cursor.as_ref(), 1, with_count);
                let reply = read_message_inbox(
                    &served,
                    &connection,
                    Some(&record),
                    &port,
                    &request,
                    commit_seq,
                )
                .await
                .unwrap();
                assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
                let page = page(reply, commit_seq, with_count);
                assert_eq!(page.total, with_count.then_some(3));
                assert_eq!(page.items.len(), 1);
                let row = &page.items[0];
                let stored = &expected[index];
                let Entity::Message(message) = &stored.entity else {
                    panic!("expected a message record");
                };
                let mut projected = row.entity.clone();
                assert_eq!(
                    projected.as_object_mut().unwrap().remove("position"),
                    Some(json!(stored.position))
                );
                assert!(stored.position > 0);
                assert_eq!(projected, serde_json::to_value(message).unwrap());
                assert_eq!(row.revision.get(), stored.revision.get());
                cursor = page.next_cursor;
                assert_eq!(cursor.is_some(), i < 2);
            }
        }

        // A new walk takes a new cutoff.
        let later = Served {
            now_ms: NOW + 100,
            ..served(None)
        };
        let request = inbox("agt_1", "id", None, MAX_LIMIT, true);
        let reply = read_message_inbox(&later, &connection, Some(&record), &port, &request, 80)
            .await
            .unwrap();
        let live = page(reply, 80, true);
        assert_eq!(live.total, Some(1));
        assert_eq!(live.items.len(), 1);
        assert_eq!(live.items[0].entity["id"], "msg_b");
        assert!(live.next_cursor.is_none());
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
    }
}

#[tokio::test]
async fn message_inbox_resume_requires_current_session_and_the_original_query() {
    let root = tempfile::tempdir().unwrap();
    let connection = cli();
    let lease = held_lease();
    let held = served(Some(&lease));
    let caller = task();
    let record = authenticated(&connection, caller.clone(), Some(lease.clone()));
    let other = Served {
        project: "other",
        ..held
    };
    let other_caller = owner(other.project);
    let other_record = authenticated(&connection, other_caller.clone(), None);
    let wrong_connection = cli();
    let worker_record = authenticated(&connection, worker(), None);
    let expired = Served {
        now_ms: lease.expires_at + 1,
        ..held
    };
    let released = served(None);
    let newer = Lease {
        epoch: lease.epoch + 1,
        ..lease.clone()
    };
    let superseded = served(Some(&newer));

    for storage in storages(&root) {
        for (project, ids) in [
            (owner(PROJECT), ["msg_1", "msg_2"]),
            (other_caller.clone(), ["msg_8", "msg_9"]),
        ] {
            storage
                .transaction(project, Lane::Entities, move |unit| {
                    for id in ids {
                        unit.create(Entity::Message(Box::new(message(
                            id,
                            "agt_2",
                            Some("agt_1"),
                            0,
                            None,
                        ))))?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
        }
        let port = Counted::new(storage.as_ref());
        let first = inbox("agt_1", "id", None, 1, false);
        let reply = read_message_inbox(&held, &connection, Some(&record), &port, &first, 1)
            .await
            .unwrap();
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
        let cursor = page(reply, 1, false).next_cursor.unwrap();
        let resume = inbox("agt_1", "id", Some(&cursor), 1, false);

        for (facts, session, auth) in [
            (&held, &connection, None),
            (&held, &wrong_connection, Some(&record)),
            (&held, &connection, Some(&other_record)),
            (&held, &connection, Some(&worker_record)),
            (&other, &connection, Some(&record)),
            (&expired, &connection, Some(&record)),
            (&released, &connection, Some(&record)),
            (&superseded, &connection, Some(&record)),
        ] {
            assert_refused(read_message_inbox(facts, session, auth, &Untouched, &resume, 2).await);
        }

        for (recipient, sort) in [("agt_2", "id"), ("agt_1", "default")] {
            let changed = inbox(recipient, sort, Some(&cursor), 1, false);
            let error = read_message_inbox(&held, &connection, Some(&record), &port, &changed, 2)
                .await
                .unwrap_err();
            assert_eq!(error, invalid_cursor_error());
            assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
        }

        // Another project's session cannot continue the walk, and reads only
        // its own rows.
        let error = read_message_inbox(&other, &connection, Some(&other_record), &port, &resume, 2)
            .await
            .unwrap_err();
        assert_eq!(error, invalid_cursor_error());
        assert_eq!(port.opens(), (vec![other_caller.clone()], vec![]));
        let own = inbox("agt_1", "id", None, MAX_LIMIT, true);
        let reply = read_message_inbox(&other, &connection, Some(&other_record), &port, &own, 3)
            .await
            .unwrap();
        let theirs = page(reply, 3, true);
        let ids: Vec<_> = theirs.items.iter().map(|item| &item.entity["id"]).collect();
        assert_eq!(ids, ["msg_8", "msg_9"]);
        assert_eq!(theirs.total, Some(2));
        assert_eq!(port.opens(), (vec![other_caller.clone()], vec![]));

        let reply = read_message_inbox(&held, &connection, Some(&record), &port, &resume, 2)
            .await
            .unwrap();
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
        let second = page(reply, 2, false);
        assert_eq!(second.items.len(), 1);
        assert_eq!(second.items[0].entity["id"], "msg_2");
        assert!(second.next_cursor.is_none());
    }
}

#[tokio::test]
async fn message_inbox_keeps_cutoff_count_and_continuation_when_the_frame_shortens_a_page() {
    let root = tempfile::tempdir().unwrap();
    let connection = cli();
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);

    for storage in storages(&root) {
        storage
            .transaction(caller.clone(), Lane::Entities, |unit| {
                for id in ["msg_1", "msg_2", "msg_3"] {
                    unit.create(Entity::Message(Box::new(Message {
                        body: "x".repeat(MAX_FRAME_BYTES / 2),
                        ..message(id, "agt_2", Some("agt_1"), 0, Some(NOW))
                    })))?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let port = Counted::new(storage.as_ref());
        let mut cursor = None;
        for (i, id) in ["msg_1", "msg_2", "msg_3"].into_iter().enumerate() {
            let served = Served {
                now_ms: NOW + i as i64,
                ..served(None)
            };
            let request = inbox("agt_1", "id", cursor.as_ref(), MAX_LIMIT, true);
            let reply = read_message_inbox(&served, &connection, Some(&record), &port, &request, 5)
                .await
                .unwrap();
            assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
            let page = page(reply, 5, true);
            assert_eq!(page.total, Some(3));
            assert_eq!(page.items.len(), 1);
            assert_eq!(page.items[0].entity["id"], id);
            cursor = page.next_cursor;
            assert_eq!(cursor.is_some(), id != "msg_3");
        }
    }
}

#[tokio::test]
async fn message_inbox_requires_a_recipient_and_bounds_and_does_not_admit_list() {
    for args in [
        json!({}),
        json!({"agent_id": "agt_1", "limit": 0}),
        json!({"agent_id": "agt_1", "limit": MAX_LIMIT + 1}),
    ] {
        let text = json!({"id": 43, "req": {"op": "message.inbox", "args": args}}).to_string();
        assert!(RequestFrame3::parse(&text).is_err(), "{text}");
    }
    let list = frame("message.list", json!({"agent_id": "agt_1"}));
    let connection = cli();
    let record = authenticated(&connection, owner(PROJECT), None);
    let error = read_message_inbox(
        &served(None),
        &connection,
        Some(&record),
        &Untouched,
        &list,
        1,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArguments);
    assert_eq!(error.execution, Execution::NotExecuted);
}
