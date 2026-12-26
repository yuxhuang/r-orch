use super::super::read_message_list::read_message_list;
use super::*;
use orch_core::clock::iso_from_epoch_ms;
use orch_domain::message::{Message, MessageChannel, MessageStatus};
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::v3::page::{MAX_LIMIT, invalid_cursor_error};

fn frame(op: &str, args: Value) -> String {
    json!({"id": 41, "req": {"op": op, "args": args}}).to_string()
}

fn list(
    participant: Option<&str>,
    sort: &str,
    cursor: Option<&Cursor>,
    limit: u32,
    with_count: bool,
) -> RequestFrame3 {
    let mut args = json!({"sort": sort, "limit": limit, "with_count": with_count});
    if let Some(participant) = participant {
        args["agent_id"] = json!(participant);
    }
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    RequestFrame3::parse(&frame("message.list", args)).unwrap()
}

fn message(id: &str, from: &str, to: Option<&str>) -> Message {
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
        created_at: iso_from_epoch_ms(0),
        expires_at: None,
        status: MessageStatus::Pending,
        delivered_at: None,
        team_id: None,
        reply_to: None,
    }
}

fn page(reply: ReadReply, commit_seq: u64) -> Page<Versioned<Value>> {
    let mut lines = reply.lines();
    let line = lines.next().unwrap();
    assert!(line.len() <= MAX_FRAME_BYTES + 1);
    assert!(lines.next().is_none());
    let mut frame: Value = serde_json::from_slice(&line).unwrap();
    assert_eq!(frame["id"], 41);
    assert_eq!(frame["commit_seq"], commit_seq);
    serde_json::from_value(frame["ok"].take()).unwrap()
}

#[tokio::test]
async fn message_list_session_walk_preserves_visibility_positions_revisions_and_counts() {
    let root = tempfile::tempdir().unwrap();
    let served = served(None);
    let connection = session(CallerKind::Mcp, SessionMode::ReadOnly);
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);

    for storage in storages(&root) {
        let expected = storage
            .transaction(caller.clone(), Lane::Entities, |unit| {
                let incoming = message("msg_z", "agt_2", Some("agt_1"));
                let before = unit.create(Entity::Message(Box::new(incoming.clone())))?;
                let incoming = unit.update(
                    Entity::Message(Box::new(Message {
                        status: MessageStatus::Delivered,
                        delivered_at: Some(iso_from_epoch_ms(1)),
                        ..incoming
                    })),
                    before.revision,
                )?;
                unit.create(Entity::Message(Box::new(message("msg_0", "agt_2", None))))?;
                let outgoing = unit.create(Entity::Message(Box::new(Message {
                    expires_at: Some(iso_from_epoch_ms(2)),
                    status: MessageStatus::Expired,
                    ..message("msg_b", "agt_1", Some("agt_2"))
                })))?;
                let self_mail = unit.create(Entity::Message(Box::new(message(
                    "msg_a",
                    "agt_1",
                    Some("agt_1"),
                ))))?;
                let broadcast =
                    unit.create(Entity::Message(Box::new(message("msg_y", "agt_1", None))))?;
                Ok([incoming, outgoing, self_mail, broadcast])
            })
            .await
            .unwrap();
        assert_eq!(expected[0].revision.get(), 2);
        let port = Counted::new(storage.as_ref());

        for (sort, order) in [("default", [0, 1, 2, 3]), ("id", [2, 1, 3, 0])] {
            let mut cursor = None;
            for (i, index) in order.into_iter().enumerate() {
                let commit_seq = 70 + i as u64;
                let with_count = i % 2 == 0;
                let request = list(Some("agt_1"), sort, cursor.as_ref(), 1, with_count);
                let reply = read_message_list(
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
                let page = page(reply, commit_seq);
                assert_eq!(page.total, with_count.then_some(4));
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
                assert_eq!(cursor.is_some(), i < 3);
            }
        }

        let unfiltered = list(None, "id", None, MAX_LIMIT, true);
        let reply = read_message_list(&served, &connection, Some(&record), &port, &unfiltered, 80)
            .await
            .unwrap();
        let all = page(reply, 80);
        let ids: Vec<_> = all
            .items
            .iter()
            .map(|item| item.entity["id"].as_str().unwrap())
            .collect();
        assert_eq!(ids, ["msg_0", "msg_a", "msg_b", "msg_y", "msg_z"]);
        assert_eq!(all.total, Some(5));
        assert!(all.next_cursor.is_none());
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
    }
}

#[tokio::test]
async fn message_list_resume_requires_current_session_and_the_original_query() {
    let root = tempfile::tempdir().unwrap();
    let connection = cli();
    let lease = held_lease();
    let served = served(Some(&lease));
    let caller = task();
    let record = authenticated(&connection, caller.clone(), Some(lease.clone()));
    let other = Served {
        project: "other",
        ..served
    };
    let other_caller = owner(other.project);
    let other_record = authenticated(&connection, other_caller.clone(), None);
    let wrong_connection = cli();
    let worker_record = authenticated(&connection, worker(), None);
    let expired = Served {
        now_ms: lease.expires_at + 1,
        ..served
    };

    for storage in storages(&root) {
        for project in [owner(PROJECT), other_caller.clone()] {
            storage
                .transaction(project, Lane::Entities, |unit| {
                    for id in ["msg_1", "msg_2"] {
                        unit.create(Entity::Message(Box::new(message(
                            id,
                            "agt_1",
                            Some("agt_2"),
                        ))))?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
        }
        let port = Counted::new(storage.as_ref());
        let first = list(Some("agt_1"), "id", None, 1, false);
        let reply = read_message_list(&served, &connection, Some(&record), &port, &first, 1)
            .await
            .unwrap();
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
        let cursor = page(reply, 1).next_cursor.unwrap();
        let resume = list(Some("agt_1"), "id", Some(&cursor), 1, false);

        for (facts, session, auth) in [
            (&served, &connection, None),
            (&served, &wrong_connection, Some(&record)),
            (&served, &connection, Some(&other_record)),
            (&served, &connection, Some(&worker_record)),
            (&expired, &connection, Some(&record)),
        ] {
            assert_refused(read_message_list(facts, session, auth, &Untouched, &resume, 2).await);
        }

        for (participant, sort) in [
            (None, "id"),
            (Some("agt_2"), "id"),
            (Some("agt_1"), "default"),
        ] {
            let changed = list(participant, sort, Some(&cursor), 1, false);
            let error = read_message_list(&served, &connection, Some(&record), &port, &changed, 2)
                .await
                .unwrap_err();
            assert_eq!(error, invalid_cursor_error());
            assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
        }
        let error = read_message_list(&other, &connection, Some(&other_record), &port, &resume, 2)
            .await
            .unwrap_err();
        assert_eq!(error, invalid_cursor_error());
        assert_eq!(port.opens(), (vec![other_caller.clone()], vec![]));

        let reply = read_message_list(&served, &connection, Some(&record), &port, &resume, 2)
            .await
            .unwrap();
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
        let second = page(reply, 2);
        assert_eq!(second.items.len(), 1);
        assert_eq!(second.items[0].entity["id"], "msg_2");
        assert!(second.next_cursor.is_none());
    }
}

#[tokio::test]
async fn message_list_keeps_count_and_continuation_when_the_frame_shortens_a_page() {
    let root = tempfile::tempdir().unwrap();
    let served = served(None);
    let connection = cli();
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);

    for storage in storages(&root) {
        storage
            .transaction(caller.clone(), Lane::Entities, |unit| {
                for id in ["msg_1", "msg_2", "msg_3"] {
                    unit.create(Entity::Message(Box::new(Message {
                        body: "x".repeat(MAX_FRAME_BYTES / 2),
                        ..message(id, "agt_1", Some("agt_2"))
                    })))?;
                }
                Ok(())
            })
            .await
            .unwrap();
        let port = Counted::new(storage.as_ref());
        let mut cursor = None;
        for id in ["msg_1", "msg_2", "msg_3"] {
            let request = list(None, "id", cursor.as_ref(), MAX_LIMIT, true);
            let reply = read_message_list(&served, &connection, Some(&record), &port, &request, 5)
                .await
                .unwrap();
            assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
            let page = page(reply, 5);
            assert_eq!(page.total, Some(3));
            assert_eq!(page.items.len(), 1);
            assert_eq!(page.items[0].entity["id"], id);
            cursor = page.next_cursor;
            assert_eq!(cursor.is_some(), id != "msg_3");
        }
    }
}

#[tokio::test]
async fn message_list_rejects_out_of_bounds_limits_and_does_not_admit_inbox() {
    for limit in [0, MAX_LIMIT + 1] {
        assert!(RequestFrame3::parse(&frame("message.list", json!({"limit": limit}))).is_err());
    }
    let inbox =
        RequestFrame3::parse(&frame("message.inbox", json!({"agent_id": "agt_1"}))).unwrap();
    let connection = cli();
    let record = authenticated(&connection, owner(PROJECT), None);
    let error = read_message_list(
        &served(None),
        &connection,
        Some(&record),
        &Untouched,
        &inbox,
        1,
    )
    .await
    .unwrap_err();
    assert_eq!(error.code, ErrorCode::InvalidArguments);
    assert_eq!(error.execution, Execution::NotExecuted);
}
