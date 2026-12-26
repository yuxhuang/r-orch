use super::super::read_context_reply::read_context_list;
use super::*;
use orch_core::clock::iso_from_epoch_ms;
use orch_core::storage::ContextEntry;
use orch_proto::frame::MAX_FRAME_BYTES;
use orch_proto::v3::page::invalid_cursor_error;
use orch_proto::v3::time;

fn list(cursor: Option<&Cursor>, with_count: bool) -> RequestFrame3 {
    let mut args = json!({"limit": 100, "sort": "id", "with_count": with_count});
    if let Some(cursor) = cursor {
        args["cursor"] = json!(cursor.as_str());
    }
    RequestFrame3::parse(
        &json!({
            "id": u64::MAX, "req": {"op": "context.list", "args": args}
        })
        .to_string(),
    )
    .unwrap()
}

fn entry(key: &str, value: String, expires_at: Option<i64>) -> Entity {
    Entity::Context(ContextEntry {
        key: key.into(),
        value,
        created_at: iso_from_epoch_ms(0),
        updated_at: iso_from_epoch_ms(0),
        ttl_ms: None,
        expires_at: expires_at.map(iso_from_epoch_ms),
    })
}

fn page(reply: ReadReply, commit_seq: u64) -> Page<Versioned<Value>> {
    let mut lines = reply.lines();
    let line = lines.next().unwrap();
    assert!(line.len() <= MAX_FRAME_BYTES + 1);
    assert!(lines.next().is_none(), "a shortened page fits one frame");
    let mut frame: Value = serde_json::from_slice(&line).unwrap();
    assert_eq!(frame["id"], u64::MAX);
    assert_eq!(frame["commit_seq"], commit_seq);
    serde_json::from_value(frame["ok"].take()).unwrap()
}

#[tokio::test]
async fn context_list_walk_keeps_revisions_and_the_cutoff_when_pages_are_shortened() {
    let root = tempfile::tempdir().unwrap();
    let served = served(None);
    let later = Served {
        now_ms: served.now_ms + 1,
        ..served
    };
    let connection = cli();
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);
    let wide = "é".repeat(300_000);

    for storage in storages(&root) {
        let wide = wide.clone();
        storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                unit.create(entry("k3", wide.clone(), None))?;
                unit.create(entry("k0", "expired".into(), Some(NOW - 1)))?;
                unit.create(entry("k2", wide, Some(NOW)))?;
                let first = unit.create(entry("k1", "before update".into(), None))?;
                unit.update(entry("k1", "x".repeat(600_000), None), first.revision)?;
                Ok(())
            })
            .await
            .unwrap();
        let port = Counted::new(storage.as_ref());

        let mut cursor = None;
        for (index, (key, revision, value)) in [
            ("k1", 2, "x".repeat(600_000)),
            ("k2", 1, "é".repeat(300_000)),
            ("k3", 1, "é".repeat(300_000)),
        ]
        .into_iter()
        .enumerate()
        {
            let commit_seq = u64::MAX - index as u64;
            let reply = read_context_list(
                if index == 0 { &served } else { &later },
                &connection,
                Some(&record),
                &port,
                &list(cursor.as_ref(), index != 1),
                commit_seq,
            )
            .await
            .unwrap();
            assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
            let found = page(reply, commit_seq);
            assert_eq!(found.total, (index != 1).then_some(3));
            assert_eq!(found.items.len(), 1);
            assert_eq!(found.items[0].entity["key"], key);
            assert_eq!(found.items[0].entity["value"], value);
            assert_eq!(found.items[0].revision.get(), revision);
            cursor = found.next_cursor;
            if index < 2 {
                assert_eq!(time::open(cursor.as_ref().unwrap()).unwrap().0, NOW);
            }
        }
        assert!(cursor.is_none());
    }
}

#[tokio::test]
async fn context_list_refuses_a_mismatched_cutoff_and_cross_project_continuation() {
    let root = tempfile::tempdir().unwrap();
    let served = served(None);
    let connection = cli();
    let caller = owner(PROJECT);
    let record = authenticated(&connection, caller.clone(), None);
    let other = Served {
        project: "other",
        ..served
    };
    let other_caller = owner(other.project);
    let other_record = authenticated(&connection, other_caller.clone(), None);

    for storage in storages(&root) {
        for caller in [&caller, &other_caller] {
            storage
                .transaction(caller.clone(), Lane::Entities, |unit| {
                    unit.create(entry("k1", "one".into(), None))?;
                    unit.create(entry("k2", "two".into(), None))?;
                    Ok(())
                })
                .await
                .unwrap();
        }
        let port = Counted::new(storage.as_ref());
        let mut first = list(None, false);
        first.page.as_mut().unwrap().limit = 1;
        let reply = read_context_list(&served, &connection, Some(&record), &port, &first, 17)
            .await
            .unwrap();
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));
        let cursor = page(reply, 17).next_cursor.unwrap();

        let (as_of, position) = time::open(&cursor).unwrap();
        let moved = time::seal(as_of + 1, position).unwrap();
        let error = read_context_list(
            &served,
            &connection,
            Some(&record),
            &port,
            &list(Some(&moved), false),
            18,
        )
        .await
        .unwrap_err();
        assert_eq!(error, invalid_cursor_error());
        assert_eq!(port.opens(), (vec![caller.clone()], vec![]));

        let resume = list(Some(&cursor), false);
        assert_refused(
            read_context_list(
                &served,
                &connection,
                Some(&other_record),
                &Untouched,
                &resume,
                19,
            )
            .await,
        );
        let error = read_context_list(&other, &connection, Some(&other_record), &port, &resume, 20)
            .await
            .unwrap_err();
        assert_eq!(error, invalid_cursor_error());
        assert_eq!(port.opens(), (vec![other_caller.clone()], vec![]));
    }
}
