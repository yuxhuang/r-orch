fn observed_labels(tx: &rusqlite::Transaction<'_>, id: &str) -> (Option<String>, Option<String>) {
    tx.query_row(
        "SELECT model,adapter_version FROM runs WHERE project_id='p' AND id=?1",
        [id],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )
    .unwrap()
}
fn usage_connection(path: &std::path::Path) -> rusqlite::Connection {
    let conn = rusqlite::Connection::open(path).unwrap();
    for ddl in [
        crate::sqlite::migrations::INITIAL_SCHEMA,
        crate::sqlite::migrations::ATTENTION_FACTS,
        crate::sqlite::migrations::TASK_FORMAT,
        crate::sqlite::migrations::AGENT_TEAM_RUN,
    ] {
        conn.execute_batch(ddl).unwrap();
    }
    conn
}
// Finish owns the five independent observations; Run.tokens remains detail data.
fn usage_observations(tx: &rusqlite::Transaction<'_>, id: &str) -> [Option<i64>; 5] {
    tx.query_row(
        "SELECT tokens_input,tokens_output,tokens_reasoning,tokens_cache_read,tokens_cache_write FROM runs WHERE project_id='p' AND id=?1",
        [id],
        |row| Ok([row.get(0)?, row.get(1)?, row.get(2)?, row.get(3)?, row.get(4)?]),
    ).unwrap()
}

#[test]
fn native_new_run_usage_observations_are_unknown_even_with_detail_tokens() {
    let (temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let db = temp.path().join("new.sqlite");
    let mut conn = usage_connection(&db);
    let tx = conn.transaction().unwrap();
    let mut expected = Vec::new();
    let mut sql = NativeSql::new(&tx, &disk, "p", 123);
    for (i, tokens) in [
        None,
        Some(Default::default()),
        Some(
            serde_json::from_value(
                json!({"input":u64::MAX,"output":u64::MAX,"reasoning":u64::MAX,
            "cache_read":u64::MAX,"cache_write":u64::MAX,"total":u64::MAX}),
            )
            .unwrap(),
        ),
        Some(
            serde_json::from_value(json!({
                "input":1,"output":2,"reasoning":3,"cache_read":4,"cache_write":5,"total":99
            }))
            .unwrap(),
        ),
    ]
    .into_iter()
    .enumerate()
    {
        let mut original = run();
        original.id = format!("new{i}");
        original.tokens = tokens;
        let saved = sql.create(Entity::Run(Box::new(original.clone()))).unwrap();
        assert_eq!(usage_observations(&tx, &original.id), [None; 5]);
        assert_eq!(observed_labels(&tx, &original.id), (None, None));
        assert_eq!(
            sql.get(Family::Run, &original.id).unwrap(),
            Some(saved.clone())
        );
        expected.push(saved);
    }
    tx.commit().unwrap();
    conn.close().unwrap();
    let mut conn = rusqlite::Connection::open(&db).unwrap();
    let tx = conn.transaction().unwrap();
    let sql = NativeSql::new(&tx, &disk, "p", 123);
    assert_eq!(
        tx.query_row("SELECT count(*) FROM runs", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        4
    );
    for saved in expected {
        let id = saved.entity.id();
        assert_eq!(sql.get(Family::Run, id).unwrap(), Some(saved.clone()));
        assert_eq!(usage_observations(&tx, id), [None; 5]);
        assert_eq!(observed_labels(&tx, id), (None, None));
        let Entity::Run(r) = &saved.entity else {
            unreachable!()
        };
        let total: Option<i64> = tx
            .query_row("SELECT tokens_total FROM runs WHERE id=?1", [id], |r| {
                r.get(0)
            })
            .unwrap();
        assert_eq!(total, r.tokens.and_then(|v| i64::try_from(v.total).ok()));
    }
}

#[test]
fn native_existing_run_usage_observations_survive_update_reorder_and_reopen() {
    let (temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let db = temp.path().join("usage.sqlite");
    let mut conn = rusqlite::Connection::open(&db).unwrap();
    for schema in [
        crate::sqlite::migrations::INITIAL_SCHEMA,
        crate::sqlite::migrations::ATTENTION_FACTS,
        crate::sqlite::migrations::TASK_FORMAT,
        crate::sqlite::migrations::AGENT_TEAM_RUN,
    ] {
        conn.execute_batch(schema).unwrap();
    }
    let mut expected = Vec::new();
    for i in 0..5 {
        let mut observations = [None, Some(0), Some(7), Some(i64::MAX), Some(2)];
        observations.rotate_left(i);
        let tx = conn.transaction().unwrap();
        let mut sql = NativeSql::new(&tx, &disk, "p", 123);
        let mut original = run();
        original.id = format!("existing{i}");
        original.pid = Some(u32::MAX);
        original.process_start = Some(" Boot-é:東京 😀 \u{a0} ".into());
        let labels = (
            if i % 2 == 0 {
                Some(String::new())
            } else {
                None
            },
            if i % 2 == 0 {
                None
            } else {
                Some("cli-é:1".to_string())
            },
        );
        original.tokens = Some(
            serde_json::from_value(json!({
                "input":11,"output":12,"reasoning":13,"cache_read":14,"cache_write":15,"total":99
            }))
            .unwrap(),
        );
        let saved = sql.create(Entity::Run(Box::new(original.clone()))).unwrap();
        // Model stored observations, including existing pre-amendment rows.
        tx.execute("UPDATE runs SET tokens_input=?2,tokens_output=?3,tokens_reasoning=?4,tokens_cache_read=?5,tokens_cache_write=?6 WHERE project_id='p' AND id=?1",
            params![original.id, observations[0], observations[1], observations[2], observations[3], observations[4]]).unwrap();
        tx.execute(
            "UPDATE runs SET model=?2,adapter_version=?3 WHERE project_id='p' AND id=?1",
            params![original.id, labels.0, labels.1],
        )
        .unwrap();
        assert_eq!(observed_labels(&tx, &original.id), labels);
        assert_eq!(
            sql.get(Family::Run, &original.id).unwrap(),
            Some(saved.clone())
        );
        original.tokens = if i % 2 == 0 {
            None
        } else {
            Some(Default::default())
        };
        original.workspace_path = "changed".into();
        let updated = sql
            .update(Entity::Run(Box::new(original.clone())), saved.revision)
            .unwrap();
        assert_eq!(usage_observations(&tx, &original.id), observations);
        assert_eq!(
            sql.get(Family::Run, &original.id).unwrap(),
            Some(updated.clone())
        );
        let moved = sql
            .move_to_end(Family::Run, &original.id, updated.revision)
            .unwrap();
        assert!(moved.position > updated.position);
        assert_eq!(usage_observations(&tx, &original.id), observations);
        assert_eq!(
            sql.get(Family::Run, &original.id).unwrap(),
            Some(moved.clone())
        );
        assert_eq!(observed_labels(&tx, &original.id), labels);
        tx.commit().unwrap();
        expected.push((moved, observations, labels));
    }
    conn.close().unwrap();
    let mut conn = rusqlite::Connection::open(&db).unwrap();
    let tx = conn.transaction().unwrap();
    let sql = NativeSql::new(&tx, &disk, "p", 123);
    let page = sql
        .select(
            selection(
                &Filter::Runs {
                    task: None,
                    agent: None,
                    finished_since: None,
                },
                Sort::Id,
            ),
            None,
            100,
        )
        .unwrap();
    assert_eq!(page.items.len(), expected.len());
    for (saved, observations, labels) in expected {
        let id = saved.entity.id();
        assert_eq!(observed_labels(&tx, id), labels);
        assert_eq!(usage_observations(&tx, id), observations);
        let local: String = tx
            .query_row("SELECT local FROM runs WHERE id=?1", [id], |r| r.get(0))
            .unwrap();
        assert_eq!(
            serde_json::from_str::<Value>(&local).unwrap(),
            json!({"pid":u32::MAX,"process_start":" Boot-é:東京 😀 \u{a0} ","workspace_path":"changed"})
        );
        assert_eq!(sql.get(Family::Run, id).unwrap(), Some(saved.clone()));
        assert!(page.items.contains(&saved));
        tx.execute("SAVEPOINT damage", []).unwrap();
        tx.execute(
            "UPDATE runs SET tokens_total=123 WHERE project_id='p' AND id=?1",
            [id],
        )
        .unwrap();
        assert!(
            matches!(sql.get(Family::Run, id), Err(NativeError::Corrupt { check: "projection", ref locator, .. }) if locator == "tokens_total")
        );
        tx.execute_batch("ROLLBACK TO damage; RELEASE damage")
            .unwrap();
        assert_eq!(sql.get(Family::Run, id).unwrap(), Some(saved.clone()));
        for damaged in [
            json!({"pid":u32::MAX,"workspace_path":"changed"}),
            json!({"pid":u32::MAX,"process_start":"different","workspace_path":"changed"}),
            json!({"pid":u32::MAX,"process_start":" Boot-é:東京 😀 \u{a0} ","workspace_path":"changed","extra":1}),
        ] {
            tx.execute("SAVEPOINT local_damage", []).unwrap();
            tx.execute(
                "UPDATE runs SET local=?2 WHERE id=?1",
                params![id, damaged.to_string()],
            )
            .unwrap();
            assert!(
                matches!(sql.get(Family::Run,id), Err(NativeError::Corrupt { check: "projection", ref locator, .. }) if locator == "local")
            );
            tx.execute_batch("ROLLBACK TO local_damage; RELEASE local_damage")
                .unwrap();
            assert_eq!(sql.get(Family::Run, id).unwrap(), Some(saved.clone()));
        }
    }
}

#[test]
fn invalid_native_process_identity_leaves_rows_detail_revision_and_writer_usable() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = native_conn();
    let tx = conn.transaction().unwrap();
    let mut sql = NativeSql::new(&tx, &disk, "p", 123);
    let mut original = run();
    original.pid = Some(42);
    original.process_start = Some("boot:42".into());
    let saved = sql.create(Entity::Run(Box::new(original.clone()))).unwrap();
    for (pid, text) in [
        (None, "boot:42".to_owned()),
        (Some(42), String::new()),
        (Some(42), "a".repeat(257)),
        (Some(42), "a\u{85}b".into()),
    ] {
        let mut bad = original.clone();
        bad.pid = pid;
        bad.process_start = Some(text);
        assert!(matches!(
            sql.update(Entity::Run(Box::new(bad.clone())), saved.revision),
            Err(NativeError::Encoding)
        ));
        bad.id = "refused".into();
        assert!(matches!(
            sql.create(Entity::Run(Box::new(bad))),
            Err(NativeError::Encoding)
        ));
        assert_eq!(sql.get(Family::Run, "r").unwrap(), Some(saved.clone()));
        assert_eq!(
            tx.query_row("SELECT count(*) FROM runs", [], |r| r.get::<_, i64>(0))
                .unwrap(),
            1
        );
    }
    original.id = "later".into();
    assert!(sql.create(Entity::Run(Box::new(original))).is_ok());
}
