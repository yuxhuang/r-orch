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
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = native_conn();
    let tx = conn.transaction().unwrap();
    let mut sql = NativeSql::new(&tx, &disk, "p", 123);
    for (i, tokens) in [
        None,
        Some(Default::default()),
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
        assert_eq!(sql.get(Family::Run, &original.id).unwrap(), Some(saved));
    }
}

#[test]
fn native_run_token_observation_columns_are_not_projections_and_survive_reopen() {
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
        tx.commit().unwrap();
        expected.push((moved, observations));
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
                },
                Sort::Id,
            ),
            None,
            100,
        )
        .unwrap();
    assert_eq!(page.items.len(), expected.len());
    for (saved, observations) in expected {
        let id = saved.entity.id();
        assert_eq!(usage_observations(&tx, id), observations);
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
        assert_eq!(sql.get(Family::Run, id).unwrap(), Some(saved));
    }
}
