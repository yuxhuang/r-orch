use super::*;
use orch_core::store::Entity;
use orch_domain::Run;
use rusqlite::StatementStatus;

fn run(id: &str, start: &str, status: RunStatus) -> Run {
    Run {
        id: id.into(),
        task_id: "task".into(),
        agent_id: "agent".into(),
        attempt: 1,
        status,
        started_at: start.into(),
        finished_at: None,
        workspace_path: "/synthetic".into(),
        prompt: "synthetic".into(),
        pid: None,
        process_start: None,
        error: None,
        error_kind: None,
        tokens: None,
    }
}

#[test]
fn history_uses_original_text_and_id_across_forms_and_the_top_ten_boundary() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = super::super::DiskBlobStore::open(data.root()).unwrap();
    let mut conn = super::super::tests::native_conn();
    let tx = conn.transaction().unwrap();
    let mut p = NativeSql::new(&tx, &disk, "p", 0);
    let large_id = "z".repeat(70_000);
    let digest = BlobHash::of(large_id.as_bytes()).to_string();
    let large_task = "t".repeat(70_001);
    let large_start = "q".repeat(70_002);
    for n in (0..12).rev() {
        let row = run(&format!("tied-{n:02}"), "equal", RunStatus::Succeeded);
        p.create(Entity::Run(Box::new(row))).unwrap();
    }
    let mut indirect = run(&large_id, &large_start, RunStatus::Failed);
    indirect.task_id.clone_from(&large_task);
    p.create(Entity::Run(Box::new(indirect))).unwrap();
    p.create(Entity::Run(Box::new(run(
        &digest,
        &large_start,
        RunStatus::Succeeded,
    ))))
    .unwrap();
    p.create(Entity::Run(Box::new(run(
        "opaque",
        "zz",
        RunStatus::Cancelled,
    ))))
    .unwrap();

    let mut other = NativeSql::new(&tx, &disk, "other", 0);
    other
        .create(Entity::Run(Box::new(run(&digest, "zz", RunStatus::Failed))))
        .unwrap();

    let budget = Arc::new(Semaphore::new(REPLY_WORKSPACE as usize * 4));
    let result = finished(&p, &budget, || Ok(())).unwrap();
    let ids: Vec<_> = result.runs().iter().map(|row| row.id.as_str()).collect();
    assert_eq!(&ids[..2], &[digest.as_str(), large_id.as_str()]);
    let ties: Vec<_> = (0..8).map(|n| format!("tied-{n:02}")).collect();
    assert_eq!(ids[2..], ties);
    assert_eq!(result.runs()[1].task_id, large_task);
    assert_eq!(result.runs()[1].started_at, large_start);
    assert_eq!(
        finished(&other, &budget, || Ok(())).unwrap().runs()[0].started_at,
        "zz"
    );
}

#[test]
fn scan_skips_large_excluded_objects_even_with_an_indirect_root() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = super::super::DiskBlobStore::open(data.root()).unwrap();
    let mut conn = super::super::tests::native_conn();
    let tx = conn.transaction().unwrap();
    let mut sql = NativeSql::new(&tx, &disk, "p", 0);

    let mut active = run("active", "opaque", RunStatus::Running);
    active.prompt = "p".repeat(250_000);
    active.error = Some("e".repeat(200_000));
    active.workspace_path = "\n".repeat(40_000); // Inline slot, indirect JSON root.
    sql.create(Entity::Run(Box::new(active))).unwrap();
    let mut settled = run("settled", "1970-01-01T00:00:00Z", RunStatus::Succeeded);
    settled.prompt = "x".repeat(300_000);
    settled.workspace_path = "w".repeat(180_000);
    sql.create(Entity::Run(Box::new(settled))).unwrap();
    let root_hash: String = tx
        .query_row(
            "SELECT sha256 FROM entity_blob_refs WHERE project_id='p' AND family='run'
         AND entity_key='active' AND locator=''",
            [],
            |row| row.get(0),
        )
        .unwrap();
    tx.execute("DELETE FROM entity_blob_refs WHERE locator='/prompt'", [])
        .unwrap();
    disk.take_accesses();

    let budget = Arc::new(Semaphore::new(REPLY_WORKSPACE as usize * 2));
    let mut seen = Vec::new();
    scan(
        &sql,
        &budget,
        || Ok(()),
        |row| {
            seen.push((
                row.id.len(),
                row.status,
                orch_core::clock::epoch_ms_from_iso(&row.started_at),
            ));
            Ok(())
        },
    )
    .unwrap();
    assert_eq!(
        seen,
        [
            (6, RunStatus::Running, None),
            (7, RunStatus::Succeeded, Some(0))
        ]
    );
    assert_eq!(
        finished(&sql, &budget, || Ok(())).unwrap().runs()[0].id,
        "settled"
    );
    let opens: Vec<_> = disk
        .take_accesses()
        .into_iter()
        .filter(|entry| entry.op == "open")
        .collect();
    assert_eq!(opens.len(), 2);
    assert!(
        opens
            .iter()
            .all(|entry| entry.hash.to_string() == root_hash)
    );
    assert!(sql.get(super::super::Family::Run, "settled").is_err());
}

#[test]
fn late_damage_and_excluded_row_budget_refusal_release_every_permit() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = super::super::DiskBlobStore::open(data.root()).unwrap();
    let mut conn = super::super::tests::native_conn();
    let tx = conn.transaction().unwrap();
    let mut sql = NativeSql::new(&tx, &disk, "p", 0);
    sql.create(Entity::Run(Box::new(run(
        "a",
        "valid",
        RunStatus::Succeeded,
    ))))
    .unwrap();
    let mut excluded = run("z", "opaque", RunStatus::Running);
    excluded.started_at = "o".repeat(70_000);
    sql.create(Entity::Run(Box::new(excluded))).unwrap();

    let workspace = REPLY_WORKSPACE as usize;
    let small = Arc::new(Semaphore::new(workspace + 65_536));
    assert!(matches!(
        finished(&sql, &small, || Ok(())),
        Err(NativeError::Store(_))
    ));
    assert_eq!(small.available_permits(), workspace + 65_536);

    let large = Arc::new(Semaphore::new(workspace * 2));
    let result = finished(&sql, &large, || Ok(())).unwrap();
    assert_eq!(result.runs()[0].id, "a");
    assert_eq!(
        large.available_permits(),
        workspace - ("a".len() + "task".len() + "valid".len())
    );
    drop(result);
    assert_eq!(large.available_permits(), workspace * 2);

    tx.execute(
        "DELETE FROM entity_blob_refs WHERE entity_key='z' AND locator='/started_at'",
        [],
    )
    .unwrap();
    assert!(matches!(
        finished(&sql, &large, || Ok(())),
        Err(NativeError::Corrupt {
            check: "missing chunk",
            ..
        })
    ));
    assert_eq!(large.available_permits(), workspace * 2);
}

#[test]
fn malformed_inline_root_extent_beats_reply_budget_exhaustion() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = super::super::DiskBlobStore::open(data.root()).unwrap();
    let mut conn = super::super::tests::native_conn();
    let tx = conn.transaction().unwrap();
    let mut sql = NativeSql::new(&tx, &disk, "p", 0);
    sql.create(Entity::Run(Box::new(run(
        "a",
        "valid",
        RunStatus::Succeeded,
    ))))
    .unwrap();

    let capacity = REPLY_WORKSPACE as usize + 16_384;
    let budget = Arc::new(Semaphore::new(capacity));
    let result = finished(&sql, &budget, || Ok(())).unwrap();
    assert_eq!(result.runs()[0].id, "a");
    drop(result);
    assert_eq!(budget.available_permits(), capacity);

    tx.pragma_update(None, "ignore_check_constraints", true)
        .unwrap();
    tx.execute(
        "UPDATE entity_details SET detail_bytes=65536
         WHERE project_id='p' AND family='run' AND entity_key='a'",
        [],
    )
    .unwrap();
    tx.pragma_update(None, "ignore_check_constraints", false)
        .unwrap();
    assert!(matches!(
        finished(&sql, &budget, || Ok(())),
        Err(NativeError::Corrupt {
            check: "detail extent",
            ..
        })
    ));
    assert_eq!(budget.available_permits(), capacity);
}

#[test]
fn physical_scan_uses_the_project_prefix_and_no_sorter() {
    let conn = super::super::tests::native_conn();
    conn.execute(
        "WITH RECURSIVE n(i) AS (VALUES(1) UNION ALL SELECT i+1 FROM n WHERE i<512)
         INSERT INTO runs(project_id,id,task_id,agent_id,status,revision)
         SELECT CASE WHEN i<9 THEN 'target' ELSE 'other' END,
                printf('run-%04d',i),'task','agent','running',1 FROM n",
        [],
    )
    .unwrap();
    let mut stmt = conn.prepare(SCAN).unwrap();
    for (project, expected) in [("target", 8), ("absent", 0)] {
        assert_eq!(
            stmt.query([project])
                .unwrap()
                .mapped(|row| row.get::<_, String>(0))
                .count(),
            expected
        );
        assert_eq!(stmt.reset_status(StatementStatus::Sort), 0);
        assert_eq!(stmt.reset_status(StatementStatus::FullscanStep), 0);
        assert!(stmt.reset_status(StatementStatus::VmStep) < 512);
    }
}
