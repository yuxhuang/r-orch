use super::tests::{conn, damaged, task};
use super::writes::TaskWrite;
use super::*;
use crate::blob::BlobReferences;
use orch_core::store::{Principal, StoreError};
use orch_domain::TaskStatus;

fn owner() -> Principal {
    Principal::Owner {
        identity: "owner".into(),
    }
}
fn sql<'a, 'conn>(
    tx: &'a Transaction<'conn>,
    disk: &'a DiskBlobStore,
    project: &'a str,
) -> TaskSql<'a, 'conn> {
    TaskSql {
        tx,
        disk,
        project,
        state: FailureState::new(),
        source: FailureSource::Writer,
    }
}

// Capture all persisted operation state, including independent columns and
// project rows, without relying on the write implementation's projections.
fn state(tx: &Transaction<'_>) -> Vec<Vec<Vec<Value>>> {
    [
        "tasks",
        "task_details",
        "task_blob_refs",
        "task_dependencies",
        "task_labels",
        "task_scopes",
        "task_attachments",
        "blobs",
        "counters",
    ]
    .iter()
    .map(|table| {
        let mut stmt = tx
            .prepare(&format!("SELECT * FROM {table} ORDER BY 1,2,3"))
            .unwrap();
        let columns = stmt.column_count();
        stmt.query_map([], |row| (0..columns).map(|i| row.get(i)).collect())
            .unwrap()
            .collect::<rusqlite::Result<Vec<_>>>()
            .unwrap()
    })
    .collect()
}

#[test]
fn published_slice_lengths_and_bytes_round_trip_through_real_task_load() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    let mut slot = task("slot");
    // UTF-8 byte count differs from character count; JSON escaping would also
    // differ if registration accidentally measured the serialized string.
    slot.description = "é\"\n".repeat(20000);
    let mut root = task("root");
    root.labels = (0..15000).map(|n| format!("label-\"{n}")).collect();
    let root_bytes = serde_json::to_vec(&root).unwrap();
    for input in [&slot, &root] {
        writer.create(input.clone()).unwrap();
        let loaded = sql(&tx, &disk, "p").get(&input.id).unwrap().unwrap();
        assert_eq!(loaded.entity, Entity::Task(Box::new(input.clone())));
        let mut statement = tx.prepare("SELECT r.locator,r.sha256,r.size,b.size FROM task_blob_refs r JOIN blobs b ON b.project_id=r.project_id AND b.sha256=r.sha256 WHERE r.project_id='p' AND r.task_id=?1 ORDER BY r.locator,r.ordinal").unwrap();
        let rows: Vec<(String, String, i64, i64)> = statement
            .query_map([&input.id], |r| {
                Ok((r.get(0)?, r.get(1)?, r.get(2)?, r.get(3)?))
            })
            .unwrap()
            .collect::<rusqlite::Result<_>>()
            .unwrap();
        assert!(!rows.is_empty());
        let mut returned = Vec::new();
        for (locator, digest, reference_length, registered_length) in rows {
            let hash: BlobHash = digest.parse().unwrap();
            let bytes = disk.get(&hash).unwrap();
            assert_eq!(hash, BlobHash::of(&bytes));
            assert_eq!(reference_length, i64::try_from(bytes.len()).unwrap());
            assert_eq!(registered_length, reference_length);
            assert_eq!(
                locator,
                if input.id == "slot" {
                    "/description"
                } else {
                    ""
                }
            );
            returned.extend(bytes);
        }
        assert_eq!(
            returned,
            if input.id == "slot" {
                slot.description.as_bytes()
            } else {
                &root_bytes
            }
        );
    }
    writer.ensure_committable().unwrap();
    tx.commit().unwrap();
    let tx = conn.transaction().unwrap();
    assert_eq!(
        sql(&tx, &disk, "p").get("slot").unwrap().unwrap().entity,
        Entity::Task(Box::new(slot))
    );
    assert_eq!(
        sql(&tx, &disk, "p").get("root").unwrap().unwrap().entity,
        Entity::Task(Box::new(root))
    );
}

#[test]
fn creator_is_derived_once_and_independent_columns_survive_update_and_move() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let callers = [
        owner(),
        Principal::Worker {
            identity: "worker".into(),
        },
        Principal::Task {
            identity: "identity".into(),
            task: "authenticated-task".into(),
            run: "fenced-run".into(),
            lineage: "lineage".into(),
            epoch: 2,
        },
    ];
    for (i, caller) in callers.iter().enumerate() {
        let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), caller);
        let mut input = task(&format!("t{i}"));
        let first = writer.create(input.clone()).unwrap();
        assert_eq!(first.revision, Revision::ONE);
        let creator: (String, Option<String>) = tx
            .query_row(
                "SELECT created_by_kind,created_by_run_id FROM tasks WHERE id=?1",
                [&input.id],
                |r| Ok((r.get(0)?, r.get(1)?)),
            )
            .unwrap();
        assert_eq!(
            creator,
            match i {
                0 => ("owner".into(), None),
                1 => ("daemon".into(), None),
                _ => ("agent".into(), Some("fenced-run".into())),
            }
        );
        tx.execute("UPDATE tasks SET review='review',legacy_proof='legacy',outputs='outputs',accepted_by='reviewer',accepted_at=7,accepted_run_id='accepted',landing_state='landed',landed_commit='commit',landed_into='branch',landed_at=8,landing_attempts=2,landing_conflict_paths='paths',attention_reason='reason',attention_since=9 WHERE id=?1", [&input.id]).unwrap();
        let independent = |tx: &Transaction<'_>| -> Vec<Value> {
            tx.query_row("SELECT review,legacy_proof,outputs,created_by_kind,created_by_run_id,accepted_by,accepted_at,accepted_run_id,landing_state,landed_commit,landed_into,landed_at,landing_attempts,landing_conflict_paths,attention_reason,attention_since FROM tasks WHERE id=?1", [&input.id], |r| (0..16).map(|i| r.get(i)).collect()).unwrap()
        };
        let before = independent(&tx);
        input.title = "edited".into();
        input.labels.push("awaiting-approval".into());
        input.scope = Some(vec!["x/**".into(), "x/**".into()]);
        let updated = writer.update(input.clone(), first.revision).unwrap();
        assert_eq!(updated.position, first.position);
        assert_eq!(updated.revision.get(), 2);
        let detail_before: String = tx
            .query_row(
                "SELECT detail FROM task_details WHERE task_id=?1",
                [&input.id],
                |r| r.get(0),
            )
            .unwrap();
        let (revision, position) = writer.move_to_end(&input.id, updated.revision).unwrap();
        assert_eq!(revision.get(), 3);
        assert!(position > first.position);
        assert_eq!(independent(&tx), before);
        let detail_after: String = tx
            .query_row(
                "SELECT detail FROM task_details WHERE task_id=?1",
                [&input.id],
                |r| r.get(0),
            )
            .unwrap();
        assert_eq!(detail_before, detail_after);
        assert_eq!(
            sql(&tx, &disk, "p").get(&input.id).unwrap().unwrap().entity,
            Entity::Task(Box::new(input))
        );
    }
}

#[test]
fn landing_state_follows_completion_and_survives_reopening() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    let mut input = task("t");
    input.status = TaskStatus::Done;
    let mut revision = writer.create(input.clone()).unwrap().revision;
    for status in [TaskStatus::Todo, TaskStatus::Done] {
        input.status = status;
        revision = writer.update(input.clone(), revision).unwrap().revision;
        assert_eq!(
            tx.query_row("SELECT landing_state FROM tasks", [], |r| r
                .get::<_, String>(0))
                .unwrap(),
            "skipped"
        );
    }
    tx.execute(
        "UPDATE tasks SET landing_state='landed',accepted_run_id='run',landed_commit='commit'",
        [],
    )
    .unwrap();
    input.status = TaskStatus::Todo;
    revision = writer.update(input.clone(), revision).unwrap().revision;
    input.status = TaskStatus::Done;
    writer.update(input, revision).unwrap();
    assert_eq!(
        tx.query_row(
            "SELECT landing_state,accepted_run_id,landed_commit FROM tasks",
            [],
            |r| Ok((
                r.get::<_, String>(0)?,
                r.get::<_, String>(1)?,
                r.get::<_, String>(2)?
            ))
        )
        .unwrap(),
        ("landed".into(), "run".into(), "commit".into())
    );
    let mut second = task("second");
    let revision = writer.create(second.clone()).unwrap().revision;
    second.status = TaskStatus::Done;
    writer.update(second, revision).unwrap();
    assert_eq!(
        tx.query_row(
            "SELECT landing_state FROM tasks WHERE id='second'",
            [],
            |r| r.get::<_, String>(0)
        )
        .unwrap(),
        "skipped"
    );
}

#[test]
fn alias_stale_unrepresentable_and_exhausted_counters_change_nothing() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    writer.create(task("Case")).unwrap();
    let before = state(&tx);
    assert!(matches!(
        writer.create(task("case")),
        Err(SqliteError::Store(StoreError::IdAlias { .. }))
    ));
    assert!(matches!(
        writer.create(task("Case")),
        Err(SqliteError::Store(StoreError::AlreadyExists { .. }))
    ));
    assert!(matches!(
        writer.update(task("Case"), Revision::ONE.next().unwrap()),
        Err(SqliteError::Store(StoreError::StaleRevision { .. }))
    ));
    assert!(matches!(
        writer.delete("missing", Revision::ONE),
        Err(SqliteError::Store(StoreError::StaleRevision {
            actual: None,
            ..
        }))
    ));
    let mut input = task("bad");
    input.created_at = "not-canonical".into();
    input.description = "x".repeat(70000);
    assert!(matches!(
        writer.create(input),
        Err(SqliteError::Unrepresentable(_))
    ));
    assert_eq!(state(&tx), before);
    tx.execute("UPDATE counters SET value=?1", [i64::MAX])
        .unwrap();
    let before = state(&tx);
    assert!(matches!(
        writer.create(task("overflow")),
        Err(SqliteError::Store(StoreError::CounterExhausted))
    ));
    assert!(matches!(
        writer.move_to_end("Case", Revision::ONE),
        Err(SqliteError::Store(StoreError::CounterExhausted))
    ));
    assert_eq!(state(&tx), before);
    tx.execute("UPDATE tasks SET revision=?1", [i64::MAX])
        .unwrap();
    let max: Revision = serde_json::from_value(i64::MAX.into()).unwrap();
    let before = state(&tx);
    assert!(matches!(
        writer.update(task("Case"), max),
        Err(SqliteError::Store(StoreError::CounterExhausted))
    ));
    assert_eq!(state(&tx), before);
    writer.ensure_committable().unwrap();
}

#[test]
fn caught_sql_failures_restore_create_update_and_position_counter() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    let mut input = task("t");
    input.description = "old".repeat(30000);
    writer.create(input.clone()).unwrap();
    let before = state(&tx);
    tx.execute_batch("CREATE TEMP TRIGGER fail_label BEFORE INSERT ON task_labels WHEN NEW.label='fail' BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
    let mut replacement = input.clone();
    replacement.labels.push("fail".into());
    replacement.description = "new".repeat(30000);
    assert!(matches!(
        writer.update(replacement, Revision::ONE),
        Err(SqliteError::Sql(_))
    ));
    assert_eq!(state(&tx), before);
    assert_eq!(
        sql(&tx, &disk, "p").get("t").unwrap().unwrap().entity,
        Entity::Task(Box::new(input))
    );
    tx.execute_batch("DROP TRIGGER fail_label; CREATE TEMP TRIGGER fail_counter BEFORE UPDATE ON counters BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
    assert!(matches!(
        writer.create(task("new")),
        Err(SqliteError::Sql(_))
    ));
    assert_eq!(state(&tx), before);
    assert!(matches!(
        writer.move_to_end("t", Revision::ONE),
        Err(SqliteError::Sql(_))
    ));
    assert_eq!(state(&tx), before);
    tx.execute_batch("DROP TRIGGER fail_counter").unwrap();
    writer.create(task("unrelated")).unwrap();
    writer.ensure_committable().unwrap();
    tx.commit().unwrap();
    let tx = conn.transaction().unwrap();
    assert!(sql(&tx, &disk, "p").get("new").unwrap().is_none());
    assert!(sql(&tx, &disk, "p").get("unrelated").unwrap().is_some());
}

#[test]
fn delete_is_scoped_keeps_shared_objects_and_restores_every_row_on_caught_failure() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let mut tx = conn.transaction().unwrap();
    let caller = owner();
    let mut input = task("same");
    input.description = "shared".repeat(12000);
    for project in ["p", "q"] {
        let mut writer = TaskWrite::new(sql(&tx, &disk, project), &caller);
        writer.create(input.clone()).unwrap();
        writer.create(task("other")).unwrap();
    }
    let hash = BlobHash::of(input.description.as_bytes());
    for (project, id) in [("p", "same"), ("p", "other"), ("q", "same")] {
        crate::blob::BlobReferences::new(&disk, project)
            .store_attachment(&mut tx, id, "name", input.description.as_bytes(), 7)
            .unwrap();
    }
    // Another naming kind also shares the object; Task deletion cannot reclaim it.
    tx.execute("INSERT INTO runs(project_id,id,task_id,agent_id,run_no,counted,epoch,status,started_at,prompt_sha256,revision) VALUES('p','run','same','a',1,0,1,'done',0,?1,1)", [hash.to_string()]).unwrap();
    let before = state(&tx);
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    assert!(matches!(
        writer.delete("same", Revision::ONE.next().unwrap()),
        Err(SqliteError::Store(StoreError::StaleRevision { .. }))
    ));
    assert_eq!(state(&tx), before);
    tx.execute_batch("CREATE TEMP TRIGGER fail_delete BEFORE DELETE ON task_details BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
    assert!(matches!(
        writer.delete("same", Revision::ONE),
        Err(SqliteError::Sql(_))
    ));
    assert_eq!(state(&tx), before);
    writer.ensure_committable().unwrap();
    tx.execute_batch("DROP TRIGGER fail_delete").unwrap();
    writer.create(task("caught-delete-unrelated")).unwrap();
    writer.ensure_committable().unwrap();
    let restored = state(&tx);
    tx.commit().unwrap();
    let tx = conn.transaction().unwrap();
    assert_eq!(state(&tx), restored);
    assert!(sql(&tx, &disk, "p").get("same").unwrap().is_some());
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    writer.update(input.clone(), Revision::ONE).unwrap();
    assert_eq!(
        tx.query_row("SELECT count(*) FROM task_attachments", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        3
    );
    writer
        .move_to_end("same", Revision::ONE.next().unwrap())
        .unwrap();
    assert_eq!(
        tx.query_row("SELECT count(*) FROM task_attachments", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        3
    );
    writer
        .delete("same", Revision::ONE.next().unwrap().next().unwrap())
        .unwrap();
    for table in [
        "tasks",
        "task_details",
        "task_blob_refs",
        "task_dependencies",
        "task_labels",
        "task_scopes",
        "task_attachments",
    ] {
        let id = if table == "tasks" { "id" } else { "task_id" };
        assert_eq!(
            tx.query_row(
                &format!("SELECT count(*) FROM {table} WHERE project_id='p' AND {id}='same'"),
                [],
                |r| r.get::<_, i64>(0)
            )
            .unwrap(),
            0
        );
    }
    assert!(sql(&tx, &disk, "q").get("same").unwrap().is_some());
    assert_eq!(
        tx.query_row("SELECT count(*) FROM task_attachments", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        tx.query_row(
            "SELECT count(*) FROM blobs WHERE sha256=?1",
            [hash.to_string()],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        2
    );
    assert_eq!(disk.get(&hash).unwrap(), input.description.as_bytes());
    writer.create(task("unrelated")).unwrap();
    writer.ensure_committable().unwrap();
    tx.commit().unwrap();
}

#[test]
fn failed_rollback_preserves_both_causes_and_forbids_commit_after_catch() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    writer.create(task("t")).unwrap();
    tx.execute_batch("CREATE TEMP TRIGGER fail_rollback BEFORE DELETE ON task_details BEGIN SELECT RAISE(ROLLBACK,'injected'); END;").unwrap();
    let unwind = cleanup_unwind(|| writer.delete("t", Revision::ONE));
    match unwind.error() {
        SqliteError::OperationRollback {
            operation,
            rollback,
        } => {
            assert!(matches!(**operation, SqliteError::Sql(_)));
            assert!(matches!(rollback, rusqlite::Error::SqliteFailure(..)));
        }
        other => panic!("both causes required: {other:?}"),
    }
    assert!(matches!(
        writer.ensure_committable(),
        Err(SqliteError::TransactionAborted)
    ));
    assert!(matches!(
        writer.create(task("later")),
        Err(SqliteError::TransactionAborted)
    ));
    // The shared writer must enforce this result; this private leaf never commits.
    assert!(tx.is_autocommit());
}

#[test]
fn malformed_utf8_is_structured_on_every_stored_text_surface_but_sql_errors_stay_sql() {
    for mutation in [
        "UPDATE tasks SET title=CAST(x'80' AS TEXT)",
        "UPDATE task_details SET detail=CAST(x'80' AS TEXT),detail_bytes=1",
        "UPDATE task_details SET detail_sha256=CAST(x'80' AS TEXT)",
        "UPDATE task_blob_refs SET locator=CAST(x'80' AS TEXT)",
        "UPDATE task_blob_refs SET sha256=CAST(x'80' AS TEXT)",
        "UPDATE task_labels SET label=CAST(x'80' AS TEXT) WHERE label='a'",
        "UPDATE blobs SET storage_location=CAST(x'80' AS TEXT)",
    ] {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = conn();
        let tx = conn.transaction().unwrap();
        let caller = owner();
        let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
        let mut input = task("t");
        input.description = "x".repeat(70000);
        writer.create(input).unwrap();
        tx.execute_batch(mutation).unwrap();
        damaged(sql(&tx, &disk, "p").get("t").unwrap_err(), "t");
    }
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    tx.execute_batch("DROP TABLE tasks").unwrap();
    assert!(matches!(
        sql(&tx, &disk, "p").get("missing"),
        Err(SqliteError::Sql(_))
    ));
}

#[test]
fn sql_projection_membership_and_counter_damage_precede_transient_slot_access() {
    use std::os::unix::fs::PermissionsExt;
    for mutation in [
        "UPDATE tasks SET priority=99",
        "DELETE FROM task_labels WHERE label='a'",
        "UPDATE tasks SET revision=0",
        "UPDATE tasks SET position=0",
    ] {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = conn();
        let tx = conn.transaction().unwrap();
        let caller = owner();
        let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
        let mut input = task("t");
        input.description = "x".repeat(70000);
        let hash = BlobHash::of(input.description.as_bytes()).to_string();
        writer.create(input).unwrap();
        let path = _temp
            .path()
            .join("data/blobs/sha256")
            .join(&hash[..2])
            .join(&hash[2..4])
            .join(&hash);
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        let access = sql(&tx, &disk, "p").get("t").unwrap_err();
        assert!(matches!(
            access,
            SqliteError::TaskAccess(std::io::ErrorKind::PermissionDenied)
        ));
        tx.execute_batch(mutation).unwrap();
        let result = sql(&tx, &disk, "p").get("t");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        damaged(result.unwrap_err(), "t");
    }
}

#[test]
fn same_id_in_two_projects_with_distinct_memberships_and_references_loads_its_own_state() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    for project in ["p", "q"] {
        let mut input = task("same");
        input.description = project.repeat(70000);
        input.labels = vec![
            project.into(),
            "awaiting-approval".into(),
            "x".repeat(70000),
        ];
        input.scope = Some(vec![format!("{project}/**"), "x".repeat(70000)]);
        input.depends_on = vec![project.into(), "x".repeat(70000)];
        let mut writer = TaskWrite::new(sql(&tx, &disk, project), &caller);
        writer.create(input.clone()).unwrap();
        assert_eq!(
            sql(&tx, &disk, project)
                .get("same")
                .unwrap()
                .unwrap()
                .entity,
            Entity::Task(Box::new(input))
        );
    }
    tx.execute("DELETE FROM task_labels WHERE project_id='q'", [])
        .unwrap();
    damaged(sql(&tx, &disk, "q").get("same").unwrap_err(), "same");
    assert!(sql(&tx, &disk, "p").get("same").unwrap().is_some());
}

#[test]
fn move_changes_only_revision_position_without_reading_detail_or_objects() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization};
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let deny = std::sync::Arc::new(std::sync::atomic::AtomicBool::new(false));
    let active = deny.clone();
    conn.authorizer(Some(move |context: AuthContext<'_>| match context.action {
        AuthAction::Read { table_name, .. }
            if active.load(std::sync::atomic::Ordering::Relaxed)
                && matches!(
                    table_name,
                    "task_details"
                        | "task_blob_refs"
                        | "blobs"
                        | "task_labels"
                        | "task_dependencies"
                        | "task_scopes"
                ) =>
        {
            Authorization::Deny
        }
        _ => Authorization::Allow,
    }))
    .unwrap();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    let mut input = task("t");
    input.description = "x".repeat(70000);
    writer.create(input.clone()).unwrap();
    let before = state(&tx);
    deny.store(true, std::sync::atomic::Ordering::Relaxed);
    assert_eq!(
        writer.move_to_end("t", Revision::ONE).unwrap(),
        (Revision::ONE.next().unwrap(), 2)
    );
    deny.store(false, std::sync::atomic::Ordering::Relaxed);
    let mut after = state(&tx);
    // The independently captured tasks row has position at column 16 and
    // revision last; all other bytes/tables are identical.
    after[0][0][16] = before[0][0][16].clone();
    let last = after[0][0].len() - 1;
    after[0][0][last] = before[0][0][last].clone();
    after[8] = before[8].clone(); // the durable position high-water mark
    assert_eq!(after, before);
    assert_eq!(
        sql(&tx, &disk, "p").get("t").unwrap().unwrap().entity,
        Entity::Task(Box::new(input))
    );
}

#[test]
fn a_late_publication_failure_keeps_old_rows_and_leaves_only_unreferenced_bytes() {
    let (temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    let input = task("t");
    writer.create(input.clone()).unwrap();
    let before = state(&tx);
    let mut replacement = input.clone();
    replacement.title = "title".repeat(15000);
    replacement.description = "description".repeat(7000);
    let title_hash = BlobHash::of(replacement.title.as_bytes());
    let description_hash = BlobHash::of(replacement.description.as_bytes()).to_string();
    assert_ne!(&title_hash.to_string()[..2], &description_hash[..2]);
    // A non-directory in the second object's shard fails publication after the
    // first object is durable. All paths are below synthetic test data.
    let obstruction = temp
        .path()
        .join("data/blobs/sha256")
        .join(&description_hash[..2]);
    std::fs::write(&obstruction, b"obstruction").unwrap();
    assert!(matches!(
        writer.update(replacement.clone(), Revision::ONE),
        Err(SqliteError::TaskPublication(_))
    ));
    assert_eq!(state(&tx), before);
    assert_eq!(disk.get(&title_hash).unwrap(), replacement.title.as_bytes());
    assert_eq!(
        sql(&tx, &disk, "p").get("t").unwrap().unwrap().entity,
        Entity::Task(Box::new(input))
    );
    writer.create(task("unrelated")).unwrap();
    writer.ensure_committable().unwrap();
    tx.commit().unwrap();
}

#[test]
fn missing_behind_and_negative_position_high_water_marks_are_refused_without_mutation() {
    for mutation in [
        "DELETE FROM counters",
        "UPDATE counters SET value=0",
        "UPDATE counters SET value=-1",
    ] {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = conn();
        let tx = conn.transaction().unwrap();
        let caller = owner();
        let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
        writer.create(task("t")).unwrap();
        tx.execute_batch(mutation).unwrap();
        let before = state(&tx);
        let error = writer.create(task("next")).unwrap_err();
        assert!(matches!(
            error,
            SqliteError::CounterMissing { .. }
                | SqliteError::CounterBehind { .. }
                | SqliteError::CounterNegative { .. }
        ));
        assert_eq!(state(&tx), before);
    }
}

#[test]
fn outer_rollback_alone_refuses_next_task_write() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    writer.create(task("before")).unwrap();
    tx.execute_batch("ROLLBACK").unwrap();
    assert!(tx.is_autocommit());
    assert!(matches!(
        writer.create(task("after")),
        Err(SqliteError::TransactionAborted)
    ));
    assert_eq!(
        tx.query_row("SELECT count(*) FROM tasks", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn failed_savepoint_rollback_poison_refuses_with_outer_transaction_still_active() {
    use rusqlite::hooks::{AuthAction, AuthContext, Authorization, TransactionOperation};
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    conn.authorizer(Some(|ctx: AuthContext<'_>| match ctx.action {
        AuthAction::Savepoint {
            operation: TransactionOperation::Rollback,
            ..
        } => Authorization::Deny,
        _ => Authorization::Allow,
    }))
    .unwrap();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    writer.create(task("t")).unwrap();
    tx.execute_batch("CREATE TEMP TRIGGER fail_delete BEFORE DELETE ON task_details BEGIN SELECT RAISE(ABORT,'injected'); END;").unwrap();
    let unwind = cleanup_unwind(|| writer.delete("t", Revision::ONE));
    assert!(matches!(
        unwind.error(),
        SqliteError::OperationRollback { .. }
    ));
    assert!(!tx.is_autocommit());
    assert!(matches!(
        writer.ensure_committable(),
        Err(SqliteError::TransactionAborted)
    ));
    assert!(matches!(
        writer.create(task("later")),
        Err(SqliteError::TransactionAborted)
    ));
    tx.rollback().unwrap();
    assert_eq!(
        conn.query_row("SELECT count(*) FROM tasks", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        0
    );
}

#[test]
fn native_approval_column_is_independent_of_shared_projection_calculation() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    let mut input = task("t");
    input.labels = vec!["first".into(), "awaiting-approval".into()];
    writer.create(input.clone()).unwrap();
    assert_eq!(
        tx.query_row(
            "SELECT awaiting_approval FROM tasks WHERE project_id='p' AND id='t'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
    // Damage only the native column: do not reuse the write/read projection helper.
    tx.execute(
        "UPDATE tasks SET awaiting_approval=0 WHERE project_id='p' AND id='t'",
        [],
    )
    .unwrap();
    assert!(matches!(
        sql(&tx, &disk, "p").get("t"),
        Err(SqliteError::TaskCorrupt {
            locator: "awaiting_approval",
            ..
        })
    ));
}

#[test]
fn damaged_position_names_requested_task_and_preserves_bounded_codec_check() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    writer.create(task("t")).unwrap();
    tx.execute("UPDATE tasks SET position=0", []).unwrap();
    assert!(
        matches!(writer.create(task("requested")), Err(SqliteError::TaskCorrupt { task, check: "counter", locator: "position" }) if task == "requested")
    );
    tx.execute("UPDATE tasks SET position=1", []).unwrap();
    tx.execute("UPDATE task_details SET detail_sha256=?1", ["0".repeat(64)])
        .unwrap();
    assert!(
        matches!(sql(&tx, &disk, "p").get("t"), Err(SqliteError::TaskCorrupt { task, check: "detail length or hash", locator: "detail" }) if task == "t")
    );
}

// Only direct guard tests swallow the adapter unwind. Production containment re-raises it.
pub(super) fn cleanup_unwind<T>(
    work: impl FnOnce() -> Result<T>,
) -> Box<crate::sqlite::writer::contain::CleanupUnwind> {
    match std::panic::catch_unwind(std::panic::AssertUnwindSafe(work)) {
        Err(payload) => payload
            .downcast::<crate::sqlite::writer::contain::CleanupUnwind>()
            .expect("typed cleanup unwind"),
        Ok(_) => panic!("cleanup returned to the callback"),
    }
}

#[test]
fn import_recovery_retains_thousand_label_projection_rows() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    let mut original = task("bounded-recovery");
    original.status = TaskStatus::InProgress;
    original.labels = (0..1001).map(|n| format!("label-{n:04}")).collect();
    writer.create(original.clone()).unwrap();
    let mut recovered = original.clone();
    recovered.status = TaskStatus::Cancelled;
    let before = tx.total_changes();
    writer
        .recover_import(&original, &recovered, Revision::ONE, 1)
        .unwrap();
    let changed = tx.total_changes() - before;
    assert_eq!(
        changed, 2,
        "only parent and detail may change; observed {changed}"
    );
    assert_eq!(
        sql(&tx, &disk, "p")
            .get(&original.id)
            .unwrap()
            .unwrap()
            .entity,
        Entity::Task(Box::new(recovered))
    );
}

#[test]
fn import_recovery_reserves_checkpoint_at_exact_physical_boundary() {
    for (reserved, succeeds) in [(998, true), (999, false), (u64::MAX, false), (0, false)] {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = conn();
        let tx = conn.transaction().unwrap();
        let caller = owner();
        let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
        let original = task("boundary");
        writer.create(original.clone()).unwrap();
        let mut target = original.clone();
        target.status = TaskStatus::Cancelled;
        let before = state(&tx);
        let changes = tx.total_changes();
        let result = writer.recover_import(&original, &target, Revision::ONE, reserved);
        assert_eq!(result.is_ok(), succeeds, "reserved={reserved}: {result:?}");
        if succeeds {
            assert_eq!(tx.total_changes() - changes + reserved, 1000);
        } else {
            assert_eq!(tx.total_changes(), changes);
            assert_eq!(state(&tx), before);
        }
    }
}

#[test]
fn import_recovery_preserves_external_slots_attachments_and_bootstrap_after_reopen() {
    let (temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let path = temp.path().join("recovery.sqlite");
    let mut conn = rusqlite::Connection::open(&path).unwrap();
    for migration in [
        super::super::migrations::INITIAL_SCHEMA,
        super::super::migrations::ATTENTION_FACTS,
        super::super::migrations::TASK_FORMAT,
    ] {
        conn.execute_batch(migration).unwrap();
    }
    let mut original = task("external-recovery");
    original.status = TaskStatus::InProgress;
    original.description = "external description".repeat(5000);
    original.labels = (0..15000).map(|n| format!("label-{n:05}")).collect();
    let mut target = original.clone();
    target.status = TaskStatus::Cancelled;
    {
        let tx = conn.transaction().unwrap();
        let caller = Principal::Task {
            identity: "agent".into(),
            run: "creator-run".into(),
            task: "creator-task".into(),
            lineage: "lineage".into(),
            epoch: 1,
        };
        let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
        writer.create(original.clone()).unwrap();
        let hash = BlobHash::of(original.description.as_bytes());
        tx.execute(
            "INSERT INTO task_attachments VALUES('p',?1,'attachment',?2)",
            params![original.id, hash.to_string()],
        )
        .unwrap();
        let before = state(&tx);
        // Any re-registration of the unchanged description would fire this.
        tx.execute_batch("CREATE TEMP TRIGGER no_registration_update BEFORE UPDATE ON blobs BEGIN SELECT RAISE(ABORT,'unchanged registration rewritten'); END;").unwrap();
        let changes = tx.total_changes();
        let record = writer
            .recover_import(&original, &target, Revision::ONE, 10)
            .unwrap();
        assert_eq!(tx.total_changes() - changes, 5); // parent, detail, old/new root ref, new root registration
        assert_eq!(record.revision, Revision::ONE.next().unwrap());
        assert_eq!(record.position, 1);
        let after = state(&tx);
        for index in [3, 4, 5, 6, 8] {
            // relations, attachment and position watermark
            assert_eq!(after[index], before[index]);
        }
        assert_eq!(
            tx.query_row(
                "SELECT created_by_kind,created_by_run_id,landing_state FROM tasks",
                [],
                |r| Ok((
                    r.get::<_, String>(0)?,
                    r.get::<_, Option<String>>(1)?,
                    r.get::<_, Option<String>>(2)?
                ))
            )
            .unwrap(),
            ("agent".into(), Some("creator-run".into()), None)
        );
        tx.commit().unwrap();
    }
    drop(conn);
    // A fresh read-only connection and the ordinary typed reader both see the
    // sealed target; the independent SQL observes unchanged membership counts.
    let mut conn =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let tx = conn.transaction().unwrap();
    assert_eq!(
        sql(&tx, &disk, "p")
            .get(&target.id)
            .unwrap()
            .unwrap()
            .entity,
        Entity::Task(Box::new(target))
    );
    assert_eq!(
        tx.query_row("SELECT count(*) FROM task_labels", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        15000
    );
    assert_eq!(
        tx.query_row(
            "SELECT count(*) FROM task_blob_refs WHERE locator='/description'",
            [],
            |r| r.get::<_, i64>(0)
        )
        .unwrap(),
        1
    );
    assert_eq!(
        tx.query_row("SELECT status,revision,position FROM tasks", [], |r| Ok((
            r.get::<_, String>(0)?,
            r.get::<_, i64>(1)?,
            r.get::<_, i64>(2)?
        )))
        .unwrap(),
        ("cancelled".into(), 2, 1)
    );
}

#[test]
fn import_recovery_refuses_stale_original_identity_and_projection_drift_before_writes() {
    for case in ["stale", "original", "identity", "projection"] {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = conn();
        let tx = conn.transaction().unwrap();
        let caller = owner();
        let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
        let mut original = task("drift");
        writer.create(original.clone()).unwrap();
        let mut target = original.clone();
        target.status = TaskStatus::Cancelled;
        let mut revision = Revision::ONE;
        match case {
            "stale" => revision = Revision::ONE.next().unwrap(),
            "original" => original.title = "wrong source".into(),
            "identity" => target.id = "foreign".into(),
            "projection" => {
                tx.execute("DELETE FROM task_labels WHERE label='a'", [])
                    .unwrap();
            }
            _ => unreachable!(),
        }
        let before = state(&tx);
        let changes = tx.total_changes();
        assert!(
            writer
                .recover_import(&original, &target, revision, 1)
                .is_err(),
            "{case}"
        );
        assert_eq!(tx.total_changes(), changes, "{case}");
        assert_eq!(state(&tx), before, "{case}");
    }
}

#[test]
fn import_recovery_rolls_back_sql_failure_and_unexpected_trigger_mutations() {
    for trigger in [
        "CREATE TEMP TRIGGER fault BEFORE UPDATE ON task_details BEGIN SELECT RAISE(ABORT,'injected'); END;",
        "CREATE TEMP TRIGGER fault AFTER UPDATE ON tasks BEGIN UPDATE counters SET value=value+1 WHERE name='position:task'; END;",
    ] {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = conn();
        let tx = conn.transaction().unwrap();
        let caller = owner();
        let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
        let original = task("rollback");
        writer.create(original.clone()).unwrap();
        let mut target = original.clone();
        target.status = TaskStatus::Cancelled;
        let before = state(&tx);
        tx.execute_batch(trigger).unwrap();
        assert!(
            writer
                .recover_import(&original, &target, Revision::ONE, 1)
                .is_err()
        );
        assert_eq!(state(&tx), before);
        writer.ensure_committable().unwrap();
        tx.execute_batch("DROP TRIGGER fault").unwrap();
        writer
            .recover_import(&original, &target, Revision::ONE, 1)
            .unwrap();
        tx.commit().unwrap();
    }
}

#[test]
fn import_recovery_applies_only_changed_memberships_and_shared_new_registrations() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    let original = task("differences");
    writer.create(original.clone()).unwrap();
    let mut target = original.clone();
    target.labels = vec!["b".into(), "new".into(), "new".into()];
    target.description = "shared object".repeat(6000);
    target.feedback = Some(target.description.clone());
    let changes = tx.total_changes();
    writer
        .recover_import(&original, &target, Revision::ONE, 1)
        .unwrap();
    // Parent/detail, one removed and added label, two locator occurrences,
    // and exactly one shared hash registration.
    assert_eq!(tx.total_changes() - changes, 7);
    assert_eq!(
        tx.query_row("SELECT count(*) FROM blobs", [], |r| r.get::<_, i64>(0))
            .unwrap(),
        1
    );
    assert_eq!(
        tx.query_row("SELECT count(*) FROM task_blob_refs", [], |r| r
            .get::<_, i64>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        sql(&tx, &disk, "p")
            .get(&original.id)
            .unwrap()
            .unwrap()
            .entity,
        Entity::Task(Box::new(target))
    );
}

#[test]
fn import_recovery_identical_target_preserves_revision_and_writes_nothing() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    let original = task("unchanged");
    let record = writer.create(original.clone()).unwrap();
    let before = tx.total_changes();
    assert_eq!(
        writer
            .recover_import(&original, &original, Revision::ONE, 1)
            .unwrap(),
        record
    );
    assert_eq!(tx.total_changes(), before);
}

#[test]
fn import_recovery_refuses_semantically_equal_noncanonical_source_detail() {
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
    let original = task("raw-drift");
    writer.create(original.clone()).unwrap();
    let detail: String = tx
        .query_row("SELECT detail FROM task_details", [], |r| r.get(0))
        .unwrap();
    let different = format!("{detail} ");
    tx.execute(
        "UPDATE task_details SET detail=?1,detail_bytes=?2,detail_sha256=?3",
        params![
            different,
            different.len() as i64,
            BlobHash::of(different.as_bytes()).to_string()
        ],
    )
    .unwrap();
    // The general native reader admits valid JSON whitespace. Import recovery
    // additionally pins the source's deterministic physical codec encoding.
    assert_eq!(
        sql(&tx, &disk, "p")
            .get(&original.id)
            .unwrap()
            .unwrap()
            .entity,
        Entity::Task(Box::new(original.clone()))
    );
    let mut target = original.clone();
    target.status = TaskStatus::Cancelled;
    let before = state(&tx);
    let changes = tx.total_changes();
    assert!(
        writer
            .recover_import(&original, &target, Revision::ONE, 1)
            .is_err()
    );
    assert_eq!(tx.total_changes(), changes);
    assert_eq!(state(&tx), before);
}

#[test]
fn import_recovery_reuses_or_revives_shared_registrations_and_rolls_back_reference_faults() {
    for case in ["live", "unreferenced", "corrupt", "fault"] {
        let (_temp, data) = crate::sqlite::test_data();
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = conn();
        let tx = conn.transaction().unwrap();
        let caller = owner();
        let mut writer = TaskWrite::new(sql(&tx, &disk, "p"), &caller);
        let original = task("registered");
        writer.create(original.clone()).unwrap();
        let mut target = original.clone();
        target.description = "existing object".repeat(6000);
        let hash = disk.put(target.description.as_bytes()).unwrap();
        BlobReferences::register_published(&tx, "p", &hash, target.description.len() as i64, 1)
            .unwrap();
        match case {
            "unreferenced" => {
                tx.execute("UPDATE blobs SET unreferenced_since=1", [])
                    .unwrap();
            }
            "corrupt" => {
                tx.execute("UPDATE blobs SET size=size+1", []).unwrap();
            }
            "fault" => {
                tx.execute_batch("CREATE TEMP TRIGGER fault BEFORE INSERT ON task_blob_refs BEGIN SELECT RAISE(ABORT,'injected reference fault'); END;").unwrap();
            }
            _ => (),
        }
        let before = state(&tx);
        let changes = tx.total_changes();
        let result = writer.recover_import(&original, &target, Revision::ONE, 1);
        if matches!(case, "live" | "unreferenced") {
            result.unwrap();
            assert_eq!(
                tx.total_changes() - changes,
                if case == "live" { 3 } else { 4 }
            );
            assert_eq!(
                tx.query_row("SELECT unreferenced_since FROM blobs", [], |r| r
                    .get::<_, Option<i64>>(0))
                    .unwrap(),
                None
            );
            assert_eq!(
                sql(&tx, &disk, "p")
                    .get(&original.id)
                    .unwrap()
                    .unwrap()
                    .entity,
                Entity::Task(Box::new(target))
            );
        } else {
            assert!(result.is_err());
            assert_eq!(state(&tx), before);
            if case == "corrupt" {
                assert_eq!(tx.total_changes(), changes);
            }
        }
    }
}

#[test]
fn unfinished_import_refuses_task_get_and_every_page_in_its_snapshot() {
    use orch_core::store::{Filter, PageRequest, Sort};
    let (_temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let mut conn = conn();
    let tx = conn.transaction().unwrap();
    let caller = owner();
    TaskWrite::new(sql(&tx, &disk, "p"), &caller)
        .create(task("one"))
        .unwrap();
    let cursors = crate::sqlite::task_adapter::TaskCursors::new("generation");
    let filter = Filter::Tasks {
        status: None,
        goal: None,
    };
    let request = PageRequest {
        limit: 1,
        cursor: None,
        sort: Sort::Default,
        with_count: true,
    };
    for marker in [
        r#"{"source":"/source","status":"unfinished"}"#,
        r#"{"status":"complete"}"#,
    ] {
        tx.execute(
            "INSERT OR REPLACE INTO daemon_config VALUES('import:p',?1,1)",
            [marker],
        )
        .unwrap();
        // Unrecognized markers fail closed too. Completion removes the marker.
        assert!(sql(&tx, &disk, "p").get("one").is_err());
        assert!(sql(&tx, &disk, "p").get("absent").is_err());
        for filter in [
            filter.clone(),
            Filter::Tasks {
                status: Some(TaskStatus::Failed),
                goal: None,
            },
        ] {
            assert!(
                crate::sqlite::task_adapter::page(
                    &sql(&tx, &disk, "p"),
                    &cursors,
                    1,
                    &filter,
                    &request
                )
                .is_err()
            );
        }
        assert!(sql(&tx, &disk, "other").get("one").unwrap().is_none());
    }
    tx.execute("DELETE FROM daemon_config WHERE key='import:p'", [])
        .unwrap();
    assert!(sql(&tx, &disk, "p").get("one").unwrap().is_some());
}

#[test]
fn import_barrier_reopens_and_shares_the_task_selection_snapshot() {
    use orch_core::store::{Filter, PageRequest, Sort};
    let (temp, data) = crate::sqlite::test_data();
    let disk = DiskBlobStore::open(data.root()).unwrap();
    let path = temp.path().join("visibility.db");
    let mut writer = rusqlite::Connection::open(&path).unwrap();
    writer.pragma_update(None, "journal_mode", "WAL").unwrap();
    for schema in [
        crate::sqlite::migrations::INITIAL_SCHEMA,
        crate::sqlite::migrations::ATTENTION_FACTS,
        crate::sqlite::migrations::TASK_FORMAT,
    ] {
        writer.execute_batch(schema).unwrap();
    }
    let tx = writer.transaction().unwrap();
    let caller = owner();
    for id in ["one", "two"] {
        TaskWrite::new(sql(&tx, &disk, "p"), &caller)
            .create(task(id))
            .unwrap();
    }
    let cursors = crate::sqlite::task_adapter::TaskCursors::new("generation");
    let filter = Filter::Tasks {
        status: None,
        goal: None,
    };
    let mut request = PageRequest {
        limit: 1,
        cursor: None,
        sort: Sort::Default,
        with_count: true,
    };
    let first =
        crate::sqlite::task_adapter::page(&sql(&tx, &disk, "p"), &cursors, 1, &filter, &request)
            .unwrap();
    request.cursor = first.next_cursor;
    assert!(request.cursor.is_some());
    tx.commit().unwrap();
    let mut reader =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let snapshot = reader.transaction().unwrap();
    sql(&snapshot, &disk, "p").ensure_visible().unwrap();
    writer.execute("INSERT INTO daemon_config VALUES('import:p','{\"source\":\"/source\",\"status\":\"unfinished\"}',1)", []).unwrap();
    // A marker committed later cannot split the established selecting snapshot.
    assert!(sql(&snapshot, &disk, "p").get("one").unwrap().is_some());
    assert_eq!(
        crate::sqlite::task_adapter::page(
            &sql(&snapshot, &disk, "p"),
            &cursors,
            2,
            &filter,
            &request
        )
        .unwrap()
        .items
        .len(),
        1
    );
    snapshot.commit().unwrap();
    drop(reader);
    let mut reader =
        rusqlite::Connection::open_with_flags(&path, rusqlite::OpenFlags::SQLITE_OPEN_READ_ONLY)
            .unwrap();
    let snapshot = reader.transaction().unwrap();
    assert!(sql(&snapshot, &disk, "p").get("one").is_err());
    assert!(
        crate::sqlite::task_adapter::page(
            &sql(&snapshot, &disk, "p"),
            &cursors,
            2,
            &filter,
            &request
        )
        .is_err()
    );
    // Request validation remains prior to the project barrier.
    request.limit = 0;
    assert!(matches!(
        crate::sqlite::task_adapter::page(
            &sql(&snapshot, &disk, "p"),
            &cursors,
            2,
            &filter,
            &request
        ),
        Err(SqliteError::Store(StoreError::InvalidPage(_)))
    ));
    assert!(
        sql(&snapshot, &disk, "p")
            .import_strict("one")
            .unwrap()
            .is_some()
    );
    snapshot.commit().unwrap();
    writer
        .execute("DELETE FROM daemon_config WHERE key='import:p'", [])
        .unwrap();
    let snapshot = reader.transaction().unwrap();
    assert!(sql(&snapshot, &disk, "p").get("one").unwrap().is_some());
    snapshot.commit().unwrap();
    writer
        .execute("DELETE FROM task_details WHERE task_id='one'", [])
        .unwrap();
    let snapshot = reader.transaction().unwrap();
    assert!(matches!(
        sql(&snapshot, &disk, "p").import_strict("one"),
        Err(SqliteError::TaskCorrupt { .. })
    ));
    assert!(matches!(
        sql(&snapshot, &disk, "p").get("one"),
        Err(SqliteError::TaskCorrupt { .. })
    ));
}

/// A database made by the production migration path, so the indexes measured
/// here are the ones the importer finds. The v3 helper in `tests.rs` stops at
/// the Task format and is not the schema a resume runs on.
struct Current {
    _root: tempfile::TempDir,
    data: crate::data_dir::DataDir,
    conn: rusqlite::Connection,
}
impl std::ops::Deref for Current {
    type Target = rusqlite::Connection;
    fn deref(&self) -> &Self::Target {
        &self.conn
    }
}
impl Current {
    fn new() -> Self {
        let (root, data) = crate::sqlite::test_data();
        {
            let mut conn = crate::sqlite::open_connection(
                &data,
                crate::sqlite::ConnectionRole::Writer,
                crate::sqlite::Synchronous::Normal,
            )
            .unwrap();
            crate::sqlite::migrations::migrate(&data, &mut conn).unwrap();
        }
        let conn = rusqlite::Connection::open(data.database_path()).unwrap();
        Self {
            _root: root,
            data,
            conn,
        }
    }
    /// A new connection to the same file, as a restarted process would open it.
    fn reopen(&mut self) {
        self.conn = rusqlite::Connection::open(self.data.database_path()).unwrap();
    }
    fn add_tasks(&self, range: std::ops::RangeInclusive<i64>) {
        for n in range {
            self.execute(
                "INSERT INTO tasks(project_id,id,title,description,status,priority,attempts,max_attempts,position,created_by_kind,created_at,updated_at,revision) VALUES ('p',?1,'','','todo',2,0,3,?2,'owner',0,0,1)",
                params![format!("t{n}"), n],
            )
            .unwrap();
        }
    }
    /// The answer and the VM steps one execution of `sql` takes.
    fn measure(&self, sql: &str) -> (Vec<Option<i64>>, i32) {
        let mut statement = self.prepare(sql).unwrap();
        let columns = statement.column_count();
        let values = statement
            .query_row(["p"], |row| {
                (0..columns)
                    .map(|i| row.get(i))
                    .collect::<std::result::Result<_, rusqlite::Error>>()
            })
            .unwrap();
        (
            values,
            statement.get_status(rusqlite::StatementStatus::VmStep),
        )
    }
    fn plan(&self, sql: &str) -> Vec<String> {
        self.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
            .unwrap()
            .query_map(["p"], |row| row.get::<_, String>(3))
            .unwrap()
            .map(|row| row.unwrap())
            .collect()
    }
}

/// `EXPLAIN QUERY PLAN` detail lines of `sql` bound to one project parameter.
fn plan_of(conn: &rusqlite::Connection, sql: &str) -> Vec<String> {
    conn.prepare(&format!("EXPLAIN QUERY PLAN {sql}"))
        .unwrap()
        .query_map(["p"], |row| row.get::<_, String>(3))
        .unwrap()
        .map(|row| row.unwrap())
        .collect()
}

/// Rows of an entity table for projects `p` (`n` rows, positions 1..=n) and `q`
/// (positions far above `p`'s), so a plan that ignores `project_id` is visible.
fn synthetic_positions(conn: &rusqlite::Connection, table: &str, n: i64) {
    for (project, offset) in [("p", 0), ("q", 1_000_000)] {
        for position in (1..=n).map(|i| i + offset) {
            let id = format!("{project}{position}");
            match table {
                "tasks" => conn.execute(
                    "INSERT INTO tasks(project_id,id,title,description,status,priority,attempts,max_attempts,position,created_by_kind,created_at,updated_at,revision) VALUES (?1,?2,'','','todo',2,0,3,?3,'owner',0,0,1)",
                    rusqlite::params![project, id, position],
                ),
                _ => conn.execute(
                    "INSERT INTO runs(project_id,id,task_id,agent_id,status,revision,position,run_no,attempt_no,counted,epoch) VALUES (?1,?2,'t','a','failed',1,?3,?3,?3,1,?3)",
                    rusqlite::params![project, id, position],
                ),
            }
            .unwrap();
        }
    }
}

/// The result and the SQLite virtual-machine step count of one execution.
fn measure(conn: &rusqlite::Connection, sql: &str) -> (Vec<Option<i64>>, i32) {
    let mut statement = conn.prepare(sql).unwrap();
    let values = statement
        .query_row(["p"], |row| {
            (0..row.as_ref().column_count())
                .map(|i| row.get::<_, Option<i64>>(i))
                .collect::<rusqlite::Result<Vec<_>>>()
        })
        .unwrap();
    (
        values,
        statement.get_status(rusqlite::StatementStatus::VmStep),
    )
}

/// Both import position maxima must be one index descent whatever the table
/// holds: the VM step count of the real query must not grow from 256 to 1024
/// rows, and rows of another project must not be read.
fn assert_constant_descent(table: &str, index: &str, sql: &str) {
    let mut steps = Vec::new();
    for n in [256, 1024] {
        let conn = conn();
        synthetic_positions(&conn, table, n);
        let plan = plan_of(&conn, sql);
        assert!(
            plan.iter()
                .any(|step| step.contains(&format!("{table} USING COVERING INDEX {index}"))),
            "{table}: the maximum position is not a covering-index descent: {plan:?}"
        );
        assert!(
            plan.iter()
                .all(|step| !step.starts_with(&format!("SCAN {table}"))),
            "{table}: the watermark reads a whole table: {plan:?}"
        );
        let (values, vm_steps) = measure(&conn, sql);
        assert_eq!(values.last().copied().flatten(), Some(n), "{values:?}");
        steps.push(vm_steps);
    }
    assert_eq!(
        steps[0], steps[1],
        "{table}: VM steps grew with the table: {steps:?}"
    );
    assert!(steps[1] < 40, "{table}: {steps:?}");
}

#[test]
fn the_task_position_maximum_stays_one_descent_over_synthetic_rows() {
    assert_constant_descent("tasks", "tasks_by_position", super::writes::WATERMARK_SQL);
}

#[test]
fn the_run_position_maximum_stays_one_descent_over_synthetic_rows() {
    // The importer's run watermark query, spelled as in `import_run_watermarks`.
    assert_constant_descent(
        "runs",
        "runs_by_position",
        "SELECT max(position) FROM runs WHERE project_id=?1",
    );
}

/// A sealed Task is checked against the position watermark once per resume, so
/// the maximum must be one index descent. Without `tasks_by_position` the same
/// query reads every Task of the project and a resume of N Tasks reads N * N.
#[test]
fn the_sealed_watermark_reads_the_position_maximum_by_index_descent() {
    let mut db = Current::new();
    let mut steps = Vec::new();
    let mut taken = 0;
    for size in [256, 512, 1024] {
        db.execute_batch("BEGIN").unwrap();
        db.add_tasks(taken + 1..=size);
        db.execute_batch("COMMIT").unwrap();
        taken = size;
        // Cold, as a resumed import in a new process finds it.
        db.reopen();
        let (values, work) = db.measure(super::writes::WATERMARK_SQL);
        assert_eq!(
            values,
            [None, Some(size)],
            "the counter is unset, the maximum is stored"
        );
        steps.push(work);
    }
    assert!(
        steps.windows(2).all(|w| w[0] == w[1]),
        "work follows the Tasks: {steps:?}"
    );
    assert!(steps[0] < 100, "{steps:?}");
    let plan = db.plan(super::writes::WATERMARK_SQL);
    assert!(
        plan.iter()
            .any(|step| step.contains("tasks USING COVERING INDEX tasks_by_position")),
        "the maximum position is not an index descent: {plan:?}"
    );
    assert!(
        plan.iter().all(|step| !step.starts_with("SCAN tasks")),
        "the watermark reads a whole table: {plan:?}"
    );
}

/// Every fresh Task write asks for the next position. `MIN` and `MAX` together
/// in one aggregate read the whole project; as two scalar subqueries each is
/// one descent. A rolled back insert leaves no trace in either answer.
#[test]
fn the_position_range_of_a_fresh_write_is_two_index_descents_whatever_the_project_holds() {
    const COMBINED: &str = "SELECT MIN(position),MAX(position) FROM tasks WHERE project_id=?1";
    let mut db = Current::new();
    let mut shipped = Vec::new();
    let mut control = Vec::new();
    let mut taken = 0;
    for size in [256, 512, 1024] {
        db.execute_batch("BEGIN").unwrap();
        db.add_tasks(taken + 1..=size);
        db.execute_batch("COMMIT").unwrap();
        taken = size;
        let (values, work) = db.measure(super::writes::POSITION_RANGE_SQL);
        assert_eq!(values, [Some(1), Some(size)]);
        shipped.push(work);
        assert_eq!(
            db.measure(COMBINED).0,
            values,
            "the control answers the same"
        );
        control.push(db.measure(COMBINED).1);
    }
    assert!(shipped.windows(2).all(|w| w[0] == w[1]), "{shipped:?}");
    assert!(shipped[0] < 200, "{shipped:?}");
    // The control can fail this check: the combined aggregate follows the project.
    assert!(control[2] > 2 * control[0], "{control:?}");
    let reads: Vec<_> = db.plan(super::writes::POSITION_RANGE_SQL);
    let reads: Vec<_> = reads.iter().filter(|line| line.contains("tasks")).collect();
    assert_eq!(reads.len(), 2, "{reads:?}");
    assert!(
        reads
            .iter()
            .all(|line| line.starts_with("SEARCH tasks USING COVERING INDEX tasks_by_position")),
        "{reads:?}"
    );
    let before = db.measure(super::writes::POSITION_RANGE_SQL);
    db.execute_batch("BEGIN").unwrap();
    db.add_tasks(2000..=2999);
    assert_eq!(
        db.measure(super::writes::POSITION_RANGE_SQL).0,
        [Some(1), Some(2999)]
    );
    db.execute_batch("ROLLBACK").unwrap();
    assert_eq!(db.measure(super::writes::POSITION_RANGE_SQL), before);
    db.reopen();
    assert_eq!(db.measure(super::writes::POSITION_RANGE_SQL), before);
}
