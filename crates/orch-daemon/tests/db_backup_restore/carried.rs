//! What a backup followed by a restore carries beyond the rows of the fixture
//! above, a retry error of several chunks and the counters and positions that
//! outlive their rows, and the damaged backups a restore has to refuse.
//!
//! Synthetic projects in temporary directories. No daemon runs and nothing is
//! dispatched.
use super::*;

/// The largest blob object, 64 MiB: a longer text is split here, by bytes.
const CHUNK: usize = 67_108_864;

/// Three chunks. The first two have one size and differ, so that only their
/// order tells a swap from the original. A two byte character straddles the
/// first boundary.
fn three_chunks() -> String {
    let mut text = "a".repeat(CHUNK - 1);
    text.push('é');
    text.push_str(&"b".repeat(CHUNK - 1));
    text.push_str("tail é");
    text
}

/// The `retry_blob_refs` rows that hold `text`, from the split rule alone.
fn chunk_rows(text: &str) -> Vec<(String, String, String)> {
    text.as_bytes()
        .chunks(CHUNK)
        .enumerate()
        .map(|(ordinal, chunk)| {
            (
                integer(i64::try_from(ordinal).expect("few chunks")),
                super::text(&hex(chunk)),
                integer(i64::try_from(chunk.len()).expect("a chunk")),
            )
        })
        .collect()
}

fn stored_chunk_rows(database: &Database, task: &str) -> Vec<(String, String, String)> {
    let mut rows: Vec<_> = database.tables["retry_blob_refs"]
        .values()
        .filter(|row| row["task_id"] == super::text(task))
        .map(|row| {
            (
                row["ordinal"].clone(),
                row["sha256"].clone(),
                row["size"].clone(),
            )
        })
        .collect();
    rows.sort_by_key(|row| number(&row.0));
    rows
}

/// The stored retry document of `task`.
fn stored_retry(database: &Database, task: &str) -> Value {
    let row = database.tables["retry_queue"]
        .values()
        .find(|row| row["task_id"] == super::text(task))
        .expect("a retry row");
    serde_json::from_str(&untext(&row["error"])).expect("a retry document")
}

fn retry(task: &str, error: String) -> Retry {
    Retry {
        task: task.into(),
        attempt: 1,
        due_at: NOW,
        error,
    }
}

fn idle_agent(id: &str) -> Entity {
    Entity::Agent(Box::new(
        serde_json::from_value(json!({
            "id": id, "name": id, "adapter": "shell", "status": "idle", "autonomous": true,
            "config": {"command": "/synthetic/never-run"},
            "stats": {"tasks_completed": 0, "tasks_failed": 0, "total_runs": 0,
                      "total_runtime_ms": 0}
        }))
        .expect("a valid invented agent"),
    ))
}

fn goal(id: &str) -> Entity {
    Entity::Goal(Box::new(
        serde_json::from_value(json!({
            "id": id, "title": "Invented goal", "description": "", "status": "active",
            "created_at": STAMP
        }))
        .expect("a valid invented goal"),
    ))
}

impl Project {
    /// The product's backup of the project as it stands.
    async fn backed_up(&self) -> PathBuf {
        let (storage, lock) = self.open();
        let worker = storage.clone();
        let made = tokio::task::spawn_blocking(move || {
            worker.backup(caller(), &DeletionExclusion::default(), GENERATION)
        })
        .await
        .expect("the backup's thread")
        .expect("a full backup");
        storage.close().await.expect("a closed storage");
        drop(lock);
        self.data().join("backups").join(made)
    }

    async fn put_retries(&self, retries: Vec<Retry>) {
        let (storage, lock) = self.open();
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                for retry in &retries {
                    unit.put_retry(retry)?;
                }
                Ok(())
            })
            .await
            .expect("stored retries");
        storage.close().await.expect("a closed storage");
        drop(lock);
    }

    async fn retry_text(&self, task: &'static str) -> String {
        let (storage, lock) = self.open();
        let found = storage
            .transaction(caller(), Lane::Entities, move |unit| unit.get_retry(task))
            .await
            .expect("a readable retry")
            .expect("a retry");
        storage.close().await.expect("a closed storage");
        drop(lock);
        found.error
    }

    /// A task with a retry of one chunk and, given more text, one of several.
    async fn with_retries(chunked: Option<&str>, single: &str) -> Self {
        let project = Self::empty();
        let (storage, lock) = project.open();
        storage
            .transaction(caller(), Lane::Entities, |unit| {
                unit.create(task("tsk_chunked", "", "todo", None))?;
                unit.create(task("tsk_single", "", "todo", None))?;
                Ok(())
            })
            .await
            .expect("the invented tasks");
        storage.close().await.expect("a closed storage");
        drop(lock);
        let mut retries = vec![retry("tsk_single", single.into())];
        retries.extend(chunked.map(|text| retry("tsk_chunked", text.into())));
        project.put_retries(retries).await;
        project
    }
}

#[tokio::test]
async fn backup_then_restore_carries_a_retry_error_of_several_chunks_whole_and_in_order() {
    let whole = three_chunks();
    let single = "s".repeat(BIG);
    let project = Project::with_retries(Some(&whole), &single).await;
    let backup = project.backed_up().await;
    // Replaced after the backup, so that a restore that does nothing fails.
    project
        .put_retries(vec![
            retry("tsk_chunked", "later".into()),
            retry("tsk_single", "later".into()),
        ])
        .await;
    assert_eq!(stored_chunk_rows(&project.live(), "tsk_chunked"), []);

    let outcome = project.restore(&backup).await;
    assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);

    let restored = project.live();
    let expected = chunk_rows(&whole);
    assert_eq!(
        expected
            .iter()
            .map(|row| number(&row.2))
            .collect::<Vec<_>>(),
        [67_108_864, 67_108_864, 7]
    );
    assert_eq!(stored_chunk_rows(&restored, "tsk_chunked"), expected);
    assert_eq!(
        stored_retry(&restored, "tsk_chunked"),
        json!({"v": 2, "refs": {"sha256": hex(whole.as_bytes()), "bytes": whole.len()}})
    );
    // The texts run to 128 MiB, so they are not printed on a mismatch.
    assert!(
        project.retry_text("tsk_chunked").await == whole,
        "the chunked retry is not read back whole"
    );
    assert!(
        project.retry_text("tsk_single").await == single,
        "the blob-backed retry is not read back whole"
    );
}

/// Claim `task` for the idle agent as `run`, then release the lease.
fn claim_and_release(
    unit: &mut dyn orch_core::store::UnitOfWork,
    run_id: &str,
    task: &str,
) -> Result<(), StoreError> {
    let ClaimedRunOutcome::Granted { lease, .. } =
        unit.allocate_claimed_run(run(run_id, task, "agt_worker"), NOW)?
    else {
        panic!("{task} is held");
    };
    unit.release_lease(task, &lease.lineage, lease.epoch)?;
    Ok(())
}

fn delete(
    unit: &mut dyn orch_core::store::UnitOfWork,
    kind: EntityKind,
    id: &str,
) -> Result<(), StoreError> {
    let revision = unit.get(kind, id)?.expect("a row to delete").revision;
    unit.delete(kind, id, revision)
}

/// The claim counters and the position high-water marks of the two families the
/// fixture empties.
fn counters(database: &Database) -> BTreeMap<String, i64> {
    database.tables["counters"]
        .values()
        .map(|row| (untext(&row["name"]), number(&row["value"])))
        .filter(|(name, _)| {
            name.starts_with("claimed_run:") || name == "position:goal" || name == "position:run"
        })
        .collect()
}

fn rows_of(database: &Database, table: &str) -> usize {
    database.tables[table].len()
}

/// The named columns of the one row of `table` with this id.
fn columns<const N: usize>(
    database: &Database,
    table: &str,
    id: &str,
    names: [&str; N],
) -> [i64; N] {
    let row = database.tables[table]
        .values()
        .find(|row| row["id"] == super::text(id))
        .unwrap_or_else(|| panic!("no {table} row {id}"));
    names.map(|name| number(&row[name]))
}

#[tokio::test]
async fn backup_then_restore_continues_an_emptied_tasks_counters_and_emptied_families_positions() {
    let project = Project::empty();
    let (storage, lock) = project.open();
    storage
        .transaction(caller(), Lane::Claims, |unit| {
            unit.create(idle_agent("agt_worker"))?;
            unit.create(task("tsk_emptied", "", "todo", None))?;
            claim_and_release(unit, "run_first", "tsk_emptied")?;
            claim_and_release(unit, "run_second", "tsk_emptied")?;
            delete(unit, EntityKind::Run, "run_first")?;
            delete(unit, EntityKind::Run, "run_second")?;
            unit.create(goal("goal_first"))?;
            unit.create(goal("goal_second"))?;
            delete(unit, EntityKind::Goal, "goal_first")?;
            delete(unit, EntityKind::Goal, "goal_second")?;
            Ok(())
        })
        .await
        .expect("an emptied task and two emptied families");
    storage.close().await.expect("a closed storage");
    drop(lock);

    // "tsk_emptied" in hex, after the form digit of a plain key.
    let emptied = BTreeMap::from([
        (
            "claimed_run:attempt_no:0:74736b5f656d7074696564".to_owned(),
            2,
        ),
        ("claimed_run:run_no:0:74736b5f656d7074696564".to_owned(), 2),
        ("position:goal".to_owned(), 2),
        ("position:run".to_owned(), 2),
    ]);
    let source = project.live();
    assert_eq!(
        (rows_of(&source, "runs"), rows_of(&source, "goals")),
        (0, 0)
    );
    assert_eq!(counters(&source), emptied);
    let backup = project.backed_up().await;

    // Advanced after the backup: the restore has to take these back.
    let (storage, lock) = project.open();
    storage
        .transaction(caller(), Lane::Claims, |unit| {
            claim_and_release(unit, "run_later", "tsk_emptied")?;
            unit.create(goal("goal_later"))?;
            Ok(())
        })
        .await
        .expect("later work");
    storage.close().await.expect("a closed storage");
    drop(lock);
    assert_ne!(counters(&project.live()), emptied);

    let outcome = project.restore(&backup).await;
    assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
    let restored = project.live();
    assert_eq!(
        (rows_of(&restored, "runs"), rows_of(&restored, "goals")),
        (0, 0)
    );
    assert_eq!(counters(&restored), emptied);

    // The restored counters are the ones that issue the next numbers.
    let (storage, lock) = project.open();
    storage
        .transaction(caller(), Lane::Claims, |unit| {
            claim_and_release(unit, "run_next", "tsk_emptied")?;
            unit.create(goal("goal_next"))?;
            Ok(())
        })
        .await
        .expect("work in the restored project");
    storage.close().await.expect("a closed storage");
    drop(lock);
    let next = project.live();
    assert_eq!(
        columns(&next, "runs", "run_next", ["run_no", "attempt_no", "epoch"]),
        [3, 3, 3]
    );
    assert_eq!(columns(&next, "goals", "goal_next", ["position"]), [3]);
}

/// Run `change` on the database of a backup and state the new bytes in the
/// backup's manifest, so that only what the rows say differs from a good backup.
/// Returns the two files as they were.
fn rewrite_backup(
    backup: &Path,
    scratch: &Path,
    change: impl FnOnce(&ConnectionHandle<'_>),
) -> [(PathBuf, Vec<u8>); 2] {
    let database = backup.join("orch.db");
    let manifest = backup.join("manifest.json");
    let originals = [database.clone(), manifest.clone()].map(|path| {
        let bytes = fs::read(&path).expect("a backup file");
        (path, bytes)
    });
    let data = DataDir::acquire(scratch, &holder()).expect("a scratch directory");
    fs::copy(&database, data.database_path()).expect("a copy to change");
    set_mode(&data.database_path(), 0o600);
    {
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a writer on the copy");
        change(&conn);
    }
    let log = data.database_path().with_file_name("orch.db-wal");
    assert_eq!(
        fs::metadata(log).map_or(0, |found| found.len()),
        0,
        "the change is left in a log"
    );
    let changed = fs::read(data.database_path()).expect("the changed database");
    assert_ne!(changed, originals[0].1, "the database is unchanged");
    fs::write(&database, &changed).expect("the changed database in place");

    let mut stated: Value = serde_json::from_slice(&originals[1].1).expect("a manifest");
    let row = stated["files"]
        .as_array_mut()
        .expect("the manifest's files")
        .iter_mut()
        .find(|row| row["name"] == "orch.db")
        .expect("the database's row");
    row["size"] = json!(changed.len());
    row["sha256"] = json!(hex(&changed));
    fs::write(&manifest, serde_json::to_vec(&stated).expect("a manifest"))
        .expect("the manifest in place");
    originals
}

fn put_back(originals: &[(PathBuf, Vec<u8>)]) {
    for (path, bytes) in originals {
        fs::write(path, bytes).expect("an original backup file");
    }
}

fn due_at(database: &Database, task: &str) -> i64 {
    let row = database.tables["retry_queue"]
        .values()
        .find(|row| row["task_id"] == super::text(task))
        .expect("a retry row");
    number(&row["due_at"])
}

/// The control of the two damage tests below: rewriting the database and its
/// manifest row is not itself a reason to refuse.
#[tokio::test]
async fn restore_accepts_a_backup_whose_database_and_manifest_were_rewritten_consistently() {
    let project = Project::with_retries(None, &"s".repeat(BIG)).await;
    let backup = project.backed_up().await;
    rewrite_backup(&backup, &project.base.join("rewrite"), |conn| {
        let changed = conn
            .execute(
                "UPDATE retry_queue SET due_at=due_at+1 WHERE task_id='tsk_single'",
                [],
            )
            .expect("a harmless change");
        assert_eq!(changed, 1);
    });

    let outcome = project.restore(&backup).await;

    assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
    assert_eq!(due_at(&project.live(), "tsk_single"), NOW + 1);
}

fn object(backup: &Path, chunk: &[u8]) -> PathBuf {
    let hash = hex(chunk);
    backup
        .join("blobs/sha256")
        .join(&hash[..2])
        .join(&hash[2..4])
        .join(hash)
}

#[tokio::test]
async fn restore_refuses_a_backup_with_a_missing_short_or_swapped_chunk_object() {
    let whole = three_chunks();
    let project = Project::with_retries(Some(&whole), &"s".repeat(BIG)).await;
    let backup = project.backed_up().await;
    let chunks: Vec<&[u8]> = whole.as_bytes().chunks(CHUNK).collect();
    let paths: Vec<PathBuf> = chunks.iter().map(|chunk| object(&backup, chunk)).collect();
    let before = project.live();

    // Missing.
    let aside = project.base.join("aside");
    fs::rename(&paths[1], &aside).expect("take a chunk away");
    let missing = project.restore(&backup).await;
    fs::rename(&aside, &paths[1]).expect("put the chunk back");

    // Short.
    fs::write(&paths[2], &chunks[2][..chunks[2].len() - 1]).expect("shorten the tail");
    let short = project.restore(&backup).await;
    fs::write(&paths[2], chunks[2]).expect("restore the tail");

    // Swapped: both objects are whole, each under the other's name.
    fs::write(&paths[0], chunks[1]).expect("write the second under the first");
    fs::write(&paths[1], chunks[0]).expect("write the first under the second");
    let swapped = project.restore(&backup).await;
    fs::write(&paths[0], chunks[0]).expect("restore the first");
    fs::write(&paths[1], chunks[1]).expect("restore the second");

    for (case, outcome, reason) in [
        (
            "missing",
            missing,
            "does not match the 1.1 layout or manifest",
        ),
        ("short", short, "differs from the manifest"),
        ("swapped", swapped, "differs from the manifest"),
    ] {
        assert_ne!(outcome.exit_code, 0, "{case}: {}", outcome.detail);
        assert!(
            outcome.detail.contains(reason),
            "{case}: {}",
            outcome.detail
        );
    }
    assert_eq!(project.live(), before, "a refusal changes no row");
    // The control: with its objects back, the same backup restores.
    let outcome = project.restore(&backup).await;
    assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
}

/// Give ordinal `ordinal` of the chunked retry the object `chunk`.
fn name_chunk(conn: &ConnectionHandle<'_>, ordinal: i64, chunk: &[u8]) {
    let size = i64::try_from(chunk.len()).expect("a chunk");
    let changed = conn
        .execute(
            "UPDATE retry_blob_refs SET sha256=?1, size=?2
             WHERE task_id='tsk_chunked' AND ordinal=?3",
            (hex(chunk), size, ordinal),
        )
        .expect("rename a chunk");
    assert_eq!(changed, 1);
}

/// The manifest is consistent and every named object is registered and present,
/// so only a check of the chunk rows against the text they make can refuse.
#[tokio::test]
async fn restore_refuses_a_backup_whose_chunk_rows_are_missing_short_or_reordered() {
    let whole = three_chunks();
    let single = "s".repeat(BIG);
    let project = Project::with_retries(Some(&whole), &single).await;
    let backup = project.backed_up().await;
    let chunks: Vec<&[u8]> = whole.as_bytes().chunks(CHUNK).collect();

    type Damage<'a> = &'a dyn Fn(&ConnectionHandle<'_>);
    let cases: [(&str, Damage<'_>); 3] = [
        ("missing", &|conn| {
            let changed = conn
                .execute(
                    "DELETE FROM retry_blob_refs WHERE task_id='tsk_chunked' AND ordinal=2",
                    [],
                )
                .expect("drop the tail row");
            assert_eq!(changed, 1);
        }),
        // A registered object that is shorter than its place in the text.
        ("short", &|conn| name_chunk(conn, 1, single.as_bytes())),
        // Two objects of one size, each at the other's ordinal.
        ("reordered", &|conn| {
            name_chunk(conn, 0, chunks[1]);
            name_chunk(conn, 1, chunks[0]);
        }),
    ];
    let mut installed = Vec::new();
    for (case, damage) in cases {
        let scratch = project.base.join(format!("rewrite-{case}"));
        let originals = rewrite_backup(&backup, &scratch, damage);
        let outcome = project.restore(&backup).await;
        if outcome.exit_code == 0 {
            installed.push(case);
        }
        put_back(&originals);
    }

    assert_eq!(
        installed,
        Vec::<&str>::new(),
        "a restore installed these damaged retry chunk rows"
    );
}

#[tokio::test]
async fn restore_refuses_a_backup_whose_split_task_text_lost_or_reordered_a_chunk_row() {
    let project = Project::empty();
    let (storage, lock) = project.open();
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            // One byte over one object, so two chunks.
            let mut description = "d".repeat(CHUNK);
            description.push('e');
            unit.create(task("tsk_split", &description, "todo", None))?;
            Ok(())
        })
        .await
        .expect("a task with a split text");
    storage.close().await.expect("a closed storage");
    drop(lock);
    let backup = project.backed_up().await;
    let first = vec![b'd'; CHUNK];

    type Damage<'a> = &'a dyn Fn(&ConnectionHandle<'_>);
    let cases: [(&str, Damage<'_>); 2] = [
        ("missing", &|conn| {
            let changed = conn
                .execute(
                    "DELETE FROM task_blob_refs
                     WHERE task_id='tsk_split' AND locator='/description' AND ordinal=1",
                    [],
                )
                .expect("drop the tail row");
            assert_eq!(changed, 1);
        }),
        ("reordered", &|conn| {
            for (ordinal, chunk) in [(0_i64, &b"e"[..]), (1, &first[..])] {
                let size = i64::try_from(chunk.len()).expect("a chunk");
                let changed = conn
                    .execute(
                        "UPDATE task_blob_refs SET sha256=?1, size=?2
                         WHERE task_id='tsk_split' AND locator='/description' AND ordinal=?3",
                        (hex(chunk), size, ordinal),
                    )
                    .expect("rename a chunk");
                assert_eq!(changed, 1);
            }
        }),
    ];
    let mut installed = Vec::new();
    for (case, damage) in cases {
        let scratch = project.base.join(format!("rewrite-{case}"));
        let originals = rewrite_backup(&backup, &scratch, damage);
        let outcome = project.restore(&backup).await;
        if outcome.exit_code == 0 {
            installed.push(case);
        }
        put_back(&originals);
    }

    assert_eq!(
        installed,
        Vec::<&str>::new(),
        "a restore installed these damaged task chunk rows"
    );
}
