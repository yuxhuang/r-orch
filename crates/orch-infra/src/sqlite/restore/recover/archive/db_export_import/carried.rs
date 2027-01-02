//! What an export followed by an import carries beyond the rows of the fixture
//! above, a retry error of several chunks and the counters and positions that
//! outlive their rows, and the damaged exports an import has to refuse.
use super::*;
use orch_core::store::{EntityKind, UnitOfWork};
use std::io::Read as _;

/// The largest blob object, 64 MiB: a longer text is split here, by bytes.
const CHUNK: usize = 67_108_864;
const STAMP: &str = "2026-01-01T00:00:00.000Z";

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

/// The text of the other retry: one object, and shorter than a chunk.
fn one_chunk() -> String {
    "s".repeat(LONG)
}

fn task_named(id: &str, description: &str) -> Entity {
    let mut task = make_task();
    task.id = id.into();
    task.description = description.into();
    Entity::Task(Box::new(task))
}

fn goal(id: &str) -> Entity {
    Entity::Goal(Box::new(
        serde_json::from_value(serde_json::json!({
            "id": id, "title": "Invented goal", "description": "", "status": "active",
            "created_at": STAMP
        }))
        .expect("a valid invented goal"),
    ))
}

/// Claim `task` as `run_id`, then release the lease.
fn claim_and_release(u: &mut dyn UnitOfWork, run_id: &str, task: &str) -> Result<(), StoreError> {
    let mut run = make_run();
    run.id = run_id.into();
    run.task_id = task.into();
    let ClaimedRunOutcome::Granted { lease, .. } = u.allocate_claimed_run(run, NOW)? else {
        panic!("{task} is held");
    };
    u.release_lease(task, &lease.lineage, lease.epoch)?;
    Ok(())
}

fn delete(u: &mut dyn UnitOfWork, kind: EntityKind, id: &str) -> Result<(), StoreError> {
    let revision = u.get(kind, id)?.expect("a row to delete").revision;
    u.delete(kind, id, revision)
}

/// An invented project, its storage closed, with whatever `seed` wrote.
struct Source {
    temp: tempfile::TempDir,
    root: PathBuf,
}

impl Source {
    async fn new(
        seed: impl FnOnce(&mut dyn UnitOfWork) -> Result<(), StoreError> + Send + 'static,
    ) -> Self {
        let temp = tempfile::tempdir().expect("create an invented source");
        let root = temp.path().join("source");
        let project = temp.path().join("project");
        private_directory(&project);
        let data = Arc::new(acquire(&root, LockKind::Daemon));
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open the synthetic writer");
        migrate(&data, &mut conn).expect("initialize current schema");
        conn.execute_batch("INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)")
            .expect("seed the project catalogue");
        conn.execute(
            "INSERT INTO daemon_config VALUES ('project-directory',?1,3)",
            [project.to_str().expect("a UTF-8 path")],
        )
        .expect("seed the recorded project directory");
        drop(conn);
        drop(data);
        let source = Self { temp, root };
        let storage = source.open();
        storage
            .ensure_generation(caller())
            .await
            .expect("record the source generation");
        storage
            .transaction(caller(), Lane::Claims, seed)
            .await
            .expect("seed the invented work");
        storage.close().await.expect("close the writing storage");
        source
    }

    fn open(&self) -> SqliteStorage {
        let data = Arc::new(acquire(&self.root, LockKind::Daemon));
        SqliteStorage::open(data, StorageOptions::default()).expect("open the source storage")
    }

    async fn with_retries() -> Self {
        Self::new(|u| {
            u.create(task_named("tsk_chunked", ""))?;
            u.create(task_named("tsk_single", ""))?;
            for (task, error) in [("tsk_chunked", three_chunks()), ("tsk_single", one_chunk())] {
                u.put_retry(&Retry {
                    task: task.into(),
                    attempt: 1,
                    due_at: NOW,
                    error,
                })?;
            }
            Ok(())
        })
        .await
    }

    /// The product's export, beside the source.
    async fn exported(&self) -> PathBuf {
        let generation =
            fs::read_to_string(self.root.join("generation")).expect("read the source copy ID");
        let workspaces = self.temp.path().join("workspaces");
        private_directory(&workspaces);
        let archive = self.temp.path().join(ARCHIVE);
        let storage = self.open();
        storage
            .export_to(
                caller(),
                &DeletionExclusion::default(),
                &generation,
                &ConfinedDir::open(&workspaces).expect("hold the workspaces directory"),
                &archive,
                |_| Ok(()),
            )
            .expect("the product exports the invented work");
        storage.close().await.expect("close after the export");
        archive
    }
}

/// Where the bytes of the member `name` stand in `archive`.
fn member(archive: &[u8], name: &str) -> std::ops::Range<usize> {
    let mut tar = tar::Archive::new(archive);
    let entry = tar
        .entries()
        .expect("read archive headers")
        .map(|entry| entry.expect("read a header"))
        .find(|entry| entry.path().expect("a member path") == Path::new(name))
        .unwrap_or_else(|| panic!("no member {name}"));
    let at = usize::try_from(entry.raw_file_position()).expect("a small archive");
    at..at + usize::try_from(entry.size()).expect("a small member")
}

/// A copy of `archive` whose database `change` was run on, and whose manifest
/// states the changed bytes, so that only what the rows say differs from the
/// product's own export.
pub(super) fn repacked(archive: &Path, into: &Path, change: impl FnOnce(&Connection)) {
    let mut bytes = fs::read(archive).expect("read the product archive");
    let at = member(&bytes, "orch.db");
    let scratch = tempfile::tempdir().expect("create a private directory to change in");
    let database = scratch.path().join("orch.db");
    fs::write(&database, &bytes[at.clone()]).expect("take the database out");
    let conn = Connection::open(&database).expect("open the extracted database");
    change(&conn);
    conn.close().expect("close the changed database");
    let mut changed = Vec::new();
    fs::File::open(&database)
        .and_then(|mut file| file.read_to_end(&mut changed))
        .expect("read the changed database");
    assert_eq!(changed.len(), at.len(), "the database kept its size");
    let was = BlobHash::of(&bytes[at.clone()]).to_string();
    let is = BlobHash::of(&changed).to_string();
    assert_ne!(was, is, "the database is unchanged");
    bytes[at].copy_from_slice(&changed);

    let at = member(&bytes, "manifest.json");
    let manifest = std::str::from_utf8(&bytes[at.clone()]).expect("a UTF-8 manifest");
    assert_eq!(manifest.matches(&was).count(), 1, "one database row");
    let manifest = manifest.replace(&was, &is);
    bytes[at].copy_from_slice(manifest.as_bytes());
    fs::write(into, bytes).expect("write the repacked archive");
}

fn cell(text: &str) -> Cell {
    Cell::from(text)
}

/// The row of `table` with this ID, whatever the table's key holds besides.
fn row_of<'a>(database: &'a Image, table: &str, id: &str) -> &'a Columns {
    database.tables[table]
        .rows
        .values()
        .find(|row| row["id"] == cell(id))
        .unwrap_or_else(|| panic!("no {table} row {id}"))
}

/// `(ordinal, sha256, size)` of the chunk rows of one retry, in ordinal order.
fn chunk_rows(database: &Image, task: &str) -> Vec<(Cell, Cell, Cell)> {
    database.tables["retry_blob_refs"]
        .rows
        .values()
        .filter(|row| row["task_id"] == cell(task))
        .map(|row| {
            (
                row["ordinal"].clone(),
                row["sha256"].clone(),
                row["size"].clone(),
            )
        })
        .collect()
}

async fn retry_text(root: &Path, task: &'static str) -> String {
    let data = Arc::new(acquire(root, LockKind::Daemon));
    let storage = SqliteStorage::open(data, StorageOptions::default()).expect("open the storage");
    let found = storage
        .transaction(caller(), Lane::Entities, move |u| u.get_retry(task))
        .await
        .expect("a readable retry")
        .expect("a retry");
    storage.close().await.expect("close the storage");
    found.error
}

#[tokio::test]
async fn export_then_import_carries_a_retry_error_of_several_chunks_whole_and_in_order() {
    let whole = three_chunks();
    let source = Source::with_retries().await;
    let archive = source.exported().await;
    let (destination, data) = Destination::new();

    destination
        .import(data, &archive, |_, _| {})
        .expect("the product imports its own export");

    // The rows the split rule alone gives for this text.
    let expected: Vec<_> = whole
        .as_bytes()
        .chunks(CHUNK)
        .enumerate()
        .map(|(ordinal, chunk)| {
            (
                Cell::from(i64::try_from(ordinal).expect("few chunks")),
                cell(&BlobHash::of(chunk).to_string()),
                Cell::from(i64::try_from(chunk.len()).expect("a chunk")),
            )
        })
        .collect();
    assert_eq!(
        expected.iter().map(|row| row.2.clone()).collect::<Vec<_>>(),
        [67_108_864_i64, 67_108_864, 7].map(Cell::from)
    );
    let installed = image(&destination.database());
    assert_eq!(chunk_rows(&installed, "tsk_chunked"), expected);
    let Cell::Text(document) =
        &installed.tables["retry_queue"].rows[&vec![PROJECT.into(), "tsk_chunked".into()]]["error"]
    else {
        panic!("the retry document is text");
    };
    assert_eq!(
        serde_json::from_str::<Value>(document).expect("a retry document"),
        serde_json::json!({"v": 2, "refs": {
            "sha256": BlobHash::of(whole.as_bytes()).to_string(),
            "bytes": whole.len(),
        }})
    );
    // The texts run to 128 MiB, so they are not printed on a mismatch.
    assert!(
        retry_text(&destination.root, "tsk_chunked").await == whole,
        "the chunked retry is not read back whole"
    );
    assert!(
        retry_text(&destination.root, "tsk_single").await == one_chunk(),
        "the blob-backed retry is not read back whole"
    );
}

/// The claim counters and the position high-water marks of the two families the
/// fixture empties.
fn counters(database: &Image) -> BTreeMap<String, Cell> {
    database.tables["counters"]
        .rows
        .values()
        .filter_map(|row| {
            let Cell::Text(name) = &row["name"] else {
                panic!("a counter name is text");
            };
            (name.starts_with("claimed_run:") || name == "position:goal" || name == "position:run")
                .then(|| (name.clone(), row["value"].clone()))
        })
        .collect()
}

#[tokio::test]
async fn export_then_import_continues_an_emptied_tasks_counters_and_emptied_families_positions() {
    let source = Source::new(|u| {
        u.create(Entity::Agent(Box::new(make_agent())))?;
        u.create(task_named("tsk_emptied", ""))?;
        claim_and_release(u, "run_first", "tsk_emptied")?;
        claim_and_release(u, "run_second", "tsk_emptied")?;
        delete(u, EntityKind::Run, "run_first")?;
        delete(u, EntityKind::Run, "run_second")?;
        u.create(goal("goal_first"))?;
        u.create(goal("goal_second"))?;
        delete(u, EntityKind::Goal, "goal_first")?;
        delete(u, EntityKind::Goal, "goal_second")?;
        Ok(())
    })
    .await;
    // "tsk_emptied" in hex, after the form digit of a plain key.
    let emptied: BTreeMap<String, Cell> = [
        "claimed_run:attempt_no:0:74736b5f656d7074696564",
        "claimed_run:run_no:0:74736b5f656d7074696564",
        "position:goal",
        "position:run",
    ]
    .map(|name| (name.to_owned(), Cell::from(2_i64)))
    .into();
    let before = image(&source.root.join("orch.db"));
    assert!(before.tables["runs"].rows.is_empty());
    assert!(before.tables["goals"].rows.is_empty());
    assert_eq!(counters(&before), emptied);
    let archive = source.exported().await;
    let (destination, data) = Destination::new();

    destination
        .import(data, &archive, |_, _| {})
        .expect("the product imports its own export");

    let installed = image(&destination.database());
    assert!(installed.tables["runs"].rows.is_empty());
    assert!(installed.tables["goals"].rows.is_empty());
    assert_eq!(counters(&installed), emptied);

    // The imported counters are the ones that issue the next numbers.
    let data = Arc::new(acquire(&destination.root, LockKind::Daemon));
    let storage = SqliteStorage::open(data, StorageOptions::default()).expect("open the storage");
    storage
        .transaction(caller(), Lane::Claims, |u| {
            claim_and_release(u, "run_next", "tsk_emptied")?;
            u.create(goal("goal_next"))?;
            Ok(())
        })
        .await
        .expect("work in the imported project");
    storage.close().await.expect("close the storage");
    let next = image(&destination.database());
    let run = row_of(&next, "runs", "run_next");
    assert_eq!(
        ["run_no", "attempt_no", "epoch"].map(|column| run[column].clone()),
        [3_i64, 3, 3].map(Cell::from)
    );
    assert_eq!(
        row_of(&next, "goals", "goal_next")["position"],
        Cell::from(3_i64)
    );
}

/// The control of the damage tests: repacking an export is not itself a reason
/// to refuse it.
#[tokio::test]
async fn an_import_installs_a_repacked_export_whose_database_was_changed_harmlessly() {
    let source = Source::new(|u| {
        u.create(task_named("tsk_single", ""))?;
        u.put_retry(&Retry {
            task: "tsk_single".into(),
            attempt: 1,
            due_at: NOW,
            error: one_chunk(),
        })
    })
    .await;
    let archive = source.exported().await;
    let (destination, data) = Destination::new();
    let path = destination.temp.path().join(ARCHIVE);
    repacked(&archive, &path, |conn| {
        let changed = conn
            .execute(
                "UPDATE retry_queue SET due_at=due_at+1 WHERE task_id='tsk_single'",
                [],
            )
            .expect("a harmless change");
        assert_eq!(changed, 1);
    });

    destination
        .import(data, &path, |_, _| {})
        .expect("a consistently repacked export installs");

    let installed = image(&destination.database());
    let retry = &installed.tables["retry_queue"].rows[&vec![PROJECT.into(), "tsk_single".into()]];
    assert_eq!(retry["due_at"], Cell::from(NOW + 1));
}

/// Give ordinal `ordinal` of the chunked retry the object `chunk`.
fn name_chunk(conn: &Connection, ordinal: i64, chunk: &[u8]) {
    let size = i64::try_from(chunk.len()).expect("a chunk");
    let changed = conn
        .execute(
            "UPDATE retry_blob_refs SET sha256=?1, size=?2
             WHERE task_id='tsk_chunked' AND ordinal=?3",
            (BlobHash::of(chunk).to_string(), size, ordinal),
        )
        .expect("rename a chunk");
    assert_eq!(changed, 1);
}

/// The manifest is consistent and every named object is registered and present,
/// so only a check of the chunk rows against the text they make can refuse.
#[tokio::test]
async fn an_import_refuses_an_export_whose_retry_chunk_rows_are_missing_short_or_reordered() {
    let whole = three_chunks();
    let single = one_chunk();
    let source = Source::with_retries().await;
    let archive = source.exported().await;
    let chunks: Vec<&[u8]> = whole.as_bytes().chunks(CHUNK).collect();

    type Damage<'a> = &'a dyn Fn(&Connection);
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
        let (destination, data) = Destination::new();
        let path = destination.temp.path().join(ARCHIVE);
        repacked(&archive, &path, damage);
        match destination.import(data, &path, |_, _| {}) {
            Ok(_) => installed.push(case),
            Err(_) => assert!(!destination.database().exists(), "{case}"),
        }
    }

    assert_eq!(
        installed,
        Vec::<&str>::new(),
        "an import installed these damaged retry chunk rows"
    );
}
