//! T23 R-1: canonical and alternate stored Task forms through both round trips.
//!
//! The writer emits one spelling of a Task's detail. The reader admits any
//! value-equivalent one (L-227), so a published row may hold bytes that the
//! writer would never write. Backup/restore and export/import have to carry
//! those bytes and not the typed Task, so the round trips are compared by
//! stored columns, rows and object bytes. Typed equality is asserted apart.
//!
//! The alternate forms are planted with SQL, since no product writer makes one.
//! No Task holds a lease, so a restore's closure has nothing to change.
use super::*;
use crate::{
    data_dir::backup::restore::manifest,
    sqlite::restore::{finish::finish, swap::swap},
};
use orch_core::store::EntityKind;
use orch_domain::{ReviewCriterion, ReviewResult, Task, TaskProof, WorkspaceMode};

/// The stored length at which a detail still stays in its row.
const INLINE: usize = 65_536;
/// An attachment's object, which only a `task_attachments` row names.
const ATTACHED: &[u8] = b"invented attachment bytes";
/// The Tasks that also carry an attachment row.
const WITH_ATTACHMENT: [&str; 3] = [
    "tsk_written_inline",
    "tsk_other_inline",
    "tsk_other_over_limit",
];

/// How the detail of one invented Task is left in the source database.
#[derive(Clone, Copy)]
enum Form {
    /// As the product's writer stored it.
    AsWritten,
    /// Another valid spelling; the layout follows its own stored length.
    Respelled,
    /// Another valid spelling, padded to exactly this many stored bytes.
    PaddedTo(usize),
}

/// Every optional field present, repeated list members and text that JSON can
/// spell two ways.
fn rich(id: &str) -> Task {
    let mut task = make_task();
    task.id = id.into();
    task.title = "sample é/<>&".into();
    task.description = "line\nbreak \"q\" \u{1F600}".into();
    task.assignee = Some("agt_synthetic".into());
    task.goal_id = Some("goal_synthetic".into());
    task.labels = vec!["kept".into(), "kept".into(), "second".into()];
    task.depends_on = vec!["tsk_upstream".into()];
    task.workspace_mode = Some(WorkspaceMode::Worktree);
    task.workspace = Some("ws".into());
    task.scope = Some(vec!["src/**".into(), "src/**".into()]);
    task.feedback = Some("fb".into());
    task.attachments = Some(vec!["a.txt".into()]);
    task.review_criteria = Some(vec![ReviewCriterion::Lint]);
    task.review_results = Some(vec![ReviewResult {
        criterion: ReviewCriterion::Lint,
        passed: true,
        output: "ok".into(),
    }]);
    task.proof = Some(TaskProof {
        remote: Some("origin".into()),
        branch: Some("b".into()),
        pr_url: Some("u".into()),
        files_changed: vec!["f".into(), "f".into()],
        test_results: Some("t".into()),
        agent_summary: Some("s".into()),
    });
    task
}

/// Texts too long to stay in the detail, so that it refers to objects.
fn long_texts(id: &str) -> Task {
    let mut task = rich(id);
    task.description = format!("{id} {}", "d".repeat(INLINE));
    task.labels.push("l".repeat(INLINE + 1));
    task.feedback = Some("f".repeat(INLINE + 1));
    task
}

/// Short texts whose sum makes the written detail an object.
fn long_detail(id: &str) -> Task {
    let mut task = rich(id);
    task.labels = (0..200)
        .map(|n| format!("{n:03}-{}", "x".repeat(400)))
        .collect();
    task
}

/// The Task, its stored form and whether that form stays in its row.
fn cases() -> Vec<(Task, Form, bool)> {
    use Form::{AsWritten, PaddedTo, Respelled};
    vec![
        (rich("tsk_written_inline"), AsWritten, true),
        (long_texts("tsk_written_texts"), AsWritten, true),
        (long_detail("tsk_written_aggregate"), AsWritten, false),
        (rich("tsk_other_inline"), Respelled, true),
        (long_texts("tsk_other_texts"), Respelled, true),
        (long_detail("tsk_other_aggregate"), Respelled, false),
        // The written form of these three fits its row.
        (rich("tsk_other_at_limit"), PaddedTo(INLINE), true),
        (rich("tsk_other_over_limit"), PaddedTo(INLINE + 1), false),
        (
            long_texts("tsk_other_over_texts"),
            PaddedTo(INLINE + 1),
            false,
        ),
    ]
}

fn originals() -> BTreeMap<String, Task> {
    cases()
        .into_iter()
        .map(|(task, ..)| (task.id.clone(), task))
        .collect()
}

/// Reverse every object's member order at every depth. Array order is data.
fn reversed(value: &Value) -> Value {
    match value {
        Value::Object(map) => Value::Object(
            map.iter()
                .rev()
                .map(|(key, value)| (key.clone(), reversed(value)))
                .collect(),
        ),
        Value::Array(items) => Value::Array(items.iter().map(reversed).collect()),
        other => other.clone(),
    }
}

/// Reordered members, other whitespace and other escapes of the same value.
fn respelled(written: &str) -> String {
    let value: Value = serde_json::from_str(written).expect("the written detail is JSON");
    let mut text = serde_json::to_string_pretty(&reversed(&value)).expect("spell the detail");
    for (from, to) in [
        ("\"id\":", "\"\\u0069d\":"),
        ("\"title\": \"sample", "\"title\": \"\\u0073ample"),
        ("src/**", "src\\/**"),
    ] {
        assert!(text.contains(from), "the fixture holds {from}");
        text = text.replacen(from, to, 1);
    }
    format!(" \r\n\t{text}\n\n ")
}

/// The detail's stored bytes, from its row or from the objects of its root.
fn stored_detail(conn: &Connection, objects: &DiskBlobStore, id: &str) -> String {
    let inline: Option<String> = conn
        .query_row(
            "SELECT detail FROM task_details WHERE project_id='p' AND task_id=?1",
            [id],
            |row| row.get(0),
        )
        .expect("read the stored detail");
    if let Some(inline) = inline {
        return inline;
    }
    let hashes: Vec<String> = conn
        .prepare(
            "SELECT sha256 FROM task_blob_refs
             WHERE project_id='p' AND task_id=?1 AND locator='' ORDER BY ordinal",
        )
        .expect("prepare the root read")
        .query_map([id], |row| row.get(0))
        .expect("query the root")
        .collect::<rusqlite::Result<_>>()
        .expect("read the root");
    let bytes: Vec<u8> = hashes
        .iter()
        .flat_map(|hash| {
            objects
                .get(&hash.parse().expect("a stored hash"))
                .expect("read a root object")
        })
        .collect();
    String::from_utf8(bytes).expect("a UTF-8 detail")
}

/// Store `text` as the detail of `id`, in the layout its own length calls for.
fn plant(conn: &Connection, objects: &DiskBlobStore, id: &str, text: &str) {
    let length = i64::try_from(text.len()).expect("a short detail");
    let hash = BlobHash::of(text.as_bytes()).to_string();
    conn.execute(
        "DELETE FROM task_blob_refs WHERE project_id='p' AND task_id=?1 AND locator=''",
        [id],
    )
    .expect("drop the written root");
    let inline = (text.len() <= INLINE).then_some(text);
    if inline.is_none() {
        assert_eq!(
            objects
                .put(text.as_bytes())
                .expect("publish the root")
                .to_string(),
            hash
        );
        conn.execute(
            "INSERT INTO blobs VALUES ('p',?1,?2,'disk',0,NULL)",
            (&hash, length),
        )
        .expect("register the root object");
        conn.execute(
            "INSERT INTO task_blob_refs VALUES ('p',?1,'',0,?2,?3)",
            (id, &hash, length),
        )
        .expect("refer to the root object");
    }
    let changed = conn
        .execute(
            "UPDATE task_details SET detail=?2, detail_bytes=?3, detail_sha256=?4
             WHERE project_id='p' AND task_id=?1",
            (id, inline, length, &hash),
        )
        .expect("store the planted detail");
    assert_eq!(changed, 1, "{id} has one detail row");
}

/// The stored state that a Task is made of: every column of every `task*` table,
/// the object registrations and the position counter.
fn task_state(database: &Path) -> Image {
    // By prefix, so that a Task table added later is compared without an edit.
    let chosen = |name: &str| name.starts_with("task") || name == "blobs" || name == "counters";
    let mut found = image(database);
    found.tables.retain(|name, _| chosen(name));
    found.schema.retain(|_, (table, _)| chosen(table));
    for name in [
        "blobs",
        "counters",
        "task_attachments",
        "task_blob_refs",
        "task_dependencies",
        "task_details",
        "task_labels",
        "task_scopes",
        "tasks",
    ] {
        assert!(found.tables.contains_key(name), "{name} is compared");
    }
    found
}

/// Name each difference without printing stored values, which run to 64 KiB.
fn named(expected: &Image, database: &Path) -> Vec<String> {
    let short = |cell: &Cell| match cell {
        Cell::Text(text) => text.chars().take(24).collect::<String>(),
        Cell::Integer(number) => number.to_string(),
        other => format!("{other:?}").chars().take(24).collect(),
    };
    let at = |key: &Key| key.iter().map(short).collect::<Vec<_>>().join(",");
    differences(expected, &task_state(database))
        .iter()
        .map(|difference| match difference {
            Difference::Missing(table, key) => format!("missing {table} {}", at(key)),
            Difference::Extra(table, key) => format!("extra {table} {}", at(key)),
            Difference::Value {
                table, key, column, ..
            } => format!("changed {table} {} {column}", at(key)),
            other => format!("{other:?}"),
        })
        .collect()
}

const UNCHANGED: Vec<String> = Vec::new();

/// Every object file below a data directory, by name, with its bytes.
fn objects(root: &Path) -> BTreeMap<PathBuf, Vec<u8>> {
    let blobs = root.join("blobs");
    files(&blobs)
        .into_iter()
        .filter(|(_, hash)| hash.is_some())
        .map(|(name, _)| {
            let bytes = fs::read(blobs.join(&name)).expect("read an object");
            (name, bytes)
        })
        .collect()
}

/// Read every Task through the product's own port on a reopened data directory.
async fn typed(root: &Path) -> BTreeMap<String, Task> {
    let data = Arc::new(acquire(root, LockKind::Daemon));
    let storage = SqliteStorage::open(data, StorageOptions::default()).expect("open the storage");
    let found = storage
        .transaction(caller(), Lane::Entities, |u| {
            let mut found = BTreeMap::new();
            for id in originals().into_keys() {
                let record = u
                    .get(EntityKind::Task, &id)?
                    .unwrap_or_else(|| panic!("{id} is there"));
                let Entity::Task(task) = record.entity else {
                    panic!("{id} is a task");
                };
                found.insert(id, *task);
            }
            Ok(found)
        })
        .await
        .expect("the product admits every stored form");
    storage.close().await.expect("close the storage");
    found
}

struct Source {
    temp: tempfile::TempDir,
    root: PathBuf,
    generation: String,
    /// The stored Task state that both round trips have to reproduce.
    stored: Image,
}

impl Source {
    /// Write every case with the product, then plant the alternate forms.
    async fn new() -> Self {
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

        let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("open storage without a daemon");
        storage
            .ensure_generation(caller())
            .await
            .expect("record the source generation");
        let generation =
            fs::read_to_string(root.join("generation")).expect("read the source copy ID");
        storage
            .transaction(caller(), Lane::Entities, |u| {
                for (task, ..) in cases() {
                    u.create(Entity::Task(Box::new(task)))?;
                }
                Ok(())
            })
            .await
            .expect("write every case with the product");
        storage.close().await.expect("close the writing storage");
        drop(storage);

        let disk = DiskBlobStore::open(data.root()).expect("open the object store");
        let conn = Connection::open(data.database_path()).expect("open to plant forms");
        for (task, form, inline) in cases() {
            let written = stored_detail(&conn, &disk, &task.id);
            let planted = match form {
                Form::AsWritten => None,
                Form::Respelled => Some(respelled(&written)),
                Form::PaddedTo(length) => {
                    assert!(written.len() <= INLINE, "{} starts inline", task.id);
                    let mut text = respelled(&written);
                    let padding = length
                        .checked_sub(text.len())
                        .expect("the spelling is shorter than its target");
                    text.extend(" \t\r\n".chars().cycle().take(padding));
                    assert_eq!(text.len(), length, "{}", task.id);
                    Some(text)
                }
            };
            if let Some(planted) = planted {
                assert_ne!(planted, written, "{} has another spelling", task.id);
                plant(&conn, &disk, &task.id, &planted);
            }
            let row_holds_detail: bool = conn
                .query_row(
                    "SELECT detail IS NOT NULL FROM task_details
                     WHERE project_id='p' AND task_id=?1",
                    [&task.id],
                    |row| row.get(0),
                )
                .expect("read the planted layout");
            assert_eq!(row_holds_detail, inline, "{} layout", task.id);
        }
        let attached = disk.put(ATTACHED).expect("publish the attachment");
        conn.execute(
            "INSERT INTO blobs VALUES ('p',?1,?2,'disk',0,NULL)",
            (attached.to_string(), ATTACHED.len() as i64),
        )
        .expect("register the attachment");
        for id in WITH_ATTACHMENT {
            conn.execute(
                "INSERT INTO task_attachments VALUES ('p',?1,'a.txt',?2)",
                (id, attached.to_string()),
            )
            .expect("attach to a task");
        }
        conn.close().expect("close the planting connection");
        drop(data);

        assert_eq!(
            typed(&root).await,
            originals(),
            "the source reads every planted form as the written Task"
        );
        let stored = task_state(&root.join("orch.db"));
        let count = cases().len();
        assert_eq!(stored.tables["tasks"].rows.len(), count);
        assert_eq!(stored.tables["task_details"].rows.len(), count);
        assert_eq!(
            stored.tables["task_attachments"].rows.len(),
            WITH_ATTACHMENT.len()
        );
        Self {
            temp,
            root,
            generation,
            stored,
        }
    }

    fn open(&self) -> SqliteStorage {
        let data = Arc::new(acquire(&self.root, LockKind::Daemon));
        SqliteStorage::open(data, StorageOptions::default()).expect("open the source storage")
    }

    /// The product's backup, restored into a data directory that has none.
    async fn backed_up_and_restored(&self) -> PathBuf {
        let storage = self.open();
        let name = storage
            .backup(caller(), &DeletionExclusion::default(), &self.generation)
            .expect("the product backs up every stored form");
        storage.close().await.expect("close after the backup");
        drop(storage);
        let made = self.root.join("backups").join(name);
        assert_eq!(
            named(&self.stored, &made.join("orch.db")),
            UNCHANGED,
            "the backup's snapshot"
        );

        let backup = ConfinedDir::open(&made).expect("hold the backup");
        let listed = manifest::read(
            &backup,
            manifest::Limits {
                bytes: 1 << 16,
                files: 64,
            },
        )
        .expect("read the backup manifest");
        let members = listed.entries();
        let root = self.temp.path().join("restored");
        let target = acquire(&root, LockKind::Restore);
        let pre = Preconditions {
            backup: &backup,
            kind: Kind::Full,
            schema_version: listed.schema_version,
            files: &members,
            task_ids_and_workspaces_checked: true,
            no_recorded_process_alive: true,
            confirmed: true,
            space_checked: true,
            generations: Generations {
                replaced_file: 0,
                replaced_database: 0,
                backup: 0,
            },
            project_directory: None,
        };
        let staged = stage(&target, &pre, NOW).expect("stage the restore");
        let manifest_sha256 =
            BlobHash::of(&fs::read(made.join("manifest.json")).expect("read the manifest"));
        swap(
            &target,
            &pre,
            &Record {
                backup: "synthetic-backup",
                manifest_sha256: &manifest_sha256.to_string(),
                destination_sha256: &"12".repeat(32),
                confirmation: Confirmation::Typed,
            },
            &staged,
        )
        .expect("swap the restore in");
        finish(&target).expect("finish the restore");
        root
    }

    /// The product's export, imported into a data directory that has none.
    async fn exported_and_imported(&self) -> (Destination, PathBuf) {
        let workspaces = self.temp.path().join("workspaces");
        private_directory(&workspaces);
        let archive = self.temp.path().join(ARCHIVE);
        let storage = self.open();
        storage
            .export_to(
                caller(),
                &DeletionExclusion::default(),
                &self.generation,
                &ConfinedDir::open(&workspaces).expect("hold the workspaces directory"),
                &archive,
                |_| Ok(()),
            )
            .expect("the product exports every stored form");
        storage.close().await.expect("close after the export");
        drop(storage);

        let (destination, data) = Destination::new();
        destination
            .import(data, &archive, |input, _| {
                assert_eq!(
                    named(&self.stored, &input.join("orch.db")),
                    UNCHANGED,
                    "the archive's database"
                );
            })
            .expect("the product imports its own export");
        let root = destination.root.clone();
        (destination, root)
    }

    /// Stored columns and rows, object bytes and, apart from them, typed Tasks.
    async fn assert_reproduced_at(&self, root: &Path) {
        let database = root.join("orch.db");
        assert_eq!(
            named(&self.stored, &database),
            UNCHANGED,
            "stored Task columns and rows"
        );
        let (source, installed) = (objects(&self.root), objects(root));
        assert_eq!(
            installed.keys().collect::<Vec<_>>(),
            source.keys().collect::<Vec<_>>(),
            "object names"
        );
        assert!(installed == source, "object bytes differ");
        assert_eq!(typed(root).await, originals(), "typed Tasks");
        assert_eq!(
            named(&self.stored, &database),
            UNCHANGED,
            "reading the installed Tasks rewrote nothing"
        );
    }
}

#[tokio::test]
async fn backup_and_restore_keep_canonical_and_alternate_task_forms_as_stored() {
    let source = Source::new().await;
    let restored = source.backed_up_and_restored().await;
    source.assert_reproduced_at(&restored).await;
}

#[tokio::test]
async fn export_and_import_keep_canonical_and_alternate_task_forms_as_stored() {
    let source = Source::new().await;
    let (_destination, imported) = source.exported_and_imported().await;
    source.assert_reproduced_at(&imported).await;
}

#[tokio::test]
async fn the_task_form_comparison_reports_a_normalized_or_lost_stored_form() {
    let source = Source::new().await;
    let restored = source.backed_up_and_restored().await;
    let database = restored.join("orch.db");
    let planted = |label: &str, change: &dyn Fn(&Connection)| {
        let copy = source.temp.path().join(format!("{label}.db"));
        fs::copy(&database, &copy).expect("copy the restored database");
        let conn = Connection::open(&copy).expect("open the control copy");
        change(&conn);
        conn.close().expect("close the control copy");
        named(&source.stored, &copy)
    };
    let disk = DiskBlobStore::open(&ConfinedDir::open(&restored).expect("hold the restored root"))
        .expect("open the restored objects");
    let normalize = |conn: &Connection, id: &str| {
        let text = serde_json::to_string(&originals()[id]).expect("write the canonical form");
        assert_eq!(
            serde_json::from_str::<Task>(&text).expect("read the canonical form"),
            originals()[id],
            "typed equality cannot see the normalization"
        );
        plant(conn, &disk, id, &text);
    };
    let columns = |id: &str| {
        ["detail", "detail_bytes", "detail_sha256"]
            .map(|column| format!("changed task_details p,{id} {column}"))
    };

    assert_eq!(
        planted("normalized-inline", &|conn| normalize(
            conn,
            "tsk_other_inline"
        )),
        columns("tsk_other_inline")
    );
    let mut crossed = vec!["missing task_blob_refs p,tsk_other_over_limit,,0".to_owned()];
    crossed.extend(columns("tsk_other_over_limit"));
    assert_eq!(
        planted("normalized-crossing", &|conn| normalize(
            conn,
            "tsk_other_over_limit"
        )),
        crossed
    );
    let attached = BlobHash::of(ATTACHED).to_string();
    for (label, sql, wanted) in [
        (
            "lost-reference",
            "DELETE FROM task_blob_refs
             WHERE task_id='tsk_written_texts' AND locator='/description'",
            "missing task_blob_refs p,tsk_written_texts,/description,0".to_owned(),
        ),
        (
            "lost-attachment",
            "DELETE FROM task_attachments WHERE task_id='tsk_other_inline'",
            "missing task_attachments p,tsk_other_inline,a.txt".to_owned(),
        ),
        (
            "lost-registration",
            "DELETE FROM blobs WHERE sha256 IN (SELECT sha256 FROM task_attachments)",
            format!("missing blobs p,{}", &attached[..24]),
        ),
        (
            "lost-column",
            "UPDATE tasks SET feedback=NULL WHERE id='tsk_other_inline'",
            "changed tasks p,tsk_other_inline feedback".to_owned(),
        ),
    ] {
        let found = planted(label, &|conn| {
            conn.execute_batch(sql).expect("plant the loss");
        });
        assert_eq!(found, [wanted], "{label}");
    }

    let intact = objects(&restored);
    assert!(intact == objects(&source.root));
    let (name, bytes) = intact.first_key_value().expect("an object");
    fs::write(restored.join("blobs").join(name), &bytes[1..]).expect("damage one object");
    assert!(
        objects(&restored) != objects(&source.root),
        "lost object bytes are reported"
    );
}

type Damage = fn(&Connection) -> rusqlite::Result<usize>;

/// `(failed check, damaged Task, damage)` for an alternate form that no longer
/// matches its own recorded hash or length.
fn damaged_forms() -> [(&'static str, &'static str, Damage); 2] {
    [
        // Another spelling of the same value, with the same length.
        ("hash", "tsk_other_inline", |conn| {
            conn.execute(
                "UPDATE task_details SET detail=replace(detail, char(9), ' ')
                 WHERE task_id='tsk_other_inline'",
                [],
            )
        }),
        // A detail held by reference: the schema itself pins an inline length.
        ("length", "tsk_other_over_limit", |conn| {
            conn.execute(
                "UPDATE task_details SET detail_bytes=detail_bytes+1
                 WHERE task_id='tsk_other_over_limit'",
                [],
            )
        }),
    ]
}

/// R-2: an export whose alternate form no longer matches its own recorded hash
/// or length, under a manifest that states the changed database.
#[tokio::test]
async fn an_import_refuses_a_damaged_alternate_task_form_naming_the_task_and_check() {
    let source = Source::new().await;
    // The control is the round trip above: this export, undamaged, installs.
    let (_control, _) = source.exported_and_imported().await;
    let archive = source.temp.path().join(ARCHIVE);

    let mut wrong = Vec::new();
    for (check, task, damage) in damaged_forms() {
        let (destination, data) = Destination::new();
        let path = destination.temp.path().join(ARCHIVE);
        super::carried::repacked(&archive, &path, |conn| {
            assert_eq!(damage(conn).expect("plant the damage"), 1, "{check}");
        });
        match destination.import(data, &path, |_, _| {}) {
            Ok(_) => wrong.push(format!("{check}: installed")),
            Err(error) => {
                assert!(!destination.database().exists(), "{check}");
                if !(error.contains(task) && error.contains(check)) {
                    wrong.push(format!(
                        "{check}: refused without the Task and check: {error}"
                    ));
                }
            }
        }
    }

    assert_eq!(wrong, Vec::<String>::new(), "a damaged alternate Task form");
}

/// R-2 on the live side: the product does not publish an export of a damaged
/// alternate form, and the refusal leaves the writer usable.
#[tokio::test]
async fn an_export_of_a_damaged_alternate_task_form_is_refused_and_the_writer_stays_usable() {
    let mut wrong = Vec::new();
    for (check, task, damage) in damaged_forms() {
        let source = Source::new().await;
        let conn = Connection::open(source.root.join("orch.db")).expect("open to damage");
        assert_eq!(damage(&conn).expect("plant the damage"), 1, "{check}");
        conn.close().expect("close the damaging connection");
        let workspaces = source.temp.path().join("workspaces");
        private_directory(&workspaces);
        let archive = source.temp.path().join(ARCHIVE);
        let storage = source.open();

        let outcome = storage.export_to(
            caller(),
            &DeletionExclusion::default(),
            &source.generation,
            &ConfinedDir::open(&workspaces).expect("hold the workspaces directory"),
            &archive,
            |_| Ok(()),
        );

        match outcome {
            Ok(_) => wrong.push(format!("{check}: exported")),
            Err(error) => {
                let error = error.why.to_string();
                if archive.exists() {
                    wrong.push(format!("{check}: refused, but the archive is published"));
                }
                if !(error.contains(task) && error.contains(check)) {
                    wrong.push(format!(
                        "{check}: refused without the Task and check: {error}"
                    ));
                }
            }
        }
        let next = format!("tsk_after_{check}");
        storage
            .transaction(caller(), Lane::Entities, move |u| {
                u.create(Entity::Task(Box::new(rich(&next))))
            })
            .await
            .expect("the writer takes work after the refusal");
        storage.close().await.expect("close the storage");
    }

    assert_eq!(
        wrong,
        Vec::<String>::new(),
        "an export of a damaged alternate Task form"
    );
}
