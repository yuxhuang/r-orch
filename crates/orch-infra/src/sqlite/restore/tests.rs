//! Invented data only. The manifest has E487's shape; the generation's key and
//! file bytes are this test's own, because neither is agreed.
use super::*;
use crate::{
    data_dir::{Holder, LockKind},
    sqlite::{
        ConnectionRole, DeletionExclusion, SqliteStorage, StorageOptions, Synchronous, backup,
        migrations::migrate, open_connection,
    },
};
use orch_core::{
    store::{EntityKind, Lane, Storage, UnitOfWork, leases::ClaimedRunOutcome, retries::Retry},
    test_support::{make_agent, make_run, make_task},
};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{MetadataExt, symlink},
    path::PathBuf,
    sync::Arc,
};

const NOW: i64 = 1_767_225_600_000;
const SCRATCH: &str = "restore-staging-synthetic";
const KEY: &str = "synthetic-generation";

fn record(generation: u64) -> GenerationRecord {
    GenerationRecord {
        key: KEY,
        value: generation.to_string(),
        file: format!("{generation}\n").into_bytes(),
    }
}

fn caller(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    }
}

async fn write(
    storage: &SqliteStorage,
    project: &str,
    work: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send + 'static,
) {
    storage
        .write(caller(project), Lane::Maintenance, Box::new(work))
        .await
        .unwrap();
}

/// A leased running run; `task` says whether its task and agent still own it.
async fn seed(storage: &SqliteStorage, project: &str, task_status: TaskStatus) {
    write(storage, project, move |u| {
        let mut agent = make_agent();
        agent.status = AgentStatus::Running;
        agent.current_task = Some("tsk_test1".into());
        u.create(Entity::Agent(Box::new(agent)))?;
        let mut task = make_task();
        task.status = task_status;
        task.assignee = Some("agt_test1".into());
        u.create(Entity::Task(Box::new(task)))?;
        let ClaimedRunOutcome::Granted { record, .. } = u.allocate_claimed_run(make_run(), 0)?
        else {
            panic!("the run was not claimed");
        };
        let Entity::Run(mut run) = record.entity else {
            panic!("not a run");
        };
        run.status = RunStatus::Running;
        u.update(Entity::Run(run), record.revision)?;
        u.put_retry(&Retry {
            task: "tsk_test1".into(),
            attempt: 1,
            due_at: 0,
            error: "synthetic".into(),
        })
    })
    .await;
}

struct Fixture {
    temp: tempfile::TempDir,
    data: Arc<DataDir>,
    backup: PathBuf,
    kind: Kind,
    files: Vec<(String, u64, String)>,
}

fn acquire(path: &Path) -> DataDir {
    DataDir::acquire(
        path,
        &Holder {
            kind: LockKind::Restore,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap()
}

fn measure(path: &Path) -> (u64, String) {
    let bytes = fs::read(path).unwrap();
    (bytes.len() as u64, BlobHash::of(&bytes).to_string())
}

impl Fixture {
    /// Project `p` owns its run, project `q`'s task has already moved on. A real
    /// R75 copy is taken, then the live state changes, so the two differ.
    async fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let data = Arc::new(acquire(&temp.path().join("data")));
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut conn).unwrap();
        drop(conn);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        seed(&storage, "p", TaskStatus::InProgress).await;
        seed(&storage, "q", TaskStatus::Review).await;
        storage.close().await.unwrap();
        let copy = backup::copy(&data, &DeletionExclusion::default(), 5).unwrap();
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        seed(&storage, "after", TaskStatus::InProgress).await;
        storage.close().await.unwrap();
        let backup = data
            .database_path()
            .with_file_name("backups")
            .join(&copy.directory);
        let files = copy
            .files
            .into_iter()
            .map(|file| (file.name, file.size, file.sha256))
            .collect();
        let fixture = Self {
            temp,
            data,
            backup,
            kind: Kind::Full,
            files,
        };
        fixture.write_manifest("full");
        fixture
    }

    /// R124's shape: the database alone, in the WAL mode a live database is in.
    async fn database_only() -> Self {
        let mut fixture = Self::new().await;
        let dir = fixture.backup.with_file_name("pre-migration-synthetic");
        ConfinedDir::create(&dir).unwrap();
        fs::copy(fixture.backup.join("orch.db"), dir.join("orch.db")).unwrap();
        let conn = Connection::open(dir.join("orch.db")).unwrap();
        let mode: String = conn
            .query_row("PRAGMA journal_mode=WAL", [], |r| r.get(0))
            .unwrap();
        assert_eq!(mode, "wal");
        conn.close().unwrap();
        fixture.backup = dir;
        fixture.kind = Kind::DatabaseOnly;
        let (size, hash) = measure(&fixture.backup.join("orch.db"));
        fixture.files = vec![("orch.db".into(), size, hash)];
        fixture.write_manifest("database_only");
        fixture
    }

    fn write_manifest(&self, kind: &str) {
        let files: Vec<_> = self
            .files
            .iter()
            .map(
                |(name, size, sha256)| serde_json::json!({"name":name,"size":size,"sha256":sha256}),
            )
            .collect();
        let manifest =
            serde_json::json!({"kind":kind,"schema_version":SCHEMA_VERSION,"files":files});
        fs::write(
            self.backup.join("manifest.json"),
            serde_json::to_vec(&manifest).unwrap(),
        )
        .unwrap();
        fs::set_permissions(
            self.backup.join("manifest.json"),
            std::os::unix::fs::PermissionsExt::from_mode(0o600),
        )
        .unwrap();
    }

    /// Change the backup's database and state the changed file in the manifest.
    fn tamper(&mut self, sql: &str) {
        let path = self.backup.join("orch.db");
        let conn = Connection::open(&path).unwrap();
        conn.execute_batch(sql).unwrap();
        conn.close().unwrap();
        let (size, hash) = measure(&path);
        let entry = self.files.iter_mut().find(|f| f.0 == "orch.db").unwrap();
        (entry.1, entry.2) = (size, hash);
    }

    fn root(&self) -> PathBuf {
        self.data.database_path().parent().unwrap().to_owned()
    }

    fn blob(&self) -> PathBuf {
        let name = &self.files.iter().find(|f| f.0 != "orch.db").unwrap().0;
        self.backup.join(name)
    }

    fn run_with(
        &self,
        adjust: impl FnOnce(&mut Preconditions<'_>),
        name: &str,
        probe: &mut dyn FnMut(Point, &Path) -> io::Result<()>,
    ) -> Result<Staged> {
        let backup = ConfinedDir::open(&self.backup).unwrap();
        let files: Vec<_> = self
            .files
            .iter()
            .map(|(name, size, sha256)| Entry {
                name,
                size: *size,
                sha256,
            })
            .collect();
        let mut pre = Preconditions {
            backup: &backup,
            kind: self.kind,
            schema_version: SCHEMA_VERSION as u32,
            files: &files,
            task_ids_and_workspaces_checked: true,
            no_recorded_process_alive: true,
            confirmed: true,
            space_checked: true,
            generations: Generations {
                replaced_file: 3,
                replaced_database: 7,
                backup: 5,
            },
            record_generation: record,
        };
        adjust(&mut pre);
        stage_at(&self.data, &pre, NOW, name.into(), probe)
    }

    fn run(&self) -> Result<Staged> {
        self.run_with(|_| {}, SCRATCH, &mut |_, _| Ok(()))
    }

    fn probed(&self, mut probe: impl FnMut(Point, &Path) -> io::Result<()>) -> Result<Staged> {
        self.run_with(|_| {}, SCRATCH, &mut probe)
    }

    /// Everything in the data directory but what staging may create.
    fn live(&self) -> BTreeMap<PathBuf, (u32, Vec<u8>)> {
        let mut found = tree(&self.root());
        found.retain(|path, _| {
            !path.starts_with(SCRATCH)
                && !path.to_str().unwrap().starts_with("backups/pre-restore-")
        });
        found
    }

    fn replaced_directories(&self) -> Vec<String> {
        names(&self.root().join("backups"))
            .into_iter()
            .filter(|name| name.starts_with("pre-restore-"))
            .collect()
    }

    /// No marker, no replaced-state directory and the live state as it was.
    #[track_caller]
    fn assert_refused(&self, before: &BTreeMap<PathBuf, (u32, Vec<u8>)>, result: Result<Staged>) {
        let error = result.unwrap_err();
        assert!(!self.has_marker(), "{error}");
        assert_eq!(self.replaced_directories(), Vec::<String>::new(), "{error}");
        assert_eq!(&self.live(), before, "{error}");
    }

    fn has_marker(&self) -> bool {
        names(&self.root())
            .iter()
            .any(|name| name.starts_with("restore-in-progress"))
    }
}

fn names(dir: &Path) -> Vec<String> {
    let mut names: Vec<_> = fs::read_dir(dir)
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

fn tree(root: &Path) -> BTreeMap<PathBuf, (u32, Vec<u8>)> {
    let mut found = BTreeMap::new();
    let mut pending = vec![root.to_owned()];
    while let Some(dir) = pending.pop() {
        for entry in fs::read_dir(dir).unwrap() {
            let path = entry.unwrap().path();
            let metadata = fs::symlink_metadata(&path).unwrap();
            let bytes = if metadata.is_dir() {
                pending.push(path.clone());
                Vec::new()
            } else if metadata.is_file() {
                fs::read(&path).unwrap()
            } else {
                Vec::new()
            };
            found.insert(
                path.strip_prefix(root).unwrap().to_owned(),
                (metadata.mode(), bytes),
            );
        }
    }
    found
}

fn text(database: &Path, sql: &str) -> String {
    let conn = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    conn.query_row(sql, [], |r| r.get(0)).unwrap()
}

const LINEAGE: &str = "SELECT value FROM daemon_config WHERE key='lineage'";
const LEASES: &str = "SELECT CAST(count(*) AS TEXT) FROM leases";
const STATES: &str = "SELECT group_concat(row, ';') FROM (
    SELECT 'run ' || project_id || ' ' || status AS row FROM runs
    UNION ALL SELECT 'task ' || project_id || ' ' || status FROM tasks
    UNION ALL SELECT 'agent ' || project_id || ' ' || status FROM agents
    ORDER BY row)";
const UNCHANGED_STATES: &str = "agent p running;agent q running;run p running;run q running;\
    task p in_progress;task q review";

/// Read the staged database and blobs through the product adapter, so that a
/// rewritten entity whose stored parts disagree would be refused here.
async fn assert_closed_entities(fixture: &Fixture, staged: &Staged, blobs: &Path) {
    let copy = fixture.temp.path().join("reopened");
    let data = Arc::new(acquire(&copy));
    fs::copy(
        fixture.root().join(&staged.directory).join("orch.db"),
        data.database_path(),
    )
    .unwrap();
    // Ordered by path, so each directory comes before what is in it.
    for (path, (_, bytes)) in tree(blobs) {
        let target = copy.join("blobs").join(&path);
        if blobs.join(&path).is_dir() {
            ConfinedDir::open(target.parent().unwrap())
                .unwrap()
                .ensure_dir(target.file_name().unwrap())
                .unwrap();
        } else {
            fs::write(&target, bytes).unwrap();
        }
    }
    let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
    for (project, task_status, agent_status, current, retry) in [
        ("p", TaskStatus::Cancelled, AgentStatus::Idle, None, false),
        (
            "q",
            TaskStatus::Review,
            AgentStatus::Running,
            Some("tsk_test1"),
            true,
        ),
    ] {
        write(&storage, project, move |u| {
            let get = |kind, id| u.get(kind, id).map(|r| r.unwrap().entity);
            let Entity::Run(run) = get(EntityKind::Run, "run_test1")? else {
                panic!("run");
            };
            assert_eq!(run.status, RunStatus::Cancelled);
            assert_eq!(run.finished_at, Some(iso_from_epoch_ms(NOW)));
            assert_eq!(
                run.error.as_deref(),
                Some("supervised process ended; finish requires recovery")
            );
            assert_eq!(run.prompt, "do stuff");
            let Entity::Task(task) = get(EntityKind::Task, "tsk_test1")? else {
                panic!("task");
            };
            assert_eq!(task.status, task_status);
            let Entity::Agent(agent) = get(EntityKind::Agent, "agt_test1")? else {
                panic!("agent");
            };
            assert_eq!(agent.status, agent_status);
            assert_eq!(agent.current_task.as_deref(), current);
            assert_eq!(u.get_retry("tsk_test1")?.is_some(), retry);
            assert!(u.list_leases()?.is_empty());
            Ok(())
        })
        .await;
    }
    storage.close().await.unwrap();
}

#[tokio::test]
async fn a_full_backup_is_staged_beside_an_untouched_live_state() {
    let fixture = Fixture::new().await;
    let before = fixture.live();
    let old_lineage = text(&fixture.backup.join("orch.db"), LINEAGE);
    let staged = fixture.run().unwrap();

    assert_eq!(fixture.live(), before);
    assert!(!fixture.has_marker());
    let staging = fixture.root().join(&staged.directory);
    assert_eq!(staged.directory, SCRATCH);
    assert_eq!(
        names(&staging),
        ["blobs", "generation", "orch.db", "repos", "spool"]
    );
    assert!(names(&staging.join("repos")).is_empty());
    assert!(names(&staging.join("spool")).is_empty());
    assert!(names(&staging.join("blobs/tmp")).is_empty());
    for (name, ..) in &fixture.files {
        if name != "orch.db" {
            assert_eq!(
                fs::read(staging.join(name)).unwrap(),
                fs::read(fixture.backup.join(name)).unwrap()
            );
        }
    }
    for (path, (mode, _)) in tree(&staging) {
        let private = if staging.join(&path).is_dir() {
            0o700
        } else {
            0o600
        };
        assert_eq!(mode & 0o7777, private, "{path:?}");
    }

    let database = staging.join("orch.db");
    assert_eq!(staged.generation, 8);
    assert_eq!(fs::read(staging.join("generation")).unwrap(), b"8\n");
    assert_eq!(
        text(
            &database,
            "SELECT value FROM daemon_config WHERE key='synthetic-generation'"
        ),
        "8"
    );
    assert_eq!(text(&database, LINEAGE), staged.lineage);
    assert_ne!(staged.lineage, old_lineage);
    assert_eq!(staged.lineage.len(), 32);
    assert!(staged.lineage.bytes().all(|b| b.is_ascii_hexdigit()));
    assert_eq!(text(&database, LEASES), "0");
    assert_eq!(measure(&database).1, staged.database_sha256);
    let ended: Vec<_> = staged
        .ended
        .iter()
        .map(|(project, lease)| (project.as_str(), lease.run.as_str(), lease.lineage.as_str()))
        .collect();
    assert_eq!(
        ended,
        [
            ("p", "run_test1", old_lineage.as_str()),
            ("q", "run_test1", old_lineage.as_str())
        ]
    );

    assert_eq!(fixture.replaced_directories(), [staged.pre_restore.clone()]);
    assert_eq!(staged.pre_restore, "pre-restore-20260101T000000.000000000Z");
    let replaced = fixture.root().join("backups").join(&staged.pre_restore);
    assert!(names(&replaced).is_empty());
    assert_eq!(fs::metadata(replaced).unwrap().mode() & 0o7777, 0o700);

    assert_closed_entities(&fixture, &staged, &staging.join("blobs")).await;
}

#[tokio::test]
async fn a_database_only_copy_is_staged_without_blobs_or_repositories() {
    let fixture = Fixture::database_only().await;
    let before = fixture.live();
    let staged = fixture.run().unwrap();
    assert_eq!(fixture.live(), before);
    let staging = fixture.root().join(&staged.directory);
    assert_eq!(names(&staging), ["generation", "orch.db", "spool"]);
    assert_eq!(text(&staging.join("orch.db"), LEASES), "0");
    assert_eq!(
        text(&staging.join("orch.db"), "PRAGMA journal_mode"),
        "delete"
    );
    assert_closed_entities(&fixture, &staged, &fixture.root().join("blobs")).await;
}

#[tokio::test]
async fn each_check_of_step_one_is_required_before_any_write() {
    let fixture = Fixture::new().await;
    let before = fixture.live();
    let unset: [fn(&mut Preconditions<'_>); 4] = [
        |p| p.task_ids_and_workspaces_checked = false,
        |p| p.no_recorded_process_alive = false,
        |p| p.confirmed = false,
        |p| p.space_checked = false,
    ];
    for adjust in unset {
        let error = fixture
            .run_with(adjust, SCRATCH, &mut |_, _| Ok(()))
            .unwrap_err();
        assert!(error.to_string().contains("step 1"), "{error}");
        assert!(!fixture.root().join(SCRATCH).exists());
        assert_eq!(fixture.live(), before);
    }
}

#[test]
fn the_generation_is_one_above_the_highest_record_or_refused() {
    for (replaced_file, replaced_database, backup, next) in
        [(0, 0, 0, 1), (9, 3, 1, 10), (1, 9, 3, 10), (1, 3, 9, 10)]
    {
        let generations = Generations {
            replaced_file,
            replaced_database,
            backup,
        };
        assert_eq!(generations.next().unwrap(), next);
    }
    for highest in 0..3 {
        let mut records = [1, 1, 1];
        records[highest] = u64::MAX;
        let generations = Generations {
            replaced_file: records[0],
            replaced_database: records[1],
            backup: records[2],
        };
        assert!(generations.next().is_err());
    }
}

#[tokio::test]
async fn refusals_before_the_scratch_name_write_nothing() {
    let mut fixture = Fixture::new().await;
    let before = fixture.live();
    let cases: [(&str, fn(&mut Preconditions<'_>)); 2] = [
        ("no generation is left", |p| {
            p.generations.replaced_database = u64::MAX
        }),
        ("this binary's schema", |p| p.schema_version -= 1),
    ];
    for (reason, adjust) in cases {
        let result = fixture.run_with(adjust, SCRATCH, &mut |_, _| Ok(()));
        let message = result.as_ref().unwrap_err().to_string();
        assert!(message.contains(reason), "{message}");
        assert!(!fixture.root().join(SCRATCH).exists());
        fixture.assert_refused(&before, result);
    }
    // The manifest no longer matches: an overflowing size, then other bytes.
    let good = fixture.files[0].clone();
    fixture.files[0].1 = u64::MAX;
    let result = fixture.run();
    assert!(!fixture.root().join(SCRATCH).exists());
    fixture.assert_refused(&before, result);
    fixture.files[0] = good;
    fs::write(fixture.blob(), b"do stufF").unwrap();
    let before = fixture.live();
    let result = fixture.run();
    assert!(!fixture.root().join(SCRATCH).exists());
    fixture.assert_refused(&before, result);
}

#[tokio::test]
async fn a_source_that_changes_during_the_copy_leaves_only_a_partial_scratch() {
    let changes: [(&str, fn(&Fixture)); 4] = [
        // Still a sound database, so only the comparison of the copy refuses it.
        ("another value in the database", |f| {
            let conn = Connection::open(f.backup.join("orch.db")).unwrap();
            conn.execute(
                "UPDATE daemon_config SET revision=revision+1 WHERE key='lineage'",
                [],
            )
            .unwrap();
        }),
        ("same size, other bytes", |f| {
            fs::write(f.blob(), b"do stufF").unwrap()
        }),
        ("a shorter database", |f| {
            let database = fs::OpenOptions::new()
                .write(true)
                .open(f.backup.join("orch.db"))
                .unwrap();
            database.set_len(100).unwrap();
        }),
        ("a removed blob", |f| fs::remove_file(f.blob()).unwrap()),
    ];
    for (case, change) in changes {
        let fixture = Fixture::new().await;
        let mut before = None;
        let result = fixture.probed(|point, _| {
            assert_eq!(point, Point::Verified, "{case}: went past the copy");
            change(&fixture);
            before = Some(fixture.live());
            Ok(())
        });
        fixture.assert_refused(&before.unwrap(), result);
        assert!(!fixture.root().join(SCRATCH).join("generation").exists());
    }
}

#[tokio::test]
async fn a_taken_scratch_name_is_refused_and_left_alone() {
    let fixture = Fixture::new().await;
    let outside = fixture.temp.path().join("outside");
    fs::create_dir(&outside).unwrap();
    let scratch = fixture.root().join(SCRATCH);
    for kind in ["directory", "file", "link"] {
        match kind {
            "directory" => {
                fs::create_dir(&scratch).unwrap();
                fs::write(scratch.join("canary"), b"synthetic").unwrap();
            }
            "file" => fs::write(&scratch, b"synthetic").unwrap(),
            _ => symlink(&outside, &scratch).unwrap(),
        }
        let before = tree(&fixture.root());
        fixture.run().unwrap_err();
        assert_eq!(tree(&fixture.root()), before, "{kind}");
        assert!(names(&outside).is_empty(), "{kind}");
        if kind == "directory" {
            fs::remove_dir_all(&scratch).unwrap();
        } else {
            fs::remove_file(&scratch).unwrap();
        }
    }
}

#[tokio::test]
async fn a_taken_replaced_state_name_is_refused_and_left_alone() {
    let fixture = Fixture::new().await;
    let taken = fixture
        .root()
        .join("backups/pre-restore-20260101T000000.000000000Z");
    fs::create_dir(&taken).unwrap();
    fs::write(taken.join("canary"), b"synthetic").unwrap();
    let before = fixture.live();
    let kept = tree(&taken);
    fixture.run().unwrap_err();
    assert_eq!(tree(&taken), kept);
    assert_eq!(fixture.live(), before);
    assert!(!fixture.has_marker());
}

#[test]
fn two_stagings_draw_two_scratch_names() {
    let runtime = tokio::runtime::Runtime::new().unwrap();
    let fixture = runtime.block_on(Fixture::new());
    let backup = ConfinedDir::open(&fixture.backup).unwrap();
    let files: Vec<_> = fixture
        .files
        .iter()
        .map(|(name, size, sha256)| Entry {
            name,
            size: *size,
            sha256,
        })
        .collect();
    let pre = Preconditions {
        backup: &backup,
        kind: Kind::Full,
        schema_version: SCHEMA_VERSION as u32,
        files: &files,
        task_ids_and_workspaces_checked: true,
        no_recorded_process_alive: true,
        confirmed: true,
        space_checked: true,
        generations: Generations {
            replaced_file: 0,
            replaced_database: 0,
            backup: 0,
        },
        record_generation: record,
    };
    let first = stage(&fixture.data, &pre, NOW).unwrap();
    let second = stage(&fixture.data, &pre, NOW + 1).unwrap();
    assert_ne!(first.directory, second.directory);
    assert_ne!(first.lineage, second.lineage);
    let random = first.directory.strip_prefix("restore-staging-").unwrap();
    assert_eq!(random.len(), 32);
    assert!(random.bytes().all(|b| b.is_ascii_hexdigit()));
}

#[tokio::test]
async fn a_failed_write_rolls_back_every_lease_run_and_the_lineage() {
    for trigger in [
        "BEFORE UPDATE ON runs",
        "BEFORE DELETE ON leases WHEN old.project_id='q'",
        "BEFORE UPDATE ON daemon_config",
    ] {
        let mut fixture = Fixture::new().await;
        fixture.tamper(&format!(
            "CREATE TRIGGER synthetic {trigger} BEGIN SELECT RAISE(ABORT,'synthetic'); END"
        ));
        let lineage = text(&fixture.backup.join("orch.db"), LINEAGE);
        let before = fixture.live();
        fixture.assert_refused(&before, fixture.run());
        let database = fixture.root().join(SCRATCH).join("orch.db");
        assert_eq!(text(&database, LEASES), "2", "{trigger}");
        assert_eq!(text(&database, LINEAGE), lineage, "{trigger}");
        assert_eq!(text(&database, STATES), UNCHANGED_STATES, "{trigger}");
    }
}

#[tokio::test]
async fn a_value_that_does_not_stay_written_is_refused() {
    for trigger in [
        "AFTER DELETE ON leases BEGIN INSERT INTO leases VALUES(
            old.project_id,old.task_id,old.run_id,old.agent_id,old.worker_id,old.epoch,
            old.lineage,old.branch,old.base_sha,old.fetch_ref,old.state,old.granted_at,
            old.offered_at,old.renewed_at,old.expires_at); END",
        "AFTER UPDATE ON daemon_config WHEN new.key='lineage' BEGIN
            UPDATE daemon_config SET value='synthetic' WHERE key='lineage'; END",
        "AFTER INSERT ON daemon_config WHEN new.key='synthetic-generation' BEGIN
            UPDATE daemon_config SET value='1' WHERE key='synthetic-generation'; END",
    ] {
        let mut fixture = Fixture::new().await;
        fixture.tamper(&format!("CREATE TRIGGER synthetic {trigger}"));
        let before = fixture.live();
        let result = fixture.run();
        let message = result.as_ref().unwrap_err().to_string();
        assert!(message.contains("what was written"), "{message}");
        fixture.assert_refused(&before, result);
    }
}

#[tokio::test]
async fn a_staged_database_that_fails_a_check_is_refused() {
    let hash = "ab".repeat(32);
    for (reason, sql) in [
        (
            "quick_check",
            "PRAGMA ignore_check_constraints=ON;
             CREATE TABLE synthetic(v INTEGER CHECK (v > 0)); INSERT INTO synthetic VALUES (-1)"
                .to_owned(),
        ),
        (
            "foreign_key_check",
            "PRAGMA foreign_keys=OFF; CREATE TABLE parent(id INTEGER PRIMARY KEY);
             CREATE TABLE child(parent INTEGER REFERENCES parent(id)); INSERT INTO child VALUES (1)"
                .to_owned(),
        ),
        (
            "not the registered ones",
            format!("INSERT INTO blobs VALUES ('p','{hash}',1,'disk',0,NULL)"),
        ),
        (
            "no registration",
            format!("INSERT INTO task_attachments VALUES ('p','absent','synthetic','{hash}')"),
        ),
    ] {
        let mut fixture = Fixture::new().await;
        fixture.tamper(&sql);
        let before = fixture.live();
        let result = fixture.run();
        let message = result.as_ref().unwrap_err().to_string();
        assert!(message.contains(reason), "{reason}: {message}");
        fixture.assert_refused(&before, result);
    }
}

#[tokio::test]
async fn a_left_over_name_or_a_change_between_the_hashes_is_refused() {
    let cases: [(&str, Point, fn(&Path)); 5] = [
        ("not a staged member", Point::Stamped, |dir| {
            fs::write(dir.join("orch.db-wal"), b"").unwrap()
        }),
        ("not a staged member", Point::Hashed, |dir| {
            fs::write(dir.join("orch.db-journal"), b"").unwrap()
        }),
        ("not a staged member", Point::ReadBack, |dir| {
            fs::write(dir.join("orch.db-shm"), b"").unwrap()
        }),
        ("what was written", Point::Hashed, |dir| {
            let conn = Connection::open(dir.join("orch.db")).unwrap();
            conn.execute(
                "UPDATE daemon_config SET value='synthetic' WHERE key='lineage'",
                [],
            )
            .unwrap();
        }),
        ("between its hashes", Point::ReadBack, |dir| {
            let conn = Connection::open(dir.join("orch.db")).unwrap();
            conn.execute("UPDATE daemon_config SET revision=revision+1", [])
                .unwrap();
        }),
    ];
    for (reason, at, change) in cases {
        let fixture = Fixture::new().await;
        let before = fixture.live();
        let result = fixture.probed(|point, dir| {
            if point == at {
                change(dir);
            }
            Ok(())
        });
        let message = result.as_ref().unwrap_err().to_string();
        assert!(message.contains(reason), "{reason} {at:?}: {message}");
        fixture.assert_refused(&before, result);
        assert!(!fixture.root().join(SCRATCH).join("generation").exists());
    }
}

#[tokio::test]
async fn a_failed_sync_leaves_no_marker_and_the_live_state_alone() {
    for at in [Point::Sync, Point::PreRestoreSync] {
        let fixture = Fixture::new().await;
        let before = fixture.live();
        let result = fixture.probed(|point, _| {
            if point == at {
                Err(io::Error::other("synthetic sync failure"))
            } else {
                Ok(())
            }
        });
        let message = result.unwrap_err().to_string();
        assert!(message.contains("synthetic sync failure"), "{message}");
        assert!(!fixture.has_marker());
        assert_eq!(fixture.live(), before);
        // R138 allows the empty directory to stay once it has been made.
        let replaced = fixture.replaced_directories();
        assert_eq!(replaced.len(), usize::from(at == Point::PreRestoreSync));
        for name in replaced {
            assert!(names(&fixture.root().join("backups").join(name)).is_empty());
        }
    }
}
