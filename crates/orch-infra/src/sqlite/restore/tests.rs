//! Invented data only. The manifest has E487's shape.
use super::*;

#[path = "confirm_tests.rs"]
mod confirm_tests;
#[cfg(target_os = "linux")]
#[path = "sr2_tests.rs"]
mod sr2_tests;
#[path = "swap_tests.rs"]
mod swap_tests;
#[path = "sweep_tests.rs"]
mod sweep_tests;
use crate::{
    blob::DiskBlobStore,
    data_dir::{Holder, LockKind},
    sqlite::{
        DeletionExclusion, FailureState, SqliteStorage, StorageOptions, backup,
        entity_router::{EntityWrite, Payload},
        migrations::{DiskSpace, SCHEMA_VERSION, SHIPPED_STEPS, apply_migrations},
    },
};
use orch_core::{
    store::{
        Caller, Entity, EntityKind, Lane, Principal, Record, Storage, StorageExt, UnitOfWork,
        leases::ClaimedRunOutcome, retries::Retry,
    },
    test_support::{make_agent, make_run, make_task},
};
use orch_domain::{AdapterErrorKind, Agent, AgentStatus, Run, RunStatus, Task, TaskStatus};
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    path::PathBuf,
    sync::Arc,
};

const NOW: i64 = 1_767_225_600_000;
const SCRATCH: &str = "restore-staging-synthetic";
const CLOSED: &str = "supervised process ended; finish requires recovery";

type Adjust = fn(&mut Preconditions<'_>);
type Change = fn(&Fixture);
type LeftOver = (&'static str, Point, fn(&Path));
type Layout = (&'static str, fn(&Path));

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

fn running_agent() -> Agent {
    let mut agent = make_agent();
    agent.status = AgentStatus::Running;
    agent.current_task = Some("tsk_test1".into());
    agent
}

fn leased_task(status: TaskStatus) -> Task {
    let mut task = make_task();
    task.status = status;
    task.assignee = Some("agt_test1".into());
    task
}

fn retry() -> Retry {
    Retry {
        task: "tsk_test1".into(),
        attempt: 1,
        due_at: 0,
        error: "synthetic".into(),
    }
}

/// A leased running run; `task` says whether its task and agent still own it.
async fn seed(storage: &SqliteStorage, project: &str, task_status: TaskStatus) {
    write(storage, project, move |u| {
        u.create(Entity::Agent(Box::new(running_agent())))?;
        u.create(Entity::Task(Box::new(leased_task(task_status))))?;
        let ClaimedRunOutcome::Granted { record, .. } = u.allocate_claimed_run(make_run(), 0)?
        else {
            panic!("the run was not claimed");
        };
        let Entity::Run(mut run) = record.entity else {
            panic!("not a run");
        };
        run.status = RunStatus::Running;
        u.update(Entity::Run(run), record.revision)?;
        u.put_retry(&retry())
    })
    .await;
}

/// The same rows as [`seed`], written at whatever schema `tx` holds.
fn seed_at(
    tx: &rusqlite::Transaction<'_>,
    blobs: &DiskBlobStore,
    project: &str,
    status: TaskStatus,
) {
    let caller = caller(project);
    let mut router = EntityWrite::new(tx, &caller, blobs, FailureState::new(), NOW);
    router
        .create(Payload::Agent(Box::new(running_agent())))
        .unwrap();
    router
        .create(Payload::Task(Box::new(leased_task(status))))
        .unwrap();
    let ClaimedRunOutcome::Granted { record, .. } =
        router.allocate_claimed_run(make_run(), NOW).unwrap()
    else {
        panic!("the run was not claimed");
    };
    let Entity::Run(mut run) = record.entity else {
        panic!("not a run");
    };
    run.status = RunStatus::Running;
    router.update(Payload::Run(run), record.revision).unwrap();
    router.put_retry(&retry(), NOW).unwrap();
    router.ensure_committable().unwrap();
}

type Work = Box<dyn FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send>;

struct Fixture {
    temp: tempfile::TempDir,
    data: Arc<DataDir>,
    backup: PathBuf,
    kind: Kind,
    schema: usize,
    files: Vec<(String, u64, String)>,
}

/// A database made at an older schema and the copy R124 wrote when the shipped
/// migrations were then applied to it.
struct Older {
    temp: tempfile::TempDir,
    copy: PathBuf,
}

fn older(version: usize) -> Older {
    let temp = tempfile::tempdir().unwrap();
    let data = acquire(&temp.path().join("older"));
    let plenty = DiskSpace {
        available: u64::MAX,
        total: u64::MAX,
    };
    let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    apply_migrations(&data, &mut conn, &SHIPPED_STEPS[..version], plenty).unwrap();
    // R124 copies a database that holds a project.
    conn.execute(
        "INSERT INTO projects VALUES('p','p','synthetic','active',0,1)",
        [],
    )
    .unwrap();
    let blobs = DiskBlobStore::open(data.root()).unwrap();
    let tx = conn.transaction().unwrap();
    seed_at(&tx, &blobs, "p", TaskStatus::InProgress);
    seed_at(&tx, &blobs, "q", TaskStatus::Review);
    tx.commit().unwrap();
    apply_migrations(&data, &mut conn, &SHIPPED_STEPS, plenty).unwrap();
    drop(conn);
    let backups = data.database_path().with_file_name("backups");
    let [name]: [String; 1] = names(&backups).try_into().unwrap();
    assert!(
        name.starts_with(&format!("pre-migration-v{version}-")),
        "{name}"
    );
    Older {
        copy: backups.join(name),
        temp,
    }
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
        Self::build(None).await
    }

    /// As [`Self::new`], with one more write that the backup holds.
    async fn adjusted(
        project: &'static str,
        work: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send + 'static,
    ) -> Self {
        Self::build(Some((project, Box::new(work)))).await
    }

    async fn build(before_the_copy: Option<(&'static str, Work)>) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let data = Arc::new(acquire(&temp.path().join("data")));
        let mut conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut conn).unwrap();
        conn.execute(
            "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
            [],
        )
        .unwrap();
        drop(conn);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        seed(&storage, "p", TaskStatus::InProgress).await;
        seed(&storage, "q", TaskStatus::Review).await;
        if let Some((project, work)) = before_the_copy {
            write(&storage, project, work).await;
        }
        storage.close().await.unwrap();
        let copy = backup::copy(
            &data,
            &DeletionExclusion::default(),
            "p",
            "synthetic-generation1",
        )
        .unwrap();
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
            schema: SCHEMA_VERSION,
            files,
        };
        fixture.write_manifest("full");
        fixture
    }

    /// The live state of [`Self::new`] beside the older copy, as the database
    /// alone or, with the blobs of its own directory, as a full backup.
    async fn older(older: &Older, version: usize, kind: Kind) -> Self {
        let mut fixture = Self::new().await;
        fixture.schema = version;
        fixture.kind = kind;
        fixture.backup = older.copy.clone();
        let mut names = vec!["orch.db".to_owned()];
        if kind == Kind::Full {
            let dir = older.temp.path().join("full");
            let root = ConfinedDir::create(&dir).unwrap();
            root.create_dir("repos").unwrap();
            fs::copy(older.copy.join("orch.db"), dir.join("orch.db")).unwrap();
            let blobs = older.temp.path().join("older/blobs/sha256");
            copy_tree(&blobs, &dir.join("blobs/sha256"));
            names.extend(
                tree(&dir.join("blobs"))
                    .into_keys()
                    .filter(|path| dir.join("blobs").join(path).is_file())
                    .map(|path| format!("blobs/{}", path.display())),
            );
            fixture.backup = dir;
        }
        fixture.files = names
            .into_iter()
            .map(|name| {
                let (size, hash) = measure(&fixture.backup.join(&name));
                (name, size, hash)
            })
            .collect();
        fixture.write_manifest(if kind == Kind::Full {
            "full"
        } else {
            "database_only"
        });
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
        let manifest = serde_json::json!({"kind":kind,"schema_version":self.schema,"files":files});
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
        let mut fsync = |fd: BorrowedFd<'_>| nix::unistd::fsync(fd).map_err(io::Error::from);
        self.drive(adjust, name, &mut fsync, probe)
    }

    fn drive(
        &self,
        adjust: impl FnOnce(&mut Preconditions<'_>),
        name: &str,
        fsync: Fsync<'_>,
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
            schema_version: self.schema as u32,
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
            project_directory: None,
        };
        adjust(&mut pre);
        stage_at(&self.data, &pre, NOW, name.into(), fsync, probe)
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

fn copy_tree(from: &Path, to: &Path) {
    let parent = ConfinedDir::open(to.parent().unwrap().parent().unwrap()).unwrap();
    let blobs = parent
        .ensure_dir(to.parent().unwrap().file_name().unwrap())
        .unwrap();
    blobs.ensure_dir(to.file_name().unwrap()).unwrap();
    // Ordered by path, so each directory comes before what is in it.
    for (path, (_, bytes)) in tree(from) {
        let target = to.join(&path);
        if from.join(&path).is_dir() {
            ConfinedDir::open(target.parent().unwrap())
                .unwrap()
                .ensure_dir(target.file_name().unwrap())
                .unwrap();
        } else {
            fs::write(&target, bytes).unwrap();
            fs::set_permissions(&target, PermissionsExt::from_mode(0o600)).unwrap();
        }
    }
}

fn text(database: &Path, sql: &str) -> String {
    let conn = Connection::open_with_flags(database, OpenFlags::SQLITE_OPEN_READ_ONLY).unwrap();
    conn.query_row(sql, [], |r| r.get(0)).unwrap()
}

const LINEAGE: &str = "SELECT value FROM daemon_config WHERE key='lineage'";
const STORED: &str = "SELECT value FROM daemon_config WHERE key='generation'";
const LEASES: &str = "SELECT CAST(count(*) AS TEXT) FROM leases";
const STATES: &str = "SELECT group_concat(row, ';') FROM (
    SELECT 'run ' || project_id || ' ' || status AS row FROM runs
    UNION ALL SELECT 'task ' || project_id || ' ' || status FROM tasks
    UNION ALL SELECT 'agent ' || project_id || ' ' || status FROM agents
    ORDER BY row)";
const UNCHANGED_STATES: &str = "agent p running;agent q running;run p running;run q running;\
    task p in_progress;task q review";

/// What one project holds, read through the product adapter, which refuses an
/// entity whose stored parts disagree.
#[derive(Debug, Clone)]
struct Held {
    run: Record,
    task: Record,
    agent: Record,
    retry: Option<Retry>,
    leases: usize,
}

/// Projects `p` and `q` of a copy of `database` beside a copy of `blobs`.
async fn held(database: &Path, blobs: &Path) -> orch_core::store::Result<[Held; 2]> {
    let temp = tempfile::tempdir().unwrap();
    let copy = temp.path().join("reopened");
    let data = Arc::new(acquire(&copy));
    fs::copy(database, data.database_path()).unwrap();
    fs::set_permissions(data.database_path(), PermissionsExt::from_mode(0o600)).unwrap();
    copy_tree(&blobs.join("sha256"), &copy.join("blobs/sha256"));
    let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
    let mut held = Vec::new();
    for project in ["p", "q"] {
        held.push(
            storage
                .transaction(caller(project), Lane::Maintenance, |u| {
                    let get = |kind, id| u.get(kind, id).map(|r| r.unwrap());
                    Ok(Held {
                        run: get(EntityKind::Run, "run_test1")?,
                        task: get(EntityKind::Task, "tsk_test1")?,
                        agent: get(EntityKind::Agent, "agt_test1")?,
                        retry: u.get_retry("tsk_test1")?,
                        leases: u.list_leases()?.len(),
                    })
                })
                .await?,
        );
    }
    storage.close().await.unwrap();
    Ok(held.try_into().unwrap())
}

fn run_of(record: &mut Record) -> &mut Run {
    let Entity::Run(run) = &mut record.entity else {
        panic!("run");
    };
    run
}

/// The backup's entities with each run ended and its lease gone.
fn runs_ended(mut held: [Held; 2]) -> [Held; 2] {
    let at = iso_from_epoch_ms(NOW);
    for project in &mut held {
        project.leases = 0;
        let run = run_of(&mut project.run);
        run.status = RunStatus::Cancelled;
        run.finished_at = Some(at.clone());
        run.error = Some(CLOSED.into());
        run.error_kind = None;
        project.run.revision = project.run.revision.next().unwrap();
    }
    held
}

/// The backup's entities with exactly R100's closure applied.
fn closed(held: [Held; 2]) -> [Held; 2] {
    let at = iso_from_epoch_ms(NOW);
    let mut held = runs_ended(held);
    // Only `p` still owns its run.
    let owned = &mut held[0];
    let (Entity::Task(task), Entity::Agent(agent)) =
        (&mut owned.task.entity, &mut owned.agent.entity)
    else {
        panic!("task and agent");
    };
    task.status = TaskStatus::Cancelled;
    task.updated_at = at;
    agent.status = AgentStatus::Idle;
    agent.current_task = None;
    owned.task.revision = owned.task.revision.next().unwrap();
    owned.agent.revision = owned.agent.revision.next().unwrap();
    owned.retry = None;
    held
}

#[track_caller]
fn assert_same(found: &[Held; 2], expected: &[Held; 2]) {
    for (found, expected) in found.iter().zip(expected) {
        for (found, expected) in [
            (&found.run, &expected.run),
            (&found.task, &expected.task),
            (&found.agent, &expected.agent),
        ] {
            assert_eq!(found.entity, expected.entity);
            assert_eq!(found.revision, expected.revision);
            assert_eq!(found.position, expected.position);
        }
        assert_eq!(found.retry, expected.retry);
        assert_eq!(found.leases, expected.leases);
    }
}

async fn assert_closed_entities(fixture: &Fixture, staged: &Staged, blobs: &Path) {
    let before = held(&fixture.backup.join("orch.db"), blobs).await.unwrap();
    let after = held(
        &fixture.root().join(&staged.directory).join("orch.db"),
        blobs,
    )
    .await
    .unwrap();
    assert_same(&after, &closed(before));
}

/// The database and the file hold one id, apart from the lineage.
#[track_caller]
fn assert_generation(fixture: &Fixture, staged: &Staged) {
    let staging = fixture.root().join(&staged.directory);
    assert_eq!(
        fs::read(staging.join("generation")).unwrap(),
        staged.generation.as_bytes()
    );
    assert_eq!(text(&staging.join("orch.db"), STORED), staged.generation);
    assert_eq!(staged.generation.len(), 21);
    assert_ne!(staged.generation, staged.lineage);
}

#[tokio::test]
async fn a_full_backup_is_staged_beside_an_untouched_live_state() {
    let mut fixture = Fixture::new().await;
    fixture.tamper("INSERT INTO daemon_config VALUES('dispatch','on',7)");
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
    // No writable blob store was opened on the scratch: one would make `tmp/`.
    assert_eq!(names(&staging.join("blobs")), ["sha256"]);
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
    assert_eq!(
        text(
            &database,
            "SELECT value || ':' || revision FROM daemon_config WHERE key='dispatch'"
        ),
        "off:8"
    );
    assert_eq!(staged.number, 8);
    assert_generation(&fixture, &staged);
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

    assert_eq!(
        fixture.replaced_directories(),
        std::slice::from_ref(&staged.pre_restore)
    );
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
    assert_generation(&fixture, &staged);
    assert_closed_entities(&fixture, &staged, &fixture.root().join("blobs")).await;
}

#[tokio::test]
async fn each_check_of_step_one_is_required_before_any_write() {
    let fixture = Fixture::new().await;
    let before = fixture.live();
    let unset: [Adjust; 4] = [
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
    let cases: [(&str, Adjust); 3] = [
        ("no generation is left", |p| {
            p.generations.replaced_database = u64::MAX
        }),
        ("not the manifest's schema", |p| p.schema_version -= 1),
        ("not one this binary knows", |p| p.schema_version += 1),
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
async fn a_backup_inventory_mismatch_is_refused_before_staging_or_replacement() {
    for missing_from in ["backup", "manifest"] {
        let mut fixture = Fixture::new().await;
        if missing_from == "backup" {
            fs::remove_file(fixture.blob()).unwrap();
        } else {
            fixture.files.retain(|(name, _, _)| name == "orch.db");
            fixture.write_manifest("full");
        }

        let root = fixture.root();
        let before = tree(&root);
        let error = fixture
            .probed(|point, _| panic!("blob missing from {missing_from}: reached {point:?}"))
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("backup inventory does not match the 1.1 layout or manifest"),
            "blob missing from {missing_from}: {error}"
        );
        assert!(
            tree(&root) == before,
            "blob missing from {missing_from}: the data directory changed"
        );
    }
}

#[tokio::test]
async fn a_source_that_changes_during_the_copy_leaves_only_a_partial_scratch() {
    let changes: [(&str, Change); 4] = [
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
        project_directory: None,
    };
    let first = stage(&fixture.data, &pre, NOW).unwrap();
    let second = stage(&fixture.data, &pre, NOW + 1).unwrap();
    assert_ne!(first.directory, second.directory);
    assert_ne!(first.lineage, second.lineage);
    assert_ne!(first.generation, second.generation);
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
        "BEFORE UPDATE ON daemon_config WHEN new.key='dispatch'",
    ] {
        let mut fixture = Fixture::new().await;
        fixture.tamper("INSERT INTO daemon_config VALUES('dispatch','on',7)");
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
        assert_eq!(
            text(
                &database,
                "SELECT value || ':' || revision FROM daemon_config WHERE key='dispatch'"
            ),
            "on:7",
            "{trigger}"
        );
        assert_eq!(
            text(
                &database,
                "SELECT CAST(count(*) AS TEXT) FROM daemon_config WHERE key='generation'"
            ),
            "0",
            "{trigger}"
        );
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
        // Another id, a text that is none and one too long to be read.
        "AFTER INSERT ON daemon_config WHEN new.key='generation' BEGIN
            UPDATE daemon_config SET value='AAAAAAAAAAAAAAAAAAAAA' WHERE key='generation'; END",
        "AFTER INSERT ON daemon_config WHEN new.key='generation' BEGIN
            UPDATE daemon_config SET value='synthetic' WHERE key='generation'; END",
        "AFTER INSERT ON daemon_config WHEN new.key='generation' BEGIN
            UPDATE daemon_config SET value=printf('%.*c',65,'a') WHERE key='generation'; END",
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
    let cases: [LeftOver; 5] = [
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

fn identity(metadata: fs::Metadata) -> (u64, u64) {
    (metadata.dev(), metadata.ino())
}

/// Every file and directory below and including `dir`, each directory after what
/// is in it.
fn post_order(dir: &Path, found: &mut Vec<(u64, u64)>) {
    for name in names(dir) {
        let path = dir.join(name);
        if path.is_dir() {
            post_order(&path, found);
        } else {
            found.push(identity(fs::metadata(path).unwrap()));
        }
    }
    found.push(identity(fs::metadata(dir).unwrap()));
}

/// Stage with the sync numbered `failing` refused. Returns the result and the
/// identity of each descriptor that was to be synced.
fn synced(fixture: &Fixture, failing: Option<usize>) -> (Result<Staged>, Vec<(u64, u64)>) {
    let mut seen = Vec::new();
    let mut fsync = |fd: BorrowedFd<'_>| -> io::Result<()> {
        let stat = nix::sys::stat::fstat(fd)?;
        seen.push((stat.st_dev, stat.st_ino));
        if failing == Some(seen.len() - 1) {
            return Err(io::Error::other("synthetic sync failure"));
        }
        nix::unistd::fsync(fd).map_err(io::Error::from)
    };
    let result = fixture.drive(|_| {}, SCRATCH, &mut fsync, &mut |_, _| Ok(()));
    (result, seen)
}

#[tokio::test]
async fn every_staged_file_and_directory_is_synced_and_each_failure_refuses() {
    for database_only in [false, true] {
        let fixture = if database_only {
            Fixture::database_only().await
        } else {
            Fixture::new().await
        };
        let (result, seen) = synced(&fixture, None);
        let staged = result.unwrap();
        let root = fixture.root();
        let mut expected = Vec::new();
        post_order(&root.join(&staged.directory), &mut expected);
        let tree_syncs = expected.len();
        for dir in [
            root.clone(),
            root.join("backups").join(&staged.pre_restore),
            root.join("backups"),
            root.clone(),
        ] {
            expected.push(identity(fs::metadata(dir).unwrap()));
        }
        assert_eq!(seen, expected);

        for failing in 0..expected.len() {
            let fixture = if database_only {
                Fixture::database_only().await
            } else {
                Fixture::new().await
            };
            let before = fixture.live();
            let (result, seen) = synced(&fixture, Some(failing));
            let message = result.unwrap_err().to_string();
            assert!(message.contains("synthetic sync failure"), "{message}");
            assert_eq!(seen.len(), failing + 1);
            assert!(!fixture.has_marker());
            assert_eq!(fixture.live(), before);
            // R138 allows the empty directory to stay once it has been made.
            let replaced = fixture.replaced_directories();
            assert_eq!(replaced.len(), usize::from(failing > tree_syncs));
            for name in replaced {
                assert!(names(&fixture.root().join("backups").join(name)).is_empty());
            }
        }
    }
}

/// Take every permission from what is live, so that any read, write or sync of
/// it fails. Returns what restores them.
fn lock_live(root: &Path) -> Vec<(PathBuf, fs::Permissions)> {
    ["orch.db", "blobs", "repos", "spool"]
        .into_iter()
        .map(|name| root.join(name))
        .filter_map(|path| {
            let mode = fs::metadata(&path).ok()?.permissions();
            fs::set_permissions(&path, PermissionsExt::from_mode(0o000)).unwrap();
            Some((path, mode))
        })
        .collect()
}

/// The one blob of the fixtures: the prompt of their runs.
fn live_prompt(root: &Path) -> PathBuf {
    let hash = BlobHash::of(b"do stuff").to_string();
    root.join(format!(
        "blobs/sha256/{}/{}/{hash}",
        &hash[..2],
        &hash[2..4]
    ))
}

#[tokio::test]
async fn staging_neither_reads_nor_writes_the_live_state() {
    let layouts: [Layout; 4] = [
        ("as it is", |_| {}),
        ("without the prompt", |root| {
            fs::remove_file(live_prompt(root)).unwrap()
        }),
        ("without blobs", |root| {
            fs::remove_dir_all(root.join("blobs")).unwrap()
        }),
        ("without blobs/tmp", |root| {
            fs::remove_dir(root.join("blobs/tmp")).unwrap()
        }),
    ];
    for database_only in [false, true] {
        for (layout, change) in layouts {
            for fails_after_the_transaction in [false, true] {
                let fixture = if database_only {
                    Fixture::database_only().await
                } else {
                    Fixture::new().await
                };
                change(&fixture.root());
                let before = fixture.live();
                let locked = lock_live(&fixture.root());
                let result = fixture.probed(|point, _| {
                    if fails_after_the_transaction && point == Point::Stamped {
                        Err(io::Error::other("synthetic failure"))
                    } else {
                        Ok(())
                    }
                });
                for (path, mode) in locked {
                    fs::set_permissions(path, mode).unwrap();
                }
                let case = format!("{database_only} {layout} {fails_after_the_transaction}");
                if fails_after_the_transaction {
                    assert!(
                        result
                            .as_ref()
                            .unwrap_err()
                            .to_string()
                            .contains("synthetic"),
                        "{case}"
                    );
                    fixture.assert_refused(&before, result);
                } else {
                    result.unwrap_or_else(|error| panic!("{case}: {error}"));
                    assert_eq!(fixture.live(), before, "{case}");
                }
            }
        }
    }
}

#[tokio::test]
async fn a_prompt_deleted_since_the_copy_stays_an_unresolved_reference() {
    const REFERENCES: &str = "SELECT group_concat(row, ';') FROM (
        SELECT project_id || ' ' || locator || ' ' || sha256 || ' ' || size AS row
        FROM entity_blob_refs WHERE family='run'
        UNION ALL SELECT project_id || ' blob ' || sha256 || ' ' || size FROM blobs
        ORDER BY row)";
    let fixture = Fixture::database_only().await;
    fs::remove_file(live_prompt(&fixture.root())).unwrap();
    let staged = fixture.run().unwrap();
    let database = fixture.root().join(&staged.directory).join("orch.db");
    assert_eq!(text(&database, LEASES), "0");
    assert_eq!(
        text(&database, REFERENCES),
        text(&fixture.backup.join("orch.db"), REFERENCES)
    );
    assert!(text(&database, REFERENCES).contains("p /prompt"));
    // Still named and still missing: a reader of the run says so.
    held(&database, &fixture.root().join("blobs"))
        .await
        .unwrap_err();
}

#[tokio::test]
async fn an_error_stored_as_an_object_is_replaced_and_a_finished_run_is_left() {
    let fixture = Fixture::adjusted("q", |u| {
        let record = u.get(EntityKind::Run, "run_test1")?.unwrap();
        let Entity::Run(mut run) = record.entity else {
            panic!("run");
        };
        run.error = Some("e".repeat(70_000));
        run.error_kind = Some(AdapterErrorKind::Unknown);
        u.update(Entity::Run(run), record.revision)?;
        Ok(())
    })
    .await;
    const ERRORS: &str = "SELECT CAST(count(*) AS TEXT) FROM entity_blob_refs
        WHERE family='run' AND locator='/error'";
    assert_eq!(text(&fixture.backup.join("orch.db"), ERRORS), "1");
    let staged = fixture.run().unwrap();
    let staging = fixture.root().join(&staged.directory);
    assert_eq!(text(&staging.join("orch.db"), ERRORS), "0");
    assert_closed_entities(&fixture, &staged, &staging.join("blobs")).await;

    let fixture = Fixture::adjusted("p", |u| {
        let record = u.get(EntityKind::Run, "run_test1")?.unwrap();
        let Entity::Run(mut run) = record.entity else {
            panic!("run");
        };
        run.status = RunStatus::Succeeded;
        u.update(Entity::Run(run), record.revision)?;
        Ok(())
    })
    .await;
    let staged = fixture.run().unwrap();
    let staging = fixture.root().join(&staged.directory);
    let blobs = staging.join("blobs");
    let before = held(&fixture.backup.join("orch.db"), &blobs).await.unwrap();
    let after = held(&staging.join("orch.db"), &blobs).await.unwrap();
    let mut expected = closed(before.clone());
    expected[0] = before[0].clone();
    expected[0].leases = 0;
    assert_same(&after, &expected);
}

#[tokio::test]
async fn a_leased_record_that_cannot_be_closed_from_the_database_is_refused() {
    let zeros = "0".repeat(64);
    let long = || {
        Fixture::adjusted("p", |u| {
            let record = u.get(EntityKind::Task, "tsk_test1")?.unwrap();
            let Entity::Task(mut task) = record.entity else {
                panic!("task");
            };
            task.title = "t".repeat(1_000);
            task.description = "d".repeat(65_000);
            u.update(Entity::Task(task), record.revision)?;
            Ok(())
        })
    };
    for (reason, sql) in [
        ("out of line", None),
        (
            "damaged",
            Some(format!(
                "UPDATE entity_details SET detail_sha256='{zeros}' WHERE family='run'"
            )),
        ),
        (
            "damaged",
            Some("UPDATE runs SET status='preparing' WHERE project_id='p'".into()),
        ),
        (
            "damaged",
            Some("DELETE FROM task_details WHERE project_id='p'".into()),
        ),
    ] {
        let mut fixture = match sql {
            None => long().await,
            Some(_) => Fixture::new().await,
        };
        if let Some(sql) = sql {
            fixture.tamper(&sql);
        }
        let lineage = text(&fixture.backup.join("orch.db"), LINEAGE);
        let states = text(&fixture.backup.join("orch.db"), STATES);
        let before = fixture.live();
        let result = fixture.run();
        let message = result.as_ref().unwrap_err().to_string();
        assert!(message.contains(reason), "{reason}: {message}");
        fixture.assert_refused(&before, result);
        let database = fixture.root().join(SCRATCH).join("orch.db");
        assert_eq!(text(&database, LEASES), "2", "{reason}");
        assert_eq!(text(&database, LINEAGE), lineage, "{reason}");
        assert_eq!(text(&database, STATES), states, "{reason}");
    }
}

#[tokio::test]
async fn a_backup_without_a_lineage_rolls_every_closure_back() {
    let mut fixture = Fixture::new().await;
    fixture.tamper("DELETE FROM daemon_config WHERE key='lineage'");
    let before = fixture.live();
    let result = fixture.run();
    let message = result.as_ref().unwrap_err().to_string();
    assert!(message.contains("holds no lineage"), "{message}");
    fixture.assert_refused(&before, result);
    let database = fixture.root().join(SCRATCH).join("orch.db");
    assert_eq!(text(&database, LEASES), "2");
    assert_eq!(text(&database, STATES), UNCHANGED_STATES);
    assert_eq!(
        text(
            &database,
            "SELECT CAST(count(*) AS TEXT) FROM daemon_config
             WHERE key IN ('lineage','generation')"
        ),
        "0"
    );
}

#[tokio::test]
async fn a_generation_the_backup_holds_is_replaced() {
    let mut fixture = Fixture::new().await;
    fixture.tamper("INSERT INTO daemon_config VALUES('generation','synthetic',5)");
    let staged = fixture.run().unwrap();
    assert_generation(&fixture, &staged);
    let database = fixture.root().join(&staged.directory).join("orch.db");
    assert_eq!(
        text(
            &database,
            "SELECT CAST(revision AS TEXT) FROM daemon_config WHERE key='generation'"
        ),
        "6"
    );
}

#[tokio::test]
async fn a_generation_file_that_differs_is_refused() {
    for bytes in [
        "A".repeat(21),
        format!("{}\n", "A".repeat(21)),
        String::new(),
        "a".repeat(65),
        "a".repeat(1 << 20),
    ] {
        let fixture = Fixture::new().await;
        let before = fixture.live();
        let result = fixture.probed(|point, dir| {
            if point == Point::Written {
                fs::write(dir.join("generation"), &bytes)?;
            }
            Ok(())
        });
        let message = result.as_ref().unwrap_err().to_string();
        assert!(message.contains("generation file"), "{message}");
        fixture.assert_refused(&before, result);
    }
}

#[test]
fn only_one_generation_id_is_read_from_a_file() {
    let temp = tempfile::tempdir().unwrap();
    let root = temp.path().join("generation-home");
    let dir = ConfinedDir::create(&root).unwrap();
    let file = root.join("generation");
    let write = |bytes: &[u8]| {
        fs::write(&file, bytes).unwrap();
        fs::set_permissions(&file, PermissionsExt::from_mode(0o600)).unwrap();
    };
    read_generation(&dir).unwrap_err();
    let id = "Az09_-Az09_-Az09_-Az0";
    write(id.as_bytes());
    assert_eq!(read_generation(&dir).unwrap(), id);
    for bytes in [
        &b""[..],
        b"Az09_-Az09_-Az09_-Az",
        b"Az09_-Az09_-Az09_-Az09",
        b"Az09_-Az09_-Az09_-Az\n",
        b"Az09_-Az09_-Az09_-Az ",
        b"Az09_-Az09_-Az09_-A.0",
        b"Az09_-Az09_-Az09_-A\xff0",
        &[b'a'; 64],
        &[b'a'; 65],
    ] {
        write(bytes);
        let message = read_generation(&dir).unwrap_err().to_string();
        assert!(message.contains("holds no generation"), "{message}");
    }
    let elsewhere = root.join("elsewhere");
    fs::rename(&file, &elsewhere).unwrap();
    fs::write(&elsewhere, id).unwrap();
    symlink(&elsewhere, &file).unwrap();
    read_generation(&dir).unwrap_err();
}

#[tokio::test]
async fn a_real_pre_migration_copy_is_migrated_and_staged() {
    for version in [7, 8, 10] {
        for kind in [Kind::DatabaseOnly, Kind::Full] {
            let older = older(version);
            let fixture = Fixture::older(&older, version, kind).await;
            let source = tree(&fixture.backup);
            let before = fixture.live();
            let staged = fixture
                .run()
                .unwrap_or_else(|error| panic!("{version} {kind:?}: {error}"));
            assert_eq!(tree(&fixture.backup), source);
            assert_eq!(fixture.live(), before);
            let staging = fixture.root().join(&staged.directory);
            let database = staging.join("orch.db");
            // The runner's lock and its own copy are gone.
            assert!(!staging.join("upgrade").exists());
            assert_eq!(
                text(
                    &database,
                    "SELECT CAST(user_version AS TEXT) FROM pragma_user_version"
                ),
                SCHEMA_VERSION.to_string()
            );
            assert_generation(&fixture, &staged);
            assert_eq!(staged.ended.len(), 2);
            let blobs = if kind == Kind::Full {
                staging.join("blobs")
            } else {
                older.temp.path().join("older/blobs")
            };
            assert_closed_entities(&fixture, &staged, &blobs).await;
        }
    }
}

#[tokio::test]
async fn a_copy_that_cannot_be_migrated_is_refused() {
    // A table that the last migration makes is already there.
    let older = older(10);
    let mut fixture = Fixture::older(&older, 10, Kind::DatabaseOnly).await;
    fixture.tamper("CREATE TABLE outbound_message_identity (synthetic TEXT)");
    let source = tree(&fixture.backup);
    let before = fixture.live();
    let result = fixture.run();
    let message = result.as_ref().unwrap_err().to_string();
    assert!(message.contains("outbound_message_identity"), "{message}");
    fixture.assert_refused(&before, result);
    assert_eq!(tree(&fixture.backup), source);
    let staging = fixture.root().join(SCRATCH);
    assert_eq!(names(&staging), ["upgrade"]);
    let kept = staging.join("upgrade/orch.db");
    assert_eq!(text(&kept, LEASES), "2");
}

#[tokio::test]
async fn a_wrong_history_or_version_is_refused() {
    // The recorded history disagrees with the version, at this schema and older.
    for version in [10, SCHEMA_VERSION] {
        let older = older(10);
        let mut fixture = if version == SCHEMA_VERSION {
            Fixture::new().await
        } else {
            Fixture::older(&older, version, Kind::DatabaseOnly).await
        };
        fixture.tamper("DELETE FROM schema_migrations WHERE version=3");
        let before = fixture.live();
        let result = fixture.run();
        let message = result.as_ref().unwrap_err().to_string();
        assert!(message.contains("disagrees with user_version"), "{message}");
        fixture.assert_refused(&before, result);
    }
    // A newer database, whatever its manifest says, is refused with its number
    // before anything is written.
    let newer = SCHEMA_VERSION + 1;
    for (stated, reason) in [
        (newer, format!("schema version {newer} is not one")),
        (SCHEMA_VERSION, format!("is at schema version {newer}")),
    ] {
        let mut fixture = Fixture::new().await;
        fixture.tamper(&format!("PRAGMA user_version={newer}"));
        fixture.schema = stated;
        let before = fixture.live();
        let result = fixture.run();
        let message = result.as_ref().unwrap_err().to_string();
        assert!(message.contains(&reason), "{message}");
        assert!(!fixture.root().join(SCRATCH).exists());
        fixture.assert_refused(&before, result);
    }
}

/// What a restore writes of the leased task, its retry row and its agent.
#[derive(Clone, Copy)]
enum Transfer {
    /// Proven: the task waits for its new assignee and the old agent is idle.
    Freed,
    /// Not proven: cancelled, with its agent idle.
    Cancelled,
    /// The run does not own the task: only the run and the lease end.
    RunOnly,
    /// No lease: nothing is written.
    Untouched,
}

/// Arrange project `p` for one case, under the names of the engine's D1 cases.
fn transfer_case(
    case: &'static str,
) -> impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send + 'static {
    move |u| {
        let mut replacement = make_agent();
        replacement.id = "replacement".into();
        replacement.name = "Replacement".into();
        u.create(Entity::Agent(Box::new(replacement)))?;
        if case == "ambiguous" {
            let mut namesake = make_agent();
            namesake.id = "namesake".into();
            namesake.name = "Replacement".into();
            u.create(Entity::Agent(Box::new(namesake)))?;
        }
        let row = u.get(EntityKind::Task, "tsk_test1")?.expect("the task");
        let Entity::Task(mut task) = row.entity else {
            panic!("expected task");
        };
        task.title = "edited while the run held it".into();
        task.attempts = if case == "attempt-mismatch" { 2 } else { 1 };
        task.assignee = match case {
            "by-name" | "ambiguous" => Some("Replacement".into()),
            // The original agent's name.
            "alias" => Some("TestAgent".into()),
            "absent" => None,
            "pair-absent" | "busy-elsewhere" | "newer-claim-unmoved" => Some("agt_test1".into()),
            "unresolved" => Some("nobody".into()),
            _ => Some("replacement".into()),
        };
        match case {
            "terminal" => task.status = TaskStatus::Done,
            "cancelled" => task.status = TaskStatus::Cancelled,
            _ => {}
        }
        u.update(Entity::Task(task), row.revision)?;
        if case.ends_with("pair-absent") {
            let row = u.get(EntityKind::Agent, "agt_test1")?.expect("the agent");
            let Entity::Agent(mut agent) = row.entity else {
                panic!("expected agent");
            };
            agent.current_task = None;
            u.update(Entity::Agent(agent), row.revision)?;
        }
        if case == "busy-elsewhere" {
            let row = u.get(EntityKind::Agent, "agt_test1")?.expect("the agent");
            let Entity::Agent(mut agent) = row.entity else {
                panic!("expected agent");
            };
            agent.current_task = Some("tsk_elsewhere".into());
            u.update(Entity::Agent(agent), row.revision)?;
        }
        if case.starts_with("newer-claim") {
            // The port grants one lease to an agent, so the old one stands
            // aside while the newer claim is made.
            let old = u.get_lease("tsk_test1")?.expect("the lease");
            u.release_lease(&old.task, &old.lineage, old.epoch)?;
            let mut newer = leased_task(TaskStatus::InProgress);
            // Leases are read in task order, so both sides of `tsk_test1`.
            newer.id = if case.ends_with("-later") {
                "tsk_zlater".into()
            } else {
                "tsk_newer".into()
            };
            let task = newer.id.clone();
            u.create(Entity::Task(Box::new(newer)))?;
            let mut run = make_run();
            run.id = "run_newer".into();
            run.task_id = task;
            let claimed = u.allocate_claimed_run(run, 0)?;
            assert!(matches!(claimed, ClaimedRunOutcome::Granted { .. }));
        }
        Ok(())
    }
}

/// Rows that no closure writes: the new agents, results and intents.
const BYSTANDERS: &str = "SELECT
    (SELECT group_concat(a.id || ' ' || a.revision || ' ' || d.detail_sha256, ';')
        FROM agents a JOIN entity_details d ON d.project_id=a.project_id
        AND d.family='agent' AND d.key_form=a.id_form AND d.entity_key=a.id
        WHERE a.id IN ('replacement', 'namesake'))
    || '|' || (SELECT count(*) FROM results)
    || '|' || (SELECT count(*) FROM intents)";

/// R100's closure by R41's ownership test and its D1 exception. Only a proven
/// transfer frees the task and keeps its retry row, an owned task without that
/// proof is cancelled, and a task the run does not own is left as it is.
#[tokio::test]
async fn d1_restore_frees_only_a_proven_transfer() {
    // A backup of damaged or unusual metadata that no port writes.
    const UNLEASED: &str = "DELETE FROM leases WHERE project_id='p';";
    const STALE: &str = "UPDATE leases SET lineage='synthetic-earlier-lineage'
        WHERE project_id='p';";
    const NEWER_CLAIM: &str = "INSERT INTO leases(project_id,task_id,run_id,agent_id,
            worker_id,epoch,lineage,state,granted_at,renewed_at,expires_at)
        SELECT l.project_id,r.task_id,r.id,l.agent_id,l.worker_id,r.epoch,l.lineage,
            'offered',l.granted_at,l.renewed_at,l.expires_at
        FROM leases l JOIN runs r ON r.project_id=l.project_id AND r.id='run_test1'
        WHERE l.project_id='p' AND l.task_id<>'tsk_test1';";
    let at = iso_from_epoch_ms(NOW);
    for (case, damage, outcome) in [
        ("by-id", "", Transfer::Freed),
        ("by-name", "", Transfer::Freed),
        ("alias", "", Transfer::Cancelled),
        ("absent", "", Transfer::Cancelled),
        ("unresolved", "", Transfer::Cancelled),
        ("ambiguous", "", Transfer::Cancelled),
        ("unleased", UNLEASED, Transfer::Untouched),
        ("stale", STALE, Transfer::Cancelled),
        ("newer-claim", NEWER_CLAIM, Transfer::RunOnly),
        ("newer-claim-later", NEWER_CLAIM, Transfer::RunOnly),
        ("newer-claim-unmoved", NEWER_CLAIM, Transfer::RunOnly),
        ("terminal", "", Transfer::RunOnly),
        ("cancelled", "", Transfer::RunOnly),
        ("attempt-mismatch", "", Transfer::Cancelled),
        ("pair-absent", "", Transfer::RunOnly),
        ("reassigned-pair-absent", "", Transfer::RunOnly),
        ("busy-elsewhere", "", Transfer::RunOnly),
    ] {
        let mut fixture = Fixture::adjusted("p", transfer_case(case)).await;
        fixture.tamper(damage);
        let backup = fixture.backup.join("orch.db");
        if case.starts_with("newer-claim") {
            let count = "SELECT CAST(count(*) AS TEXT) FROM leases WHERE project_id='p'";
            assert_eq!(text(&backup, count), "2", "{case}: the newer lease");
        }
        let blobs = fixture.root().join("blobs");
        let staged = fixture.run().expect(case);
        let restored = fixture.root().join(&staged.directory).join("orch.db");
        let before = held(&backup, &blobs).await.expect("the backup");
        let after = held(&restored, &blobs).await.expect("the staged state");

        let mut expected = runs_ended(before.clone());
        if matches!(outcome, Transfer::Untouched) {
            expected[0].run = before[0].run.clone();
        }
        let project = &mut expected[0];
        let status = match outcome {
            Transfer::Freed => Some(TaskStatus::Todo),
            Transfer::Cancelled => Some(TaskStatus::Cancelled),
            Transfer::RunOnly | Transfer::Untouched => None,
        };
        if let Some(status) = status {
            let Entity::Task(task) = &mut project.task.entity else {
                panic!("expected task");
            };
            task.status = status;
            task.updated_at.clone_from(&at);
            project.task.revision = project.task.revision.next().expect("revision");
            if !matches!(outcome, Transfer::Freed) {
                project.retry = None;
            }
        }
        if matches!(outcome, Transfer::Freed | Transfer::Cancelled) {
            let Entity::Agent(agent) = &mut project.agent.entity else {
                panic!("expected agent");
            };
            agent.status = AgentStatus::Idle;
            agent.current_task = None;
            project.agent.revision = project.agent.revision.next().expect("revision");
        }
        for (found, expected) in after.iter().zip(&expected) {
            assert_eq!(found.run.entity, expected.run.entity, "{case}: run");
            assert_eq!(found.run.revision, expected.run.revision, "{case}: run");
            assert_eq!(found.task.entity, expected.task.entity, "{case}: task");
            assert_eq!(found.task.revision, expected.task.revision, "{case}: task");
            assert_eq!(found.agent.entity, expected.agent.entity, "{case}: agent");
            assert_eq!(
                found.agent.revision, expected.agent.revision,
                "{case}: agent"
            );
            assert_eq!(found.retry, expected.retry, "{case}: retry");
            assert_eq!(found.leases, 0, "{case}: leases");
        }
        assert_eq!(
            text(&restored, BYSTANDERS),
            text(&backup, BYSTANDERS),
            "{case}: bystanders"
        );
    }
}

/// R100: with no row for the leased agent nothing can show what it names, so a
/// restore cancels the task and removes its retry row, whoever it is assigned
/// to now.
#[tokio::test]
async fn a_leased_agent_without_a_row_keeps_the_cancellation() {
    const PEER: &str = "
        INSERT INTO restart_sessions(identity,lineage,previous)
            SELECT lower(hex(randomblob(16))),value,NULL
            FROM daemon_config WHERE key='lineage';
        INSERT INTO restart_head(singleton,session)
            SELECT 1,max(sequence) FROM restart_sessions;
        INSERT INTO peer_reservations(project_id,task_id,agent_id,run_id,lineage,epoch,
                expires_at,session,controller_id,alias,execution_key,state)
            SELECT project_id,task_id,agent_id,run_id,lineage,epoch,expires_at,
                (SELECT session FROM restart_head),'controller','alias','key','uncertain'
            FROM leases WHERE project_id='p';
        DELETE FROM agents WHERE project_id='p' AND id='agt_test1';";
    const LEFT: &str = "SELECT
        (SELECT status FROM tasks WHERE project_id='p') || '/' ||
        (SELECT count(*) FROM retry_queue WHERE project_id='p') || '/' ||
        (SELECT count(*) FROM leases)";
    for case in ["pair-absent", "by-id"] {
        let mut fixture = Fixture::adjusted("p", transfer_case(case)).await;
        fixture.tamper(PEER);
        assert_eq!(
            text(&fixture.backup.join("orch.db"), LEFT),
            "in_progress/1/2",
            "{case}: the backup"
        );
        let staged = fixture.run().expect(case);
        let restored = fixture.root().join(&staged.directory).join("orch.db");
        assert_eq!(text(&restored, LEFT), "cancelled/0/0", "{case}");
    }
}

/// #1591: a restored run that carries the merge warning keeps it, and even a
/// proven transfer is cancelled with no retry. The new assignee stays.
#[tokio::test]
async fn a_restored_merge_warning_is_kept_and_frees_no_task() {
    let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
    // A transfer, no transfer and an absent agent, restored from a backup and
    // staged as an import of an export archive stages it.
    let cases = ["by-id", "by-name", "alias", "absent", "pair-absent"];
    let imports = [None, Some("/synthetic/imported project")];
    for (case, import) in cases.into_iter().flat_map(|c| imports.map(|i| (c, i))) {
        let marked = warning.clone();
        let arrange = transfer_case(case);
        let fixture = Fixture::adjusted("p", move |u| {
            arrange(u)?;
            let row = u.get(EntityKind::Run, "run_test1")?.expect("the run");
            let Entity::Run(mut run) = row.entity else {
                panic!("expected run");
            };
            run.error = Some(marked);
            u.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await;
        let blobs = fixture.root().join("blobs");
        let before = held(&fixture.backup.join("orch.db"), &blobs)
            .await
            .expect("the backup");
        let staged = fixture
            .run_with(
                |pre| pre.project_directory = import,
                SCRATCH,
                &mut |_, _| Ok(()),
            )
            .expect(case);
        let restored = fixture.root().join(&staged.directory).join("orch.db");
        let [project, _] = held(&restored, &blobs).await.expect("the staged state");
        let Entity::Run(run) = &project.run.entity else {
            panic!("expected run");
        };
        assert_eq!(run.status, RunStatus::Cancelled, "{case}");
        assert_eq!(run.error.as_deref(), Some(warning.as_str()), "{case}");
        let Entity::Task(task) = &project.task.entity else {
            panic!("expected task");
        };
        let Entity::Task(old) = &before[0].task.entity else {
            panic!("expected task");
        };
        // An agent that no longer holds the task is not its owner to close.
        let expected = if case == "pair-absent" {
            old.status
        } else {
            TaskStatus::Cancelled
        };
        assert_eq!(task.status, expected, "{case}");
        assert_eq!(task.assignee, old.assignee, "{case}");
        let retry = (case == "pair-absent").then(|| before[0].retry.clone());
        assert_eq!(project.retry, retry.flatten(), "{case}");
        assert_eq!(project.leases, 0, "{case}");
    }
}

/// Project `p` of a database, which is all that an export archive holds.
async fn held_p(database: &Path, blobs: &Path) -> Held {
    let temp = tempfile::tempdir().unwrap();
    let copy = temp.path().join("reopened");
    let data = Arc::new(acquire(&copy));
    fs::copy(database, data.database_path()).unwrap();
    fs::set_permissions(data.database_path(), PermissionsExt::from_mode(0o600)).unwrap();
    copy_tree(&blobs.join("sha256"), &copy.join("blobs/sha256"));
    let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
    let held = storage
        .transaction(caller("p"), Lane::Maintenance, |u| {
            let get = |kind, id| u.get(kind, id).map(|r| r.unwrap());
            Ok(Held {
                run: get(EntityKind::Run, "run_test1")?,
                task: get(EntityKind::Task, "tsk_test1")?,
                agent: get(EntityKind::Agent, "agt_test1")?,
                retry: u.get_retry("tsk_test1")?,
                leases: u.list_leases()?.len(),
            })
        })
        .await
        .unwrap();
    storage.close().await.unwrap();
    held
}

/// #1591: a real export of a marked run, unpacked and staged as its import
/// stages it, closes the run as a restore does.
#[tokio::test]
async fn an_exported_merge_warning_is_kept_by_the_import_and_frees_no_task() {
    use crate::data_dir::backup::restore::manifest::archive::unpack::unpack;

    const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";
    let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
    for case in ["by-id", "by-name", "alias", "absent", "pair-absent"] {
        let marked = warning.clone();
        let arrange = transfer_case(case);
        let mut fixture = Fixture::adjusted("p", move |u| {
            arrange(u)?;
            let row = u.get(EntityKind::Run, "run_test1")?.expect("the run");
            let Entity::Run(mut run) = row.entity else {
                panic!("expected run");
            };
            run.error = Some(marked);
            u.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await;
        let blobs = fixture.root().join("blobs");
        let before = held_p(&fixture.backup.join("orch.db"), &blobs).await;

        let out = fixture.temp.path().join("out");
        let workspaces = fixture.temp.path().join("workspaces");
        fs::create_dir(&out).unwrap();
        fs::create_dir(&workspaces).unwrap();
        let storage = SqliteStorage::open(fixture.data.clone(), StorageOptions::default()).unwrap();
        storage
            .export_to(
                caller("p"),
                &DeletionExclusion::default(),
                GENERATION,
                &ConfinedDir::open(&workspaces).unwrap(),
                &out.join("export.tar"),
                |_| Ok(()),
            )
            .expect(case);
        storage.close().await.unwrap();

        let unpacked_at = fixture.temp.path().join("unpacked");
        let parent = ConfinedDir::create(&unpacked_at).unwrap();
        let source = ConfinedDir::open(&out).unwrap();
        let unpacked = unpack(
            &source,
            "export.tar".as_ref(),
            &parent,
            "archive",
            u64::MAX,
            0,
        )
        .expect(case);
        fixture.backup = unpacked_at.join("archive");
        fixture.schema = unpacked.manifest.schema_version as usize;
        fixture.files = unpacked
            .manifest
            .files
            .iter()
            .map(|row| (row.name.clone(), row.size, row.sha256.clone()))
            .collect();

        let staged = fixture
            .run_with(
                |pre| pre.project_directory = Some("/synthetic/imported project"),
                SCRATCH,
                &mut |_, _| Ok(()),
            )
            .expect(case);
        let restored = fixture.root().join(&staged.directory);
        let project = held_p(&restored.join("orch.db"), &restored.join("blobs")).await;
        let Entity::Run(run) = &project.run.entity else {
            panic!("expected run");
        };
        assert_eq!(run.status, RunStatus::Cancelled, "{case}");
        assert_eq!(run.error.as_deref(), Some(warning.as_str()), "{case}");
        let (Entity::Task(task), Entity::Task(old)) = (&project.task.entity, &before.task.entity)
        else {
            panic!("expected task");
        };
        let expected = if case == "pair-absent" {
            old.status
        } else {
            TaskStatus::Cancelled
        };
        assert_eq!(task.status, expected, "{case}");
        assert_eq!(task.assignee, old.assignee, "{case}");
        let retry = (case == "pair-absent").then(|| before.retry.clone());
        assert_eq!(project.retry, retry.flatten(), "{case}");
        assert_eq!(project.leases, 0, "{case}");
    }
}

/// A peer's worker has a reservation and no agent row: take the leased agent's
/// row away from a database, as `a_leased_agent_without_a_row_keeps_the_cancellation`
/// does from a backup.
const WITHOUT_THE_LEASED_AGENT: &str = "
    INSERT INTO restart_sessions(identity,lineage,previous)
        SELECT lower(hex(randomblob(16))),value,NULL
        FROM daemon_config WHERE key='lineage';
    INSERT INTO restart_head(singleton,session)
        SELECT 1,max(sequence) FROM restart_sessions;
    INSERT INTO peer_reservations(project_id,task_id,agent_id,run_id,lineage,epoch,
            expires_at,session,controller_id,alias,execution_key,state)
        SELECT project_id,task_id,agent_id,run_id,lineage,epoch,expires_at,
            (SELECT session FROM restart_head),'controller','alias','key','uncertain'
        FROM leases WHERE project_id='p';
    DELETE FROM agents WHERE project_id='p' AND id='agt_test1';";

/// Project `p`'s run, task, queue, leases and the leased agent's row.
const MARKED_LEFT: &str = "SELECT
    (SELECT status FROM runs WHERE project_id='p') || '/' ||
    (SELECT status FROM tasks WHERE project_id='p') || '/' ||
    (SELECT count(*) FROM retry_queue WHERE project_id='p') || '/' ||
    (SELECT count(*) FROM leases WHERE project_id='p') || '/' ||
    (SELECT count(*) FROM agents WHERE project_id='p' AND id='agt_test1')";

/// The stored warning and assignee of project `p`, read through the port from a
/// copy of `database`.
async fn error_and_assignee(database: &Path, blobs: &Path) -> (Option<String>, Option<String>) {
    let temp = tempfile::tempdir().expect("a temporary directory");
    let copy = temp.path().join("reopened");
    let data = Arc::new(acquire(&copy));
    fs::copy(database, data.database_path()).expect("copy the database");
    fs::set_permissions(data.database_path(), PermissionsExt::from_mode(0o600))
        .expect("restrict the copy");
    copy_tree(&blobs.join("sha256"), &copy.join("blobs/sha256"));
    let storage = SqliteStorage::open(data, StorageOptions::default()).expect("open storage");
    let view = storage.read(caller("p")).await.expect("read storage");
    let Some(Record {
        entity: Entity::Run(run),
        ..
    }) = view
        .get(EntityKind::Run, "run_test1")
        .await
        .expect("read the row")
    else {
        panic!("expected run");
    };
    let Some(Record {
        entity: Entity::Task(task),
        ..
    }) = view
        .get(EntityKind::Task, "tsk_test1")
        .await
        .expect("read the row")
    else {
        panic!("expected task");
    };
    drop(view);
    storage.close().await.expect("close storage");
    (run.error, task.assignee)
}

/// Arrange `case` with a merge warning on its Running run.
async fn marked(case: &'static str, warning: String) -> Fixture {
    let arrange = transfer_case(case);
    Fixture::adjusted("p", move |u| {
        arrange(u)?;
        let row = u.get(EntityKind::Run, "run_test1")?.expect("the run");
        let Entity::Run(mut run) = row.entity else {
            panic!("expected run");
        };
        run.error = Some(warning);
        u.update(Entity::Run(run), row.revision)?;
        Ok(())
    })
    .await
}

/// #1591 with R100: a transfer and no transfer, and no row for the leased
/// agent. The run is closed with its warning, the task is cancelled with its
/// assignee and no retry, and no agent row appears.
#[tokio::test]
async fn restore_keeps_a_running_warning_without_the_leased_agent_row() {
    let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
    for case in ["by-id", "by-name", "alias", "absent"] {
        let mut fixture = marked(case, warning.clone()).await;
        fixture.tamper(WITHOUT_THE_LEASED_AGENT);
        let database = fixture.backup.join("orch.db");
        assert_eq!(
            text(&database, MARKED_LEFT),
            "running/in_progress/1/1/0",
            "{case}: the backup"
        );
        let blobs = fixture.root().join("blobs");
        let (_, assignee) = error_and_assignee(&database, &blobs).await;
        let staged = fixture.run().expect(case);
        let restored = fixture.root().join(&staged.directory).join("orch.db");
        assert_eq!(
            text(&restored, MARKED_LEFT),
            "cancelled/cancelled/0/0/0",
            "{case}"
        );
        assert_eq!(
            error_and_assignee(&restored, &blobs).await,
            (Some(warning.clone()), assignee),
            "{case}"
        );
    }
}

/// The same through a real export of the marked run and its import.
#[tokio::test]
async fn export_import_keeps_a_running_warning_without_the_leased_agent_row() {
    use crate::data_dir::backup::restore::manifest::archive::unpack::unpack;

    const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";
    let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
    for case in ["by-id", "by-name", "alias", "absent"] {
        let mut fixture = marked(case, warning.clone()).await;
        let live = fixture.data.database_path();
        let conn = Connection::open(&live).expect("open the database");
        conn.execute_batch(WITHOUT_THE_LEASED_AGENT)
            .expect("edit the database");
        conn.close().expect("close the database");
        assert_eq!(
            text(&live, MARKED_LEFT),
            "running/in_progress/1/1/0",
            "{case}: the source"
        );
        let blobs = fixture.root().join("blobs");
        let (_, assignee) = error_and_assignee(&fixture.backup.join("orch.db"), &blobs).await;

        let out = fixture.temp.path().join("out");
        let workspaces = fixture.temp.path().join("workspaces");
        fs::create_dir(&out).expect("create the directory");
        fs::create_dir(&workspaces).expect("create the directory");
        let storage = SqliteStorage::open(fixture.data.clone(), StorageOptions::default())
            .expect("open storage");
        storage
            .export_to(
                caller("p"),
                &DeletionExclusion::default(),
                GENERATION,
                &ConfinedDir::open(&workspaces).expect("open the confined directory"),
                &out.join("export.tar"),
                |_| Ok(()),
            )
            .expect(case);
        storage.close().await.expect("close storage");

        let unpacked_at = fixture.temp.path().join("unpacked");
        let parent = ConfinedDir::create(&unpacked_at).expect("open the confined directory");
        let source = ConfinedDir::open(&out).expect("open the confined directory");
        let unpacked = unpack(
            &source,
            "export.tar".as_ref(),
            &parent,
            "archive",
            u64::MAX,
            0,
        )
        .expect(case);
        fixture.backup = unpacked_at.join("archive");
        fixture.schema = unpacked.manifest.schema_version as usize;
        fixture.files = unpacked
            .manifest
            .files
            .iter()
            .map(|row| (row.name.clone(), row.size, row.sha256.clone()))
            .collect();

        let staged = fixture
            .run_with(
                |pre| pre.project_directory = Some("/synthetic/imported project"),
                SCRATCH,
                &mut |_, _| Ok(()),
            )
            .expect(case);
        let restored = fixture.root().join(&staged.directory).join("orch.db");
        assert_eq!(
            text(&restored, MARKED_LEFT),
            "cancelled/cancelled/0/0/0",
            "{case}"
        );
        let staging = fixture.root().join(&staged.directory);
        assert_eq!(
            error_and_assignee(&restored, &staging.join("blobs")).await,
            (Some(warning.clone()), assignee),
            "{case}"
        );
    }
}

/// E877: a restore deletes every binding and closes every reservation. The
/// runs of a remote stay named, whether they were open or closed in the
/// backup.
#[tokio::test]
async fn a_restore_keeps_the_runs_of_a_remote_on_record() {
    const OPEN: &str = "
        INSERT INTO restart_sessions(identity,lineage,previous)
            SELECT lower(hex(randomblob(16))),value,NULL
            FROM daemon_config WHERE key='lineage';
        INSERT INTO restart_head(singleton,session)
            SELECT 1,max(sequence) FROM restart_sessions;
        INSERT INTO peer_reservations(project_id,task_id,agent_id,run_id,lineage,epoch,
                expires_at,session,controller_id,alias,execution_key,state)
            SELECT project_id,task_id,agent_id,run_id,lineage,epoch,expires_at,
                (SELECT session FROM restart_head),'controller','alias','key','uncertain'
            FROM leases WHERE project_id='p';";
    const CLOSED: &str = "
        UPDATE peer_reservations SET state='closed';
        UPDATE runs SET status='cancelled' WHERE project_id='p';
        DELETE FROM leases WHERE project_id='p';";
    for closed_before_the_backup in [false, true] {
        let mut fixture = Fixture::adjusted("p", transfer_case("pair-absent")).await;
        fixture.tamper(OPEN);
        if closed_before_the_backup {
            fixture.tamper(CLOSED);
        }
        let backup = fixture.backup.join("orch.db");
        let run = text(&backup, "SELECT run_id FROM peer_reservations");
        let staged = fixture.run().expect("restore");
        let restored = fixture.root().join(&staged.directory).join("orch.db");
        assert_eq!(
            text(&restored, "SELECT count(*) || '' FROM restart_bindings"),
            "0"
        );
        let mut connection = rusqlite::Connection::open(&restored).expect("the staged database");
        let tx = connection.transaction().expect("read the staged database");
        assert_eq!(
            crate::sqlite::leases::reservation::alias_runs(&tx, &caller("p"), "alias")
                .expect("read the alias history"),
            [orch_core::store::leases::restart::AliasRun { run, open: false }],
            "closed before the backup: {closed_before_the_backup}"
        );
    }
}
