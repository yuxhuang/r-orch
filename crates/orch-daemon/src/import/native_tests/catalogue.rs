//! The imported project's catalogue row, which backup and restore bind to.
//! Every case makes its own invented 1.0 project and starts no daemon.
use super::*;
use crate::{OfflinePlace, RestoreRequest, restore_offline};
use orch_infra::sqlite::{
    ConnectionHandle, ConnectionRole, DeletionExclusion, Synchronous, open_connection,
};
use std::os::unix::fs::{DirBuilderExt as _, PermissionsExt as _};

const NAME: &str = "Invented Catalogue";
const TITLE: &str = "invented title";
const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";

/// `project_id`, `id`, `name`, `status`, `created_at`, `revision`.
type Row = (String, String, String, String, i64, i64);

struct Invented {
    _root: tempfile::TempDir,
    source: PathBuf,
    data_home: PathBuf,
    destination: PathBuf,
    tmp_dir: PathBuf,
}

impl Invented {
    fn new(name: &str) -> Self {
        let root = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .expect("a temporary directory");
        let base = root.path().canonicalize().expect("its canonical path");
        let source = base.join("source");
        let tasks = source.join(".orchestry/tasks");
        // Restore observes listeners only below directories others cannot write.
        std::fs::DirBuilder::new()
            .recursive(true)
            .mode(0o700)
            .create(&tasks)
            .expect("the invented project");
        std::fs::write(
            source.join(".orchestry/config.yml"),
            format!("project: {{name: '{name}'}}\n"),
        )
        .expect("its settings");
        std::fs::write(
            tasks.join("invented.yml"),
            format!(
                "id: invented\ntitle: {TITLE}\ndescription: source file\nstatus: todo\n\
                 priority: 1\ncreated_at: '2025-01-01T00:00:00.000Z'\n\
                 updated_at: '2025-01-01T00:00:00.000Z'\nattempts: 0\nmax_attempts: 3\n"
            ),
        )
        .expect("its task");
        let tmp_dir = base.join("tmp");
        std::fs::create_dir(&tmp_dir).expect("a temporary directory for the tools");
        Self {
            data_home: base.join("home"),
            destination: base.join("destination"),
            source,
            tmp_dir,
            _root: root,
        }
    }

    fn request(&self, dry_run: bool, resume: bool) -> ImportRequest {
        ImportRequest {
            source: self.source.clone(),
            data_home: self.data_home.clone(),
            data_dir: Some(self.destination.clone()),
            tmp_dir: self.tmp_dir.clone(),
            socket: None,
            dry_run,
            resume,
            confirm_preapproval: false,
            assume_stopped: vec![],
            memory_limit: None,
        }
    }

    async fn import(&self, dry_run: bool, resume: bool) -> ImportOutcome {
        Box::pin(import_offline(
            self.request(dry_run, resume),
            Arc::new(AtomicBool::new(false)),
        ))
        .await
    }

    fn project(&self) -> String {
        paths::default_name(&self.source).expect("a project id")
    }

    fn data(&self) -> Arc<DataDir> {
        Arc::new(
            DataDir::acquire(
                &self.destination,
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .expect("the destination is free"),
        )
    }

    /// Work on the destination's database under its data lock.
    fn database<T>(&self, work: impl FnOnce(&ConnectionHandle<'_>) -> T) -> T {
        let data = self.data();
        let connection =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).expect("a writer");
        work(&connection)
    }

    fn execute(&self, sql: &str) {
        self.database(|connection| connection.execute_batch(sql).expect("synthetic SQL"));
    }

    fn text(&self, sql: &str) -> String {
        self.database(|connection| {
            connection
                .query_row(sql, [], |row| row.get(0))
                .expect("one synthetic value")
        })
    }

    fn catalogue(&self) -> Vec<Row> {
        self.database(|connection| {
            connection
                .prepare("SELECT project_id,id,name,status,created_at,revision FROM projects")
                .expect("the catalogue query")
                .query_map([], |row| {
                    Ok((
                        row.get(0)?,
                        row.get(1)?,
                        row.get(2)?,
                        row.get(3)?,
                        row.get(4)?,
                        row.get(5)?,
                    ))
                })
                .expect("the catalogue rows")
                .map(|row| row.expect("a catalogue row"))
                .collect()
        })
    }

    /// The one row an import of this source must leave.
    fn assert_registered(&self) -> Row {
        let rows = self.catalogue();
        assert_eq!(rows.len(), 1, "{rows:?}");
        let (project_id, id, name, status, created_at, revision) = rows[0].clone();
        assert_eq!(
            (&project_id, &id, name.as_str(), status.as_str(), revision),
            (&self.project(), &self.project(), NAME, "active", 1),
        );
        (project_id, id, name, status, created_at, revision)
    }
}

#[tokio::test]
async fn an_imported_project_is_backed_up_and_restored_with_its_name_and_content() {
    let _serial = SERIAL.lock().await;
    let invented = Invented::new(NAME);
    let dry = invented.import(true, false).await;
    assert_eq!(dry.exit_code, 0, "{}", dry.detail);
    assert!(!invented.destination.exists(), "a dry run writes nothing");
    let done = invented.import(false, false).await;
    assert_eq!(done.exit_code, 0, "{}", done.detail);

    // The product's own backup, over nothing but what the import left.
    let storage = SqliteStorage::open(invented.data(), StorageOptions::default())
        .expect("the imported database opens");
    let worker = storage.clone();
    let caller = Caller {
        project: invented.project(),
        principal: Principal::Owner {
            identity: "local_owner".into(),
        },
    };
    let backup = tokio::task::spawn_blocking(move || {
        worker.backup(caller, &DeletionExclusion::default(), GENERATION)
    })
    .await
    .expect("the backup's thread")
    .expect("a backup of the imported project");
    storage.close().await.expect("a closed storage");
    drop(storage);
    let registered = invented.assert_registered();

    invented.execute(
        "UPDATE projects SET name='changed after the backup';
         UPDATE tasks SET title='changed after the backup';",
    );
    let mut show = |_: crate::restore::RestorePreview<'_>| Ok(true);
    let restored = Box::pin(restore_offline(
        OfflinePlace {
            project: invented.source.clone(),
            data_home: invented.data_home.clone(),
            data_dir: Some(invented.destination.clone()),
            tmp_dir: invented.tmp_dir.clone(),
            socket: None,
        },
        RestoreRequest::Restore {
            backup: invented.destination.join("backups").join(backup),
            yes: true,
            stop_runs: false,
            assume_stopped: Vec::new(),
        },
        &mut show,
    ))
    .await;
    assert_eq!(restored.exit_code, 0, "{}", restored.detail);

    assert_eq!(invented.catalogue(), vec![registered]);
    assert_eq!(invented.text("SELECT title FROM tasks"), TITLE);
    assert_eq!(
        invented.text("SELECT value FROM project_config WHERE key='project.name'"),
        format!("\"{NAME}\""),
    );
}

#[tokio::test]
async fn a_blank_project_name_is_refused_before_any_write() {
    let _serial = SERIAL.lock().await;
    let invented = Invented::new("  ");
    for dry_run in [true, false] {
        let refused = invented.import(dry_run, false).await;
        assert_eq!(refused.exit_code, 2, "{}", refused.detail);
        assert!(!refused.unfinished);
        assert!(!invented.destination.exists());
        assert!(!invented.source.join(".orch-project").exists());
    }
}

#[tokio::test]
async fn the_catalogue_row_commits_only_with_the_completion() {
    let _serial = SERIAL.lock().await;
    let invented = Invented::new(NAME);
    let stopped = Box::pin(stop_after_import_rows(
        invented.request(false, false),
        Arc::new(AtomicBool::new(false)),
    ))
    .await;
    assert_ne!(stopped.exit_code, 0, "{}", stopped.detail);
    assert!(stopped.unfinished);
    assert_eq!(invented.catalogue(), Vec::<Row>::new());

    // The completion marker is written after the catalogue row.
    invented.execute(
        "CREATE TRIGGER refuse_completion BEFORE INSERT ON daemon_config
         WHEN NEW.key LIKE 'import-complete:%'
         BEGIN SELECT RAISE(ABORT,'synthetic completion fault'); END",
    );
    let failed = invented.import(false, true).await;
    assert_ne!(failed.exit_code, 0, "{}", failed.detail);
    assert!(
        failed.detail.starts_with("completion transaction"),
        "{}",
        failed.detail
    );
    assert_eq!(invented.catalogue(), Vec::<Row>::new(), "rolled back");

    let done_keys = "SELECT CAST(count(*) AS TEXT) FROM daemon_config
                     WHERE key LIKE 'import-complete:%'";
    invented.execute("DROP TRIGGER refuse_completion");
    let resumed = invented.import(false, true).await;
    assert_eq!(resumed.exit_code, 0, "{}", resumed.detail);
    assert_eq!(invented.text(done_keys), "1");
    let registered = invented.assert_registered();

    let replay = invented.import(false, true).await;
    assert_eq!(replay.exit_code, 0, "{}", replay.detail);
    assert_eq!(invented.catalogue(), vec![registered]);
}
