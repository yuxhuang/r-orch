//! Synthetic exports and destinations only. The archive is written by the
//! product's export path; nothing here starts a daemon.
use super::*;
use orch_core::store::{Caller, Principal};
use orch_infra::data_dir::confined::ConfinedDir;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    ConnectionRole, DeletionExclusion, SqliteStorage, StorageOptions, Synchronous, open_connection,
};
use std::collections::BTreeMap;
use std::fs;
use std::os::unix::fs::DirBuilderExt;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};

const PROJECT: &str = "synthetic";

struct Fixture {
    temp: tempfile::TempDir,
    archive: PathBuf,
}

fn holder(kind: LockKind) -> Holder {
    Holder {
        kind,
        pid: std::process::id(),
        started_at: "2027-01-02T00:00:00Z".into(),
        binary_version: "test".into(),
        executable: "synthetic".into(),
    }
}

fn private_directory(path: &Path) {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .expect("create a private synthetic directory");
}

impl Fixture {
    /// An exported project, and an empty destination whose data directory has
    /// its lock file and no database.
    async fn new() -> Self {
        let temp = tempfile::tempdir().expect("an invented project");
        for name in ["home", "project", "project/.orchestry", "out"] {
            private_directory(&temp.path().join(name));
        }
        fs::write(
            temp.path().join("project/.orchestry/.daemon-owner.lock"),
            b"",
        )
        .expect("the 1.0 lock file");
        drop(
            DataDir::acquire(&temp.path().join("data"), &holder(LockKind::Daemon))
                .expect("a database-free destination"),
        );
        let archive = temp.path().join("out/export.tar");
        export(temp.path(), &archive).await;
        Self { temp, archive }
    }

    fn path(&self, name: &str) -> PathBuf {
        self.temp.path().join(name)
    }

    fn request(&self, yes: bool) -> ArchiveImportRequest {
        ArchiveImportRequest {
            archive: self.archive.clone(),
            place: OfflinePlace {
                project: self.path("project"),
                data_home: self.path("home"),
                data_dir: Some(self.path("data")),
                tmp_dir: self.path("out"),
                socket: None,
            },
            yes,
            assume_stopped: Vec::new(),
        }
    }

    /// Everything but the lock files' holder bytes, which every session rewrites.
    fn snapshot(&self) -> BTreeMap<PathBuf, Option<Vec<u8>>> {
        fn walk(root: &Path, at: &Path, found: &mut BTreeMap<PathBuf, Option<Vec<u8>>>) {
            for entry in fs::read_dir(at).expect("read an invented directory") {
                let path = entry.expect("read an invented entry").path();
                let relative = path.strip_prefix(root).expect("a fixture path").to_owned();
                let kind = fs::symlink_metadata(&path).expect("fixture metadata");
                if kind.is_dir() {
                    found.insert(relative, None);
                    walk(root, &path, found);
                } else if path.file_name().is_some_and(|name| name == "orch.lock") {
                    found.insert(relative, None);
                } else {
                    let bytes = kind
                        .is_file()
                        .then(|| fs::read(&path).expect("fixture bytes"));
                    found.insert(relative, bytes);
                }
            }
        }
        let mut tree = BTreeMap::new();
        walk(self.temp.path(), self.temp.path(), &mut tree);
        tree
    }

    async fn import(&self, request: ArchiveImportRequest, answer: bool) -> (ImportOutcome, u32) {
        run(request, Arc::new(AtomicBool::new(false)), move |_| answer).await
    }
}

/// `answer` is asked at the question only; the second value counts the questions.
async fn run(
    request: ArchiveImportRequest,
    cancel: Arc<AtomicBool>,
    answer: impl Fn(&AtomicBool) -> bool + Send + 'static,
) -> (ImportOutcome, u32) {
    tokio::task::spawn_blocking(move || {
        let mut asked = 0;
        let outcome = import_archive_stopped(
            request,
            &mut |preview| {
                Ok(match preview {
                    RestorePreview::Question => {
                        asked += 1;
                        answer(&cancel)
                    }
                    _ => true,
                })
            },
            &cancel,
        );
        (outcome, asked)
    })
    .await
    .expect("the import returned")
}

async fn export(root: &Path, to: &Path) {
    let source = tempfile::tempdir_in(root).expect("a private source root");
    let data = Arc::new(
        DataDir::acquire(&source.path().join("data"), &holder(LockKind::Daemon))
            .expect("the source data directory"),
    );
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
        .expect("the source database opens");
    open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
        .expect("a fixture writer")
        .execute(
            "INSERT INTO projects VALUES (?1,?1,'synthetic','active',0,1)",
            [PROJECT],
        )
        .expect("the project row");
    orch_infra::sqlite::test_support::seed_backup_generation(
        &source,
        &data,
        "Ab_-0Ab_-0Ab_-0Ab_-0z",
    )
    .expect("the never-restored generation");
    let workspaces = root.to_path_buf();
    let to = to.to_owned();
    let writer = storage.clone();
    tokio::task::spawn_blocking(move || {
        writer.export_current_generation(
            Caller {
                principal: Principal::Owner {
                    identity: "synthetic".into(),
                },
                project: PROJECT.into(),
            },
            &DeletionExclusion::default(),
            move || ConfinedDir::open(&workspaces).map_err(std::io::Error::other),
            &to,
            |_| Ok(()),
        )
    })
    .await
    .expect("the export returned")
    .expect("the synthetic project exports");
    storage.close().await.expect("the source closes");
}

#[tokio::test]
async fn an_accepted_question_installs_the_archive_once() {
    let fixture = Fixture::new().await;
    let (outcome, asked) = fixture.import(fixture.request(false), true).await;
    assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
    assert_eq!(asked, 1);
    assert!(!outcome.unfinished);
    assert!(!outcome.procedural_exclusion);
    assert!(fixture.path("data/orch.db").is_file());
    assert_eq!(
        fs::read(fixture.path("project/.orch-project")).expect("the pointer"),
        b"synthetic\n"
    );
}

#[tokio::test]
async fn a_declined_question_installs_nothing() {
    let fixture = Fixture::new().await;
    let before = fixture.snapshot();
    let (outcome, asked) = fixture.import(fixture.request(false), false).await;
    assert_ne!(outcome.exit_code, 0);
    assert_eq!(asked, 1);
    assert!(!outcome.unfinished);
    assert_eq!(fixture.snapshot(), before);
}

#[tokio::test]
async fn a_live_listener_is_refused_with_the_lock_status_before_any_write() {
    let fixture = Fixture::new().await;
    let socket = fixture.path("out/live.sock");
    let _listener = std::os::unix::net::UnixListener::bind(&socket).expect("a synthetic listener");
    let before = fixture.snapshot();
    let mut request = fixture.request(true);
    request.place.socket = Some(socket);
    let (outcome, asked) = fixture.import(request, true).await;
    assert_eq!(outcome.exit_code, 4, "{}", outcome.detail);
    assert_eq!(asked, 0);
    assert_eq!(fixture.snapshot(), before);
}

#[tokio::test]
async fn a_missing_1_0_lock_file_is_reported_as_procedural_exclusion() {
    let fixture = Fixture::new().await;
    fs::remove_file(fixture.path("project/.orchestry/.daemon-owner.lock")).expect("no lock file");
    let (outcome, _) = fixture.import(fixture.request(true), true).await;
    assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
    assert!(outcome.procedural_exclusion);
    assert!(
        !fixture
            .path("project/.orchestry/.daemon-owner.lock")
            .exists()
    );
}

#[tokio::test]
async fn cancellation_before_and_at_the_question_publishes_nothing() {
    let fixture = Fixture::new().await;
    let before = fixture.snapshot();
    let (outcome, asked) = run(
        fixture.request(false),
        Arc::new(AtomicBool::new(true)),
        |_| true,
    )
    .await;
    assert_eq!((outcome.exit_code, asked), (2, 0), "{}", outcome.detail);
    assert_eq!(fixture.snapshot(), before);

    // The signal arrives while the question stands, and the answer is yes.
    let (outcome, asked) = run(
        fixture.request(false),
        Arc::new(AtomicBool::new(false)),
        |cancel| {
            cancel.store(true, Ordering::Relaxed);
            true
        },
    )
    .await;
    assert_eq!((outcome.exit_code, asked), (1, 1), "{}", outcome.detail);
    assert!(!outcome.unfinished);
    assert_eq!(fixture.snapshot(), before);
}

#[tokio::test]
async fn a_standing_marker_is_left_for_restore_recovery() {
    let fixture = Fixture::new().await;
    fs::write(fixture.path("data/restore-in-progress"), b"standing").expect("a standing marker");
    let before = fixture.snapshot();
    let (outcome, asked) = fixture.import(fixture.request(true), true).await;
    assert_ne!(outcome.exit_code, 0);
    assert!(outcome.unfinished);
    assert_eq!(asked, 0);
    for command in ["orch db restore --continue", "orch db restore --abandon"] {
        assert!(outcome.detail.contains(command), "{}", outcome.detail);
    }
    assert_eq!(fixture.snapshot(), before);
}

#[tokio::test]
async fn an_unresolved_or_relative_destination_is_refused_without_a_write() {
    let fixture = Fixture::new().await;
    let before = fixture.snapshot();
    let mut unresolved = fixture.request(true);
    unresolved.place.data_dir = None;
    let mut relative_dir = fixture.request(true);
    relative_dir.place.data_dir = Some("data".into());
    let mut relative_home = fixture.request(true);
    relative_home.place.data_home = "home".into();
    for request in [unresolved, relative_dir, relative_home] {
        let (outcome, asked) = fixture.import(request, true).await;
        assert_eq!((outcome.exit_code, asked), (2, 0), "{}", outcome.detail);
    }
    assert_eq!(fixture.snapshot(), before);
}

#[tokio::test]
async fn a_refusal_after_discovery_leaves_the_pointer_and_record_access_times() {
    use std::time::{Duration, SystemTime};
    let fixture = Fixture::new().await;
    let pointer = fixture.path("project/.orch-project");
    fs::write(&pointer, format!("{PROJECT}\n")).expect("the pointer");
    orch_infra::data_dir::paths::write_project_record(
        &fixture.path("home"),
        PROJECT,
        &fixture.path("data"),
    )
    .expect("the project record");
    let mut records = fs::read_dir(fixture.path("home/projects")).expect("the records");
    let record = records
        .next()
        .expect("one record")
        .expect("its entry")
        .path();
    let socket = fixture.path("out/live.sock");
    let _listener = std::os::unix::net::UnixListener::bind(&socket).expect("a synthetic listener");
    let mut request = fixture.request(true);
    request.place.data_dir = None;
    request.place.socket = Some(socket);

    // Older than the modification time, so that any ordinary read moves it.
    let stale = SystemTime::UNIX_EPOCH + Duration::from_secs(1_000_000);
    for path in [&pointer, &record] {
        fs::File::options()
            .write(true)
            .open(path)
            .and_then(|file| file.set_times(fs::FileTimes::new().set_accessed(stale)))
            .expect("set a stale access time");
    }
    let (outcome, asked) = fixture.import(request, true).await;
    // The listener is looked for after discovery chose the destination.
    assert_eq!((outcome.exit_code, asked), (4, 0), "{}", outcome.detail);
    for path in [&pointer, &record] {
        let accessed = fs::metadata(path)
            .and_then(|m| m.accessed())
            .expect("times");
        assert_eq!(accessed, stale, "{}", path.display());
    }
}

#[tokio::test]
async fn a_source_that_is_not_an_archive_never_falls_back_to_the_directory_import() {
    let fixture = Fixture::new().await;
    // A 1.0 project directory offered to the archive route.
    let before = fixture.snapshot();
    let mut request = fixture.request(true);
    request.archive = fixture.path("project");
    let (outcome, asked) = fixture.import(request, true).await;
    assert_ne!(outcome.exit_code, 0);
    assert_eq!((asked, outcome.imported), (0, 0));
    assert_eq!(outcome.report_json, "null");
    assert_eq!(fixture.snapshot(), before);
}
