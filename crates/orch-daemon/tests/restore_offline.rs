//! The offline restore through the daemon crate's typed entry, on an invented
//! project in a temporary directory. No daemon runs and nothing is dispatched.
//! Linux, as the listener observation is.
#![cfg(target_os = "linux")]

use nix::fcntl::{Flock, FlockArg};
use orch_core::store::{Caller, Principal};
use orch_daemon::{OfflinePlace, RestoreOutcome, RestorePreview, RestoreRequest, restore_offline};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    ConnectionHandle, ConnectionRole, DeletionExclusion, SqliteStorage, StorageOptions,
    Synchronous, migrations::migrate, open_connection,
};
use std::fs;
use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
use std::os::unix::net::UnixListener;
use std::path::{Path, PathBuf};
use std::sync::Arc;

/// Twenty-one characters, as a stored generation is.
const GENERATION: &str = "synthetic-generation1";

fn holder() -> Holder {
    Holder {
        kind: LockKind::Restore,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    }
}

/// The mode is set again, whatever the runner's umask is.
fn set_mode(path: &Path, mode: u32) {
    fs::set_permissions(path, fs::Permissions::from_mode(mode)).expect("a fixture's mode");
}

fn private_dir(path: &Path) {
    fs::DirBuilder::new()
        .mode(0o700)
        .create(path)
        .expect("a synthetic directory");
    set_mode(path, 0o700);
}

fn write_file(path: &Path, bytes: &[u8]) {
    fs::write(path, bytes).expect("a synthetic file");
    set_mode(path, 0o600);
}

/// One project that 1.1 made, so without 1.0's lock file, with a full backup of
/// it. After the backup the live database gains one row, which a restore takes
/// away again.
struct Project {
    base: PathBuf,
    backup: PathBuf,
    _temp: tempfile::TempDir,
}

impl Project {
    async fn new() -> Self {
        Self::with(false).await
    }

    /// As [`Self::new`], with the preapproval policy on or off in what is
    /// backed up.
    async fn with(preapproved: bool) -> Self {
        let temp = tempfile::tempdir().expect("a temporary directory");
        let base = temp.path().canonicalize().expect("its canonical path");
        set_mode(&base, 0o700);
        let project = base.join("project");
        private_dir(&project);
        private_dir(&project.join(".orchestry"));
        write_file(&project.join(".orch-project"), b"p\n");

        let data_dir = base.join("data");
        let data = Arc::new(DataDir::acquire(&data_dir, &holder()).expect("a new directory"));
        let mut conn =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).expect("a writer");
        migrate(&data, &mut conn).expect("the schema");
        conn.execute(
            "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
            [],
        )
        .expect("the project row");
        conn.execute(
            "INSERT INTO daemon_config(key,value,revision) VALUES('project-directory',?1,1)",
            [project.to_str().expect("a text path")],
        )
        .expect("the recorded directory");
        if preapproved {
            conn.execute(
                "INSERT INTO project_config(project_id,key,value,position,revision)
                 VALUES('p','preapproval','true',1,1)",
                [],
            )
            .expect("the policy on");
        }
        drop(conn);

        let storage = Arc::new(
            SqliteStorage::open(data.clone(), StorageOptions::default()).expect("the storage"),
        );
        let worker = storage.clone();
        let made = tokio::task::spawn_blocking(move || {
            let caller = Caller {
                project: "p".into(),
                principal: Principal::Owner {
                    identity: "local_owner".into(),
                },
            };
            worker.backup(caller, &DeletionExclusion::default(), GENERATION)
        })
        .await
        .expect("the backup's thread")
        .expect("a full backup");
        Arc::into_inner(storage)
            .expect("the only handle")
            .close()
            .await
            .expect("a closed storage");
        drop(data);

        let fixture = Self {
            backup: data_dir.join("backups").join(made),
            base,
            _temp: temp,
        };
        fixture.live(|conn| {
            conn.execute(
                "INSERT INTO daemon_config(key,value,revision) VALUES('synthetic-later','1',1)",
                [],
            )
            .expect("a later row");
        });
        fixture
    }

    fn data(&self) -> PathBuf {
        self.base.join("data")
    }

    fn legacy_lock(&self) -> PathBuf {
        self.base.join("project/.orchestry/.daemon-owner.lock")
    }

    /// The live database, opened under the data directory's lock.
    fn live<T>(&self, work: impl FnOnce(&ConnectionHandle<'_>) -> T) -> T {
        let data = DataDir::acquire(&self.data(), &holder()).expect("the data directory");
        let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a connection");
        work(&conn)
    }

    /// Whether the row written after the backup still stands.
    fn has_later_row(&self) -> bool {
        self.live(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM daemon_config WHERE key='synthetic-later')",
                [],
                |row| row.get::<_, bool>(0),
            )
            .expect("the later row")
        })
    }

    /// Whether the live database has the preapproval policy on.
    fn preapproval_on(&self) -> bool {
        self.live(|conn| {
            conn.query_row(
                "SELECT EXISTS(SELECT 1 FROM project_config
                 WHERE project_id='p' AND key='preapproval' AND value='true')",
                [],
                |row| row.get::<_, bool>(0),
            )
            .expect("the policy")
        })
    }

    fn backups(&self) -> usize {
        fs::read_dir(self.data().join("backups"))
            .expect("the backups")
            .count()
    }

    fn place(&self, socket: Option<PathBuf>) -> OfflinePlace {
        OfflinePlace {
            project: self.base.join("project"),
            data_home: self.base.join("home"),
            data_dir: Some(self.data()),
            tmp_dir: self.base.join("tmp"),
            socket,
        }
    }

    fn restore(&self, yes: bool) -> RestoreRequest {
        RestoreRequest::Restore {
            backup: self.backup.clone(),
            yes,
            stop_runs: false,
            assume_stopped: Vec::new(),
        }
    }
}

fn name(preview: &RestorePreview<'_>) -> &'static str {
    match preview {
        RestorePreview::Workspaces(_) => "workspaces",
        RestorePreview::Preapproval { .. } => "preapproval",
        RestorePreview::HeldFinishes(held) if held.is_clear() => "no held finish",
        RestorePreview::Shown => "shown",
        RestorePreview::Question => "question",
        _ => "account",
    }
}

/// One form. `answer` is given to the question, and `then` runs at each preview.
async fn run(
    place: OfflinePlace,
    request: RestoreRequest,
    answer: bool,
    then: &mut dyn FnMut(&RestorePreview<'_>),
) -> (RestoreOutcome, Vec<&'static str>) {
    let mut shown = Vec::new();
    let outcome = restore_offline(place, request, &mut |preview| {
        shown.push(name(&preview));
        then(&preview);
        Ok(answer)
    })
    .await;
    (outcome, shown)
}

#[tokio::test]
async fn a_project_made_by_1_1_is_restored_after_one_answer() {
    let project = Project::new().await;
    let (outcome, shown) = run(
        project.place(None),
        project.restore(false),
        true,
        &mut |_| {},
    )
    .await;
    assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
    assert!(outcome.lineage.is_some());
    assert!(outcome.generation.is_some());
    assert_eq!(outcome.ended_leases, Some(0));
    let replaced = outcome.pre_restore.expect("the replaced state");
    assert!(project.data().join("backups").join(replaced).is_dir());
    assert!(!project.has_later_row());
    assert_eq!(
        shown[shown.len() - 5..],
        [
            "workspaces",
            "preapproval",
            "no held finish",
            "shown",
            "question"
        ]
    );
    assert!(outcome.held_finishes.is_some_and(|held| held.is_clear()));
    assert_eq!(shown.iter().filter(|name| **name == "question").count(), 1);
    assert!(!project.legacy_lock().exists(), "no 1.0 file is made");
}

#[tokio::test]
async fn a_declined_answer_changes_nothing() {
    let project = Project::new().await;
    let backups = project.backups();
    let (outcome, shown) = run(
        project.place(None),
        project.restore(false),
        false,
        &mut |_| {},
    )
    .await;
    assert_eq!(outcome.exit_code, 1, "{}", outcome.detail);
    assert_eq!(shown.last(), Some(&"question"));
    assert!(project.has_later_row());
    assert_eq!(project.backups(), backups);
}

#[tokio::test]
async fn a_1_0_lock_file_that_appears_in_between_is_refused() {
    let project = Project::new().await;
    let backups = project.backups();
    let lock = project.legacy_lock();
    let (outcome, shown) = run(
        project.place(None),
        project.restore(true),
        false,
        &mut |preview| {
            if matches!(preview, RestorePreview::Shown) {
                write_file(&lock, b"");
            }
        },
    )
    .await;
    assert_eq!(outcome.exit_code, 1, "{}", outcome.detail);
    assert!(
        outcome.detail.contains("appeared or disappeared"),
        "{}",
        outcome.detail
    );
    assert_eq!(shown.last(), Some(&"shown"), "--yes asks nothing");
    assert!(project.has_later_row());
    assert_eq!(project.backups(), backups);
}

#[tokio::test]
async fn a_held_1_0_lock_refuses_every_form() {
    let project = Project::new().await;
    write_file(&project.legacy_lock(), b"");
    let file = fs::File::open(project.legacy_lock()).expect("1.0's lock file");
    let held = Flock::lock(file, FlockArg::LockExclusiveNonblock).expect("1.0's lock");
    for request in [
        project.restore(true),
        RestoreRequest::Continue,
        RestoreRequest::Abandon,
    ] {
        let (outcome, shown) = run(project.place(None), request, true, &mut |_| {}).await;
        assert_eq!(outcome.exit_code, 4, "{}", outcome.detail);
        assert!(shown.is_empty());
    }
    drop(held);
    assert!(project.has_later_row());
}

#[tokio::test]
async fn a_live_listener_refuses_and_a_stale_socket_stays() {
    let project = Project::new().await;
    let socket = project.base.join("s.sock");
    let listener = UnixListener::bind(&socket).expect("a synthetic listener");
    let (outcome, shown) = run(
        project.place(Some(socket.clone())),
        project.restore(true),
        true,
        &mut |_| {},
    )
    .await;
    assert_eq!(outcome.exit_code, 4, "{}", outcome.detail);
    assert!(shown.is_empty());
    listener.set_nonblocking(true).expect("a polling listener");
    listener.accept().expect("the listener was reached");
    assert!(project.has_later_row());

    // The same name with nobody behind it.
    drop(listener);
    let (outcome, _) = run(
        project.place(Some(socket.clone())),
        project.restore(true),
        true,
        &mut |_| {},
    )
    .await;
    assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
    assert!(socket.exists(), "a stale socket is left");
    assert!(!project.has_later_row());
}

#[tokio::test]
async fn a_standing_marker_refuses_a_fresh_restore() {
    let project = Project::new().await;
    let marker = project.data().join("restore-in-progress");
    write_file(&marker, b"synthetic");
    let (outcome, shown) = run(
        project.place(None),
        project.restore(true),
        true,
        &mut |_| {},
    )
    .await;
    assert_eq!(outcome.exit_code, 1, "{}", outcome.detail);
    assert!(
        outcome.detail.contains("orch db restore --continue"),
        "{}",
        outcome.detail
    );
    assert!(shown.is_empty());
    assert_eq!(fs::read(&marker).expect("the marker"), b"synthetic");
}

#[tokio::test]
async fn a_project_without_a_state_directory_is_restored_and_gets_none() {
    let project = Project::new().await;
    let state = project.base.join("project/.orchestry");
    fs::remove_dir_all(&state).expect("no state directory");
    for request in [RestoreRequest::Continue, RestoreRequest::Abandon] {
        let (outcome, _) = run(project.place(None), request, true, &mut |_| {}).await;
        assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
        assert_eq!(outcome.detail, "no restore is unfinished");
    }
    let (outcome, _) = run(
        project.place(None),
        project.restore(true),
        true,
        &mut |_| {},
    )
    .await;
    assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
    assert!(!project.has_later_row());
    assert!(!state.exists(), "no state directory is made");
}

/// A live listener and a held `orch.lock` both exit 4. The listener tells
/// which came first.
#[tokio::test]
async fn a_recovery_takes_the_native_lock_before_it_asks_an_endpoint() {
    let project = Project::new().await;
    let socket = project.base.join("s.sock");
    let listener = UnixListener::bind(&socket).expect("a synthetic listener");
    listener.set_nonblocking(true).expect("a polling listener");

    let data = DataDir::acquire(&project.data(), &holder()).expect("the data directory");
    for request in [RestoreRequest::Continue, RestoreRequest::Abandon] {
        let place = project.place(Some(socket.clone()));
        let (outcome, _) = run(place, request, true, &mut |_| {}).await;
        assert_eq!(outcome.exit_code, 4, "{}", outcome.detail);
        assert!(listener.accept().is_err(), "an endpoint was asked first");
    }
    drop(data);

    for request in [RestoreRequest::Continue, RestoreRequest::Abandon] {
        let place = project.place(Some(socket.clone()));
        let (outcome, _) = run(place, request, true, &mut |_| {}).await;
        assert_eq!(outcome.exit_code, 4, "{}", outcome.detail);
        listener.accept().expect("the listener was reached");
    }
}

#[tokio::test]
async fn a_recovery_with_nothing_unfinished_changes_nothing() {
    let project = Project::new().await;
    for request in [RestoreRequest::Continue, RestoreRequest::Abandon] {
        let (outcome, shown) = run(project.place(None), request, true, &mut |_| {}).await;
        assert_eq!(outcome.exit_code, 0, "{}", outcome.detail);
        assert_eq!(outcome.detail, "no restore is unfinished");
        assert!(shown.is_empty());
    }
    assert!(project.has_later_row());
}

/// R133: a restore that would turn preapproval on names it in what the owner
/// confirms, ahead of the typed question or ahead of going on under `--yes`.
#[tokio::test]
async fn restore_names_preapproval_in_its_confirmation() {
    // (`--yes`, the typed answer, the exit status)
    for (yes, answer, exit) in [(false, true, 0), (true, false, 0), (false, false, 1)] {
        let project = Project::with(true).await;
        project.live(|conn| {
            conn.execute("DELETE FROM project_config WHERE key='preapproval'", [])
                .expect("the policy off since the backup");
        });
        assert!(!project.preapproval_on());
        let mut named = Vec::new();

        let (outcome, shown) = run(
            project.place(None),
            project.restore(yes),
            answer,
            &mut |preview| {
                if let RestorePreview::Preapproval { restored, replaced } = preview {
                    named.push((*restored, *replaced));
                }
            },
        )
        .await;

        assert_eq!(outcome.exit_code, exit, "{}", outcome.detail);
        assert_eq!(named, [(true, false)], "on after the restore, off now");
        let confirmation: &[&str] = if yes {
            &["preapproval", "no held finish", "shown"]
        } else {
            &["preapproval", "no held finish", "shown", "question"]
        };
        assert_eq!(shown[shown.len() - confirmation.len()..], *confirmation);
        assert_eq!(project.preapproval_on(), exit == 0);
    }
}
