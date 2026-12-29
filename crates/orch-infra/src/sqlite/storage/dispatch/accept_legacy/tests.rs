use std::{
    fs,
    path::Path,
    sync::atomic::{AtomicBool, AtomicUsize, Ordering},
};

use orch_core::store::Principal;
use sha2::{Digest, Sha256};

use super::*;
use crate::import::preflight::{changed_legacy_files, set_observe_entry_hook};
use crate::sqlite::storage::tests::without_admission_expiry;

fn owner() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "synthetic".into(),
        },
    }
}

fn fact(path: &str, bytes: &[u8]) -> LegacyFile {
    LegacyFile {
        path: path.into(),
        size: bytes.len() as u64,
        sha256: format!("{:x}", Sha256::digest(bytes)),
    }
}

struct Fixture {
    project: tempfile::TempDir,
    data: Arc<DataDir>,
    _data_root: tempfile::TempDir,
    baseline: Baseline,
}

impl Fixture {
    async fn new() -> Self {
        let (data_root, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        SqliteStorage::open(data.clone(), without_admission_expiry())
            .expect("initialize fixture database")
            .close()
            .await
            .expect("close initialized fixture database");
        let project = tempfile::tempdir_in(data_root.path()).expect("invented legacy project");
        fs::create_dir_all(project.path().join(".orchestry/tasks")).expect("legacy directories");
        let complete = ImportComplete {
            version: 1,
            project_id: "p".into(),
            project_dir_dev: 1,
            project_dir_ino: 2,
            completed_at: 42,
            legacy_files: vec!["state.json".into(), "tasks/_index.json".into()],
        };
        let baseline = (
            complete,
            vec![fact("state.json", b"{}"), fact("tasks/_index.json", b"[]")],
        );
        let db = rusqlite::Connection::open(data.database_path()).expect("fixture database");
        db.execute(
            "INSERT INTO daemon_config VALUES (?1,?2,1),('dispatch','on',1)
             ON CONFLICT(key) DO UPDATE SET value=excluded.value",
            (
                ImportComplete::key("p"),
                serde_json::to_string(&baseline.0).expect("encode completion"),
            ),
        )
        .expect("seed completion and dispatch");
        for file in &baseline.1 {
            db.execute(
                "INSERT INTO import_manifest VALUES ('p','legacy_file_v1',?1,?2,42)",
                (file.entity_id().expect("encode tuple"), &file.sha256),
            )
            .expect("seed recorded file");
        }
        let fixture = Self {
            project,
            _data_root: data_root,
            data,
            baseline,
        };
        fs::write(fixture.state_path(), b"{\"changed\":1}").expect("changed legacy file");
        fs::write(fixture.root().join(".orchestry/tasks/_index.json"), b"[]")
            .expect("unchanged legacy index");
        fixture
    }

    fn root(&self) -> &Path {
        self.project.path()
    }

    fn state_path(&self) -> PathBuf {
        self.root().join(".orchestry/state.json")
    }

    fn open(&self, options: StorageOptions) -> SqliteStorage {
        SqliteStorage::open(self.data.clone(), options).expect("open synthetic storage")
    }

    async fn accept(&self, storage: &SqliteStorage) -> store::Result<()> {
        storage
            .accept_legacy_change(owner(), self.root().into())
            .await
    }
}

async fn read_pair(storage: &SqliteStorage) -> (Baseline, bool) {
    storage
        .snapshot(owner())
        .await
        .expect("open storage snapshot")
        .call(|view| {
            let baseline = finished_import(view.tx, "p")?;
            let dispatch = read(view.tx)?.expect("fixture dispatch row");
            Ok((baseline, dispatch.switch.enabled))
        })
        .await
        .expect("read baseline and dispatch together")
}

#[tokio::test]
async fn acceptance_replaces_the_baseline_and_saves_off_for_the_next_start() {
    let fixture = Fixture::new().await;
    let storage = fixture.open(without_admission_expiry());
    let index = fixture.root().join(".orchestry/tasks/_index.json");
    fs::write(&index, b"[1]").expect("changed legacy index");
    let legacy = (
        fs::read(fixture.state_path()).expect("current state"),
        fs::read(&index).expect("current index"),
    );

    // The ordinary startup comparison at the storage boundary refuses these
    // inputs before acceptance. No startup or dispatch is run by this test.
    let (original, enabled) = read_pair(&storage).await;
    assert!(enabled);
    assert_eq!(
        changed_legacy_files(fixture.root(), &original.1).expect("compare original baseline"),
        ["state.json", "tasks/_index.json"]
    );

    fixture
        .accept(&storage)
        .await
        .expect("accept legacy change");
    storage.close().await.expect("close accepted storage");
    let reopened = fixture.open(without_admission_expiry());
    let (accepted, enabled) = read_pair(&reopened).await;
    assert_eq!(accepted.0, fixture.baseline.0);
    assert_eq!(
        accepted.1,
        [
            fact("state.json", &legacy.0),
            fact("tasks/_index.json", &legacy.1),
        ]
    );
    assert!(!enabled);
    assert!(
        changed_legacy_files(fixture.root(), &accepted.1)
            .expect("compare on second start without acceptance")
            .is_empty()
    );
    assert_eq!(
        fs::read(fixture.state_path()).expect("state untouched"),
        legacy.0
    );
    assert_eq!(fs::read(index).expect("index untouched"), legacy.1);
    reopened.close().await.expect("close reopened storage");
}

#[tokio::test]
async fn a_dispatch_write_failure_rolls_back_the_baseline() {
    let fixture = Fixture::new().await;
    let db = rusqlite::Connection::open(fixture.data.database_path()).expect("fixture database");
    db.execute_batch(
        "CREATE TRIGGER refuse_dispatch BEFORE UPDATE ON daemon_config
           WHEN OLD.key='dispatch'
           BEGIN SELECT RAISE(ABORT,'synthetic dispatch refusal'); END;",
    )
    .expect("arm failure after the baseline write");
    drop(db);
    let storage = fixture.open(without_admission_expiry());
    fixture
        .accept(&storage)
        .await
        .expect_err("refuse dispatch write");
    assert_eq!(read_pair(&storage).await, (fixture.baseline.clone(), true));
    storage.close().await.expect("close rolled-back storage");
}

#[tokio::test]
async fn source_drift_after_the_dispatch_update_rolls_back_both_writes() {
    let fixture = Fixture::new().await;
    let state = fixture.state_path();
    let storage = fixture.open(StorageOptions {
        writer_setup: Some(Box::new(move |connection| {
            connection
                .update_hook(Some(move |action, _: &str, table: &str, _: i64| {
                    if action == rusqlite::hooks::Action::SQLITE_UPDATE && table == "daemon_config"
                    {
                        fs::write(&state, b"{\"changed\":2}").expect("same-size commit-time drift");
                    }
                }))
                .expect("arm source drift after the dispatch write");
        })),
        ..without_admission_expiry()
    });

    let error = fixture.accept(&storage).await.expect_err("refuse drift");
    assert!(
        error
            .to_string()
            .contains("the 1.0 files changed during acceptance"),
        "{error}"
    );
    assert_eq!(read_pair(&storage).await, (fixture.baseline.clone(), true));
    storage.close().await.expect("close rolled-back storage");
}

#[tokio::test]
async fn a_missing_recorded_file_keeps_its_fact_for_when_it_reappears() {
    let fixture = Fixture::new().await;
    let index = fixture.root().join(".orchestry/tasks/_index.json");
    fs::remove_file(&index).expect("remove invented index");
    let storage = fixture.open(without_admission_expiry());
    fixture
        .accept(&storage)
        .await
        .expect("accept available legacy files");
    let (accepted, enabled) = read_pair(&storage).await;
    assert!(!enabled);
    assert_eq!(accepted.1[1], fixture.baseline.1[1]);
    fs::write(index, b"[1]").expect("recreate invented index with different bytes");
    assert_eq!(
        changed_legacy_files(fixture.root(), &accepted.1).expect("compare reappeared file"),
        ["tasks/_index.json"]
    );
    storage.close().await.expect("close storage");
}

#[tokio::test]
async fn losing_the_owned_write_answers_storage_unavailable() {
    let fixture = Fixture::new().await;
    let storage = fixture.open(StorageOptions {
        // The current-thread runtime cannot poll the child before this probe
        // aborts it. The caller still has to receive a refusal.
        daemon_operation_probe: Some(Arc::new(|task| task.abort())),
        ..without_admission_expiry()
    });

    let answer = fixture.accept(&storage).await;
    assert!(
        matches!(answer, Err(StoreError::Backend(error)) if error.to_string() == "storage_unavailable")
    );
    assert_eq!(read_pair(&storage).await, (fixture.baseline.clone(), true));
    storage.close().await.expect("close storage");
}

#[tokio::test]
async fn a_visible_successor_after_a_sync_error_is_refused() {
    let fixture = Fixture::new().await;
    let state_bytes = fs::read(fixture.state_path()).expect("read changed state");
    let fail = Arc::new(AtomicBool::new(true));
    let seen_sync = Arc::new(AtomicUsize::new(0));
    let probe_fail = fail.clone();
    let probe_sync = seen_sync.clone();
    let storage = fixture.open(StorageOptions {
        writer_commit_probe: Some(Box::new(move |tx| {
            probe_fail.swap(false, Ordering::SeqCst).then(|| {
                let level: i64 = tx
                    .pragma_query_value(None, "synchronous", |row| row.get(0))
                    .expect("read synchronous level at commit");
                probe_sync.store(level.unsigned_abs() as usize, Ordering::SeqCst);
                tx.execute_batch("COMMIT")
                    .expect("commit before the simulated sync failure");
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR_FSYNC),
                    None,
                ))
            })
        })),
        ..without_admission_expiry()
    });

    let error = fixture
        .accept(&storage)
        .await
        .expect_err("visible successor after failed sync must not report durable acceptance");
    assert!(!fail.load(Ordering::SeqCst), "commit probe did not fire");
    assert_eq!(
        seen_sync.load(Ordering::SeqCst),
        2,
        "commit must run at FULL"
    );
    assert!(
        error.to_string().contains("may have committed"),
        "refusal must disclose potential commit: {error}"
    );
    // Confirm the staged rows actually became visible (the exact case read-back accepts).
    let (stored, enabled) = read_pair(&storage).await;
    assert!(!enabled);
    assert_eq!(
        stored.1,
        [
            fact("state.json", &state_bytes),
            fixture.baseline.1[1].clone(),
        ]
    );
    storage.close().await.expect("close storage");
}

#[tokio::test]
async fn a_rolled_back_sync_error_discloses_uncertain_durability() {
    let fixture = Fixture::new().await;
    let fail = Arc::new(AtomicBool::new(true));
    let probe_fail = fail.clone();
    let storage = fixture.open(StorageOptions {
        writer_commit_probe: Some(Box::new(move |tx| {
            probe_fail.swap(false, Ordering::SeqCst).then(|| {
                tx.execute_batch("ROLLBACK")
                    .expect("roll back before the simulated sync failure");
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_IOERR_FSYNC),
                    None,
                ))
            })
        })),
        ..without_admission_expiry()
    });

    let error = fixture
        .accept(&storage)
        .await
        .expect_err("failed sync must refuse startup");
    assert!(!fail.load(Ordering::SeqCst), "commit probe did not fire");
    assert!(
        error.to_string().contains("may have committed"),
        "failed sync must not claim proven non-commit: {error}"
    );
    assert_eq!(read_pair(&storage).await, (fixture.baseline.clone(), true));
    storage.close().await.expect("close storage");
}

#[tokio::test]
async fn mid_walk_same_size_drift_on_an_earlier_file_rolls_back_both_writes() {
    let fixture = Fixture::new().await;
    let state = fixture.state_path();
    let fired = Arc::new(AtomicBool::new(false));
    let hook_fired = fired.clone();
    let storage = fixture.open(StorageOptions {
        writer_setup: Some(Box::new(move |connection| {
            let state = state.clone();
            let hook_fired = hook_fired.clone();
            connection
                .update_hook(Some(move |action, _: &str, table: &str, _: i64| {
                    if action == rusqlite::hooks::Action::SQLITE_UPDATE && table == "daemon_config"
                    {
                        let state = state.clone();
                        let hook_fired = hook_fired.clone();
                        set_observe_entry_hook(Some(Box::new(move |path| {
                            if path == "state.json" && !hook_fired.swap(true, Ordering::SeqCst) {
                                // Same length as `{"changed":1}` (13 bytes), written in place
                                // after `state.json` was hashed and before `tasks/_index.json`.
                                fs::write(&state, b"{\"changed\":2}")
                                    .expect("same-size mid-walk drift");
                            }
                        })));
                    }
                }))
                .expect("arm mid-walk drift hook on writer thread");
        })),
        ..without_admission_expiry()
    });

    let error = fixture
        .accept(&storage)
        .await
        .expect_err("mid-walk drift on an earlier file must fail acceptance");
    assert!(fired.load(Ordering::SeqCst), "mid-walk hook did not fire");
    assert!(
        error
            .to_string()
            .contains("state.json: changed while reading"),
        "{error}"
    );
    assert_eq!(read_pair(&storage).await, (fixture.baseline.clone(), true));
    storage.close().await.expect("close rolled-back storage");
}

#[tokio::test]
async fn mid_walk_appearance_of_an_earlier_absent_file_rolls_back_both_writes() {
    let fixture = Fixture::new().await;
    let state = fixture.state_path();
    let index = fixture.root().join(".orchestry/tasks/_index.json");
    fs::remove_file(&state).expect("remove earlier legacy file");
    fs::write(&index, b"[1]").expect("change later legacy index");
    let fired = Arc::new(AtomicBool::new(false));
    let hook_fired = fired.clone();
    let storage = fixture.open(StorageOptions {
        writer_setup: Some(Box::new(move |connection| {
            let state = state.clone();
            let hook_fired = hook_fired.clone();
            connection
                .update_hook(Some(move |action, _: &str, table: &str, _: i64| {
                    if action == rusqlite::hooks::Action::SQLITE_UPDATE && table == "daemon_config"
                    {
                        let state = state.clone();
                        let hook_fired = hook_fired.clone();
                        set_observe_entry_hook(Some(Box::new(move |path| {
                            if path == "state.json" && !hook_fired.swap(true, Ordering::SeqCst) {
                                fs::write(&state, b"{\"late\":1}")
                                    .expect("create earlier absent file");
                            }
                        })));
                    }
                }))
                .expect("arm mid-walk appearance hook on writer thread");
        })),
        ..without_admission_expiry()
    });

    let error = fixture
        .accept(&storage)
        .await
        .expect_err("mid-walk appearance of an earlier absent file must fail acceptance");
    assert!(fired.load(Ordering::SeqCst), "mid-walk hook did not fire");
    assert!(
        error
            .to_string()
            .contains("state.json: changed while reading"),
        "{error}"
    );
    assert_eq!(read_pair(&storage).await, (fixture.baseline.clone(), true));
    storage.close().await.expect("close rolled-back storage");
}

#[tokio::test]
async fn a_busy_commit_aborts_without_retrying_on_a_stale_observation() {
    let fixture = Fixture::new().await;
    let state = fixture.state_path();
    let attempts = Arc::new(AtomicUsize::new(0));
    let busy = Arc::new(AtomicBool::new(true));
    let probe_attempts = attempts.clone();
    let probe_busy = busy.clone();
    let storage = fixture.open(StorageOptions {
        writer_commit_probe: Some(Box::new(move |_| {
            let attempt = probe_attempts.fetch_add(1, Ordering::SeqCst) + 1;
            probe_busy.swap(false, Ordering::SeqCst).then(|| {
                assert_eq!(attempt, 1);
                // Mutate the source as a concurrent writer would during a BUSY backoff.
                fs::write(&state, b"{\"changed\":9}").expect("drift across busy commit");
                Err(rusqlite::Error::SqliteFailure(
                    rusqlite::ffi::Error::new(rusqlite::ffi::SQLITE_BUSY),
                    None,
                ))
            })
        })),
        ..without_admission_expiry()
    });

    fixture
        .accept(&storage)
        .await
        .expect_err("busy commit must abort instead of retrying with a stale observation");
    assert_eq!(
        attempts.load(Ordering::SeqCst),
        1,
        "COMMIT must not retry after SQLITE_BUSY"
    );
    assert_eq!(read_pair(&storage).await, (fixture.baseline.clone(), true));

    // A subsequent clean acceptance observes the new bytes and commits durably.
    fixture
        .accept(&storage)
        .await
        .expect("fresh acceptance after aborted busy commit");
    let (accepted, enabled) = read_pair(&storage).await;
    assert!(!enabled);
    assert_eq!(
        accepted.1,
        [
            fact("state.json", b"{\"changed\":9}"),
            fixture.baseline.1[1].clone(),
        ]
    );
    storage.close().await.expect("close storage");
}
