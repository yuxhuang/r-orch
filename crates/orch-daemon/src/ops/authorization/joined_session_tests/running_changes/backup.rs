use std::io;
use std::os::unix::fs::PermissionsExt;
use std::time::Instant;

use orch_infra::data_dir::DataDirError;
use orch_infra::data_dir::confined::ConfinedDir;
use orch_infra::sqlite::test_support::{hook_next_export, seed_backup_generation};
use orch_infra::sqlite::{
    BackupRefusal, BackupRefused, DeletionExclusion, ExportBackup, ExportRefused, ExportReport,
};
use orch_proto::v3::db_export::{BackupState, DbExportArgs, DbExportResult};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

use super::super::{BOUND, seed};
use super::*;
use crate::ops::authorization::db_backup::DbBackupBinding;
use crate::ops::authorization::db_export::DbExportBinding;
use crate::ops::authorization::joined_router::copy_front;

const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";

fn project() -> (tempfile::TempDir, ServedProject) {
    let root = tempfile::tempdir().expect("an invented project");
    std::fs::create_dir(root.path().join(".orchestry")).expect("the project directory is created");
    let served = ServedProject::from_root(root.path());
    (root, served)
}

/// What of the copy pair a fixture holds before anything opens it.
#[derive(Debug, Clone, Copy)]
enum CopyPair {
    Absent,
    RowOnly,
    Complete,
}

async fn seed_generation(root: &tempfile::TempDir, project: &str, other_project: bool) {
    seed_copy_source(root, project, other_project, CopyPair::Complete).await;
}

async fn seed_copy_source(
    root: &tempfile::TempDir,
    project: &str,
    other_project: bool,
    pair: CopyPair,
) {
    let data = Arc::new(
        DataDir::acquire(&root.path().join("data"), &holder())
            .expect("the fixture directory is free"),
    );
    let storage = SqliteStorage::open(data.clone(), StorageOptions::default())
        .expect("the fixture database opens");
    // A copy is made only of a database that names its served project alone.
    for id in std::iter::once(project).chain(other_project.then_some(OTHER)) {
        // Names are unique, so each project is named by its own id.
        open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("a fixture writer opens")
            .execute(
                "INSERT INTO projects (project_id, id, name, status, created_at, revision)
                 VALUES (?1, ?1, ?1, 'active', 0, 1)",
                [id],
            )
            .expect("the invented project row is stored");
    }
    match pair {
        CopyPair::Absent => {}
        CopyPair::RowOnly => {
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("a fixture writer opens")
                .execute(
                    "INSERT INTO daemon_config (key, value, revision)
                     VALUES ('generation', ?1, 1)",
                    [GENERATION],
                )
                .expect("the generation row is stored without its file");
        }
        CopyPair::Complete => {
            seed_backup_generation(root, &data, GENERATION).expect("the generation is seeded");
        }
    }
    if other_project {
        storage
            .transaction(owner(OTHER), Lane::Entities, |unit| {
                let task = serde_json::from_value(seed_task("Other project"))
                    .expect("the literal fixture row is a valid task");
                unit.create(Entity::Task(Box::new(task)))
            })
            .await
            .expect("the other project's task is stored");
    }
    storage.close().await.expect("the seeding storage closes");
}

fn assert_row_without_file(data: &Path) {
    assert!(!data.join("generation").exists());
    assert_eq!(stored_generation(data), Some((GENERATION.to_owned(), 1)));
}

fn backups(data: &Path) -> Vec<std::path::PathBuf> {
    std::fs::read_dir(data.join("backups"))
        .expect("the backups directory is readable")
        .map(|entry| entry.expect("a backup entry is readable").path())
        .collect()
}

/// The standalone entry, over the rows that the joined runtime is built over
/// and under a storage of its own.
struct Alone {
    _root: tempfile::TempDir,
    data: std::path::PathBuf,
    caller: Caller,
    storage: SqliteStorage,
    exclusion: DeletionExclusion,
}

impl Alone {
    async fn new() -> Self {
        let (root, served) = project();
        let data = root.path().join("data");
        seed_generation(&root, &served.key, false).await;
        seed(&data, &served.key).await;
        Self {
            storage: open_storage(&data),
            caller: owner(&served.key),
            exclusion: DeletionExclusion::default(),
            data,
            _root: root,
        }
    }

    fn back_up(&self) -> Result<String, BackupRefused> {
        self.storage
            .backup(self.caller.clone(), &self.exclusion, GENERATION)
    }

    fn start_back_up(
        &self,
        stored_generation: bool,
    ) -> tokio::task::JoinHandle<Result<String, BackupRefused>> {
        let storage = self.storage.clone();
        let caller = self.caller.clone();
        let exclusion = self.exclusion.clone();
        tokio::task::spawn_blocking(move || {
            if stored_generation {
                storage.backup_current_generation(caller, &exclusion)
            } else {
                storage.backup(caller, &exclusion, GENERATION)
            }
        })
    }

    async fn close(&self) {
        self.storage
            .close()
            .await
            .expect("the standalone storage closes");
    }
}

/// What is recorded as lost on a storage whose held backup goes on.
#[derive(Debug, Clone, Copy, Default)]
enum Loss {
    #[default]
    Nothing,
    /// A fatal observation latched.
    Latch,
    /// A refusal on the memory ledger, with nothing latched.
    Memory,
}

/// What a held backup meets once it goes on.
#[derive(Debug, Clone, Copy, Default)]
struct Meets {
    loss: Loss,
    /// The step that holds it also fails by itself.
    fails: bool,
}

/// Holds the next backup over `data` at `point`. The receiver is told that the
/// call is there and, for `until_closing`, told again once the storage's close
/// has begun. The call goes on when the sender is used, and meets `meets`.
fn hold_at(
    data: &Path,
    point: &'static str,
    until_closing: bool,
    meets: Meets,
) -> (UnboundedReceiver<()>, std::sync::mpsc::Sender<()>) {
    let (told, at) = unbounded_channel();
    let (release, resume) = std::sync::mpsc::channel::<()>();
    let mut resume = Some(resume);
    hook_next_export(data, move |seen| {
        if seen.at == point
            && let Some(resume) = resume.take()
        {
            told.send(()).map_err(io::Error::other)?;
            if until_closing {
                let deadline = Instant::now() + BOUND;
                while !seen.closing() {
                    if Instant::now() >= deadline {
                        return Err(io::Error::other("no close began"));
                    }
                    std::thread::sleep(Duration::from_millis(5));
                }
                told.send(()).map_err(io::Error::other)?;
            }
            resume.recv_timeout(BOUND).map_err(io::Error::other)?;
            match meets.loss {
                Loss::Nothing => {}
                Loss::Latch => seen.lose_storage(),
                Loss::Memory => seen.exhaust_memory(),
            }
            if meets.fails {
                return Err(io::Error::other("synthetic backup step failure"));
            }
        }
        Ok(())
    })
    .expect("the next backup is hooked");
    (at, release)
}

/// One failure, one answer. The joined entry says what the standalone refusal
/// says, names what remains below its own `backups/`, and claims `not_executed`
/// only where the standalone entry left nothing. The caller pins the code.
fn assert_same_answer(
    (standalone, alone): (&BackupRefused, &Path),
    (joined, data): (&ErrorBody, &Path),
    code: ErrorCode,
) {
    let why = standalone.why.to_string();
    let (message, execution) = match &standalone.left {
        None => {
            assert!(backups(alone).is_empty());
            assert!(backups(data).is_empty());
            (why, Execution::NotExecuted)
        }
        Some(left) => {
            assert_eq!(backups(alone), [alone.join("backups").join(left)]);
            let kept = backups(data);
            assert_eq!(kept.len(), 1, "{kept:?}");
            let kept = kept[0]
                .file_name()
                .and_then(|name| name.to_str())
                .expect("a generated name");
            for name in [left.as_str(), kept] {
                assert!(name.ends_with(&format!("-g{GENERATION}")), "{name}");
            }
            (
                format!("{why}; removal of backups/{kept} is unconfirmed"),
                Execution::Unknown,
            )
        }
    };
    assert_eq!(
        (joined.code, joined.execution, joined.message.as_str()),
        (code, execution, message.as_str())
    );
}

#[test]
fn joined_backup_uses_the_fresh_generation_and_keeps_a_dropped_reply() {
    within(|| async {
        let (root, served) = project();
        let data = root.path().join("data");
        seed_copy_source(&root, &served.key, false, CopyPair::Absent).await;
        assert!(!data.join("generation").exists());
        let decoy = Paths::new(root.path())
            .task_path(TASK)
            .expect("the decoy task has a path");
        std::fs::create_dir_all(decoy.parent().expect("the decoy path has a directory"))
            .expect("the decoy directory is made");
        let decoy_bytes = seed_task("File decoy").to_string();
        std::fs::write(&decoy, &decoy_bytes).expect("the decoy task is written");
        let runtime = Box::pin(start(root.path(), &data, &served)).await;
        for kind in [
            CallerKind::Cli,
            CallerKind::Mcp,
            CallerKind::Tui,
            CallerKind::Web,
            CallerKind::Agent,
        ] {
            for mode in [
                SessionMode::Normal,
                SessionMode::AllowDestructive,
                SessionMode::ReadOnly,
            ] {
                if kind == CallerKind::Cli && mode != SessionMode::ReadOnly {
                    continue;
                }
                let requested = session(kind, mode);
                let binding = DbBackupBinding::local_owner(&requested, &served.key);
                assert_error(
                    binding
                        .run(&served.key, &requested, |_| async {
                            panic!("a refused caller reached the backup supplier")
                        })
                        .await,
                    ErrorCode::NotPermitted,
                );
            }
        }
        assert!(backups(&data).is_empty());

        let connection = session(CallerKind::Cli, SessionMode::AllowDestructive);
        let binding = DbBackupBinding::local_owner(&connection, &served.key);
        let name = binding
            .run(&served.key, &connection, |caller| runtime.back_up(caller))
            .await
            .expect("the local owner is admitted");
        let name = serde_json::to_value(name).expect("the backup name serializes");
        let name = name.as_str().expect("the backup name is a JSON string");
        let generation = std::fs::read_to_string(data.join("generation"))
            .expect("the first start publishes the generation");
        assert_eq!(generation.len(), 21);
        assert!(name.ends_with(&format!("-g{generation}")));
        assert_eq!(backups(&data), [data.join("backups").join(name)]);

        drop(runtime.back_up(owner(&served.key)));
        // Admission is synchronous, but the storage turn is taken by the
        // blocking task. First observe the abandoned copy, then wait for a
        // subsequent copy to take the same turn and settle before Stop.
        while backups(&data)
            .iter()
            .filter(|path| path.join("manifest.json").is_file())
            .count()
            < 2
        {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        loop {
            match binding
                .run(&served.key, &connection, |caller| runtime.back_up(caller))
                .await
            {
                Ok(_) => break,
                Err(error) if error.code == ErrorCode::Overloaded => {
                    assert_eq!(error.execution, Execution::NotExecuted);
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                Err(error) => panic!("unexpected backup refusal: {error:?}"),
            }
        }
        Box::pin(stop_and_reopen(runtime, &data)).await;
        let copies = backups(&data);
        assert_eq!(copies.len(), 3);
        for copy in copies {
            // The copy holds the stored task, not the file beside it.
            let database =
                std::fs::read(copy.join("orch.db")).expect("the copied database is read");
            let holds = |text: &str| {
                database
                    .windows(text.len())
                    .any(|window| window == text.as_bytes())
            };
            assert!(holds("Synthetic session task"));
            assert!(!holds("File decoy"));
            let manifest: Value = serde_json::from_slice(
                &std::fs::read(copy.join("manifest.json")).expect("the copy's manifest is read"),
            )
            .expect("the manifest is JSON");
            let files = manifest["files"].as_array().expect("the listed payloads");
            assert_eq!(files.len(), 1, "{manifest}");
            assert_eq!(files[0]["name"], "orch.db");
            assert_eq!(files[0]["size"], database.len());
        }
        assert_eq!(
            std::fs::read_to_string(decoy).expect("the decoy task is read back"),
            decoy_bytes
        );
        Box::pin(inspect(
            &data,
            owner(&served.key),
            "Synthetic session task",
            1,
        ))
        .await;
        assert_no_intents(&data, &served.key).await;
    });
}

#[test]
fn joined_backup_refuses_unproven_generation_and_a_second_project_before_copying() {
    within(|| async {
        for (missing_file, foreign, expected) in [
            (true, false, "the generation is not a stored id"),
            (false, false, "the generation is not a stored id"),
            (
                false,
                true,
                "the source does not belong to a single bound project",
            ),
        ] {
            let (root, served) = project();
            let data = root.path().join("data");
            if missing_file {
                seed_copy_source(&root, &served.key, foreign, CopyPair::RowOnly).await;
                assert_row_without_file(&data);
            } else {
                seed_generation(&root, &served.key, foreign).await;
            }
            if !missing_file && !foreign {
                std::fs::write(data.join("generation"), b"Ab_-0Ab_-0Ab_-0Ab_-0y")
                    .expect("the disagreeing generation file is written");
            }
            let decoy = Paths::new(root.path())
                .task_path(TASK)
                .expect("the decoy task has a path");
            std::fs::create_dir_all(decoy.parent().expect("the decoy path has a directory"))
                .expect("the decoy directory is made");
            let decoy_bytes = seed_task("File decoy").to_string();
            std::fs::write(&decoy, &decoy_bytes).expect("the decoy task is written");

            // Both sides meet the same stored row and file, first under a
            // storage of its own. A caller that gives its generation cannot
            // meet a missing or a disagreeing pair, so there the counterpart
            // is the storage's backup that reads the stored one.
            let storage = open_storage(&data);
            let caller = owner(&served.key);
            let exclusion = DeletionExclusion::default();
            let standalone = if foreign {
                storage.backup(caller, &exclusion, GENERATION)
            } else {
                storage.backup_current_generation(caller, &exclusion)
            }
            .expect_err("the standalone entry refuses");
            storage
                .close()
                .await
                .expect("the standalone storage closes");

            let runtime = Box::pin(start(root.path(), &data, &served)).await;
            let connection = session(CallerKind::Cli, SessionMode::Normal);
            let binding = DbBackupBinding::local_owner(&connection, &served.key);
            let error = binding
                .run(&served.key, &connection, |caller| runtime.back_up(caller))
                .await
                .expect_err("the joined entry refuses");
            assert_eq!(
                standalone.why.to_string(),
                format!("backup refused: {expected}")
            );
            assert_same_answer((&standalone, &data), (&error, &data), ErrorCode::General);
            Box::pin(stop_and_reopen(runtime, &data)).await;
            Box::pin(inspect(
                &data,
                owner(&served.key),
                "Synthetic session task",
                1,
            ))
            .await;
            if foreign {
                Box::pin(inspect(&data, owner(OTHER), "Other project", 1)).await;
            }
            assert_eq!(
                std::fs::read_to_string(decoy).expect("the decoy task is read back"),
                decoy_bytes
            );
            assert_no_intents(&data, &served.key).await;
        }
    });
}

#[test]
fn a_second_backup_is_busy_at_both_entries() {
    within(|| async {
        let alone = Box::pin(Alone::new()).await;
        let (mut at, release) = hold_at(&alone.data, "keeper ready", false, Meets::default());
        let first = alone.start_back_up(false);
        at.recv().await.expect("the standalone copy is held");
        let standalone = alone.back_up().expect_err("one copy at a time");
        assert_eq!(standalone.why, BackupRefusal::Busy);
        release.send(()).expect("the standalone copy goes on");
        first
            .await
            .expect("the standalone copy returns")
            .expect("the first backup completes");
        alone.close().await;

        let (root, served) = project();
        let data = root.path().join("data");
        seed_generation(&root, &served.key, false).await;
        let runtime = Box::pin(start(root.path(), &data, &served)).await;
        let (mut at, release) = hold_at(&data, "keeper ready", false, Meets::default());
        let first = tokio::spawn(runtime.back_up(owner(&served.key)));
        at.recv().await.expect("the joined copy is held");
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let joined = DbBackupBinding::local_owner(&connection, &served.key)
            .run(&served.key, &connection, |caller| runtime.back_up(caller))
            .await
            .expect_err("one copy at a time");
        // Nothing of the refused call is there; the held one has made nothing yet.
        assert!(backups(&data).is_empty());
        assert_eq!(
            (joined.code, joined.execution, joined.message.as_str()),
            (
                ErrorCode::Overloaded,
                Execution::NotExecuted,
                standalone.why.to_string().as_str()
            )
        );
        release.send(()).expect("the joined copy goes on");
        first
            .await
            .expect("the joined copy returns")
            .expect("the runtime keeps its reply")
            .expect("the first backup completes");
        Box::pin(stop_and_reopen(runtime, &data)).await;
        assert_no_intents(&data, &served.key).await;
    });
}

#[test]
fn a_sealed_backup_is_refused_alike_at_both_entries() {
    within(|| async {
        let alone = Box::pin(Alone::new()).await;
        alone.storage.seal_backup_export();
        let standalone = alone.back_up().expect_err("the stop has begun");
        assert_eq!(standalone.why, BackupRefusal::Sealed);

        let (root, served) = project();
        let data = root.path().join("data");
        seed_generation(&root, &served.key, false).await;
        let runtime = Box::pin(start(root.path(), &data, &served)).await;
        assert!(
            Box::pin(runtime.shutdown())
                .await
                .workspace_outstanding
                .is_empty()
        );
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let joined = DbBackupBinding::local_owner(&connection, &served.key)
            .run(&served.key, &connection, |caller| runtime.back_up(caller))
            .await
            .expect_err("the stop has begun");
        assert_same_answer(
            (&standalone, &alone.data),
            (&joined, &data),
            ErrorCode::ShuttingDown,
        );
        alone.close().await;
        Box::pin(stop_and_reopen(runtime, &data)).await;
        assert_no_intents(&data, &served.key).await;
    });
}

/// R139: a stop overtakes an admitted backup at both entries, held at
/// the same `point`, where both then meet `meets`. A recorded loss
/// outranks the stop. The joined stop stays pending and keeps the directory
/// until the copy settles, and the directory then opens again.
fn a_stop_overtakes_an_admitted_backup(point: &'static str, stored_generation: bool, meets: Meets) {
    let (why, code) = match meets.loss {
        Loss::Nothing => (BackupRefusal::Stopped, ErrorCode::ShuttingDown),
        Loss::Latch | Loss::Memory => (BackupRefusal::Unavailable, ErrorCode::StorageUnavailable),
    };
    within(move || async move {
        let alone = Box::pin(Alone::new()).await;
        let (mut at, release) = hold_at(&alone.data, point, true, meets);
        let call = alone.start_back_up(stored_generation);
        at.recv().await.expect("the standalone copy is held");
        let storage = alone.storage.clone();
        let close = tokio::spawn(async move { storage.close().await });
        at.recv().await.expect("the standalone close begins");
        release.send(()).expect("the standalone copy goes on");
        let standalone = call
            .await
            .expect("the standalone copy returns")
            .expect_err("the stop has begun");
        close
            .await
            .expect("the standalone close returns")
            .expect("the standalone storage closes");
        assert_eq!(standalone.why, why, "{meets:?} at {point}");

        let (root, served) = project();
        let data = root.path().join("data");
        seed_generation(&root, &served.key, false).await;
        let runtime = Box::pin(start(root.path(), &data, &served)).await;
        let (mut at, release) = hold_at(&data, point, true, meets);
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let binding = DbBackupBinding::local_owner(&connection, &served.key);
        // The stop consumes the runtime, so the supplier hands it back once it
        // has admitted the copy.
        let (hand_back, handed) = std::sync::mpsc::channel();
        let reply = binding.run(&served.key, &connection, move |caller| {
            let copy = runtime.back_up(caller);
            assert!(
                hand_back.send(runtime).is_ok(),
                "the test takes the runtime back"
            );
            copy
        });
        let stopping = async {
            at.recv().await.expect("the joined copy is held");
            let runtime = handed.try_recv().expect("the supplier handed it back");
            let mut stop = runtime.stop();
            tokio::select! {
                told = at.recv() => told.expect("the joined close begins"),
                _ = stop.wait() => panic!("the stop ended over a held backup"),
            }
            assert!(matches!(
                DataDir::acquire(&data, &holder()),
                Err(DataDirError::Held(_))
            ));
            release.send(()).expect("the joined copy goes on");
            let outcome = stop
                .wait()
                .await
                .as_ref()
                .expect("the joined stop succeeds");
            assert!(outcome.workspace_outstanding.is_empty());
        };
        let (joined, ()) = tokio::join!(reply, stopping);
        let joined = joined.expect_err("the stop has begun");
        assert_same_answer((&standalone, &alone.data), (&joined, &data), code);
        Box::pin(inspect(
            &data,
            owner(&served.key),
            "Synthetic session task",
            1,
        ))
        .await;
        assert_no_intents(&data, &served.key).await;
    });
}

#[test]
fn a_stop_before_the_keeper_setup_stops_the_admitted_backup_at_both_entries() {
    a_stop_overtakes_an_admitted_backup("admitted", false, Meets::default());
}

#[test]
fn a_stop_after_the_keeper_setup_stops_the_admitted_backup_at_both_entries() {
    a_stop_overtakes_an_admitted_backup("keeper ready", false, Meets::default());
}

#[test]
fn the_generation_check_answers_a_stop_and_a_loss_alike_at_both_entries() {
    // Both entries use the stored generation and fail its read after the
    // step is admitted. A hold before step admission would only test the seal.
    for loss in [Loss::Nothing, Loss::Latch, Loss::Memory] {
        a_stop_overtakes_an_admitted_backup(
            "reading the generation",
            true,
            Meets { loss, fails: true },
        );
    }
}

#[test]
fn the_keeper_setup_answers_a_stop_and_a_loss_alike_at_both_entries() {
    // With `fails`, the keeper has a failure of its own beside the close.
    for fails in [false, true] {
        for loss in [Loss::Nothing, Loss::Latch, Loss::Memory] {
            a_stop_overtakes_an_admitted_backup("opening the keeper", false, Meets { loss, fails });
        }
    }
}

#[test]
fn lost_storage_is_reported_alike_at_both_entries() {
    let lose = |data: &Path| {
        hook_next_export(data, |seen| {
            if seen.at == "keeper ready" {
                seen.lose_storage();
            }
            Ok(())
        })
        .expect("the next backup is hooked");
    };
    within(move || async move {
        let alone = Box::pin(Alone::new()).await;
        lose(&alone.data);
        let standalone = alone.back_up().expect_err("the storage is lost");
        assert_eq!(standalone.why, BackupRefusal::Unavailable);
        alone.close().await;

        let (root, served) = project();
        let data = root.path().join("data");
        seed_generation(&root, &served.key, false).await;
        let runtime = Box::pin(start(root.path(), &data, &served)).await;
        lose(&data);
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let joined = DbBackupBinding::local_owner(&connection, &served.key)
            .run(&served.key, &connection, |caller| runtime.back_up(caller))
            .await
            .expect_err("the storage is lost");
        assert_same_answer(
            (&standalone, &alone.data),
            (&joined, &data),
            ErrorCode::StorageUnavailable,
        );
    });
}

#[test]
fn an_unproven_removal_names_what_remains_at_both_entries() {
    // Fails the copy where its directory can no longer be removed.
    let keep = |data: &Path| {
        let backups = data.join("backups");
        hook_next_export(data, move |seen| {
            if seen.at != "publishing the backup" {
                return Ok(());
            }
            std::fs::set_permissions(&backups, std::fs::Permissions::from_mode(0o500))?;
            Err(io::Error::other("synthetic failure"))
        })
        .expect("the next backup is hooked");
    };
    let restore = |data: &Path| {
        std::fs::set_permissions(data.join("backups"), std::fs::Permissions::from_mode(0o700))
            .expect("the backups directory is writable again");
    };
    within(move || async move {
        let alone = Box::pin(Alone::new()).await;
        keep(&alone.data);
        let standalone = alone.back_up();
        restore(&alone.data);
        let standalone = standalone.expect_err("the copy fails");
        assert_eq!(standalone.why, BackupRefusal::Failed);
        assert!(standalone.left.is_some(), "{standalone:?}");
        alone.close().await;

        let (root, served) = project();
        let data = root.path().join("data");
        seed_generation(&root, &served.key, false).await;
        let runtime = Box::pin(start(root.path(), &data, &served)).await;
        keep(&data);
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let joined = DbBackupBinding::local_owner(&connection, &served.key)
            .run(&served.key, &connection, |caller| runtime.back_up(caller))
            .await;
        restore(&data);
        let joined = joined.expect_err("the copy fails");
        assert_same_answer(
            (&standalone, &alone.data),
            (&joined, &data),
            ErrorCode::General,
        );
        Box::pin(stop_and_reopen(runtime, &data)).await;
        assert_no_intents(&data, &served.key).await;
    });
}

// R80: the joined export beside the standalone one, over the same invented rows.

/// An invented destination directory beside the project's data directory.
fn destinations(root: &Path) -> std::path::PathBuf {
    let out = root.join("out");
    std::fs::create_dir(&out).expect("the destination directory is made");
    out
}

/// The standalone export of `alone`, on its own blocking thread. With
/// `stored_generation` it reads the stored one, as the joined entry does.
fn start_export(
    alone: &Alone,
    to: std::path::PathBuf,
    stored_generation: bool,
) -> tokio::task::JoinHandle<Result<ExportReport, ExportRefused>> {
    let storage = alone.storage.clone();
    let caller = alone.caller.clone();
    let exclusion = alone.exclusion.clone();
    let state = alone._root.path().join(".orchestry");
    tokio::task::spawn_blocking(move || {
        let workspaces = move || ConfinedDir::open(&state).map_err(io::Error::other);
        if stored_generation {
            storage.export_current_generation(caller, &exclusion, workspaces, &to, |_| Ok(()))
        } else {
            let workspaces = workspaces().expect("the project directory opens");
            storage.export_to(caller, &exclusion, GENERATION, &workspaces, &to, |_| Ok(()))
        }
    })
}

/// The admitted owner's export through the binding, to `to`, over the joined
/// owner's `export`.
async fn export_joined<F>(
    project: &str,
    to: &Path,
    export: impl FnOnce(Caller, std::path::PathBuf) -> F,
) -> Result<DbExportResult, ErrorBody>
where
    F: Future<Output = Result<Result<ExportReport, ExportRefused>, NativeReadError>>,
{
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    DbExportBinding::local_owner(&connection, project)
        .run(project, &connection, &arguments(to), export)
        .await
}

fn arguments(to: &Path) -> DbExportArgs {
    serde_json::from_value(json!({"to": to.to_str().expect("an invented UTF-8 path")}))
        .expect("an absolute destination with a file name")
}

/// As [`assert_same_answer`], for a refused export.
fn assert_same_export_answer(
    (standalone, alone): (&ExportRefused, &Path),
    (joined, data): (&ErrorBody, &Path),
    code: ErrorCode,
) {
    let why = standalone.why.to_string();
    let (message, execution) = if standalone.backup_removed {
        assert!(backups(alone).is_empty());
        assert!(backups(data).is_empty());
        (why, Execution::NotExecuted)
    } else {
        let left = standalone
            .backup_name
            .as_deref()
            .expect("the remaining directory is named");
        assert_eq!(backups(alone), [alone.join("backups").join(left)]);
        let kept = backups(data);
        assert_eq!(kept.len(), 1, "{kept:?}");
        let kept = kept[0]
            .file_name()
            .and_then(|name| name.to_str())
            .expect("a generated name");
        for name in [left, kept] {
            assert!(name.ends_with(&format!("-g{GENERATION}-export")), "{name}");
        }
        (
            format!("{why}; removal of backups/{kept} is unconfirmed"),
            Execution::Unknown,
        )
    };
    assert_eq!(
        (joined.code, joined.execution, joined.message.as_str()),
        (code, execution, message.as_str())
    );
}

#[test]
fn joined_export_settles_as_the_standalone_one_and_keeps_a_dropped_reply() {
    within(|| async {
        let alone = Box::pin(Alone::new()).await;
        let to = destinations(alone._root.path()).join("export.tar");
        let standalone = start_export(&alone, to, false)
            .await
            .expect("the standalone export returns")
            .expect("the standalone export completes");
        alone.close().await;

        let (root, served) = project();
        let data = root.path().join("data");
        seed_copy_source(&root, &served.key, false, CopyPair::Absent).await;
        assert!(!data.join("generation").exists());
        let out = destinations(root.path());
        let runtime = Box::pin(start(root.path(), &data, &served)).await;
        for (kind, mode) in [
            (CallerKind::Cli, SessionMode::ReadOnly),
            (CallerKind::Mcp, SessionMode::AllowDestructive),
            (CallerKind::Tui, SessionMode::Normal),
            (CallerKind::Web, SessionMode::Normal),
            (CallerKind::Agent, SessionMode::Normal),
        ] {
            let requested = session(kind, mode);
            assert_error(
                DbExportBinding::local_owner(&requested, &served.key)
                    .run(
                        &served.key,
                        &requested,
                        &arguments(&out.join("refused.tar")),
                        |_, _| async { panic!("a refused caller reached the export supplier") },
                    )
                    .await,
                ErrorCode::NotPermitted,
            );
        }
        assert!(backups(&data).is_empty());
        assert!(!out.join("refused.tar").exists());

        let first = out.join("first.tar");
        let result = Box::pin(export_joined(&served.key, &first, |caller, to| {
            runtime.export_archive(caller, to, |_| Ok(()))
        }))
        .await
        .expect("the local owner is admitted");
        assert_eq!(
            result.bytes,
            std::fs::metadata(&first)
                .expect("the archive is there")
                .len()
        );
        // The names, the time and the digest differ; the settlement does not.
        assert_eq!(
            matches!(standalone.backup, ExportBackup::Removed),
            matches!(result.backup, BackupState::Removed { .. })
        );

        let dropped = out.join("dropped.tar");
        drop(runtime.export_archive(owner(&served.key), dropped.clone(), |_| Ok(())));
        while !dropped.exists() {
            tokio::time::sleep(Duration::from_millis(25)).await;
        }
        // The dropped call holds the turn until it has settled.
        let next = out.join("next.tar");
        loop {
            match Box::pin(export_joined(&served.key, &next, |caller, to| {
                runtime.export_archive(caller, to, |_| Ok(()))
            }))
            .await
            {
                Ok(_) => break,
                Err(error) if error.code == ErrorCode::Overloaded => {
                    assert_eq!(error.execution, Execution::NotExecuted);
                    tokio::time::sleep(Duration::from_millis(25)).await;
                }
                Err(error) => panic!("unexpected export refusal: {error:?}"),
            }
        }
        Box::pin(stop_and_reopen(runtime, &data)).await;
        Box::pin(inspect(
            &data,
            owner(&served.key),
            "Synthetic session task",
            1,
        ))
        .await;
        assert_no_intents(&data, &served.key).await;
    });
}

#[derive(Debug, Clone, Copy)]
enum Unexportable {
    MissingGenerationFile,
    OtherGeneration,
    SecondProject,
    NameTaken,
    InsideData,
    NoParent,
}

/// Three cases to a test: each builds a joined runtime under the one bound.
fn assert_export_refused_alike(cases: [Unexportable; 3]) {
    within(move || async move {
        for case in cases {
            let (root, served) = project();
            let data = root.path().join("data");
            let foreign = matches!(case, Unexportable::SecondProject);
            if matches!(case, Unexportable::MissingGenerationFile) {
                seed_copy_source(&root, &served.key, foreign, CopyPair::RowOnly).await;
                assert_row_without_file(&data);
            } else {
                seed_generation(&root, &served.key, foreign).await;
            }
            if matches!(case, Unexportable::OtherGeneration) {
                std::fs::write(data.join("generation"), b"Ab_-0Ab_-0Ab_-0Ab_-0y")
                    .expect("the disagreeing generation file is written");
            }
            let out = destinations(root.path());
            let to = match case {
                Unexportable::InsideData => data.join("export.tar"),
                Unexportable::NoParent => out.join("absent/export.tar"),
                _ => out.join("export.tar"),
            };
            if matches!(case, Unexportable::NameTaken) {
                std::fs::write(&to, b"the owner's own file").expect("the name is taken");
            }

            // The same rows, file and destination, first under a storage of its
            // own that reads the stored generation.
            let storage = open_storage(&data);
            let state = root.path().join(".orchestry");
            let standalone = storage
                .export_current_generation(
                    owner(&served.key),
                    &DeletionExclusion::default(),
                    move || ConfinedDir::open(&state).map_err(io::Error::other),
                    &to,
                    |_| Ok(()),
                )
                .expect_err("the standalone entry refuses");
            storage
                .close()
                .await
                .expect("the standalone storage closes");

            let runtime = Box::pin(start(root.path(), &data, &served)).await;
            let error = Box::pin(export_joined(&served.key, &to, |caller, to| {
                runtime.export_archive(caller, to, |_| Ok(()))
            }))
            .await
            .expect_err("the joined entry refuses");
            let code = match case {
                Unexportable::NameTaken | Unexportable::InsideData | Unexportable::NoParent => {
                    ErrorCode::InvalidArguments
                }
                _ => ErrorCode::General,
            };
            assert_same_export_answer((&standalone, &data), (&error, &data), code);
            assert_eq!(
                to.exists(),
                matches!(case, Unexportable::NameTaken),
                "{case:?}"
            );
            Box::pin(stop_and_reopen(runtime, &data)).await;
            Box::pin(inspect(
                &data,
                owner(&served.key),
                "Synthetic session task",
                1,
            ))
            .await;
            assert_no_intents(&data, &served.key).await;
        }
    });
}

#[test]
fn joined_export_refuses_an_unproven_source_as_the_standalone_entry_does() {
    assert_export_refused_alike([
        Unexportable::MissingGenerationFile,
        Unexportable::OtherGeneration,
        Unexportable::SecondProject,
    ]);
}

#[test]
fn joined_export_refuses_a_bad_destination_as_the_standalone_entry_does() {
    assert_export_refused_alike([
        Unexportable::NameTaken,
        Unexportable::InsideData,
        Unexportable::NoParent,
    ]);
}

#[test]
fn a_backup_and_an_export_take_one_turn() {
    within(|| async {
        let (root, served) = project();
        let data = root.path().join("data");
        seed_generation(&root, &served.key, false).await;
        let out = destinations(root.path());
        let runtime = Box::pin(start(root.path(), &data, &served)).await;

        let (mut at, release) = hold_at(&data, "keeper ready", false, Meets::default());
        let held = tokio::spawn(runtime.back_up(owner(&served.key)));
        at.recv().await.expect("the joined backup is held");
        let busy = Box::pin(export_joined(
            &served.key,
            &out.join("one.tar"),
            |caller, to| runtime.export_archive(caller, to, |_| Ok(())),
        ))
        .await
        .expect_err("one copy at a time");
        assert_eq!(
            (busy.code, busy.execution, busy.message.as_str()),
            (
                ErrorCode::Overloaded,
                Execution::NotExecuted,
                "export refused: another backup or export is in progress"
            )
        );
        release.send(()).expect("the backup goes on");
        held.await
            .expect("the backup returns")
            .expect("the runtime keeps its reply")
            .expect("the backup completes");

        let (mut at, release) = hold_at(&data, "keeper ready", false, Meets::default());
        let held =
            tokio::spawn(
                runtime.export_archive(owner(&served.key), out.join("two.tar"), |_| Ok(())),
            );
        at.recv().await.expect("the joined export is held");
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let busy = DbBackupBinding::local_owner(&connection, &served.key)
            .run(&served.key, &connection, |caller| runtime.back_up(caller))
            .await
            .expect_err("one copy at a time");
        assert_eq!(
            (busy.code, busy.execution),
            (ErrorCode::Overloaded, Execution::NotExecuted)
        );
        release.send(()).expect("the export goes on");
        held.await
            .expect("the export returns")
            .expect("the runtime keeps its reply")
            .expect("the export completes");
        Box::pin(stop_and_reopen(runtime, &data)).await;
        assert_no_intents(&data, &served.key).await;
    });
}

#[test]
fn a_sealed_export_is_refused_alike_at_both_entries() {
    within(|| async {
        let alone = Box::pin(Alone::new()).await;
        let to = destinations(alone._root.path()).join("export.tar");
        alone.storage.seal_backup_export();
        let standalone = start_export(&alone, to, false)
            .await
            .expect("the standalone export returns")
            .expect_err("the stop has begun");

        let (root, served) = project();
        let data = root.path().join("data");
        seed_generation(&root, &served.key, false).await;
        let to = destinations(root.path()).join("export.tar");
        let runtime = Box::pin(start(root.path(), &data, &served)).await;
        assert!(
            Box::pin(runtime.shutdown())
                .await
                .workspace_outstanding
                .is_empty()
        );
        let joined = Box::pin(export_joined(&served.key, &to, |caller, to| {
            runtime.export_archive(caller, to, |_| Ok(()))
        }))
        .await
        .expect_err("the stop has begun");
        assert_same_export_answer(
            (&standalone, &alone.data),
            (&joined, &data),
            ErrorCode::ShuttingDown,
        );
        assert!(!to.exists());
        alone.close().await;
        Box::pin(stop_and_reopen(runtime, &data)).await;
        assert_no_intents(&data, &served.key).await;
    });
}

/// As [`a_stop_overtakes_an_admitted_backup`], for an export.
fn a_stop_overtakes_an_admitted_export(point: &'static str, meets: Meets) {
    let code = match meets.loss {
        Loss::Nothing => ErrorCode::ShuttingDown,
        Loss::Latch | Loss::Memory => ErrorCode::StorageUnavailable,
    };
    within(move || async move {
        let alone = Box::pin(Alone::new()).await;
        let to = destinations(alone._root.path()).join("export.tar");
        let (mut at, release) = hold_at(&alone.data, point, true, meets);
        let call = start_export(&alone, to, true);
        at.recv().await.expect("the standalone export is held");
        let storage = alone.storage.clone();
        let close = tokio::spawn(async move { storage.close().await });
        at.recv().await.expect("the standalone close begins");
        release.send(()).expect("the standalone export goes on");
        let standalone = call
            .await
            .expect("the standalone export returns")
            .expect_err("the stop has begun");
        close
            .await
            .expect("the standalone close returns")
            .expect("the standalone storage closes");

        let (root, served) = project();
        let data = root.path().join("data");
        seed_generation(&root, &served.key, false).await;
        let to = destinations(root.path()).join("export.tar");
        let runtime = Box::pin(start(root.path(), &data, &served)).await;
        let (mut at, release) = hold_at(&data, point, true, meets);
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let binding = DbExportBinding::local_owner(&connection, &served.key);
        let args = arguments(&to);
        // The stop consumes the runtime, so the supplier hands it back once it
        // has admitted the export.
        let (hand_back, handed) = std::sync::mpsc::channel();
        let reply = binding.run(&served.key, &connection, &args, move |caller, to| {
            let export = runtime.export_archive(caller, to, |_| Ok(()));
            assert!(
                hand_back.send(runtime).is_ok(),
                "the test takes the runtime back"
            );
            export
        });
        let stopping = async {
            at.recv().await.expect("the joined export is held");
            let runtime = handed.try_recv().expect("the supplier handed it back");
            let mut stop = runtime.stop();
            tokio::select! {
                told = at.recv() => told.expect("the joined close begins"),
                _ = stop.wait() => panic!("the stop ended over a held export"),
            }
            assert!(matches!(
                DataDir::acquire(&data, &holder()),
                Err(DataDirError::Held(_))
            ));
            release.send(()).expect("the joined export goes on");
            let outcome = stop
                .wait()
                .await
                .as_ref()
                .expect("the joined stop succeeds");
            assert!(outcome.workspace_outstanding.is_empty());
        };
        let (joined, ()) = tokio::join!(reply, stopping);
        let joined = joined.expect_err("the stop has begun");
        assert_same_export_answer((&standalone, &alone.data), (&joined, &data), code);
        assert!(!to.exists());
        Box::pin(inspect(
            &data,
            owner(&served.key),
            "Synthetic session task",
            1,
        ))
        .await;
        assert_no_intents(&data, &served.key).await;
    });
}

#[test]
fn a_stop_before_the_keeper_setup_stops_the_admitted_export_at_both_entries() {
    a_stop_overtakes_an_admitted_export("admitted", Meets::default());
}

#[test]
fn a_stop_after_the_keeper_setup_stops_the_admitted_export_at_both_entries() {
    a_stop_overtakes_an_admitted_export("keeper ready", Meets::default());
}

#[test]
fn the_export_generation_check_answers_a_stop_and_a_loss_alike_at_both_entries() {
    for loss in [Loss::Nothing, Loss::Latch, Loss::Memory] {
        a_stop_overtakes_an_admitted_export("reading the generation", Meets { loss, fails: true });
    }
}

#[test]
fn an_unproven_export_removal_names_what_remains_at_both_entries() {
    // Fails the copy where its directory can no longer be removed.
    let keep = |data: &Path| {
        let backups = data.join("backups");
        hook_next_export(data, move |seen| {
            if seen.at != "publishing the backup" {
                return Ok(());
            }
            std::fs::set_permissions(&backups, std::fs::Permissions::from_mode(0o500))?;
            Err(io::Error::other("synthetic failure"))
        })
        .expect("the next export is hooked");
    };
    let restore = |data: &Path| {
        std::fs::set_permissions(data.join("backups"), std::fs::Permissions::from_mode(0o700))
            .expect("the backups directory is writable again");
    };
    within(move || async move {
        let alone = Box::pin(Alone::new()).await;
        let to = destinations(alone._root.path()).join("export.tar");
        keep(&alone.data);
        let standalone = start_export(&alone, to, false)
            .await
            .expect("the standalone export returns");
        restore(&alone.data);
        let standalone = standalone.expect_err("the copy fails");
        assert!(!standalone.backup_removed, "{standalone:?}");
        alone.close().await;

        let (root, served) = project();
        let data = root.path().join("data");
        seed_generation(&root, &served.key, false).await;
        let to = destinations(root.path()).join("export.tar");
        let runtime = Box::pin(start(root.path(), &data, &served)).await;
        keep(&data);
        let joined = Box::pin(export_joined(&served.key, &to, |caller, to| {
            runtime.export_archive(caller, to, |_| Ok(()))
        }))
        .await;
        restore(&data);
        let joined = joined.expect_err("the copy fails");
        assert_same_export_answer(
            (&standalone, &alone.data),
            (&joined, &data),
            ErrorCode::General,
        );
        assert!(!to.exists());
        Box::pin(stop_and_reopen(runtime, &data)).await;
        assert_no_intents(&data, &served.key).await;
    });
}

#[test]
fn completed_import_leaves_generation_to_start_and_replay_preserves_it() {
    use crate::import::{ImportRequest, import_offline};
    use std::sync::atomic::AtomicBool;

    within(|| async {
        let root = tempfile::tempdir().expect("an invented import fixture");
        let source = root.path().join("source");
        std::fs::create_dir_all(source.join(".orchestry")).expect("the invented source state");
        let served = ServedProject::from_root(&source);
        let data = root.path().join("data");
        let tmp = root.path().join("import-tmp");
        std::fs::create_dir(&tmp).expect("the invented import scratch");
        let request = |resume| ImportRequest {
            source: source.clone(),
            data_home: root.path().join("import-home"),
            data_dir: Some(data.clone()),
            tmp_dir: tmp.clone(),
            socket: None,
            dry_run: false,
            resume,
            confirm_preapproval: false,
            assume_stopped: vec![],
            memory_limit: None,
        };
        let done = Box::pin(import_offline(
            request(false),
            Arc::new(AtomicBool::new(false)),
        ))
        .await;
        assert_eq!(done.exit_code, 0, "{}", done.detail);
        let before = stored_generation(&data);
        assert_eq!(before, None);
        assert!(!data.join("generation").exists());

        let runtime = Box::pin(start(&source, &data, &served)).await;
        let id = std::fs::read_to_string(data.join("generation"))
            .expect("start publishes the copy generation");
        Box::pin(stop_and_reopen(runtime, &data)).await;
        assert_eq!(stored_generation(&data), Some((id.clone(), 1)));

        let replay = Box::pin(import_offline(
            request(true),
            Arc::new(AtomicBool::new(false)),
        ))
        .await;
        assert_eq!(
            (replay.exit_code, replay.detail.as_str()),
            (0, "import already complete")
        );
        assert_eq!(stored_generation(&data), Some((id.clone(), 1)));
        assert_eq!(
            std::fs::read_to_string(data.join("generation")).expect("replay leaves the file"),
            id
        );
    });
}

fn stored_generation(data: &Path) -> Option<(String, i64)> {
    let data = DataDir::acquire(data, &holder()).expect("hold the invented database");
    let (id, revision): (Option<String>, Option<i64>) =
        open_connection(&data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open the invented database for observation")
            .query_row(
                "SELECT max(value), max(revision) FROM daemon_config WHERE key='generation'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .expect("observe the stored generation");
    id.zip(revision)
}

struct CopyWire {
    reader: orch_proto::ndjson::FrameReader<
        tokio::io::BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>,
    >,
    writer: tokio::io::WriteHalf<tokio::io::DuplexStream>,
}

fn copy_wire(
    front: Arc<dyn crate::session::JoinedSessions>,
) -> (CopyWire, tokio::task::JoinHandle<()>) {
    let (client, server) = tokio::io::duplex(4096);
    let (read, write) = tokio::io::split(server);
    let server = tokio::spawn(async move {
        let (_keep_open, drain) = tokio::sync::watch::channel(false);
        front
            .serve(crate::session::JoinedConnection {
                reader: orch_proto::ndjson::FrameReader::new(tokio::io::BufReader::new(Box::new(
                    read,
                ))),
                write: Box::new(write),
                session: session(CallerKind::Cli, SessionMode::Normal).session,
                peer: crate::session::Peer {
                    uid: Some(1000),
                    pid: None,
                },
                uid: 1000,
                drain,
            })
            .await
            .expect("the synthetic owner session serves");
    });
    let (read, writer) = tokio::io::split(client);
    let reader = orch_proto::ndjson::FrameReader::new(tokio::io::BufReader::new(read));
    (CopyWire { reader, writer }, server)
}

const WIRED_BACKUP: &str = r#"{"id":41,"req":{"op":"db.backup","args":{}}}"#;

fn wired_export(id: u64, to: &Path) -> String {
    json!({"id":id, "req":{"op":"db.export","args":{"to":to}}}).to_string()
}

async fn send_copy(wire: &mut CopyWire, request: &str) {
    use tokio::io::AsyncWriteExt;
    let client = &mut wire.writer;
    client
        .write_all(request.as_bytes())
        .await
        .expect("send request");
    client.write_all(b"\n").await.expect("end request");
}

async fn copy_answer(wire: &mut CopyWire) -> Value {
    wire.reader
        .read(orch_proto::frame::MAX_FRAME_BYTES)
        .await
        .expect("copy reply decodes")
        .expect("one terminal frame")
}

#[test]
fn owner_wire_backup_ignores_the_workspaces_floor_that_refuses_new_work() {
    within(|| async {
        let (root, served) = project();
        let data = root.path().join("data");
        seed_generation(&root, &served.key, false).await;
        let runtime = Arc::new(Box::pin(start(root.path(), &data, &served)).await);
        let front = copy_front(
            root.path(),
            &served.key,
            true,
            {
                let runtime = Arc::downgrade(&runtime);
                move |caller| {
                    Box::pin(
                        runtime
                            .upgrade()
                            .expect("the runtime is live")
                            .back_up(caller),
                    )
                }
            },
            |_, _| panic!("this session does not export"),
        );
        let (mut wire, server) = copy_wire(front);

        send_copy(&mut wire, r#"{"id":40,"key":"invented-work-001","req":{"op":"task.create","args":{"title":"refuse this work"}}}"#).await;
        let refused = copy_answer(&mut wire).await;
        assert_eq!(refused["id"], 40, "{refused}");
        assert_eq!(refused["err"]["code"], "quota_exceeded", "{refused}");
        assert_eq!(refused["err"]["execution"], "not_executed", "{refused}");

        send_copy(&mut wire, WIRED_BACKUP).await;
        let answer = copy_answer(&mut wire).await;
        assert_eq!(answer["id"], 41, "{answer}");
        assert!(answer.get("replayed").is_none(), "{answer}");
        let result: orch_proto::v3::db_backup::DbBackupResult =
            serde_json::from_value(answer["ok"].clone()).expect("one backup name");
        let kept = backups(&data);
        assert_eq!(kept.len(), 1);
        assert_eq!(
            serde_json::to_value(result.name).expect("the backup name encodes"),
            kept[0]
                .file_name()
                .and_then(|name| name.to_str())
                .expect("a generated name")
        );
        assert!(kept[0].join("manifest.json").is_file());
        drop(wire);
        server.await.expect("the server joins");
        Box::pin(stop_and_reopen(
            Arc::try_unwrap(runtime).ok().expect("no runtime owners"),
            &data,
        ))
        .await;
        assert_no_intents(&data, &served.key).await;
    });
}

#[test]
fn owner_wire_copy_turn_survives_disconnect_and_stop_keeps_its_certainty() {
    within(|| async {
        let (root, served) = project();
        let data = root.path().join("data");
        seed_generation(&root, &served.key, false).await;
        let runtime = Arc::new(Box::pin(start(root.path(), &data, &served)).await);
        let front = copy_front(
            root.path(),
            &served.key,
            false,
            {
                let runtime = Arc::downgrade(&runtime);
                move |caller| {
                    Box::pin(
                        runtime
                            .upgrade()
                            .expect("the runtime is live")
                            .back_up(caller),
                    )
                }
            },
            {
                let runtime = Arc::downgrade(&runtime);
                move |caller, to| {
                    Box::pin(
                        runtime
                            .upgrade()
                            .expect("the runtime is live")
                            .export_archive(caller, to, |_| Ok(())),
                    )
                }
            },
        );
        let out = destinations(root.path());
        let dropped = out.join("dropped.tar");
        let (mut abandoned, abandoned_server) = copy_wire(front.clone());
        let (mut observer, observer_server) = copy_wire(front);
        let (mut at, release) = hold_at(&data, "keeper ready", false, Meets::default());
        send_copy(&mut abandoned, &wired_export(42, &dropped)).await;
        at.recv().await.expect("the first export holds the turn");
        drop(abandoned);

        send_copy(&mut observer, WIRED_BACKUP).await;
        let busy = copy_answer(&mut observer).await;
        assert_eq!(busy["id"], 41, "{busy}");
        assert_eq!(busy["err"]["code"], "overloaded", "{busy}");
        assert_eq!(busy["err"]["execution"], "not_executed", "{busy}");
        release.send(()).expect("the first export can settle");
        abandoned_server
            .await
            .expect("the disconnected session joins");
        // Reacquire the copy turn explicitly. A disconnected session can finish
        // its own drain before storage has finished the copy.
        let durable = out.join("durable.tar");
        let mut id = 42;
        let answer = loop {
            send_copy(&mut observer, &wired_export(id, &durable)).await;
            let answer = copy_answer(&mut observer).await;
            assert_eq!(answer["id"], id, "{answer}");
            if answer["err"]["code"] != "overloaded" {
                break answer;
            }
            assert_eq!(answer["err"]["execution"], "not_executed", "{answer}");
            id += 1;
            tokio::time::sleep(Duration::from_millis(10)).await;
        };
        assert!(dropped.is_file());
        assert!(backups(&data).is_empty());
        assert!(answer.get("replayed").is_none(), "{answer}");
        let result: DbExportResult =
            serde_json::from_value(answer["ok"].clone()).expect("the export publication");
        assert_eq!(
            result.publication,
            orch_proto::v3::db_export::Publication::Durable
        );
        assert_eq!(result.backup, BackupState::Removed { name: () });
        assert_eq!(
            result.bytes,
            durable.metadata().expect("the published archive").len()
        );

        let (mut at, release) = hold_at(&data, "keeper ready", true, Meets::default());
        let stopped = out.join("stopped.tar");
        id += 1;
        send_copy(&mut observer, &wired_export(id, &stopped)).await;
        at.recv().await.expect("the second export holds the turn");
        let mut stop = Arc::try_unwrap(runtime)
            .ok()
            .expect("no runtime owners")
            .stop();
        tokio::select! {
            told = at.recv() => told.expect("storage close begins"),
            _ = stop.wait() => panic!("Stop completed before the admitted copy settled"),
        }
        assert!(matches!(
            DataDir::acquire(&data, &holder()),
            Err(DataDirError::Held(_))
        ));
        release.send(()).expect("the stopped export can settle");
        let refusal = copy_answer(&mut observer).await;
        assert_eq!(refusal["id"], id, "{refusal}");
        assert_eq!(refusal["err"]["code"], "shutting_down", "{refusal}");
        assert_eq!(refusal["err"]["execution"], "not_executed", "{refusal}");
        assert!(!stopped.exists());
        assert!(backups(&data).is_empty());
        let outcome = stop.wait().await.as_ref().expect("the runtime stops");
        assert!(outcome.workspace_outstanding.is_empty());
        drop(observer);
        observer_server.await.expect("the observing session joins");
        assert_no_intents(&data, &served.key).await;
    });
}
