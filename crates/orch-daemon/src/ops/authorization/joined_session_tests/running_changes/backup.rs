use std::io;
use std::os::unix::fs::PermissionsExt;
use std::time::Instant;

use orch_infra::data_dir::DataDirError;
use orch_infra::sqlite::test_support::{hook_next_export, seed_backup_generation};
use orch_infra::sqlite::{BackupRefusal, BackupRefused, DeletionExclusion};
use tokio::sync::mpsc::{UnboundedReceiver, unbounded_channel};

use super::super::{BOUND, seed};
use super::*;
use crate::ops::authorization::db_backup::DbBackupBinding;

const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";

fn project() -> (tempfile::TempDir, ServedProject) {
    let root = tempfile::tempdir().expect("an invented project");
    std::fs::create_dir(root.path().join(".orchestry")).expect("the project directory is created");
    let served = ServedProject::from_root(root.path());
    (root, served)
}

async fn seed_generation(root: &tempfile::TempDir, project: &str, other_project: bool) {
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
    seed_backup_generation(root, &data, GENERATION).expect("the generation is seeded");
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
        seed_generation(&root, &served.key, false).await;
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
        assert!(name.ends_with(&format!("-g{GENERATION}")));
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
        for (seeded, foreign, expected) in [
            (false, false, "the generation is not a stored id"),
            (true, false, "the generation is not a stored id"),
            (
                true,
                true,
                "the source does not belong to a single bound project",
            ),
        ] {
            let (root, served) = project();
            let data = root.path().join("data");
            if seeded {
                seed_generation(&root, &served.key, foreign).await;
            }
            if seeded && !foreign {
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
