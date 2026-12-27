//! R75 through the open storage: the owner gate, one point while writes go on,
//! R85's floor at both cuts, the stop, and what a failure leaves.
use super::*;
use crate::sqlite::{BackupRefusal, BackupRefused, ExportRefusal, SqliteStorage, StorageOptions};
use orch_core::store::{Caller, Principal};
use rusqlite::OptionalExtension;
use std::{sync::Arc, time::Duration};

/// The backup tests' fixture, with its directory shared with an open storage.
struct Opened {
    data: Arc<DataDir>,
    backups: Box<Path>,
    temp: tempfile::TempDir,
    exclusion: DeletionExclusion,
}

impl Opened {
    fn new() -> (Self, SqliteStorage) {
        let Fixture {
            data,
            _temp: temp,
            backups,
            exclusion,
        } = Fixture::new();
        let data = Arc::new(data);
        let storage = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
        let opened = Self {
            data,
            backups,
            temp,
            exclusion,
        };
        (opened, storage)
    }

    fn writer(&self) -> ConnectionHandle<'_> {
        open_connection(&self.data, ConnectionRole::Writer, Synchronous::Normal).unwrap()
    }

    /// An owner's backup on a filesystem with room, whatever the runner's disk
    /// holds.
    fn backup(&self, storage: &SqliteStorage) -> std::result::Result<String, BackupRefused> {
        self.backup_with_room(storage, || room(1 << 30))
    }

    /// The same entry, with the two measurements scripted.
    fn backup_with_room(
        &self,
        storage: &SqliteStorage,
        mut answers: impl FnMut() -> io::Result<DiskSpace>,
    ) -> std::result::Result<String, BackupRefused> {
        storage.backup_with(caller(owner()), &self.exclusion, GENERATION, |job| {
            run_with(job, &mut answers)
        })
    }
}

fn owner() -> Principal {
    Principal::Owner {
        identity: "synthetic".into(),
    }
}

fn caller(principal: Principal) -> Caller {
    Caller {
        project: "p".into(),
        principal,
    }
}

fn refused(why: BackupRefusal) -> BackupRefused {
    BackupRefused { why, left: None }
}

#[test]
fn a_backup_checks_both_stored_generations_before_reaching_the_copy() {
    const OTHER: &str = "Ab_-0Ab_-0Ab_-0Ab_-0y";
    for (row, file) in [
        (None, None),
        (Some(GENERATION), None),
        (None, Some(GENERATION)),
        (Some(GENERATION), Some(OTHER)),
        (Some("invalid"), Some(GENERATION)),
        (Some(GENERATION), Some("invalid")),
        (Some(GENERATION), Some("Ab_-0Ab_-0Ab_-0Ab_-0z\n")),
    ] {
        use std::io::Write;

        let (f, storage) = Opened::new();
        if let Some(row) = row {
            f.writer()
                .execute(
                    "INSERT INTO daemon_config (key, value, revision) VALUES ('generation', ?1, 1)",
                    [row],
                )
                .expect("the generation row is seeded");
        }
        if let Some(file) = file {
            f.data
                .root()
                .create_file("generation")
                .expect("the generation file is made")
                .write_all(file.as_bytes())
                .expect("the generation file is written");
        }
        once_at(Phase::Step("checking the backup directory"), || {
            panic!("backup reached the copy with an unproven generation");
        });
        let result = storage.backup_current_generation(caller(owner()), &f.exclusion);
        PROBE.set(None);
        assert_eq!(
            result,
            Err(refused(BackupRefusal::Generation)),
            "{row:?} {file:?}"
        );
        assert!(entries(&f.backups).is_empty());
        let written: Option<String> = f
            .writer()
            .query_row(
                "SELECT value FROM daemon_config WHERE key = 'generation'",
                [],
                |row| row.get(0),
            )
            .optional()
            .expect("the generation row is read back");
        assert_eq!(written.as_deref(), row);
        let path = f.data.database_path().with_file_name("generation");
        match file {
            Some(file) => assert_eq!(
                std::fs::read_to_string(path).expect("the generation file is read back"),
                file
            ),
            None => assert!(!path.exists()),
        }
    }
}

/// Runs `at` once, when the copy first reaches `phase`.
fn once_at(phase: Phase, at: impl FnOnce() -> io::Result<()> + 'static) {
    let mut at = Some(at);
    PROBE.set(Some(Box::new(move |seen: Phase| match at.take() {
        Some(at) if seen == phase => at(),
        other => {
            at = other;
            Ok(())
        }
    })));
}

#[test]
fn only_the_owner_passes_and_nothing_is_touched_before() {
    let (f, storage) = Opened::new();
    let others = [
        Principal::Task {
            identity: "task_synthetic".into(),
            task: "tsk_synthetic".into(),
            run: "run_synthetic".into(),
            lineage: "lineage_synthetic".into(),
            epoch: 1,
        },
        Principal::Worker {
            identity: "worker_synthetic".into(),
        },
    ];
    for principal in others {
        PROBE.set(Some(Box::new(|phase: Phase| panic!("reached {phase:?}"))));
        // A generation that would also refuse, so the gate is seen to be first.
        let result = storage.backup(caller(principal), &f.exclusion, "not a generation");
        PROBE.set(None);
        assert_eq!(result, Err(refused(BackupRefusal::NotOwner)));
    }
    assert!(entries(&f.backups).is_empty());
}

#[test]
fn the_owner_gets_one_complete_private_directory() {
    let (f, storage) = Opened::new();
    let name = f.backup(&storage).unwrap();
    assert!(name.ends_with(&format!("-g{GENERATION}")), "{name}");
    assert_eq!(entries(&f.backups), [name.as_str()]);
    let root = f.backups.join(&name);
    assert_eq!(entries(&root), ["blobs", MANIFEST, "orch.db", "repos"]);
    assert_eq!(
        fs::metadata(&root).unwrap().permissions().mode() & 0o777,
        0o700
    );
    for file in [MANIFEST, "orch.db"] {
        let mode = fs::metadata(root.join(file)).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600, "{file}");
    }
}

#[test]
fn a_malformed_generation_or_a_foreign_project_is_refused() {
    let (f, storage) = Opened::new();
    let result = storage.backup(caller(owner()), &f.exclusion, "../elsewhere");
    assert_eq!(result, Err(refused(BackupRefusal::Generation)));
    let other = Caller {
        project: "q".into(),
        principal: owner(),
    };
    let result = storage.backup(other, &f.exclusion, GENERATION);
    assert_eq!(result, Err(refused(BackupRefusal::Project)));
    assert!(entries(&f.backups).is_empty());
}

#[test]
fn a_write_made_during_the_copy_is_not_in_the_backup() {
    let (f, storage) = Opened::new();
    seed_check_canary(&f.writer());
    let data = f.data.clone();
    once_at(Phase::SourcePinned, move || {
        let writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        set_check_canary(&writer, 6);
        Ok(())
    });
    let name = f.backup(&storage).unwrap();
    PROBE.set(None);
    let copy = Connection::open_with_flags(
        f.backups.join(name).join("orch.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    assert_eq!((check_canary(&copy), check_canary(&f.writer())), (5, 6));
}

#[test]
fn the_floor_is_asked_at_both_cuts_and_a_shortage_leaves_nothing() {
    let (f, storage) = Opened::new();
    for short_at in [1, 2] {
        let mut asked = 0;
        let result = f.backup_with_room(&storage, || {
            asked += 1;
            room(if asked == short_at { 0 } else { 1 << 30 })
        });
        let refusal = result.unwrap_err();
        assert!(
            matches!(refusal.why, BackupRefusal::Space { needed, free }
                if needed > free && free == FLOOR),
            "{refusal:?}"
        );
        assert!(refusal.why.to_string().starts_with("quota_exceeded: "));
        assert_eq!((asked, refusal.left), (short_at, None));
        assert!(entries(&f.backups).is_empty(), "cut {short_at}");
    }
    let result = f.backup_with_room(&storage, || Err(io::Error::other("synthetic")));
    assert_eq!(result, Err(refused(BackupRefusal::Measurement)));
    assert!(entries(&f.backups).is_empty());
}

#[test]
fn one_copy_runs_at_a_time_backup_or_export() {
    let (f, storage) = Opened::new();
    let workspaces = f.temp.path().join("workspaces");
    fs::create_dir(&workspaces).unwrap();
    let workspaces = ConfinedDir::open(&workspaces).unwrap();
    let to = f.temp.path().join("export.tar");
    let (during, exclusion) = (storage.clone(), f.exclusion.clone());
    once_at(Phase::SourcePinned, move || {
        let second = during.backup(caller(owner()), &exclusion, GENERATION);
        assert_eq!(second, Err(refused(BackupRefusal::Busy)));
        let export = during.export_to(
            caller(owner()),
            &exclusion,
            GENERATION,
            &workspaces,
            &to,
            |_| panic!("a second copy was admitted"),
        );
        assert_eq!(
            export.expect_err("the second copy is refused").why,
            ExportRefusal::Busy
        );
        Ok(())
    });
    let first = f.backup(&storage).unwrap();
    PROBE.set(None);
    assert_eq!(entries(&f.backups), [first.as_str()]);
}

#[test]
fn the_stop_ends_a_backup_that_runs_and_admits_no_other() {
    for phase in [Phase::SourcePinned, Phase::Published] {
        let (f, storage) = Opened::new();
        let stopping = storage.clone();
        let exclusion = f.exclusion.clone();
        once_at(phase, move || {
            assert_eq!(
                exclusion.unless_held(|| ()),
                None,
                "the copy owns the sweep exclusion"
            );
            stopping.seal_exports();
            assert_eq!(
                stopping.backup(caller(owner()), &exclusion, GENERATION),
                Err(refused(BackupRefusal::Sealed)),
            );
            Ok(())
        });
        let result = f.backup(&storage);
        PROBE.set(None);
        assert_eq!(result, Err(refused(BackupRefusal::Stopped)), "{phase:?}");
        assert!(entries(&f.backups).is_empty(), "{phase:?}");
        assert_eq!(f.exclusion.unless_held(|| ()), Some(()));
        assert_eq!(
            f.backup(&storage),
            Err(refused(BackupRefusal::Sealed)),
            "{phase:?}"
        );
    }
}

#[test]
fn a_seal_refuses_each_next_backup_step_and_cleans_up() {
    for step in [
        "checking the write-ahead log",
        "opening the keeper",
        "attaching the keeper to the log",
        "checking the backup directory",
        "waiting for blob deletion",
        "opening the source",
        "creating the backup",
        "pinning the source",
        "checking the source",
        "checking the stored retries",
        "measuring the space",
        "creating the backup output",
        "copying the database",
        "finishing the copy",
        "checking the blob references",
        "copying a blob",
        "checking the copy",
        "hashing the database",
        "syncing the backup",
        "measuring room for the manifest",
        "publishing the backup",
        "reading the backup back",
    ] {
        let (f, storage) = Opened::new();
        let bytes = b"synthetic attachment";
        let hash = DiskBlobStore::open(f.data.root())
            .expect("the blob store opens")
            .put(bytes)
            .expect("the attachment is stored")
            .to_string();
        register(&f.writer(), "p", &hash, bytes.len());
        attachment(&f.writer(), &hash);

        let stopping = storage.clone();
        once_at(Phase::Step(step), move || {
            stopping.seal_exports();
            Ok(())
        });
        let result = f.backup(&storage);
        PROBE.set(None);
        assert_eq!(result, Err(refused(BackupRefusal::Stopped)), "{step}");
        assert!(entries(&f.backups).is_empty(), "{step}");
    }

    let (f, storage) = Opened::new();
    let stopping = storage.clone();
    once_at(Phase::Step("checking the generation"), move || {
        stopping.seal_exports();
        Ok(())
    });
    let result = storage.backup_current_generation(caller(owner()), &f.exclusion);
    PROBE.set(None);
    assert_eq!(result, Err(refused(BackupRefusal::Stopped)));
    assert!(entries(&f.backups).is_empty());
}

#[tokio::test]
async fn closing_the_storage_waits_for_the_backup_and_then_refuses() {
    let (f, storage) = Opened::new();
    let f = Arc::new(f);
    let (reached, at_the_copy) = std::sync::mpsc::channel();
    let (release, released) = std::sync::mpsc::channel::<()>();
    let (held, worker) = (f.clone(), storage.clone());
    let backup = tokio::task::spawn_blocking(move || {
        once_at(Phase::SourcePinned, move || {
            reached.send(()).unwrap();
            released.recv_timeout(Duration::from_secs(30)).unwrap();
            Ok(())
        });
        let result = held.backup(&worker);
        PROBE.set(None);
        result
    });
    at_the_copy.recv_timeout(Duration::from_secs(30)).unwrap();
    // Polled here, not in a task of its own: the seal is then in place before
    // the copy goes on. The wait is for a close that would not wait for it.
    let mut close = std::pin::pin!(storage.close());
    assert!(
        tokio::time::timeout(Duration::from_millis(200), close.as_mut())
            .await
            .is_err(),
        "close returned while the backup still held the turn"
    );
    release.send(()).unwrap();
    assert_eq!(
        backup.await.expect("the backup task returns"),
        Err(refused(BackupRefusal::Stopped))
    );
    close.await.unwrap();
    assert!(entries(&f.backups).is_empty());
    assert_eq!(f.backup(&storage), Err(refused(BackupRefusal::Unavailable)));
}

#[test]
fn an_unproven_removal_is_named_beside_the_cause() {
    let (f, storage) = Opened::new();
    PROBE.set(Some(Box::new(|phase: Phase| match phase {
        Phase::Synced => Err(io::Error::other("synthetic failure")),
        Phase::CleanupParentSync => Err(io::Error::other("synthetic cleanup failure")),
        _ => Ok(()),
    })));
    let result = f.backup(&storage);
    PROBE.set(None);
    let refusal = result.unwrap_err();
    assert_eq!(refusal.why, BackupRefusal::Failed);
    let left = refusal.left.expect("the unproven directory is named");
    assert!(left.ends_with(&format!("-g{GENERATION}")), "{left}");
}

#[test]
fn a_backups_folder_that_is_not_proven_on_the_mount_is_refused_with_the_remedy() {
    let (f, storage) = Opened::new();
    let moved = f.backups.with_file_name("moved-backups");
    fs::rename(&f.backups, &moved).unwrap();
    symlink(&moved, &f.backups).unwrap();
    let refusal = f.backup(&storage).unwrap_err();
    let BackupRefusal::Parent(remedy) = &refusal.why else {
        panic!("{refusal:?}")
    };
    assert!(remedy.contains("could not be verified"), "{remedy}");
    assert!(remedy.contains("while stopped and idle"), "{remedy}");
    assert!(entries(&moved).is_empty());
}
