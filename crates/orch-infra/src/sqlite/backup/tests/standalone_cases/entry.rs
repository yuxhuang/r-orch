//! R75 through the open storage: the owner gate, one point while writes go on,
//! R85's floor at both cuts, the stop, and what a failure leaves.
use super::*;
use crate::sqlite::{BackupRefusal, BackupRefused, ExportRefusal, SqliteStorage, StorageOptions};
use orch_core::store::{Caller, Principal};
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
        assert_eq!(second, Err(refused(BackupRefusal::Unavailable)));
        let export = during.export_to(
            caller(owner()),
            &exclusion,
            GENERATION,
            &workspaces,
            &to,
            |_| panic!("a second copy was admitted"),
        );
        assert_eq!(export.unwrap_err().why, ExportRefusal::Unavailable);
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
        once_at(phase, move || {
            stopping.seal_exports();
            Ok(())
        });
        let result = f.backup(&storage);
        PROBE.set(None);
        assert_eq!(
            result,
            Err(refused(BackupRefusal::Unavailable)),
            "{phase:?}"
        );
        assert!(entries(&f.backups).is_empty(), "{phase:?}");
        assert_eq!(f.backup(&storage), result, "{phase:?}");
    }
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
        backup.await.unwrap(),
        Err(refused(BackupRefusal::Unavailable))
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
