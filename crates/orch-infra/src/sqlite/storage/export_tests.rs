use super::*;
use crate::{
    data_dir::{
        backup::restore::manifest::archive::pack::LINK_FAULT,
        confined::{ConfinedDir, OWNED_DIR_FAULT, OWNED_DIR_ROLLBACK_FAULT, OwnedDirStep},
        destination::DestinationFault,
    },
    sqlite::{
        DeletionExclusion, ExportBackup, ExportRefusal, ExportRefused, FailureSource,
        backup::{ExportReport, NOTICE},
    },
};
use orch_core::store::Principal;
use std::{
    fs,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
};

/// A synthetic stored id.
const GENERATION: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";

struct Fixture {
    temp: tempfile::TempDir,
    data: Arc<DataDir>,
    workspaces: ConfinedDir,
    exclusion: DeletionExclusion,
}

impl Fixture {
    fn new() -> Self {
        let (temp, data) = crate::sqlite::test_data();
        let mut writer =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        super::super::migrations::migrate(&data, &mut writer).unwrap();
        writer
            .execute(
                "INSERT INTO projects VALUES ('p','p','synthetic','active',0,1)",
                [],
            )
            .unwrap();
        drop(writer);
        fs::create_dir(temp.path().join("out")).unwrap();
        fs::create_dir(temp.path().join("workspaces")).unwrap();
        Self {
            workspaces: ConfinedDir::open(&temp.path().join("workspaces")).unwrap(),
            data: Arc::new(data),
            temp,
            exclusion: DeletionExclusion::default(),
        }
    }

    fn open(&self) -> SqliteStorage {
        SqliteStorage::open(self.data.clone(), StorageOptions::default()).unwrap()
    }

    fn output(&self) -> PathBuf {
        self.temp.path().join("out/export.tar")
    }

    fn backups(&self) -> Vec<String> {
        fs::read_dir(self.data.database_path().with_file_name("backups"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().into_string().unwrap())
            .collect()
    }

    /// The export, and the lines it was given to show.
    fn export(
        &self,
        storage: &SqliteStorage,
        principal: Principal,
        to: &Path,
    ) -> (
        std::result::Result<ExportReport, ExportRefused>,
        Vec<String>,
    ) {
        let mut lines = Vec::new();
        let caller = Caller {
            project: "p".into(),
            principal,
        };
        let result = storage.export_to(
            caller,
            &self.exclusion,
            GENERATION,
            &self.workspaces,
            to,
            |line| {
                lines.push(line.to_owned());
                Ok(())
            },
        );
        (result, lines)
    }
}

fn owner() -> Principal {
    Principal::Owner {
        identity: "synthetic".into(),
    }
}

fn refused(why: ExportRefusal) -> ExportRefused {
    ExportRefused {
        why,
        backup_removed: true,
        backup_name: None,
    }
}

/// The ext family shares one magic value; XFS and Btrfs have their own.
fn host_proves_durability(dir: &Path) -> bool {
    let magic = nix::sys::statfs::statfs(dir).unwrap().filesystem_type().0;
    matches!(magic, 0xef53 | 0x58465342 | 0x9123683e)
}

#[test]
fn the_owner_gets_the_archive_and_the_backup_only_where_durability_is_unproven() {
    let f = Fixture::new();
    let storage = f.open();
    let (result, lines) = f.export(&storage, owner(), &f.output());
    let report = result.unwrap();
    assert_eq!(lines, [NOTICE]);
    assert_eq!(fs::metadata(f.output()).unwrap().len(), report.bytes);
    if host_proves_durability(f.temp.path()) {
        assert_eq!(report.backup, ExportBackup::Removed);
        assert_eq!(report.notice(), None);
        assert_eq!(f.backups(), [""; 0]);
    } else {
        let ExportBackup::Retained { name } = &report.backup else {
            panic!("{report:?}")
        };
        assert_eq!(f.backups(), std::slice::from_ref(name));
        assert_eq!(report.notice(), Some(crate::sqlite::backup::KEPT_NOTICE));
    }
}

#[test]
fn unsupported_link_after_unnamed_admission_preserves_typed_refusal_and_cleanup_evidence() {
    use std::io::ErrorKind;

    for kind in [ErrorKind::Unsupported, ErrorKind::PermissionDenied] {
        let f = Fixture::new();
        let storage = f.open();
        LINK_FAULT.set(Some(kind));
        let (result, lines) = f.export(&storage, owner(), &f.output());
        assert_eq!(LINK_FAULT.take(), None, "reached the exclusive link");
        assert_eq!(lines, [NOTICE]);
        let refusal = result.unwrap_err();
        assert!(refusal.backup_removed);
        assert!(!f.output().exists());
        if kind == ErrorKind::Unsupported {
            assert_eq!(refusal.why, DestinationFault::UnsupportedLink.into());
            assert!(
                refusal
                    .why
                    .to_string()
                    .contains("export to a local disk, then copy")
            );
        } else {
            assert_eq!(refusal.why, ExportRefusal::Failed);
        }
        assert!(refusal.backup_name.is_none());
        assert!(f.backups().is_empty());
    }
}

#[test]
fn initial_mkdir_failure_distinguishes_clean_rollback_failed_remove_and_failed_sync() {
    for rollback_fault in [
        None,
        Some(OwnedDirStep::Remove),
        Some(OwnedDirStep::RemovalSync),
    ] {
        let f = Fixture::new();
        let storage = f.open();
        OWNED_DIR_FAULT.set(Some(OwnedDirStep::ParentSync));
        OWNED_DIR_ROLLBACK_FAULT.set(rollback_fault);
        let (result, _) = f.export(&storage, owner(), &f.output());
        let refusal = result.unwrap_err();
        assert_eq!(OWNED_DIR_FAULT.take(), None);
        assert_eq!(OWNED_DIR_ROLLBACK_FAULT.take(), None);
        assert_eq!(refusal.why, ExportRefusal::Failed);
        assert_eq!(refusal.backup_removed, rollback_fault.is_none());
        assert!(!f.output().exists());
        match rollback_fault {
            Some(OwnedDirStep::Remove) => assert_eq!(f.backups(), [refusal.backup_name.unwrap()]),
            Some(OwnedDirStep::RemovalSync) => {
                assert!(refusal.backup_name.unwrap().ends_with("-export"));
                assert!(f.backups().is_empty());
            }
            _ => {
                assert!(refusal.backup_name.is_none());
                assert!(f.backups().is_empty());
            }
        }
    }
}

#[test]
fn anyone_but_the_owner_is_refused_before_anything_is_looked_at() {
    let f = Fixture::new();
    let storage = f.open();
    let worker = Principal::Worker {
        identity: "synthetic".into(),
    };
    // A destination that would itself refuse shows that it was never opened.
    let (result, lines) = f.export(&storage, worker, &f.temp.path().join("absent/name"));
    assert_eq!(result.unwrap_err(), refused(ExportRefusal::NotOwner));
    assert_eq!(lines, [""; 0]);
    assert_eq!(f.backups(), [""; 0]);
}

#[test]
fn a_destination_inside_the_data_directory_is_refused_before_the_notice_and_the_backup() {
    let f = Fixture::new();
    let storage = f.open();
    let backups = f.data.database_path().with_file_name("backups");
    symlink(backups, f.temp.path().join("shortcut")).unwrap();
    let (result, lines) = f.export(&storage, owner(), &f.temp.path().join("shortcut/name"));
    assert_eq!(
        result.unwrap_err(),
        refused(ExportRefusal::Destination(DestinationFault::InsideData))
    );
    assert_eq!(lines, [""; 0]);
    assert_eq!(f.backups(), [""; 0]);
}

#[test]
fn a_latched_writer_refuses_the_export() {
    let f = Fixture::new();
    let storage = f.open();
    storage.failure_state().latch(
        FailureSource::Reader,
        crate::sqlite::FatalCause::SqliteCorrupt,
    );
    let (result, lines) = f.export(&storage, owner(), &f.output());
    assert_eq!(result.unwrap_err(), refused(ExportRefusal::Unavailable));
    assert_eq!(lines, [""; 0]);
    assert!(!f.output().exists());
}

#[test]
fn damage_that_the_export_finds_in_a_live_page_latches_the_writer_as_a_tool() {
    let f = Fixture::new();
    drop(f.open());
    // A table that no open reads, so only the export meets the damage.
    crate::sqlite::corrupt_root_page(&f.data, "context_entries");
    let storage = f.open();
    assert_eq!(storage.failure_state().failure(), None);
    let (result, _) = f.export(&storage, owner(), &f.output());
    assert_eq!(result.unwrap_err(), refused(ExportRefusal::Unavailable));
    let failure = storage.failure_state().failure().expect("latched");
    assert_eq!(failure.source, FailureSource::Tool);
    assert!(!f.output().exists());
    assert_eq!(f.backups(), [""; 0]);
}

#[tokio::test]
async fn m11_owner_refusal_is_repairable_and_native_latch_takes_precedence() {
    use crate::sqlite::retry_message::COPY_READ_FAULT;
    use orch_core::store::{Lane, retries::Retry};

    let f = Fixture::new();
    let storage = f.open();
    let caller = Caller {
        project: "p".into(),
        principal: owner(),
    };
    let writer = open_connection(&f.data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    writer
        .execute(
            "INSERT INTO retry_queue VALUES ('p','tsk_synthetic',1,0,'private-marker')",
            [],
        )
        .unwrap();
    drop(writer);
    let output = f.output();
    let wrong = storage
        .export_to(
            Caller {
                project: "q".into(),
                principal: owner(),
            },
            &f.exclusion,
            GENERATION,
            &f.workspaces,
            &output,
            |_| Ok(()),
        )
        .unwrap_err();
    assert_eq!(wrong, refused(ExportRefusal::Project));
    assert_eq!(
        f.export(&storage, owner(), &output).0.unwrap_err(),
        refused(ExportRefusal::Naming {
            task: Some("tsk_synthetic".into()),
            check: "document syntax",
        })
    );
    assert!(!output.exists());
    assert!(f.backups().is_empty());
    assert!(storage.failure_state().failure().is_none());
    let save = |task: &'static str| {
        Box::new(move |unit: &mut dyn store::UnitOfWork| {
            unit.put_retry(&Retry {
                task: task.into(),
                attempt: 1,
                due_at: 0,
                error: "repaired".into(),
            })
        }) as WriteWork
    };
    storage
        .write(caller.clone(), Lane::Maintenance, save("tsk_other"))
        .await
        .unwrap();
    storage
        .write(caller.clone(), Lane::Maintenance, save("tsk_synthetic"))
        .await
        .unwrap();
    assert!(f.export(&storage, owner(), &output).0.is_ok());
    fs::remove_file(&output).unwrap();

    COPY_READ_FAULT.set(Some((false, rusqlite::ffi::SQLITE_CORRUPT_INDEX)));
    assert_eq!(
        f.export(&storage, owner(), &output).0.unwrap_err(),
        refused(ExportRefusal::Unavailable)
    );
    assert_eq!(COPY_READ_FAULT.take(), None);
    assert_eq!(
        storage.failure_state().failure().unwrap().source,
        FailureSource::Tool
    );
    assert!(
        storage
            .write(caller, Lane::Maintenance, save("tsk_denied"))
            .await
            .is_err()
    );
    assert!(!output.exists());
    storage.close().await.unwrap();
}
