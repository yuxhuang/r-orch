//! The durable copy identity is established under the data lock at inactive
//! start, before a runtime can make a backup or export.
use super::{daemon::Evidence, *};
use crate::data_dir::confined::{ConfinedDir, FileAccess};
use crate::sqlite::restore::{is_generation, read_generation_file};
use nix::sys::stat::Mode;
use rusqlite::{OptionalExtension, Transaction};
use std::ffi::OsStr;

const NAME: &str = "generation";
const SETTLEMENT_BOUND: Duration = Duration::from_secs(30);

struct Row {
    id: Option<String>,
    revision: i64,
}

fn read(tx: &Transaction<'_>) -> Result<Option<Row>> {
    Ok(tx
        .query_row(
            "SELECT CASE WHEN typeof(value) = 'text' AND octet_length(value) = 21
                         THEN CAST(value AS BLOB) END, revision
               FROM daemon_config WHERE key = 'generation'",
            [],
            |row| Ok((row.get::<_, Option<Vec<u8>>>(0)?, row.get(1)?)),
        )
        .optional()?
        .map(|(bytes, revision)| Row {
            id: bytes
                .and_then(|bytes| String::from_utf8(bytes).ok())
                .filter(|id| is_generation(id)),
            revision,
        }))
}

/// Why a start leaves no pair that a backup or export can use. Neither
/// warning carries an id, a path or the error.
#[derive(Debug, Clone, Copy)]
enum Unready {
    /// What is recorded and what is on disk do not prove one ID.
    Unverified,
    /// The file could not be published or synced, so no row was inserted and a
    /// later start can try again.
    Unsaved,
}

impl Unready {
    fn warn(self) {
        match self {
            Self::Unverified => tracing::warn!(
                "Backup and export are unavailable because the copy ID could not be verified. \
                 Restore an older backup to repair a mismatch."
            ),
            Self::Unsaved => tracing::warn!(
                "Backup and export are unavailable because the copy ID could not be saved. \
                 The next start will try again."
            ),
        }
    }
}

struct Inserted(String);

#[async_trait]
impl Evidence for Inserted {
    async fn committed(&self, snapshot: &Snapshot) -> store::Result<bool> {
        let found = snapshot.call(|view| view.observed(read(view.tx))).await?;
        match found {
            None => Ok(false),
            Some(row) if row.id.as_deref() == Some(self.0.as_str()) && row.revision == 1 => {
                Ok(true)
            }
            Some(_) => Err(backend("copy generation write is undecided")),
        }
    }
}

impl SqliteStorage {
    /// Call once during start, after the start check and before opening the
    /// runtime to callers. A file-only state can be adopted after an interrupted
    /// start. An error requires the startup owner to close storage and refuse
    /// the start.
    pub async fn ensure_generation(&self, caller: Caller) -> store::Result<()> {
        outbound::owner(&caller)?;
        let row = {
            let snapshot = self.snapshot(caller.clone()).await?;
            snapshot.call(|view| view.observed(read(view.tx))).await?
        };
        let data = self
            .owner
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or_else(|| backend("SQLite storage closed"))?;
        let prepared = tokio::task::spawn_blocking(move || prepare_file(data.root(), row))
            .await
            .map_err(|_| backend("copy generation inspection did not complete"))?;
        let id = match prepared {
            Ok(Some(id)) => id,
            Ok(None) => return Ok(()),
            Err(why) => {
                why.warn();
                return Ok(());
            }
        };

        let evidence = Arc::new(Inserted(id.clone()));
        let write = self.daemon_write_synced(
            caller,
            store::Lane::Maintenance,
            Box::new(move |unit| {
                port(unit.ensure_committable())?;
                let result = unit.tx.execute(
                    "INSERT INTO daemon_config(key, value, revision) VALUES('generation', ?1, 1)",
                    [&id],
                );
                unit.observed(result.map_err(SqliteError::from).and_then(|count| {
                    if count == 1 {
                        Ok(())
                    } else {
                        Err(backend("copy generation insert did not write a row").into())
                    }
                }))
            }),
            evidence,
        );
        // The retained writer can keep asking for evidence. At startup, bound
        // the wait and let the caller close storage if it cannot settle.
        let (result, _) = tokio::time::timeout(SETTLEMENT_BOUND, write)
            .await
            .map_err(|_| backend("copy generation write did not settle"))?;
        result
    }
}

/// Return an ID to insert only after its file is durable. Keep the descriptor
/// through validation and sync so recovery uses the file that was read.
fn prepare_file(
    root: &ConfinedDir,
    row: Option<Row>,
) -> std::result::Result<Option<String>, Unready> {
    let name = OsStr::new(NAME);
    if !root.has_entry(name).map_err(|_| Unready::Unverified)? {
        if row.is_some() {
            return Err(Unready::Unverified);
        }
        let id = nanoid::nanoid!();
        let file = root
            .publish_new_file(name, id.as_bytes(), Mode::S_IRUSR | Mode::S_IWUSR)
            .map_err(|_| Unready::Unsaved)?;
        root.check_held_entry(name, &file)
            .map_err(|_| Unready::Unsaved)?;
        return Ok(Some(id));
    }

    let file = root
        .open_file_no_mount(name, FileAccess::Untrusted)
        .map_err(|_| Unready::Unverified)?;
    let id = read_generation_file(&file).map_err(|_| Unready::Unverified)?;
    if let Some(row) = row {
        if row.id.as_deref() != Some(id.as_str()) {
            return Err(Unready::Unverified);
        }
        return Ok(None);
    }
    file.sync_all().map_err(|_| Unready::Unsaved)?;
    root.sync_publication(id.as_bytes())
        .map_err(|_| Unready::Unsaved)?;
    root.check_held_entry(name, &file)
        .map_err(|_| Unready::Unsaved)?;
    Ok(Some(id))
}

#[cfg(all(test, target_os = "linux"))]
mod tests {
    use super::*;
    use crate::data_dir::confined::{PUBLICATION_FAULT, PublicationPhase};
    use crate::sqlite::{
        BackupRefusal, DeletionExclusion, ExportRefusal,
        test_support::{self, CommitFault},
    };
    use orch_core::store::Principal;
    use std::{
        fs, io,
        os::unix::fs::MetadataExt,
        path::Path,
        sync::{Mutex, atomic::AtomicUsize},
    };

    const ID: &str = "Ab_-0Ab_-0Ab_-0Ab_-0z";
    const OTHER: &str = "Ab_-0Ab_-0Ab_-0Ab_-0y";
    const UNVERIFIED: &str = "Backup and export are unavailable because the copy ID could not be \
                              verified. Restore an older backup to repair a mismatch.";
    const UNSAVED: &str = "Backup and export are unavailable because the copy ID could not be \
                           saved. The next start will try again.";

    /// Each warning given on this thread: its message, and by name any other
    /// field, so an id, a path or an error attached to it fails the comparison.
    #[derive(Clone, Default)]
    struct Warnings(Arc<Mutex<Vec<String>>>);

    impl Warnings {
        fn given(&self) -> Vec<String> {
            self.0.lock().expect("read the captured warnings").clone()
        }
    }

    impl tracing::Subscriber for Warnings {
        fn enabled(&self, metadata: &tracing::Metadata<'_>) -> bool {
            *metadata.level() == tracing::Level::WARN
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields<'a>(&'a mut Vec<String>);
            impl tracing::field::Visit for Fields<'_> {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    self.0.push(match field.name() {
                        "message" => format!("{value:?}"),
                        name => format!("{name}={value:?}"),
                    });
                }
            }
            event.record(&mut Fields(
                &mut self.0.lock().expect("record a captured warning"),
            ));
        }
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
    }

    /// Capture until the guard drops. Every test that reaches a copy ID warning
    /// comes through here: `tracing` caches a warning's interest, and a thread
    /// with no subscriber that reaches it first can silence it for the others.
    fn capture() -> (Warnings, tracing::subscriber::DefaultGuard) {
        let warnings = Warnings::default();
        let guard = tracing::subscriber::set_default(warnings.clone());
        (warnings, guard)
    }

    fn warned_by(why: Unready) -> Vec<String> {
        let (warnings, _capture) = capture();
        why.warn();
        warnings.given()
    }

    fn assert_copies_refused(storage: &SqliteStorage, scratch: &Path) {
        let exclusion = DeletionExclusion::default();
        let backup = storage
            .backup_current_generation(owner(), &exclusion)
            .expect_err("the backup refuses the pair");
        assert_eq!(backup.why, BackupRefusal::Generation);
        assert!(backup.left.is_none());

        let to = scratch.join("refused.tar");
        let export = storage
            .export_current_generation(
                owner(),
                &exclusion,
                || {
                    Err(io::Error::other(
                        "export should refuse before opening workspaces",
                    ))
                },
                &to,
                |_| Ok(()),
            )
            .expect_err("the export refuses the pair");
        assert_eq!(export.why, ExportRefusal::Generation);
        assert!(!to.exists());
    }

    pub(super) fn owner() -> Caller {
        Caller {
            project: "copy-project".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    pub(super) fn open(data: &Arc<DataDir>) -> SqliteStorage {
        SqliteStorage::open(data.clone(), StorageOptions::default())
            .expect("open synthetic storage")
    }

    pub(super) fn row(data: &DataDir) -> Option<(String, i64)> {
        open_connection(data, ConnectionRole::Reader, Synchronous::Normal)
            .expect("open synthetic reader")
            .query_row(
                "SELECT value, revision FROM daemon_config WHERE key='generation'",
                [],
                |row| Ok((row.get(0)?, row.get(1)?)),
            )
            .optional()
            .expect("read the synthetic row")
    }

    pub(super) fn seed_project(root: &Path, data: &DataDir) {
        let project = owner().project;
        crate::sqlite::init::seed(
            data,
            &crate::sqlite::init::Claim {
                project_id: &project,
                project_dir: root.to_str().expect("synthetic project path"),
                name: "Synthetic copy project",
            },
            false,
        )
        .expect("seed a synthetic project");
    }

    pub(super) fn back_up(storage: &SqliteStorage) -> String {
        storage
            .backup_current_generation(owner(), &DeletionExclusion::default())
            .expect("the stored generation authorizes a backup")
    }

    pub(super) fn pair(data: &DataDir) -> (String, i64) {
        let (id, revision) = row(data).expect("the generation row is present");
        assert!(is_generation(&id));
        assert_eq!(
            fs::read(data.database_path().with_file_name(NAME)).expect("read the generation file"),
            id.as_bytes()
        );
        (id, revision)
    }

    #[tokio::test]
    async fn first_start_initializes_a_seeded_project_and_enables_backup() {
        let (temp, data) = crate::sqlite::test_data();
        seed_project(temp.path(), &data);
        let data = Arc::new(data);
        let storage = open(&data);
        let file = data.database_path().with_file_name(NAME);
        assert_eq!(row(&data), None);
        assert!(!file.exists());

        storage
            .ensure_generation(owner())
            .await
            .expect("first start");
        let (id, revision) = pair(&data);
        assert_eq!(revision, 1);
        assert_eq!(
            fs::metadata(file).expect("generation mode").mode() & 0o777,
            0o600
        );
        assert!(back_up(&storage).ends_with(&format!("-g{id}")));
        storage.close().await.expect("close synthetic storage");
    }

    #[tokio::test]
    async fn matching_pair_on_reopen_does_not_submit_a_write() {
        let (_temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = open(&data);
        storage
            .ensure_generation(owner())
            .await
            .expect("first start");
        storage.close().await.expect("close initial storage");
        let file = data.database_path().with_file_name(NAME);
        let inode = fs::metadata(&file).expect("initial generation inode").ino();
        let before = pair(&data);

        let submissions = Arc::new(AtomicUsize::new(0));
        let observed = submissions.clone();
        let storage = SqliteStorage::open(
            data.clone(),
            StorageOptions {
                write_submitted_probe: Some(Arc::new(move || {
                    observed.fetch_add(1, Ordering::SeqCst);
                })),
                ..StorageOptions::default()
            },
        )
        .expect("reopen synthetic storage");
        let (warnings, capturing) = capture();
        storage
            .ensure_generation(owner())
            .await
            .expect("second start");
        drop(capturing);
        assert_eq!(warnings.given(), [""; 0]);
        assert_eq!(submissions.load(Ordering::SeqCst), 0);
        assert_eq!(pair(&data), before);
        assert_eq!(
            fs::metadata(file).expect("same generation inode").ino(),
            inode
        );
        storage.close().await.expect("close reopened storage");
    }

    #[tokio::test]
    async fn publication_cuts_recover_only_after_file_and_directory_are_synced() {
        for (phase, linked) in [
            (PublicationPhase::BeforeLink, false),
            (PublicationPhase::AfterLink, true),
            (PublicationPhase::DirectorySync, true),
        ] {
            let (temp, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let storage = open(&data);
            let file = data.database_path().with_file_name(NAME);
            // This runs on the fixture's own thread so the existing
            // thread-local publication fault applies to the production helper.
            PUBLICATION_FAULT.set(Some((phase, false)));
            let why = prepare_file(data.root(), None).expect_err("the publication was interrupted");
            assert_eq!(warned_by(why), [UNSAVED]);
            assert_eq!(row(&data), None);
            assert_eq!(file.exists(), linked);
            assert_copies_refused(&storage, temp.path());
            let before = linked.then(|| {
                let original = fs::read_to_string(&file).expect("complete file survived the cut");
                assert!(is_generation(&original));
                PUBLICATION_FAULT.set(Some((PublicationPhase::DirectorySync, false)));
                let why =
                    prepare_file(data.root(), None).expect_err("an adoption owes a directory sync");
                assert_eq!(warned_by(why), [UNSAVED]);
                assert_eq!(row(&data), None);
                assert_eq!(
                    fs::read_to_string(&file).expect("same file after failure"),
                    original
                );
                original
            });
            storage
                .ensure_generation(owner())
                .await
                .expect("retry the start");
            let (id, revision) = pair(&data);
            assert_eq!(revision, 1);
            if let Some(before) = before {
                assert_eq!(id, before);
            }
            storage.close().await.expect("close synthetic storage");
        }
    }

    #[tokio::test]
    async fn uncertain_commit_uses_the_row_and_a_rollback_leaves_the_same_file_for_restart() {
        for (fault, committed) in [
            (CommitFault::CommittedUnknown, true),
            (CommitFault::RolledBackUnknown, false),
        ] {
            let (_temp, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let (storage, control) = test_support::open(data.clone(), StorageOptions::default())
                .expect("open synthetic storage with a commit seam");
            control.arm(fault).expect("arm exactly one commit");
            let outcome = storage.ensure_generation(owner()).await;
            let id = fs::read_to_string(data.database_path().with_file_name(NAME))
                .expect("the file precedes the commit");
            if committed {
                outcome.expect("read-back finds the committed row");
                assert_eq!(row(&data), Some((id.clone(), 1)));
            } else {
                outcome.expect_err("read-back finds the row absent");
                assert_eq!(row(&data), None);
            }
            storage.close().await.expect("close the first writer");

            let storage = open(&data);
            storage.ensure_generation(owner()).await.expect("restart");
            assert_eq!(pair(&data), (id, 1));
            storage.close().await.expect("close the second writer");
        }
    }

    #[tokio::test]
    async fn damage_is_preserved_and_refuses_both_copies() {
        for (stored, companion) in [
            (Some(ID), None),
            (Some(ID), Some(OTHER)),
            (Some("malformed"), Some(ID)),
            (Some(ID), Some("short")),
            (Some(ID), Some("Ab_-0Ab_-0Ab_-0Ab_-0zextra")),
            (Some(ID), Some(concat!("Ab_-0Ab_-0Ab_-0Ab_-0z", "\n"))),
            (None, Some("short")),
            (None, Some("symlink")),
            (Some(ID), Some("hard link")),
        ] {
            let (temp, data) = crate::sqlite::test_data();
            let data = Arc::new(data);
            let storage = open(&data);
            let file = data.database_path().with_file_name(NAME);
            let target = temp.path().join("link-target");
            fs::write(&target, ID).expect("write the invented target");
            match companion {
                Some("symlink") => {
                    std::os::unix::fs::symlink(&target, &file).expect("make fixture link")
                }
                Some("hard link") => fs::hard_link(&target, &file).expect("make fixture hard link"),
                Some(bytes) => fs::write(&file, bytes).expect("write fixture bytes"),
                None => (),
            }
            if let Some(stored) = stored {
                open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                    .expect("open synthetic writer")
                    .execute(
                        "INSERT INTO daemon_config(key, value, revision) VALUES('generation', ?1, 7)",
                        [stored],
                    )
                    .expect("set the generation row");
            }

            let before = fs::symlink_metadata(&file).ok().map(|meta| {
                (
                    meta.ino(),
                    meta.mode(),
                    meta.nlink(),
                    fs::read(&file).expect("fixture bytes"),
                )
            });
            let (warnings, capturing) = capture();
            storage
                .ensure_generation(owner())
                .await
                .expect("copy refusal does not stop this start");
            drop(capturing);
            assert_eq!(warnings.given(), [UNVERIFIED]);
            assert_eq!(row(&data), stored.map(|id| (id.into(), 7)));
            let after = fs::symlink_metadata(&file).ok().map(|meta| {
                (
                    meta.ino(),
                    meta.mode(),
                    meta.nlink(),
                    fs::read(&file).expect("fixture bytes"),
                )
            });
            assert_eq!(before, after);
            assert_copies_refused(&storage, temp.path());
            storage.close().await.expect("close synthetic storage");
        }
    }

    #[tokio::test]
    async fn a_database_read_failure_is_not_evidence_of_absence() {
        let (_temp, data) = crate::sqlite::test_data();
        let data = Arc::new(data);
        let storage = open(&data);
        storage.fail_next_read();
        storage
            .ensure_generation(owner())
            .await
            .expect_err("the startup read failed");
        assert_eq!(row(&data), None);
        assert!(!data.database_path().with_file_name(NAME).exists());
        storage.close().await.expect("close synthetic storage");
    }

    #[tokio::test]
    async fn schema_twelve_migrates_without_a_pair_until_start() {
        use crate::sqlite::migrations::{DiskSpace, SHIPPED_STEPS, apply_migrations};

        let (_temp, data) = crate::sqlite::test_data();
        let mut writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open an invented database");
        let space = DiskSpace::read(&data).expect("measure fixture space");
        apply_migrations(&data, &mut writer, &SHIPPED_STEPS[..12], space)
            .expect("build a schema twelve fixture");
        drop(writer);
        let data = Arc::new(data);
        let storage = open(&data);
        assert_eq!(row(&data), None);
        assert!(!data.database_path().with_file_name(NAME).exists());
        storage
            .ensure_generation(owner())
            .await
            .expect("initialize after migration");
        assert_eq!(pair(&data).1, 1);
        storage.close().await.expect("close synthetic storage");
    }
}

// The restore lifecycle fixtures are qualified in hosted CI.
#[cfg(all(test, target_os = "linux"))]
mod restore_lifecycle {
    use super::{tests::*, *};
    use crate::{
        blob::BlobHash,
        data_dir::{
            Holder, LockKind, RESTORE_MARKER,
            backup::restore::{Kind, manifest},
            stopped::StoppedGuard,
        },
        sqlite::restore::{
            Confirmation, Generations, Preconditions, Staged, abandon_restore, finish, stage,
            swap::{Record, swap},
        },
    };
    use std::{fs, os::unix::fs::MetadataExt, path::Path};

    fn holder(kind: LockKind) -> Holder {
        Holder {
            kind,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        }
    }

    fn stage_and_swap(data: &DataDir, backup: &Path, name: &str) -> Staged {
        let manifest_bytes = fs::read(backup.join("manifest.json")).expect("read backup manifest");
        let backup = ConfinedDir::open(backup).expect("open confined synthetic backup");
        let manifest = manifest::read(
            &backup,
            manifest::Limits {
                bytes: 4096,
                files: 1,
            },
        )
        .expect("inspect the synthetic full backup");
        let files = manifest.entries();
        let pre = Preconditions {
            backup: &backup,
            kind: Kind::Full,
            schema_version: manifest.schema_version,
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
        let staged = stage(data, &pre, 1_767_225_600_000).expect("stage the synthetic backup");
        let digest = BlobHash::of(&manifest_bytes).to_string();
        let record = Record {
            backup: name,
            manifest_sha256: &digest,
            destination_sha256: &"12".repeat(32),
            confirmation: Confirmation::Typed,
        };
        swap(data, &pre, &record, &staged).expect("swap the synthetic staged state");
        staged
    }

    #[tokio::test]
    async fn finishing_restore_rotates_the_pair_and_restart_reuses_it_for_the_next_backup() {
        let (temp, data) = crate::sqlite::test_data();
        seed_project(temp.path(), &data);
        let data = Arc::new(data);
        let storage = open(&data);
        storage
            .ensure_generation(owner())
            .await
            .expect("initialize the source");
        let (source_id, _) = pair(&data);
        let original = back_up(&storage);
        assert!(original.ends_with(&format!("-g{source_id}")));
        storage.close().await.expect("close the source");
        drop(storage);
        drop(data);

        let live = temp.path().join("data");
        let data =
            DataDir::acquire(&live, &holder(LockKind::Restore)).expect("hold the restore lock");
        let staged = stage_and_swap(&data, &live.join("backups").join(&original), &original);
        assert!(live.join(RESTORE_MARKER).exists());
        finish::finish(&data).expect("finish the synthetic restore");
        assert!(!live.join(RESTORE_MARKER).exists());
        let file = live.join(NAME);
        let inode = fs::metadata(&file).expect("stat the rotated file").ino();
        drop(data);

        let data = Arc::new(
            DataDir::acquire(&live, &holder(LockKind::Daemon)).expect("hold the start lock"),
        );
        let storage = open(&data);
        // A restored database has a rollback journal, which a reader cannot
        // convert; the open storage's writer has. This is read before the start
        // establishes the ID, so it is what the restore left.
        let rotated = pair(&data);
        assert_eq!(rotated, (staged.generation, 2));
        assert_ne!(rotated.0, source_id);
        storage
            .ensure_generation(owner())
            .await
            .expect("start the restored project");
        assert_eq!(pair(&data), rotated);
        assert_eq!(fs::metadata(file).expect("stat the same file").ino(), inode);
        let next = back_up(&storage);
        assert!(next.ends_with(&format!("-g{}", rotated.0)));
        assert_ne!(next, original);
        storage.close().await.expect("close restored storage");
    }

    #[tokio::test]
    async fn abandoning_restore_of_an_uninitialized_project_leaves_initialization_to_start() {
        let (temp, source) = crate::sqlite::test_data();
        seed_project(temp.path(), &source);
        let source = Arc::new(source);
        let storage = open(&source);
        storage
            .ensure_generation(owner())
            .await
            .expect("initialize the source");
        let original = back_up(&storage);
        storage.close().await.expect("close the source");
        let backup = temp.path().join("data/backups").join(&original);

        let live = temp.path().join("uninitialized");
        let data =
            DataDir::acquire(&live, &holder(LockKind::Restore)).expect("hold the restore lock");
        seed_project(temp.path(), &data);
        assert_eq!(row(&data), None);
        assert!(!live.join(NAME).exists());
        let staged = stage_and_swap(&data, &backup, &original);
        assert!(live.join(RESTORE_MARKER).exists());
        drop(data);
        let guard = StoppedGuard::acquire(&live).expect("hold the stopped directory");
        assert!(
            abandon_restore::abandon(guard, &holder(LockKind::Restore))
                .expect("abandon synthetic restore")
        );
        assert!(!live.join(RESTORE_MARKER).exists());

        let data = Arc::new(
            DataDir::acquire(&live, &holder(LockKind::Daemon)).expect("hold the start lock"),
        );
        assert_eq!(row(&data), None);
        assert!(!live.join(NAME).exists());
        let storage = open(&data);
        storage
            .ensure_generation(owner())
            .await
            .expect("first start after abandonment");
        let (id, revision) = pair(&data);
        assert_eq!(revision, 1);
        assert_ne!(id, staged.generation);
        storage.close().await.expect("close restored storage");
    }
}
