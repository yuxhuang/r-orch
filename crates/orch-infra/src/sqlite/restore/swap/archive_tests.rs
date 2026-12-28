//! The archive import's marker publication. Invented data only: each case makes
//! its own source project, destination and project directory in temporary
//! folders.
use super::*;
use crate::{
    data_dir::DataDir,
    sqlite::restore::{
        marker::{Standing, archive::ArchiveDirection, archive::ArchiveMarker},
        recover::{
            Route,
            archive::{
                abandon::abandon_held,
                binding::Selection,
                record,
                resume::{resume, resume_held},
                resume_published, transfer, writer,
            },
        },
        swap::archive::{publish, publish_forward},
    },
};
use std::path::Path;

/// What the source's database records, and no publication may install.
const SOURCE: &str = "/synthetic/source project";
const ARCHIVE: &str = "9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a9a";
const RECORDED: &str = "SELECT value FROM daemon_config WHERE key='project-directory'";

fn holder() -> Holder {
    Holder {
        kind: LockKind::Restore,
        pid: std::process::id(),
        started_at: "2026-01-02T00:00:00Z".into(),
        binary_version: "test".into(),
        executable: "synthetic".into(),
    }
}

fn private_directory(path: &Path) {
    fs::create_dir(path).expect("create a synthetic directory");
    fs::set_permissions(path, PermissionsExt::from_mode(0o700)).expect("keep it private");
}

/// The extracted input of an archive: the backup's files, each private.
fn extract(backup: &Path, input: &Path) {
    private_directory(input);
    // Ordered by path, so each directory comes before what is in it.
    for (path, (_, bytes)) in tree(backup) {
        if backup.join(&path).is_dir() {
            private_directory(&input.join(path));
        } else {
            private(&input.join(path), &bytes);
        }
    }
}

/// A backup of a project at [`SOURCE`].
async fn source() -> Fixture {
    let mut fixture = Fixture::new().await;
    fixture.tamper(&format!(
        "INSERT OR REPLACE INTO daemon_config(key,value,revision)
           VALUES('project-directory','{SOURCE}',4)"
    ));
    fixture.write_manifest("full");
    fixture
}

/// An archive import as far as its staged database: a destination with no
/// database, the backup extracted beside it, the consent recorded and the copy
/// staged under one lock.
struct Archive {
    temp: tempfile::TempDir,
    source: Fixture,
    data: DataDir,
    home: PathBuf,
    project: PathBuf,
    confirmed: record::Record,
    staged: Staged,
}

impl Archive {
    async fn new() -> Self {
        Self::staged_for(|confirmed| Some(confirmed.to_owned())).await
    }

    /// `bound` gives what staging binds, from the confirmed directory.
    async fn staged_for(bound: impl FnOnce(&str) -> Option<String>) -> Self {
        let source = source().await;
        let temp = tempfile::tempdir().expect("create a destination");
        let base = temp.path().canonicalize().expect("resolve the destination");
        let data = acquire(&base.join("data"));
        writer::create_scratch(&data).expect("create the recovery scratch");
        let input = base.join("data/archive-recovery/input");
        extract(&source.backup, &input);
        let (project, home) = (base.join("project"), base.join("home"));
        private_directory(&project);
        private_directory(&project.join(".orchestry"));
        private_directory(&home);
        let tasks = ["tsk_test1".to_owned()];
        let confirmed = writer::confirm(
            &Selection {
                data: &data,
                data_home: &home,
                project_dir: &project,
            },
            &writer::Import {
                project_id: "p",
                archive_sha256: ARCHIVE,
                task_ids: &tasks,
            },
            |_| Ok(()),
        )
        .expect("record the consent");
        let bound = bound(&confirmed.project_dir.path);
        let staged = preconditions(&source, &input, bound.as_deref(), |pre| {
            stage(&data, pre, NOW)
        })
        .expect("stage the extracted backup");
        Self {
            temp,
            source,
            data,
            home,
            project,
            confirmed,
            staged,
        }
    }

    fn root(&self) -> PathBuf {
        self.data
            .database_path()
            .parent()
            .expect("a data directory")
            .to_owned()
    }

    fn input(&self) -> PathBuf {
        self.root().join("archive-recovery/input")
    }

    fn staging(&self) -> PathBuf {
        self.root().join(&self.staged.directory)
    }

    fn publish_with(&self, kind: Kind, gate: Gate<'_>) -> Result<ArchiveMarker> {
        let input = self.input();
        let manifest = measure(&input.join("manifest.json")).1;
        let record = Record {
            backup: "synthetic-archive",
            manifest_sha256: &manifest,
            destination_sha256: &"12".repeat(32),
            confirmation: Confirmation::Typed,
        };
        preconditions(&self.source, &input, None, |pre| {
            pre.kind = kind;
            publish_forward(
                &self.data,
                pre,
                &record,
                &self.staged,
                &self.confirmed,
                gate,
            )
        })
    }

    fn publish(&self) -> Result<ArchiveMarker> {
        self.publish_with(Kind::Full, &mut |_| Ok(()))
    }

    /// Refused before any step, with the whole data directory as it was.
    #[track_caller]
    fn refuses(&self, kind: Kind, reason: &str) {
        let before = tree(&self.root());
        let error = self
            .publish_with(kind, &mut |step| panic!("a step after a refusal: {step:?}"))
            .expect_err(reason)
            .to_string();
        assert!(error.contains(reason), "{reason}: {error}");
        assert_eq!(tree(&self.root()), before, "{reason}");
    }

    fn marker_bytes(&self) -> Option<Vec<u8>> {
        fs::read(self.root().join(MARKER)).ok()
    }

    /// The lock is let go, as a stopped process leaves it, and `--continue`'s
    /// landed restart and member moves run to their end.
    fn restart(self) {
        let root = self.root();
        let Self {
            temp,
            data,
            home,
            project,
            confirmed,
            staged,
            ..
        } = self;
        drop(data);
        let resumed = resume(&root, &holder(), &home, &project)
            .expect("admit the unfinished import")
            .expect("a standing marker");
        assert!(matches!(resumed.layout.route, Route::MoveForward(_)));
        let finished =
            transfer::finish_members(resumed, &home, &project).expect("move the members");
        assert_eq!(finished.layout.route, Route::FinalCheck);
        assert_eq!(
            finished.layout.marker.direction(),
            ArchiveDirection::Forward
        );
        assert_eq!(finished.layout.marker.project_id(), "p");
        assert_eq!(finished.layout.marker.archive_sha256(), ARCHIVE);
        assert_eq!(finished.record.project_dir, confirmed.project_dir);
        assert_eq!(measure(&root.join("orch.db")).1, staged.database_sha256);
        assert_eq!(
            text(&root.join("orch.db"), RECORDED),
            confirmed.project_dir.path
        );
        assert_eq!(
            text(&root.join("archive-recovery/input/orch.db"), RECORDED),
            SOURCE
        );
        let held = DataDir::acquire(&root, &holder()).expect_err("the import holds the lock");
        assert!(matches!(held, DataDirError::Held(_)), "{held}");
        drop(temp);
    }
}

fn preconditions<T>(
    source: &Fixture,
    input: &Path,
    project_directory: Option<&str>,
    run: impl FnOnce(&mut Preconditions<'_>) -> T,
) -> T {
    let backup = ConfinedDir::open(input).expect("open the extracted input");
    let files: Vec<_> = source
        .files
        .iter()
        .map(|(name, size, sha256)| Entry {
            name,
            size: *size,
            sha256,
        })
        .collect();
    run(&mut Preconditions {
        backup: &backup,
        kind: Kind::Full,
        schema_version: source.schema as u32,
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
        project_directory,
    })
}

#[tokio::test]
async fn an_archive_import_publishes_a_format_2_marker_and_moves_nothing() {
    let archive = Archive::new().await;
    let root = archive.root();
    let before = tree(&root);
    let known = [(
        fs::metadata(&root).expect("read the data directory").ino(),
        "root",
    )];
    let mut trace = Vec::new();

    let published = archive
        .publish_with(Kind::Full, &mut |step| {
            trace.push(label(&step, &known));
            Ok(())
        })
        .expect("publish the first marker");

    assert_eq!(
        trace,
        ["write marker", "sync file", "publish marker", "sync root"]
    );
    let bytes = archive.marker_bytes().expect("a standing marker");
    assert!(matches!(
        Standing::decode(&bytes).expect("a known format"),
        Standing::Archive(read) if read == published
    ));
    assert!(Marker::decode(&bytes).is_err());
    assert_eq!(
        fs::metadata(root.join(MARKER))
            .expect("read the marker")
            .mode()
            & 0o7777,
        0o600
    );
    assert_eq!(published.direction(), ArchiveDirection::Forward);
    assert_eq!(published.project_id(), "p");
    assert_eq!(published.archive_sha256(), ARCHIVE);
    let fields = published.common();
    assert_eq!(fields.staging_directory(), archive.staged.directory);
    assert_eq!(fields.pre_restore_directory(), archive.staged.pre_restore);
    assert_eq!(fields.database_sha256, archive.staged.database_sha256);
    assert_eq!(fields.generation, archive.staged.generation);
    assert_eq!(fields.lineage, archive.staged.lineage);
    assert_eq!(
        fields.replaced,
        [false, false, false, true, true, true, false]
    );
    assert_eq!(fields.staged, [true, false, false, true, true, true, true]);
    // The marker is the one thing that the publication added or changed.
    let mut after = tree(&root);
    after
        .remove(Path::new(MARKER))
        .expect("the marker is in the tree");
    assert_eq!(after, before);
    let held = DataDir::acquire(&root, &holder()).expect_err("the publisher holds the lock");
    assert!(matches!(held, DataDirError::Held(_)), "{held}");
}

#[tokio::test]
async fn a_published_import_restarts_into_its_moves_with_the_confirmed_binding() {
    let archive = Archive::new().await;
    archive.publish().expect("publish the first marker");
    archive.restart();
}

#[tokio::test]
async fn the_first_run_goes_from_its_marker_to_its_moves_under_one_lock() {
    let archive = Archive::new().await;
    archive.publish().expect("publish the first marker");
    let root = archive.root();
    let Archive {
        temp,
        data,
        home,
        project,
        confirmed,
        staged,
        ..
    } = archive;

    let resumed = resume_held(data, &home, &project)
        .expect("admit the first run")
        .expect("a standing marker");
    let finished = transfer::finish_members(resumed, &home, &project).expect("move the members");

    assert_eq!(finished.layout.route, Route::FinalCheck);
    assert_eq!(measure(&root.join("orch.db")).1, staged.database_sha256);
    assert_eq!(
        text(&root.join("orch.db"), RECORDED),
        confirmed.project_dir.path
    );
    let held = DataDir::acquire(&root, &holder()).expect_err("never let go");
    assert!(matches!(held, DataDirError::Held(_)), "{held}");
    drop(temp);
}

#[tokio::test]
async fn the_published_import_keeps_its_lock_through_discovery_and_retirement() {
    let archive = Archive::new().await;
    archive.publish().expect("publish the first marker");
    let root = archive.root();
    let Archive {
        temp,
        data,
        home,
        project,
        staged,
        ..
    } = archive;
    let original_holder = fs::read(root.join("orch.lock")).expect("the original holder record");

    let data = resume_published(data, &home, &project).expect("finish the import");

    assert!(!root.join(MARKER).exists());
    assert!(!root.join("archive-recovery").exists());
    assert_eq!(measure(&root.join("orch.db")).1, staged.database_sha256);
    assert!(project.join(".orch-project").is_file());
    assert_eq!(
        fs::read(root.join("orch.lock")).expect("the holder record"),
        original_holder
    );
    let held = DataDir::acquire(&root, &holder()).expect_err("custody is still held");
    assert!(matches!(held, DataDirError::Held(_)), "{held}");
    drop(data);
    DataDir::acquire(&root, &holder()).expect("the caller can release custody");
    drop(temp);
}

#[tokio::test]
async fn the_first_run_refuses_a_missing_archive_marker() {
    let archive = Archive::new().await;
    let root = archive.root();
    let before = tree(&root);
    let Archive {
        temp,
        data,
        home,
        project,
        ..
    } = archive;

    let error = resume_published(data, &home, &project)
        .expect_err("a published import without a marker must fail");

    assert!(
        error
            .to_string()
            .contains("the published archive marker disappeared")
    );
    assert_eq!(tree(&root), before);
    assert!(!project.join(".orch-project").exists());
    drop(temp);
}

#[tokio::test]
async fn a_published_import_can_be_abandoned_and_retired_under_its_lock() {
    let archive = Archive::new().await;
    archive.publish().expect("publish the first marker");
    let root = archive.root();
    let Archive {
        temp,
        data,
        home,
        project,
        ..
    } = archive;

    let data = abandon_held(data, &home, &project)
        .expect("abandon and retire")
        .expect("a standing marker");

    assert!(!root.join(MARKER).exists());
    assert!(!root.join("orch.db").exists());
    assert!(!root.join("archive-recovery").exists());
    assert!(!project.join(".orch-project").exists());
    let held = DataDir::acquire(&root, &holder()).expect_err("custody is still held");
    assert!(matches!(held, DataDirError::Held(_)), "{held}");
    drop(data);
    DataDir::acquire(&root, &holder()).expect("the caller can release custody");
    drop(temp);
}

#[tokio::test]
async fn a_stop_at_each_publication_step_leaves_no_marker_or_a_resumable_one() {
    // Writing, syncing and renaming the temporary file, then the directory sync.
    for failing in 0..4 {
        let archive = Archive::new().await;
        let mut done = 0;
        let error = archive
            .publish_with(Kind::Full, &mut |_| {
                done += 1;
                if done == failing + 1 {
                    return Err(io::Error::other("synthetic stop"));
                }
                Ok(())
            })
            .expect_err("the stop")
            .to_string();
        assert!(error.contains("synthetic stop"), "{failing}: {error}");
        assert_eq!(archive.marker_bytes().is_some(), failing == 3, "{failing}");
        assert!(!archive.root().join("orch.db").exists(), "{failing}");
        assert!(archive.staging().join("orch.db").exists(), "{failing}");
        if failing == 3 {
            archive.refuses(Kind::Full, "a marker of an unfinished restore stands");
        } else {
            archive.publish().expect("publish after the stop");
        }
        archive.restart();
    }
}

#[tokio::test]
async fn without_a_marker_a_restart_has_nothing_to_resume() {
    let archive = Archive::new().await;
    let root = archive.root();
    let Archive {
        temp,
        data,
        home,
        project,
        ..
    } = archive;
    drop(data);
    let resumed = resume(&root, &holder(), &home, &project).expect("no unfinished import");
    assert!(resumed.is_none());
    assert!(!root.join("orch.db").exists());
    drop(temp);
}

#[tokio::test]
async fn a_publication_is_refused_before_any_write() {
    let archive = Archive::new().await;
    for name in ["orch.db", "orch.db-wal", "orch.db-shm", "orch.db-journal"] {
        private(&archive.root().join(name), b"synthetic");
        archive.refuses(Kind::Full, &format!("the destination holds {name}"));
        fs::remove_file(archive.root().join(name)).expect("remove the planted file");
    }

    let database = archive.staging().join("orch.db");
    let staged = fs::read(&database).expect("read the staged database");
    fs::write(&database, [&staged[..], b"x"].concat()).expect("change the staged database");
    archive.refuses(
        Kind::Full,
        "the staged database changed after it was staged",
    );
    fs::write(&database, staged).expect("put the staged database back");

    let lock = archive.root().join("orch.lock");
    let aside = archive.root().join("orch.lock.aside");
    fs::rename(&lock, &aside).expect("move the lock aside");
    private(&lock, b"");
    archive.refuses(Kind::Full, "lock inode changed");
    fs::rename(&aside, &lock).expect("put the lock back");

    // A database-only layout in staging, so that only the kind is wrong.
    for directory in ["blobs", "repos"] {
        fs::remove_dir_all(archive.staging().join(directory)).expect("remove a staged member");
    }
    archive.refuses(Kind::DatabaseOnly, "an archive holds a full backup");
}

#[tokio::test]
async fn a_staged_database_without_the_confirmed_directory_is_never_published() {
    // The source's recorded directory, and one that nobody confirmed.
    for bound in [None, Some("/synthetic/another project".to_owned())] {
        let archive = Archive::staged_for(|_| bound).await;
        archive.refuses(Kind::Full, "does not hold the confirmed project directory");
    }

    let mut archive = Archive::new().await;
    archive.confirmed.project_dir.path = "/synthetic/another project".into();
    archive.refuses(Kind::Full, "does not hold the confirmed project directory");
}

#[tokio::test]
async fn a_lock_replaced_while_the_marker_is_written_stops_its_publication() {
    let archive = Archive::new().await;
    let root = archive.root();
    let error = archive
        .publish_with(Kind::Full, &mut |step| {
            if matches!(step, Step::PublishMarker) {
                fs::rename(root.join("orch.lock"), root.join("orch.lock.aside"))?;
                private(&root.join("orch.lock"), b"");
            }
            Ok(())
        })
        .expect_err("the lock changed")
        .to_string();
    assert!(error.contains("lock inode changed"), "{error}");
    assert_eq!(archive.marker_bytes(), None);
}

#[tokio::test]
async fn a_later_version_replaces_only_the_admitted_bytes() {
    let archive = Archive::new().await;
    let first = archive.publish().expect("publish the first marker");
    let standing = archive.marker_bytes().expect("a standing marker");
    for turned in [first.discovery(), first.back()] {
        let turned = turned.expect("a forward marker turns");
        let error = publish(
            &archive.data,
            &turned,
            Some(b"other bytes"),
            &mut |_| Ok(()),
        )
        .expect_err("other bytes were admitted")
        .to_string();
        assert!(error.contains("changed after it was admitted"), "{error}");
        assert_eq!(archive.marker_bytes(), Some(standing.clone()));

        let published = publish(&archive.data, &turned, Some(&standing), &mut |_| Ok(()))
            .expect("replace the admitted bytes");
        assert_eq!(archive.marker_bytes(), Some(published.clone()));
        assert_eq!(
            ArchiveMarker::decode(&published).expect("a format 2 marker"),
            turned
        );
        fs::write(archive.root().join(MARKER), &standing).expect("stand the forward marker");
    }
}

#[tokio::test]
async fn the_third_read_sees_the_source_directory_and_the_stamp_binds_the_selected_one() {
    let source = source().await;
    let seen = std::cell::RefCell::new(Vec::new());
    let third = |database: &Path| -> Result<()> {
        seen.borrow_mut().push(text(database, RECORDED));
        Ok(())
    };
    let staged = preconditions(
        &source,
        &source.backup,
        Some("/synthetic/selected project"),
        |pre| {
            stage_checked(
                &source.data,
                pre,
                NOW,
                SCRATCH.into(),
                Some(&third),
                &mut |fd| nix::unistd::fsync(fd).map_err(io::Error::from),
                &mut |_, _| Ok(()),
            )
        },
    )
    .expect("stage the synthetic backup");

    assert_eq!(*seen.borrow(), [SOURCE]);
    let database = source.root().join(SCRATCH).join("orch.db");
    assert_eq!(text(&database, RECORDED), "/synthetic/selected project");
    assert_eq!(measure(&database).1, staged.database_sha256);
}
