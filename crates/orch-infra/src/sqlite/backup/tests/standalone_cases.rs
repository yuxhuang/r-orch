use super::*;
use crate::data_dir::backup::admission::{self, Refusal};
use crate::sqlite::backup::standalone::{Standalone, run_with};
use std::cell::Cell;

mod entry;
mod round_trip;
mod settlement;

const FLOOR: u64 = 5 << 30;

fn room(bytes: u64) -> io::Result<DiskSpace> {
    Ok(DiskSpace {
        total: 100 << 30,
        available: FLOOR + bytes,
    })
}

fn job<'a>(
    f: &'a Fixture,
    keeper: &'a ConnectionHandle<'a>,
    state: &'a FailureState,
) -> Standalone<'a> {
    Standalone {
        data: &f.data,
        project: "p",
        generation: GENERATION,
        exclusion: &f.exclusion,
        keeper,
        state,
        proceed: &|_| Ok(()),
    }
}

struct Sibling {
    path: std::path::PathBuf,
    dev: u64,
    ino: u64,
}

impl Sibling {
    fn seed(f: &Fixture) -> Self {
        let path = f.backups().join("synthetic-sibling");
        fs::create_dir(&path).unwrap();
        fs::write(path.join("canary"), b"untouched").unwrap();
        let meta = fs::metadata(&path).unwrap();
        Self {
            path,
            dev: meta.dev(),
            ino: meta.ino(),
        }
    }

    fn remains_alone(&self, f: &Fixture) {
        assert_eq!(entries(f.backups()), ["synthetic-sibling"]);
        let meta = fs::metadata(&self.path).unwrap();
        assert_eq!((meta.dev(), meta.ino()), (self.dev, self.ino));
        assert_eq!(fs::read(self.path.join("canary")).unwrap(), b"untouched");
    }
}

#[test]
fn pinned_snapshot_round_trips_with_one_copy_of_the_shared_blob() {
    let f = Fixture::new();
    let bytes = vec![b'x'; 65_537];
    let hash = f.create_blob(&bytes);
    let late = f.create_blob(b"late object");
    let writer = f.writer();
    register(&writer, "p", &hash, bytes.len());
    attachment(&writer, &hash);
    writer
        .execute(
            "INSERT INTO task_attachments VALUES ('p','same-blob','second',?1)",
            [&hash],
        )
        .unwrap();
    let state = FailureState::new();
    let measured = Cell::new(0);
    let copy = run_with(&job(&f, &writer, &state), || {
        measured.set(measured.get() + 1);
        if measured.get() == 1 {
            // Admission runs with the snapshot pinned and before output exists.
            assert!(entries(f.backups()).is_empty());
            register(&writer, "p", &late, b"late object".len());
            assert_eq!(
                writer
                    .execute(
                        "UPDATE task_attachments SET sha256=?1 WHERE task_id='task'",
                        [&late],
                    )
                    .unwrap(),
                1
            );
        }
        room(1 << 20)
    })
    .unwrap();
    assert_eq!(measured.get(), 2);
    assert!(state.failure().is_none());
    assert_eq!(entries(f.backups()), [copy.directory.as_str()]);
    let root = f.backups().join(&copy.directory);
    assert!(entries(&root.join("repos")).is_empty());
    manifest_matches(&root, &copy);
    assert_eq!(copy.files.len(), 2);
    assert_eq!(fs::read(root.join(blob_name(&hash))).unwrap(), bytes);
    assert!(!root.join(blob_name(&late)).exists());
    let backup = ConfinedDir::open(&root).unwrap();
    let manifest = restore::manifest::read(
        &backup,
        restore::manifest::Limits {
            bytes: 1024,
            files: 2,
        },
    )
    .unwrap();
    assert_eq!(manifest.schema_version, copy.schema_version);
    let scratch = tempfile::tempdir().unwrap();
    restore::copy_into(
        &backup,
        restore::Kind::Full,
        &manifest.entries(),
        &ConfinedDir::open(scratch.path()).unwrap(),
    )
    .unwrap();
    assert_eq!(entries(scratch.path()), ["blobs", "orch.db", "repos"]);
    assert!(entries(&scratch.path().join("repos")).is_empty());
    assert_eq!(
        fs::read(scratch.path().join(blob_name(&hash))).unwrap(),
        bytes
    );
    let db = Connection::open_with_flags(
        scratch.path().join("orch.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    let registrations = |db: &Connection| {
        db.query_row("SELECT count(*) FROM blobs", [], |row| row.get::<_, u32>(0))
            .unwrap()
    };
    let refs_to = |db: &Connection, sha: &str| {
        db.query_row(
            "SELECT count(*) FROM task_attachments WHERE sha256=?1",
            [sha],
            |row| row.get::<_, u32>(0),
        )
        .unwrap()
    };
    assert_eq!(
        (registrations(&db), refs_to(&db, &hash), refs_to(&db, &late)),
        (1, 2, 0)
    );
    assert_eq!(
        (
            registrations(&writer),
            refs_to(&writer, &hash),
            refs_to(&writer, &late)
        ),
        (2, 1, 1)
    );
    for view in [&db, &*writer] {
        let counts = view
            .query_row(
                "SELECT (SELECT count(*) FROM runs), (SELECT count(*) FROM leases),
                    (SELECT count(*) FROM intents)",
                [],
                |row| {
                    Ok((
                        row.get::<_, u32>(0)?,
                        row.get::<_, u32>(1)?,
                        row.get::<_, u32>(2)?,
                    ))
                },
            )
            .unwrap();
        assert_eq!(counts, (0, 0, 0));
    }
}

#[test]
fn fresh_admission_measures_remaining_bytes_at_each_cut() {
    let f = Fixture::new();
    let sibling = Sibling::seed(&f);
    let writer = f.writer();
    let state = FailureState::new();
    let job = job(&f, &writer, &state);
    let pages = writer
        .pragma_query_value(None, "page_count", |r| r.get(0))
        .unwrap();
    let page_size = writer
        .pragma_query_value(None, "page_size", |r| r.get(0))
        .unwrap();
    let charge = admission::backup_bytes(pages, page_size, []).unwrap();
    let copy = run_with(&job, || room(charge)).unwrap();
    let root = f.backups().join(copy.directory);
    let manifest = fs::metadata(root.join(MANIFEST)).unwrap().len();
    fs::remove_dir_all(root).unwrap();

    for (bytes, expected) in [
        ([charge - 1, manifest], 1),
        ([charge, manifest - 1], 2),
        ([charge, manifest], 2),
    ] {
        let calls = Cell::new(0);
        let result = run_with(&job, || {
            let index = calls.get();
            calls.set(index + 1);
            if index == 0 {
                sibling.remains_alone(&f);
            } else {
                let root = attempt(f.backups(), "synthetic-sibling");
                assert!(root.join("orch.db").is_file());
                assert!(!root.join(MANIFEST).exists());
            }
            room(bytes[index])
        });
        assert_eq!(calls.get(), expected);
        if bytes == [charge, manifest] {
            let copy = result.unwrap();
            assert_eq!(entries(f.backups()).len(), 2);
            manifest_matches(&f.backups().join(&copy.directory), &copy);
        } else {
            let failure = result.unwrap_err();
            let SqliteError::Io(error) = failure.cause else {
                panic!("expected quota refusal")
            };
            assert!(
                matches!(error.get_ref().and_then(|cause| cause.downcast_ref()), Some(Refusal::Space { needed, free }) if *free + 1 == *needed)
            );
            assert!(failure.cleanup.is_none());
            sibling.remains_alone(&f);
        }
    }
}

#[test]
fn nonempty_repositories_refuse_before_creating_an_attempt() {
    let f = Fixture::new();
    let sibling = Sibling::seed(&f);
    let writer = f.writer();
    let repos = f.data.root().open_dir("repos").unwrap();
    repos.create_dir("synthetic.git").unwrap();
    PROBE.set(Some(Box::new(|phase| {
        assert_ne!(phase, Phase::Created);
        Ok(())
    })));
    let result = run_with(&job(&f, &writer, &FailureState::new()), || {
        panic!("unexpected measurement")
    });
    PROBE.set(None);
    let failure = result.unwrap_err();
    assert!(failure.cause.to_string().contains("empty 1.1 repositories"));
    assert!(failure.cleanup.is_none());
    sibling.remains_alone(&f);
    assert!(repos.open_dir("synthetic.git").is_ok());
}

#[test]
fn a_link_or_substituted_backup_parent_is_refused_before_output() {
    for link in [false, true] {
        let f = Fixture::new();
        let sibling = Sibling::seed(&f);
        let writer = f.writer();
        let moved = f.backups().with_file_name("moved-backups");
        if link {
            fs::rename(f.backups(), &moved).unwrap();
            symlink(&moved, f.backups()).unwrap();
        }
        let failure = run_with(&job(&f, &writer, &FailureState::new()), || {
            assert!(!link, "a linked parent must refuse before measuring");
            fs::rename(f.backups(), &moved).unwrap();
            fs::create_dir(f.backups()).unwrap();
            room(1 << 20)
        })
        .unwrap_err();
        let message = failure.cause.to_string();
        assert!(message.contains("backups/"));
        assert!(message.contains("while stopped and idle"));
        assert!(message.contains(if link {
            "could not be verified"
        } else {
            "identity changed"
        }));
        assert!(failure.cleanup.is_none());
        assert_eq!(entries(&moved), ["synthetic-sibling"]);
        let kept = moved.join(sibling.path.file_name().unwrap());
        assert_eq!(fs::metadata(&kept).unwrap().ino(), sibling.ino);
        assert_eq!(fs::read(kept.join("canary")).unwrap(), b"untouched");
        if !link {
            assert!(entries(f.backups()).is_empty());
        }
    }
}

#[test]
fn corrupt_blob_cleanup_preserves_sibling_and_reports_failed_parent_sync() {
    for failed_sync in [false, true] {
        let f = Fixture::new();
        let sibling = Sibling::seed(&f);
        let writer = f.writer();
        let hash = f.create_blob(b"before");
        register(&writer, "p", &hash, 6);
        fs::write(f.blob_path(&hash), b"broken").unwrap();
        let backups = f.backups().to_path_buf();
        let saw_copy = std::rc::Rc::new(Cell::new(false));
        let observed = saw_copy.clone();
        PROBE.set(Some(Box::new(move |phase| {
            if phase == Phase::BeforeBlobFile {
                let path = attempt(&backups, "synthetic-sibling");
                assert!(path.join("orch.db").is_file());
                assert!(!path.join(MANIFEST).exists());
                observed.set(true);
            }
            if failed_sync && phase == Phase::CleanupParentSync {
                return Err(io::Error::other("synthetic cleanup sync failure"));
            }
            Ok(())
        })));
        let result = run_with(&job(&f, &writer, &FailureState::new()), || room(1 << 20));
        PROBE.set(None);
        let failure = result.unwrap_err();
        assert!(saw_copy.get());
        assert!(
            failure
                .cause
                .to_string()
                .contains("disagrees with its registration")
        );
        assert_eq!(failure.cleanup.is_some(), failed_sync);
        if let Some(cleanup) = failure.cleanup {
            assert!(cleanup.directory.ends_with(&format!("-g{GENERATION}")));
            assert!(
                cleanup
                    .error
                    .to_string()
                    .contains("synthetic cleanup sync failure")
            );
        }
        sibling.remains_alone(&f);
        assert_eq!(fs::read(f.blob_path(&hash)).unwrap(), b"broken");
    }
}
