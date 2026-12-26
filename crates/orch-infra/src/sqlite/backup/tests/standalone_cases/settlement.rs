//! R75 settlement: what a stopped or failed standalone backup leaves behind, and
//! that the next call still produces a restorable copy.
//!
//! A stop here is simulated: `proceed` answers with an error and no operation has
//! failed. The sync failures are injected where the sync is called. No test
//! produces a failure of the device or the filesystem's own `fsync`.
use super::*;
use rusqlite::types::Value;
use std::cell::RefCell;

const STOP: &str = "simulated stop";

type Blobs = Vec<(String, &'static [u8])>;
type Rows = Vec<(String, Vec<Vec<Value>>)>;

/// Two registered objects, each with its own attachment.
fn seed(f: &Fixture, writer: &Connection) -> Blobs {
    [&b"first synthetic object"[..], b"second synthetic object"]
        .into_iter()
        .map(|bytes| {
            let hash = f.create_blob(bytes);
            register(writer, "p", &hash, bytes.len());
            writer
                .execute(
                    "INSERT INTO task_attachments VALUES ('p','task',?1,?1)",
                    [&hash],
                )
                .unwrap();
            (hash, bytes)
        })
        .collect()
}

/// Every row of every table, in an order both databases share.
fn rows(db: &Connection) -> Rows {
    let tables: Vec<String> = db
        .prepare("SELECT name FROM sqlite_schema WHERE type='table' ORDER BY name")
        .unwrap()
        .query_map([], |row| row.get(0))
        .unwrap()
        .collect::<rusqlite::Result<_>>()
        .unwrap();
    tables
        .into_iter()
        .map(|table| {
            let select = format!("SELECT * FROM \"{table}\"");
            let width = db.prepare(&select).unwrap().column_count();
            let order: Vec<_> = (1..=width).map(|column| column.to_string()).collect();
            let found = db
                .prepare(&format!("{select} ORDER BY {}", order.join(",")))
                .unwrap()
                .query_map([], |row| {
                    (0..width)
                        .map(|at| row.get::<_, Value>(at))
                        .collect::<rusqlite::Result<Vec<_>>>()
                })
                .unwrap()
                .collect::<rusqlite::Result<_>>()
                .unwrap();
            (table, found)
        })
        .collect()
}

fn files_under(dir: &Path) -> usize {
    if !dir.exists() {
        return 0;
    }
    fs::read_dir(dir)
        .unwrap()
        .map(|entry| {
            let path = entry.unwrap().path();
            if path.is_dir() { files_under(&path) } else { 1 }
        })
        .sum()
}

/// What the unfinished attempt holds.
#[derive(Debug, PartialEq, Eq)]
struct Partial {
    database: bool,
    blobs: usize,
    manifest: bool,
}

fn partial(backups: &Path) -> Partial {
    let root = attempt(backups, "synthetic-sibling");
    Partial {
        database: root.join("orch.db").is_file(),
        blobs: files_under(&root.join("blobs")),
        manifest: root.join(MANIFEST).exists(),
    }
}

fn held(exclusion: &DeletionExclusion) -> bool {
    format!("{exclusion:?}") != format!("{:?}", DeletionExclusion::default())
}

fn is_the_stop(cause: &SqliteError) -> bool {
    matches!(cause, SqliteError::Io(error)
        if error.kind() == io::ErrorKind::Interrupted && error.to_string() == STOP)
}

/// Read `copy` back through the restore manifest reader into scratch, and hold
/// it to the source: every row, every object and no repository.
fn restores_to_source(f: &Fixture, source: &Connection, blobs: &Blobs, copy: &BackupCopy) {
    let root = f.backups().join(&copy.directory);
    manifest_matches(&root, copy);
    let backup = ConfinedDir::open(&root).unwrap();
    let manifest = restore::manifest::read(
        &backup,
        restore::manifest::Limits {
            bytes: 4096,
            files: 1 + blobs.len(),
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
    assert_eq!(files_under(&scratch.path().join("blobs")), blobs.len());
    for (hash, bytes) in blobs {
        assert_eq!(
            fs::read(scratch.path().join(blob_name(hash))).unwrap(),
            *bytes
        );
    }
    let restored = Connection::open_with_flags(
        scratch.path().join("orch.db"),
        OpenFlags::SQLITE_OPEN_READ_ONLY,
    )
    .unwrap();
    // Equal rows would mean nothing if the source held none.
    let attachments: u32 = restored
        .query_row("SELECT count(*) FROM task_attachments", [], |row| {
            row.get(0)
        })
        .unwrap();
    assert_eq!(attachments as usize, blobs.len());
    assert_eq!(rows(&restored), rows(source));
}

/// Release the data directory's lock and take it again, as a restarted daemon
/// does. The deletion exclusion lives in memory, so it starts afresh.
fn restart(f: Fixture) -> Fixture {
    let Fixture {
        data,
        _temp,
        backups,
        exclusion: _,
    } = f;
    drop(data);
    Fixture {
        data: acquire(_temp.path()),
        _temp,
        backups,
        exclusion: DeletionExclusion::default(),
    }
}

#[test]
fn a_simulated_stop_before_the_manifest_leaves_no_attempt_and_the_next_backup_restores_the_source()
{
    // The step refused, which arrival at it, and the blobs the attempt then holds.
    for (step, arrival, copied) in [
        ("copying the database", 1, 0),
        ("copying a blob", 2, 1),
        ("syncing the backup", 1, 2),
        ("publishing the backup", 1, 2),
    ] {
        let f = Fixture::new();
        let sibling = Sibling::seed(&f);
        let writer = f.writer();
        let blobs = seed(&f, &writer);
        let before = rows(&writer);
        let state = FailureState::new();
        let arrivals = Cell::new(0);
        let at_stop = RefCell::new(None);
        let stop = |now: &'static str| {
            if now == step {
                arrivals.set(arrivals.get() + 1);
                if arrivals.get() == arrival {
                    *at_stop.borrow_mut() = Some((held(&f.exclusion), partial(f.backups())));
                    return Err(io::Error::new(io::ErrorKind::Interrupted, STOP));
                }
            }
            Ok(())
        };
        let stopped = Standalone {
            proceed: &stop,
            ..job(&f, &writer, &state)
        };

        let failure = run_with(&stopped, || room(1 << 20)).unwrap_err();

        assert_eq!(
            at_stop.take(),
            Some((
                true,
                Partial {
                    database: true,
                    blobs: copied,
                    manifest: false
                }
            )),
            "{step}"
        );
        assert!(is_the_stop(&failure.cause), "{step}: {}", failure.cause);
        assert!(failure.cleanup.is_none(), "{step}");
        assert!(!held(&f.exclusion), "{step}");
        assert!(state.failure().is_none(), "{step}");
        sibling.remains_alone(&f);
        assert_eq!(rows(&writer), before, "{step}");

        let copy = run_with(&job(&f, &writer, &state), || room(1 << 20)).unwrap();
        assert!(!held(&f.exclusion), "{step}");
        assert_eq!(
            entries(f.backups()),
            [copy.directory.as_str(), "synthetic-sibling"]
        );
        restores_to_source(&f, &writer, &blobs, &copy);
    }
}

#[test]
fn an_injected_manifest_sync_failure_is_not_a_stop_and_the_next_backup_restores_the_source() {
    let f = Fixture::new();
    let sibling = Sibling::seed(&f);
    let writer = f.writer();
    let blobs = seed(&f, &writer);
    let state = FailureState::new();
    let withdrawn = std::rc::Rc::new(Cell::new(false));
    let observed = withdrawn.clone();
    // Cleanup runs this only for a manifest that had been linked.
    PROBE.set(Some(Box::new(move |phase| {
        if phase == Phase::CleanupManifestSync {
            observed.set(true);
        }
        Ok(())
    })));
    PUBLICATION_FAULT.set(Some((PublicationPhase::DirectorySync, false)));

    let result = run_with(&job(&f, &writer, &state), || room(1 << 20));
    PROBE.set(None);
    let unreached = PUBLICATION_FAULT.replace(None);
    let failure = result.unwrap_err();

    assert!(unreached.is_none());
    assert!(withdrawn.get());
    assert!(!is_the_stop(&failure.cause));
    assert!(
        failure
            .cause
            .to_string()
            .contains("injected publication failure"),
        "{}",
        failure.cause
    );
    assert!(failure.cleanup.is_none());
    assert!(!held(&f.exclusion));
    sibling.remains_alone(&f);

    let copy = run_with(&job(&f, &writer, &state), || room(1 << 20)).unwrap();
    assert!(!held(&f.exclusion));
    restores_to_source(&f, &writer, &blobs, &copy);
}

#[test]
fn an_unconfirmed_cleanup_sync_is_reported_beside_the_stop_and_the_next_backup_succeeds() {
    let f = Fixture::new();
    let sibling = Sibling::seed(&f);
    let writer = f.writer();
    let blobs = seed(&f, &writer);
    let state = FailureState::new();
    let stop = |now: &'static str| {
        if now == "syncing the backup" {
            return Err(io::Error::new(io::ErrorKind::Interrupted, STOP));
        }
        Ok(())
    };
    let stopped = Standalone {
        proceed: &stop,
        ..job(&f, &writer, &state)
    };
    PROBE.set(Some(Box::new(|phase| {
        if phase == Phase::CleanupParentSync {
            return Err(io::Error::other("synthetic cleanup sync failure"));
        }
        Ok(())
    })));

    let result = run_with(&stopped, || room(1 << 20));
    PROBE.set(None);
    let failure = result.unwrap_err();

    assert!(is_the_stop(&failure.cause), "{}", failure.cause);
    let cleanup = failure.cleanup.expect("the unconfirmed sync is reported");
    assert!(cleanup.directory.ends_with(&format!("-g{GENERATION}")));
    let report = cleanup.error.to_string();
    assert!(report.contains("sync backups directory"), "{report}");
    assert!(
        report.contains("synthetic cleanup sync failure"),
        "{report}"
    );
    // The listing is clean. What is unconfirmed is that it stays so.
    sibling.remains_alone(&f);
    assert!(!held(&f.exclusion));

    let copy = run_with(&job(&f, &writer, &state), || room(1 << 20)).unwrap();
    restores_to_source(&f, &writer, &blobs, &copy);
}

#[test]
fn an_attempt_cleanup_cannot_remove_is_named_and_is_left_alone_by_a_restarted_backup() {
    let f = Fixture::new();
    let sibling = Sibling::seed(&f);
    let (blobs, residue, foreign) = {
        let writer = f.writer();
        let blobs = seed(&f, &writer);
        let state = FailureState::new();
        let foreign = Cell::new(None);
        // An entry the attempt did not create, so the kernel refuses to remove
        // the attempt's directory. Nothing is injected into the cleanup.
        let stop = |now: &'static str| {
            if now == "syncing the backup" {
                let path = attempt(f.backups(), "synthetic-sibling").join("foreign");
                fs::write(&path, b"not this attempt's").unwrap();
                foreign.set(Some(fs::metadata(&path).unwrap().ino()));
                return Err(io::Error::new(io::ErrorKind::Interrupted, STOP));
            }
            Ok(())
        };
        let stopped = Standalone {
            proceed: &stop,
            ..job(&f, &writer, &state)
        };

        let failure = run_with(&stopped, || room(1 << 20)).unwrap_err();

        assert!(is_the_stop(&failure.cause), "{}", failure.cause);
        let cleanup = failure.cleanup.expect("the remaining attempt is named");
        let report = cleanup.error.to_string();
        assert!(report.contains("remove owned entries"), "{report}");
        let residue = f.backups().join(&cleanup.directory);
        assert_eq!(entries(&residue), ["foreign"]);
        assert!(!held(&f.exclusion));
        (blobs, residue, foreign.get().unwrap())
    };
    let left = fs::metadata(&residue).unwrap().ino();

    let f = restart(f);
    let writer = f.writer();
    let state = FailureState::new();
    let copy = run_with(&job(&f, &writer, &state), || room(1 << 20)).unwrap();

    let mut expected = [
        residue.file_name().unwrap().to_str().unwrap(),
        copy.directory.as_str(),
        "synthetic-sibling",
    ];
    expected.sort();
    assert_eq!(entries(f.backups()), expected);
    assert_eq!(fs::metadata(&residue).unwrap().ino(), left);
    assert_eq!(entries(&residue), ["foreign"]);
    let kept = residue.join("foreign");
    assert_eq!(fs::metadata(&kept).unwrap().ino(), foreign);
    assert_eq!(fs::read(&kept).unwrap(), b"not this attempt's");
    assert_eq!(fs::metadata(&sibling.path).unwrap().ino(), sibling.ino);
    assert_eq!(fs::read(sibling.path.join("canary")).unwrap(), b"untouched");
    restores_to_source(&f, &writer, &blobs, &copy);
}
