use super::*;
use crate::{
    blob::DiskBlobStore,
    data_dir::{Holder, LockKind, backup::validate_backup_inventory},
    sqlite::{
        ConnectionHandle,
        migrations::{SCHEMA_VERSION, migrate},
    },
};
use rusqlite::params;
use std::{
    fs,
    os::unix::fs::{MetadataExt, symlink},
    path::Path,
};

struct Fixture {
    data: DataDir,
    _temp: tempfile::TempDir,
    backups: Box<Path>,
    exclusion: DeletionExclusion,
}

impl Fixture {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(
            &temp.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "test".into(),
            },
        )
        .unwrap();
        let mut writer =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut writer).unwrap();
        drop(writer);
        Self {
            backups: data
                .database_path()
                .with_file_name("backups")
                .into_boxed_path(),
            data,
            _temp: temp,
            exclusion: DeletionExclusion::default(),
        }
    }

    fn writer(&self) -> ConnectionHandle<'_> {
        open_connection(&self.data, ConnectionRole::Writer, Synchronous::Normal).unwrap()
    }

    fn create_blob(&self, bytes: &[u8]) -> String {
        DiskBlobStore::open(self.data.root())
            .unwrap()
            .put(bytes)
            .unwrap()
            .to_string()
    }

    fn copy(&self) -> Result<BackupCopy> {
        copy(&self.data, &self.exclusion, 7)
    }

    fn backups(&self) -> &Path {
        &self.backups
    }

    fn blob_path(&self, hash: &str) -> Box<Path> {
        self.data
            .database_path()
            .with_file_name(blob_name(hash))
            .into_boxed_path()
    }
}

fn blob_name(hash: &str) -> String {
    format!("blobs/sha256/{}/{}/{hash}", &hash[..2], &hash[2..4])
}

fn register(conn: &Connection, project: &str, hash: &str, size: usize) {
    conn.execute(
        "INSERT INTO blobs VALUES (?1,?2,?3,'disk',0,NULL)",
        params![project, hash, size as i64],
    )
    .unwrap();
}

fn attachment(conn: &Connection, hash: &str) {
    conn.execute(
        "INSERT INTO task_attachments VALUES ('p','task','../outside-canary',?1)",
        [hash],
    )
    .unwrap();
}

fn manifest_matches(root: &Path, copy: &BackupCopy) {
    assert_eq!(copy.schema_version as usize, SCHEMA_VERSION);
    for file in &copy.files {
        let bytes = fs::read(root.join(&file.name)).unwrap();
        assert_eq!(file.size, bytes.len() as u64);
        assert_eq!(file.sha256, BlobHash::of(&bytes).to_string());
        let md = fs::symlink_metadata(root.join(&file.name)).unwrap();
        assert!(md.file_type().is_file());
        assert_eq!(md.mode() & 0o7777, 0o600);
        assert_eq!(md.nlink(), 1);
    }
    // Only the inventory helper needs a manifest file on this inactive slice.
    let dir = ConfinedDir::open(root).unwrap();
    assert!(!root.join("manifest.json").exists());
    dir.create_file("manifest.json").unwrap();
    let names: Vec<_> = copy.files.iter().map(|f| f.name.clone()).collect();
    validate_backup_inventory(&dir, &names).unwrap();
}

#[test]
fn backup_is_consistent_under_concurrent_writes() {
    let f = Fixture::new();
    let bytes = vec![b's'; 150_000];
    let before = f.create_blob(&bytes);
    let after = f.create_blob(b"later commit");
    let mut writer = f.writer();
    let tx = writer.transaction().unwrap();
    register(&tx, "p", &before, bytes.len());
    register(&tx, "other_project", &before, bytes.len());
    attachment(&tx, &before);
    tx.execute_batch(
        "CREATE TABLE synthetic_snapshot (sample TEXT, padding BLOB);
                      INSERT INTO synthetic_snapshot VALUES ('before', zeroblob(1048576));",
    )
    .unwrap();
    tx.commit().unwrap();
    assert_eq!(
        writer
            .query_row("PRAGMA journal_mode", [], |r| r.get::<_, String>(0))
            .unwrap(),
        "wal"
    );

    let copy = copy_at(&f.data, &f.exclusion, 7, Timestamp::UNIX_EPOCH, |step| {
        assert!(matches!(step, StepResult::More));
        // Another thread commits after SQLite has already copied some pages.
        std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    let mut writer = f.writer();
                    let tx = writer.transaction().unwrap();
                    tx.execute("DELETE FROM blobs", []).unwrap();
                    register(&tx, "p", &after, b"later commit".len());
                    tx.execute("UPDATE task_attachments SET sha256=?1", [&after])
                        .unwrap();
                    tx.execute(
                        "UPDATE synthetic_snapshot SET sample='after', padding=zeroblob(4)",
                        [],
                    )
                    .unwrap();
                    tx.commit().unwrap();
                })
                .join()
                .unwrap();
        });
    })
    .unwrap();

    let root = f.backups().join(&copy.directory);
    let db = Connection::open_with_flags(root.join("orch.db"), OpenFlags::SQLITE_OPEN_READ_ONLY)
        .unwrap();
    assert_eq!(
        db.query_row(
            "SELECT sample,length(padding) FROM synthetic_snapshot",
            [],
            |r| Ok((r.get::<_, String>(0)?, r.get::<_, i64>(1)?))
        )
        .unwrap(),
        ("before".into(), 1_048_576)
    );
    assert_eq!(
        db.query_row("SELECT sha256 FROM task_attachments", [], |r| r
            .get::<_, String>(0))
            .unwrap(),
        before
    );
    assert_eq!(
        db.query_row("SELECT count(*) FROM blobs", [], |r| r.get::<_, u32>(0))
            .unwrap(),
        2
    );
    assert_eq!(
        writer
            .query_row("SELECT sha256 FROM task_attachments", [], |r| r
                .get::<_, String>(0))
            .unwrap(),
        after
    );
    assert_eq!(copy.files.len(), 2);
    assert_eq!(fs::read(root.join(blob_name(&before))).unwrap(), bytes);
    assert!(!root.join(blob_name(&after)).exists());
    drop(db);
    manifest_matches(&root, &copy);
}

#[test]
fn a_backup_is_private_and_has_empty_repositories() {
    let f = Fixture::new();
    let hash = f.create_blob(b"synthetic attachment");
    // Reads of same-inode local snapshots are allowed. The backup owns a copy.
    fs::hard_link(f.blob_path(&hash), f._temp.path().join("local-snapshot")).unwrap();
    let writer = f.writer();
    register(&writer, "p", &hash, b"synthetic attachment".len());
    attachment(&writer, &hash);
    let copy = f.copy().unwrap();
    assert!(copy.directory.ends_with("Z-g7"));
    let root = f.backups().join(&copy.directory);
    for dir in [
        "",
        "repos",
        "blobs",
        "blobs/sha256",
        &format!("blobs/sha256/{}", &hash[..2]),
        &format!("blobs/sha256/{}/{}", &hash[..2], &hash[2..4]),
    ] {
        let md = fs::symlink_metadata(root.join(dir)).unwrap();
        assert!(md.file_type().is_dir());
        assert_eq!(md.mode() & 0o7777, 0o700);
    }
    manifest_matches(&root, &copy);
    assert_eq!(fs::metadata(f.blob_path(&hash)).unwrap().nlink(), 2);
}

#[test]
fn a_snapshot_without_objects_keeps_empty_layout() {
    let f = Fixture::new();
    let copy = f.copy().unwrap();
    assert_eq!(copy.files.len(), 1);
    manifest_matches(&f.backups().join(&copy.directory), &copy);
}

#[test]
fn an_existing_name_or_a_link_refuses_the_backup() {
    let f = Fixture::new();
    let at = Timestamp::UNIX_EPOCH;
    let run = || copy_at(&f.data, &f.exclusion, 7, at, |_| {});
    let copy = run().unwrap();
    let dir = f.backups().join(copy.directory);
    let database_before = fs::read(dir.join("orch.db")).unwrap();
    assert!(run().is_err());
    assert_eq!(fs::read(dir.join("orch.db")).unwrap(), database_before);
    fs::remove_dir_all(&dir).unwrap();
    let canary = f._temp.path().join("outside-canary");
    fs::create_dir(&canary).unwrap();
    fs::write(canary.join("orch.db"), b"synthetic canary").unwrap();
    symlink(&canary, &dir).unwrap();
    assert!(run().is_err());
    assert_eq!(fs::read_link(&dir).unwrap(), canary);
    fs::remove_file(&dir).unwrap();
    fs::remove_dir(f.backups()).unwrap();
    symlink(&canary, f.backups()).unwrap();
    assert!(run().is_err());
    assert_eq!(
        fs::read(canary.join("orch.db")).unwrap(),
        b"synthetic canary"
    );
    assert_eq!(fs::read_dir(canary).unwrap().count(), 1);
}

#[test]
fn a_failed_backup_leaves_nothing_and_preserves_other_backups() {
    for defect in [
        "missing",
        "wrong_size",
        "corrupt",
        "file_link",
        "shard_link",
    ] {
        let f = Fixture::new();
        let previous = f.copy().unwrap();
        let unrelated = f.backups().join(&previous.directory);
        let before = fs::read(unrelated.join("orch.db")).unwrap();
        let mut hashes = [
            f.create_blob(b"first object"),
            f.create_blob(b"other object"),
        ];
        hashes.sort();
        let [good, bad] = hashes;
        let writer = f.writer();
        register(&writer, "p", &good, 12);
        register(&writer, "p", &bad, 12);
        attachment(&writer, &bad);
        let path = f.blob_path(&bad);
        let canary = f._temp.path().join("outside-canary");
        let canary_bytes = if defect == "file_link" {
            fs::read(&path).unwrap()
        } else {
            b"outside file".to_vec()
        };
        fs::write(&canary, &canary_bytes).unwrap();
        let mut outside_shard = None;
        match defect {
            "missing" => fs::remove_file(&path).unwrap(),
            "wrong_size" => fs::write(&path, b"short").unwrap(),
            "corrupt" => fs::write(&path, b"wrong bytes!").unwrap(),
            "file_link" => {
                fs::remove_file(&path).unwrap();
                symlink(&canary, &path).unwrap();
            }
            "shard_link" => {
                let parent = path.parent().unwrap();
                let outside = f._temp.path().join("outside-shard");
                fs::rename(parent, &outside).unwrap();
                symlink(&outside, parent).unwrap();
                outside_shard = Some(outside);
            }
            _ => unreachable!(),
        }
        assert!(f.copy().is_err(), "{defect}");
        assert_eq!(fs::read_dir(f.backups()).unwrap().count(), 1, "{defect}");
        assert_eq!(fs::read(unrelated.join("orch.db")).unwrap(), before);
        assert_eq!(fs::read(&canary).unwrap(), canary_bytes);
        if defect == "file_link" {
            assert_eq!(fs::read_link(&path).unwrap(), canary);
        }
        if let Some(outside) = outside_shard {
            assert_eq!(fs::read_link(path.parent().unwrap()).unwrap(), outside);
            assert_eq!(fs::metadata(outside.join(bad)).unwrap().len(), 12);
        }
    }
}

#[test]
fn blob_reference_families_require_matching_snapshot_registrations() {
    type InsertReference = fn(&Connection, &str) -> rusqlite::Result<usize>;
    let cases: [(&str, InsertReference); 5] = [
        ("task_blob_refs", |writer, hash| {
            writer.execute(
                "INSERT INTO task_blob_refs VALUES ('p','task','/description',0,?1,4)",
                [hash],
            )
        }),
        ("entity_blob_refs", |writer, hash| {
            writer.execute(
                "INSERT INTO entity_blob_refs VALUES ('p','run',0,'run','/prompt',0,?1,4)",
                [hash],
            )
        }),
        ("retry_blob_refs", |writer, hash| {
            writer.execute(
                "INSERT INTO retry_blob_refs VALUES ('p','task',0,?1,4)",
                [hash],
            )
        }),
        ("task_attachments", |writer, hash| {
            writer.execute(
                "INSERT INTO task_attachments VALUES ('p','task','attachment',?1)",
                [hash],
            )
        }),
        ("run_events", |writer, hash| {
            writer.execute(
                "INSERT INTO run_events VALUES ('p','run',0,0,'output',json_array('orch.event.blob.v1',?1))",
                [hash],
            )
        }),
    ];
    for (family, insert_reference) in cases {
        let f = Fixture::new();
        let hash = f.create_blob(b"test");
        let writer = f.writer();
        insert_reference(&writer, &hash).unwrap();
        register(&writer, "other_project", &hash, 4);
        assert!(
            f.copy()
                .unwrap_err()
                .to_string()
                .contains("no matching registration"),
            "{family}"
        );
        assert_eq!(fs::read_dir(f.backups()).unwrap().count(), 0);
        register(&writer, "p", &hash, 4);
        let copy = f.copy().unwrap();
        assert_eq!(copy.files.len(), 2);
        manifest_matches(&f.backups().join(&copy.directory), &copy);
    }
}

#[test]
fn invalid_inventory_metadata_cannot_select_paths() {
    let f = Fixture::new();
    let writer = f.writer();
    register(&writer, "p", "../outside-canary", 0);
    let outside = f._temp.path().join("outside-canary");
    fs::write(&outside, b"canary").unwrap();
    assert!(f.copy().unwrap_err().to_string().contains("invalid hash"));
    let hash = f.create_blob(b"some bytes");
    writer
        .execute("UPDATE blobs SET sha256=?1,size=10", [&hash])
        .unwrap();
    register(&writer, "other_project", &hash, 11);
    assert!(
        f.copy()
            .unwrap_err()
            .to_string()
            .contains("inconsistent blob registration")
    );
    assert_eq!(fs::read_dir(f.backups()).unwrap().count(), 0);
    assert_eq!(fs::read(outside).unwrap(), b"canary");
}

#[test]
fn nonempty_repositories_are_refused_without_a_partial_copy() {
    let f = Fixture::new();
    let repo = f.data.database_path().with_file_name("repos/synthetic.git");
    fs::create_dir(&repo).unwrap();
    assert!(f.copy().is_err());
    assert!(repo.is_dir());
    assert_eq!(fs::read_dir(f.backups()).unwrap().count(), 0);
}
