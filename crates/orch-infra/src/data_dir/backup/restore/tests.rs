use super::*;
use crate::{
    data_dir::{DataDir, Holder, LockKind},
    sqlite::{
        ConnectionRole, Synchronous,
        migrations::{DiskSpace, SHIPPED_STEPS, apply_migrations},
        open_connection,
    },
};
use rusqlite::Connection;
use std::{
    collections::BTreeMap,
    fs,
    os::unix::fs::{MetadataExt, symlink},
    path::{Path, PathBuf},
};

const CURRENT: u32 = SCHEMA_VERSION as u32;

#[derive(Clone)]
struct Row {
    name: String,
    size: u64,
    sha256: String,
}

fn row(root: &Path, name: &str) -> Row {
    let bytes = fs::read(root.join(name)).unwrap();
    Row {
        name: name.into(),
        size: bytes.len() as u64,
        sha256: BlobHash::of(&bytes).to_string(),
    }
}

fn blob_name(hash: &str) -> String {
    format!("blobs/sha256/{}/{}/{hash}", &hash[..2], &hash[2..4])
}

fn database(path: &Path, version: u32) {
    let db = Connection::open(path).unwrap();
    db.execute_batch("CREATE TABLE synthetic (sample TEXT)")
        .unwrap();
    db.pragma_update(None, "user_version", version).unwrap();
}

/// A full backup of invented data: a database and two blobs, one of them larger
/// than a read window.
struct Backup {
    temp: tempfile::TempDir,
    root: PathBuf,
    rows: Vec<Row>,
}

impl Backup {
    fn new() -> Self {
        Self::at_schema(CURRENT)
    }

    fn at_schema(version: u32) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("backup");
        fs::create_dir_all(root.join("repos")).unwrap();
        fs::create_dir_all(root.join("blobs/sha256")).unwrap();
        fs::write(root.join("manifest.json"), b"not read here").unwrap();
        database(&root.join("orch.db"), version);
        let mut rows = vec![row(&root, "orch.db")];
        for bytes in [vec![b's'; 150_000], b"synthetic attachment".to_vec()] {
            let name = blob_name(&BlobHash::of(&bytes).to_string());
            fs::create_dir_all(root.join(&name).parent().unwrap()).unwrap();
            fs::write(root.join(&name), bytes).unwrap();
            rows.push(row(&root, &name));
        }
        Self { temp, root, rows }
    }

    fn blob(&self) -> PathBuf {
        self.root.join(&self.rows[1].name)
    }

    fn verify(&self) -> Result<(), DataDirError> {
        self.verify_as(Kind::Full, CURRENT, &self.rows)
    }

    /// Every verification in these tests also shows that it changed nothing,
    /// in the backup or beside it.
    fn verify_as(&self, kind: Kind, schema: u32, rows: &[Row]) -> Result<(), DataDirError> {
        let before = tree(self.temp.path());
        let result = verify_rows(&self.root, kind, schema, rows);
        assert_eq!(
            tree(self.temp.path()),
            before,
            "verification changed a file"
        );
        result
    }

    fn refusal(&self) -> String {
        self.verify().unwrap_err().to_string()
    }
}

fn verify_rows(root: &Path, kind: Kind, schema: u32, rows: &[Row]) -> Result<(), DataDirError> {
    let files: Vec<_> = rows
        .iter()
        .map(|row| Entry {
            name: &row.name,
            size: row.size,
            sha256: &row.sha256,
        })
        .collect();
    verify(&ConfinedDir::open(root).unwrap(), kind, schema, &files)
}

type Node = (u32, u64, u64, i64, i64, i64, i64, Vec<u8>);

/// Every entry below `top`: mode, inode, link count, modification and change
/// times, and the bytes of a file or the target of a link.
fn tree(top: &Path) -> BTreeMap<PathBuf, Node> {
    let mut found = BTreeMap::new();
    let mut pending = vec![top.to_owned()];
    while let Some(path) = pending.pop() {
        let meta = fs::symlink_metadata(&path).unwrap();
        let bytes = if meta.is_symlink() {
            fs::read_link(&path)
                .unwrap()
                .into_os_string()
                .into_encoded_bytes()
        } else if meta.is_file() {
            fs::read(&path).unwrap()
        } else {
            if meta.is_dir() {
                pending.extend(fs::read_dir(&path).unwrap().map(|e| e.unwrap().path()));
            }
            Vec::new()
        };
        found.insert(
            path,
            (
                meta.mode(),
                meta.ino(),
                meta.nlink(),
                meta.mtime(),
                meta.mtime_nsec(),
                meta.ctime(),
                meta.ctime_nsec(),
                bytes,
            ),
        );
    }
    found
}

#[test]
fn a_backup_that_matches_its_manifest_passes() {
    let backup = Backup::new();
    backup.verify().unwrap();
    let mut reordered = backup.rows.clone();
    reordered.reverse();
    backup.verify_as(Kind::Full, CURRENT, &reordered).unwrap();
}

#[test]
fn a_damaged_file_is_refused() {
    for index in [0, 1] {
        for damage in ["same length", "shorter", "longer"] {
            let backup = Backup::new();
            let path = backup.root.join(&backup.rows[index].name);
            let mut bytes = fs::read(&path).unwrap();
            match damage {
                // Past the database header, so only the hash can tell.
                "same length" => *bytes.last_mut().unwrap() ^= 1,
                "shorter" => bytes.truncate(bytes.len() - 1),
                _ => bytes.push(0),
            }
            fs::write(&path, bytes).unwrap();
            assert!(
                backup.refusal().contains("differs from the manifest"),
                "{index} {damage}"
            );
        }
    }
}

#[test]
fn a_stated_size_or_hash_that_is_not_the_files_is_refused() {
    for index in [0, 1] {
        for size in [0, u64::MAX] {
            let mut backup = Backup::new();
            backup.rows[index].size = size;
            assert!(backup.verify().is_err(), "{index} {size}");
        }
        let mut backup = Backup::new();
        backup.rows[index].size += 1;
        assert!(backup.verify().is_err(), "{index}");
        let mut backup = Backup::new();
        backup.rows[index].sha256 = BlobHash::of(b"other").to_string();
        assert!(backup.verify().is_err(), "{index}");
    }
    let mut backup = Backup::new();
    backup.rows[0].sha256 = backup.rows[0].sha256.to_uppercase();
    assert!(backup.verify().is_err());
}

/// The manifest and the file agree with each other, and not with the name.
#[test]
fn a_blob_whose_bytes_are_not_its_name_is_refused() {
    let mut backup = Backup::new();
    fs::write(backup.blob(), b"other bytes").unwrap();
    let actual = row(&backup.root, &backup.rows[1].name);
    backup.rows[1] = actual;
    assert!(backup.refusal().contains("stated under another hash"));
    // Stating the name's hash again does not make the bytes match it.
    let leaf = backup.rows[1].name.rsplit('/').next().unwrap().to_owned();
    backup.rows[1].sha256 = leaf;
    assert!(backup.refusal().contains("differs from the manifest"));
}

#[test]
fn a_missing_unexpected_or_repeated_entry_is_refused() {
    for missing in ["manifest.json", "orch.db", "repos", "blobs", "blob"] {
        let backup = Backup::new();
        match missing {
            "blob" => fs::remove_file(backup.blob()).unwrap(),
            "repos" | "blobs" => fs::remove_dir_all(backup.root.join(missing)).unwrap(),
            _ => fs::remove_file(backup.root.join(missing)).unwrap(),
        }
        assert!(backup.verify().is_err(), "{missing}");
    }
    for unexpected in [
        "extra",
        "orch.db-wal",
        "orch.db-shm",
        "orch.db-journal",
        "repos/synthetic",
        "blobs/extra",
        "blobs/sha256/extra",
    ] {
        let backup = Backup::new();
        fs::write(backup.root.join(unexpected), b"synthetic").unwrap();
        assert!(backup.verify().is_err(), "{unexpected}");
    }
    let backup = Backup::new();
    fs::create_dir(backup.root.join("repos/synthetic.git")).unwrap();
    assert!(backup.verify().is_err());

    let backup = Backup::new();
    for rows in [
        backup.rows[..2].to_vec(),
        backup.rows[1..].to_vec(),
        [backup.rows.clone(), vec![backup.rows[1].clone()]].concat(),
    ] {
        assert!(backup.verify_as(Kind::Full, CURRENT, &rows).is_err());
    }
}

#[test]
fn a_manifest_name_outside_the_layout_is_refused() {
    for kind in [Kind::Full, Kind::DatabaseOnly] {
        let mut backup = Backup::new();
        if kind == Kind::DatabaseOnly {
            for directory in ["blobs", "repos"] {
                fs::remove_dir_all(backup.root.join(directory)).unwrap();
            }
            backup.rows.truncate(1);
        }
        backup.verify_as(kind, CURRENT, &backup.rows).unwrap();
        fs::write(backup.temp.path().join("outside-canary"), b"canary").unwrap();
        for name in ["../outside-canary", "/outside-canary", "orch.db\0"] {
            let mut rows = backup.rows.clone();
            rows[0].name = name.into();
            assert!(
                backup.verify_as(kind, CURRENT, &rows).is_err(),
                "{kind:?} {name:?}"
            );
        }
    }
}

/// Each link or special file stands where a file or directory with the right
/// bytes stood, so only its type or link count can refuse it.
#[test]
fn links_and_special_files_are_refused() {
    for target in ["manifest.json", "orch.db", "blob"] {
        for defect in ["symlink", "hard link", "fifo", "directory"] {
            let backup = Backup::new();
            let path = match target {
                "blob" => backup.blob(),
                name => backup.root.join(name),
            };
            let outside = backup.temp.path().join("outside-canary");
            fs::rename(&path, &outside).unwrap();
            match defect {
                "symlink" => symlink(&outside, &path).unwrap(),
                "hard link" => fs::hard_link(&outside, &path).unwrap(),
                "fifo" => nix::unistd::mkfifo(&path, nix::sys::stat::Mode::S_IRWXU).unwrap(),
                _ => fs::create_dir(&path).unwrap(),
            }
            assert!(backup.verify().is_err(), "{target} {defect}");
        }
    }
    let blob_shard = {
        let backup = Backup::new();
        Path::new(&backup.rows[1].name).parent().unwrap().to_owned()
    };
    for directory in [
        Path::new("repos"),
        Path::new("blobs"),
        Path::new("blobs/sha256"),
        blob_shard.parent().unwrap(),
        &blob_shard,
    ] {
        let backup = Backup::new();
        let path = backup.root.join(directory);
        let outside = backup.temp.path().join("outside-directory");
        fs::rename(&path, &outside).unwrap();
        symlink(&outside, &path).unwrap();
        assert!(backup.verify().is_err(), "{directory:?}");
    }
}

#[test]
fn the_database_must_be_at_the_stated_and_a_known_schema() {
    let backup = Backup::new();
    for stated in [0, CURRENT - 1, CURRENT + 1, u32::MAX] {
        assert!(
            backup.verify_as(Kind::Full, stated, &backup.rows).is_err(),
            "{stated}"
        );
    }
    // The database agrees with the manifest, and the binary knows neither.
    for unknown in [0, CURRENT + 1] {
        let backup = Backup::at_schema(unknown);
        let error = backup
            .verify_as(Kind::Full, unknown, &backup.rows)
            .unwrap_err();
        assert!(error.to_string().contains("not one this binary knows"));
    }
    // An older full backup is still intact; whether to restore it is not asked.
    let older = Backup::at_schema(CURRENT - 1);
    older
        .verify_as(Kind::Full, CURRENT - 1, &older.rows)
        .unwrap();
    // A file the manifest describes exactly, which is not a database.
    for bytes in [&b""[..], b"SQLite format 3\0", &[0; 4096]] {
        let mut backup = Backup::new();
        fs::write(backup.root.join("orch.db"), bytes).unwrap();
        backup.rows[0] = row(&backup.root, "orch.db");
        assert!(backup.refusal().contains("manifest's schema"));
    }
}

#[test]
fn a_database_only_copy_is_not_a_full_backup() {
    let full = Backup::new();
    assert!(
        full.verify_as(Kind::DatabaseOnly, CURRENT, &full.rows[..1])
            .is_err()
    );
    assert!(
        full.verify_as(Kind::DatabaseOnly, CURRENT, &full.rows)
            .is_err()
    );

    let only = Backup::new();
    for directory in ["blobs", "repos"] {
        fs::remove_dir_all(only.root.join(directory)).unwrap();
    }
    only.verify_as(Kind::DatabaseOnly, CURRENT, &only.rows[..1])
        .unwrap();
    for rows in [&only.rows[..0], &only.rows[1..2], &only.rows[..2]] {
        assert!(only.verify_as(Kind::DatabaseOnly, CURRENT, rows).is_err());
    }
    assert!(
        only.verify_as(Kind::Full, CURRENT, &only.rows[..1])
            .is_err()
    );
    fs::create_dir(only.root.join("repos")).unwrap();
    assert!(
        only.verify_as(Kind::DatabaseOnly, CURRENT, &only.rows[..1])
            .is_err()
    );
}

/// The copy R124 really writes, not one laid out by hand.
#[test]
fn the_copy_made_before_a_migration_passes_as_database_only() {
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
    let space = DiskSpace {
        available: u64::MAX,
        total: u64::MAX,
    };
    let previous = SHIPPED_STEPS.len() - 1;
    let mut writer = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    apply_migrations(&data, &mut writer, &SHIPPED_STEPS[..previous], space).unwrap();
    writer
        .execute(
            "INSERT INTO projects(project_id,id,name,status,created_at,revision) VALUES('p','p','synthetic','active',0,1)",
            [],
        )
        .unwrap();
    apply_migrations(&data, &mut writer, &SHIPPED_STEPS, space).unwrap();
    drop(writer);

    let backups = data.database_path().with_file_name("backups");
    let copies: Vec<_> = fs::read_dir(backups)
        .unwrap()
        .map(|e| e.unwrap().path())
        .collect();
    let [copy] = copies.as_slice() else {
        panic!("expected one pre-migration copy: {copies:?}");
    };
    let manifest: serde_json::Value =
        serde_json::from_slice(&fs::read(copy.join("manifest.json")).unwrap()).unwrap();
    assert_eq!(manifest["kind"], "database_only");
    let schema = manifest["schema_version"].as_u64().unwrap() as u32;
    assert_eq!(schema as usize, previous);
    let rows: Vec<_> = manifest["files"]
        .as_array()
        .unwrap()
        .iter()
        .map(|file| Row {
            name: file["name"].as_str().unwrap().into(),
            size: file["size"].as_u64().unwrap(),
            sha256: file["sha256"].as_str().unwrap().into(),
        })
        .collect();
    let before = tree(copy);
    verify_rows(copy, Kind::DatabaseOnly, schema, &rows).unwrap();
    assert!(verify_rows(copy, Kind::Full, schema, &rows).is_err());
    assert_eq!(tree(copy), before);
}
