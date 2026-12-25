use super::*;
use crate::{blob::BlobHash, sqlite::migrations::SCHEMA_VERSION};
use rusqlite::Connection;
use serde_json::{Value, json};
use std::{
    fs,
    os::unix::fs::symlink,
    path::{Path, PathBuf},
};

const CURRENT: u32 = SCHEMA_VERSION as u32;
const ROOMY: Limits = Limits {
    bytes: 4096,
    files: 8,
};
const NOT_A_MANIFEST: &str = "not a full backup's manifest";
const WRONG_SET: &str = "backup inventory does not match";
const DIFFERS: &str = "differs from the manifest";

fn row(name: &str, bytes: &[u8]) -> Value {
    json!({"name": name, "size": bytes.len(), "sha256": BlobHash::of(bytes).to_string()})
}

fn blob_name(bytes: &[u8]) -> String {
    let hash = BlobHash::of(bytes).to_string();
    format!("blobs/sha256/{}/{}/{hash}", &hash[..2], &hash[2..4])
}

/// A full backup of invented data, its manifest in the compact form and order
/// that the backup writes: the blobs' rows and then the database's.
struct Backup {
    temp: tempfile::TempDir,
    root: PathBuf,
    files: Vec<Value>,
}

impl Backup {
    fn new() -> Self {
        Self::with(CURRENT, &[b"synthetic attachment", b"synthetic event"])
    }

    fn with(schema: u32, blobs: &[&[u8]]) -> Self {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("backup");
        fs::create_dir_all(root.join("repos")).unwrap();
        fs::create_dir_all(root.join("blobs/sha256")).unwrap();
        let mut files = Vec::new();
        for bytes in blobs {
            let name = blob_name(bytes);
            fs::create_dir_all(root.join(&name).parent().unwrap()).unwrap();
            fs::write(root.join(&name), bytes).unwrap();
            files.push(row(&name, bytes));
        }
        let db = Connection::open(root.join(DATABASE)).unwrap();
        db.execute_batch("CREATE TABLE synthetic (sample TEXT)")
            .unwrap();
        db.pragma_update(None, "user_version", schema).unwrap();
        drop(db);
        files.push(row(DATABASE, &fs::read(root.join(DATABASE)).unwrap()));
        let backup = Self { temp, root, files };
        backup.publish(&backup.manifest(schema));
        backup
    }

    fn manifest(&self, schema: u32) -> Value {
        json!({"kind": "full", "schema_version": schema, "files": self.files})
    }

    fn publish(&self, manifest: &Value) {
        self.write(&serde_json::to_vec(manifest).unwrap());
    }

    fn write(&self, manifest: &[u8]) {
        fs::write(self.root.join(MANIFEST), manifest).unwrap();
    }

    fn read(&self, limits: Limits) -> Result<FullManifest, DataDirError> {
        read(&ConfinedDir::open(&self.root).unwrap(), limits)
    }

    fn refusal(&self) -> String {
        self.read(ROOMY).unwrap_err().to_string()
    }
}

#[test]
fn a_manifest_as_the_backup_writes_it_is_read() {
    let backup = Backup::new();
    let manifest = backup.read(ROOMY).unwrap();
    assert_eq!(manifest.schema_version, CURRENT);
    let rows: Vec<_> = manifest
        .files
        .iter()
        .map(|file| json!({"name": file.name, "size": file.size, "sha256": file.sha256}))
        .collect();
    assert_eq!(rows, backup.files);

    let empty = Backup::with(CURRENT, &[]);
    assert_eq!(empty.read(ROOMY).unwrap().files.len(), 1);
}

#[test]
fn the_byte_limit_is_inclusive_and_comes_before_parsing() {
    let backup = Backup::new();
    let mut bytes = serde_json::to_vec(&backup.manifest(CURRENT)).unwrap();
    // Whitespace keeps it the same manifest, so only its size can refuse it.
    bytes.resize(4096, b' ');
    backup.write(&bytes);
    let under = |bytes| backup.read(Limits { bytes, ..ROOMY });
    under(4096).unwrap();
    under(u64::MAX).unwrap();
    for limit in [4095, 0] {
        let error = under(limit).unwrap_err().to_string();
        assert!(error.contains("larger than the caller's limit"), "{error}");
    }
    // Not JSON at all, and still refused for its size.
    backup.write(&[b'x'; 4097]);
    assert!(backup.refusal().contains("larger than the caller's limit"));
}

#[test]
fn the_row_limit_is_inclusive() {
    let backup = Backup::new();
    for files in [3, usize::MAX] {
        backup.read(Limits { files, ..ROOMY }).unwrap();
    }
    for files in [2, 0] {
        let error = backup.read(Limits { files, ..ROOMY }).unwrap_err();
        assert!(
            error
                .to_string()
                .contains("more files than the caller's limit"),
            "{files}: {error}"
        );
    }
}

#[test]
fn bytes_that_are_not_the_manifests_shape_are_refused() {
    let backup = Backup::new();
    let text = serde_json::to_string(&backup.manifest(CURRENT)).unwrap();
    let array_rows: Vec<_> = backup
        .files
        .iter()
        .map(|file| json!([file["name"], file["size"], file["sha256"]]))
        .collect();
    let mut cases: Vec<Vec<u8>> = vec![
        Vec::new(),
        text.as_bytes()[..text.len() - 1].to_vec(),
        format!("{text}{{}}").into(),
        format!("\u{feff}{text}").into(),
        // A derived reader would take both of these for the object.
        json!(["full", CURRENT, backup.files]).to_string().into(),
        json!({"kind": "full", "schema_version": CURRENT, "files": array_rows})
            .to_string()
            .into(),
    ];
    for (once, twice) in [
        (r#""kind":"full""#, r#""kind":"full","kind":"full""#),
        (r#""files":["#, r#""files":[],"files":["#),
        (
            r#""name":"orch.db""#,
            r#""name":"orch.db","name":"orch.db""#,
        ),
        // Past u64.
        (r#""size":"#, r#""size":18446744073709551616"#),
    ] {
        assert!(text.contains(once), "{once}");
        cases.push(text.replacen(once, twice, 1).into());
    }
    type Change = fn(&mut Value);
    let changes: &[Change] = &[
        |m| m["synthetic"] = json!(1),
        |m| m["files"][0]["synthetic"] = json!(1),
        |m| drop(m.as_object_mut().unwrap().remove("kind")),
        |m| drop(m.as_object_mut().unwrap().remove("schema_version")),
        |m| drop(m.as_object_mut().unwrap().remove("files")),
        |m| drop(m["files"][0].as_object_mut().unwrap().remove("name")),
        |m| drop(m["files"][0].as_object_mut().unwrap().remove("size")),
        |m| drop(m["files"][0].as_object_mut().unwrap().remove("sha256")),
        |m| m["kind"] = json!("database_only"),
        |m| m["kind"] = json!("Full"),
        |m| m["kind"] = Value::Null,
        |m| m["schema_version"] = json!("11"),
        |m| m["schema_version"] = json!(11.0),
        |m| m["schema_version"] = json!(-1),
        |m| m["schema_version"] = json!(1_u64 << 32),
        |m| m["files"] = Value::Null,
        |m| m["files"] = json!({}),
        |m| m["files"][0] = Value::Null,
        |m| m["files"][0]["name"] = json!(1),
        |m| m["files"][0]["size"] = json!(-1),
        |m| m["files"][0]["size"] = json!(1.5),
        |m| m["files"][0]["sha256"] = Value::Null,
    ];
    for change in changes {
        let mut manifest = backup.manifest(CURRENT);
        change(&mut manifest);
        cases.push(manifest.to_string().into());
    }
    for bytes in cases {
        backup.write(&bytes);
        let error = backup.refusal();
        assert!(
            error.contains(NOT_A_MANIFEST),
            "{}: {error}",
            String::from_utf8_lossy(&bytes)
        );
    }
}

#[test]
fn the_stated_schema_must_be_known_and_the_databases() {
    for unknown in [0, CURRENT + 1] {
        let backup = Backup::with(unknown, &[]);
        assert!(backup.refusal().contains("not one this binary knows"));
    }
    let backup = Backup::new();
    backup.publish(&backup.manifest(CURRENT - 1));
    assert!(backup.refusal().contains("manifest's schema"));
    // As `verify`: an older backup reads, and its eligibility is not asked here.
    let older = Backup::with(CURRENT - 1, &[]);
    assert_eq!(older.read(ROOMY).unwrap().schema_version, CURRENT - 1);
}

#[test]
fn rows_that_do_not_match_the_files_are_refused() {
    type Change = fn(&mut Vec<Value>);
    // Rows 0 and 1 are blobs, row 2 is the database.
    let cases: &[(Change, &str)] = &[
        (|f| f.push(f[0].clone()), WRONG_SET),
        (|f| f.push(f[2].clone()), WRONG_SET),
        (|f| drop(f.remove(0)), WRONG_SET),
        (|f| drop(f.remove(2)), WRONG_SET),
        (|f| f.push(row(&blob_name(b"absent"), b"absent")), WRONG_SET),
        (|f| f[0]["name"] = json!("../outside-canary"), WRONG_SET),
        (|f| f[0]["name"] = json!("/outside-canary"), WRONG_SET),
        (|f| f[0]["name"] = json!("manifest.json"), WRONG_SET),
        (|f| f[2]["name"] = json!("orch.db\0"), WRONG_SET),
        // A shard that is not the one its hash names.
        (
            |f| {
                let name = f[0]["name"].as_str().unwrap();
                let (head, tail) = name.split_at("blobs/sha256/".len());
                let other = if tail.starts_with("00") { "11" } else { "00" };
                f[0]["name"] = json!(format!("{head}{other}{}", &tail[2..]));
            },
            WRONG_SET,
        ),
        (
            |f| f[0]["name"] = json!(f[0]["name"].as_str().unwrap().to_uppercase()),
            WRONG_SET,
        ),
        (
            |f| f[0]["size"] = json!(f[0]["size"].as_u64().unwrap() + 1),
            DIFFERS,
        ),
        (|f| f[2]["size"] = json!(u64::MAX), DIFFERS),
        (
            |f| f[2]["sha256"] = json!(BlobHash::of(b"other").to_string()),
            DIFFERS,
        ),
        (
            |f| f[0]["sha256"] = json!(BlobHash::of(b"other").to_string()),
            "stated under another hash",
        ),
        // The largest blob's size is inclusive.
        (|f| f[0]["size"] = json!(MAX_BLOB_BYTES), DIFFERS),
        (
            |f| f[0]["size"] = json!(MAX_BLOB_BYTES + 1),
            "larger than the largest blob",
        ),
    ];
    for (index, (change, reason)) in cases.iter().enumerate() {
        let mut backup = Backup::new();
        change(&mut backup.files);
        backup.publish(&backup.manifest(CURRENT));
        let error = backup.refusal();
        assert!(error.contains(reason), "{index}: {error}");
    }

    // The stated size and hash, and other bytes of that size in the file.
    let backup = Backup::new();
    let path = backup.root.join(backup.files[0]["name"].as_str().unwrap());
    let mut bytes = fs::read(&path).unwrap();
    bytes[0] ^= 1;
    fs::write(path, bytes).unwrap();
    assert!(backup.refusal().contains(DIFFERS));
}

#[test]
fn only_the_producers_layout_is_read() {
    type Change = fn(&Path);
    let changes: &[Change] = &[
        |root| fs::write(root.join("orch.db-wal"), b"").unwrap(),
        |root| fs::write(root.join("repos/synthetic"), b"").unwrap(),
        |root| fs::remove_dir(root.join("repos")).unwrap(),
        |root| fs::write(root.join("blobs/synthetic"), b"").unwrap(),
    ];
    for (index, change) in changes.iter().enumerate() {
        let backup = Backup::new();
        change(&backup.root);
        assert!(backup.refusal().contains(WRONG_SET), "{index}");
    }

    // `verify` alone lets an unused shard by. The reader does not.
    let backup = Backup::with(CURRENT, &[]);
    let manifest = backup.read(ROOMY).unwrap();
    fs::create_dir(backup.root.join("blobs/sha256/ab")).unwrap();
    let root = ConfinedDir::open(&backup.root).unwrap();
    verify(&root, Kind::Full, CURRENT, &manifest.entries()).unwrap();
    assert!(backup.refusal().contains(WRONG_SET));
}

#[test]
fn a_manifest_that_is_not_one_plain_file_is_refused() {
    for (defect, reason) in [
        ("missing", "No such file"),
        ("symlink", "symbolic link refused"),
        ("hard link", "multiple hard links refused"),
        ("fifo", "not a regular file"),
        ("directory", "not a regular file"),
    ] {
        let backup = Backup::new();
        let path = backup.root.join(MANIFEST);
        // A manifest that would read, so only what stands at the name refuses.
        let outside = backup.temp.path().join("outside-canary");
        fs::rename(&path, &outside).unwrap();
        match defect {
            "missing" => (),
            "symlink" => symlink(&outside, &path).unwrap(),
            "hard link" => fs::hard_link(&outside, &path).unwrap(),
            "fifo" => nix::unistd::mkfifo(&path, nix::sys::stat::Mode::S_IRWXU).unwrap(),
            _ => fs::create_dir(&path).unwrap(),
        }
        let error = backup.refusal();
        assert!(error.contains(reason), "{defect}: {error}");
    }
}
