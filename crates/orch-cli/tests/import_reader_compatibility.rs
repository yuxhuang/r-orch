//! Issue 146: synthetic reader decisions through the native importer.
#![cfg(target_os = "linux")]

use serde_json::{Value, json};
use std::collections::BTreeMap;
use std::fs;
use std::io::Read;
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::process::Command;

// Frozen config defaults contribute 17 settings plus inert legacy.config; a source
// that sets an agent limit adds run_cap (T21-O1). `fixture` has no config.yml.
// The base fixture also contains one template.
const DEFAULT_CONFIG_ROWS: usize = 18;
const FIXTURE_ROWS: usize = DEFAULT_CONFIG_ROWS + 1;

const STORES: [&str; 5] = ["tasks", "agents", "goals", "messages", "context"];

fn put(root: &Path, path: &str, bytes: impl AsRef<[u8]>) {
    let path = root.join("source/.orchestry").join(path);
    fs::create_dir_all(path.parent().unwrap()).unwrap();
    fs::write(path, bytes).unwrap();
}

fn fixture() -> tempfile::TempDir {
    let root = tempfile::tempdir().unwrap();
    put(root.path(), "templates/probe.md", "synthetic template");
    root
}

fn run(root: &Path, args: &[&str], exit: i32) -> Value {
    let output = Command::new(env!("CARGO_BIN_EXE_orch"))
        .env_clear()
        .env("HOME", root.join("home"))
        .env("TMPDIR", root)
        .env("XDG_CONFIG_HOME", root.join("xdg"))
        .env("XDG_CACHE_HOME", root.join("xdg"))
        .env("XDG_RUNTIME_DIR", root.join("run"))
        .env("ORCHESTRY_GLOBAL_CONFIG_PATH", root.join("global.yml"))
        .env("ORCH_DATA_HOME", root.join("data"))
        .env("ORCH_SOCKET", root.join("socket"))
        .current_dir(root)
        .args(["--json", "import", "--from"])
        .arg(root.join("source"))
        .args(args)
        .output()
        .unwrap();
    assert_eq!(output.status.code(), Some(exit), "{args:?}: {output:?}");
    assert!(output.stderr.is_empty(), "{output:?}");
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    assert_eq!(value["exit_code"], exit);
    if exit == 0 {
        assert_eq!(value["unfinished"], false);
    }
    value
}

// Stop the real importer at its final transaction. All retained rows and the
// unfinished marker are produced by the importer, including its source baseline.
// This fixture deliberately does not manufacture a completed import then erase it.
fn unfinished(root: &Path, args: &[&str]) -> Value {
    let destination = root
        .join("data")
        .join(orch_infra::data_dir::paths::default_name(&root.join("source")).unwrap());
    unfinished_at(root, &destination, || {
        let mut arguments = args.to_vec();
        arguments.push("--resume");
        run(root, &arguments, 1)
    })
}

fn unfinished_at(root: &Path, destination: &Path, import: impl FnOnce() -> Value) -> Value {
    let destination = destination.to_owned();
    std::thread::spawn(move || {
        tokio::runtime::Runtime::new().unwrap().block_on(async {
            use orch_infra::data_dir::{DataDir, Holder, LockKind};
            use orch_infra::sqlite::{SqliteStorage, StorageOptions};
            use std::os::unix::fs::PermissionsExt;
            let data_home = destination.parent().unwrap();
            fs::create_dir_all(data_home).unwrap();
            fs::set_permissions(data_home, fs::Permissions::from_mode(0o700)).unwrap();
            let data = std::sync::Arc::new(DataDir::acquire(&destination, &Holder {
                kind: LockKind::Import,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "unfinished import fixture".into(),
            }).unwrap());
            SqliteStorage::open(data, StorageOptions::default()).unwrap().close().await.unwrap();
            destination.join("orch.db")
        })
    }).join().map(|database| {
        let sql = |statement: &str| {
            let output = Command::new("/usr/bin/python3").env_clear()
                .env("HOME", root.join("home")).env("TMPDIR", root)
                .args(["-I", "-c", "import sqlite3,sys;c=sqlite3.connect(sys.argv[1]);c.executescript(sys.argv[2]);c.commit()"])
                .arg(&database).arg(statement).output().unwrap();
            assert!(output.status.success(), "{output:?}");
        };
        sql("CREATE TRIGGER hold_import_completion BEFORE DELETE ON daemon_config WHEN OLD.key LIKE 'import:%' BEGIN SELECT RAISE(ABORT,'synthetic completion interruption'); END");
        let result = import();
        assert_eq!(result["unfinished"], true, "{result}");
        assert_eq!(result["detail"], "completion transaction did not confirm success; retry with --resume", "fixture must reach the final transaction");
        sql("DROP TRIGGER hold_import_completion");
        result
    }).unwrap()
}

// Same observer contract as import_offline: observe file bytes and enumerate
// directory descriptors with O_NOATIME. Source and destination access times are
// excluded: ordinary reads may advance them. Never repair a timestamp to make a
// check pass (ADR 0025).
type Snapshot = BTreeMap<PathBuf, (Vec<u8>, Vec<i128>)>;
fn snapshot(root: &Path) -> Snapshot {
    fn walk(base: &Path, path: &Path, out: &mut Snapshot) {
        let mut bytes = Vec::new();
        let kind = fs::symlink_metadata(path).unwrap().file_type();
        if kind.is_dir() {
            use std::os::unix::ffi::OsStrExt;
            let fd = fs::OpenOptions::new()
                .read(true)
                .custom_flags(nix::libc::O_NOATIME | nix::libc::O_NOFOLLOW | nix::libc::O_DIRECTORY)
                .open(path)
                .unwrap();
            // Enumerate this open description itself: reopening the path (or
            // /proc/self/fd) would lose O_NOATIME on the directory reader.
            let mut dir = nix::dir::Dir::from_fd(fd.into()).unwrap();
            for entry in dir.iter() {
                let entry = entry.unwrap();
                let name = std::ffi::OsStr::from_bytes(entry.file_name().to_bytes());
                if name != "." && name != ".." {
                    walk(base, &path.join(name), out);
                }
            }
        } else if kind.is_file() {
            fs::OpenOptions::new()
                .read(true)
                .custom_flags(nix::libc::O_NOATIME | nix::libc::O_NOFOLLOW)
                .open(path)
                .unwrap()
                .read_to_end(&mut bytes)
                .unwrap();
        }
        let m = fs::symlink_metadata(path).unwrap();
        out.insert(
            path.strip_prefix(base).unwrap().to_owned(),
            (
                bytes,
                vec![
                    m.dev() as i128,
                    m.ino() as i128,
                    m.mode() as i128,
                    m.nlink() as i128,
                    m.uid() as i128,
                    m.gid() as i128,
                    m.size() as i128,
                    m.mtime() as i128,
                    m.mtime_nsec() as i128,
                    m.ctime() as i128,
                    m.ctime_nsec() as i128,
                ],
            ),
        );
    }
    let mut out = BTreeMap::new();
    if root.exists() {
        walk(root, root, &mut out);
    }
    out
}

// Keep every byte and metadata check, but do not print whole file contents on
// failure: a boundary fixture can contain millions of JSON nodes and overwhelm
// the gate's bounded evidence exporter before it can retain the assertion.
#[track_caller]
fn assert_snapshot_eq(actual: Snapshot, expected: &Snapshot, tree: &str, args: &[&str]) {
    assert!(
        actual.keys().eq(expected.keys()),
        "{tree} snapshot entries changed after {args:?}: {} -> {}; first added {:?}; first missing {:?}",
        expected.len(),
        actual.len(),
        actual.keys().find(|path| !expected.contains_key(*path)),
        expected.keys().find(|path| !actual.contains_key(*path))
    );
    // Keep the diagnostic names in the same order as snapshot's metadata vector.
    const FIELDS: [&str; 11] = [
        "device",
        "inode",
        "mode",
        "links",
        "uid",
        "gid",
        "size",
        "mtime",
        "mtime_nsec",
        "ctime",
        "ctime_nsec",
    ];
    for (path, (bytes, metadata)) in &actual {
        let (before_bytes, before_metadata) = &expected[path];
        assert!(
            bytes == before_bytes,
            "{tree} snapshot bytes changed at {path:?} after {args:?} ({} -> {} bytes); first differing byte {}",
            before_bytes.len(),
            bytes.len(),
            bytes
                .iter()
                .zip(before_bytes)
                .position(|(a, b)| a != b)
                .unwrap_or(bytes.len().min(before_bytes.len()))
        );
        assert_eq!(
            metadata,
            before_metadata,
            "{tree} snapshot metadata changed at {path:?} after {args:?}; field {}",
            metadata
                .iter()
                .zip(before_metadata)
                .position(|(a, b)| a != b)
                .and_then(|index| FIELDS.get(index))
                .copied()
                .unwrap_or("count")
        );
    }
}

fn snapshot_failure(actual: Snapshot, expected: &Snapshot) -> String {
    let failure = std::panic::catch_unwind(|| {
        assert_snapshot_eq(actual, expected, "source", &["--dry-run"]);
    })
    .expect_err("a changed snapshot must refuse equality");
    *failure.downcast::<String>().unwrap()
}

#[test]
fn snapshot_byte_failure_identifies_the_path_without_dumping_boundary_input() {
    let root = fixture();
    put(root.path(), "tasks/_index.json", vec![b'0'; 2_000_000]);
    let before = snapshot(&root.path().join("source"));
    let mut after = before.clone();
    after
        .get_mut(Path::new(".orchestry/tasks/_index.json"))
        .unwrap()
        .0[0] = b'1';
    let diagnostic = snapshot_failure(after, &before);
    assert!(
        diagnostic.contains("source snapshot bytes changed at \".orchestry/tasks/_index.json\"")
    );
    assert!(diagnostic.contains("--dry-run"));
    assert!(diagnostic.contains("first differing byte 0"));
    assert!(diagnostic.len() < 512, "{diagnostic}");
}

#[test]
fn snapshot_missing_entry_failure_names_the_path_without_dumping_all_entries() {
    let before: Snapshot = (0..2_000)
        .map(|index| {
            (
                PathBuf::from(format!("entry-{index:04}")),
                (vec![], vec![0; 11]),
            )
        })
        .collect();
    let mut after = before.clone();
    after.remove(Path::new("entry-1000")).unwrap();
    let diagnostic = snapshot_failure(after, &before);
    assert!(diagnostic.contains("first missing Some(\"entry-1000\")"));
    assert!(
        diagnostic.len() < 512,
        "diagnostic length: {}",
        diagnostic.len()
    );
}

#[test]
fn snapshot_added_entry_failure_names_the_unexpected_path() {
    let root = fixture();
    let before = snapshot(&root.path().join("source"));
    let mut after = before.clone();
    after.insert(PathBuf::from("extra"), (vec![], vec![0; 11]));
    let diagnostic = snapshot_failure(after, &before);
    assert!(diagnostic.contains("first added Some(\"extra\")"));
    assert!(diagnostic.len() < 512, "{diagnostic}");
}

#[test]
fn snapshot_metadata_only_failure_names_the_changed_field() {
    let root = fixture();
    let before = snapshot(&root.path().join("source"));
    let mut after = before.clone();
    after
        .get_mut(Path::new(".orchestry/templates/probe.md"))
        .unwrap()
        .1[2] ^= 0o100;
    let diagnostic = snapshot_failure(after, &before);
    assert!(diagnostic.contains("field mode"));
    assert!(diagnostic.contains(".orchestry/templates/probe.md"));
    assert!(diagnostic.len() < 1_024, "{diagnostic}");
}

// Fixture prerequisite (issue 567): the access-time assertions below prove
// something only on a mount where a plain read advances a stale atime (strictatime,
// or relatime with atime older than mtime). A noatime mount leaves atime alone, so
// probe the mount with the same kind of read and say so, instead of failing there
// or silently asserting nothing. The snapshot equality itself holds either way.
fn plain_read_advances_stale_atime() -> bool {
    use std::os::unix::fs::MetadataExt;
    use std::time::{Duration, SystemTime};
    let dir = tempfile::tempdir().unwrap();
    let probe = dir.path().join("probe");
    fs::write(&probe, b"x").unwrap();
    fs::File::open(&probe)
        .unwrap()
        .set_times(
            fs::FileTimes::new().set_accessed(SystemTime::UNIX_EPOCH + Duration::from_secs(1)),
        )
        .unwrap();
    assert_eq!(fs::read(&probe).unwrap(), b"x");
    fs::metadata(&probe).unwrap().atime() != 1
}

// An unrelated reader may advance atime without changing the import destination.
#[test]
fn destination_snapshot_allows_access_time_changes_but_preserves_write_times() {
    use std::time::{Duration, SystemTime};
    let root = tempfile::tempdir().unwrap();
    let payload = root.path().join("payload");
    fs::write(&payload, [0, 255, 1, 2]).unwrap();
    for path in [root.path(), payload.as_path()] {
        fs::File::open(path)
            .unwrap()
            .set_times(
                fs::FileTimes::new().set_accessed(SystemTime::UNIX_EPOCH + Duration::from_secs(1)),
            )
            .unwrap();
    }
    let before = snapshot(root.path());
    fs::read_dir(root.path()).unwrap().count();
    assert_eq!(fs::read(&payload).unwrap(), [0, 255, 1, 2]);
    if plain_read_advances_stale_atime() {
        for path in [root.path(), payload.as_path()] {
            assert_ne!(fs::metadata(path).unwrap().atime(), 1);
        }
    } else {
        eprintln!(
            "note: this mount does not advance a stale atime on read; the advance cannot be shown here"
        );
    }
    assert_snapshot_eq(
        snapshot(root.path()),
        &before,
        "destination",
        &["--resume", "--dry-run"],
    );
}

// Issue 567: the snapshot helper must record every write-time field on its own.
// Dropping mtime, mtime_nsec, ctime or ctime_nsec used to leave every importer
// test green, because the importers only ever make an allowed access-time
// change. The expectation comes from an independent stat, in the helper's
// documented slot order (device, inode, mode, links, uid, gid, size, mtime,
// mtime_nsec, ctime, ctime_nsec); the settable modification time gets distinct
// seconds and subseconds so no two slots can alias.
#[test]
fn snapshot_records_each_write_time_field_in_its_own_slot() {
    use std::os::unix::fs::MetadataExt;
    use std::time::{Duration, SystemTime};
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("payload");
    fs::write(&file, b"x").unwrap();
    fs::File::open(&file)
        .unwrap()
        .set_times(
            fs::FileTimes::new()
                .set_modified(SystemTime::UNIX_EPOCH + Duration::new(1_000_000_001, 123_456_789)),
        )
        .unwrap();
    let m = fs::symlink_metadata(&file).unwrap();
    let expected: Vec<i128> = vec![
        m.dev() as i128,
        m.ino() as i128,
        m.mode() as i128,
        m.nlink() as i128,
        m.uid() as i128,
        m.gid() as i128,
        m.size() as i128,
        1_000_000_001,
        123_456_789,
        m.ctime() as i128,
        m.ctime_nsec() as i128,
    ];
    assert_eq!(
        snapshot(root.path())[Path::new("payload")].1.clone(),
        expected
    );
}

// A write-time change must surface in its own slot: modification seconds and
// subseconds move one at a time, and a change-time-only inode change (the same
// mode applied again) must reach the snapshot too.
#[test]
fn snapshot_reports_modification_and_change_time_changes_in_their_own_slots() {
    use std::os::unix::fs::MetadataExt;
    use std::time::{Duration, Instant, SystemTime};
    const MTIME: usize = 7;
    const MTIME_NSEC: usize = 8;
    const CTIME: usize = 9;
    const CTIME_NSEC: usize = 10;
    let root = tempfile::tempdir().unwrap();
    let file = root.path().join("payload");
    fs::write(&file, b"x").unwrap();
    let set_mtime = |secs: u64, nanos: u32| {
        fs::File::open(&file)
            .unwrap()
            .set_times(
                fs::FileTimes::new()
                    .set_modified(SystemTime::UNIX_EPOCH + Duration::new(secs, nanos)),
            )
            .unwrap();
    };
    let slots = || snapshot(root.path())[Path::new("payload")].1.clone();
    let changed = |before: &[i128], after: &[i128]| -> Vec<usize> {
        assert_eq!(before.len(), after.len(), "snapshot slot count changed");
        (0..before.len())
            .filter(|&i| before[i] != after[i])
            .collect()
    };
    set_mtime(1_000_000_000, 5);
    let base = slots();
    set_mtime(1_000_000_001, 5);
    let seconds = slots();
    assert!(
        changed(&base, &seconds).contains(&MTIME),
        "a modification-time seconds change is not recorded"
    );
    assert!(!changed(&base, &seconds).contains(&MTIME_NSEC));
    set_mtime(1_000_000_001, 6);
    let subseconds = slots();
    assert!(
        changed(&seconds, &subseconds).contains(&MTIME_NSEC),
        "a modification-time subsecond change is not recorded"
    );
    assert!(!changed(&seconds, &subseconds).contains(&MTIME));
    // Re-applying the same mode moves only the inode change time. A coarse
    // kernel clock can give two quick changes one timestamp, so repeat the
    // change (no sleep) until the change time moves.
    let mode = fs::metadata(&file).unwrap().permissions();
    let before = fs::symlink_metadata(&file).unwrap();
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        fs::set_permissions(&file, mode.clone()).unwrap();
        let now = fs::symlink_metadata(&file).unwrap();
        if (now.ctime(), now.ctime_nsec()) != (before.ctime(), before.ctime_nsec()) {
            break;
        }
        assert!(Instant::now() < deadline, "change time never advanced");
    }
    let moved = changed(&subseconds, &slots());
    assert!(
        !moved.is_empty(),
        "a change-time-only inode change is not recorded"
    );
    assert!(
        moved.iter().all(|slot| [CTIME, CTIME_NSEC].contains(slot)),
        "only change-time slots may move, moved {moved:?}"
    );
}

#[test]
fn repeated_snapshots_preserve_stale_directory_access_time() {
    use std::time::{Duration, SystemTime};

    let root = tempfile::tempdir().unwrap();
    let nested = root.path().join("nested");
    let payload = nested.join("payload");
    fs::create_dir(&nested).unwrap();
    fs::write(&payload, [0, 255, 1, 2]).unwrap();
    std::os::unix::fs::symlink("nested", root.path().join("link")).unwrap();
    let stale = SystemTime::UNIX_EPOCH + Duration::new(946684800, 123456789);
    // Seed both directories and the regular file: a walker that read the payload
    // without O_NOATIME would advance exactly this atime (issue 553).
    for path in [root.path(), nested.as_path(), payload.as_path()] {
        fs::File::open(path)
            .unwrap()
            .set_times(fs::FileTimes::new().set_accessed(stale))
            .unwrap();
    }
    let atimes = || -> Vec<_> {
        [root.path(), nested.as_path(), payload.as_path()]
            .map(|path| fs::symlink_metadata(path).unwrap())
            .iter()
            .map(|m| (m.atime(), m.atime_nsec()))
            .collect()
    };
    let before = atimes();
    assert_eq!(before, vec![(946684800, 123456789); 3]);
    let first = snapshot(root.path());
    // A walker that skips an entry would still repeat itself, so name them all.
    assert_eq!(
        first.keys().map(PathBuf::as_path).collect::<Vec<_>>(),
        [
            Path::new(""),
            Path::new("link"),
            Path::new("nested"),
            Path::new("nested/payload")
        ]
    );
    assert_eq!(first[Path::new("nested/payload")].0, [0, 255, 1, 2]);
    assert_eq!(atimes(), before, "the first observation advanced an atime");
    for _ in 0..3 {
        assert_eq!(snapshot(root.path()), first);
        assert_eq!(
            atimes(),
            before,
            "observer must preserve even the first stale atime"
        );
    }
}

// Publishing the pointer changes the project directory's size and times.
// Its identity, permissions and every pre-existing entry must remain unchanged.
fn assert_completed_source(mut actual: Snapshot, expected: &Snapshot) {
    assert!(actual.remove(Path::new(".orch-project")).is_some());
    let mut expected = expected.clone();
    let actual_root = actual.remove(Path::new("")).unwrap();
    let expected_root = expected.remove(Path::new("")).unwrap();
    assert_eq!(&actual_root.1[..6], &expected_root.1[..6]);
    assert_eq!(actual, expected);
}

fn refusal_parity(root: &Path, existing: bool) -> Value {
    let source = snapshot(&root.join("source"));
    let destination = destination_snapshot(&root.join("data"));
    let mut report = None;
    let modes: &[&[&str]] = if existing {
        &[&["--resume", "--dry-run"], &["--resume"]]
    } else {
        &[&["--dry-run"], &[]]
    };
    for args in modes {
        let value = run(root, args, 2);
        assert_eq!(value["imported"], 0);
        assert_eq!(value["unfinished"], false);
        assert_snapshot_eq(snapshot(&root.join("source")), &source, "source", args);
        assert_destination_eq(
            destination_snapshot(&root.join("data")),
            &destination,
            &root.join("data"),
        );
        if !existing {
            assert!(!root.join("data").exists());
        }
        if let Some(previous) = &report {
            assert_eq!(&value["preflight"], previous);
        } else {
            report = Some(value["preflight"].clone());
        }
    }
    report.unwrap()
}

fn prepare(existing: bool) -> tempfile::TempDir {
    let root = fixture();
    if existing {
        assert_eq!(unfinished(root.path(), &[])["imported"], FIXTURE_ROWS);
    }
    root
}

fn finding<'a>(report: &'a Value, rule: &str) -> &'a Value {
    let listed = report["refusals"]["listed"].as_array().unwrap();
    assert_eq!(listed.len(), 1, "{report}");
    assert_eq!(report["refusals"]["more"], 0);
    assert_eq!(listed[0]["rule"], rule, "{report}");
    &listed[0]
}

#[test]
fn c_v2_to_v6_v9_v12_v13_refusals_match_in_both_modes_without_writes() {
    for existing in [false, true] {
        for (input, rule, legacy) in [
            ("", "documents", true),
            (" \n  \n", "documents", true),
            ("# synthetic config\n", "documents", true),
            ("\t\n", "unreadable", false),
            ("null\n", "unreadable", true),
            ("~\n", "unreadable", true),
            ("---\n", "unreadable", true),
            ("{}\n---\n{}\n", "documents", false),
            ("42\n", "unreadable", true),
            ("[1]\n", "unreadable", true),
            ("\"x\"\n", "unreadable", true),
            ("...\n", "unreadable", false),
        ] {
            let root = prepare(existing);
            put(root.path(), "config.yml", input);
            let report = refusal_parity(root.path(), existing);
            let f = finding(&report, rule);
            assert_eq!(f["path"], ".orchestry/config.yml");
            assert_eq!(f["detail"].as_str().unwrap().contains("1.0 read"), legacy);
            if rule == "documents" {
                let documents = if input.contains("---") { "2" } else { "0" };
                assert_eq!(f["limit"], 1);
                assert_eq!(f["observed"], documents);
                if documents == "0" {
                    assert!(
                        f["detail"]
                            .as_str()
                            .unwrap()
                            .contains("expected one document, found 0")
                    );
                }
            }
        }
    }
}

fn notes<'a>(report: &'a Value, rule: &'a str) -> impl Iterator<Item = &'a Value> {
    report["notes"]["listed"]
        .as_array()
        .unwrap()
        .iter()
        .filter(move |f| f["rule"] == rule)
}

#[test]
fn c_v1_v7_v8_v14_defaults_and_explicit_caps_match_before_template_writes() {
    for (input, cap, inherited) in [
        (None, 6, true),
        (Some("{}\n"), 6, true),
        (Some("project: {name: p}\n"), 6, true),
        (Some("scheduling: {poll_interval_ms: 1234}\n"), 6, true),
        (Some("scheduling: {max_concurrent_agents: 2}\n"), 2, false),
        (Some("scheduling: {max_concurrent_agents: 6}\n"), 6, false),
        (Some("scheduling: {max_concurrent_agents: 12}\n"), 12, false),
    ] {
        let root = fixture();
        if let Some(input) = input {
            put(root.path(), "config.yml", input);
        }
        let before = snapshot(&root.path().join("source"));
        let dry = run(root.path(), &["--dry-run"], 0);
        assert!(!root.path().join("data").exists());
        let write = run(root.path(), &[], 0);
        assert_eq!(dry["preflight"], write["preflight"]);
        assert_eq!(dry["preflight"]["run_cap"], cap);
        assert_eq!(
            notes(&dry["preflight"], "config_default").count(),
            usize::from(inherited)
        );
        assert_eq!(dry["preflight"]["refusals"]["listed"], json!([]));
        // Only a limit the source sets is stored, as one row more (T21-O1).
        assert_eq!(
            write["imported"],
            FIXTURE_ROWS + usize::from(!inherited),
            "{input:?}"
        );
        assert_eq!(write["unfinished"], false);
        assert_eq!(
            native_query(
                root.path(),
                "SELECT value FROM project_config WHERE key='run_cap'"
            ),
            if inherited {
                json!([])
            } else {
                json!([[cap.to_string()]])
            },
            "{input:?}"
        );
        assert_completed_source(snapshot(&root.path().join("source")), &before);
    }
}

fn entity(store: &str, id: &str) -> Value {
    let time = "2025-01-01T00:00:00.000Z";
    // Match the real typed fixtures in import_preflight_compat, including the
    // manual agent policy so acceptance tests do not ask for preapproval.
    match store {
        "tasks" => {
            json!({"id":id,"title":id,"description":"d","status":"todo","priority":1,"created_at":time,"updated_at":time,"attempts":0,"max_attempts":3})
        }
        "agents" => {
            json!({"id":id,"name":id,"adapter":"shell","role":"r","status":"idle","created_at":time,"updated_at":time,"config":{"approval_policy":"manual"},"stats":{"tasks_completed":0,"tasks_failed":0,"total_runs":0,"total_runtime_ms":0}})
        }
        "goals" => {
            json!({"id":id,"title":id,"description":"d","status":"active","created_at":time,"updated_at":time})
        }
        "messages" => {
            json!({"id":id,"channel":"broadcast","from_agent_id":"cli","to_agent_id":null,"subject":id,"body":"m","created_at":time,"status":"pending"})
        }
        "context" => json!({"key":id,"value":id,"created_at":time,"updated_at":time}),
        _ => unreachable!(),
    }
}

fn populate(root: &Path, store: &str) {
    let ext = if matches!(store, "messages" | "context") {
        "json"
    } else {
        "yml"
    };
    for id in ["c", "a", "b"] {
        put(
            root,
            &format!("{store}/{id}.{ext}"),
            entity(store, id).to_string(),
        );
    }
}

#[test]
fn x_v4_to_v7_bad_entries_precede_both_duplicate_shapes_without_writes() {
    for existing in [false, true] {
        for store in STORES {
            let key = if store == "context" { "key" } else { "id" };
            for (input, rule, observed) in [
                (json!([0]), "index_entry", Value::Null),
                (json!([{}]), "index_entry", Value::Null),
                (json!([{key:1}]), "index_entry", Value::Null),
                (json!([{key:"b"},{key:"b"},0]), "index_entry", Value::Null),
                (json!([0,{key:"b"},{key:"b"}]), "index_entry", Value::Null),
                (json!([{key:"b"},{key:"b"}]), "index_duplicate", json!("b")),
                (
                    json!([entity(store, "b"), entity(store, "b")]),
                    "index_duplicate",
                    json!("b"),
                ),
                (json!([{key:"z"},{key:"z"}]), "index_duplicate", json!("z")),
            ] {
                let root = prepare(existing);
                populate(root.path(), store);
                put(
                    root.path(),
                    &format!("{store}/_index.json"),
                    input.to_string(),
                );
                let report = refusal_parity(root.path(), existing);
                let f = finding(&report, rule);
                assert_eq!(f["path"], format!(".orchestry/{store}/_index.json"));
                assert_eq!(f["limit"], Value::Null);
                assert_eq!(f["observed"], observed);
                let detail = f["detail"].as_str().unwrap();
                if rule == "index_duplicate" {
                    assert!(detail.contains("only if every entry was a complete entity"));
                    assert!(detail.contains("otherwise rebuilt"));
                } else {
                    assert!(detail.contains("1.0 rebuilt"));
                }
            }
        }
    }
}

#[test]
fn x_v1_to_v3_v8_to_v11_index_order_is_previewed_identically_before_template_writes() {
    for store in STORES {
        let key = if store == "context" { "key" } else { "id" };
        for (input, expected, unreadable) in [
            (None, vec!["a", "b", "c"], true),
            (Some("[".to_owned()), vec!["a", "b", "c"], true),
            (Some("{}".to_owned()), vec!["a", "b", "c"], true),
            (Some("null".to_owned()), vec!["a", "b", "c"], true),
            (Some("[]".to_owned()), vec!["a", "b", "c"], false),
            (
                Some(json!([{key:"A"},{key:"a"}]).to_string()),
                vec!["a", "b", "c"],
                false,
            ),
            (
                Some(json!([{key:"b"},{key:"zzz"}]).to_string()),
                vec!["b", "a", "c"],
                false,
            ),
            (
                Some(json!([{key:"../x"}]).to_string()),
                vec!["a", "b", "c"],
                false,
            ),
        ] {
            let root = fixture();
            populate(root.path(), store);
            if let Some(input) = input {
                put(root.path(), &format!("{store}/_index.json"), input);
            }
            let before = snapshot(&root.path().join("source"));
            let dry = run(root.path(), &["--dry-run"], 0);
            assert!(!root.path().join("data").exists());
            let write = run(root.path(), &[], 0);
            assert_eq!(dry["preflight"], write["preflight"]);
            let report = &dry["preflight"];
            let order: Vec<_> = report["order"]["listed"]
                .as_array()
                .unwrap()
                .iter()
                .filter(|row| row["store"] == store)
                .map(|row| row["id"].as_str().unwrap())
                .collect();
            assert_eq!(order, expected, "{report}");
            assert_eq!(
                notes(report, "index_unreadable").count(),
                usize::from(unreadable)
            );
            assert_completed_source(snapshot(&root.path().join("source")), &before);
            // Each populated family has exactly three native rows, in addition
            // to the default settings and the fixture template.
            assert_eq!(report["counts"][store], 3, "{store}: {report}");
            assert_eq!(write["imported"], FIXTURE_ROWS + 3, "{store}: {write}");
        }
    }
}

#[test]
fn c_v10_and_x_v12_byte_limits_refuse_before_creating_or_changing_destination() {
    for existing in [false, true] {
        for (path, bytes, limit) in [
            ("config.yml", vec![b'#'; 1_048_577], 1_048_576),
            ("tasks/_index.json", vec![b' '; 16_777_217], 16_777_216),
        ] {
            let root = prepare(existing);
            put(root.path(), path, bytes);
            let report = refusal_parity(root.path(), existing);
            let f = finding(&report, "bytes");
            assert_eq!(f["path"], format!(".orchestry/{path}"));
            assert_eq!(f["limit"], limit);
            assert_eq!(f["observed"], (limit + 1).to_string());
            assert_eq!(notes(&report, "index_unreadable").count(), 0);
        }
    }
}

#[test]
fn r111_adjacent_blank_and_malformed_lines_form_one_gap_in_both_mode_reports() {
    let event = r#"{"timestamp":"2025-01-01T00:00:00.000Z","type":"done","data":"synthetic"}"#;
    for blank in ["", " ", "\u{2003}", "\u{00a0}"] {
        let root = fixture();
        put(
            root.path(),
            "runs/run_synthetic.jsonl",
            format!("{event}\r\n{blank}\r\n{blank}\r\ninvalid\r\n{event}\r\n"),
        );
        let before = snapshot(&root.path().join("source"));
        let dry = run(root.path(), &["--dry-run"], 0);
        let write = run(root.path(), &[], 0);
        assert_eq!(dry["preflight"], write["preflight"]);
        assert_eq!(dry["preflight"]["counts"]["run_events"], 2);
        assert_eq!(dry["preflight"]["counts"]["run_event_gaps"], 1);
        assert_completed_source(snapshot(&root.path().join("source")), &before);
    }
}

#[test]
fn c_v11_empty_typed_documents_keep_zero_document_wording_without_writes() {
    for existing in [false, true] {
        for store in ["tasks", "agents", "goals", "teams"] {
            let root = prepare(existing);
            put(root.path(), &format!("{store}/empty.yml"), "");
            let report = refusal_parity(root.path(), existing);
            let f = finding(&report, "documents");
            assert_eq!(f["path"], format!(".orchestry/{store}/empty.yml"));
            assert_eq!(f["observed"], "0");
            let detail = f["detail"].as_str().unwrap();
            assert!(detail.contains("expected one document, found 0"));
            assert!(!detail.contains("1.0 read"));
        }
    }
}

#[test]
fn x_v14_symlinks_fifos_and_hard_links_are_terminal_prewrite_refusals() {
    use std::os::unix::fs::symlink;
    for existing in [false, true] {
        for kind in ["symlink", "fifo", "hardlink"] {
            let root = prepare(existing);
            let target = root.path().join("target.json");
            fs::write(&target, "[]").unwrap();
            let index = root.path().join("source/.orchestry/tasks/_index.json");
            fs::create_dir_all(index.parent().unwrap()).unwrap();
            match kind {
                "symlink" => symlink(&target, &index).unwrap(),
                "hardlink" => fs::hard_link(&target, &index).unwrap(),
                "fifo" => nix::unistd::mkfifo(&index, nix::sys::stat::Mode::S_IRUSR).unwrap(),
                _ => unreachable!(),
            }
            let target_before = snapshot(&target);
            let report = refusal_parity(root.path(), existing);
            assert_eq!(
                finding(&report, "file_kind")["path"],
                ".orchestry/tasks/_index.json"
            );
            assert_eq!(notes(&report, "index_unreadable").count(), 0);
            assert_eq!(snapshot(&target), target_before);
        }
    }
}

#[test]
fn hostile_duplicate_diagnostics_are_bounded_and_escaped_in_both_modes() {
    for existing in [false, true] {
        let root = prepare(existing);
        let identity = format!("../\u{1b}[31m\n{}", "x".repeat(2_000));
        put(
            root.path(),
            "tasks/_index.json",
            json!([{"id":identity},{"id":identity}]).to_string(),
        );
        let report = refusal_parity(root.path(), existing);
        let f = finding(&report, "index_duplicate");
        let observed = f["observed"].as_str().unwrap();
        assert!(observed.len() < 1_100, "{observed}");
        assert!(!observed.contains('\u{1b}'));
        assert!(!observed.contains('\n'));
        assert!(observed.contains("\\u{1b}"));
        assert_eq!(f["path"], ".orchestry/tasks/_index.json");
    }
}

#[test]
fn tab_led_content_vertical_tab_escape_and_bom_tab_refuse_without_legacy_defaults() {
    for existing in [false, true] {
        for input in [
            "\t{}\n",
            "\tproject: {name: p}\n",
            "\u{b}{}\n",
            "\u{1b}{}\n",
            "\u{feff}\t{}\n",
        ] {
            let root = prepare(existing);
            put(root.path(), "config.yml", input);
            let report = refusal_parity(root.path(), existing);
            let f = finding(&report, "unreadable");
            assert_eq!(f["path"], ".orchestry/config.yml");
            assert!(!f["detail"].as_str().unwrap().contains("1.0 read"));
            assert_eq!(report["run_cap"], Value::Null);
        }
    }
}

#[test]
fn terminal_index_open_error_is_io_and_never_an_unreadable_index() {
    use std::os::unix::fs::PermissionsExt;
    // Issue 533: root (or CAP_DAC_OVERRIDE) reads a mode-000 file, so the kernel
    // EACCES this canary needs does not exist there. Skip deliberately and say so,
    // rather than report a production importer defect.
    if nix::unistd::geteuid().is_root() {
        eprintln!("skipped: mode-000 EACCES fixture requires an unprivileged process");
        return;
    }
    for existing in [false, true] {
        let root = prepare(existing);
        put(root.path(), "tasks/_index.json", "[]");
        let index = root.path().join("source/.orchestry/tasks/_index.json");
        // Unlike the unit-level mid-stream injected error, this exercises the
        // real confined open in the CLI. Restore mode only after all assertions.
        fs::set_permissions(&index, fs::Permissions::from_mode(0o000)).unwrap();
        // A non-root process holding CAP_DAC_OVERRIDE bypasses mode 000 too.
        // Ordinary users must actually observe the intended kernel EACCES.
        match fs::File::open(&index) {
            Ok(_) => {
                fs::set_permissions(&index, fs::Permissions::from_mode(0o600)).unwrap();
                eprintln!("skipped: mode-000 scenario unavailable to a privileged reader");
                continue;
            }
            Err(error) => assert_eq!(error.kind(), std::io::ErrorKind::PermissionDenied),
        }
        // The snapshot cannot read the intentionally unreadable file. Keep the
        // metadata and inode separately, and use the kernel error as the input.
        let meta = fs::metadata(&index).unwrap();
        let before = destination_snapshot(&root.path().join("data"));
        let dry_args: &[&str] = if existing {
            &["--resume", "--dry-run"]
        } else {
            &["--dry-run"]
        };
        let write_args: &[&str] = if existing { &["--resume"] } else { &[] };
        let dry = run(root.path(), dry_args, 2);
        assert_destination_eq(
            destination_snapshot(&root.path().join("data")),
            &before,
            &root.path().join("data"),
        );
        let write = run(root.path(), write_args, 2);
        assert_destination_eq(
            destination_snapshot(&root.path().join("data")),
            &before,
            &root.path().join("data"),
        );
        assert_eq!(dry["preflight"], write["preflight"]);
        assert_eq!(
            finding(&dry["preflight"], "io")["path"],
            ".orchestry/tasks/_index.json"
        );
        assert_eq!(notes(&dry["preflight"], "index_unreadable").count(), 0);
        assert_eq!(dry["imported"], 0);
        assert_eq!(write["unfinished"], false);
        let after = fs::metadata(&index).unwrap();
        assert_eq!(
            (after.ino(), after.mode(), after.ctime(), after.ctime_nsec()),
            (meta.ino(), meta.mode(), meta.ctime(), meta.ctime_nsec())
        );
        fs::set_permissions(&index, fs::Permissions::from_mode(0o600)).unwrap();
        assert_eq!(fs::read(index).unwrap(), b"[]");
    }
}

// Issue 532. The observer is destination_snapshot's read-only native SQL read
// (mode=ro): it opens the database the importer wrote and lists every row, so a
// zero here is a fact about the file, not about the command's own report.
fn project_config_has(rows: &Value, key: &str) -> bool {
    rows["project_config"]
        .as_array()
        .unwrap()
        .iter()
        .any(|row| row[1] == key)
}

fn auto_agent_source(existing: bool) -> tempfile::TempDir {
    let root = prepare(existing);
    let mut agent = entity("agents", "a");
    agent["config"]["approval_policy"] = json!("auto");
    put(root.path(), "agents/a.yml", agent.to_string());
    root
}

// Read named columns from the importer's database through the same read-only
// handle the destination observer uses, so expectations never depend on the
// physical column order of a table.
fn native_query(root: &Path, sql: &str) -> Value {
    let name = orch_infra::data_dir::paths::default_name(&root.join("source")).unwrap();
    let output = Command::new("/usr/bin/python3")
        .env_clear()
        .args([
            "-I",
            "-c",
            r#"
import sqlite3,json,sys
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
print(json.dumps([list(r) for r in c.execute(sys.argv[2])]))
"#,
        ])
        .arg(root.join("data").join(name).join("orch.db"))
        .arg(sql)
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

fn sha256_hex(bytes: impl AsRef<[u8]>) -> String {
    use sha2::{Digest, Sha256};
    format!("{:x}", Sha256::digest(bytes))
}

// The 18 settings 1.0 ran a project with plus the inert legacy.config object
// (R70); `run_cap` stands in for scheduling.max_concurrent_agents. Values are
// 1.0's own defaults (orch-domain config defaults) unless the fixture's
// config.yml sets them; each is compact JSON.
const NATIVE_CONFIG_KEYS: [&str; 19] = [
    "defaults.agent.adapter",
    "defaults.agent.approval_policy",
    "defaults.agent.max_turns",
    "defaults.agent.prompt_mode",
    "defaults.agent.stall_timeout_ms",
    "defaults.agent.timeout_ms",
    "defaults.agent.workspace_mode",
    "defaults.task.max_attempts",
    "defaults.task.priority",
    "legacy.config",
    "peer.listen",
    "peer.name",
    "project.description",
    "project.name",
    "prompt",
    "run_cap",
    "scheduling.poll_interval_ms",
    "scheduling.retry_base_delay_ms",
    "scheduling.retry_max_delay_ms",
];

#[test]
fn confirmed_auto_agent_write_stores_the_template_settings_agent_and_preapproval() {
    // Issue 532, current contract (R70, R93, R133). The control for the two
    // refusal tests below: the native observer sees every row a confirmed import
    // owes, so their absence there is not a blind spot. Each expectation is
    // derived from the synthetic source bytes and the contract, never read back
    // from the importer's own report.
    let root = auto_agent_source(false);
    let config = "project: {name: synthetic-owner-project}\nscheduling: {max_concurrent_agents: 2}\nextension_key: {preapproval: false}\n";
    put(root.path(), "config.yml", config);
    let agent_bytes = fs::read(root.path().join("source/.orchestry/agents/a.yml")).unwrap();
    let write = run(root.path(), &["--yes"], 0);
    assert_eq!(write["unfinished"], false);
    let root = root.path();

    // Everything is one project's, and the completion left no unfinished marker.
    assert_eq!(
        native_query(
            root,
            "SELECT count(DISTINCT project_id) FROM (\
             SELECT project_id FROM templates UNION ALL SELECT project_id FROM agents \
             UNION ALL SELECT project_id FROM project_config \
             UNION ALL SELECT project_id FROM import_manifest)"
        ),
        json!([[1]])
    );
    assert_eq!(
        native_query(
            root,
            "SELECT count(*) FROM daemon_config WHERE key LIKE 'import:%'"
        ),
        json!([[0]])
    );

    // The one template: its name is the file name without ".md", its body is the
    // file's exact bytes, and it is the first of its family.
    assert_eq!(
        native_query(
            root,
            "SELECT name, name_form, body, body_form, position, revision FROM templates"
        ),
        json!([["probe", 0, "synthetic template", 0, 1, 1]])
    );

    // The one agent keeps its identity, is the first of its family and keeps its
    // own `auto` policy in its stored detail (its row's `config` column is the
    // constant `{}`).
    assert_eq!(
        native_query(
            root,
            "SELECT id, name, adapter, role, status, position, revision FROM agents"
        ),
        json!([["a", "a", "shell", "r", "idle", 1, 1]])
    );
    let detail = native_query(
        root,
        "SELECT detail FROM entity_details WHERE family = 'agent' AND entity_key = 'a'",
    );
    let detail: Value = serde_json::from_str(detail[0][0].as_str().unwrap()).unwrap();
    assert_eq!(detail["config"]["approval_policy"], "auto", "{detail}");

    // Native settings: the keys the file sets are imported at their values, every
    // other key at 1.0's default, the unknown key only inside the inert
    // legacy.config object. `onboarding_completed` comes from the absent
    // state.json (false) and `preapproval` from the confirmed auto agent (true):
    // the extension key that says false cannot decide it.
    let expected: BTreeMap<&str, &str> = BTreeMap::from([
        ("defaults.agent.adapter", "\"claude\""),
        ("defaults.agent.approval_policy", "\"auto\""),
        ("defaults.agent.max_turns", "50"),
        ("defaults.agent.prompt_mode", "\"normal\""),
        ("defaults.agent.stall_timeout_ms", "600000"),
        ("defaults.agent.timeout_ms", "3600000"),
        ("defaults.agent.workspace_mode", "\"worktree\""),
        ("defaults.task.max_attempts", "3"),
        ("defaults.task.priority", "3"),
        (
            "legacy.config",
            r#"{"extension_key":{"preapproval":false}}"#,
        ),
        ("onboarding_completed", "false"),
        ("peer.listen", "null"),
        ("peer.name", "null"),
        ("preapproval", "true"),
        ("project.description", "null"),
        ("project.name", "\"synthetic-owner-project\""),
        ("prompt", "null"),
        ("run_cap", "2"),
        ("scheduling.poll_interval_ms", "10000"),
        ("scheduling.retry_base_delay_ms", "10000"),
        ("scheduling.retry_max_delay_ms", "300000"),
    ]);
    let settings = native_query(root, "SELECT key, value FROM project_config");
    let settings: BTreeMap<&str, &str> = settings
        .as_array()
        .unwrap()
        .iter()
        .map(|row| (row[0].as_str().unwrap(), row[1].as_str().unwrap()))
        .collect();
    assert_eq!(settings, expected);

    // Manifest: each source entity is recorded under the hash of its own bytes;
    // the absent state.json under the hash of no bytes. The derived preapproval
    // and onboarding rows have no source file of their own.
    let mut expected = vec![
        json!(["agent", "a", sha256_hex(&agent_bytes)]),
        json!(["state", "state.json", sha256_hex("")]),
        json!(["template", "probe", sha256_hex("synthetic template")]),
    ];
    expected.extend(
        NATIVE_CONFIG_KEYS
            .iter()
            .map(|key| json!(["config", key, sha256_hex(config)])),
    );
    expected.sort_by_key(|row| (row[0].to_string(), row[1].to_string()));
    let mut actual = native_query(
        root,
        "SELECT entity, entity_id, source_sha256 FROM import_manifest \
         WHERE entity IN ('agent','template','config','state')",
    )
    .as_array()
    .unwrap()
    .clone();
    actual.sort_by_key(|row| (row[0].to_string(), row[1].to_string()));
    assert_eq!(actual, expected);
}

#[test]
fn unconfirmed_auto_agent_write_to_a_fresh_destination_creates_no_database() {
    let root = auto_agent_source(false);
    let write = run(root.path(), &[], 2);
    assert!(
        write["detail"]
            .as_str()
            .unwrap()
            .contains("owner confirmation")
    );
    assert_eq!(write["imported"], 0);
    assert_eq!(write["unfinished"], false);
    assert_eq!(
        destination_snapshot(&root.path().join("data")).1,
        Value::Null,
        "a refused write must not create a database"
    );
    assert!(!root.path().join("data").exists());
}

#[test]
fn unconfirmed_auto_agent_resume_creates_no_agent_config_or_preapproval_row() {
    let root = auto_agent_source(true);
    let data = root.path().join("data");
    let before = destination_snapshot(&data).1;
    assert_eq!(before["agents"], json!([]), "fixture has no agent yet");
    assert!(!project_config_has(&before, "preapproval"));
    let write = run(root.path(), &["--resume"], 2);
    assert!(
        write["detail"]
            .as_str()
            .unwrap()
            .contains("owner confirmation")
    );
    assert_eq!(write["imported"], 0);
    assert_eq!(write["unfinished"], false);
    let after = destination_snapshot(&data).1;
    assert_eq!(after["agents"], json!([]));
    assert!(!project_config_has(&after, "preapproval"));
    assert_eq!(after["project_config"], before["project_config"]);
}

#[test]
fn dry_run_auto_policy_is_a_confirmation_preview_and_creates_nothing() {
    for existing in [false, true] {
        let root = prepare(existing);
        let mut agent = entity("agents", "a");
        agent["config"]["approval_policy"] = json!("auto");
        put(root.path(), "agents/a.yml", agent.to_string());
        let source = snapshot(&root.path().join("source"));
        let destination = destination_snapshot(&root.path().join("data"));
        let modes: &[&[&str]] = if existing {
            &[&["--resume", "--dry-run"], &["--resume"]]
        } else {
            &[&["--dry-run"], &[]]
        };
        let dry = run(root.path(), modes[0], 0);
        let report = &dry["preflight"];
        assert_eq!(report["preapproval_requires_confirmation"], true);
        assert_eq!(notes(report, "preapproval_confirmation").count(), 1);
        assert_eq!(report["refusals"]["listed"], json!([]));
        assert_eq!(dry["imported"], 0);
        assert_eq!(dry["unfinished"], false);
        assert_snapshot_eq(
            snapshot(&root.path().join("source")),
            &source,
            "source",
            modes[0],
        );
        assert_destination_eq(
            destination_snapshot(&root.path().join("data")),
            &destination,
            &root.path().join("data"),
        );

        let write = run(root.path(), modes[1], 2);
        assert_eq!(write["preflight"], *report);
        assert!(
            write["detail"]
                .as_str()
                .unwrap()
                .contains("owner confirmation")
        );
        assert_eq!(write["imported"], 0);
        assert_eq!(write["unfinished"], false);
        assert_snapshot_eq(
            snapshot(&root.path().join("source")),
            &source,
            "source",
            modes[1],
        );
        assert_destination_eq(
            destination_snapshot(&root.path().join("data")),
            &destination,
            &root.path().join("data"),
        );
        if !existing {
            assert!(!root.path().join("data").exists());
        }
    }
}

#[test]
fn x_v12_depth_and_node_boundaries_keep_budget_precedence_in_both_modes() {
    for existing in [false, true] {
        for (input, rule) in [
            (
                format!("{}0{}", "[".repeat(64), "]".repeat(64)),
                "index_entry",
            ),
            (format!("{}0{}", "[".repeat(65), "]".repeat(65)), "depth"),
            (format!("[{}0]", "0,".repeat(999_998)), "index_entry"),
            (format!("[{}0]", "0,".repeat(999_999)), "nodes"),
        ] {
            let root = prepare(existing);
            put(root.path(), "tasks/_index.json", input);
            let report = refusal_parity(root.path(), existing);
            let f = finding(&report, rule);
            assert_eq!(f["path"], ".orchestry/tasks/_index.json");
            assert_eq!(notes(&report, "index_unreadable").count(), 0);
            match rule {
                "depth" => assert_eq!(f["limit"], 64),
                "nodes" => assert_eq!(f["limit"], 1_000_000),
                _ => assert_eq!(f["limit"], Value::Null),
            }
        }
    }
}

// Issue 271's full bounded comparison is intentionally opt-in: it is a retained
// compatibility/resource case, not a new latency promise or a comparison rewrite.
//
// Run the original nested opaque fixture at the default selected memory limit.
#[test]
#[ignore = "bounded issue 271 comparison; run explicitly on Linux"]
fn issue_271_nested_opaque_comparison_survives_the_real_caller() {
    let root = fixture();
    let base = entity("context", "a").to_string();
    let nested = format!(
        "{}{}{}",
        "[".repeat(61),
        vec!["1e999"; 899_900].join(","),
        "]".repeat(61)
    );
    let document = format!("{{\"ignored\":{nested},{}", &base[1..]);
    put(root.path(), "context/a.json", &document);
    put(root.path(), "context/_index.json", format!("[{document}]"));
    let before = snapshot(&root.path().join("source"));
    let dry = run(root.path(), &["--dry-run"], 0);
    assert_snapshot_eq(
        snapshot(&root.path().join("source")),
        &before,
        "source",
        &["--dry-run"],
    );
    assert!(!root.path().join("data").exists());
    let written = run(root.path(), &[], 0);
    assert_eq!(dry["preflight"], written["preflight"]);
    assert_eq!(dry["preflight"]["counts"]["context"], 1);
    assert_eq!(notes(&dry["preflight"], "index_differs").count(), 0);
    assert_eq!(written["imported"], FIXTURE_ROWS + 1);
    assert_eq!(written["unfinished"], false);
    assert_completed_source(snapshot(&root.path().join("source")), &before);
}

// E104: a Run whose Task ID the fixed SQLite heap cannot hold is refused before any write,
// in both modes and whatever the destination is. Synthetic IDs only.
const E104_LONG_TASK: usize = 12_582_913;

fn task_run(id: &str, task: &str) -> String {
    json!({
        "id": id, "task_id": task, "agent_id": "agent", "attempt": 1, "status": "failed",
        "started_at": "2025-01-01T00:00:00.000Z", "workspace_path": "/tmp/ws", "prompt": "p"
    })
    .to_string()
}

fn assert_fixed_heap_refusal(value: &Value, unfinished: bool, path: &str, observed: &str) {
    assert_eq!(value["exit_code"], 2, "{value}");
    assert_eq!(value["unfinished"], unfinished, "{value}");
    assert_eq!(value["imported"], 0, "{value}");
    assert!(
        value["detail"]
            .as_str()
            .unwrap()
            .contains("SQLite heap cannot hold a Run's first Task-identity key write"),
        "{value}"
    );
    let budget = &value["memory_budget"];
    assert_eq!(budget["mechanism"], "sqlite_heap", "{value}");
    assert_eq!(budget["phase"], "pre_write", "{value}");
    assert_eq!(budget["limit"], 1_073_741_824u64, "{value}");
    assert_eq!(budget["observed"], observed, "{value}");
    assert_eq!(budget["path"], path, "{value}");
}

#[test]
fn e104_a_long_task_id_is_refused_before_any_write_in_both_modes() {
    let root = fixture();
    put(
        root.path(),
        "runs/run_long.json",
        task_run("run_long", &"x".repeat(E104_LONG_TASK)),
    );
    let report = refusal_parity(root.path(), false);
    assert_eq!(report["counts"]["runs"], 1);
    let dry = run(root.path(), &["--dry-run"], 2);
    assert_fixed_heap_refusal(&dry, false, ".orchestry/runs/run_long.json", "138019129");
    let written = run(root.path(), &[], 2);
    assert_fixed_heap_refusal(
        &written,
        false,
        ".orchestry/runs/run_long.json",
        "138019129",
    );
    assert_eq!(dry["memory_budget"], written["memory_budget"]);
    assert!(!root.path().join("data").exists());
    assert!(!root.path().join("source/.orch-project").exists());
}

#[test]
fn e104_a_long_task_id_is_refused_on_a_retained_destination_which_stays_as_it_was() {
    let root = prepare(true);
    put(
        root.path(),
        "runs/run_long.json",
        task_run(
            "run_long",
            // The same length in bytes, in two-byte characters and one more byte.
            &format!("{}x", "é".repeat(E104_LONG_TASK / 2)),
        ),
    );
    let source = snapshot(&root.path().join("source"));
    let destination = destination_snapshot(&root.path().join("data"));
    for args in [&["--resume", "--dry-run"][..], &["--resume"][..], &[][..]] {
        let value = run(root.path(), args, 2);
        assert_fixed_heap_refusal(&value, true, ".orchestry/runs/run_long.json", "138019129");
        assert_snapshot_eq(
            snapshot(&root.path().join("source")),
            &source,
            "source",
            args,
        );
        assert_destination_eq(
            destination_snapshot(&root.path().join("data")),
            &destination,
            &root.path().join("data"),
        );
    }
}

#[test]
fn e104_a_task_id_below_the_threshold_by_bytes_not_characters_is_not_refused() {
    // 65,537 bytes in 32,769 characters and 65,536 bytes in 32,768: far below the threshold
    // whichever unit is counted, and past and at the inline text limit of the key.
    let root = fixture();
    let long = format!("{}0", "é".repeat(32_768));
    put(root.path(), "runs/run_a.json", task_run("run_a", &long));
    put(
        root.path(),
        "runs/run_b.json",
        task_run("run_b", &"é".repeat(32_768)),
    );
    let dry = run(root.path(), &["--dry-run"], 0);
    assert_eq!(dry["preflight"]["counts"]["runs"], 2);
    assert!(dry.get("memory_budget").is_none_or(Value::is_null), "{dry}");
    let written = run(root.path(), &[], 0);
    assert_eq!(written["imported"], FIXTURE_ROWS + 2);
    // The keys the importer wrote are the names a later claim of the same Task derives:
    // `claimed_run:<kind>:<form>:<hex of the UTF-8 bytes>`.
    let (_, rows) = destination_snapshot(&root.path().join("data"));
    let counters: Vec<&str> = rows["counters"]
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|row| row[1].as_str())
        .collect();
    let hex = |text: &str| text.bytes().map(|b| format!("{b:02x}")).collect::<String>();
    for (form, task) in [(1, long.as_str()), (0, &*"é".repeat(32_768))] {
        for kind in ["run_no", "attempt_no"] {
            let name = format!("claimed_run:{kind}:{form}:{}", hex(task));
            assert!(counters.contains(&name.as_str()), "{kind} form {form}");
        }
    }
}

// The gray zone between what the gate admits and what is proved to fail: the gate admits
// it, and the outcome is either a complete import or the heap refusal after writes began,
// with no committed row of that Run and the text that says a larger limit does not help.
#[test]
#[ignore = "bounded E104 gray-zone write of a 10 MB Task ID; run explicitly on Linux"]
fn e104_a_task_id_in_the_gray_zone_is_admitted_by_the_gate() {
    let root = fixture();
    put(
        root.path(),
        "runs/run_gray.json",
        task_run("run_gray", &"x".repeat(10_000_000)),
    );
    let dry = run(root.path(), &["--dry-run"], 0);
    assert_eq!(dry["preflight"]["counts"]["runs"], 1);
    let output = Command::new(env!("CARGO_BIN_EXE_orch"))
        .env_clear()
        .env("HOME", root.path().join("home"))
        .env("TMPDIR", root.path())
        .env("XDG_CONFIG_HOME", root.path().join("xdg"))
        .env("XDG_CACHE_HOME", root.path().join("xdg"))
        .env("XDG_RUNTIME_DIR", root.path().join("run"))
        .env(
            "ORCHESTRY_GLOBAL_CONFIG_PATH",
            root.path().join("global.yml"),
        )
        .env("ORCH_DATA_HOME", root.path().join("data"))
        .env("ORCH_SOCKET", root.path().join("socket"))
        .current_dir(root.path())
        .args(["--json", "import", "--from"])
        .arg(root.path().join("source"))
        .output()
        .unwrap();
    let value: Value = serde_json::from_slice(&output.stdout).unwrap();
    match output.status.code() {
        Some(0) => assert_eq!(value["imported"], FIXTURE_ROWS + 1, "{value}"),
        Some(1) => {
            assert_eq!(
                value["memory_budget"]["mechanism"], "sqlite_heap",
                "{value}"
            );
            assert_eq!(value["memory_budget"]["phase"], "post_write", "{value}");
            assert_eq!(value["unfinished"], true, "{value}");
            assert!(
                value["detail"]
                    .as_str()
                    .unwrap()
                    .starts_with("SQLite heap exhausted after writes began"),
                "{value}"
            );
            let (_, rows) = destination_snapshot(&root.path().join("data"));
            let runs = rows["runs"].as_array().map_or(0, Vec::len);
            assert_eq!(runs, 0, "no committed row of the Run: {rows}");
        }
        other => panic!("{other:?}: {value}"),
    }
}

// Only the computed destination's exact WAL/SHM may undergo SQLite housekeeping.
// Read every table in one transaction, including committed WAL rows. Keep the
// ordinary file snapshot intact until comparison so directory changes are
// allowed only when one of these two entries was created or removed.
fn destination_snapshot(root: &Path) -> (Snapshot, serde_json::Value) {
    let name =
        orch_infra::data_dir::paths::default_name(&root.parent().unwrap().join("source")).unwrap();
    let db = root.join(name).join("orch.db");
    let rows = if db.exists() {
        let output = std::process::Command::new("/usr/bin/python3")
            .env_clear()
            .args(["-I", "-c", r#"
import sqlite3,json,sys
c=sqlite3.connect('file:'+sys.argv[1]+'?mode=ro',uri=True)
c.execute('BEGIN')
out={}
for (name,) in c.execute("SELECT name FROM sqlite_master WHERE type='table' ORDER BY name").fetchall():
    quoted='"'+name.replace('"','""')+'"'
    rows=[[{'blob':v.hex()} if isinstance(v,bytes) else v for v in row] for row in c.execute('SELECT * FROM '+quoted)]
    out[name]=sorted(rows,key=lambda r:json.dumps(r,sort_keys=True))
print(json.dumps(out,sort_keys=True))
"#])
            .arg(db).output().unwrap();
        assert!(output.status.success(), "{output:?}");
        serde_json::from_slice(&output.stdout).unwrap()
    } else {
        serde_json::Value::Null
    };
    (snapshot(root), rows)
}

#[track_caller]
fn assert_destination_eq(
    actual: (Snapshot, serde_json::Value),
    expected: &(Snapshot, serde_json::Value),
    root: &Path,
) {
    assert_eq!(actual.1, expected.1, "destination logical rows changed");
    let mut actual = actual.0;
    let mut expected = expected.0.clone();
    let parent = std::path::PathBuf::from(
        orch_infra::data_dir::paths::default_name(&root.parent().unwrap().join("source")).unwrap(),
    );
    if expected.contains_key(&parent.join("orch.db")) {
        let mut inventory_changed = false;
        for name in ["orch.db-wal", "orch.db-shm"] {
            let path = parent.join(name);
            let a = actual.remove(&path);
            let e = expected.remove(&path);
            // Housekeeping never authorizes a symlink, directory or hard link.
            for entry in [&a, &e].into_iter().flatten() {
                assert_eq!(
                    entry.1[2] & nix::libc::S_IFMT as i128,
                    nix::libc::S_IFREG as i128
                );
                assert_eq!(entry.1[3], 1);
            }
            inventory_changed |= a.is_some() != e.is_some();
        }
        if inventory_changed {
            // Only this directory's size/write times can reflect sidecar entries;
            // retain its device, inode, mode, link count, uid and gid.
            actual.get_mut(&parent).unwrap().1[6..].fill(0);
            expected.get_mut(&parent).unwrap().1[6..].fill(0);
        }
    }
    assert_eq!(actual, expected, "destination files or metadata changed");
}

// SQL mutations deliberately manufacture out-of-policy destinations. They are
// policy witnesses, not evidence that an in-policy import can create long keys.
fn e104_sql(root: &Path, script: &str) -> Value {
    let name = orch_infra::data_dir::paths::default_name(&root.join("source")).unwrap();
    let output = Command::new("/usr/bin/python3")
        .env_clear()
        .args(["-I", "-c", script])
        .arg(root.join("data").join(name).join("orch.db"))
        .output()
        .unwrap();
    assert!(output.status.success(), "{output:?}");
    serde_json::from_slice(&output.stdout).unwrap()
}

#[test]
fn e104_retained_row_damage_yields_to_the_source_gate_without_writes() {
    for damage in [
        "DELETE FROM counters WHERE name LIKE 'claimed_run:run_no:%'",
        "UPDATE counters SET value=-1 WHERE name LIKE 'claimed_run:run_no:%'",
        "UPDATE counters SET value=0 WHERE name LIKE 'claimed_run:run_no:%'",
        "DELETE FROM counters WHERE name='position:run'",
        "UPDATE counters SET value=-1 WHERE name='position:run'",
        "UPDATE counters SET value=0 WHERE name='position:run'",
        "DELETE FROM counters WHERE name LIKE 'claimed_run:attempt_no:%'",
        "UPDATE counters SET value=-1 WHERE name LIKE 'claimed_run:attempt_no:%'",
        "UPDATE counters SET value=0 WHERE name LIKE 'claimed_run:attempt_no:%'",
        "UPDATE task_epochs SET next_epoch=0",
        "UPDATE import_manifest SET source_sha256=printf('%064d',0) WHERE entity='run'",
        "DELETE FROM import_manifest WHERE entity='run'",
        "UPDATE runs SET position=99",
        "UPDATE runs SET run_no=99",
    ] {
        let root = fixture();
        put(root.path(), "runs/run_a.json", task_run("run_a", "short"));
        unfinished(root.path(), &[]);
        let script = format!(
            "import sqlite3,sys,json\nc=sqlite3.connect(sys.argv[1]);c.executescript({damage:?});assert c.total_changes>0, 'damage must affect retained rows';c.commit();print('null')"
        );
        e104_sql(root.path(), &script);
        put(
            root.path(),
            "runs/run_long.json",
            task_run("run_long", &"x".repeat(E104_LONG_TASK)),
        );
        let before = destination_snapshot(&root.path().join("data"));
        for args in [&["--resume", "--dry-run"][..], &["--resume"][..]] {
            let result = run(root.path(), args, 2);
            assert_fixed_heap_refusal(&result, true, ".orchestry/runs/run_long.json", "138019129");
            assert_destination_eq(
                destination_snapshot(&root.path().join("data")),
                &before,
                &root.path().join("data"),
            );
        }
    }
}

#[test]
fn e104_out_of_policy_long_keys_are_refused_even_when_the_keys_already_exist() {
    let root = fixture();
    put(root.path(), "runs/run_a.json", task_run("run_a", "short"));
    unfinished(root.path(), &[]);
    e104_sql(
        root.path(),
        r#"
import sqlite3,sys
c=sqlite3.connect(sys.argv[1]);p=c.execute('SELECT project_id FROM runs').fetchone()[0]
t='x'*12582913
for k in ['run_no','attempt_no']:
 c.execute('INSERT INTO counters(project_id,name,value) VALUES(?,?,?)',(p,'claimed_run:'+k+':1:'+t.encode().hex(),1))
c.execute('INSERT INTO task_epochs(project_id,task_id,next_epoch) VALUES(?,?,?)',(p,t,2))
c.commit()
assert c.execute('SELECT max(length(name)) FROM counters').fetchone()[0]>25000000
assert c.execute('SELECT count(*) FROM import_manifest').fetchone()[0]>0
print('null')
"#,
    );
    put(
        root.path(),
        "runs/run_long.json",
        task_run("run_long", &"x".repeat(E104_LONG_TASK)),
    );
    let before = destination_snapshot(&root.path().join("data"));
    for args in [&["--resume", "--dry-run"][..], &["--resume"][..]] {
        let result = run(root.path(), args, 2);
        assert_fixed_heap_refusal(&result, true, ".orchestry/runs/run_long.json", "138019129");
        assert_destination_eq(
            destination_snapshot(&root.path().join("data")),
            &before,
            &root.path().join("data"),
        );
    }
}

#[test]
fn e104_admissible_long_task_import_keeps_keys_when_a_new_claim_is_refused() {
    use orch_core::store::{Caller, Lane, Principal, StorageExt, StoreError};
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_infra::sqlite::{SqliteStorage, StorageOptions};
    let root = fixture();
    let tasks = [
        format!("{}0", "é".repeat(32_768)),
        format!("{}00", "é".repeat(499_999)),
    ];
    for n in 0..48 {
        let id = format!("run_{n:03}");
        put(
            root.path(),
            &format!("runs/{id}.json"),
            task_run(&id, &tasks[n % 2]),
        );
    }
    run(root.path(), &[], 0);
    // Every source Run has attempt=1. Run ordinals and epochs advance per Task,
    // while the imported attempt watermark is the maximum source attempt.
    let imported = e104_sql(
        root.path(),
        r#"
import sqlite3,sys,json
c=sqlite3.connect(sys.argv[1])
assert c.execute('SELECT count(*) FROM runs').fetchone()[0]==48
assert c.execute('SELECT min(next_epoch),max(next_epoch) FROM task_epochs').fetchone()==(25,25)
print(json.dumps(c.execute('SELECT max(run_no),max(attempt_no),max(epoch) FROM runs GROUP BY task_id ORDER BY task_id').fetchall()))
"#,
    );
    assert_eq!(imported, json!([[24, 1, 24], [24, 1, 24]]));
    let project = e104_sql(
        root.path(),
        "import sqlite3,sys,json\nc=sqlite3.connect(sys.argv[1]);print(json.dumps(c.execute('SELECT DISTINCT project_id FROM runs').fetchone()[0]))",
    );
    let project = project.as_str().unwrap().to_owned();
    let name = orch_infra::data_dir::paths::default_name(&root.path().join("source")).unwrap();
    tokio::runtime::Runtime::new().unwrap().block_on(async {
        let data = std::sync::Arc::new(
            DataDir::acquire(
                &root.path().join("data").join(name),
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "claim continuity test".into(),
                },
            )
            .unwrap(),
        );
        let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        for (n, task) in tasks.iter().enumerate() {
            let new: orch_domain::Run =
                serde_json::from_str(&task_run(&format!("claimed_{n}"), task)).unwrap();
            let caller = Caller {
                project: project.clone(),
                principal: Principal::Owner {
                    identity: "test".into(),
                },
            };
            let error = storage
                .transaction(caller, Lane::Entities, move |unit| {
                    let error = unit.allocate_claimed_run(new, 0).unwrap_err();
                    assert!(unit.list_leases()?.is_empty());
                    Ok(error)
                })
                .await
                .unwrap();
            assert!(matches!(
                error,
                StoreError::LeaseIdTooLong {
                    kind: "task",
                    limit: 128
                }
            ));
        }
        storage.close().await.unwrap();
    });
    let result = e104_sql(
        root.path(),
        r#"
import sqlite3,sys,json
c=sqlite3.connect(sys.argv[1])
assert c.execute("SELECT count(*) FROM runs WHERE id LIKE 'run_%' AND run_no<=24 AND epoch<=24").fetchone()[0]==48
assert c.execute("SELECT count(*) FROM counters WHERE name LIKE 'claimed_run:%'").fetchone()[0]==4
assert c.execute('SELECT count(*) FROM task_epochs').fetchone()[0]==2
assert c.execute('SELECT min(next_epoch),max(next_epoch) FROM task_epochs').fetchone()==(25,25)
assert c.execute("SELECT min(value),max(value) FROM counters WHERE name LIKE 'claimed_run:%'").fetchone()==(1,24)
print(json.dumps(c.execute("SELECT run_no,attempt_no,epoch FROM runs WHERE id LIKE 'claimed_%' ORDER BY id").fetchall()))
"#,
    );
    assert_eq!(result, json!([]));
}
