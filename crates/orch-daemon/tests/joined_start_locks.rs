//! What the two start locks do when the 1.0 owner lock is taken first and the data directory lock
//! second, the order the joined start is to use (R31). No production code takes them together yet:
//! these tests take the real locks in that order themselves and prove nothing about the daemon.
//! Each test makes its own invented project, builds no engine and starts no process.
use nix::fcntl::{Flock, FlockArg};
use orch_infra::data_dir::{DataDir, DataDirError, Holder, LegacyGuard, LockKind};
use std::fs::{self, File, Permissions};
use std::os::unix::fs::{MetadataExt, PermissionsExt};
use std::path::{Path, PathBuf};

const STARTED: &str = "2000-01-02T03:04:05Z";
/// Invented process ids, written into holder records and never signalled or looked up.
const FIRST: u32 = 4_100_001;
const SECOND: u32 = 4_100_002;

fn holder(kind: LockKind, pid: u32) -> Holder {
    Holder {
        kind,
        pid,
        started_at: STARTED.into(),
        binary_version: "synthetic".into(),
        executable: "/synthetic/orch".into(),
    }
}

/// A new project directory with 1.0 state, and the place of its 1.1 data directory.
struct Project {
    _temp: tempfile::TempDir,
    legacy: PathBuf,
    data: PathBuf,
}

impl Project {
    fn new() -> Self {
        let temp = tempfile::tempdir().unwrap();
        let legacy = temp.path().join("project/.orchestry");
        fs::create_dir_all(&legacy).unwrap();
        fs::write(legacy.join("state.json"), b"{}\n").unwrap();
        Self {
            data: temp.path().join("data"),
            legacy,
            _temp: temp,
        }
    }

    fn legacy_lock(&self) -> PathBuf {
        self.legacy.join(".daemon-owner.lock")
    }

    fn data_lock(&self) -> PathBuf {
        self.data.join("orch.lock")
    }

    /// The file a 1.0 daemon leaves behind after it has run here.
    fn write_legacy_lock(&self) {
        fs::write(self.legacy_lock(), b"4000000\n").unwrap();
    }

    /// Locks that file as a running 1.0 daemon does.
    fn hold_legacy_lock(&self) -> Flock<File> {
        self.write_legacy_lock();
        let file = File::options()
            .read(true)
            .write(true)
            .open(self.legacy_lock())
            .unwrap();
        Flock::lock(file, FlockArg::LockExclusiveNonblock).unwrap()
    }

    /// A complete data directory that an earlier holder has released.
    fn make_data_dir(&self) {
        drop(DataDir::acquire(&self.data, &holder(LockKind::Daemon, FIRST)).unwrap());
    }

    fn trees(&self) -> (Vec<Entry>, Vec<Entry>) {
        (tree(&self.legacy), tree(&self.data))
    }

    /// Takes both locks at once in the start order, and releases them in reverse.
    fn take_both(&self) {
        let legacy = LegacyGuard::acquire(&self.legacy).unwrap();
        assert_eq!(legacy.is_some(), self.legacy_lock().exists());
        let data = DataDir::acquire(&self.data, &holder(LockKind::Daemon, SECOND)).unwrap();
        drop(data);
        drop(legacy);
    }
}

/// Everything a write would change. Access times are left out: reading the bytes here moves them.
#[derive(Debug, PartialEq, Eq)]
struct Entry {
    path: PathBuf,
    inode: (u64, u64),
    mode: u32,
    owner: (u32, u32),
    links: u64,
    modified: (i64, i64),
    changed: (i64, i64),
    bytes: Vec<u8>,
}

fn tree(root: &Path) -> Vec<Entry> {
    let mut entries = Vec::new();
    let mut pending = vec![root.to_path_buf()];
    while let Some(path) = pending.pop() {
        let meta = fs::symlink_metadata(&path).unwrap();
        let mut bytes = Vec::new();
        if meta.is_dir() {
            pending.extend(fs::read_dir(&path).unwrap().map(|e| e.unwrap().path()));
        } else {
            bytes = fs::read(&path).unwrap();
        }
        entries.push(Entry {
            path,
            inode: (meta.dev(), meta.ino()),
            mode: meta.mode(),
            owner: (meta.uid(), meta.gid()),
            links: meta.nlink(),
            modified: (meta.mtime(), meta.mtime_nsec()),
            changed: (meta.ctime(), meta.ctime_nsec()),
            bytes,
        });
    }
    entries.sort_by(|a, b| a.path.cmp(&b.path));
    entries
}

/// Whether an independent open file description can lock `path` now.
fn is_free(path: &Path) -> bool {
    Flock::lock(File::open(path).unwrap(), FlockArg::LockExclusiveNonblock).is_ok()
}

fn set_mode(path: &Path, mode: u32) {
    fs::set_permissions(path, Permissions::from_mode(mode)).unwrap();
}

#[test]
fn both_free_the_locks_are_held_together_and_released_in_reverse() {
    let project = Project::new();
    project.write_legacy_lock();
    project.make_data_dir();
    let before = tree(&project.legacy);

    let legacy = LegacyGuard::acquire(&project.legacy)
        .unwrap()
        .expect("the 1.0 lock file exists");
    let data = DataDir::acquire(&project.data, &holder(LockKind::Daemon, SECOND)).unwrap();
    assert!(!is_free(&project.legacy_lock()));
    assert!(!is_free(&project.data_lock()));

    drop(data);
    assert!(is_free(&project.data_lock()));
    assert!(
        !is_free(&project.legacy_lock()),
        "releasing the data lock must not release the 1.0 lock"
    );
    drop(legacy);
    assert!(is_free(&project.legacy_lock()));
    assert_eq!(tree(&project.legacy), before);
}

#[test]
fn without_a_1_0_lock_file_none_is_reported_and_no_file_is_made() {
    let project = Project::new();
    project.make_data_dir();
    let before = tree(&project.legacy);

    assert!(LegacyGuard::acquire(&project.legacy).unwrap().is_none());
    let data = DataDir::acquire(&project.data, &holder(LockKind::Daemon, SECOND)).unwrap();
    assert!(!project.legacy_lock().exists());
    drop(data);

    assert!(!project.legacy_lock().exists());
    assert_eq!(tree(&project.legacy), before);
    project.take_both();
}

#[test]
fn a_held_1_0_lock_refuses_and_leaves_both_trees_as_they_were() {
    let project = Project::new();
    project.make_data_dir();
    let running = project.hold_legacy_lock();
    let before = project.trees();

    let error = LegacyGuard::acquire(&project.legacy).unwrap_err();
    assert!(matches!(error, DataDirError::LegacyHeld), "{error:?}");
    assert_eq!(error.exit_code(), 4);

    assert_eq!(project.trees(), before);
    assert!(is_free(&project.data_lock()));
    drop(running);
    project.take_both();
}

/// The control for the test above: it shows why the order matters, and that the comparison of the
/// data directory can fail.
#[test]
fn the_data_lock_taken_first_would_change_the_data_directory_before_a_1_0_refusal() {
    let project = Project::new();
    project.make_data_dir();
    let _running = project.hold_legacy_lock();
    let before = tree(&project.data);

    let data = DataDir::acquire(&project.data, &holder(LockKind::Daemon, SECOND)).unwrap();
    assert!(matches!(
        LegacyGuard::acquire(&project.legacy),
        Err(DataDirError::LegacyHeld)
    ));
    drop(data);

    assert_ne!(tree(&project.data), before);
}

/// The control for every unchanged `.orchestry` assertion here.
#[test]
fn the_tree_comparison_sees_a_changed_1_0_file() {
    let project = Project::new();
    let before = tree(&project.legacy);
    fs::write(project.legacy.join("state.json"), b"{\"changed\":true}\n").unwrap();
    assert_ne!(tree(&project.legacy), before);
}

#[test]
fn a_held_data_directory_names_its_holder_and_the_1_0_lock_is_free_again() {
    for has_legacy_lock in [true, false] {
        let project = Project::new();
        if has_legacy_lock {
            project.write_legacy_lock();
        }
        let winner = DataDir::acquire(&project.data, &holder(LockKind::Import, FIRST)).unwrap();
        let before = project.trees();

        let legacy = LegacyGuard::acquire(&project.legacy).unwrap();
        assert_eq!(legacy.is_some(), has_legacy_lock);
        let error = DataDir::acquire(&project.data, &holder(LockKind::Daemon, SECOND)).unwrap_err();
        assert!(matches!(error, DataDirError::Held(_)), "{error:?}");
        assert_eq!(error.exit_code(), 4);
        let text = error.to_string();
        for named in ["import", &FIRST.to_string(), STARTED] {
            assert!(text.contains(named), "{named} is missing from {text}");
        }
        assert!(!text.contains(&SECOND.to_string()), "{text}");
        drop(legacy);

        assert_eq!(project.trees(), before);
        assert_eq!(project.legacy_lock().exists(), has_legacy_lock);
        if has_legacy_lock {
            assert!(is_free(&project.legacy_lock()));
        }
        drop(winner);
        project.take_both();
    }
}

#[test]
fn group_or_other_access_refuses_without_writing_or_keeping_a_lock() {
    for (entry, open, private) in [
        (None, 0o750, 0o700),
        (None, 0o705, 0o700),
        (Some("orch.lock"), 0o640, 0o600),
        (Some("orch.lock"), 0o604, 0o600),
    ] {
        let project = Project::new();
        project.write_legacy_lock();
        project.make_data_dir();
        let target = entry.map_or_else(|| project.data.clone(), |name| project.data.join(name));
        set_mode(&target, open);
        let before = project.trees();

        let legacy = LegacyGuard::acquire(&project.legacy).unwrap();
        let error = DataDir::acquire(&project.data, &holder(LockKind::Daemon, SECOND)).unwrap_err();
        assert!(
            matches!(error, DataDirError::Permissions),
            "{entry:?} {open:o}: {error:?}"
        );
        assert_eq!(error.exit_code(), 2);
        drop(legacy);

        assert_eq!(project.trees(), before, "{entry:?} {open:o}");
        assert!(is_free(&project.data_lock()));
        assert!(is_free(&project.legacy_lock()));
        set_mode(&target, private);
        project.take_both();
    }
}

#[test]
fn a_network_filesystem_refuses_without_writing_or_keeping_a_lock() {
    let project = Project::new();
    project.write_legacy_lock();
    project.make_data_dir();
    let before = project.trees();

    let legacy = LegacyGuard::acquire(&project.legacy).unwrap();
    let error =
        DataDir::acquire_with_probe(&project.data, &holder(LockKind::Daemon, SECOND), |_| {
            Ok(false)
        })
        .unwrap_err();
    assert!(
        matches!(error, DataDirError::NetworkFilesystem),
        "{error:?}"
    );
    assert_eq!(error.exit_code(), 1);
    drop(legacy);

    assert_eq!(project.trees(), before);
    assert!(is_free(&project.data_lock()));
    assert!(is_free(&project.legacy_lock()));
    project.take_both();
}

/// Why the joined start must check that the data directory exists before it takes this lock: the
/// lock makes a missing one, even when it then refuses. No production code makes that check yet.
#[test]
fn the_data_directory_lock_alone_creates_a_missing_directory() {
    let project = Project::new();
    assert!(!project.data.exists());

    let refused =
        DataDir::acquire_with_probe(&project.data, &holder(LockKind::Daemon, FIRST), |_| {
            Ok(false)
        });
    assert!(matches!(refused, Err(DataDirError::NetworkFilesystem)));
    assert!(project.data.is_dir());
    assert!(!project.data_lock().exists());

    let data = DataDir::acquire(&project.data, &holder(LockKind::Daemon, FIRST)).unwrap();
    assert!(project.data_lock().is_file());
    drop(data);
}
