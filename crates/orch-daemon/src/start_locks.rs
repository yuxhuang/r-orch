//! The two locks an SQLite start takes (spec R30, R31): the 1.0 owner lock,
//! then the data directory. In this order a refusal over a 1.0 daemon comes
//! before anything in the data directory is opened, and neither step creates a
//! missing directory or a 1.0 file. Under both, what an abandoned restore left
//! before its marker is removed (R138).

use orch_infra::data_dir::confined::ConfinedError;
use orch_infra::data_dir::{DataDir, DataDirError, Holder, LegacyGuard};
use orch_infra::sqlite::{RestoreSwept, SqliteError, sweep_restore_scratch};
use orch_proto::error::exit;
use std::io;
use std::path::{Path, PathBuf};

/// Startup custody. Move the directory into the first Arc before SQLite opens.
#[derive(Debug)]
pub(crate) struct StartLocks {
    pub(crate) data: DataDir,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum StartRefusal {
    #[error("data directory {} does not exist", .0.display())]
    NoDataDirectory(PathBuf),
    #[error("a legacy daemon answers for this project; stop it, then start again")]
    LegacyAnswers,
    #[error(
        "a legacy owner lock appeared for this project; check the legacy daemon, then start again"
    )]
    LegacyLockAppeared,
    #[error(transparent)]
    Lock(#[from] DataDirError),
    #[error("abandoned restore scratch could not be removed: {0}")]
    Sweep(#[from] SqliteError),
}

impl StartRefusal {
    pub(crate) fn exit_code(&self) -> i32 {
        match self {
            Self::NoDataDirectory(_) | Self::Sweep(_) => exit::GENERAL,
            Self::LegacyAnswers | Self::LegacyLockAppeared => exit::LOCK_CONFLICT,
            Self::Lock(error) => error.exit_code(),
        }
    }
}

/// Takes both locks or keeps neither. `legacy_daemon_answers` is asked only
/// where there is no 1.0 lock file to decide (R31). The caller checks all three
/// legacy endpoints and returns an error if any answer is uncertain.
/// The data lock also guards the restore marker check before SQLite open, and
/// the removal of abandoned restore scratch, which comes after every refusal.
pub(crate) fn take(
    legacy_root: &Path,
    data_dir: &Path,
    holder: &Holder,
    legacy_daemon_answers: impl FnOnce() -> io::Result<bool>,
) -> Result<StartLocks, StartRefusal> {
    take_with(legacy_root, data_dir, holder, legacy_daemon_answers, || {})
}

/// `native_acquired` runs between native acquisition and the second absence
/// check, so a test can place a 1.0 lock file exactly there.
fn take_with(
    legacy_root: &Path,
    data_dir: &Path,
    holder: &Holder,
    legacy_daemon_answers: impl FnOnce() -> io::Result<bool>,
    native_acquired: impl FnOnce(),
) -> Result<StartLocks, StartRefusal> {
    let legacy = LegacyGuard::acquire(legacy_root)?;
    let without_legacy = legacy.is_none();
    if without_legacy {
        if legacy_daemon_answers().map_err(DataDirError::from)? {
            return Err(StartRefusal::LegacyAnswers);
        }
        require_legacy_absence(legacy_root)?;
    }
    let data =
        DataDir::acquire_linked_for_start(data_dir, holder, legacy).map_err(
            |error| match error {
                DataDirError::Confined(ConfinedError::Io(e))
                    if e.kind() == io::ErrorKind::NotFound =>
                {
                    StartRefusal::NoDataDirectory(data_dir.to_path_buf())
                }
                error => error.into(),
            },
        )?;
    native_acquired();
    if without_legacy {
        require_legacy_absence(legacy_root)?;
    }
    let swept = sweep_restore_scratch(&data)?;
    if swept != RestoreSwept::default() {
        tracing::info!(
            staging = swept.staging,
            temporaries = swept.temporaries,
            pre_restore = swept.pre_restore,
            "removed abandoned restore scratch"
        );
    }
    Ok(StartLocks { data })
}

fn require_legacy_absence(legacy_root: &Path) -> Result<(), StartRefusal> {
    if LegacyGuard::is_present(legacy_root)? {
        return Err(StartRefusal::LegacyLockAppeared);
    }
    Ok(())
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use nix::fcntl::{Flock, FlockArg};
    use orch_infra::data_dir::LockKind;
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
    use std::cell::Cell;
    use std::fs::File;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};
    use std::sync::{Arc, Mutex};

    /// An invented project: a 1.0 state directory and a private data directory.
    struct Project {
        _temp: tempfile::TempDir,
        legacy: PathBuf,
        data: PathBuf,
    }

    impl Project {
        fn new() -> Self {
            let temp = tempfile::tempdir().unwrap();
            let legacy = temp.path().join(".orchestry");
            let data = temp.path().join("data");
            for path in [&legacy, &data] {
                std::fs::create_dir(path).unwrap();
                set_mode(path, 0o700);
            }
            std::fs::write(legacy.join("state.json"), b"{}").unwrap();
            Self {
                _temp: temp,
                legacy,
                data,
            }
        }

        fn with_legacy_lock_file() -> Self {
            let project = Self::new();
            std::fs::write(project.lock_file(), b"legacy-holder\n").unwrap();
            set_mode(&project.lock_file(), 0o600);
            project
        }

        fn lock_file(&self) -> PathBuf {
            self.legacy.join(".daemon-owner.lock")
        }

        fn take(
            &self,
            answers: impl FnOnce() -> io::Result<bool>,
        ) -> Result<StartLocks, StartRefusal> {
            take(&self.legacy, &self.data, &holder(11), answers)
        }
    }

    fn holder(pid: u32) -> Holder {
        Holder {
            kind: LockKind::Daemon,
            pid,
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "test".into(),
        }
    }

    fn set_mode(path: &Path, mode: u32) {
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(mode)).unwrap();
    }

    fn nobody() -> io::Result<bool> {
        Ok(false)
    }

    fn not_asked() -> io::Result<bool> {
        panic!("the lock file decides; nothing is asked")
    }

    fn is_free(path: &Path) -> bool {
        Flock::lock(File::open(path).unwrap(), FlockArg::LockExclusiveNonblock).is_ok()
    }

    pub(crate) type Entry = (PathBuf, u64, u32, i64, i64, i64, i64, Option<Vec<u8>>);

    /// Names, inodes, modes, change times and bytes of a whole tree. Access
    /// times are left out: taking the snapshot moves them.
    pub(crate) fn tree(root: &Path) -> Vec<Entry> {
        let mut pending = vec![root.to_path_buf()];
        let mut entries = Vec::new();
        while let Some(path) = pending.pop() {
            let meta = std::fs::symlink_metadata(&path).unwrap();
            let bytes = if meta.is_dir() {
                for entry in std::fs::read_dir(&path).unwrap() {
                    pending.push(entry.unwrap().path());
                }
                None
            } else {
                Some(std::fs::read(&path).unwrap())
            };
            entries.push((
                path,
                meta.ino(),
                meta.mode(),
                meta.mtime(),
                meta.mtime_nsec(),
                meta.ctime(),
                meta.ctime_nsec(),
                bytes,
            ));
        }
        entries.sort_by(|a, b| a.0.cmp(&b.0));
        entries
    }

    #[derive(Clone, Default)]
    struct Captured(Arc<Mutex<Vec<String>>>);

    impl tracing::Subscriber for Captured {
        fn register_callsite(
            &self,
            _: &'static tracing::Metadata<'static>,
        ) -> tracing::subscriber::Interest {
            tracing::subscriber::Interest::sometimes()
        }

        fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
            true
        }

        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }

        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}

        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}

        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(String);
            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    use std::fmt::Write as _;
                    write!(self.0, "{}={value:?};", field.name()).expect("a string takes it");
                }
            }
            let mut fields = Fields(String::new());
            event.record(&mut fields);
            self.0
                .lock()
                .expect("the fixture log is uncontended")
                .push(fields.0);
        }

        fn enter(&self, _: &tracing::span::Id) {}

        fn exit(&self, _: &tracing::span::Id) {}
    }

    fn try_start(project: &Project, opens: &Cell<usize>) -> Result<(), StartRefusal> {
        let locks = project.take(not_asked)?;
        opens.set(opens.get() + 1);
        let _connection = open_connection(&locks.data, ConnectionRole::Writer, Synchronous::Normal)
            .expect("open a database in the synthetic startup directory");
        Ok(())
    }

    #[test]
    fn standing_restore_marker_refuses_before_sqlite_open_or_layout_changes() {
        for with_data_lock in [false, true] {
            let project = Project::with_legacy_lock_file();
            let data_lock = project.data.join("orch.lock");
            if with_data_lock {
                std::fs::write(&data_lock, b"previous holder\n").expect("seed the data lock");
                set_mode(&data_lock, 0o600);
            }
            std::fs::write(project.data.join("restore-in-progress"), b"interrupted")
                .expect("seed an unfinished restore");
            let before = (tree(&project.legacy), tree(&project.data));
            let opens = Cell::new(0);

            let error = try_start(&project, &opens).expect_err("start must refuse the marker");

            assert!(matches!(
                error,
                StartRefusal::Lock(DataDirError::UnfinishedRestore)
            ));
            assert_eq!(error.exit_code(), 1);
            let message = error.to_string();
            assert!(message.contains("restore-in-progress"), "{message}");
            assert!(message.contains("orch db restore --continue"), "{message}");
            assert!(message.contains("orch db restore --abandon"), "{message}");
            assert_eq!(opens.get(), 0);
            assert_eq!((tree(&project.legacy), tree(&project.data)), before);
            assert!(is_free(&project.lock_file()));
            if with_data_lock {
                assert!(is_free(&data_lock));
            }
        }
    }

    #[test]
    fn marker_free_start_reaches_sqlite_open() {
        let project = Project::with_legacy_lock_file();
        let opens = Cell::new(0);

        try_start(&project, &opens).expect("a marker-free start should open SQLite");

        assert_eq!(opens.get(), 1);
        assert!(project.data.join("orch.db").is_file());
    }

    #[test]
    fn dangling_restore_marker_link_is_refused_without_following_it() {
        let project = Project::with_legacy_lock_file();
        std::os::unix::fs::symlink("absent", project.data.join("restore-in-progress"))
            .expect("seed a dangling restore marker");
        let opens = Cell::new(0);

        let error = try_start(&project, &opens).expect_err("any marker entry must stop startup");

        assert!(matches!(
            error,
            StartRefusal::Lock(DataDirError::UnfinishedRestore)
        ));
        assert_eq!(opens.get(), 0);
        assert!(!project.data.join("orch.lock").exists());
    }

    #[test]
    fn both_locks_are_held_until_the_value_is_dropped() {
        let project = Project::with_legacy_lock_file();
        let before = tree(&project.legacy);
        let locks = project.take(not_asked).expect("both locks are free");
        assert!(!is_free(&project.lock_file()));
        assert!(!is_free(&project.data.join("orch.lock")));
        drop(locks);
        assert!(is_free(&project.lock_file()));
        assert!(is_free(&project.data.join("orch.lock")));
        assert_eq!(tree(&project.legacy), before);
    }

    #[test]
    fn without_a_legacy_lock_file_and_with_no_answer_no_file_is_made() {
        let project = Project::new();
        let before = tree(&project.legacy);
        let _locks = project
            .take(nobody)
            .expect("only the native lock is needed");
        assert!(!is_free(&project.data.join("orch.lock")));
        assert_eq!(tree(&project.legacy), before);
    }

    #[test]
    fn a_legacy_lock_that_appears_during_the_endpoint_probe_refuses() {
        let project = Project::new();
        let before = tree(&project.data);
        let error = project
            .take(|| {
                std::fs::write(project.lock_file(), b"appeared\n")?;
                Ok(false)
            })
            .expect_err("the endpoint answer cannot excuse a new lock file");
        assert!(matches!(error, StartRefusal::LegacyLockAppeared));
        assert_eq!(error.exit_code(), 4);
        assert_eq!(tree(&project.data), before);
        assert_eq!(
            std::fs::read(project.lock_file()).expect("the appeared legacy lock"),
            b"appeared\n",
        );
    }

    #[test]
    fn a_legacy_lock_that_appears_during_native_acquisition_refuses() {
        let project = Project::new();
        let legacy_file = project.lock_file();
        let mut appeared = None;
        let error = take_with(&project.legacy, &project.data, &holder(11), nobody, || {
            assert!(!is_free(&project.data.join("orch.lock")));
            std::fs::write(&legacy_file, b"appeared\n").expect("a lock file appears");
            appeared = Some(tree(&project.legacy));
        })
        .expect_err("the second absence check refuses the new lock file");
        assert!(matches!(error, StartRefusal::LegacyLockAppeared));
        assert_eq!(error.exit_code(), 4);
        // No StartLocks was returned, so nothing could have opened SQLite.
        assert!(!project.data.join("orch.db").exists());
        assert!(is_free(&project.data.join("orch.lock")));
        drop(DataDir::acquire(&project.data, &holder(12)).expect("the native lock is free"));
        assert_eq!(Some(tree(&project.legacy)), appeared);
    }

    const STAGED: &str = "restore-staging-0123456789abcdef0123456789abcdef";
    const TEMPORARY: &str = "restore-in-progress.tmp-0123456789abcdef0123456789abcdef";
    const REPLACED: &str = "backups/pre-restore-20260101T000000.000000000Z";

    fn private_dirs(path: &Path) {
        std::fs::create_dir_all(path).unwrap();
        let mut at = path;
        while at.file_name().is_some_and(|name| name != "data") {
            set_mode(at, 0o700);
            at = at.parent().unwrap();
        }
    }

    fn private_file(path: &Path, bytes: &str) {
        std::fs::write(path, bytes).unwrap();
        set_mode(path, 0o600);
    }

    /// One of each leftover of a restore that stopped before its marker.
    fn leave_scratch(data: &Path) {
        private_dirs(&data.join(STAGED).join("blobs"));
        private_file(&data.join(STAGED).join("orch.db"), "staged");
        private_file(&data.join(STAGED).join("blobs/object"), "staged object");
        private_file(&data.join(TEMPORARY), "half a marker");
        private_dirs(&data.join(REPLACED));
    }

    /// What looks close to scratch and is not, and what a sweep never owns.
    fn neighbours(data: &Path) -> Vec<PathBuf> {
        for dir in [
            "archive-recovery/input",
            "restore-staging-short",
            "backups/20260101T000000Z-g1",
            "backups/pre-restore-20250101T000000.000000000Z",
        ] {
            private_dirs(&data.join(dir));
        }
        for file in [
            "archive-recovery/input/orch.db",
            "archive-recovery/record.json",
            "restore-staging-short/orch.db",
            "restore-in-progress.tmp-short",
            "backups/20260101T000000Z-g1/orch.db",
            "backups/pre-restore-20250101T000000.000000000Z/orch.db",
        ] {
            private_file(&data.join(file), "kept");
        }
        [
            "archive-recovery",
            "restore-staging-short",
            "restore-in-progress.tmp-short",
            "backups/20260101T000000Z-g1",
            "backups/pre-restore-20250101T000000.000000000Z",
        ]
        .map(|name| data.join(name))
        .to_vec()
    }

    fn contents(paths: &[PathBuf]) -> Vec<Vec<Entry>> {
        paths.iter().map(|path| tree(path)).collect()
    }

    fn assert_scratch(data: &Path, present: bool) {
        for name in [STAGED, TEMPORARY, REPLACED] {
            assert_eq!(data.join(name).exists(), present, "{name}");
        }
    }

    fn logged<T>(run: impl FnOnce() -> T) -> (T, Vec<String>) {
        let captured = Captured::default();
        let value = tracing::subscriber::with_default(captured.clone(), run);
        let lines = captured.0.lock().unwrap().clone();
        (value, lines)
    }

    #[test]
    fn a_start_removes_abandoned_restore_scratch_and_logs_only_counts() {
        for project in [Project::new(), Project::with_legacy_lock_file()] {
            drop(DataDir::acquire(&project.data, &holder(1)).unwrap());
            leave_scratch(&project.data);
            // Without read permission: what staging holds is removed unread.
            set_mode(&project.data.join(STAGED).join("orch.db"), 0o000);
            let kept = neighbours(&project.data);
            let before = contents(&kept);

            let (locks, lines) = logged(|| project.take(nobody).expect("start"));

            assert_scratch(&project.data, false);
            assert_eq!(contents(&kept), before);
            // The removals precede any open of the database.
            assert!(!project.data.join("orch.db").exists());
            assert!(!is_free(&project.data.join("orch.lock")));
            assert_eq!(
                lines,
                [
                    "message=removed abandoned restore scratch;staging=1;temporaries=1;pre_restore=1;"
                ]
            );
            drop(locks);
            let (again, lines) = logged(|| project.take(nobody).expect("start again"));
            assert_eq!(lines, Vec::<String>::new());
            drop(again);
        }
    }

    #[test]
    fn a_refused_start_leaves_restore_scratch() {
        // An unfinished restore.
        let project = Project::new();
        drop(DataDir::acquire(&project.data, &holder(1)).unwrap());
        leave_scratch(&project.data);
        private_file(&project.data.join("restore-in-progress"), "unfinished");
        let before = tree(&project.data);
        let error = project.take(nobody).expect_err("the marker refuses");
        assert!(matches!(
            error,
            StartRefusal::Lock(DataDirError::UnfinishedRestore)
        ));
        assert_eq!(tree(&project.data), before);

        // Another holder of the data directory.
        let project = Project::new();
        let held = DataDir::acquire(&project.data, &holder(1)).unwrap();
        leave_scratch(&project.data);
        let error = project.take(nobody).expect_err("the data lock is held");
        assert!(matches!(error, StartRefusal::Lock(DataDirError::Held(_))));
        assert_scratch(&project.data, true);
        drop(held);

        // A 1.0 lock file that appears while the data lock is being taken.
        let project = Project::new();
        drop(DataDir::acquire(&project.data, &holder(1)).unwrap());
        leave_scratch(&project.data);
        let lock_file = project.lock_file();
        let error = take_with(&project.legacy, &project.data, &holder(11), nobody, || {
            std::fs::write(&lock_file, b"appeared\n").unwrap();
        })
        .expect_err("the second absence check refuses");
        assert!(matches!(error, StartRefusal::LegacyLockAppeared));
        assert_scratch(&project.data, true);
    }

    #[test]
    fn a_start_is_refused_when_restore_scratch_cannot_be_removed() {
        let project = Project::new();
        drop(DataDir::acquire(&project.data, &holder(1)).unwrap());
        let staged = project.data.join(STAGED);
        private_dirs(&staged);
        private_file(&staged.join("orch.db"), "staged");
        // It cannot be opened, so it cannot be emptied.
        set_mode(&staged, 0o000);

        let outcome = project.take(nobody);
        set_mode(&staged, 0o700);

        let error = outcome.expect_err("the sweep fails");
        assert!(matches!(error, StartRefusal::Sweep(_)));
        assert_eq!(error.exit_code(), exit::GENERAL);
        assert!(staged.join("orch.db").exists());
        assert!(!project.data.join("orch.db").exists());
        assert!(is_free(&project.data.join("orch.lock")));
    }

    #[test]
    fn a_missing_data_directory_is_refused_and_not_created() {
        for project in [Project::new(), Project::with_legacy_lock_file()] {
            std::fs::remove_dir(&project.data).unwrap();
            let before = tree(&project.legacy);
            let error = project.take(nobody).unwrap_err();
            assert!(
                matches!(&error, StartRefusal::NoDataDirectory(path) if *path == project.data),
                "{error:?}"
            );
            assert_eq!(error.exit_code(), 1);
            assert!(!project.data.exists());
            assert_eq!(tree(&project.legacy), before);
            if project.lock_file().exists() {
                assert!(is_free(&project.lock_file()));
            }
        }
    }

    #[test]
    fn a_data_directory_removed_before_it_is_locked_is_not_created_again() {
        let project = Project::new();
        let error = project
            .take(|| {
                std::fs::remove_dir(&project.data)?;
                Ok(false)
            })
            .unwrap_err();
        assert!(
            matches!(error, StartRefusal::NoDataDirectory(_)),
            "{error:?}"
        );
        assert!(!project.data.exists());
    }

    #[test]
    fn an_answering_legacy_daemon_without_a_lock_file_is_refused_before_any_data_change() {
        let project = Project::new();
        let before = (tree(&project.legacy), tree(&project.data));
        let error = project.take(|| Ok(true)).unwrap_err();
        assert!(matches!(error, StartRefusal::LegacyAnswers), "{error:?}");
        assert_eq!(error.exit_code(), 4);
        assert_eq!((tree(&project.legacy), tree(&project.data)), before);
    }

    #[test]
    fn a_legacy_daemon_that_cannot_be_asked_about_is_refused() {
        let project = Project::new();
        let before = (tree(&project.legacy), tree(&project.data));
        let error = project
            .take(|| Err(io::ErrorKind::PermissionDenied.into()))
            .unwrap_err();
        assert!(
            matches!(&error, StartRefusal::Lock(DataDirError::Io(e))
                if e.kind() == io::ErrorKind::PermissionDenied),
            "{error:?}"
        );
        assert_eq!((tree(&project.legacy), tree(&project.data)), before);
    }

    #[test]
    fn a_held_legacy_lock_refuses_and_leaves_both_directories_as_they_were() {
        let project = Project::with_legacy_lock_file();
        let running = Flock::lock(
            File::open(project.lock_file()).unwrap(),
            FlockArg::LockExclusiveNonblock,
        )
        .unwrap();
        let before = (tree(&project.legacy), tree(&project.data));
        let error = project.take(not_asked).unwrap_err();
        assert!(
            matches!(error, StartRefusal::Lock(DataDirError::LegacyHeld)),
            "{error:?}"
        );
        assert_eq!(error.exit_code(), 4);
        assert_eq!((tree(&project.legacy), tree(&project.data)), before);
        drop(running);
        drop(project.take(not_asked).unwrap());
    }

    #[test]
    fn a_held_data_directory_names_its_holder_and_frees_the_legacy_lock() {
        let project = Project::with_legacy_lock_file();
        let other = DataDir::acquire(&project.data, &holder(4242)).unwrap();
        let before = (tree(&project.legacy), tree(&project.data));
        let error = project.take(not_asked).unwrap_err();
        assert_eq!(error.exit_code(), 4);
        let text = error.to_string();
        for part in ["daemon", "4242", "synthetic"] {
            assert!(text.contains(part), "{text}");
        }
        assert!(is_free(&project.lock_file()));
        assert_eq!((tree(&project.legacy), tree(&project.data)), before);
        drop(other);
        drop(project.take(not_asked).unwrap());
    }

    #[test]
    fn a_data_directory_open_to_others_refuses_and_frees_the_legacy_lock() {
        let project = Project::with_legacy_lock_file();
        set_mode(&project.data, 0o750);
        let before = (tree(&project.legacy), tree(&project.data));
        let error = project.take(not_asked).unwrap_err();
        assert!(
            matches!(error, StartRefusal::Lock(DataDirError::Permissions)),
            "{error:?}"
        );
        assert_eq!(error.exit_code(), 2);
        assert!(is_free(&project.lock_file()));
        assert_eq!((tree(&project.legacy), tree(&project.data)), before);
    }

    pub(crate) mod lifetime {
        use super::*;
        use orch_core::process::{ProcessManager, Signal, SpawnOptions};
        use orch_core::storage::ContextEntry;
        use orch_core::store::{Caller, Entity, EntityKind, Lane, Principal, Storage, WriteWork};
        use orch_infra::process::manager::{EnvSnapshot, SnapshotEnvProcessManager};
        use orch_infra::sqlite::{SqliteStorage, StorageOptions};
        use std::sync::{Arc, Mutex, mpsc};
        use std::time::Duration;
        use tokio::sync::oneshot;
        use tokio::time::{sleep, timeout};

        const WAIT: Duration = Duration::from_secs(10);
        /// Longer than a composed stop's 19 s bound plus the observations.
        const HOLD: Duration = Duration::from_secs(45);
        const SELECTOR: &str = "start_locks::tests::lifetime::lock_contender_child";
        const MODE: &str = "FIXTURE_LOCK_CONTENDER_MODE";
        const PROBE_PASSED: i32 = 73;

        #[tokio::test]
        #[ignore = "only the parent launches this exact fixture selector"]
        async fn lock_contender_child() {
            let mode = std::env::var(MODE).expect("the fixture parent chooses a probe");
            let root = Path::new(".");
            match mode.as_str() {
                "native-free" | "native-held" => {
                    let file = File::open(root.join("data/orch.lock")).expect("the native lock");
                    match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
                        Ok(_guard) => assert_eq!(mode, "native-free"),
                        Err((_, nix::errno::Errno::EWOULDBLOCK)) => {
                            assert_eq!(mode, "native-held");
                        }
                        Err((_, error)) => panic!("native lock probe failed: {error}"),
                    }
                }
                "legacy-free" | "legacy-held" => {
                    use crate::{DaemonError, guard::OwnerGuard};

                    match OwnerGuard::acquire(&root.join(".orchestry")).await {
                        Ok(_guard) => assert_eq!(mode, "legacy-free"),
                        Err(DaemonError::AlreadyRunning(Some(4242))) => {
                            assert_eq!(mode, "legacy-held");
                        }
                        Err(error) => panic!("legacy lock probe failed: {error}"),
                    }
                }
                _ => panic!("unknown lock probe {mode}"),
            }
            // Distinguish the expected probe from libtest selecting zero tests.
            std::process::exit(PROBE_PASSED);
        }

        /// Probes `root/data/orch.lock` for a `native-` mode and
        /// `root/.orchestry` for a `legacy-` mode, in a fresh process.
        pub(crate) async fn contend(root: &Path, mode: &str) {
            let manager = SnapshotEnvProcessManager::new(EnvSnapshot::default());
            let binary = std::env::current_exe().expect("this test binary");
            let child = manager
                .spawn(
                    binary.to_str().expect("the fixture binary path is UTF-8"),
                    &["--exact".into(), SELECTOR.into(), "--ignored".into()],
                    SpawnOptions {
                        cwd: root.into(),
                        env: [(MODE.into(), mode.into())].into(),
                        ..Default::default()
                    },
                )
                .expect("exec the isolated contender");
            match timeout(WAIT, child.exit.wait()).await {
                Ok(exit) => assert_eq!(exit.code, Some(PROBE_PASSED), "{mode} contender: {exit:?}"),
                Err(_) => {
                    child.exit.signal_group(Signal::Kill);
                    timeout(WAIT, child.exit.wait())
                        .await
                        .expect("the killed contender is reaped");
                    panic!("{mode} contender timed out");
                }
            }
        }

        fn caller() -> Caller {
            Caller {
                project: "synthetic-lock-lifetime".into(),
                principal: Principal::Owner {
                    identity: "local_owner".into(),
                },
            }
        }

        fn row() -> Entity {
            Entity::Context(ContextEntry {
                key: "lock-lifetime".into(),
                value: "settled".into(),
                created_at: "synthetic".into(),
                updated_at: "synthetic".into(),
                ttl_ms: None,
                expires_at: None,
            })
        }

        /// One write that changes a row and then stays in its callback.
        pub(crate) struct HeldWrite {
            pub(crate) work: WriteWork,
            pub(crate) entered: oneshot::Receiver<()>,
        }

        /// Keep the sender; a send lets the entered write commit.
        pub(crate) fn held_write() -> (HeldWrite, mpsc::Sender<()>) {
            let (entered, first_write) = oneshot::channel();
            let (allow_commit, held) = mpsc::channel();
            let work: WriteWork = Box::new(move |unit| {
                unit.create(row())?;
                entered
                    .send(())
                    .expect("the observer is waiting for the write");
                held.recv_timeout(HOLD)
                    .expect("the parent releases the entered write");
                Ok(())
            });
            let held = HeldWrite {
                work,
                entered: first_write,
            };
            (held, allow_commit)
        }

        /// Poll `writing` until its callback has entered. The caller may then
        /// drop the future: an admitted write is not cancelled with it.
        pub(crate) async fn until_entered<T>(
            writing: impl Future<Output = T>,
            entered: oneshot::Receiver<()>,
        ) {
            tokio::select! {
                _ = writing => panic!("the held write finished early"),
                observed = timeout(WAIT, entered) => observed
                    .expect("the writer enters before the deadline")
                    .expect("the write changes a row before blocking"),
            }
        }

        /// Sees the native unlock while the 1.0 guard is still held.
        pub(crate) struct Witness {
            native_free: oneshot::Receiver<()>,
            allow_legacy_unlock: mpsc::Sender<()>,
        }

        /// Install before the directory is shared. The thread that drops the
        /// last holder waits here, so keep it off a current-thread runtime
        /// unless that holder is a blocking or writer thread.
        pub(crate) fn witness(data: &mut DataDir) -> Witness {
            let (native_free, witnessed) = oneshot::channel();
            let (allow_legacy_unlock, wait_for_observer) = mpsc::channel();
            let wait_for_observer = Mutex::new(wait_for_observer);
            data.witness_native_unlock(move || {
                if native_free.send(()).is_ok() {
                    let _ = wait_for_observer
                        .into_inner()
                        .expect("only the witness owns its receiver")
                        .recv_timeout(HOLD);
                }
            });
            Witness {
                native_free: witnessed,
                allow_legacy_unlock,
            }
        }

        impl Witness {
            /// Native unlock, then legacy unlock, then both can be taken again.
            /// The 1.0 file is compared before the first contender that can
            /// succeed, because a successful one writes its holder into it.
            pub(crate) async fn ordered_release(
                self,
                native_root: &Path,
                legacy_root: &Path,
                watched: &Path,
                before: &[Entry],
            ) {
                timeout(WAIT, self.native_free)
                    .await
                    .expect("the final holder releases the native lock")
                    .expect("the release witness runs");
                contend(native_root, "native-free").await;
                contend(legacy_root, "legacy-held").await;
                let legacy = legacy_root.join(".orchestry");
                assert_eq!(tree(watched), before);
                self.allow_legacy_unlock
                    .send(())
                    .expect("end the release witness");
                timeout(WAIT, async {
                    while !is_free(&legacy.join(".daemon-owner.lock")) {
                        sleep(Duration::from_millis(5)).await;
                    }
                })
                .await
                .expect("the legacy lock follows the native unlock");
                contend(legacy_root, "legacy-free").await;
                contend(native_root, "native-free").await;
            }
        }

        /// Reopen the settled database and find the row of the held write.
        pub(crate) async fn assert_persisted(data: DataDir, caller: Caller) {
            let reopened = SqliteStorage::open(Arc::new(data), StorageOptions::default())
                .expect("reopen the settled native database");
            let snapshot = reopened.read(caller).await.expect("read after reopen");
            let row = snapshot
                .get(EntityKind::Context, "lock-lifetime")
                .await
                .expect("look up the write made before shutdown")
                .expect("the entered write committed");
            let Entity::Context(entry) = row.entity else {
                panic!("expected the committed context row");
            };
            assert_eq!(entry.value, "settled");
            drop(snapshot);
            reopened
                .close()
                .await
                .expect("settle the reopened database");
        }

        #[derive(PartialEq, Eq)]
        enum Release {
            Drop,
            DiscardCloseWait,
            ExternalDirectory,
        }

        async fn held_writer(release: Release) {
            let project = Project::with_legacy_lock_file();
            let root = project._temp.path();
            std::fs::write(project.lock_file(), b"4242\n").expect("a valid legacy holder record");
            let legacy_before = tree(&project.legacy);
            let mut data = project.take(not_asked).expect("both locks are free").data;
            let witness = witness(&mut data);
            let data = Arc::new(data);
            let external = (release == Release::ExternalDirectory).then(|| Arc::clone(&data));
            let storage = SqliteStorage::open(data, StorageOptions::default())
                .expect("open storage on the linked directory");

            let (held, allow_commit) = held_write();
            let mut write = storage.retained_write(caller(), Lane::Entities, None);
            until_entered(write.attempt(held.work), held.entered).await;
            drop(write);

            let storage = match release {
                Release::Drop => {
                    drop(storage);
                    None
                }
                Release::DiscardCloseWait => {
                    assert!(
                        timeout(Duration::from_millis(1), storage.close())
                            .await
                            .is_err(),
                        "close must remain incomplete while the writer is held",
                    );
                    drop(storage);
                    None
                }
                Release::ExternalDirectory => Some(storage),
            };
            // Check the legacy path on its own: testing a composite start could
            // hide an early legacy unlock behind ordinary native contention.
            contend(root, "legacy-held").await;
            contend(root, "native-held").await;
            allow_commit.send(()).expect("release the writer");

            let dropping_external = if let Some(data) = external {
                timeout(WAIT, storage.expect("the close handle").close())
                    .await
                    .expect("wait for storage settlement")
                    .expect("storage stopped");
                contend(root, "legacy-held").await;
                contend(root, "native-held").await;
                Some(tokio::task::spawn_blocking(move || drop(data)))
            } else {
                None
            };

            witness
                .ordered_release(root, root, &project.legacy, &legacy_before)
                .await;
            if let Some(dropping_external) = dropping_external {
                dropping_external
                    .await
                    .expect("the external holder dropped");
            }

            let data = project.take(not_asked).expect("reacquire both locks").data;
            assert_persisted(data, caller()).await;
        }

        #[tokio::test]
        async fn dropping_storage_during_a_write_keeps_both_start_locks() {
            held_writer(Release::Drop).await;
        }

        #[tokio::test]
        async fn discarding_an_incomplete_close_keeps_both_start_locks() {
            held_writer(Release::DiscardCloseWait).await;
        }

        #[tokio::test]
        async fn directory_clone_keeps_both_start_locks_after_writer_settlement() {
            held_writer(Release::ExternalDirectory).await;
        }
    }
}
