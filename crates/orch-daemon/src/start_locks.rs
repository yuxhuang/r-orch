//! The two locks an SQLite start takes (spec R30, R31): the 1.0 owner lock,
//! then the data directory. In this order a refusal over a 1.0 daemon comes
//! before anything in the data directory is opened, and neither step creates a
//! missing directory or a 1.0 file.

use orch_infra::data_dir::confined::ConfinedError;
use orch_infra::data_dir::{DataDir, DataDirError, Holder, LegacyGuard};
use orch_proto::error::exit;
use std::io;
use std::path::{Path, PathBuf};

/// Both locks of a start. Fields drop in declaration order, so the data
/// directory is released first: the reverse of taking them.
#[derive(Debug)]
pub(crate) struct StartLocks {
    pub(crate) data: DataDir,
    /// `None` when the project has no 1.0 lock file (R31).
    pub(crate) legacy: Option<LegacyGuard>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum StartRefusal {
    #[error("data directory {} does not exist", .0.display())]
    NoDataDirectory(PathBuf),
    #[error("a legacy daemon answers for this project; stop it, then start again")]
    LegacyAnswers,
    #[error(transparent)]
    Lock(#[from] DataDirError),
}

impl StartRefusal {
    pub(crate) fn exit_code(&self) -> i32 {
        match self {
            Self::NoDataDirectory(_) => exit::GENERAL,
            Self::LegacyAnswers => exit::LOCK_CONFLICT,
            Self::Lock(error) => error.exit_code(),
        }
    }
}

/// Takes both locks or keeps neither. `legacy_daemon_answers` is asked only
/// where there is no 1.0 lock file to decide (R31), and an error from it
/// refuses as well: not knowing is not the same as nobody answering.
/// The data lock also guards the restore marker check before SQLite open.
pub(crate) fn take(
    legacy_root: &Path,
    data_dir: &Path,
    holder: &Holder,
    legacy_daemon_answers: impl FnOnce() -> io::Result<bool>,
) -> Result<StartLocks, StartRefusal> {
    let legacy = LegacyGuard::acquire(legacy_root)?;
    if legacy.is_none() && legacy_daemon_answers().map_err(DataDirError::from)? {
        return Err(StartRefusal::LegacyAnswers);
    }
    let data = DataDir::acquire_for_start(data_dir, holder).map_err(|error| match error {
        DataDirError::Confined(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {
            StartRefusal::NoDataDirectory(data_dir.to_path_buf())
        }
        error => error.into(),
    })?;
    Ok(StartLocks { data, legacy })
}

#[cfg(test)]
mod tests {
    use super::*;
    use nix::fcntl::{Flock, FlockArg};
    use orch_infra::data_dir::LockKind;
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
    use std::cell::Cell;
    use std::fs::File;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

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

    type Entry = (PathBuf, u64, u32, i64, i64, i64, i64, Option<Vec<u8>>);

    /// Names, inodes, modes, change times and bytes of a whole tree. Access
    /// times are left out: taking the snapshot moves them.
    fn tree(root: &Path) -> Vec<Entry> {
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
        let locks = project.take(not_asked).unwrap();
        assert!(locks.legacy.is_some());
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
        let locks = project.take(nobody).unwrap();
        assert!(locks.legacy.is_none());
        assert!(!is_free(&project.data.join("orch.lock")));
        assert_eq!(tree(&project.legacy), before);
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
}
