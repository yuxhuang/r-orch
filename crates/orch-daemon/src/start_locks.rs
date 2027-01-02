//! The two locks an SQLite start takes (spec R30, R31): the 1.0 owner lock,
//! then the data directory. In this order a refusal over a 1.0 daemon comes
//! before anything in the data directory is opened, and neither step creates a
//! missing directory or a 1.0 file.

use nix::fcntl::Flock;
use orch_infra::data_dir::confined::ConfinedError;
use orch_infra::data_dir::{DataDir, DataDirError, Holder, LegacyGuard};
use orch_proto::error::exit;
use std::fs::File;
use std::io;
use std::path::{Path, PathBuf};

/// Startup custody. Move the directory into the first Arc before SQLite opens.
#[derive(Debug)]
pub(crate) struct StartLocks {
    pub(crate) data: DataDir,
}

/// Each lock enters custody before another fallible operation. Fields drop
/// native before legacy when an ordinary refusal releases partial custody.
#[derive(Default)]
pub(crate) struct StartCustody {
    pub(crate) data: Option<DataDir>,
    pub(crate) native: Option<Flock<File>>,
    pub(crate) legacy: Option<LegacyGuard>,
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
}

impl StartRefusal {
    pub(crate) fn exit_code(&self) -> i32 {
        match self {
            Self::NoDataDirectory(_) => exit::GENERAL,
            Self::LegacyAnswers | Self::LegacyLockAppeared => exit::LOCK_CONFLICT,
            Self::Lock(error) => error.exit_code(),
        }
    }
}

/// Takes both locks or keeps neither. `legacy_daemon_answers` is asked only
/// where there is no 1.0 lock file to decide (R31). The caller checks all three
/// legacy endpoints and returns an error if any answer is uncertain.
/// The data lock also guards the restore marker check before SQLite open.
#[cfg(test)]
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
#[cfg(test)]
fn take_with(
    legacy_root: &Path,
    data_dir: &Path,
    holder: &Holder,
    legacy_daemon_answers: impl FnOnce() -> io::Result<bool>,
    native_acquired: impl FnOnce(),
) -> Result<StartLocks, StartRefusal> {
    let mut custody = StartCustody::default();
    custody.acquire_inner(
        legacy_root,
        data_dir,
        holder,
        legacy_daemon_answers,
        || Ok(()),
        native_acquired,
    )?;
    Ok(StartLocks {
        data: custody
            .data
            .take()
            .expect("native startup acquired the data lock"),
    })
}

impl StartCustody {
    pub(crate) fn acquire(
        &mut self,
        legacy_root: &Path,
        data_dir: &Path,
        holder: &Holder,
        legacy_daemon_answers: impl FnOnce() -> io::Result<bool>,
        admit: impl FnMut() -> io::Result<()>,
    ) -> Result<(), StartRefusal> {
        self.acquire_inner(
            legacy_root,
            data_dir,
            holder,
            legacy_daemon_answers,
            admit,
            || {},
        )
    }

    fn acquire_inner(
        &mut self,
        legacy_root: &Path,
        data_dir: &Path,
        holder: &Holder,
        legacy_daemon_answers: impl FnOnce() -> io::Result<bool>,
        admit: impl FnMut() -> io::Result<()>,
        native_acquired: impl FnOnce(),
    ) -> Result<(), StartRefusal> {
        self.legacy = LegacyGuard::acquire(legacy_root)?;
        if self.legacy.is_none() {
            if legacy_daemon_answers().map_err(DataDirError::from)? {
                return Err(StartRefusal::LegacyAnswers);
            }
            require_legacy_absence(legacy_root)?;
        }
        let without_legacy = self.legacy.is_none();
        self.data = Some(
            DataDir::acquire_for_start_in(
                data_dir,
                holder,
                &mut self.native,
                &mut self.legacy,
                admit,
            )
            .map_err(|error| match error {
                DataDirError::Confined(ConfinedError::Io(e))
                    if e.kind() == io::ErrorKind::NotFound =>
                {
                    StartRefusal::NoDataDirectory(data_dir.to_path_buf())
                }
                error => error.into(),
            })?,
        );
        native_acquired();
        if without_legacy {
            require_legacy_absence(legacy_root)?;
        }
        Ok(())
    }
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
    use orch_infra::data_dir::{ImportGuard, LockKind};
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};
    use std::cell::Cell;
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

    #[test]
    fn stop_before_lock_creation_leaves_existing_directories_untouched() {
        let project = Project::with_legacy_lock_file();
        let mut custody = StartCustody::default();
        let result = custody.acquire(
            &project.legacy,
            &project.data,
            &holder(11),
            || panic!("the held legacy guard decides"),
            || Err(io::Error::other("stop won")),
        );
        assert!(result.is_err());
        assert!(custody.legacy.is_some());
        assert!(custody.native.is_none());
        assert!(!project.data.join("orch.lock").exists());
        assert_eq!(
            std::fs::read_dir(&project.data)
                .expect("read the data root")
                .count(),
            0
        );
        assert_eq!(
            std::fs::read(project.lock_file()).expect("read legacy bytes"),
            b"legacy-holder\n"
        );
    }

    #[test]
    fn stop_before_holder_keeps_both_guards_and_preserves_bytes() {
        let project = Project::with_legacy_lock_file();
        let path = project.data.join("orch.lock");
        std::fs::write(&path, b"previous holder").expect("write the old holder");
        set_mode(&path, 0o600);
        let mut custody = StartCustody::default();
        let result = custody.acquire(
            &project.legacy,
            &project.data,
            &holder(11),
            || panic!("the held legacy guard decides"),
            || {
                if is_locked(&path) {
                    return Err(io::Error::other("stop won after flock"));
                }
                Ok(())
            },
        );
        assert!(result.is_err());
        assert!(is_locked(&path));
        assert!(is_locked(&project.lock_file()));
        assert_eq!(
            std::fs::read(&path).expect("read the old holder"),
            b"previous holder"
        );
        assert!(!project.data.join("blobs").exists());
        drop(custody);
        assert!(!is_locked(&path));
        assert!(!is_locked(&project.lock_file()));
    }

    #[cfg(target_os = "linux")]
    #[tokio::test]
    async fn reacquires_every_interrupted_startup_prefix_under_restrictive_masks() {
        use nix::sys::stat::{Mode, umask};
        use orch_core::process::{ProcessManager, Signal, SpawnOptions};
        use orch_infra::process::manager::{EnvSnapshot, SnapshotEnvProcessManager};
        use std::time::Duration;
        use tokio::io::AsyncReadExt;
        use tokio::time::timeout;
        const MASK: &str = "START_LOCKS_RESTART_TEST_MASK";
        const MATRIX_PASSED: i32 = 73;
        const WAIT: Duration = Duration::from_secs(30);
        const SELECTOR: &str = "start_locks::tests::reacquires_every_interrupted_startup_prefix_under_restrictive_masks";
        if let Ok(mask) = std::env::var(MASK) {
            assert!(
                !nix::unistd::geteuid().is_root(),
                "test needs an unprivileged owner"
            );
            let mask = u32::from_str_radix(&mask, 8).expect("read the synthetic mask");
            for (step, cut) in restart_cuts().into_iter().enumerate() {
                let project = Project::with_legacy_lock_file();
                let previous = umask(Mode::from_bits_truncate(mask));
                verify_restart_cut(&project, step + 1, cut, mask);
                umask(previous);
                eprintln!("mask {mask:04o}, cut {}: {cut:?}", step + 1);
            }
            // Distinguish a completed matrix from a selector matching nothing.
            std::process::exit(MATRIX_PASSED);
        }
        let mut failed_masks = Vec::new();
        let manager = SnapshotEnvProcessManager::new(EnvSnapshot::default());
        let binary = std::env::current_exe().expect("find the acquisition test binary");
        for mask in ["0077", "0200", "0100"] {
            let scratch = tempfile::tempdir().expect("create the mask subprocess sandbox");
            let private = scratch.path().to_str().expect("fixture path is UTF-8");
            let child = manager
                .spawn(
                    binary.to_str().expect("fixture binary path is UTF-8"),
                    &["--exact".into(), SELECTOR.into(), "--nocapture".into()],
                    SpawnOptions {
                        cwd: scratch.path().into(),
                        env: [
                            (MASK.into(), mask.into()),
                            ("HOME".into(), private.into()),
                            ("TMPDIR".into(), private.into()),
                        ]
                        .into(),
                        ..Default::default()
                    },
                )
                .expect("run only the acquisition proof in a private process");
            let mut stdout = child.stdout.expect("capture the acquisition test output");
            let mut stderr = child.stderr.expect("capture the acquisition test evidence");
            // read_to_end leaves bytes in the caller's buffers when the deadline
            // cancels the reads. Decode them only after the reads have stopped.
            let mut output = Vec::new();
            let mut evidence = Vec::new();
            let (exit, output_read, evidence_read) = match timeout(WAIT, async {
                tokio::join!(
                    child.exit.wait(),
                    stdout.read_to_end(&mut output),
                    stderr.read_to_end(&mut evidence),
                )
            })
            .await
            {
                Ok(result) => result,
                Err(_) => {
                    child.exit.signal_group(Signal::Kill);
                    let reaped = timeout(WAIT, child.exit.wait()).await;
                    let output = String::from_utf8_lossy(&output);
                    let evidence = String::from_utf8_lossy(&evidence);
                    let cut_prefix = format!("mask {mask}, cut ");
                    let last_cut = evidence
                        .split_inclusive('\n')
                        .filter_map(|line| line.strip_suffix('\n')?.strip_prefix(&cut_prefix))
                        .next_back()
                        .unwrap_or("none");
                    assert!(
                        reaped.is_ok(),
                        "failed to reap the acquisition proof under mask {mask}; last completed cut: {last_cut}\nstdout:\n{output}\nstderr:\n{evidence}"
                    );
                    panic!(
                        "acquisition proof timed out under mask {mask}; last completed cut: {last_cut}\nstdout:\n{output}\nstderr:\n{evidence}"
                    );
                }
            };
            output_read.expect("read the acquisition result");
            evidence_read.expect("read the acquisition cuts");
            let output = String::from_utf8(output).expect("the acquisition result is UTF-8");
            let evidence = String::from_utf8(evidence).expect("the acquisition cuts are UTF-8");
            eprint!("{output}{evidence}");
            if exit.code != Some(MATRIX_PASSED) {
                failed_masks.push(mask);
            }
        }
        assert!(
            failed_masks.is_empty(),
            "acquisition proof failed under masks {failed_masks:?}"
        );
    }

    #[cfg(target_os = "linux")]
    #[derive(Clone, Copy, Debug)]
    enum Cut {
        LockCreated,
        LockMode,
        LockHeld,
        HolderTruncated,
        HolderWritten,
        HolderSynced,
        Directory(&'static str, &'static str),
        RootSynced,
    }

    #[cfg(target_os = "linux")]
    fn restart_cuts() -> Vec<Cut> {
        let mut cuts = vec![
            Cut::LockCreated,
            Cut::LockMode,
            Cut::LockHeld,
            Cut::HolderTruncated,
            Cut::HolderWritten,
            Cut::HolderSynced,
        ];
        for name in [
            "blobs",
            "repos",
            "spool",
            "backups",
            "run",
            "blobs/sha256",
            "blobs/tmp",
            "spool/finish",
        ] {
            for step in ["create", "mode", "child sync", "parent sync"] {
                cuts.push(Cut::Directory(name, step));
            }
        }
        cuts.push(Cut::RootSynced);
        cuts
    }

    #[cfg(target_os = "linux")]
    fn verify_restart_cut(project: &Project, step: usize, cut: Cut, mask: u32) {
        let lock = project.data.join("orch.lock");
        let old = std::fs::metadata(project.lock_file()).expect("stat the legacy lock");
        let mut custody = StartCustody::default();
        let mut admitted = 0;
        let interrupted = custody.acquire(
            &project.legacy,
            &project.data,
            &holder(11),
            || panic!("the held legacy guard decides"),
            || {
                if admitted == step {
                    return Err(io::Error::other("test stopped before the next operation"));
                }
                admitted += 1;
                Ok(())
            },
        );
        assert_eq!(admitted, step, "{cut:?}");
        assert_eq!(
            interrupted.is_ok(),
            matches!(cut, Cut::RootSynced),
            "{cut:?}"
        );
        assert!(is_locked(&project.lock_file()), "{cut:?}");
        let has_native = !matches!(cut, Cut::LockCreated | Cut::LockMode);
        assert_eq!(is_locked(&lock), has_native, "{cut:?}");
        match cut {
            Cut::LockCreated => assert_eq!(entry_mode(&lock), 0o600 & !mask),
            Cut::LockMode | Cut::LockHeld | Cut::HolderTruncated => {
                assert_eq!(entry_mode(&lock), 0o600);
                assert_eq!(
                    std::fs::metadata(&lock)
                        .expect("stat the empty holder")
                        .len(),
                    0
                );
            }
            Cut::HolderWritten | Cut::HolderSynced => {
                assert_holder(&lock, 11);
                assert!(!project.data.join("blobs").exists());
            }
            Cut::Directory(name, operation) => {
                let expected = if operation == "create" {
                    0o700 & !mask
                } else {
                    0o700
                };
                assert_eq!(entry_mode(&project.data.join(name)), expected, "{cut:?}");
                assert_holder(&lock, 11);
            }
            Cut::RootSynced => assert_holder(&lock, 11),
        }
        drop(custody);
        assert!(!is_locked(&lock));
        assert!(!is_locked(&project.lock_file()));

        // A further interruption can land on recovery's lock chmod itself.
        if matches!(cut, Cut::LockCreated) && mask & 0o200 != 0 {
            verify_recovery_cut(project, &lock, 0, 0o400, false);
            verify_recovery_cut(project, &lock, 1, 0o600, false);
        }
        if let Cut::Directory(name, "create") = cut
            && mask & 0o700 != 0
        {
            // The holder uses four admissions. Each earlier completed
            // directory takes mkdir (EEXIST) and both barriers on restart.
            let before_mode = 4 + (step - 7) / 4 * 3 + 1;
            let entry = project.data.join(name);
            verify_recovery_cut(project, &entry, before_mode, 0o700 & !mask, true);
            verify_recovery_cut(project, &entry, before_mode + 1, 0o700, true);
        }
        let mut restarted = StartCustody::default();
        restarted
            .acquire(
                &project.legacy,
                &project.data,
                &holder(22),
                || panic!("the held legacy guard decides"),
                || Ok(()),
            )
            .expect("reacquire the interrupted startup without cleanup");
        assert!(is_locked(&lock));
        assert!(is_locked(&project.lock_file()));
        assert_holder(&lock, 22);
        assert_eq!(entry_mode(&lock), 0o600);
        for cut in restart_cuts() {
            if let Cut::Directory(name, "mode") = cut {
                let dir = project.data.join(name);
                assert_eq!(entry_mode(&dir), 0o700);
                let probe = dir.join("owner-can-write");
                std::fs::write(&probe, b"synthetic").expect("use the recovered directory");
                std::fs::remove_file(probe).expect("remove the usability probe");
            }
        }
        let new = std::fs::metadata(project.lock_file()).expect("stat the unchanged legacy lock");
        assert_eq!(
            (old.ino(), old.mode(), old.mtime(), old.mtime_nsec()),
            (new.ino(), new.mode(), new.mtime(), new.mtime_nsec())
        );
        assert_eq!(
            std::fs::read(project.lock_file()).expect("read the legacy bytes"),
            b"legacy-holder\n"
        );
        assert_eq!(
            std::fs::read(project.legacy.join("state.json")).expect("read legacy state"),
            b"{}"
        );
    }

    #[cfg(target_os = "linux")]
    fn verify_recovery_cut(
        project: &Project,
        entry: &Path,
        step: usize,
        mode: u32,
        has_native: bool,
    ) {
        let mut custody = StartCustody::default();
        let mut remaining = step;
        let result = custody.acquire(
            &project.legacy,
            &project.data,
            &holder(22),
            || panic!("the held legacy guard decides"),
            || {
                remaining = remaining
                    .checked_sub(1)
                    .ok_or_else(|| io::Error::other("stop won"))?;
                Ok(())
            },
        );
        assert!(
            matches!(&result, Err(StartRefusal::Lock(DataDirError::Io(error))) if error.to_string() == "stop won"),
            "must reach the recovery admission for {entry:?}: {result:?}"
        );
        assert_eq!(custody.native.is_some(), has_native);
        assert!(is_locked(&project.lock_file()));
        assert_eq!(entry_mode(entry), mode);
        eprintln!(
            "recovery cut before admission {} retains mode {mode:04o}",
            step + 1
        );
    }

    #[cfg(target_os = "linux")]
    fn entry_mode(path: &Path) -> u32 {
        std::fs::symlink_metadata(path)
            .expect("stat the interrupted entry")
            .mode()
            & 0o7777
    }

    #[cfg(target_os = "linux")]
    fn assert_holder(path: &Path, pid: u32) {
        let bytes = std::fs::read(path).expect("read the startup holder");
        let record: Holder = serde_json::from_slice(&bytes).expect("decode the complete holder");
        assert_eq!(record.pid, pid);
        assert!(matches!(record.kind, LockKind::Daemon));
        assert_eq!(record.started_at, "synthetic");
        assert_eq!(record.binary_version, "test");
        assert_eq!(record.executable, "test");
    }

    #[test]
    fn a_layout_refusal_leaves_partial_guards_in_caller_custody() {
        let project = Project::with_legacy_lock_file();
        let path = project.data.join("orch.lock");
        std::fs::write(project.data.join("blobs"), b"not a directory")
            .expect("occupy the layout name");
        let owner = std::sync::Arc::new(std::sync::Mutex::new(StartCustody::default()));
        let worker = std::sync::Arc::clone(&owner);
        let result = std::thread::scope(|scope| {
            scope
                .spawn(|| {
                    worker.lock().expect("access partial custody").acquire(
                        &project.legacy,
                        &project.data,
                        &holder(11),
                        || panic!("the held legacy guard decides"),
                        || Ok(()),
                    )
                })
                .join()
                .expect("the refusing worker returned")
        });
        drop(worker);
        assert!(result.is_err());
        assert!(is_locked(&path));
        assert!(is_locked(&project.lock_file()));
        drop(owner);
        assert!(!is_locked(&path));
        assert!(!is_locked(&project.lock_file()));
    }

    #[test]
    fn an_import_diagnostic_refusal_keeps_its_acquired_lock_read_only() {
        let project = Project::new();
        let path = project.data.join("orch.lock");
        std::fs::write(&path, b"import holder").expect("write an existing import lock");
        set_mode(&path, 0o600);
        std::fs::write(project.data.join("blobs"), b"not a directory")
            .expect("occupy the layout name");
        let mut partial = None;
        let mut retained = None;
        assert!(
            ImportGuard::acquire_for_start_diagnostic(
                &project.data,
                &mut partial,
                &mut retained,
                || Ok(()),
            )
            .is_err()
        );
        assert!(is_locked(&path));
        assert_eq!(
            std::fs::read(&path).expect("read unchanged import bytes"),
            b"import holder"
        );
        drop(retained);
        drop(partial);
        assert!(!is_locked(&path));
    }

    fn is_locked(path: &Path) -> bool {
        let probe = File::open(path).expect("open the synthetic lock");
        match Flock::lock(probe, FlockArg::LockExclusiveNonblock) {
            Ok(_) => false,
            Err((_, nix::errno::Errno::EWOULDBLOCK)) => true,
            Err((_, error)) => panic!("unexpected synthetic lock error: {error}"),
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
