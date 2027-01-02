//! Private, descriptor-confined state roots for the SQLite adapter.
pub mod backup;
pub mod confined;
pub mod destination;
mod init;
pub use init::{InitError, InitSettings, Initialized};
pub mod paths;
#[cfg(target_os = "linux")]
mod provenance;
pub mod spool;
pub mod staging;
pub mod stop_record;
#[allow(dead_code, reason = "T23 stopped command wiring remains held")]
pub(crate) mod stopped;

use crate::process::manager::signal_target;
use confined::{ConfinedDir, ConfinedError, FileAccess};
use nix::errno::Errno;
use nix::fcntl::{AtFlags, Flock, FlockArg};
use nix::sys::signal::kill;
use nix::sys::stat::{FileStat, fstat, fstatat};
use nix::unistd::Pid;
use serde::{Deserialize, Serialize};
use std::fs::File;
use std::io::{self, Read, Seek, Write};
use std::path::{Path, PathBuf};

pub(crate) const RESTORE_MARKER: &str = "restore-in-progress";
const FIXED_DIRS: [&str; 5] = ["blobs", "repos", "spool", "backups", "run"];
const HOLDER_BYTES: usize = 4096;

#[derive(Debug, Clone, Copy, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum LockKind {
    Daemon,
    Import,
    Restore,
    Vacuum,
}

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct Holder {
    pub kind: LockKind,
    pub pid: u32,
    pub started_at: String,
    pub binary_version: String,
    pub executable: String,
}

#[derive(Debug, thiserror::Error)]
pub enum DataDirError {
    #[error(transparent)]
    Confined(#[from] ConfinedError),
    #[error(transparent)]
    Io(#[from] io::Error),
    #[error("directory must be owned by this user with no group or other access")]
    Permissions,
    #[error("network or unrecognised remote filesystem refused")]
    NetworkFilesystem,
    #[error("data directory held by {0}")]
    Held(String),
    #[error("legacy daemon holds the project owner lock")]
    LegacyHeld,
    #[error("invalid data location: {0}")]
    InvalidLocation(String),
    #[error(
        "{} exists; use orch db restore --continue or orch db restore --abandon",
        RESTORE_MARKER
    )]
    UnfinishedRestore,
}

impl DataDirError {
    pub fn exit_code(&self) -> i32 {
        match self {
            Self::Held(_) | Self::LegacyHeld => 4,
            Self::InvalidLocation(_) | Self::Permissions => 2,
            _ => 1,
        }
    }
}

/// Create a SQLite project or verify a complete prior initialization.
///
/// The caller supplies the legacy discovery check and its resolved paths.
/// Publication, including the final pointer, remains under storage custody.
pub fn init(
    project_dir: &Path,
    data_home: &Path,
    data_dir: Option<&Path>,
    agent_context: bool,
    holder: &Holder,
    scan_legacy: fn(std::os::fd::BorrowedFd<'_>, &Path) -> Result<bool, String>,
) -> Result<Initialized, InitError> {
    init::initialize(
        &init::InitRequest {
            project_dir,
            data_home,
            data_dir,
            agent_context,
            holder,
        },
        scan_legacy,
        &mut |_| Ok(()),
    )
}

/// Create a CLI project with its authored files and initial settings.
pub fn init_with_settings(
    project_dir: &Path,
    data_home: &Path,
    data_dir: Option<&Path>,
    agent_context: bool,
    holder: &Holder,
    scan_legacy: fn(std::os::fd::BorrowedFd<'_>, &Path) -> Result<bool, String>,
    settings: &InitSettings<'_>,
) -> Result<Initialized, InitError> {
    init::initialize_with_settings(
        &init::InitRequest {
            project_dir,
            data_home,
            data_dir,
            agent_context,
            holder,
        },
        scan_legacy,
        Some(settings),
        &mut |_| Ok(()),
    )
}

/// Holds the stable lock inode for the lifetime of a daemon or offline command.
/// This is an additive startup primitive; T24 wires it into the daemon.
/// An admitted stopped command may have an incomplete layout.
#[derive(Debug)]
pub struct DataDir {
    path: PathBuf,
    root: ConfinedDir,
    // Field drop order matters: release the native lock before the legacy lock.
    _lock: Flock<File>,
    #[cfg(feature = "test-support")]
    release_witness: Option<ReleaseWitness>,
    _legacy: Option<LegacyGuard>,
}

#[cfg(feature = "test-support")]
struct ReleaseWitness(Option<Box<dyn FnOnce() + Send + Sync>>);

#[cfg(feature = "test-support")]
impl std::fmt::Debug for ReleaseWitness {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReleaseWitness").finish_non_exhaustive()
    }
}

#[cfg(feature = "test-support")]
impl Drop for ReleaseWitness {
    fn drop(&mut self) {
        if let Some(witness) = self.0.take() {
            witness();
        }
    }
}

/// Read-only exclusion for an existing offline import. Consuming publication
/// retains the original locked open description; it never reacquires the lock.
#[derive(Debug)]
pub struct ImportGuard {
    path: PathBuf,
    root: ConfinedDir,
    lock: Flock<File>,
}

/// Distinguishes a read-only validation refusal from a publication that may
/// already have changed the destination when an I/O failure is reported.
#[derive(Debug, thiserror::Error)]
#[error("{error}")]
pub struct ImportTransitionError {
    #[source]
    pub error: DataDirError,
    pub may_have_written: bool,
}

impl ImportGuard {
    /// Missing, unsafe and contended roots refuse without creation or repair.
    pub fn acquire(path: &Path) -> Result<Self, DataDirError> {
        if !path.is_absolute() {
            return Err(DataDirError::InvalidLocation(
                "data directory must be absolute".into(),
            ));
        }
        let root = ConfinedDir::open(path)?;
        private_dir(&root)?;
        if !local_filesystem(&root)? {
            return Err(DataDirError::NetworkFilesystem);
        }
        let file = root.open_file("orch.lock", FileAccess::Untrusted)?;
        private_file(&file)?;
        let lock = match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
            Ok(lock) => lock,
            Err((_, nix::errno::Errno::EWOULDBLOCK)) => {
                // Do not read holder bytes: even atime must survive refusal.
                return Err(DataDirError::Held("existing import destination".into()));
            }
            Err((_, error)) => return Err(io::Error::from(error).into()),
        };
        let guard = Self {
            path: path.canonicalize()?,
            root,
            lock,
        };
        guard.check_identity()?;
        check_existing_entries(&guard.root)?;
        Ok(guard)
    }

    fn check_identity(&self) -> Result<(), DataDirError> {
        let named = ConfinedDir::open(&self.path)?;
        same_inode(&self.root, &named)?;
        let named_lock = self.root.open_file("orch.lock", FileAccess::Untrusted)?;
        private_file(&named_lock)?;
        same_inode(&*self.lock, &named_lock)
    }

    /// Called only after whole-source preflight and the first checked load.
    /// Publication uses a writable descriptor to the still-locked inode.
    pub fn into_data_dir(self, holder: &Holder) -> Result<DataDir, ImportTransitionError> {
        let (record, mut writable) = (|| -> Result<(Vec<u8>, File), DataDirError> {
            let record = holder_record(holder)?;
            self.check_identity()?;
            check_existing_entries(&self.root)?;
            let writable = self.root.open_file("orch.lock", FileAccess::Modify)?;
            private_file(&writable)?;
            same_inode(&*self.lock, &writable)?;
            Ok((record, writable))
        })()
        .map_err(|error| ImportTransitionError {
            error,
            may_have_written: false,
        })?;
        // From the first publication syscall, an error cannot certify zero writes.
        (|| -> Result<DataDir, DataDirError> {
            writable.set_len(0)?;
            writable.rewind()?;
            writable.write_all(&record)?;
            writable.sync_all()?;
            for name in FIXED_DIRS {
                private_dir(&self.root.ensure_dir(name)?)?;
            }
            let blobs = self.root.open_dir("blobs")?;
            for name in ["sha256", "tmp"] {
                private_dir(&blobs.ensure_dir(name)?)?;
            }
            private_dir(&self.root.open_dir("spool")?.ensure_dir("finish")?)?;
            self.root.sync()?;
            Ok(DataDir {
                path: self.path,
                root: self.root,
                _lock: self.lock,
                #[cfg(feature = "test-support")]
                release_witness: None,
                _legacy: None,
            })
        })()
        .map_err(|error| ImportTransitionError {
            error,
            may_have_written: true,
        })
    }
}

/// The bytes of a holder record, within the bound its readers apply.
fn holder_record(holder: &Holder) -> Result<Vec<u8>, DataDirError> {
    let record = serde_json::to_vec(holder).map_err(io::Error::other)?;
    if record.len() > HOLDER_BYTES {
        return Err(DataDirError::InvalidLocation(
            "holder record exceeds 4096 bytes".into(),
        ));
    }
    Ok(record)
}

/// Check existing layout entries by name and report whether the database exists.
fn check_existing_entries(root: &ConfinedDir) -> Result<bool, DataDirError> {
    let mut has_database = false;
    for name in ["orch.db", "orch.db-wal", "orch.db-shm", "orch.db-journal"] {
        let stat = match fstatat(root, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
            Ok(stat) => stat,
            Err(nix::errno::Errno::ENOENT) => continue,
            Err(e) => return Err(io::Error::from(e).into()),
        };
        root.check_file(name, FileAccess::Untrusted)?;
        private_entry(&stat)?;
        has_database |= name == "orch.db";
    }
    for name in FIXED_DIRS {
        let dir = match root.open_dir(name) {
            Ok(dir) => dir,
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => continue,
            Err(e) => return Err(e.into()),
        };
        private_dir(&dir)?;
        let children: &[&str] = match name {
            "blobs" => &["sha256", "tmp"],
            "spool" => &["finish"],
            _ => &[],
        };
        for child in children {
            match dir.open_dir(child) {
                Ok(dir) => private_dir(&dir)?,
                Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
                Err(e) => return Err(e.into()),
            }
        }
    }
    Ok(has_database)
}

fn private_file(file: &File) -> Result<(), DataDirError> {
    private_entry(&fstat(file).map_err(io::Error::from)?)
}

fn private_entry(stat: &FileStat) -> Result<(), DataDirError> {
    if stat.st_uid != nix::unistd::geteuid().as_raw() || stat.st_mode & 0o077 != 0 {
        return Err(DataDirError::Permissions);
    }
    Ok(())
}

fn same_inode(a: &impl std::os::fd::AsFd, b: &impl std::os::fd::AsFd) -> Result<(), DataDirError> {
    let a = fstat(a).map_err(io::Error::from)?;
    let b = fstat(b).map_err(io::Error::from)?;
    same_identity(&a, &b)
}

fn same_identity(held: &FileStat, named: &FileStat) -> Result<(), DataDirError> {
    if (held.st_dev, held.st_ino) != (named.st_dev, named.st_ino) {
        return Err(DataDirError::InvalidLocation(
            "data directory or lock inode changed".into(),
        ));
    }
    Ok(())
}

fn private_dir(dir: &ConfinedDir) -> Result<(), DataDirError> {
    private_entry(&fstat(dir).map_err(io::Error::from)?)
}

fn read_holder(file: File) -> io::Result<String> {
    read_holder_with(file, has_ended)
}

/// Only the system's "no such process" says that a holder ended. Any other
/// answer, or a pid that names no single process, leaves its record standing.
fn has_ended(pid: u32) -> bool {
    signal_target(pid).is_some_and(|pid| {
        // Signal number 0 delivers nothing.
        matches!(kill(Pid::from_raw(pid), None), Err(Errno::ESRCH))
    })
}

fn read_holder_with(mut file: File, mut ended: impl FnMut(u32) -> bool) -> io::Result<String> {
    // The winner may still be publishing its record, and until it does the
    // record of an ended holder can still be there. Never invent a holder or
    // modify its inode when the bounded reread ends. This chooses only the text
    // of the refusal, never who holds the lock.
    let mut text = String::new();
    for _ in 0..40 {
        text.clear();
        file.rewind()?;
        (&mut file).take(4097).read_to_string(&mut text)?;
        if serde_json::from_str::<Holder>(&text).is_ok_and(|holder| !ended(holder.pid)) {
            break;
        }
        std::thread::sleep(std::time::Duration::from_millis(25));
    }
    Ok(format!("{text:?}"))
}

impl DataDir {
    /// Acquire a fresh startup directory and bind the already-acquired legacy
    /// guard to it before the directory can be shared or opened by SQLite.
    pub fn acquire_linked_for_start(
        path: &Path,
        holder: &Holder,
        legacy: Option<LegacyGuard>,
    ) -> Result<Self, DataDirError> {
        let mut data = Self::acquire_for_start(path, holder)?;
        data._legacy = legacy;
        Ok(data)
    }

    /// Observe final native unlock while the legacy guard is still held.
    #[cfg(feature = "test-support")]
    #[doc(hidden)]
    pub fn witness_native_unlock(&mut self, witness: impl FnOnce() + Send + Sync + 'static) {
        assert!(
            self.release_witness.is_none(),
            "release witness already set"
        );
        self.release_witness = Some(ReleaseWitness(Some(Box::new(witness))));
    }

    pub fn acquire(path: &Path, holder: &Holder) -> Result<Self, DataDirError> {
        Self::acquire_with_probe(path, holder, local_filesystem)
    }

    /// [`DataDir::acquire`] for a directory that must already be there. A
    /// missing one is refused and never created: the name is opened once, and
    /// everything after works below that descriptor.
    pub fn acquire_existing(path: &Path, holder: &Holder) -> Result<Self, DataDirError> {
        if !path.is_absolute() {
            return Err(DataDirError::InvalidLocation(
                "data directory must be absolute".into(),
            ));
        }
        Self::lock_opened(ConfinedDir::open(path)?, path, holder, local_filesystem)
    }

    /// A filesystem probe is a seam, so refusal can be tested without mounting
    /// a real network filesystem or reaching the owner's data.
    pub fn acquire_with_probe(
        path: &Path,
        holder: &Holder,
        probe: impl FnOnce(&ConfinedDir) -> io::Result<bool>,
    ) -> Result<Self, DataDirError> {
        if !path.is_absolute() {
            return Err(DataDirError::InvalidLocation(
                "data directory must be absolute".into(),
            ));
        }
        let root = match ConfinedDir::create(path) {
            Ok(root) => root,
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists => {
                ConfinedDir::open(path)?
            }
            Err(e) => return Err(e.into()),
        };
        Self::lock_opened(root, path, holder, probe)
    }

    /// The acquisition proper, below a root the caller has opened.
    fn lock_opened(
        root: ConfinedDir,
        path: &Path,
        holder: &Holder,
        probe: impl FnOnce(&ConfinedDir) -> io::Result<bool>,
    ) -> Result<Self, DataDirError> {
        private_dir(&root)?;
        if !probe(&root)? {
            return Err(DataDirError::NetworkFilesystem);
        }
        // No other entry is opened until the exclusive lock is ours.
        let file = match root.create_file("orch.lock") {
            Ok(file) => file,
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists => {
                root.open_file("orch.lock", FileAccess::Modify)?
            }
            Err(e) => return Err(e.into()),
        };
        private_file(&file)?;
        let mut lock = match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
            Ok(lock) => lock,
            Err((file, nix::errno::Errno::EWOULDBLOCK)) => {
                return Err(DataDirError::Held(read_holder(file)?));
            }
            Err((_, e)) => return Err(io::Error::from(e).into()),
        };
        let record = holder_record(holder)?;
        lock.set_len(0)?;
        lock.rewind()?;
        lock.write_all(&record)?;
        lock.sync_all()?;
        for name in FIXED_DIRS {
            private_dir(&root.ensure_dir(name)?)?;
        }
        let blobs = root.open_dir("blobs")?;
        for name in ["sha256", "tmp"] {
            private_dir(&blobs.ensure_dir(name)?)?;
        }
        private_dir(&root.open_dir("spool")?.ensure_dir("finish")?)?;
        root.sync()?;
        Ok(Self {
            path: path.canonicalize()?,
            root,
            _lock: lock,
            #[cfg(feature = "test-support")]
            release_witness: None,
            _legacy: None,
        })
    }

    pub fn root(&self) -> &ConfinedDir {
        &self.root
    }

    /// The lock witness of a running holder: the held root and lock are still
    /// what their names lead to, and still private. Every error means the held
    /// name is missing, replaced or cannot be checked, and the holder has no
    /// way to tell that from a loss: it must withdraw. The look opens the name
    /// read-only, follows no symbolic link and refuses a lock that has a
    /// second name, so it repairs, recreates and rewrites nothing, and it does
    /// not reacquire.
    pub fn check_identity(&self) -> Result<(), DataDirError> {
        private_dir(&self.root)?;
        same_inode(&self.root, &ConfinedDir::open(&self.path)?)?;
        check_lock_name(&self.root, &fstat(&*self._lock).map_err(io::Error::from)?)
    }

    /// Capture a read-only identity check with no reference to the held
    /// directory or either lock. The caller pins both inodes by keeping the
    /// original DataDir until its final check.
    pub fn identity_witness(
        &self,
    ) -> Result<impl Fn() -> Result<(), DataDirError> + use<>, DataDirError> {
        let path = self.path.clone();
        let root = fstat(&self.root).map_err(io::Error::from)?;
        let lock = fstat(&*self._lock).map_err(io::Error::from)?;
        Ok(move || {
            let named_root = ConfinedDir::open(&path)?;
            let identity = fstat(&named_root).map_err(io::Error::from)?;
            private_entry(&identity)?;
            same_identity(&root, &identity)?;
            check_lock_name(&named_root, &lock)
        })
    }

    /// SQLite's fixed-path exception to R102. The root remains locked and private.
    pub fn database_path(&self) -> PathBuf {
        self.path.join("orch.db")
    }
}

fn check_lock_name(root: &ConfinedDir, lock: &FileStat) -> Result<(), DataDirError> {
    let named = root.open_file("orch.lock", FileAccess::Untrusted)?;
    let named = fstat(&named).map_err(io::Error::from)?;
    private_entry(&named)?;
    same_identity(lock, &named)
}

#[cfg(target_os = "macos")]
fn local_filesystem(dir: &ConfinedDir) -> io::Result<bool> {
    use nix::sys::statfs::fstatfs;
    // Fail closed for remote and user-mounted types; these are the local macOS
    // filesystems on which this adapter supports WAL. No mount privilege is used.
    Ok(matches!(
        fstatfs(dir)
            .map_err(io::Error::from)?
            .filesystem_type_name(),
        "apfs" | "hfs" | "ufs" | "tmpfs"
    ))
}

#[cfg(target_os = "linux")]
fn local_filesystem(dir: &ConfinedDir) -> io::Result<bool> {
    let fs = nix::sys::statfs::fstatfs(dir).map_err(io::Error::from)?;
    Ok(supported_linux_filesystem(fs.filesystem_type().0))
}

#[cfg(any(target_os = "linux", test))]
fn supported_linux_filesystem(magic: i64) -> bool {
    // Supported local filesystems only; network and unknown types fail closed.
    // Magic values: Linux UAPI include/uapi/linux/magic.h. Overlay is used by
    // isolated Linux CI; ext2/3/4 share one value.
    matches!(
        magic,
        0xef53 | 0x58465342 | 0x9123683e | 0xf2f52010 | 0x01021994 | 0x794c7630
    )
}

#[cfg(test)]
mod tests {
    use super::supported_linux_filesystem;

    #[test]
    fn linux_filesystems_fail_closed_for_remote_and_unknown_types() {
        for magic in [
            0x5346414f, 0x6969, 0xff534d42, 0x65735546, 0x01021997, 0x12345678,
        ] {
            assert!(!supported_linux_filesystem(magic), "{magic:#x}");
        }
        for magic in [
            0xef53, 0x58465342, 0x9123683e, 0xf2f52010, 0x794c7630, 0x01021994,
        ] {
            assert!(supported_linux_filesystem(magic), "{magic:#x}");
        }
    }
}

/// Shared with a 1.0 daemon, but never created, truncated or rewritten by 1.1.
#[derive(Debug)]
pub struct LegacyGuard {
    _lock: Flock<File>,
}

impl LegacyGuard {
    /// Check the R31 absence case without acquiring or following a new entry.
    pub fn is_present(legacy_root: &Path) -> Result<bool, DataDirError> {
        Ok(ConfinedDir::open(legacy_root)?.has_entry(".daemon-owner.lock".as_ref())?)
    }

    /// None means no legacy lock exists. The caller must then use the socket
    /// liveness check; exclusion in that case is procedural (R31).
    pub fn acquire(legacy_root: &Path) -> Result<Option<Self>, DataDirError> {
        let root = ConfinedDir::open(legacy_root)?;
        Self::acquire_from(&root)
    }

    pub(crate) fn acquire_from(root: &ConfinedDir) -> Result<Option<Self>, DataDirError> {
        let file = match root.open_file(".daemon-owner.lock", FileAccess::Untrusted) {
            Ok(file) => file,
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(e) => return Err(e.into()),
        };
        match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
            Ok(lock) => Ok(Some(Self { _lock: lock })),
            Err((_, nix::errno::Errno::EWOULDBLOCK)) => Err(DataDirError::LegacyHeld),
            Err((_, e)) => Err(io::Error::from(e).into()),
        }
    }
    pub(crate) fn verify(&self, root: &ConfinedDir) -> Result<(), DataDirError> {
        let named = root.open_file(".daemon-owner.lock", FileAccess::Untrusted)?;
        same_inode(&*self._lock, &named)
    }
}

impl DataDir {
    /// SQLite's backup API opens this pre-created fixed database name itself.
    /// The directory name is made here, never read from a row or a manifest.
    pub(crate) fn create_migration_backup(
        &self,
        version: usize,
    ) -> Result<(String, ConfinedDir, PathBuf), DataDirError> {
        let at = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_err(io::Error::other)?
            .as_nanos();
        let name = format!("pre-migration-v{version}-{at}");
        let dir = self.root.open_dir("backups")?.create_dir(&name)?;
        dir.create_file("orch.db")?;
        let sqlite_path = self.path.join("backups").join(&name).join("orch.db");
        Ok((name, dir, sqlite_path))
    }
}

#[cfg(test)]
mod import_guard_tests {
    use super::*;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    fn holder(pid: u32) -> Holder {
        Holder {
            kind: LockKind::Import,
            pid,
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "test".into(),
        }
    }
    fn metadata(path: &Path) -> (u64, u64, u32, i64, i64, i64, i64, i64, i64) {
        let m = std::fs::metadata(path).unwrap();
        (
            m.dev(),
            m.ino(),
            m.mode(),
            m.atime(),
            m.atime_nsec(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec(),
        )
    }
    fn contender(path: &Path) -> bool {
        Flock::lock(
            File::open(path.join("orch.lock")).unwrap(),
            FlockArg::LockExclusiveNonblock,
        )
        .is_ok()
    }
    #[test]
    fn acquisition_refusal_and_drop_do_not_publish_or_change_metadata() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        drop(DataDir::acquire(&path, &holder(11)).unwrap());
        let lock = path.join("orch.lock");
        let bytes = std::fs::read(&lock).unwrap();
        let before = (metadata(&path), metadata(&lock));
        let guard = ImportGuard::acquire(&path).unwrap();
        assert!(!contender(&path));
        assert!(ImportGuard::acquire(&path).is_err());
        assert_eq!((metadata(&path), metadata(&lock)), before);
        drop(guard);
        assert_eq!((metadata(&path), metadata(&lock)), before);
        assert_eq!(std::fs::read(lock).unwrap(), bytes);
        assert!(contender(&path));
    }
    #[test]
    fn transfer_publishes_on_same_inode_and_retains_exclusion() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        drop(DataDir::acquire(&path, &holder(11)).unwrap());
        let before = metadata(&path.join("orch.lock"));
        let guard = ImportGuard::acquire(&path).unwrap();
        assert!(!contender(&path));
        let data = guard.into_data_dir(&holder(22)).unwrap();
        assert!(!contender(&path));
        let after = metadata(&path.join("orch.lock"));
        assert_eq!((before.0, before.1), (after.0, after.1));
        assert_eq!(
            serde_json::from_slice::<Holder>(&std::fs::read(path.join("orch.lock")).unwrap())
                .unwrap()
                .pid,
            22
        );
        drop(data);
        assert!(contender(&path));
    }
    #[test]
    fn replacement_and_unsafe_entries_refuse_without_repair() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        assert!(ImportGuard::acquire(&path).is_err());
        assert!(!path.exists());
        drop(DataDir::acquire(&path, &holder(11)).unwrap());
        let guard = ImportGuard::acquire(&path).unwrap();
        std::fs::rename(path.join("orch.lock"), path.join("old.lock")).unwrap();
        std::fs::write(path.join("orch.lock"), b"replacement").unwrap();
        std::fs::set_permissions(
            path.join("orch.lock"),
            std::fs::Permissions::from_mode(0o600),
        )
        .unwrap();
        let error = guard.into_data_dir(&holder(22)).unwrap_err();
        assert!(!error.may_have_written);
        assert_eq!(
            std::fs::read(path.join("orch.lock")).unwrap(),
            b"replacement"
        );
        std::fs::remove_file(path.join("orch.lock")).unwrap();
        std::os::unix::fs::symlink("old.lock", path.join("orch.lock")).unwrap();
        assert!(ImportGuard::acquire(&path).is_err());
        std::fs::remove_file(path.join("orch.lock")).unwrap();
        std::fs::hard_link(path.join("old.lock"), path.join("orch.lock")).unwrap();
        assert!(ImportGuard::acquire(&path).is_err());
    }
    #[tokio::test]
    async fn native_writer_keeps_original_description_until_drained() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        drop(DataDir::acquire(&path, &holder(11)).unwrap());
        let guard = ImportGuard::acquire(&path).unwrap();
        let data = std::sync::Arc::new(guard.into_data_dir(&holder(22)).unwrap());
        let storage = crate::sqlite::SqliteStorage::open(
            data.clone(),
            crate::sqlite::StorageOptions::default(),
        )
        .unwrap();
        assert!(!contender(&path));
        storage.close().await.unwrap();
        // The caller retains its guard until the close receipt has drained.
        assert!(!contender(&path));
        drop(storage);
        assert!(!contender(&path));
        drop(data);
        assert!(contender(&path));
    }
}

#[cfg(test)]
mod holder_reread_tests {
    use super::*;

    /// Linux pids end at 2^22, so this one names no process.
    const ENDED_PID: u32 = i32::MAX as u32;

    fn record(pid: u32) -> Vec<u8> {
        holder_record(&Holder {
            kind: LockKind::Daemon,
            pid,
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "test".into(),
        })
        .expect("a small holder record")
    }

    fn quoted(record: &[u8]) -> String {
        format!("{:?}", std::str::from_utf8(record).expect("UTF-8 record"))
    }

    fn lock_with(pid: u32) -> (tempfile::TempDir, PathBuf) {
        let temp = tempfile::tempdir().expect("temporary directory");
        let path = temp.path().join("orch.lock");
        std::fs::write(&path, record(pid)).expect("write the record");
        (temp, path)
    }

    fn open(path: &Path) -> File {
        File::open(path).expect("open the lock file")
    }

    #[test]
    fn an_ended_record_is_reread_until_the_winner_names_itself() {
        let (_temp, path) = lock_with(11);
        let mut asked = Vec::new();
        let found = read_holder_with(open(&path), |pid| {
            asked.push(pid);
            if pid == 11 {
                // The winner publishes only after the old record has been judged.
                std::fs::write(&path, record(22)).expect("publish the winner");
            }
            pid == 11
        })
        .expect("read the holder");
        assert_eq!(found, quoted(&record(22)));
        assert_eq!(asked, [11, 22]);
    }

    #[test]
    fn a_record_that_stays_ended_is_returned_at_the_bound() {
        let (_temp, path) = lock_with(11);
        let mut reads = 0;
        let found = read_holder_with(open(&path), |_| {
            reads += 1;
            true
        })
        .expect("read the holder");
        assert_eq!(found, quoted(&record(11)));
        assert_eq!(reads, 40);
        assert_eq!(std::fs::read(&path).expect("read back"), record(11));
    }

    #[test]
    fn a_live_record_is_returned_at_once() {
        let (_temp, path) = lock_with(11);
        let mut reads = 0;
        let found = read_holder_with(open(&path), |_| {
            reads += 1;
            false
        })
        .expect("read the holder");
        assert_eq!(found, quoted(&record(11)));
        assert_eq!(reads, 1);
    }

    #[test]
    fn only_a_missing_process_has_ended() {
        assert!(has_ended(ENDED_PID));
        assert!(!has_ended(std::process::id()));
        // PID 1 is known to be alive regardless of signal permission.
        assert!(!has_ended(1));
        // Neither names a single process, so nothing is known to have ended.
        assert!(!has_ended(0));
        assert!(!has_ended(u32::MAX));
    }

    #[test]
    fn the_holder_read_asks_the_system_whether_the_holder_ended() {
        let (_temp, path) = lock_with(ENDED_PID);
        let started = std::time::Instant::now();
        let found = read_holder(open(&path)).expect("read the holder");
        assert!(started.elapsed() >= std::time::Duration::from_millis(40 * 25));
        assert_eq!(found, quoted(&record(ENDED_PID)));
    }
}

#[cfg(test)]
mod existing_only_tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    fn holder() -> Holder {
        Holder {
            kind: LockKind::Daemon,
            pid: 11,
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "test".into(),
        }
    }

    fn private(path: &Path) {
        std::fs::create_dir(path).unwrap();
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700)).unwrap();
    }

    #[test]
    fn a_missing_directory_is_refused_and_not_created() {
        let temp = tempfile::tempdir().unwrap();
        for missing in [temp.path().join("data"), temp.path().join("home/data")] {
            let error = DataDir::acquire_existing(&missing, &holder()).unwrap_err();
            assert!(
                matches!(
                    &error,
                    DataDirError::Confined(ConfinedError::Io(e))
                        if e.kind() == io::ErrorKind::NotFound
                ),
                "{error:?}"
            );
        }
        assert_eq!(std::fs::read_dir(temp.path()).unwrap().count(), 0);
    }

    #[test]
    fn an_existing_directory_is_locked_and_laid_out() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        private(&path);
        let data = DataDir::acquire_existing(&path, &holder()).unwrap();
        for name in FIXED_DIRS {
            assert!(path.join(name).is_dir(), "{name}");
        }
        let error = DataDir::acquire_existing(&path, &holder()).unwrap_err();
        assert!(matches!(error, DataDirError::Held(_)), "{error:?}");
        drop(data);
        drop(DataDir::acquire_existing(&path, &holder()).unwrap());
    }

    #[test]
    fn a_directory_removed_once_opened_is_not_created_again() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        private(&path);
        let root = ConfinedDir::open(&path).unwrap();
        DataDir::lock_opened(root, &path, &holder(), |_| {
            std::fs::remove_dir(&path)?;
            Ok(true)
        })
        .unwrap_err();
        assert!(!path.exists());
    }

    #[test]
    fn an_existing_directory_on_a_network_filesystem_is_left_empty() {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        private(&path);
        let root = ConfinedDir::open(&path).unwrap();
        let error = DataDir::lock_opened(root, &path, &holder(), |_| Ok(false)).unwrap_err();
        assert!(
            matches!(error, DataDirError::NetworkFilesystem),
            "{error:?}"
        );
        assert_eq!(std::fs::read_dir(&path).unwrap().count(), 0);
    }
}

/// The running holder's witness ([`DataDir::check_identity`]): what its name
/// must still lead to, and that a lost name is reported and never repaired.
#[cfg(test)]
mod lock_witness_tests {
    use super::*;
    use std::collections::BTreeMap;
    use std::os::unix::fs::{MetadataExt, PermissionsExt};

    fn holder(pid: u32) -> Holder {
        Holder {
            kind: LockKind::Daemon,
            pid,
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "test".into(),
        }
    }

    fn private(path: &Path) {
        std::fs::create_dir(path).expect("create the synthetic directory");
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .expect("make the synthetic directory private");
    }

    fn lock(path: &Path) -> PathBuf {
        path.join("orch.lock")
    }

    /// Each entry of the directory with what a look could change: device,
    /// inode, mode and the times of its last changes.
    fn layout(path: &Path) -> BTreeMap<String, (u64, u64, u32, i64, i64)> {
        std::fs::read_dir(path)
            .expect("read the synthetic data directory")
            .map(|entry| {
                let entry = entry.expect("a readable entry");
                let metadata = entry.metadata().expect("the entry's metadata");
                (
                    entry.file_name().to_string_lossy().into_owned(),
                    (
                        metadata.dev(),
                        metadata.ino(),
                        metadata.mode(),
                        metadata.mtime(),
                        metadata.ctime(),
                    ),
                )
            })
            .collect()
    }

    fn free(path: &Path) -> bool {
        Flock::lock(
            File::open(path).expect("open the named lock"),
            FlockArg::LockExclusiveNonblock,
        )
        .is_ok()
    }

    #[test]
    fn an_intact_lock_passes_every_look_and_nothing_changes() {
        let temp = tempfile::tempdir().expect("a synthetic data directory");
        let path = temp.path().join("data");
        let data = DataDir::acquire(&path, &holder(11)).expect("acquire the lock");
        let before = layout(&path);
        let record = std::fs::read(lock(&path)).expect("read the holder record");
        for look in 0..3 {
            data.check_identity()
                .unwrap_or_else(|error| panic!("look {look} of an intact lock: {error:?}"));
        }
        assert_eq!(layout(&path), before, "a look changes nothing");
        assert_eq!(
            std::fs::read(lock(&path)).expect("read the holder record again"),
            record
        );
        assert!(!free(&lock(&path)), "the lock is still held");
        drop(data);
        assert!(free(&lock(&path)), "released with its holder");
    }

    #[test]
    fn a_removed_lock_name_is_a_loss_that_is_never_repaired() {
        let temp = tempfile::tempdir().expect("a synthetic data directory");
        let path = temp.path().join("data");
        let data = DataDir::acquire(&path, &holder(11)).expect("acquire the lock");
        std::fs::remove_file(lock(&path)).expect("remove the held lock's name");
        for look in 0..2 {
            let error = data.check_identity().expect_err("a missing name is a loss");
            assert!(
                matches!(
                    &error,
                    DataDirError::Confined(ConfinedError::Io(e))
                        if e.kind() == io::ErrorKind::NotFound
                ),
                "look {look}: {error:?}"
            );
        }
        assert!(
            !lock(&path).exists(),
            "the witness does not recreate the lost name"
        );
        drop(data);
        assert!(!lock(&path).exists(), "nothing is left for a successor");
    }

    #[test]
    fn a_replaced_lock_name_is_a_loss_and_the_replacement_is_left_alone() {
        let temp = tempfile::tempdir().expect("a synthetic data directory");
        let path = temp.path().join("data");
        let data = DataDir::acquire(&path, &holder(11)).expect("acquire the lock");
        let held = path.join("old.lock");
        std::fs::rename(lock(&path), &held).expect("move the held inode aside");
        std::fs::write(lock(&path), b"replacement").expect("put another inode at the name");
        std::fs::set_permissions(lock(&path), std::fs::Permissions::from_mode(0o600))
            .expect("make the replacement private");

        let error = data
            .check_identity()
            .expect_err("a replaced name is a loss");
        assert!(
            matches!(error, DataDirError::InvalidLocation(_)),
            "{error:?}"
        );
        assert_eq!(
            std::fs::read(lock(&path)).expect("read the replacement"),
            b"replacement",
            "the witness rewrites nothing at the name"
        );
        assert!(held.exists(), "the held inode is not moved back");
        // Custody of the held inode stays with its holder until it lets go.
        assert!(!free(&held), "the held inode is still locked");
        drop(data);
        assert!(free(&held), "released with its holder");
    }

    #[test]
    fn a_name_that_cannot_be_checked_is_a_loss() {
        let temp = tempfile::tempdir().expect("a synthetic data directory");
        let path = temp.path().join("data");
        let data = DataDir::acquire(&path, &holder(11)).expect("acquire the lock");
        let moved = temp.path().join("moved.lock");

        // A link at the name is never followed.
        std::fs::rename(lock(&path), &moved).expect("move the held inode aside");
        std::os::unix::fs::symlink(&moved, lock(&path)).expect("put a link at the name");
        assert!(
            data.check_identity().is_err(),
            "a link at the name is a loss"
        );

        // A replacement the holder did not make private.
        std::fs::remove_file(lock(&path)).expect("remove the link");
        std::fs::write(lock(&path), b"replacement").expect("put another inode at the name");
        std::fs::set_permissions(lock(&path), std::fs::Permissions::from_mode(0o644))
            .expect("leave the replacement public");
        assert!(
            matches!(
                data.check_identity()
                    .expect_err("a public replacement is a loss"),
                DataDirError::Permissions
            ),
            "a public replacement is a loss"
        );

        // The held inode at the name again, but through a second link: the
        // confined look refuses a file that has more than one name.
        std::fs::remove_file(lock(&path)).expect("remove the public replacement");
        std::fs::hard_link(&moved, lock(&path)).expect("lead the name to the held inode");
        assert!(
            matches!(
                data.check_identity()
                    .expect_err("a second name for the lock is a loss"),
                DataDirError::Confined(ConfinedError::HardLink(_))
            ),
            "a second name for the lock is a loss"
        );
        std::fs::remove_file(&moved).expect("leave the held inode one name");
        data.check_identity()
            .expect("the held inode under its one name again");
        assert!(!free(&lock(&path)), "still held");

        // A directory that is no longer private.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o755))
            .expect("make the data directory public");
        assert!(
            matches!(
                data.check_identity()
                    .expect_err("a public directory is a loss"),
                DataDirError::Permissions
            ),
            "a public directory is a loss"
        );
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700))
            .expect("make the data directory private again");
        assert!(data.check_identity().is_ok());

        // Another directory at the held root's name.
        let elsewhere = temp.path().join("elsewhere");
        std::fs::rename(&path, &elsewhere).expect("move the held root aside");
        private(&path);
        let error = data
            .check_identity()
            .expect_err("a replaced root is a loss");
        assert!(
            matches!(error, DataDirError::InvalidLocation(_)),
            "{error:?}"
        );
        assert_eq!(
            std::fs::read_dir(&path)
                .expect("read the replacement root")
                .count(),
            0,
            "the witness writes nothing into a replacement root"
        );
    }
}
