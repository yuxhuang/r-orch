//! The non-creating lock for stopped commands (R30, R138).
use super::{
    ConfinedDir, ConfinedError, DataDir, DataDirError, FileAccess, Holder, RESTORE_MARKER,
    check_existing_entries, local_filesystem, private_dir, private_entry, private_file,
    read_holder, same_identity, same_inode,
};
use nix::{
    errno::Errno,
    fcntl::{AtFlags, Flock, FlockArg},
    sys::stat::{fstat, fstatat},
};
use std::{
    fs::File,
    io::{self, Seek, Write},
    path::{Path, PathBuf},
};

#[derive(Debug, Clone, Copy)]
pub(crate) enum Database {
    Required,
    Optional,
}

/// Holds a single existing writable lock description without publishing a
/// holder. Until admission, a contender can see the previous holder. The
/// diagnostic for this window needs to be settled before command wiring.
#[derive(Debug)]
pub(crate) struct StoppedGuard {
    path: PathBuf,
    root: ConfinedDir,
    lock: Flock<File>,
}

impl StoppedGuard {
    pub(crate) fn acquire(path: &Path) -> Result<Self, DataDirError> {
        Self::acquire_with_probe(path, local_filesystem)
    }

    fn acquire_with_probe(
        path: &Path,
        probe: impl FnOnce(&ConfinedDir) -> io::Result<bool>,
    ) -> Result<Self, DataDirError> {
        if !path.is_absolute() {
            return Err(DataDirError::InvalidLocation(
                "data directory must be absolute".into(),
            ));
        }
        let root = match ConfinedDir::open(path) {
            Ok(root) => root,
            Err(ConfinedError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                return Err(DataDirError::InvalidLocation(
                    "data directory is missing".into(),
                ));
            }
            Err(error) => return Err(error.into()),
        };
        private_dir(&root)?;
        if !probe(&root)? {
            return Err(DataDirError::NetworkFilesystem);
        }

        let file = match root.open_file("orch.lock", FileAccess::Modify) {
            Ok(file) => file,
            Err(ConfinedError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {
                // A removed lock may still be held. Never create another inode.
                refuse_marker(&root)?;
                return Err(DataDirError::InvalidLocation("orch.lock is missing".into()));
            }
            Err(error) => return Err(error.into()),
        };
        private_file(&file)?;
        let lock = match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
            Ok(lock) => lock,
            Err((file, Errno::EWOULDBLOCK)) => {
                return Err(DataDirError::Held(read_holder(file)?));
            }
            Err((_, error)) => return Err(io::Error::from(error).into()),
        };
        check_lock_identity(path, &root, &lock)?;
        Ok(Self {
            path: path.to_owned(),
            root,
            lock,
        })
    }

    /// Borrow the data directory while this guard holds its stopped lock.
    pub(crate) fn root(&self) -> Result<&ConfinedDir, DataDirError> {
        check_lock_identity(&self.path, &self.root, &self.lock)?;
        Ok(&self.root)
    }

    /// Publish only after fast refusals, using the same locked description.
    /// I/O errors during publication can leave an incomplete holder record.
    pub(crate) fn admit(
        self,
        holder: &Holder,
        database: Database,
    ) -> Result<DataDir, DataDirError> {
        refuse_marker(&self.root)?;
        private_dir(&self.root)?;
        let has_database = check_existing_entries(&self.root)?;
        if matches!(database, Database::Required) && !has_database {
            return Err(DataDirError::InvalidLocation("orch.db is missing".into()));
        }
        let record = holder_record(holder)?;
        let path = self.canonical_path()?;
        self.publish(path, &record)
    }

    /// R138's admission for the recovery commands. The holder is published on
    /// the locked inode before the marker or the layout is read, and nothing of
    /// the restore state is judged or changed here.
    pub(crate) fn recover(self, holder: &Holder) -> Result<DataDir, DataDirError> {
        let record = holder_record(holder)?;
        let path = self.canonical_path()?;
        self.publish(path, &record)
    }

    fn canonical_path(&self) -> Result<PathBuf, DataDirError> {
        let path = self.path.canonicalize()?;
        if path != self.path {
            same_inode(&self.root, &ConfinedDir::open(&path)?)?;
        }
        Ok(path)
    }

    fn publish(mut self, path: PathBuf, record: &[u8]) -> Result<DataDir, DataDirError> {
        check_lock_identity(&self.path, &self.root, &self.lock)?;

        self.lock.set_len(0)?;
        self.lock.rewind()?;
        self.lock.write_all(record)?;
        self.lock.sync_all()?;
        Ok(DataDir {
            path,
            root: self.root,
            _lock: self.lock,
            #[cfg(feature = "test-support")]
            release_witness: None,
            _legacy: None,
        })
    }
}

fn holder_record(holder: &Holder) -> Result<Vec<u8>, DataDirError> {
    let record = serde_json::to_vec(holder).map_err(io::Error::other)?;
    if record.len() > 4096 {
        return Err(DataDirError::InvalidLocation(
            "holder record exceeds 4096 bytes".into(),
        ));
    }
    Ok(record)
}

impl DataDir {
    /// The data directory's path must still name the held directory, and
    /// `orch.lock` in it the locked file.
    pub(crate) fn check_lock_names(&self) -> Result<(), DataDirError> {
        check_lock_identity(&self.path, &self.root, &self._lock)
    }
}

fn check_lock_identity(path: &Path, root: &ConfinedDir, lock: &File) -> Result<(), DataDirError> {
    same_inode(root, &ConfinedDir::open(path)?)?;
    let named_lock =
        fstatat(root, "orch.lock", AtFlags::AT_SYMLINK_NOFOLLOW).map_err(io::Error::from)?;
    let held_lock = fstat(lock).map_err(io::Error::from)?;
    same_identity(&held_lock, &named_lock)?;
    if named_lock.st_nlink != 1 {
        return Err(ConfinedError::HardLink("orch.lock".into()).into());
    }
    private_entry(&named_lock)
}

fn refuse_marker(root: &ConfinedDir) -> Result<(), DataDirError> {
    match fstatat(root, RESTORE_MARKER, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(_) => Err(DataDirError::UnfinishedRestore),
        Err(Errno::ENOENT) => Ok(()),
        Err(error) => {
            Err(io::Error::other(format!("cannot check {RESTORE_MARKER}: {error}")).into())
        }
    }
}

#[cfg(test)]
pub(crate) mod tests {
    use super::*;
    use crate::data_dir::LockKind;
    use std::{
        collections::BTreeMap,
        ffi::OsString,
        fs,
        os::unix::fs::{MetadataExt, PermissionsExt, symlink},
    };

    #[derive(Debug, PartialEq, Eq)]
    pub(crate) struct Entry {
        identity: (u64, u64),
        mode: u32,
        modified: (i64, i64),
        changed: (i64, i64),
        bytes: Vec<u8>,
        link: Option<PathBuf>,
    }

    // Ignore atime: reading the holder or taking the snapshot can change it.
    pub(crate) fn snapshot(root: &Path) -> BTreeMap<PathBuf, Entry> {
        let mut entries = BTreeMap::new();
        let mut pending = vec![root.to_owned()];
        while let Some(path) = pending.pop() {
            let stat = fs::symlink_metadata(&path).unwrap();
            if stat.is_dir() {
                pending.extend(
                    fs::read_dir(&path)
                        .unwrap()
                        .map(|entry| entry.unwrap().path()),
                );
            }
            let entry = Entry {
                identity: (stat.dev(), stat.ino()),
                mode: stat.mode(),
                modified: (stat.mtime(), stat.mtime_nsec()),
                changed: (stat.ctime(), stat.ctime_nsec()),
                bytes: if stat.is_file() {
                    fs::read(&path).unwrap()
                } else {
                    Vec::new()
                },
                link: stat
                    .file_type()
                    .is_symlink()
                    .then(|| fs::read_link(&path).unwrap()),
            };
            entries.insert(path.strip_prefix(root).unwrap().to_owned(), entry);
        }
        entries
    }

    fn holder(kind: LockKind, pid: u32) -> Holder {
        Holder {
            kind,
            pid,
            started_at: "2026-01-01T00:00:00Z".into(),
            binary_version: "test".into(),
            executable: "synthetic".into(),
        }
    }

    fn vacuum() -> Holder {
        holder(LockKind::Vacuum, 42)
    }

    fn chmod(path: &Path, mode: u32) {
        fs::set_permissions(path, fs::Permissions::from_mode(mode)).unwrap();
    }

    fn fixture() -> (tempfile::TempDir, PathBuf) {
        let temp = tempfile::tempdir().unwrap();
        let path = temp.path().join("data");
        drop(DataDir::acquire(&path, &holder(LockKind::Daemon, 17)).unwrap());
        let database = path.join("orch.db");
        fs::write(&database, b"synthetic database").unwrap();
        chmod(&database, 0o600);
        (temp, path)
    }

    fn assert_held(error: DataDirError, published: &Holder) {
        assert_eq!(error.exit_code(), 4);
        let text = serde_json::to_string(published).unwrap();
        assert!(matches!(error, DataDirError::Held(found) if found == format!("{text:?}")));
    }

    fn assert_marked(error: DataDirError) {
        assert!(matches!(error, DataDirError::UnfinishedRestore));
        assert_eq!(error.exit_code(), 1);
        let text = error.to_string();
        assert!(text.contains(RESTORE_MARKER));
        assert!(text.contains("orch db restore --continue"));
        assert!(text.contains("orch db restore --abandon"));
    }

    #[test]
    fn publishes_vacuum_on_the_same_inode_and_holds_until_drop() {
        let (_temp, path) = fixture();
        let holder = vacuum();
        let lock = Path::new("orch.lock");
        let mut before = snapshot(&path);
        let initial = before.remove(lock).unwrap();
        let data = StoppedGuard::acquire(&path)
            .unwrap()
            .admit(&holder, Database::Required)
            .unwrap();
        assert_held(DataDir::acquire(&path, &holder).unwrap_err(), &holder);
        assert_held(StoppedGuard::acquire(&path).unwrap_err(), &holder);
        let mut after = snapshot(&path);
        let published = after.remove(lock).unwrap();
        assert_eq!(after, before);
        assert_eq!(published.identity, initial.identity);
        assert_eq!(published.mode, initial.mode);
        assert_ne!(published.bytes, initial.bytes);
        assert_eq!(published.bytes, serde_json::to_vec(&holder).unwrap());
        drop(data);
        assert!(StoppedGuard::acquire(&path).is_ok());
    }

    #[test]
    fn acquire_and_drop_holds_without_publishing() {
        let (_temp, path) = fixture();
        let before = snapshot(&path);
        let guard = StoppedGuard::acquire(&path).unwrap();
        assert_held(
            StoppedGuard::acquire(&path).unwrap_err(),
            &holder(LockKind::Daemon, 17),
        );
        drop(guard);
        assert_eq!(snapshot(&path), before);
        assert!(StoppedGuard::acquire(&path).is_ok());
    }

    #[test]
    fn every_marker_entry_refuses_both_modes_without_changes() {
        // The swap test covers actual encoded markers in both modes.
        for kind in ["empty", "damaged", "directory", "link"] {
            let (_temp, path) = fixture();
            let marker = path.join(RESTORE_MARKER);
            match kind {
                "empty" => fs::write(marker, b"").unwrap(),
                "damaged" => fs::write(marker, b"damaged marker").unwrap(),
                "directory" => fs::create_dir(marker).unwrap(),
                "link" => symlink("absent", marker).unwrap(),
                _ => unreachable!(),
            }
            let before = snapshot(&path);
            for database in [Database::Required, Database::Optional] {
                assert_marked(
                    StoppedGuard::acquire(&path)
                        .unwrap()
                        .admit(&vacuum(), database)
                        .unwrap_err(),
                );
                assert_eq!(snapshot(&path), before, "{kind}, {database:?}");
            }
        }
    }

    #[test]
    fn missing_names_refuse_without_creation_and_marker_precedes_database() {
        let (temp, path) = fixture();
        let absent = temp.path().join("absent");
        let before = snapshot(temp.path());
        assert_eq!(StoppedGuard::acquire(&absent).unwrap_err().exit_code(), 2);
        assert_eq!(snapshot(temp.path()), before);

        fs::remove_file(path.join("orch.db")).unwrap();
        let before = snapshot(&path);
        let error = StoppedGuard::acquire(&path)
            .unwrap()
            .admit(&vacuum(), Database::Required)
            .unwrap_err();
        assert_eq!(error.exit_code(), 2);
        assert!(error.to_string().contains("orch.db is missing"));
        assert_eq!(snapshot(&path), before);

        let marker = path.join(RESTORE_MARKER);
        fs::write(&marker, b"").unwrap();
        let before = snapshot(&path);
        assert_marked(
            StoppedGuard::acquire(&path)
                .unwrap()
                .admit(&vacuum(), Database::Required)
                .unwrap_err(),
        );
        assert_eq!(snapshot(&path), before);

        fs::remove_file(path.join("orch.lock")).unwrap();
        let before = snapshot(&path);
        assert_marked(StoppedGuard::acquire(&path).unwrap_err());
        assert_eq!(snapshot(&path), before);

        fs::remove_file(marker).unwrap();
        let before = snapshot(&path);
        let error = StoppedGuard::acquire(&path).unwrap_err();
        assert_eq!(error.exit_code(), 2);
        assert!(error.to_string().contains("orch.lock is missing"));
        assert_eq!(snapshot(&path), before);
    }

    #[test]
    fn admits_without_creating_any_layout_directory() {
        let (_temp, path) = fixture();
        for name in ["blobs", "repos", "spool", "backups", "run"] {
            fs::remove_dir_all(path.join(name)).unwrap();
        }
        let data = StoppedGuard::acquire(&path)
            .unwrap()
            .admit(&vacuum(), Database::Required)
            .unwrap();
        let mut names = data.root().list().unwrap();
        names.sort();
        assert_eq!(
            names,
            [OsString::from("orch.db"), OsString::from("orch.lock")]
        );
    }

    #[test]
    fn contention_names_restore_before_checking_its_marker() {
        let (_temp, path) = fixture();
        let restore = holder(LockKind::Restore, 29);
        let data = DataDir::acquire(&path, &restore).unwrap();
        fs::write(path.join(RESTORE_MARKER), b"").unwrap();
        let before = snapshot(&path);
        assert_held(StoppedGuard::acquire(&path).unwrap_err(), &restore);
        assert_eq!(snapshot(&path), before);
        drop(data);
    }

    #[test]
    fn rechecks_lock_and_root_identities_before_publication() {
        for name in ["lock", "root"] {
            let (temp, path) = fixture();
            let guard = StoppedGuard::acquire(&path).unwrap();
            if name == "lock" {
                let lock = path.join("orch.lock");
                fs::rename(&lock, path.join("old.lock")).unwrap();
                fs::write(&lock, b"replacement").unwrap();
                chmod(&lock, 0o600);
            } else {
                fs::rename(&path, temp.path().join("old-root")).unwrap();
                drop(DataDir::acquire(&path, &holder(LockKind::Daemon, 23)).unwrap());
            }
            let before = snapshot(temp.path());
            let error = guard.admit(&vacuum(), Database::Optional).unwrap_err();
            assert!(matches!(error, DataDirError::InvalidLocation(_)), "{error}");
            assert_eq!(snapshot(temp.path()), before, "{name}");
        }
    }

    #[test]
    fn unsafe_files_and_oversized_holder_refuse_without_changes() {
        for name in [
            "orch.lock",
            "orch.db",
            "orch.db-wal",
            "orch.db-shm",
            "orch.db-journal",
        ] {
            for fault in ["symlink", "hard link", "mode"] {
                let (_temp, path) = fixture();
                let entry = path.join(name);
                let peer = path.join("other");
                if !entry.exists() {
                    fs::write(&entry, b"synthetic sidecar").unwrap();
                    chmod(&entry, 0o600);
                }
                match fault {
                    "symlink" => {
                        fs::rename(&entry, &peer).unwrap();
                        symlink(&peer, &entry).unwrap();
                    }
                    "hard link" => fs::hard_link(&entry, peer).unwrap(),
                    "mode" => chmod(&entry, 0o644),
                    _ => unreachable!(),
                }
                let before = snapshot(&path);
                let error = StoppedGuard::acquire(&path)
                    .and_then(|guard| guard.admit(&vacuum(), Database::Required))
                    .unwrap_err();
                match fault {
                    "symlink" => assert!(matches!(
                        error,
                        DataDirError::Confined(ConfinedError::Symlink(_))
                    )),
                    "hard link" => assert!(matches!(
                        error,
                        DataDirError::Confined(ConfinedError::HardLink(_))
                    )),
                    "mode" => assert!(matches!(error, DataDirError::Permissions)),
                    _ => unreachable!(),
                }
                assert_eq!(snapshot(&path), before, "{name}, {fault}");
            }
        }
        let (_temp, path) = fixture();
        let before = snapshot(&path);
        let mut holder = vacuum();
        holder.executable = "x".repeat(4097);
        let error = StoppedGuard::acquire(&path)
            .unwrap()
            .admit(&holder, Database::Required)
            .unwrap_err();
        assert!(
            error
                .to_string()
                .contains("holder record exceeds 4096 bytes")
        );
        assert_eq!(snapshot(&path), before);
    }

    #[test]
    fn optional_database_admission_leaves_database_absent() {
        let (_temp, path) = fixture();
        fs::remove_file(path.join("orch.db")).unwrap();
        let mut before = snapshot(&path);
        before.remove(Path::new("orch.lock")).unwrap();
        let data = StoppedGuard::acquire(&path)
            .unwrap()
            .admit(&vacuum(), Database::Optional)
            .unwrap();
        let mut after = snapshot(&path);
        after.remove(Path::new("orch.lock")).unwrap();
        assert_eq!(after, before);
        assert!(!data.database_path().exists());
    }

    #[test]
    fn root_and_layout_privacy_refuse_without_changes() {
        for name in ["", "repos"] {
            let (_temp, path) = fixture();
            chmod(&path.join(name), 0o755);
            let before = snapshot(&path);
            let error = if name.is_empty() {
                StoppedGuard::acquire(&path).unwrap_err()
            } else {
                StoppedGuard::acquire(&path)
                    .unwrap()
                    .admit(&vacuum(), Database::Required)
                    .unwrap_err()
            };
            assert!(matches!(error, DataDirError::Permissions));
            assert_eq!(error.exit_code(), 2);
            assert_eq!(snapshot(&path), before, "{name}");
        }
    }

    #[test]
    fn refuses_a_network_filesystem_without_changes() {
        let (_temp, path) = fixture();
        let before = snapshot(&path);
        let error = StoppedGuard::acquire_with_probe(&path, |_| Ok(false)).unwrap_err();
        assert!(matches!(error, DataDirError::NetworkFilesystem));
        assert_eq!(snapshot(&path), before);
    }
}
