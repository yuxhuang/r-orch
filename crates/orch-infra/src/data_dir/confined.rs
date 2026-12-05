//! R102: one component per descriptor-relative operation; never follow a link.
use nix::dir::Dir;
use nix::fcntl::{AtFlags, OFlag, open, openat, renameat};
use nix::sys::stat::{Mode, SFlag, fchmod, fstat, fstatat, mkdirat};
use nix::unistd::{UnlinkatFlags, unlinkat};
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd};
use std::os::unix::ffi::OsStrExt;
use std::path::Path;

/// Refusals are separate from operating-system errors so callers can name bad input.
#[derive(Debug, thiserror::Error)]
pub enum ConfinedError {
    #[error("not one path component: {0:?}")]
    InvalidName(OsString),
    #[error("symbolic link refused: {0:?}")]
    Symlink(OsString),
    #[error("not a regular file or expected directory: {0:?}")]
    WrongType(OsString),
    #[error("multiple hard links refused: {0:?}")]
    HardLink(OsString),
    #[error(transparent)]
    Io(#[from] io::Error),
}

pub type Result<T> = std::result::Result<T, ConfinedError>;

/// Data-root reads allow snapshots made with hard links. Untrusted trees and
/// in-place writes do not: a write could otherwise modify an outside inode.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FileAccess {
    Read,
    Untrusted,
    Modify,
}

#[derive(Debug)]
pub struct ConfinedDir {
    file: File,
}

fn component(name: &OsStr) -> Result<()> {
    let b = name.as_bytes();
    if b.is_empty() || b == b"." || b == b".." || b.contains(&b'/') || b.contains(&0) {
        return Err(ConfinedError::InvalidName(name.to_owned()));
    }
    Ok(())
}

fn error(name: &OsStr, e: nix::errno::Errno) -> ConfinedError {
    if e == nix::errno::Errno::ELOOP {
        ConfinedError::Symlink(name.to_owned())
    } else {
        ConfinedError::Io(io::Error::from(e))
    }
}

impl ConfinedDir {
    /// The root is the owner's chosen path. Descendants never use path strings.
    pub fn open(root: &Path) -> Result<Self> {
        let fd = open(
            root,
            OFlag::O_RDONLY
                | OFlag::O_NONBLOCK
                | OFlag::O_NOFOLLOW
                | OFlag::O_CLOEXEC
                | OFlag::O_NOCTTY,
            Mode::empty(),
        )
        .map_err(|e| error(root.as_os_str(), e))?;
        let stat = fstat(&fd).map_err(io::Error::from)?;
        if SFlag::from_bits_truncate(stat.st_mode) != SFlag::S_IFDIR {
            return Err(ConfinedError::WrongType(root.as_os_str().to_owned()));
        }
        Ok(Self {
            file: File::from(fd),
        })
    }

    /// Create only the last component; its parent must already exist.
    pub fn create(root: &Path) -> Result<Self> {
        let parent = root
            .parent()
            .ok_or_else(|| ConfinedError::InvalidName(root.as_os_str().to_owned()))?;
        let name = root
            .file_name()
            .ok_or_else(|| ConfinedError::InvalidName(root.as_os_str().to_owned()))?;
        Self::open(parent)?.create_dir(name)
    }

    pub fn open_dir(&self, name: impl AsRef<OsStr>) -> Result<Self> {
        let name = name.as_ref();
        component(name)?;
        let fd = openat(
            &self.file,
            name,
            OFlag::O_RDONLY
                | OFlag::O_NONBLOCK
                | OFlag::O_NOFOLLOW
                | OFlag::O_CLOEXEC
                | OFlag::O_NOCTTY,
            Mode::empty(),
        )
        .map_err(|e| error(name, e))?;
        let stat = fstat(&fd).map_err(io::Error::from)?;
        if SFlag::from_bits_truncate(stat.st_mode) != SFlag::S_IFDIR {
            return Err(ConfinedError::WrongType(name.to_owned()));
        }
        Ok(Self {
            file: File::from(fd),
        })
    }

    /// Exclusive directory creation; never change an existing entry's mode.
    pub fn create_dir(&self, name: impl AsRef<OsStr>) -> Result<Self> {
        let name = name.as_ref();
        component(name)?;
        mkdirat(&self.file, name, Mode::S_IRWXU).map_err(|e| error(name, e))?;
        let dir = self.open_dir(name)?;
        fchmod(&dir.file, Mode::S_IRWXU).map_err(io::Error::from)?;
        dir.sync()?;
        self.sync()?;
        Ok(dir)
    }

    pub fn ensure_dir(&self, name: impl AsRef<OsStr>) -> Result<Self> {
        match self.create_dir(name.as_ref()) {
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists => {
                self.open_dir(name)
            }
            result => result,
        }
    }

    // SQLite owns its file descriptors. Closing another descriptor on a live
    // database or WAL-index inode would release its process-wide POSIX locks.
    pub(crate) fn check_file(&self, name: impl AsRef<OsStr>, access: FileAccess) -> Result<()> {
        let name = name.as_ref();
        component(name)?;
        let stat =
            fstatat(&self.file, name, AtFlags::AT_SYMLINK_NOFOLLOW).map_err(|e| error(name, e))?;
        let kind = SFlag::from_bits_truncate(stat.st_mode);
        if kind == SFlag::S_IFLNK {
            return Err(ConfinedError::Symlink(name.to_owned()));
        }
        if kind != SFlag::S_IFREG {
            return Err(ConfinedError::WrongType(name.to_owned()));
        }
        if access != FileAccess::Read && stat.st_nlink != 1 {
            return Err(ConfinedError::HardLink(name.to_owned()));
        }
        Ok(())
    }

    pub fn open_file(&self, name: impl AsRef<OsStr>, access: FileAccess) -> Result<File> {
        let name = name.as_ref();
        component(name)?;
        let mode = if access == FileAccess::Modify {
            OFlag::O_RDWR
        } else {
            OFlag::O_RDONLY
        };
        let fd = openat(
            &self.file,
            name,
            mode | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC | OFlag::O_NONBLOCK | OFlag::O_NOCTTY,
            Mode::empty(),
        )
        .map_err(|e| error(name, e))?;
        let stat = fstat(&fd).map_err(io::Error::from)?;
        if SFlag::from_bits_truncate(stat.st_mode) != SFlag::S_IFREG {
            return Err(ConfinedError::WrongType(name.to_owned()));
        }
        if access != FileAccess::Read && stat.st_nlink != 1 {
            return Err(ConfinedError::HardLink(name.to_owned()));
        }
        Ok(File::from(fd))
    }

    pub fn create_file(&self, name: impl AsRef<OsStr>) -> Result<File> {
        self.create_file_mode(name.as_ref(), Mode::S_IRUSR | Mode::S_IWUSR)
    }

    /// Only the project pointer uses 0644; all data files use create_file.
    pub fn create_project_pointer(&self) -> Result<File> {
        self.create_file_mode(OsStr::new(".orch-project"), Mode::from_bits_truncate(0o644))
    }

    /// Atomically publish a complete R107 pointer without replacing any entry.
    pub fn publish_project_pointer(&self, id: &str) -> Result<()> {
        super::paths::validate_project_id(id)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidInput, e.to_string()))?;
        self.publish_file(
            OsStr::new(".orch-project"),
            format!("{id}\n").as_bytes(),
            Mode::from_bits_truncate(0o644),
            |bytes| {
                let text = std::str::from_utf8(bytes)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
                let existing = text.strip_suffix('\n').ok_or_else(|| {
                    io::Error::new(io::ErrorKind::InvalidData, "pointer requires a newline")
                })?;
                super::paths::validate_project_id(existing)
                    .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e.to_string()))?;
                if existing != id {
                    return Err(io::Error::new(
                        io::ErrorKind::AlreadyExists,
                        "project pointer names another project",
                    )
                    .into());
                }
                Ok(())
            },
        )
    }

    pub(crate) fn publish_file(
        &self,
        name: &OsStr,
        bytes: &[u8],
        mode: Mode,
        validate_existing: impl FnOnce(&[u8]) -> Result<()>,
    ) -> Result<()> {
        component(name)?;
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (bytes, mode, validate_existing);
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "atomic publication requires Linux O_TMPFILE",
            )
            .into())
        }
        #[cfg(target_os = "linux")]
        {
            let fd = openat(
                &self.file,
                ".",
                OFlag::O_TMPFILE | OFlag::O_RDWR | OFlag::O_CLOEXEC,
                mode,
            )
            .map_err(io::Error::from)?;
            let mut staged = File::from(fd);
            fchmod(&staged, mode).map_err(io::Error::from)?;
            #[cfg(test)]
            publication_fault(PublicationPhase::Write, Some(&mut staged), bytes)?;
            staged.write_all(bytes)?;
            staged.sync_all()?;
            #[cfg(test)]
            publication_fault(PublicationPhase::BeforeLink, None, bytes)?;
            // /proc/self/fd permits unprivileged linking of our still-open
            // unnamed inode; AT_EMPTY_PATH would require CAP_DAC_READ_SEARCH.
            let source = format!("/proc/self/fd/{}", staged.as_raw_fd());
            match nix::unistd::linkat(
                &self.file,
                source.as_str(),
                &self.file,
                name,
                AtFlags::AT_SYMLINK_FOLLOW,
            ) {
                Ok(()) => {}
                Err(nix::errno::Errno::EEXIST) => {
                    let mut existing = Vec::new();
                    let file = self.open_file(name, FileAccess::Untrusted)?;
                    (&file).take(4097).read_to_end(&mut existing)?;
                    validate_existing(&existing)?;
                    file.sync_all()?;
                }
                Err(e) => return Err(error(name, e)),
            }
            #[cfg(test)]
            publication_fault(PublicationPhase::AfterLink, None, bytes)?;
            #[cfg(test)]
            publication_fault(PublicationPhase::DirectorySync, None, bytes)?;
            self.sync()
        }
    }

    fn create_file_mode(&self, name: &OsStr, mode: Mode) -> Result<File> {
        component(name)?;
        let fd = openat(
            &self.file,
            name,
            OFlag::O_RDWR | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            mode,
        )
        .map_err(|e| error(name, e))?;
        fchmod(&fd, mode).map_err(io::Error::from)?;
        Ok(File::from(fd))
    }

    /// A fresh descriptor-confined stream. Names remain untrusted components.
    pub(crate) fn entries(&self) -> Result<Dir> {
        let fd = openat(
            &self.file,
            ".",
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .map_err(io::Error::from)?;
        Dir::from_fd(fd).map_err(|e| io::Error::from(e).into())
    }

    /// Names are listing results, not paths or evidence of an entry's type.
    pub fn list(&self) -> Result<Vec<OsString>> {
        // A fresh open description keeps concurrent iterators' offsets separate.
        let fd = openat(
            &self.file,
            ".",
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .map_err(io::Error::from)?;
        let mut dir = Dir::from_fd(fd).map_err(io::Error::from)?;
        let mut names = Vec::new();
        for entry in dir.iter() {
            let entry = entry.map_err(io::Error::from)?;
            let name = OsStr::from_bytes(entry.file_name().to_bytes());
            if name != "." && name != ".." {
                names.push(name.to_owned());
            }
        }
        names.sort();
        Ok(names)
    }

    /// renameat replaces a destination link itself, never its target.
    pub fn rename(
        &self,
        from: impl AsRef<OsStr>,
        to_dir: &Self,
        to: impl AsRef<OsStr>,
    ) -> Result<()> {
        component(from.as_ref())?;
        component(to.as_ref())?;
        self.open_file(from.as_ref(), FileAccess::Modify)?;
        renameat(&self.file, from.as_ref(), &to_dir.file, to.as_ref()).map_err(io::Error::from)?;
        Ok(())
    }

    pub fn remove_file(&self, name: impl AsRef<OsStr>) -> Result<()> {
        self.open_file(name.as_ref(), FileAccess::Read)?;
        unlinkat(&self.file, name.as_ref(), UnlinkatFlags::NoRemoveDir).map_err(io::Error::from)?;
        Ok(())
    }

    pub fn remove_dir(&self, name: impl AsRef<OsStr>) -> Result<()> {
        self.open_dir(name.as_ref())?;
        unlinkat(&self.file, name.as_ref(), UnlinkatFlags::RemoveDir).map_err(io::Error::from)?;
        Ok(())
    }

    pub fn sync(&self) -> Result<()> {
        self.file.sync_all()?;
        Ok(())
    }
}

impl AsFd for ConfinedDir {
    fn as_fd(&self) -> BorrowedFd<'_> {
        self.file.as_fd()
    }
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum PublicationPhase {
    Write,
    BeforeLink,
    AfterLink,
    DirectorySync,
}

#[cfg(test)]
thread_local! {
    static PUBLICATION_FAULT: std::cell::Cell<Option<(PublicationPhase, bool)>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
fn publication_fault(phase: PublicationPhase, file: Option<&mut File>, bytes: &[u8]) -> Result<()> {
    let fault = PUBLICATION_FAULT.get();
    if let Some((wanted, exit)) = fault
        && wanted == phase
    {
        PUBLICATION_FAULT.set(None);
        if phase == PublicationPhase::Write {
            file.unwrap().write_all(&bytes[..bytes.len() / 2])?;
        }
        if exit {
            std::process::exit(73);
        }
        return Err(io::Error::other("injected publication failure").into());
    }
    Ok(())
}

#[cfg(all(test, target_os = "linux"))]
mod publication_tests {
    use super::*;
    use sha2::{Digest, Sha256};
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
    use std::sync::{Arc, Barrier};

    struct Fixture {
        root: tempfile::TempDir,
        record: bool,
    }

    impl Fixture {
        fn new(record: bool) -> Self {
            let root = tempfile::tempdir().expect("create publication fixture");
            for name in ["project", "home", "home/projects", "data", "other"] {
                let path = root.path().join(name);
                std::fs::create_dir(&path).expect("create fixture directory");
                std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
                    .expect("make fixture directory private");
            }
            Self { root, record }
        }

        fn final_path(&self) -> std::path::PathBuf {
            final_path(self.root.path(), self.record)
        }

        fn publish(&self, different: bool) -> std::result::Result<(), String> {
            publish(self.root.path(), self.record, different)
        }

        fn expected(&self, different: bool) -> Vec<u8> {
            if self.record {
                format!(
                    "{}\n",
                    self.root
                        .path()
                        .join(if different { "other" } else { "data" })
                        .display()
                )
                .into_bytes()
            } else {
                format!("{}\n", if different { "other" } else { "project" }).into_bytes()
            }
        }
    }

    fn final_path(root: &Path, record: bool) -> std::path::PathBuf {
        if record {
            root.join("home/projects")
                .join(format!("{:x}", Sha256::digest(b"project")))
        } else {
            root.join("project/.orch-project")
        }
    }

    fn publish(root: &Path, record: bool, different: bool) -> std::result::Result<(), String> {
        if record {
            super::super::paths::write_project_record(
                &root.join("home"),
                "project",
                &root.join(if different { "other" } else { "data" }),
            )
            .map_err(|e| e.to_string())
        } else {
            ConfinedDir::open(&root.join("project"))
                .expect("open fixture project")
                .publish_project_pointer(if different { "other" } else { "project" })
                .map_err(|e| e.to_string())
        }
    }

    #[test]
    fn pointer_validation_permissions_and_pinned_directory() {
        let f = Fixture::new(false);
        let dir = ConfinedDir::open(&f.root.path().join("project")).unwrap();
        for invalid in ["", "../escape", "id\n", "id\0", &"a".repeat(64)] {
            assert!(dir.publish_project_pointer(invalid).is_err());
        }
        assert!(!f.final_path().exists());
        std::fs::rename(f.root.path().join("project"), f.root.path().join("pinned")).unwrap();
        std::fs::create_dir(f.root.path().join("project")).unwrap();
        dir.publish_project_pointer("project").unwrap();
        assert!(!f.final_path().exists());
        let published = f.root.path().join("pinned/.orch-project");
        assert_eq!(std::fs::read(&published).unwrap(), b"project\n");
        assert_eq!(std::fs::metadata(&published).unwrap().mode() & 0o777, 0o644);
        assert!(
            dir.publish_file(OsStr::new("../escape"), b"x", Mode::S_IRUSR, |_| Ok(()))
                .is_err()
        );
    }

    #[test]
    fn partial_write_and_prelink_failure_leave_no_entry() {
        for record in [false, true] {
            for phase in [PublicationPhase::Write, PublicationPhase::BeforeLink] {
                let f = Fixture::new(record);
                PUBLICATION_FAULT.set(Some((phase, false)));
                assert!(f.publish(false).is_err());
                assert!(!f.final_path().exists());
                assert_eq!(
                    std::fs::read_dir(f.final_path().parent().unwrap())
                        .unwrap()
                        .count(),
                    0
                );
                f.publish(false).unwrap();
                assert_eq!(std::fs::read(f.final_path()).unwrap(), f.expected(false));
            }
        }
    }

    #[test]
    fn postlink_and_sync_failures_leave_complete_retryable_entry() {
        for record in [false, true] {
            for phase in [PublicationPhase::AfterLink, PublicationPhase::DirectorySync] {
                let f = Fixture::new(record);
                PUBLICATION_FAULT.set(Some((phase, false)));
                assert!(f.publish(false).is_err());
                assert_eq!(std::fs::read(f.final_path()).unwrap(), f.expected(false));
                let inode = std::fs::metadata(f.final_path()).unwrap().ino();
                // Matching retries must execute the directory durability barrier.
                PUBLICATION_FAULT.set(Some((PublicationPhase::DirectorySync, false)));
                assert!(f.publish(false).is_err());
                f.publish(false).unwrap();
                assert_eq!(std::fs::metadata(f.final_path()).unwrap().ino(), inode);
            }
        }
    }

    #[test]
    fn concurrent_matching_and_conflicting_creators() {
        for record in [false, true] {
            for conflicting in [false, true] {
                let f = Fixture::new(record);
                let barrier = Arc::new(Barrier::new(2));
                let results = std::thread::scope(|s| {
                    let handles: Vec<_> = [false, conflicting]
                        .into_iter()
                        .map(|different| {
                            let barrier = barrier.clone();
                            let f = &f;
                            s.spawn(move || {
                                barrier.wait();
                                f.publish(different)
                            })
                        })
                        .collect();
                    handles
                        .into_iter()
                        .map(|h| h.join().unwrap())
                        .collect::<Vec<_>>()
                });
                assert_eq!(
                    results.iter().filter(|r| r.is_ok()).count(),
                    if conflicting { 1 } else { 2 }
                );
                let actual = std::fs::read(f.final_path()).unwrap();
                assert!(actual == f.expected(false) || (conflicting && actual == f.expected(true)));
                assert_eq!(std::fs::metadata(f.final_path()).unwrap().nlink(), 1);
            }
        }
    }

    #[test]
    fn hostile_entries_are_preserved() {
        for record in [false, true] {
            for kind in [
                "symlink",
                "directory",
                "fifo",
                "hardlink",
                "invalid",
                "oversized",
                "conflict",
            ] {
                let f = Fixture::new(record);
                let path = f.final_path();
                let outside = f.root.path().join("outside");
                std::fs::write(&outside, b"outside unchanged").unwrap();
                match kind {
                    "symlink" => symlink(&outside, &path).unwrap(),
                    "directory" => std::fs::create_dir(&path).unwrap(),
                    "fifo" => nix::unistd::mkfifo(&path, Mode::S_IRUSR | Mode::S_IWUSR).unwrap(),
                    "hardlink" => std::fs::hard_link(&outside, &path).unwrap(),
                    "invalid" => std::fs::write(&path, b"invalid\0\n").unwrap(),
                    "oversized" => std::fs::write(&path, vec![b'a'; 4097]).unwrap(),
                    "conflict" => std::fs::write(&path, f.expected(true)).unwrap(),
                    _ => unreachable!(),
                }
                let before = std::fs::symlink_metadata(&path).unwrap();
                let bytes = before.is_file().then(|| std::fs::read(&path).unwrap());
                assert!(f.publish(false).is_err(), "{record}: {kind}");
                let after = std::fs::symlink_metadata(&path).unwrap();
                assert_eq!(
                    (before.ino(), before.mode(), before.nlink(), before.len()),
                    (after.ino(), after.mode(), after.nlink(), after.len())
                );
                if let Some(bytes) = bytes {
                    assert_eq!(std::fs::read(&path).unwrap(), bytes);
                }
                assert_eq!(std::fs::read(&outside).unwrap(), b"outside unchanged");
            }
        }
    }

    #[test]
    fn abrupt_exit_before_and_after_link() {
        for record in [false, true] {
            for after in [false, true] {
                let f = Fixture::new(record);
                let status = std::process::Command::new(std::env::current_exe().unwrap())
                    .env_clear()
                    .env("PUBLICATION_CRASH_ROOT", f.root.path())
                    .env("PUBLICATION_CRASH_RECORD", if record { "1" } else { "0" })
                    .env("PUBLICATION_CRASH_AFTER", if after { "1" } else { "0" })
                    .args([
                        "--exact",
                        "data_dir::confined::publication_tests::crash_child",
                        "--nocapture",
                    ])
                    .status()
                    .unwrap();
                assert_eq!(status.code(), Some(73));
                assert_eq!(f.final_path().exists(), after);
                if after {
                    assert_eq!(std::fs::read(f.final_path()).unwrap(), f.expected(false));
                }
                f.publish(false).unwrap();
                assert_eq!(
                    std::fs::read_dir(f.final_path().parent().unwrap())
                        .unwrap()
                        .count(),
                    1
                );
            }
        }
    }

    #[test]
    fn crash_child() {
        let Some(root) = std::env::var_os("PUBLICATION_CRASH_ROOT") else {
            return;
        };
        let phase = if std::env::var("PUBLICATION_CRASH_AFTER").unwrap() == "1" {
            PublicationPhase::AfterLink
        } else {
            PublicationPhase::BeforeLink
        };
        PUBLICATION_FAULT.set(Some((phase, true)));
        publish(
            Path::new(&root),
            std::env::var("PUBLICATION_CRASH_RECORD").unwrap() == "1",
            false,
        )
        .unwrap();
        panic!("crash injection did not exit");
    }
}
