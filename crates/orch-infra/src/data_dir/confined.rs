//! R102: one component per descriptor-relative operation; never follow a link.
use nix::dir::Dir;
use nix::fcntl::{AtFlags, Flock, FlockArg, OFlag, open, openat, renameat};
use nix::sys::stat::{Mode, SFlag, fchmod, fstat, fstatat, mkdirat};
use nix::unistd::{UnlinkatFlags, unlinkat};
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io::{self, Read, Write};
use std::os::fd::{AsFd, AsRawFd, BorrowedFd, OwnedFd};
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

/// The primary creation failure and the failure to prove durable rollback.
#[derive(Debug, thiserror::Error)]
#[error("{operation}; cleanup of {name:?} failed: {cleanup}")]
pub(crate) struct OwnedDirRollback {
    pub operation: ConfinedError,
    pub cleanup: ConfinedError,
    pub name: OsString,
}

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

/// Resolve an inode already held by this process. The caller keeps the
/// descriptor live until the kernel has resolved its name.
#[cfg(target_os = "linux")]
fn held_descriptor_path(file: &impl AsFd) -> String {
    format!("/proc/self/fd/{}", file.as_fd().as_raw_fd())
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

pub(crate) fn identity_changed(name: &OsStr) -> ConfinedError {
    io::Error::new(
        io::ErrorKind::InvalidData,
        format!("entry identity changed: {name:?}"),
    )
    .into()
}

fn check_identity(name: &OsStr, file: &File, named: &nix::sys::stat::FileStat) -> Result<()> {
    let held = fstat(file).map_err(io::Error::from)?;
    if (held.st_dev, held.st_ino) != (named.st_dev, named.st_ino) {
        return Err(identity_changed(name));
    }
    Ok(())
}

/// Identity captured from a descriptor opened by this attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct EntryIdentity {
    device: nix::libc::dev_t,
    inode: nix::libc::ino_t,
    // An unlinked inode number can be reused by a different entry type.
    kind: SFlag,
}

impl EntryIdentity {
    pub(crate) fn of(file: &impl AsFd) -> Result<Self> {
        Ok(Self::from_stat(fstat(file).map_err(io::Error::from)?))
    }

    fn from_stat(stat: nix::sys::stat::FileStat) -> Self {
        Self {
            device: stat.st_dev,
            inode: stat.st_ino,
            kind: SFlag::from_bits_truncate(stat.st_mode),
        }
    }
}

// Includes the duplicated root descriptor. Ancestors stay open until their
// descendants are removed; reaching this bound fails rather than reopening.
const REMOVAL_DESCRIPTOR_BOUND: usize = 64;

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
enum RemovalEvent {
    BeforeOpen,
    Opened,
    BeforeUnlink,
}

fn validate_claim_stat(
    name: &OsStr,
    parent: &nix::sys::stat::FileStat,
    child: &nix::sys::stat::FileStat,
) -> Result<()> {
    if SFlag::from_bits_truncate(child.st_mode) != SFlag::S_IFDIR {
        return Err(ConfinedError::WrongType(name.to_owned()));
    }
    if child.st_uid != nix::unistd::geteuid().as_raw()
        || child.st_mode & 0o7777 != 0o700
        || child.st_dev != parent.st_dev
    {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            format!("claim requires the effective owner, mode 0700 and parent's device: {name:?}"),
        )
        .into());
    }
    Ok(())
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

    /// The owner's export directory (R80): the links in the path are followed
    /// once, and everything after works from this descriptor. Not for a data
    /// or project path.
    pub(crate) fn open_following(path: &Path) -> io::Result<Self> {
        let fd = open(
            path,
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC | OFlag::O_NOCTTY,
            Mode::empty(),
        )?;
        Ok(Self {
            file: File::from(fd),
        })
    }

    /// The directory above this one; the file system root is above itself. On
    /// Linux the handle only identifies, so a parent without read access opens.
    pub(crate) fn parent_dir(&self) -> io::Result<Self> {
        #[cfg(target_os = "linux")]
        const HOLD: OFlag = OFlag::O_PATH;
        #[cfg(not(target_os = "linux"))]
        const HOLD: OFlag = OFlag::O_RDONLY;
        let fd = openat(
            &self.file,
            "..",
            HOLD | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
            Mode::empty(),
        )?;
        Ok(Self {
            file: File::from(fd),
        })
    }

    /// Whether any entry has this name. A link is not followed.
    pub(crate) fn has_entry(&self, name: &OsStr) -> io::Result<bool> {
        match fstatat(&self.file, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
            Ok(_) => Ok(true),
            Err(nix::errno::Errno::ENOENT) => Ok(false),
            Err(error) => Err(error.into()),
        }
    }

    /// Make an unnamed file here and drop it, which leaves nothing behind.
    pub(crate) fn try_unnamed_file(&self) -> io::Result<()> {
        #[cfg(target_os = "linux")]
        {
            openat(
                &self.file,
                ".",
                OFlag::O_TMPFILE | OFlag::O_RDWR | OFlag::O_CLOEXEC,
                Mode::S_IRUSR | Mode::S_IWUSR,
            )?;
            Ok(())
        }
        #[cfg(not(target_os = "linux"))]
        Err(io::ErrorKind::Unsupported.into())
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
        self.open_dir_if_present(name)?
            .ok_or_else(|| error(name, nix::errno::Errno::ENOENT))
    }

    /// Open one directory without following links. Only a missing name at
    /// open is `Ok(None)`; failures checking the opened descriptor are errors.
    pub fn open_dir_if_present(&self, name: impl AsRef<OsStr>) -> Result<Option<Self>> {
        self.open_dir_if_present_with(
            name.as_ref(),
            #[cfg(test)]
            None,
        )
    }

    fn open_dir_if_present_with(
        &self,
        name: &OsStr,
        #[cfg(test)] metadata_failure: Option<nix::errno::Errno>,
    ) -> Result<Option<Self>> {
        component(name)?;
        let fd = match openat(
            &self.file,
            name,
            OFlag::O_RDONLY
                | OFlag::O_NONBLOCK
                | OFlag::O_NOFOLLOW
                | OFlag::O_CLOEXEC
                | OFlag::O_NOCTTY,
            Mode::empty(),
        ) {
            Ok(fd) => fd,
            Err(nix::errno::Errno::ENOENT) => return Ok(None),
            Err(e) => return Err(error(name, e)),
        };
        let stat = fstat(&fd);
        #[cfg(test)]
        let stat = match metadata_failure {
            Some(e) => Err(e),
            None => stat,
        };
        let stat = stat.map_err(io::Error::from)?;
        if SFlag::from_bits_truncate(stat.st_mode) != SFlag::S_IFDIR {
            return Err(ConfinedError::WrongType(name.to_owned()));
        }
        Ok(Some(Self {
            file: File::from(fd),
        }))
    }

    /// Check that this held parent lists the exact name and that its no-follow
    /// entry is the held child directory. This is an observation, not a lock:
    /// retain the child handle and repeat the check at the operation boundary.
    pub fn check_child_dir(&self, name: impl AsRef<OsStr>, child: &Self) -> Result<()> {
        self.check_child_file(name, &child.file)
    }

    /// Recheck a held child's name and reject an overmount without reopening it.
    pub(crate) fn check_child_dir_no_mount(&self, name: &str, child: &Self) -> Result<()> {
        self.check_child_dir(name, child)?;
        #[cfg(target_os = "linux")]
        super::provenance::check_unmounted_child(&self.file, OsStr::new(name))
            .map_err(ConfinedError::from)?;
        #[cfg(not(target_os = "linux"))]
        return Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "mount-refusing directory check requires Linux mountinfo",
        )
        .into());
        #[cfg(target_os = "linux")]
        Ok(())
    }

    /// Check an exact child against a borrowed directory descriptor, including
    /// after `into_file`. Retain this parent and repeat at the handoff boundary.
    /// A match observes current identity only; it grants no cleanup authority.
    pub fn check_child_file(&self, name: impl AsRef<OsStr>, child: &File) -> Result<()> {
        let name = name.as_ref();
        component(name)?;
        if !self
            .list()?
            .iter()
            .any(|listed| listed.as_bytes() == name.as_bytes())
        {
            return Err(io::Error::new(
                io::ErrorKind::NotFound,
                format!("exact entry not listed: {name:?}"),
            )
            .into());
        }
        let entry =
            fstatat(&self.file, name, AtFlags::AT_SYMLINK_NOFOLLOW).map_err(|e| error(name, e))?;
        let kind = SFlag::from_bits_truncate(entry.st_mode);
        if kind == SFlag::S_IFLNK {
            return Err(ConfinedError::Symlink(name.to_owned()));
        }
        if kind != SFlag::S_IFDIR {
            return Err(ConfinedError::WrongType(name.to_owned()));
        }
        let held = fstat(child).map_err(io::Error::from)?;
        if entry.st_dev != held.st_dev || entry.st_ino != held.st_ino {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("directory entry identity changed: {name:?}"),
            )
            .into());
        }
        Ok(())
    }

    /// Transfer the owned directory descriptor without reopening or duplicating
    /// it. The recipient keeps it alive through process entry; drop closes it.
    /// This does not check its name: call `check_child_dir` at the handoff first.
    pub fn into_file(self) -> File {
        self.file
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

    /// Exclusive private directory creation that keeps custody of the new entry
    /// until the caller holds it, whatever the umask left of its mode. After a
    /// later failure, remove the held directory while empty. If it never
    /// opened, fall back to an empty-only rmdir after the successful mkdir.
    /// The caller keeps this directory's names stable, as for cleanup: a
    /// substitute made before that first look cannot be told apart. Linux only.
    pub(crate) fn create_dir_owned(
        &self,
        name: impl AsRef<OsStr>,
    ) -> Result<(Self, EntryIdentity)> {
        self.create_dir_owned_with(
            name.as_ref(),
            #[cfg(test)]
            &mut |step| {
                if step == OwnedDirStep::Observe && OWNED_DIR_EXIT_AFTER_MKDIR.get() {
                    std::process::exit(73);
                }
                let fault = match step {
                    OwnedDirStep::Remove | OwnedDirStep::RemovalSync => &OWNED_DIR_ROLLBACK_FAULT,
                    _ => &OWNED_DIR_FAULT,
                };
                if fault.get() != Some(step) {
                    return Ok(());
                }
                fault.set(None);
                Err(io::Error::other(format!(
                    "injected directory failure at {step:?}"
                )))
            },
        )
    }

    fn create_dir_owned_with(
        &self,
        name: &OsStr,
        #[cfg(test)] step: &mut dyn FnMut(OwnedDirStep) -> io::Result<()>,
    ) -> Result<(Self, EntryIdentity)> {
        component(name)?;
        #[cfg(not(target_os = "linux"))]
        {
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "owned directory creation requires Linux O_PATH",
            )
            .into())
        }
        #[cfg(target_os = "linux")]
        {
            mkdirat(&self.file, name, Mode::S_IRWXU).map_err(|e| error(name, e))?;
            let mut observed = None;
            let mut opened = None;
            let result = (|| -> Result<(Self, EntryIdentity)> {
                #[cfg(test)]
                step(OwnedDirStep::Observe)?;
                let made = fstatat(&self.file, name, AtFlags::AT_SYMLINK_NOFOLLOW)
                    .map_err(|e| error(name, e))?;
                observed = Some(made);
                #[cfg(test)]
                step(OwnedDirStep::Open)?;
                // O_PATH can hold the inode even under an owner-bit-masking umask.
                let entry = openat(
                    &self.file,
                    name,
                    OFlag::O_PATH | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
                    Mode::empty(),
                )
                .map_err(|e| error(name, e))?;
                let held = fstat(&entry).map_err(io::Error::from)?;
                if (held.st_dev, held.st_ino) != (made.st_dev, made.st_ino)
                    || held.st_uid != nix::unistd::geteuid().as_raw()
                    || SFlag::from_bits_truncate(held.st_mode) != SFlag::S_IFDIR
                {
                    return Err(identity_changed(name));
                }
                let entry = opened.insert(File::from(entry));
                #[cfg(test)]
                step(OwnedDirStep::Chmod)?;
                std::fs::set_permissions(
                    held_descriptor_path(entry),
                    std::os::unix::fs::PermissionsExt::from_mode(0o700),
                )?;
                let dir = self.open_dir(name)?;
                self.check_held_entry(name, entry)?;
                check_identity(name, &dir.file, &held)?;
                #[cfg(test)]
                step(OwnedDirStep::Sync)?;
                dir.sync()?;
                #[cfg(test)]
                step(OwnedDirStep::ParentSync)?;
                self.sync()?;
                Ok((dir, EntryIdentity::from_stat(held)))
            })();
            result.map_err(|failure| {
                let removed = (|| -> Result<()> {
                    if let Some(held) = opened.as_ref() {
                        self.check_held_entry(name, held)?;
                    } else if let Some(made) = observed.as_ref() {
                        let now = fstatat(&self.file, name, AtFlags::AT_SYMLINK_NOFOLLOW)
                            .map_err(|e| error(name, e))?;
                        if (now.st_dev, now.st_ino) != (made.st_dev, made.st_ino) {
                            return Err(identity_changed(name));
                        }
                    }
                    // After mkdir, an unopened directory gets only an empty-only rmdir.
                    #[cfg(test)]
                    step(OwnedDirStep::Remove)?;
                    unlinkat(&self.file, name, UnlinkatFlags::RemoveDir)
                        .map_err(|e| error(name, e))?;
                    #[cfg(test)]
                    step(OwnedDirStep::RemovalSync)?;
                    self.sync()
                })();
                match removed {
                    Ok(()) => failure,
                    Err(cleanup) => io::Error::other(OwnedDirRollback {
                        operation: failure,
                        cleanup,
                        name: name.to_owned(),
                    })
                    .into(),
                }
            })
        }
    }

    /// Compare a fixed or generated name with a held inode without listing its parent.
    pub(crate) fn check_held_entry(&self, name: &OsStr, held: &File) -> Result<()> {
        component(name)?;
        let named =
            fstatat(&self.file, name, AtFlags::AT_SYMLINK_NOFOLLOW).map_err(|e| error(name, e))?;
        check_identity(name, held, &named)
    }

    pub(crate) fn check_held_dir(&self, name: &OsStr, dir: &Self) -> Result<()> {
        self.check_held_entry(name, &dir.file)
    }

    pub(crate) fn check_same_dir(&self, other: &Self) -> Result<()> {
        check_identity(
            OsStr::new("backup root"),
            &self.file,
            &fstat(other).map_err(io::Error::from)?,
        )
    }

    pub(crate) fn identity(&self) -> Result<EntryIdentity> {
        EntryIdentity::of(&self.file)
    }

    fn named_identity(&self, name: &OsStr) -> Result<EntryIdentity> {
        component(name)?;
        let stat =
            fstatat(&self.file, name, AtFlags::AT_SYMLINK_NOFOLLOW).map_err(|e| error(name, e))?;
        Ok(EntryIdentity::from_stat(stat))
    }

    pub(crate) fn check_recorded_entry(&self, name: &OsStr, expected: EntryIdentity) -> Result<()> {
        if self.named_identity(name)? != expected {
            return Err(identity_changed(name));
        }
        Ok(())
    }

    pub(crate) fn open_recorded_dir(&self, name: &OsStr, expected: EntryIdentity) -> Result<Self> {
        self.check_recorded_entry(name, expected)?;
        let dir = self.open_dir(name)?;
        if dir.identity()? != expected {
            return Err(identity_changed(name));
        }
        Ok(dir)
    }

    /// Returns false for an existing substitute. The caller serializes name
    /// changes across identity observation and unlink.
    pub(crate) fn remove_recorded_file(
        &self,
        name: &OsStr,
        expected: EntryIdentity,
    ) -> Result<bool> {
        match self.named_identity(name) {
            Ok(named) if named == expected => {
                unlinkat(&self.file, name, UnlinkatFlags::NoRemoveDir)
                    .map_err(|e| error(name, e))?;
                Ok(true)
            }
            Ok(_) => Ok(false),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(true),
            Err(e) => Err(e),
        }
    }

    pub(crate) fn remove_recorded_dir(&self, name: &OsStr, expected: EntryIdentity) -> Result<()> {
        self.check_recorded_entry(name, expected)?;
        unlinkat(&self.file, name, UnlinkatFlags::RemoveDir).map_err(|e| error(name, e))
    }

    pub(crate) fn remove_held_dir(&self, name: &OsStr, held: &Self) -> Result<()> {
        self.check_held_dir(name, held)?;
        unlinkat(&self.file, name, UnlinkatFlags::RemoveDir).map_err(|e| error(name, e))
    }

    /// Exclusively create a private directory without repairing permissions or
    /// removing an uncertain entry. The umask may restrict the requested 0700;
    /// unsuitable resulting permissions are refused rather than changed.
    ///
    /// The returned handle matches the entry at verification, not necessarily
    /// the inode mkdir created. Success grants no ownership or cleanup authority.
    pub fn create_dir_private(&self, name: impl AsRef<OsStr>) -> Result<Self> {
        self.create_dir_private_with(
            name.as_ref(),
            #[cfg(test)]
            || {},
            #[cfg(test)]
            || {},
        )
    }

    fn create_dir_private_with(
        &self,
        name: &OsStr,
        #[cfg(test)] after_mkdir: impl FnOnce(),
        #[cfg(test)] after_open: impl FnOnce(),
    ) -> Result<Self> {
        component(name)?;
        mkdirat(&self.file, name, Mode::S_IRWXU).map_err(|e| error(name, e))?;
        // Test-only boundaries inject replacements deterministically without
        // changing permissions, following links or deleting entries here.
        #[cfg(test)]
        after_mkdir();
        let dir = self.open_dir(name)?;
        #[cfg(test)]
        after_open();
        self.check_child_file(name, &dir.file)?;
        let stat = fstat(&dir.file).map_err(io::Error::from)?;
        if stat.st_mode & 0o7777 != 0o700 {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                format!("directory permissions are not private 0700: {name:?}"),
            )
            .into());
        }
        Ok(dir)
    }

    /// Open one directory without following links or crossing any mount,
    /// including a bind mount on the same device. No weaker fallback is used.
    /// Existing `open_dir` callers retain their behaviour.
    pub fn open_dir_no_mount(&self, name: impl AsRef<OsStr>) -> Result<Self> {
        self.open_dir_no_mount_with(
            name.as_ref(),
            #[cfg(test)]
            None,
        )
    }

    fn open_dir_no_mount_with(
        &self,
        name: &OsStr,
        #[cfg(test)] failure: Option<nix::errno::Errno>,
    ) -> Result<Self> {
        component(name)?;
        #[cfg(test)]
        if let Some(e) = failure {
            return Err(error(name, e));
        }
        #[cfg(target_os = "linux")]
        {
            use nix::fcntl::{OpenHow, ResolveFlag, openat2};
            let fd = openat2(
                &self.file,
                name,
                OpenHow::new()
                    .flags(
                        OFlag::O_RDONLY
                            | OFlag::O_DIRECTORY
                            | OFlag::O_NONBLOCK
                            | OFlag::O_NOFOLLOW
                            | OFlag::O_CLOEXEC
                            | OFlag::O_NOCTTY,
                    )
                    .resolve(ResolveFlag::RESOLVE_NO_XDEV | ResolveFlag::RESOLVE_NO_SYMLINKS),
            )
            .map_err(|e| error(name, e))?;
            Ok(Self {
                file: File::from(fd),
            })
        }
        #[cfg(not(target_os = "linux"))]
        Err(io::Error::new(
            io::ErrorKind::Unsupported,
            "mount-refusing directory open requires Linux openat2",
        )
        .into())
    }

    /// Exclusively create and claim the empty private directory observed on
    /// reopen (WO1). Only a successful return grants a claim for cleanup,
    /// and it requires this call's own successful mkdir. This does not
    /// establish mkdir provenance: a same-user 0700 substitute can be claimed
    /// (residual 1). The caller should report a failed claim. This helper
    /// performs no cleanup on error, so a post-mkdir failure can leave an
    /// entry in place for disposition and a retry can return `AlreadyExists`.
    pub fn claim_dir_private(&self, name: impl AsRef<OsStr>) -> Result<Self> {
        self.claim_dir_private_with(
            name.as_ref(),
            #[cfg(test)]
            || {},
            #[cfg(test)]
            || {},
            #[cfg(test)]
            || {},
        )
    }

    fn claim_dir_private_with(
        &self,
        name: &OsStr,
        #[cfg(test)] after_mkdir: impl FnOnce(),
        #[cfg(test)] after_observations: impl FnOnce(),
        #[cfg(test)] after_open: impl FnOnce(),
    ) -> Result<Self> {
        component(name)?;
        mkdirat(&self.file, name, Mode::S_IRWXU).map_err(|e| error(name, e))?;
        #[cfg(test)]
        after_mkdir();
        let child = self.open_dir_no_mount(name)?;
        #[cfg(test)]
        after_open();
        self.check_child_file(name, &child.file)?;
        let parent_stat = fstat(&self.file).map_err(io::Error::from)?;
        let child_stat = fstat(&child.file).map_err(io::Error::from)?;
        validate_claim_stat(name, &parent_stat, &child_stat)?;
        if !child.list()?.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::DirectoryNotEmpty,
                format!("claim requires an empty directory: {name:?}"),
            )
            .into());
        }
        #[cfg(test)]
        after_observations();
        self.check_child_file(name, &child.file)?;
        Ok(child)
    }

    /// Empty this held directory, never its own name. Each descent refuses
    /// mounts and links; each unlink is relative to a retained descriptor.
    /// Stops on the first error, leaving partial work. A held descendant moved
    /// elsewhere is still emptied there (residual 4), not confined by ancestry.
    pub fn remove_contents(&self) -> Result<()> {
        self.remove_contents_with(
            REMOVAL_DESCRIPTOR_BOUND,
            #[cfg(test)]
            |_, _, _| Ok(()),
        )
    }

    fn remove_contents_with(
        &self,
        bound: usize,
        #[cfg(test)] mut probe: impl FnMut(RemovalEvent, &Self, &OsStr) -> Result<()>,
    ) -> Result<()> {
        struct Frame {
            dir: ConfinedDir,
            name: OsString,
            names: Vec<OsString>,
        }
        if bound == 0 {
            return Err(io::Error::other("directory descriptor bound reached").into());
        }
        let mut stack = vec![Frame {
            dir: Self {
                file: self.file.try_clone()?,
            },
            name: OsString::new(),
            names: self.list()?,
        }];
        while let Some(frame) = stack.last_mut() {
            if let Some(name) = frame.names.pop() {
                component(&name)?;
                let stat = fstatat(
                    &frame.dir.file,
                    name.as_os_str(),
                    AtFlags::AT_SYMLINK_NOFOLLOW,
                )
                .map_err(|e| error(&name, e))?;
                if SFlag::from_bits_truncate(stat.st_mode) == SFlag::S_IFDIR {
                    // Do not open even one more directory at the bound.
                    if stack.len() >= bound {
                        return Err(io::Error::other("directory descriptor bound reached").into());
                    }
                    // Reborrow after inspecting the stack length.
                    let frame = &stack[stack.len() - 1];
                    #[cfg(test)]
                    probe(RemovalEvent::BeforeOpen, &frame.dir, &name)?;
                    let child = frame.dir.open_dir_no_mount(&name)?;
                    #[cfg(test)]
                    probe(RemovalEvent::Opened, &child, &name)?;
                    let names = child.prepare_removal_child(&name, &stat)?;
                    stack.push(Frame {
                        dir: child,
                        name,
                        names,
                    });
                } else {
                    #[cfg(test)]
                    probe(RemovalEvent::BeforeUnlink, &frame.dir, &name)?;
                    // Unlink the link itself, including hard links and fifos;
                    // never open it for writing or follow a symlink.
                    unlinkat(
                        &frame.dir.file,
                        name.as_os_str(),
                        UnlinkatFlags::NoRemoveDir,
                    )
                    .map_err(|e| error(&name, e))?;
                }
            } else {
                let finished = stack
                    .pop()
                    .ok_or_else(|| io::Error::other("missing removal frame"))?;
                if let Some(parent) = stack.last() {
                    #[cfg(test)]
                    probe(RemovalEvent::BeforeUnlink, &parent.dir, &finished.name)?;
                    // This name removal has the same empty-substitute race as
                    // remove_empty_child (residual 3). ENOTEMPTY stops it.
                    unlinkat(
                        &parent.dir.file,
                        finished.name.as_os_str(),
                        UnlinkatFlags::RemoveDir,
                    )
                    .map_err(|e| error(&finished.name, e))?;
                }
            }
        }
        Ok(())
    }

    fn prepare_removal_child(
        &self,
        name: &OsStr,
        classified: &nix::sys::stat::FileStat,
    ) -> Result<Vec<OsString>> {
        let held = fstat(&self.file).map_err(io::Error::from)?;
        if classified.st_dev != held.st_dev || classified.st_ino != held.st_ino {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                format!("directory entry identity changed: {name:?}"),
            )
            .into());
        }
        if held.st_mode & 0o300 != 0o300 {
            // Never repair by name. An unreadable child fails at open;
            // an opened 0555 child can be emptied.
            fchmod(&self.file, Mode::S_IRWXU).map_err(io::Error::from)?;
        }
        self.list()
    }

    /// Check the exact child, observe its empty listing, then remove an empty
    /// entry at that name. The unlink is not identity-conditional: a substitute
    /// that is empty at the syscall can be removed (residual 3).
    pub fn remove_empty_child(&self, name: impl AsRef<OsStr>, child: &Self) -> Result<()> {
        self.remove_empty_child_with(
            name.as_ref(),
            child,
            #[cfg(test)]
            || {},
        )
    }

    fn remove_empty_child_with(
        &self,
        name: &OsStr,
        child: &Self,
        #[cfg(test)] before_unlink: impl FnOnce(),
    ) -> Result<()> {
        self.check_child_dir(name, child)?;
        if !child.list()?.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::DirectoryNotEmpty,
                format!("directory is not empty: {name:?}"),
            )
            .into());
        }
        #[cfg(test)]
        before_unlink();
        unlinkat(&self.file, name, UnlinkatFlags::RemoveDir).map_err(|e| error(name, e))?;
        Ok(())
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

    /// Obtain length through a checked metadata handle. This avoids taking an
    /// I/O descriptor whose close could drop SQLite's POSIX locks.
    #[cfg(target_os = "linux")]
    pub(crate) fn readable_length_if_present(&self, name: &OsStr) -> Result<Option<u64>> {
        use nix::fcntl::{OpenHow, ResolveFlag, openat2};
        use nix::unistd::{AccessFlags, faccessat};

        component(name)?;
        let fd = match openat2(
            &self.file,
            name,
            OpenHow::new()
                .flags(OFlag::O_PATH | OFlag::O_CLOEXEC)
                .resolve(ResolveFlag::RESOLVE_NO_XDEV | ResolveFlag::RESOLVE_NO_SYMLINKS),
        ) {
            Ok(fd) => fd,
            Err(nix::errno::Errno::ENOENT) => return Ok(None),
            Err(e) => return Err(error(name, e)),
        };
        let stat = fstat(&fd).map_err(io::Error::from)?;
        if SFlag::from_bits_truncate(stat.st_mode) != SFlag::S_IFREG {
            return Err(ConfinedError::WrongType(name.to_owned()));
        }
        faccessat(
            &fd,
            "",
            AccessFlags::R_OK,
            AtFlags::AT_EMPTY_PATH | AtFlags::AT_EACCESS,
        )
        .map_err(io::Error::from)?;
        let len = u64::try_from(stat.st_size)
            .map_err(|e| io::Error::new(io::ErrorKind::InvalidData, e))?;
        Ok(Some(len))
    }

    pub fn open_file(&self, name: impl AsRef<OsStr>, access: FileAccess) -> Result<File> {
        let name = name.as_ref();
        self.open_file_if_present(name, access)?
            .ok_or_else(|| error(name, nix::errno::Errno::ENOENT))
    }

    /// Open the validated inode itself, so replacing the name between the
    /// listing and the data open cannot cause a special file to be opened.
    #[cfg(target_os = "linux")]
    pub(crate) fn open_legacy_file_preserving_atime(&self, name: &OsStr) -> Result<File> {
        component(name)?;
        let held = openat(
            self,
            name,
            OFlag::O_PATH | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .map_err(|e| error(name, e))?;
        let stat = fstat(&held).map_err(io::Error::from)?;
        match SFlag::from_bits_truncate(stat.st_mode) & SFlag::S_IFMT {
            SFlag::S_IFLNK => return Err(ConfinedError::Symlink(name.to_owned())),
            SFlag::S_IFREG => {}
            _ => return Err(ConfinedError::WrongType(name.to_owned())),
        }
        if stat.st_nlink != 1 {
            return Err(ConfinedError::HardLink(name.to_owned()));
        }
        // The kernel resolves this process's live descriptor. No input
        // supplies any part of this name, and held outlives the reopen.
        let path = held_descriptor_path(&held);
        let read = open(
            path.as_str(),
            OFlag::O_RDONLY | OFlag::O_NOATIME | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .map_err(io::Error::from)?;
        Ok(File::from(read))
    }

    /// `open_file`, except that a name the open does not find is `Ok(None)`.
    /// Every failure after the open succeeded is an error, `NotFound` included,
    /// so a caller may take `None`, and nothing else, as the entry's absence.
    pub fn open_file_if_present(
        &self,
        name: impl AsRef<OsStr>,
        access: FileAccess,
    ) -> Result<Option<File>> {
        self.open_file_if_present_with(
            name.as_ref(),
            access,
            #[cfg(test)]
            None,
        )
    }

    fn open_file_if_present_with(
        &self,
        name: &OsStr,
        access: FileAccess,
        #[cfg(test)] metadata_failure: Option<nix::errno::Errno>,
    ) -> Result<Option<File>> {
        component(name)?;
        let mode = if access == FileAccess::Modify {
            OFlag::O_RDWR
        } else {
            OFlag::O_RDONLY
        };
        let fd = match openat(
            &self.file,
            name,
            mode | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC | OFlag::O_NONBLOCK | OFlag::O_NOCTTY,
            Mode::empty(),
        ) {
            Ok(fd) => fd,
            Err(nix::errno::Errno::ENOENT) => return Ok(None),
            Err(e) => return Err(error(name, e)),
        };
        let stat = fstat(&fd);
        #[cfg(test)]
        let stat = match metadata_failure {
            Some(e) => Err(e),
            None => stat,
        };
        let stat = stat.map_err(io::Error::from)?;
        if SFlag::from_bits_truncate(stat.st_mode) != SFlag::S_IFREG {
            return Err(ConfinedError::WrongType(name.to_owned()));
        }
        if access != FileAccess::Read && stat.st_nlink != 1 {
            return Err(ConfinedError::HardLink(name.to_owned()));
        }
        Ok(Some(File::from(fd)))
    }

    /// Open one regular file without following links or crossing any mount,
    /// including a bind mount of a file on the same device. Same type and
    /// hard-link rules as `open_file`; failures of `openat2` itself, including
    /// an unsupported kernel, are returned and no weaker open is tried.
    /// Existing `open_file` callers retain their behaviour.
    pub fn open_file_no_mount(&self, name: impl AsRef<OsStr>, access: FileAccess) -> Result<File> {
        self.open_file_no_mount_with(
            name.as_ref(),
            access,
            #[cfg(test)]
            None,
        )
    }

    fn open_file_no_mount_with(
        &self,
        name: &OsStr,
        access: FileAccess,
        #[cfg(test)] failure: Option<nix::errno::Errno>,
    ) -> Result<File> {
        component(name)?;
        #[cfg(test)]
        if let Some(e) = failure {
            return Err(error(name, e));
        }
        #[cfg(target_os = "linux")]
        {
            use nix::fcntl::{OpenHow, ResolveFlag, openat2};
            let mode = if access == FileAccess::Modify {
                OFlag::O_RDWR
            } else {
                OFlag::O_RDONLY
            };
            let fd = openat2(
                &self.file,
                name,
                OpenHow::new()
                    .flags(
                        mode | OFlag::O_NOFOLLOW
                            | OFlag::O_CLOEXEC
                            | OFlag::O_NONBLOCK
                            | OFlag::O_NOCTTY,
                    )
                    .resolve(ResolveFlag::RESOLVE_NO_XDEV | ResolveFlag::RESOLVE_NO_SYMLINKS),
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
        #[cfg(not(target_os = "linux"))]
        {
            let _ = access;
            Err(io::Error::new(
                io::ErrorKind::Unsupported,
                "mount-refusing file open requires Linux openat2",
            )
            .into())
        }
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
            let staged = self.stage_publication(bytes, mode)?;
            match self.link_publication(&staged, name) {
                Ok(()) => {}
                Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists => {
                    let mut existing = Vec::new();
                    let file = self.open_file(name, FileAccess::Untrusted)?;
                    (&file).take(4097).read_to_end(&mut existing)?;
                    validate_existing(&existing)?;
                    file.sync_all()?;
                }
                Err(e) => return Err(e),
            }
            self.sync_publication(bytes)
        }
    }

    /// Publish a new name exclusively, with no recovery of an existing entry.
    pub(crate) fn publish_new_file(&self, name: &OsStr, bytes: &[u8], mode: Mode) -> Result<File> {
        let staged = self.stage_publication(bytes, mode)?;
        self.link_publication(&staged, name)?;
        self.sync_publication(bytes)?;
        Ok(staged)
    }

    pub(crate) fn stage_publication(&self, bytes: &[u8], mode: Mode) -> Result<File> {
        #[cfg(not(target_os = "linux"))]
        {
            let _ = (bytes, mode);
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
            Ok(staged)
        }
    }

    pub(crate) fn link_publication(&self, staged: &File, name: &OsStr) -> Result<()> {
        component(name)?;
        // /proc/self/fd permits unprivileged linking of our still-open
        // unnamed inode; AT_EMPTY_PATH would require CAP_DAC_READ_SEARCH.
        let source = format!("/proc/self/fd/{}", staged.as_raw_fd());
        nix::unistd::linkat(
            &self.file,
            source.as_str(),
            &self.file,
            name,
            AtFlags::AT_SYMLINK_FOLLOW,
        )
        .map_err(|e| error(name, e))
    }

    pub(crate) fn sync_publication(&self, _bytes: &[u8]) -> Result<()> {
        #[cfg(test)]
        publication_fault(PublicationPhase::AfterLink, None, _bytes)?;
        #[cfg(test)]
        publication_fault(PublicationPhase::DirectorySync, None, _bytes)?;
        self.sync()
    }

    fn create_file_mode(&self, name: &OsStr, mode: Mode) -> Result<File> {
        let file = self.create_held_file(name, mode)?;
        Self::set_file_mode(&file, mode)?;
        Ok(file)
    }

    pub(crate) fn create_held_file(&self, name: &OsStr, mode: Mode) -> Result<File> {
        component(name)?;
        let fd = openat(
            &self.file,
            name,
            OFlag::O_RDWR | OFlag::O_CREAT | OFlag::O_EXCL | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            mode,
        )
        .map_err(|e| error(name, e))?;
        Ok(File::from(fd))
    }

    pub(crate) fn set_file_mode(file: &File, mode: Mode) -> Result<()> {
        fchmod(file, mode).map_err(io::Error::from)?;
        Ok(())
    }

    /// A fresh descriptor-confined stream. Names remain untrusted components.
    pub(crate) fn entries(&self) -> Result<Dir> {
        self.entries_with_flags(OFlag::empty())
    }

    /// Refuse if the held directory cannot be listed without changing atime.
    #[cfg(target_os = "linux")]
    pub(crate) fn entries_preserving_atime(&self) -> Result<Dir> {
        self.entries_with_flags(OFlag::O_NOATIME)
    }

    fn entries_with_flags(&self, flags: OFlag) -> Result<Dir> {
        let fd = openat(
            &self.file,
            ".",
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC | flags,
            Mode::empty(),
        )
        .map_err(io::Error::from)?;
        Dir::from_fd(fd).map_err(|e| io::Error::from(e).into())
    }

    /// Retain this directory identity without resolving a name again.
    pub(crate) fn try_clone(&self) -> io::Result<Self> {
        Ok(Self {
            file: self.file.try_clone()?,
        })
    }

    /// An advisory lock on this directory, on an open description of its own, so
    /// that each holder counts by itself, in this process and in others. The
    /// kernel releases it when its process ends. A refused `Nonblock` request is
    /// an error of kind `WouldBlock`.
    pub(crate) fn lock(&self, how: FlockArg) -> io::Result<Flock<OwnedFd>> {
        let mut fd = openat(
            &self.file,
            ".",
            OFlag::O_RDONLY | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
            Mode::empty(),
        )?;
        loop {
            match Flock::lock(fd, how) {
                Ok(lock) => return Ok(lock),
                Err((held, nix::errno::Errno::EINTR)) => fd = held,
                Err((_, errno)) => return Err(errno.into()),
            }
        }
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

    /// Move one directory, never a link, to a name that nothing has: renameat
    /// would replace an empty directory. The check of the destination is an
    /// observation, so the caller keeps both directories' names stable, as under
    /// the data directory's lock. Neither parent is synced.
    pub(crate) fn rename_dir(
        &self,
        from: impl AsRef<OsStr>,
        to_dir: &Self,
        to: impl AsRef<OsStr>,
    ) -> Result<()> {
        let (from, to) = (from.as_ref(), to.as_ref());
        component(from)?;
        component(to)?;
        self.open_dir(from)?;
        match to_dir.named_identity(to) {
            Ok(_) => return Err(io::Error::from(io::ErrorKind::AlreadyExists).into()),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
        renameat(&self.file, from, &to_dir.file, to).map_err(io::Error::from)?;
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
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum OwnedDirStep {
    Observe,
    Open,
    Chmod,
    Sync,
    ParentSync,
    Remove,
    RemovalSync,
}

#[cfg(test)]
thread_local! {
    pub(crate) static OWNED_DIR_EXIT_AFTER_MKDIR: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
    /// Fails the next `create_dir_owned` at this step after its mkdir.
    pub(crate) static OWNED_DIR_FAULT: std::cell::Cell<Option<OwnedDirStep>> = const { std::cell::Cell::new(None) };
    pub(crate) static OWNED_DIR_ROLLBACK_FAULT: std::cell::Cell<Option<OwnedDirStep>> = const { std::cell::Cell::new(None) };
}

#[cfg(test)]
#[derive(Clone, Copy, PartialEq, Eq)]
pub(crate) enum PublicationPhase {
    Write,
    BeforeLink,
    AfterLink,
    DirectorySync,
}

#[cfg(test)]
thread_local! {
    pub(crate) static PUBLICATION_FAULT: std::cell::Cell<Option<(PublicationPhase, bool)>> = const { std::cell::Cell::new(None) };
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

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::fd::AsRawFd;
    use std::os::unix::fs::{MetadataExt, symlink};

    #[test]
    fn rename_dir_moves_one_directory_and_changes_nothing_when_it_refuses() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::create_dir(outside.path().join("kept")).unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let from = parent.create_dir("from").unwrap();
        let to = parent.create_dir("to").unwrap();
        from.create_dir("tree")
            .unwrap()
            .create_file("leaf")
            .unwrap();
        let moved = std::fs::metadata(root.path().join("from/tree"))
            .unwrap()
            .ino();
        from.rename_dir("tree", &to, "other").unwrap();
        assert!(from.list().unwrap().is_empty());
        assert_eq!(
            std::fs::metadata(root.path().join("to/other"))
                .unwrap()
                .ino(),
            moved
        );
        assert!(root.path().join("to/other/leaf").is_file());

        from.create_file("file").unwrap();
        symlink(outside.path(), root.path().join("from/link")).unwrap();
        from.create_dir("source").unwrap();
        // An empty directory is the destination renameat would replace.
        to.create_dir("empty").unwrap();
        to.create_file("taken").unwrap();
        symlink(outside.path().join("kept"), root.path().join("to/dangling")).unwrap();
        let entries = || {
            let mut found = Vec::new();
            for dir in ["from", "to"] {
                for entry in std::fs::read_dir(root.path().join(dir)).unwrap() {
                    let path = entry.unwrap().path();
                    let ino = std::fs::symlink_metadata(&path).unwrap().ino();
                    found.push((path, ino));
                }
            }
            found.sort();
            found
        };
        let before = entries();
        assert!(matches!(
            from.rename_dir("file", &to, "new"),
            Err(ConfinedError::WrongType(_))
        ));
        assert!(matches!(
            from.rename_dir("link", &to, "new"),
            Err(ConfinedError::Symlink(_) | ConfinedError::WrongType(_))
        ));
        assert!(matches!(
            from.rename_dir("absent", &to, "new"),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound
        ));
        for name in ["empty", "taken", "dangling"] {
            assert!(
                matches!(
                    from.rename_dir("source", &to, name),
                    Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists
                ),
                "{name}"
            );
        }
        for name in ["", ".", "..", "a/b", "a\0b"] {
            for result in [
                from.rename_dir(name, &to, "new"),
                from.rename_dir("source", &to, name),
            ] {
                assert!(
                    matches!(result, Err(ConfinedError::InvalidName(_))),
                    "{name:?}"
                );
            }
        }
        assert_eq!(entries(), before);
        assert!(outside.path().join("kept").is_dir());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_claim_is_exclusive_private_empty_and_checked() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.claim_dir_private("task").unwrap();
        parent.check_child_dir("task", &child).unwrap();
        let stat = fstat(&child.file).unwrap();
        assert_eq!(stat.st_uid, nix::unistd::geteuid().as_raw());
        assert_eq!(stat.st_mode & 0o7777, 0o700);
        assert_eq!(stat.st_dev, fstat(&parent.file).unwrap().st_dev);
        assert!(child.list().unwrap().is_empty());
        let before = snapshot(&root.path().join("task"));
        assert!(parent.claim_dir_private("task").is_err());
        assert_eq!(snapshot(&root.path().join("task")), before);
        parent.remove_empty_child("task", &child).unwrap();
        assert!(parent.list().unwrap().is_empty());
        for name in ["", ".", "..", "a/b", "a\0b"] {
            assert!(matches!(
                parent.claim_dir_private(name),
                Err(ConfinedError::InvalidName(_))
            ));
            assert!(matches!(
                parent.open_dir_no_mount(name),
                Err(ConfinedError::InvalidName(_))
            ));
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_claim_checks_identity_before_observations_too() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("sentinel"), b"untouched").unwrap();
        let before = snapshot(&outside.path().join("sentinel"));
        let parent = ConfinedDir::open(root.path()).unwrap();
        let mut observed = false;
        let result = parent.claim_dir_private_with(
            OsStr::new("task"),
            || {},
            || {
                observed = true;
            },
            || {
                std::fs::rename(root.path().join("task"), root.path().join("saved")).unwrap();
            },
        );
        assert!(result.is_err());
        assert!(
            !observed,
            "a failed initial identity check must stop before the observations"
        );
        assert!(root.path().join("saved").is_dir());
        assert_eq!(snapshot(&outside.path().join("sentinel")), before);
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_claim_observes_substitute_without_claiming_mkdir_origin() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent
            .claim_dir_private_with(
                OsStr::new("task"),
                || {
                    std::fs::rename(root.path().join("task"), root.path().join("saved")).unwrap();
                    parent.create_dir("task").unwrap();
                },
                || {},
                || {},
            )
            .unwrap();
        parent.check_child_dir("task", &child).unwrap();
        assert!(parent.check_child_dir("saved", &child).is_err());
        assert!(root.path().join("saved").is_dir());
        eprintln!("WV1 residual 1: observed same-mode substitute claimed, origin unproven");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_claim_refuses_unsuitable_replacements_without_disposal() {
        use std::os::unix::fs::PermissionsExt;
        for kind in ["mode", "contents", "file", "link"] {
            let root = tempfile::tempdir().unwrap();
            let outside = tempfile::tempdir().unwrap();
            std::fs::write(outside.path().join("sentinel"), b"untouched").unwrap();
            let before = (
                snapshot(outside.path()),
                snapshot(&outside.path().join("sentinel")),
            );
            let parent = ConfinedDir::open(root.path()).unwrap();
            let mut replacement = None;
            let result = parent.claim_dir_private_with(
                OsStr::new("task"),
                || {
                    std::fs::rename(root.path().join("task"), root.path().join("saved")).unwrap();
                    match kind {
                        "link" => symlink(outside.path(), root.path().join("task")).unwrap(),
                        "file" => std::fs::write(root.path().join("task"), b"replacement").unwrap(),
                        _ => {
                            parent.create_dir("task").unwrap();
                            if kind == "mode" {
                                std::fs::set_permissions(
                                    root.path().join("task"),
                                    std::fs::Permissions::from_mode(0o755),
                                )
                                .unwrap();
                            } else {
                                std::fs::write(root.path().join("task/file"), b"replacement")
                                    .unwrap();
                            }
                        }
                    }
                    replacement = Some(snapshot(&root.path().join("task")));
                },
                || {},
                || {},
            );
            assert!(result.is_err(), "{kind}");
            assert_eq!(snapshot(&root.path().join("task")), replacement.unwrap());
            assert_eq!(
                (
                    snapshot(outside.path()),
                    snapshot(&outside.path().join("sentinel"))
                ),
                before
            );
            assert!(root.path().join("saved").is_dir());
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_claim_rechecks_after_observations_and_rejects_foreign_stat() {
        for replace in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let parent = ConfinedDir::open(root.path()).unwrap();
            let result = parent.claim_dir_private_with(
                OsStr::new("task"),
                || {},
                || {
                    std::fs::rename(root.path().join("task"), root.path().join("saved")).unwrap();
                    if replace {
                        parent.create_dir("task").unwrap();
                    }
                },
                || {},
            );
            assert!(result.is_err());
            assert!(root.path().join("saved").is_dir());
        }
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.create_dir("task").unwrap();
        let parent_stat = fstat(&parent.file).unwrap();
        let stat = fstat(&child.file).unwrap();
        let mut foreign = stat;
        foreign.st_uid = stat.st_uid.wrapping_add(1);
        assert!(validate_claim_stat(OsStr::new("task"), &parent_stat, &foreign).is_err());
        foreign = stat;
        foreign.st_dev = stat.st_dev.wrapping_add(1);
        assert!(validate_claim_stat(OsStr::new("task"), &parent_stat, &foreign).is_err());
        eprintln!("WV3 injected foreign uid and device; native foreign owner not attempted");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_no_mount_open_fails_closed_for_every_error() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        parent.create_dir("task").unwrap();
        let before = snapshot(&root.path().join("task"));
        for errno in [
            nix::errno::Errno::EXDEV,
            nix::errno::Errno::ENOSYS,
            nix::errno::Errno::EINVAL,
            nix::errno::Errno::EACCES,
        ] {
            assert!(
                matches!(parent.open_dir_no_mount_with(OsStr::new("task"), Some(errno)),
                Err(ConfinedError::Io(e)) if e.raw_os_error() == Some(errno as i32))
            );
        }
        assert_eq!(snapshot(&root.path().join("task")), before);
        parent.open_dir_no_mount("task").unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_contents_remove_links_fifo_and_read_only_child() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let sentinel = outside.path().join("sentinel");
        std::fs::write(&sentinel, b"outside").unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.claim_dir_private("task").unwrap();
        symlink(outside.path(), root.path().join("task/link")).unwrap();
        std::fs::hard_link(&sentinel, root.path().join("task/hard")).unwrap();
        nix::unistd::mkfifo(&root.path().join("task/fifo"), Mode::S_IRUSR).unwrap();
        child
            .create_dir("readonly")
            .unwrap()
            .create_file("file")
            .unwrap();
        std::fs::set_permissions(
            root.path().join("task/readonly"),
            std::fs::Permissions::from_mode(0o555),
        )
        .unwrap();
        let before = snapshot(&sentinel);
        let link_count = std::fs::metadata(&sentinel).unwrap().nlink();
        let outside_before = snapshot(outside.path());
        child.remove_contents().unwrap();
        assert!(child.list().unwrap().is_empty());
        parent.check_child_dir("task", &child).unwrap();
        let after = snapshot(&sentinel);
        assert_eq!(after.0, before.0);
        assert_eq!(after.1[2], before.1[2]);
        assert_ne!(&after.1[6..], &before.1[6..]);
        assert_eq!(
            std::fs::metadata(&sentinel).unwrap().nlink(),
            link_count - 1
        );
        assert_eq!(snapshot(outside.path()), outside_before);
        eprintln!(
            "WV12 only hard-linked sentinel nlink and ctime changed; bytes and mode preserved"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_empty_removal_refuses_nonempty_and_reports_substitution_residual() {
        for nonempty in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let parent = ConfinedDir::open(root.path()).unwrap();
            let child = parent.claim_dir_private("task").unwrap();
            let result = parent.remove_empty_child_with(OsStr::new("task"), &child, || {
                std::fs::rename(root.path().join("task"), root.path().join("saved")).unwrap();
                parent.create_dir("task").unwrap();
                if nonempty {
                    std::fs::write(root.path().join("task/keep"), b"keep").unwrap();
                }
            });
            if nonempty {
                assert!(result.is_err());
                assert_eq!(
                    std::fs::read(root.path().join("task/keep")).unwrap(),
                    b"keep"
                );
            } else {
                result.unwrap();
                assert!(!root.path().join("task").exists());
                eprintln!("WV14 residual 3: empty substitute removed, held inode remains at saved");
            }
            assert!(root.path().join("saved").is_dir());
        }
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.claim_dir_private("task").unwrap();
        child.create_file("keep").unwrap();
        let before = snapshot(&root.path().join("task"));
        assert!(parent.remove_empty_child("task", &child).is_err());
        assert_eq!(snapshot(&root.path().join("task")), before);
        assert!(parent.remove_empty_child("other", &child).is_err());
    }

    #[test]
    fn workspace_contents_refuses_mismatched_child_identity_without_changing_it() {
        let root = tempfile::tempdir().unwrap();
        let sentinel = root.path().join("sentinel");
        std::fs::write(&sentinel, b"keep").unwrap();
        let child = ConfinedDir::open(root.path()).unwrap();

        let mut other_device = fstat(&child.file).unwrap();
        other_device.st_dev ^= 1;
        let mut other_inode = fstat(&child.file).unwrap();
        other_inode.st_ino ^= 1;
        for classified in [other_device, other_inode] {
            fchmod(&child.file, Mode::from_bits_truncate(0o555)).unwrap();
            let result = child.prepare_removal_child(OsStr::new("child"), &classified);
            let mode = fstat(&child.file).unwrap().st_mode & 0o7777;
            let bytes = std::fs::read(&sentinel).unwrap();
            // Restore write access for TempDir cleanup before asserting.
            fchmod(&child.file, Mode::S_IRWXU).unwrap();

            assert!(matches!(
                result,
                Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::InvalidData
            ));
            assert_eq!(mode, 0o555);
            assert_eq!(bytes, b"keep");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_contents_bound_and_injected_failure_stop_without_reopening() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.claim_dir_private("task").unwrap();
        child
            .create_dir("a")
            .unwrap()
            .create_dir("b")
            .unwrap()
            .create_file("keep")
            .unwrap();
        assert!(child.remove_contents_with(2, |_, _, _| Ok(())).is_err());
        assert!(root.path().join("task/a/b/keep").exists());
        let mut calls = 0;
        assert!(
            child
                .remove_contents_with(64, |event, _, _| {
                    if event == RemovalEvent::BeforeOpen {
                        calls += 1;
                        return Err(
                            io::Error::from_raw_os_error(nix::errno::Errno::EXDEV as i32).into(),
                        );
                    }
                    Ok(())
                })
                .is_err()
        );
        assert_eq!(calls, 1);
        assert!(root.path().join("task/a/b/keep").exists());
        child.remove_contents().unwrap();
        assert!(child.list().unwrap().is_empty());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_contents_hold_moved_descendant_and_preserve_independent_sentinel() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("sentinel"), b"untouched").unwrap();
        let before = snapshot(&outside.path().join("sentinel"));
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.claim_dir_private("task").unwrap();
        child
            .create_dir("a")
            .unwrap()
            .create_file("removed")
            .unwrap();
        let mut moved = false;
        let result = child.remove_contents_with(64, |event, _, name| {
            if event == RemovalEvent::Opened && name == "a" && !moved {
                std::fs::rename(root.path().join("task/a"), outside.path().join("moved")).unwrap();
                moved = true;
            }
            Ok(())
        });
        assert!(result.is_err()); // name loss stops the later unlink
        assert!(moved);
        assert!(
            std::fs::read_dir(outside.path().join("moved"))
                .unwrap()
                .next()
                .is_none()
        );
        assert_eq!(snapshot(&outside.path().join("sentinel")), before);
        eprintln!(
            "WV25 residual 4: held descendant emptied after move outside; independent sentinel unchanged"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_no_mount_file_open_returns_only_exact_regular_files() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        std::fs::write(root.path().join("leaf"), b"leaf bytes").unwrap();
        std::fs::write(root.path().join("original"), b"leaf bytes").unwrap();
        std::fs::write(outside.path().join("target"), b"outside").unwrap();
        symlink(outside.path().join("target"), root.path().join("link")).unwrap();
        std::fs::hard_link(root.path().join("original"), root.path().join("twin")).unwrap();
        std::fs::create_dir(root.path().join("dir")).unwrap();
        nix::unistd::mkfifo(&root.path().join("fifo"), Mode::S_IRUSR | Mode::S_IWUSR).unwrap();
        let before = snapshot(&root.path().join("leaf"));
        let mut bytes = Vec::new();
        parent
            .open_file_no_mount("leaf", FileAccess::Untrusted)
            .unwrap()
            .read_to_end(&mut bytes)
            .unwrap();
        assert_eq!(bytes, b"leaf bytes");
        assert!(matches!(
            parent.open_file_no_mount("link", FileAccess::Untrusted),
            Err(ConfinedError::Symlink(_))
        ));
        for name in ["dir", "fifo"] {
            assert!(
                matches!(
                    parent.open_file_no_mount(name, FileAccess::Untrusted),
                    Err(ConfinedError::WrongType(_))
                ),
                "{name}"
            );
        }
        assert!(matches!(
            parent.open_file_no_mount("absent", FileAccess::Untrusted),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound
        ));
        assert!(matches!(
            parent.open_file_no_mount("a/b", FileAccess::Untrusted),
            Err(ConfinedError::InvalidName(_))
        ));
        // The hard-link rule is the inherited one: refused unless Read.
        assert!(matches!(
            parent.open_file_no_mount("twin", FileAccess::Untrusted),
            Err(ConfinedError::HardLink(_))
        ));
        parent.open_file_no_mount("twin", FileAccess::Read).unwrap();
        assert_eq!(snapshot(&root.path().join("leaf")).0, before.0);
        assert_eq!(
            std::fs::read(outside.path().join("target")).unwrap(),
            b"outside"
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_no_mount_file_open_fails_closed_for_every_error() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        std::fs::write(root.path().join("leaf"), b"leaf bytes").unwrap();
        let before = snapshot(&root.path().join("leaf"));
        for errno in [
            nix::errno::Errno::EXDEV,
            nix::errno::Errno::ENOSYS,
            nix::errno::Errno::EINVAL,
            nix::errno::Errno::EACCES,
            nix::errno::Errno::EOPNOTSUPP,
        ] {
            assert!(
                matches!(
                    parent.open_file_no_mount_with(
                        OsStr::new("leaf"),
                        FileAccess::Untrusted,
                        Some(errno)
                    ),
                    Err(ConfinedError::Io(e)) if e.raw_os_error() == Some(errno as i32)
                ),
                "{errno}"
            );
        }
        assert_eq!(snapshot(&root.path().join("leaf")), before);
        parent
            .open_file_no_mount("leaf", FileAccess::Untrusted)
            .unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    #[ignore = "requires a private synthetic bind-mount fixture in a user/mount namespace"]
    fn workspace_native_bind_mounts_are_refused_before_descent() {
        let root =
            std::env::var_os("ORCH_TEST_CONFINED_MOUNT_ROOT").expect("synthetic fixture root");
        let parent = ConfinedDir::open(Path::new(&root)).unwrap();
        let outside = Path::new(&root).join("source/sentinel");
        let before = snapshot(&outside);
        for name in ["mounted", ".orchestry", "workspaces", ".git", "admin"] {
            // Native bind mounts retain the same device; a dev-only check
            // would accept all five and is not WO7's mechanism.
            let child = parent.open_dir(name).unwrap();
            assert_eq!(
                fstat(&child.file).unwrap().st_dev,
                fstat(&parent.file).unwrap().st_dev
            );
            assert!(
                matches!(parent.open_dir_no_mount(name), Err(ConfinedError::Io(e))
                if e.raw_os_error() == Some(nix::errno::Errno::EXDEV as i32))
            );
        }
        assert!(parent.remove_contents().is_err());
        assert_eq!(snapshot(&outside), before);
        eprintln!(
            "WV20 native same-device bind mounts refused, including prefix and administrative entries; sentinel unchanged"
        );
    }

    #[test]
    fn optional_open_reports_only_a_missing_name_as_absent() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        assert!(matches!(
            parent.open_file_if_present("leaf", FileAccess::Untrusted),
            Ok(None)
        ));
        // Callers of `open_file` still get the operating system's error.
        assert!(matches!(
            parent.open_file("leaf", FileAccess::Untrusted),
            Err(ConfinedError::Io(e)) if e.raw_os_error() == Some(nix::errno::Errno::ENOENT as i32)
        ));

        std::fs::write(root.path().join("leaf"), b"leaf bytes").unwrap();
        let mut bytes = Vec::new();
        parent
            .open_file_if_present("leaf", FileAccess::Untrusted)
            .unwrap()
            .unwrap()
            .read_to_end(&mut bytes)
            .unwrap();
        assert_eq!(bytes, b"leaf bytes");

        symlink("nowhere", root.path().join("link")).unwrap();
        assert!(matches!(
            parent.open_file_if_present("link", FileAccess::Untrusted),
            Err(ConfinedError::Symlink(_))
        ));
        std::fs::create_dir(root.path().join("dir")).unwrap();
        assert!(matches!(
            parent.open_file_if_present("dir", FileAccess::Untrusted),
            Err(ConfinedError::WrongType(_))
        ));
        std::fs::hard_link(root.path().join("leaf"), root.path().join("twin")).unwrap();
        assert!(matches!(
            parent.open_file_if_present("twin", FileAccess::Untrusted),
            Err(ConfinedError::HardLink(_))
        ));
        assert!(matches!(
            parent.open_file_if_present("a/b", FileAccess::Untrusted),
            Err(ConfinedError::InvalidName(_))
        ));
    }

    #[test]
    fn optional_open_keeps_a_metadata_failure_after_the_open_as_an_error() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        std::fs::write(root.path().join("leaf"), b"leaf bytes").unwrap();
        for errno in [
            nix::errno::Errno::ENOENT,
            nix::errno::Errno::EACCES,
            nix::errno::Errno::EIO,
            nix::errno::Errno::ESTALE,
        ] {
            let failed = parent.open_file_if_present_with(
                OsStr::new("leaf"),
                FileAccess::Untrusted,
                Some(errno),
            );
            assert!(
                matches!(&failed, Err(ConfinedError::Io(e)) if e.raw_os_error() == Some(errno as i32)),
                "{errno}: {failed:?}"
            );
        }
        // The injected failure sits after the open: a missing name never reaches it.
        assert!(matches!(
            parent.open_file_if_present_with(
                OsStr::new("absent"),
                FileAccess::Untrusted,
                Some(nix::errno::Errno::EIO)
            ),
            Ok(None)
        ));
    }

    #[test]
    fn optional_directory_open_distinguishes_missing_name_from_metadata_failure() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        std::fs::create_dir(root.path().join("child")).unwrap();
        let fault = Some(nix::errno::Errno::ENOENT);
        assert!(matches!(
            parent.open_dir_if_present_with(OsStr::new("absent"), fault),
            Ok(None)
        ));
        assert!(matches!(
            parent.open_dir("absent"),
            Err(ConfinedError::Io(e)) if e.raw_os_error() == Some(nix::errno::Errno::ENOENT as i32)
        ));
        assert!(matches!(
            parent.open_dir_if_present_with(OsStr::new("child"), fault),
            Err(ConfinedError::Io(e)) if e.raw_os_error() == Some(nix::errno::Errno::ENOENT as i32)
        ));
        assert!(parent.open_dir_if_present("child").unwrap().is_some());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_unreadable_child_is_not_repaired_by_name() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.claim_dir_private("task").unwrap();
        child
            .create_dir("unreadable")
            .unwrap()
            .create_file("keep")
            .unwrap();
        let path = root.path().join("task/unreadable");
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        let before = snapshot(&path);
        let result = child.remove_contents();
        let after = snapshot(&path);
        // Restore the fixture for TempDir, after observing the operation.
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
        assert!(
            matches!(result, Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::PermissionDenied)
        );
        assert_eq!(after, before);
        assert!(path.join("keep").exists());
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_removal_judges_a_swap_after_listing_without_following_links() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("sentinel"), b"outside").unwrap();
        let before = (
            snapshot(outside.path()),
            snapshot(&outside.path().join("sentinel")),
        );
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.claim_dir_private("task").unwrap();
        child
            .create_dir("swap")
            .unwrap()
            .create_file("keep")
            .unwrap();
        let result = child.remove_contents_with(64, |event, _, name| {
            if event == RemovalEvent::BeforeOpen && name == "swap" {
                std::fs::rename(root.path().join("task/swap"), root.path().join("saved")).unwrap();
                symlink(outside.path(), root.path().join("task/swap")).unwrap();
            }
            Ok(())
        });
        assert!(result.is_err());
        assert!(root.path().join("saved/keep").exists());
        assert!(
            std::fs::symlink_metadata(root.path().join("task/swap"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
        assert_eq!(
            (
                snapshot(outside.path()),
                snapshot(&outside.path().join("sentinel"))
            ),
            before
        );
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn workspace_removal_reports_partial_failure_and_stops_at_first_error() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        std::fs::write(outside.path().join("sentinel"), b"outside").unwrap();
        let before = snapshot(&outside.path().join("sentinel"));
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.claim_dir_private("task").unwrap();
        for name in ["a", "b", "c"] {
            child.create_file(name).unwrap();
        }
        let result = child.remove_contents_with(64, |event, _, name| {
            if event == RemovalEvent::BeforeUnlink && name == "b" {
                return Err(io::Error::from_raw_os_error(nix::errno::Errno::EIO as i32).into());
            }
            Ok(())
        });
        assert!(
            matches!(result, Err(ConfinedError::Io(e)) if e.raw_os_error() == Some(nix::errno::Errno::EIO as i32))
        );
        // list is sorted, and this iterative traversal consumes its last name.
        assert!(!root.path().join("task/c").exists());
        assert!(root.path().join("task/b").exists());
        assert!(root.path().join("task/a").exists());
        assert_eq!(snapshot(&outside.path().join("sentinel")), before);
        eprintln!(
            "WV16 helper stops after partial contents removal; no workspace phase is run here"
        );
    }

    // These tests catch descriptor reopening, identity-check bypasses, chmod of
    // a replacement, and deletion on an uncertain creation result.
    #[test]
    fn borrowed_file_check_retains_the_handed_off_descriptor() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.create_dir("Task").unwrap().into_file();
        let fd = child.as_raw_fd();
        parent.check_child_file("Task", &child).unwrap();
        assert_eq!(child.as_raw_fd(), fd);
        for name in ["task", "missing"] {
            assert!(matches!(parent.check_child_file(name, &child),
                Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound));
        }
        for name in ["", ".", "..", "a/b", "a\0b"] {
            assert!(matches!(
                parent.check_child_file(name, &child),
                Err(ConfinedError::InvalidName(_))
            ));
        }
        std::fs::rename(root.path().join("Task"), root.path().join("saved")).unwrap();
        assert!(matches!(parent.check_child_file("Task", &child),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound));
        let replacement = parent.create_dir("Task").unwrap().into_file();
        assert!(matches!(parent.check_child_file("Task", &child),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::InvalidData));
        parent.check_child_file("Task", &replacement).unwrap();
        parent.check_child_file("saved", &child).unwrap();
        std::fs::remove_dir(root.path().join("Task")).unwrap();
        std::fs::write(root.path().join("Task"), b"file").unwrap();
        assert!(matches!(
            parent.check_child_file("Task", &child),
            Err(ConfinedError::WrongType(_))
        ));
        let regular = File::open(root.path().join("Task")).unwrap();
        assert!(matches!(parent.check_child_file("saved", &regular),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::InvalidData));
        std::fs::remove_file(root.path().join("Task")).unwrap();
        symlink(root.path().join("saved"), root.path().join("Task")).unwrap();
        assert!(matches!(
            parent.check_child_file("Task", &child),
            Err(ConfinedError::Symlink(_))
        ));
    }

    // Snapshot after fixture setup and before the operation under test; reading
    // contents may change atime, so it is deliberately excluded.
    fn snapshot(path: &Path) -> (Vec<u8>, [u64; 8]) {
        let m = std::fs::metadata(path).unwrap();
        let bytes = if m.is_file() {
            std::fs::read(path).unwrap()
        } else {
            Vec::new()
        };
        eprintln!(
            "snapshot {path:?}: bytes={bytes:?}, dev={}, ino={}, mode={:o}, size={}, mtime={}.{}, ctime={}.{}",
            m.dev(),
            m.ino(),
            m.mode(),
            m.len(),
            m.mtime(),
            m.mtime_nsec(),
            m.ctime(),
            m.ctime_nsec()
        );
        (
            bytes,
            [
                m.dev(),
                m.ino(),
                u64::from(m.mode()),
                m.len(),
                m.mtime() as u64,
                m.mtime_nsec() as u64,
                m.ctime() as u64,
                m.ctime_nsec() as u64,
            ],
        )
    }

    #[test]
    fn private_creation_is_exclusive_and_hands_off_a_checked_file() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.create_dir_private("task").unwrap().into_file();
        assert_eq!(child.metadata().unwrap().mode() & 0o7777, 0o700);
        parent.check_child_file("task", &child).unwrap();
        let before = snapshot(&root.path().join("task"));
        assert!(matches!(parent.create_dir_private("task"),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists));
        assert_eq!(snapshot(&root.path().join("task")), before);
        for name in ["", ".", "..", "a/b", "a\0b"] {
            assert!(matches!(
                parent.create_dir_private(name),
                Err(ConfinedError::InvalidName(_))
            ));
        }
    }

    #[test]
    fn private_creation_preserves_exclusive_errors_for_links_and_files() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let canary = outside.path().join("canary");
        std::fs::write(&canary, b"untouched").unwrap();
        std::fs::write(root.path().join("file"), b"existing").unwrap();
        symlink(outside.path(), root.path().join("link")).unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let before = (
            snapshot(outside.path()),
            snapshot(&canary),
            snapshot(&root.path().join("file")),
        );
        for name in ["link", "file"] {
            assert!(matches!(parent.create_dir_private(name),
                Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists));
        }
        assert_eq!(
            (
                snapshot(outside.path()),
                snapshot(&canary),
                snapshot(&root.path().join("file"))
            ),
            before
        );
        assert!(
            std::fs::symlink_metadata(root.path().join("link"))
                .unwrap()
                .file_type()
                .is_symlink()
        );
    }

    #[test]
    fn private_creation_refuses_restricted_permissions_without_repair() {
        use std::os::unix::fs::PermissionsExt;
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let mut before = None;
        let result = parent.create_dir_private_with(
            OsStr::new("task"),
            || {
                // Synthetic resulting mode, without changing the process-wide umask.
                std::fs::set_permissions(
                    root.path().join("task"),
                    std::fs::Permissions::from_mode(0o500),
                )
                .unwrap();
                before = Some(snapshot(&root.path().join("task")));
            },
            || {},
        );
        assert!(
            matches!(result, Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::PermissionDenied)
        );
        assert_eq!(snapshot(&root.path().join("task")), before.unwrap());
    }

    #[test]
    fn private_creation_refuses_replacements_without_mutation() {
        use std::os::unix::fs::PermissionsExt;
        for replacement in ["link", "file", "directory"] {
            let root = tempfile::tempdir().unwrap();
            let outside = tempfile::tempdir().unwrap();
            let canary = outside.path().join("canary");
            std::fs::write(&canary, b"outside canary").unwrap();
            let parent = ConfinedDir::open(root.path()).unwrap();
            let mut before = None;
            let result = parent.create_dir_private_with(
                OsStr::new("task"),
                || {
                    std::fs::rename(root.path().join("task"), root.path().join("saved")).unwrap();
                    match replacement {
                        "link" => symlink(outside.path(), root.path().join("task")).unwrap(),
                        "file" => std::fs::write(root.path().join("task"), b"replacement").unwrap(),
                        _ => {
                            std::fs::create_dir(root.path().join("task")).unwrap();
                            std::fs::set_permissions(
                                root.path().join("task"),
                                std::fs::Permissions::from_mode(0o755),
                            )
                            .unwrap();
                        }
                    }
                    before = Some((
                        snapshot(outside.path()),
                        snapshot(&canary),
                        snapshot(&root.path().join("task")),
                    ));
                },
                || {},
            );
            assert!(match replacement {
                "link" => matches!(result, Err(ConfinedError::Symlink(_))),
                "file" => matches!(result, Err(ConfinedError::WrongType(_))),
                _ =>
                    matches!(result, Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::PermissionDenied),
            });
            let before = before.unwrap();
            assert_eq!(
                (
                    snapshot(outside.path()),
                    snapshot(&canary),
                    snapshot(&root.path().join("task"))
                ),
                before
            );
            assert!(root.path().join("saved").is_dir());
        }
    }

    #[test]
    fn private_creation_refuses_entry_loss_and_identity_change_after_open() {
        for replace in [false, true] {
            let root = tempfile::tempdir().unwrap();
            let parent = ConfinedDir::open(root.path()).unwrap();
            let mut before = None;
            let result = parent.create_dir_private_with(
                OsStr::new("task"),
                || {},
                || {
                    std::fs::rename(root.path().join("task"), root.path().join("saved")).unwrap();
                    if replace {
                        std::fs::create_dir(root.path().join("task")).unwrap();
                        before = Some(snapshot(&root.path().join("task")));
                    }
                },
            );
            assert!(matches!(result, Err(ConfinedError::Io(e)) if e.kind() ==
                if replace { io::ErrorKind::InvalidData } else { io::ErrorKind::NotFound }));
            assert!(root.path().join("saved").is_dir());
            if let Some(before) = before {
                assert_eq!(snapshot(&root.path().join("task")), before);
            }
        }
    }

    #[test]
    fn private_creation_does_not_claim_mkdir_provenance() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        // A private replacement before open is indistinguishable from the
        // mkdir result. Success proves current identity only, never ownership.
        let child = parent
            .create_dir_private_with(
                OsStr::new("task"),
                || {
                    std::fs::rename(root.path().join("task"), root.path().join("saved")).unwrap();
                    parent.create_dir("task").unwrap();
                },
                || {},
            )
            .unwrap();
        parent.check_child_dir("task", &child).unwrap();
        assert!(matches!(parent.check_child_dir("saved", &child),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::InvalidData));
        assert!(root.path().join("saved").is_dir());
    }

    #[test]
    fn exact_child_check_accepts_only_the_opened_directory() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.create_dir("task").unwrap();
        parent.check_child_dir("task", &child).unwrap();
        let other = parent.create_dir("other").unwrap();
        assert!(matches!(
            parent.check_child_dir("task", &other),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::InvalidData
        ));
        assert!(matches!(
            parent.check_child_dir("task", &parent),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::InvalidData
        ));
    }

    #[test]
    fn exact_child_check_refuses_absent_and_wrong_spelling() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.create_dir("Task").unwrap();
        for name in ["task", "absent"] {
            assert!(matches!(
                parent.check_child_dir(name, &child),
                Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound
            ));
        }
        assert_eq!(parent.list().unwrap(), [OsString::from("Task")]);
    }

    #[test]
    fn exact_child_check_compares_non_utf8_names_without_conversion() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let name = OsStr::from_bytes(b"task_\xff");
        let child = parent.create_dir(name).unwrap();
        parent.check_child_dir(name, &child).unwrap();
        assert!(matches!(
            parent.check_child_dir("task_�", &child),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound
        ));
    }

    #[test]
    fn exact_child_check_refuses_replacement_and_name_loss() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.create_dir("task").unwrap();
        std::fs::rename(root.path().join("task"), root.path().join("saved")).unwrap();
        assert!(matches!(
            parent.check_child_dir("task", &child),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound
        ));
        let replacement = parent.create_dir("task").unwrap();
        assert!(matches!(
            parent.check_child_dir("task", &child),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::InvalidData
        ));
        parent.check_child_dir("task", &replacement).unwrap();
        parent.check_child_dir("saved", &child).unwrap();
    }

    #[test]
    fn exact_child_check_refuses_links_and_non_directories_without_changing_canary() {
        let root = tempfile::tempdir().unwrap();
        let outside = tempfile::tempdir().unwrap();
        let canary = outside.path().join("canary");
        std::fs::write(&canary, b"untouched").unwrap();
        let before = std::fs::metadata(&canary).unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.create_dir("task").unwrap();
        std::fs::rename(root.path().join("task"), root.path().join("saved")).unwrap();
        symlink(outside.path(), root.path().join("task")).unwrap();
        assert!(matches!(
            parent.check_child_dir("task", &child),
            Err(ConfinedError::Symlink(_))
        ));
        assert!(matches!(
            parent.open_dir("task"),
            Err(ConfinedError::Symlink(_))
        ));
        std::fs::remove_file(root.path().join("task")).unwrap();
        std::fs::write(root.path().join("task"), b"file").unwrap();
        assert!(matches!(
            parent.check_child_dir("task", &child),
            Err(ConfinedError::WrongType(_))
        ));
        let after = std::fs::metadata(&canary).unwrap();
        assert_eq!(
            (
                before.dev(),
                before.ino(),
                before.mode(),
                before.len(),
                before.mtime(),
                before.mtime_nsec(),
                before.ctime(),
                before.ctime_nsec()
            ),
            (
                after.dev(),
                after.ino(),
                after.mode(),
                after.len(),
                after.mtime(),
                after.mtime_nsec(),
                after.ctime(),
                after.ctime_nsec()
            )
        );
        assert_eq!(std::fs::read(canary).unwrap(), b"untouched");
    }

    #[test]
    fn exact_child_check_rejects_non_components() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        for name in ["", ".", "..", "a/b", "a\0b", "/task"] {
            assert!(matches!(
                parent.check_child_dir(name, &parent),
                Err(ConfinedError::InvalidName(_))
            ));
        }
    }

    #[test]
    fn exact_child_check_uses_the_held_parent_after_rename() {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("parent");
        std::fs::create_dir(&path).unwrap();
        let parent = ConfinedDir::open(&path).unwrap();
        let child = parent.create_dir("task").unwrap();
        std::fs::rename(&path, root.path().join("moved")).unwrap();
        std::fs::create_dir(&path).unwrap();
        std::fs::create_dir(path.join("task")).unwrap();
        parent.check_child_dir("task", &child).unwrap();
        assert!(matches!(
            ConfinedDir::open(&path)
                .unwrap()
                .check_child_dir("task", &child),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::InvalidData
        ));
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn owned_directory_handoff_retains_identity_and_closes_on_drop() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let child = parent.create_dir("task").unwrap();
        parent.check_child_dir("task", &child).unwrap();
        let fd = child.as_fd().as_raw_fd();
        let held = child.into_file();
        assert_eq!(held.as_raw_fd(), fd);
        let stat = held.metadata().unwrap();
        std::fs::rename(root.path().join("task"), root.path().join("saved")).unwrap();
        std::fs::create_dir(root.path().join("task")).unwrap();
        drop(parent);
        let still_held = held.metadata().unwrap();
        assert_eq!(
            (stat.dev(), stat.ino()),
            (still_held.dev(), still_held.ino())
        );
        let flags = nix::fcntl::fcntl(&held, nix::fcntl::FcntlArg::F_GETFD).unwrap();
        assert!(
            nix::fcntl::FdFlag::from_bits_truncate(flags).contains(nix::fcntl::FdFlag::FD_CLOEXEC)
        );
        // A separate open description cannot take this fixture-local lock
        // until the transferred descriptor closes. No process-table probe or
        // raw descriptor operation is needed to observe its lifetime.
        held.try_lock().unwrap();
        let probe = File::open(root.path().join("saved")).unwrap();
        assert!(matches!(
            probe.try_lock(),
            Err(std::fs::TryLockError::WouldBlock)
        ));
        drop(held);
        probe.try_lock().unwrap();
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn owned_creation_removes_its_own_entry_and_nothing_else() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let path = root.path().join("task");
        let (made, _) = parent.create_dir_owned("task").unwrap();
        parent.check_child_dir("task", &made).unwrap();
        assert_eq!(std::fs::metadata(&path).unwrap().mode() & 0o7777, 0o700);
        std::fs::write(path.join("canary"), b"collision").unwrap();
        let before = snapshot(&path);
        assert!(matches!(parent.create_dir_owned("task"),
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists));
        assert_eq!(snapshot(&path), before);
        for name in ["", ".", "..", "a/b", "a\0b"] {
            assert!(matches!(
                parent.create_dir_owned(name),
                Err(ConfinedError::InvalidName(_))
            ));
        }

        for failing in [
            OwnedDirStep::Open,
            OwnedDirStep::Chmod,
            OwnedDirStep::Sync,
            OwnedDirStep::ParentSync,
        ] {
            let result = parent.create_dir_owned_with(OsStr::new("attempt"), &mut |step| {
                if step == failing {
                    return Err(io::Error::other("injected"));
                }
                Ok(())
            });
            assert!(result.is_err(), "{failing:?}");
            assert_eq!(parent.list().unwrap(), ["task"], "{failing:?}");
        }
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn unopened_directory_cleanup_is_empty_only() {
        let root = tempfile::tempdir().unwrap();
        let parent = ConfinedDir::open(root.path()).unwrap();
        let path = root.path().join("task");
        let result = parent.create_dir_owned_with(OsStr::new("task"), &mut |step| {
            if step == OwnedDirStep::Observe {
                std::fs::write(path.join("canary"), b"collision")?;
                return Err(io::Error::other("injected observation failure"));
            }
            Ok(())
        });
        let ConfinedError::Io(error) = result.unwrap_err() else {
            panic!("rollback error lost its I/O wrapper");
        };
        let rollback = error
            .get_ref()
            .and_then(|error| error.downcast_ref::<OwnedDirRollback>())
            .expect("typed rollback error");
        assert_eq!(rollback.name, "task");
        assert_eq!(
            rollback.operation.to_string(),
            "injected observation failure"
        );
        assert!(matches!(rollback.cleanup, ConfinedError::Io(_)));
        assert_eq!(std::fs::read(path.join("canary")).unwrap(), b"collision");
    }

    #[cfg(target_os = "linux")]
    #[test]
    fn owned_creation_never_changes_or_removes_a_substitute() {
        // A swap before the handle exists is seen. A later one leaves the mode
        // change on the held inode, and the name is then refused.
        use std::os::unix::fs::PermissionsExt;
        for substitute in ["link", "file", "directory"] {
            for at in [OwnedDirStep::Open, OwnedDirStep::Chmod] {
                let root = tempfile::tempdir().unwrap();
                let outside = tempfile::tempdir().unwrap();
                std::fs::set_permissions(outside.path(), std::fs::Permissions::from_mode(0o755))
                    .unwrap();
                let parent = ConfinedDir::open(root.path()).unwrap();
                let path = root.path().join("task");
                let mut before = None;
                let result = parent.create_dir_owned_with(OsStr::new("task"), &mut |step| {
                    if step != at {
                        return Ok(());
                    }
                    std::fs::rename(&path, root.path().join("saved"))?;
                    match substitute {
                        "link" => symlink(outside.path(), &path)?,
                        "file" => std::fs::write(&path, b"substitute")?,
                        _ => {
                            std::fs::create_dir(&path)?;
                            std::fs::set_permissions(
                                &path,
                                std::fs::Permissions::from_mode(0o750),
                            )?;
                        }
                    }
                    before = Some((
                        std::fs::symlink_metadata(&path)?.mode(),
                        std::fs::metadata(outside.path())?.mode(),
                    ));
                    Ok(())
                });
                assert!(result.is_err(), "{substitute} {at:?}");
                assert_eq!(
                    before.unwrap(),
                    (
                        std::fs::symlink_metadata(&path).unwrap().mode(),
                        std::fs::metadata(outside.path()).unwrap().mode()
                    ),
                    "{substitute} {at:?}"
                );
            }
        }
    }
}
