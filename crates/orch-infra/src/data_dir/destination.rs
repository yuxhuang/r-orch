//! The owner's side of `db export` (R80, R101, R102), **inactive**: the chosen
//! directory is opened once and kept, and nothing in it is replaced or removed.
use super::{DataDir, confined::ConfinedDir};
use std::{
    ffi::{OsStr, OsString},
    io,
    os::unix::ffi::OsStrExt,
    path::Path,
};

/// Why a destination cannot take an export. No variant carries a path.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DestinationFault {
    #[error("export refused: the destination must be an absolute path that ends in a file name")]
    Invalid,
    #[error("export refused: the destination's directory does not exist")]
    Missing,
    #[error("export refused: the destination's parent is not a directory")]
    NotDirectory,
    #[error("export refused: the destination's directory cannot be used by this user")]
    NoAccess,
    /// No unnamed files here.
    #[error(
        "export refused: this destination cannot take an export; export to a local disk, then copy \
         the file"
    )]
    Unsupported,
    #[error(
        "export refused: nothing was exported because the destination does not support the publication link; \
         export to a local disk, then copy the file"
    )]
    UnsupportedLink,
    #[error("export refused: the destination is inside the data directory")]
    InsideData,
    #[error("export refused: the destination name exists; nothing was replaced")]
    NameTaken,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum OpenError {
    #[error(transparent)]
    Fault(#[from] DestinationFault),
    #[error(transparent)]
    Io(#[from] io::Error),
}

/// ext4, XFS and Btrfs by their Linux magic values. ext2 and ext3 share ext4's
/// value and are treated as it is. Any other value proves nothing.
#[cfg(target_os = "linux")]
fn durable_magic(magic: i64) -> bool {
    matches!(magic, 0xef53 | 0x58465342 | 0x9123683e)
}

/// Whether a file synced in this directory is durable. An error where no
/// unnamed file can be made, which the archive writer needs.
fn filesystem(parent: &ConfinedDir) -> io::Result<bool> {
    #[cfg(target_os = "linux")]
    {
        let fs = nix::sys::statfs::fstatfs(parent).map_err(io::Error::from)?;
        let magic = fs.filesystem_type().0;
        // procfs and sysfs are virtual filesystems with no unnamed files.
        if matches!(magic, 0x9fa0 | 0x62656572) {
            return Err(io::ErrorKind::Unsupported.into());
        }
        parent.try_unnamed_file()?;
        Ok(durable_magic(magic))
    }
    #[cfg(not(target_os = "linux"))]
    parent.try_unnamed_file().map(|()| false)
}

/// The directory's path, its slash included, and the one name in it.
fn split(to: &Path) -> Option<(&Path, &OsStr)> {
    let bytes = to.as_os_str().as_bytes();
    if !to.is_absolute() || bytes.contains(&0) {
        return None;
    }
    let (parent, name) = bytes.split_at(bytes.iter().rposition(|&byte| byte == b'/')? + 1);
    if matches!(name, b"" | b"." | b"..") {
        return None;
    }
    Some((
        Path::new(OsStr::from_bytes(parent)),
        OsStr::from_bytes(name),
    ))
}

/// Name the fault that an operating-system error at the parent shows.
fn fault(error: io::Error) -> OpenError {
    use nix::libc;
    match error.raw_os_error() {
        Some(libc::ENOENT) => DestinationFault::Missing,
        Some(libc::ENOTDIR | libc::ELOOP) => DestinationFault::NotDirectory,
        Some(libc::EACCES | libc::EPERM | libc::EROFS) => DestinationFault::NoAccess,
        Some(libc::ENAMETOOLONG) => DestinationFault::Invalid,
        // EISDIR and EINVAL: what kernels and filesystems without O_TMPFILE say.
        Some(libc::EOPNOTSUPP | libc::EISDIR | libc::EINVAL | libc::ENOSYS) => {
            DestinationFault::Unsupported
        }
        _ if error.kind() == io::ErrorKind::Unsupported => DestinationFault::Unsupported,
        _ => return OpenError::Io(error),
    }
    .into()
}

/// Whether `dir` is the data directory or below it, by identity and not by text.
fn data_identities(data: &DataDir) -> io::Result<Vec<super::confined::EntryIdentity>> {
    let root = data.root();
    let mut identities = vec![root.identity().map_err(io::Error::other)?];
    for name in super::FIXED_DIRS {
        let member = root.open_dir(name).map_err(io::Error::other)?;
        identities.push(member.identity().map_err(io::Error::other)?);
    }
    Ok(identities)
}

fn inside(
    dir: &ConfinedDir,
    identities: &[super::confined::EntryIdentity],
) -> Result<bool, OpenError> {
    let identity = |dir: &ConfinedDir| dir.identity().map_err(io::Error::other);
    let mut here = identity(dir)?;
    let mut above = dir.parent_dir().map_err(fault)?;
    loop {
        if identities.contains(&here) {
            return Ok(true);
        }
        let next = identity(&above)?;
        if next == here {
            return Ok(false);
        }
        here = next;
        above = above.parent_dir().map_err(fault)?;
    }
}

/// An admitted destination: the directory that was opened, one name in it, and
/// what its filesystem proves about a synced file.
#[derive(Debug)]
pub(crate) struct Destination {
    parent: ConfinedDir,
    name: OsString,
    durable: bool,
}

impl Destination {
    /// Checks that leave nothing behind; the exclusive link later decides.
    pub(crate) fn open(data: &DataDir, to: &Path) -> Result<Self, OpenError> {
        Self::open_with(data, to, filesystem)
    }

    /// `filesystem` is a seam, as for [`DataDir::acquire_with_probe`]: whether
    /// a synced file is durable there, or an error where none can be made.
    fn open_with(
        data: &DataDir,
        to: &Path,
        filesystem: impl FnOnce(&ConfinedDir) -> io::Result<bool>,
    ) -> Result<Self, OpenError> {
        let (parent, name) = split(to).ok_or(DestinationFault::Invalid)?;
        let parent = ConfinedDir::open_following(parent).map_err(fault)?;
        if inside(&parent, &data_identities(data)?)? {
            return Err(DestinationFault::InsideData.into());
        }
        if parent.has_entry(name).map_err(fault)? {
            return Err(DestinationFault::NameTaken.into());
        }
        let durable = filesystem(&parent).map_err(fault)?;
        Ok(Self {
            parent,
            name: name.to_owned(),
            durable,
        })
    }

    #[cfg(all(test, target_os = "linux"))]
    pub(crate) fn admitted(parent: ConfinedDir, name: impl Into<OsString>, durable: bool) -> Self {
        Self {
            parent,
            name: name.into(),
            durable,
        }
    }

    pub(crate) fn parent(&self) -> &ConfinedDir {
        &self.parent
    }

    pub(crate) fn name(&self) -> &OsStr {
        &self.name
    }

    /// Only here may the temporary backup go once the archive is synced.
    pub(crate) fn durable(&self) -> bool {
        self.durable
    }
}

// Two attributes, so that Clippy sees a test module.
#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests {
    use super::*;
    use crate::data_dir::{Holder, LockKind};
    use std::{
        fs,
        os::unix::fs::{PermissionsExt, symlink},
    };

    fn fixture() -> (tempfile::TempDir, DataDir) {
        let temp = tempfile::tempdir().unwrap();
        let data = DataDir::acquire(
            &temp.path().join("data"),
            &Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "test".into(),
            },
        )
        .unwrap();
        fs::create_dir(temp.path().join("out")).unwrap();
        (temp, data)
    }

    fn fault(data: &DataDir, to: &Path) -> DestinationFault {
        match Destination::open(data, to) {
            Err(OpenError::Fault(fault)) => fault,
            other => panic!("{}: {other:?}", to.display()),
        }
    }

    #[test]
    fn a_link_to_the_parent_is_followed_once_and_the_opened_directory_is_kept() {
        let (temp, data) = fixture();
        let out = temp.path().join("out");
        symlink(&out, temp.path().join("usb")).unwrap();
        let destination = Destination::open(&data, &temp.path().join("usb/export.tar")).unwrap();
        assert_eq!(destination.name(), "export.tar");
        // Retargeting the link or renaming the directory moves nothing.
        fs::rename(&out, temp.path().join("renamed")).unwrap();
        fs::create_dir(&out).unwrap();
        destination.parent().create_file("seen").unwrap();
        assert!(temp.path().join("renamed/seen").is_file());
        assert!(!out.join("seen").exists());
    }

    #[test]
    fn a_path_without_an_absolute_parent_and_a_final_name_is_refused() {
        let (temp, data) = fixture();
        let base = temp.path().join("out");
        let base = base.as_os_str().as_bytes();
        for tail in [&b"/"[..], b"/.", b"/..", b"/name/", b"/name/.", b"/a\0b"] {
            let text = [base, tail].concat();
            let to = Path::new(OsStr::from_bytes(&text));
            assert_eq!(fault(&data, to), DestinationFault::Invalid, "{tail:?}");
        }
        for to in ["", "name", "./name", "/"] {
            assert_eq!(
                fault(&data, Path::new(to)),
                DestinationFault::Invalid,
                "{to:?}"
            );
        }
        assert_eq!(
            fault(&data, &temp.path().join("out").join("n".repeat(256))),
            DestinationFault::Invalid
        );
    }

    #[test]
    fn a_parent_that_cannot_hold_the_file_is_named_by_its_fault() {
        assert_ne!(
            nix::unistd::geteuid().as_raw(),
            0,
            "requires a non-root test user"
        );
        let (temp, data) = fixture();
        fs::write(temp.path().join("file"), b"kept").unwrap();
        assert_eq!(
            fault(&data, &temp.path().join("absent/name")),
            DestinationFault::Missing
        );
        assert_eq!(
            fault(&data, &temp.path().join("file/name")),
            DestinationFault::NotDirectory
        );
        let out = temp.path().join("out");
        fs::set_permissions(&out, fs::Permissions::from_mode(0o500)).unwrap();
        let read_only = fault(&data, &out.join("name"));
        fs::set_permissions(&out, fs::Permissions::from_mode(0o700)).unwrap();
        assert_eq!(read_only, DestinationFault::NoAccess);
    }

    #[test]
    fn a_name_in_use_is_refused_whatever_it_is_and_stays() {
        let (temp, data) = fixture();
        let out = temp.path().join("out");
        fs::write(out.join("file"), b"original").unwrap();
        fs::create_dir(out.join("directory")).unwrap();
        symlink("nowhere", out.join("dangling")).unwrap();
        nix::unistd::mkfifo(&out.join("fifo"), nix::sys::stat::Mode::S_IRWXU).unwrap();
        for name in ["file", "directory", "dangling", "fifo"] {
            assert_eq!(
                fault(&data, &out.join(name)),
                DestinationFault::NameTaken,
                "{name}"
            );
            assert!(fs::symlink_metadata(out.join(name)).is_ok(), "{name}");
        }
        assert_eq!(fs::read(out.join("file")).unwrap(), b"original");
    }

    #[test]
    fn the_data_directory_is_refused_at_any_depth_and_by_any_spelling() {
        let (temp, data) = fixture();
        let root = temp.path().join("data");
        fs::create_dir(root.join("backups/owner")).unwrap();
        symlink(root.join("backups"), temp.path().join("shortcut")).unwrap();
        for to in [
            root.join("name"),
            root.join("backups/name"),
            root.join("backups/owner/name"),
            root.join("blobs/sha256/name"),
            root.join("run/name"),
            temp.path().join("shortcut/name"),
            temp.path().join("out/../data/spool/name"),
        ] {
            assert_eq!(
                fault(&data, &to),
                DestinationFault::InsideData,
                "{}",
                to.display()
            );
        }
        // A sibling whose text begins like the data directory is outside it.
        fs::create_dir(temp.path().join("data-copies")).unwrap();
        Destination::open(&data, &temp.path().join("data-copies/name")).unwrap();
    }

    #[test]
    fn a_filesystem_without_unnamed_files_is_refused_before_any_work() {
        let (temp, data) = fixture();
        let to = temp.path().join("out/name");
        for errno in [nix::libc::EOPNOTSUPP, nix::libc::EISDIR, nix::libc::ENOSYS] {
            let refused =
                Destination::open_with(&data, &to, |_| Err(io::Error::from_raw_os_error(errno)));
            assert!(
                matches!(
                    refused,
                    Err(OpenError::Fault(DestinationFault::Unsupported))
                ),
                "{errno}: {refused:?}"
            );
        }
        // A failure that says nothing about the filesystem's kind stays a failure.
        let failed = Destination::open_with(&data, &to, |_| {
            Err(io::Error::from_raw_os_error(nix::libc::EIO))
        });
        assert!(matches!(failed, Err(OpenError::Io(_))), "{failed:?}");
        assert_eq!(
            DestinationFault::Unsupported.to_string(),
            "export refused: this destination cannot take an export; export to a local disk, then \
             copy the file"
        );
    }

    #[test]
    fn ext_xfs_and_btrfs_magic_prove_durability_and_the_rest_do_not() {
        // ext2, ext3 and ext4 share the first value.
        for magic in [0xef53, 0x58465342, 0x9123683e] {
            assert!(durable_magic(magic), "{magic:#x}");
        }
        // tmpfs, overlay, F2FS, NFS, CIFS, FUSE, 9p, vfat.
        for magic in [
            0x01021994, 0x794c7630, 0xf2f52010, 0x6969, 0xff534d42, 0x65735546, 0x01021997, 0x4d44,
        ] {
            assert!(!durable_magic(magic), "{magic:#x}");
        }
    }

    #[test]
    fn fixed_members_are_refused_even_with_an_external_parent() {
        let (temp, data) = fixture();
        let identities = data_identities(&data).unwrap();
        // Moving each fixture directory reproduces the ancestry of a direct
        // bind alias without creating a mount or needing privileges.
        for name in ["backups", "blobs", "repos", "spool", "run"] {
            let alias = temp.path().join("out").join(name);
            fs::rename(temp.path().join("data").join(name), &alias).unwrap();
            let held = ConfinedDir::open(&alias).unwrap();
            assert!(inside(&held, &identities).unwrap(), "{name}");
            assert!(!inside(&held, &identities[..1]).unwrap(), "{name}");
        }
    }

    #[test]
    fn the_destinations_own_filesystem_is_classified_and_left_empty() {
        let (temp, data) = fixture();
        let out = temp.path().join("out");
        let destination = Destination::open(&data, &out.join("name")).unwrap();
        let magic = nix::sys::statfs::statfs(&out).unwrap().filesystem_type().0;
        assert_eq!(destination.durable(), durable_magic(magic));
        assert_eq!(fs::read_dir(&out).unwrap().count(), 0);
    }
}
