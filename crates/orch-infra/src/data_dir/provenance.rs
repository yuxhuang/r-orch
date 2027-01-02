//! Locate aliases of the held source; decide protection by walking directories
//! relative to their descriptors. The protected root never needs a pathname.
use std::ffi::{OsStr, OsString};
use std::fs::File;
use std::io;
use std::os::fd::{AsFd, AsRawFd};
use std::os::unix::{ffi::OsStringExt, fs::MetadataExt};
use std::path::{Path, PathBuf};

use nix::fcntl::{AT_FDCWD, OFlag, OpenHow, ResolveFlag, openat, openat2};
use nix::sys::stat::Mode;
use nix::sys::statfs::{PROC_SUPER_MAGIC, SYSFS_MAGIC, fstatfs};

/// One line of `mountinfo`.
struct Mount {
    id: u64,
    device: Vec<u8>,
    /// The directory of the filesystem that this mount shows.
    root: PathBuf,
    point: PathBuf,
}

/// `Ok` only when the held object can be placed outside the held root.
pub(super) fn outside(held: &File, root: &impl AsFd) -> io::Result<()> {
    let kind = fstatfs(held)?.filesystem_type();
    if kind == PROC_SUPER_MAGIC || kind == SYSFS_MAGIC {
        return Err(unproved("a kernel filesystem"));
    }

    let table = mount_table()?;
    let mounts = parse(&table)?;
    let source = mount_id(held)?;
    let path = descriptor_path(held)?;
    let (mount, physical) = locate(&mounts, source, &path)?;
    let protected = identity(&File::from(root.as_fd().try_clone_to_owned()?))?;
    if identity(held)? == protected {
        return Err(unproved("inside a protected directory"));
    }

    // Walk every visible name of this filesystem location. In particular, a
    // bind can hide intermediate directories and a mounted filesystem may
    // also have a name outside the data directory.
    for (candidate, name) in aliases(&mounts, mount, &physical) {
        check_alias(held, protected, candidate.id, &name, || {})?;
    }
    if descriptor_path(held)? != path {
        return Err(unproved("the source moved during validation"));
    }
    if mount_table()? != table {
        return Err(unproved("the mount table changed"));
    }
    Ok(())
}

/// A self-bind at the child's name leaves its device and inode unchanged.
pub(super) fn check_unmounted_child(parent: &File, name: &OsStr) -> io::Result<()> {
    let path = descriptor_path(parent)?.join(name);
    if parse(&mount_table()?)?
        .iter()
        .any(|mount| mount.point == path)
    {
        return Err(nix::errno::Errno::EXDEV.into());
    }
    Ok(())
}

fn descriptor_path(held: &File) -> io::Result<PathBuf> {
    std::fs::read_link(format!("/proc/self/fd/{}", held.as_raw_fd()))
}

fn mount_table() -> io::Result<Vec<u8>> {
    std::fs::read("/proc/self/mountinfo")
}

fn mount_id(fd: &impl AsRawFd) -> io::Result<u64> {
    let info = std::fs::read_to_string(format!("/proc/self/fdinfo/{}", fd.as_raw_fd()))?;
    info.lines()
        .find_map(|line| line.strip_prefix("mnt_id:"))
        .and_then(|id| id.trim().parse().ok())
        .ok_or_else(|| unproved("no mount id"))
}

fn identity(file: &File) -> io::Result<(u64, u64)> {
    let metadata = file.metadata()?;
    Ok((metadata.dev(), metadata.ino()))
}

fn check_alias(
    held: &File,
    protected: (u64, u64),
    mount: u64,
    path: &Path,
    after_first_parent: impl FnOnce(),
) -> io::Result<()> {
    let (parent, name) = path
        .parent()
        .zip(path.file_name())
        .ok_or_else(|| unproved("no containing directory"))?;
    let parent = File::from(openat2(
        AT_FDCWD,
        parent,
        OpenHow::new()
            .flags(OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC)
            .resolve(ResolveFlag::RESOLVE_NO_SYMLINKS),
    )?);
    let check = || {
        let candidate = File::from(openat(
            &parent,
            name,
            OFlag::O_PATH | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
            Mode::empty(),
        )?);
        if mount_id(&candidate)? != mount || identity(&candidate)? != identity(held)? {
            return Err(unproved("a name no longer identifies the held object"));
        }
        Ok(())
    };
    check()?;
    outside_ancestors(&parent, protected, after_first_parent)?;
    check()
}

/// Each unchanged parent edge within the protected chain leads to the next
/// held identity. The walk reaches the protected root even if that root or
/// any directory above it moves. AP3 trusts processes that can change edges
/// inside the protected directory. This check makes no ancestry guarantee
/// across such internal changes between source open and validation.
fn outside_ancestors(
    parent: &File,
    protected: (u64, u64),
    after_first_parent: impl FnOnce(),
) -> io::Result<()> {
    let mut directory = parent.try_clone()?;
    let mut after_first_parent = Some(after_first_parent);
    for _ in 0..4096 {
        let here = identity(&directory)?;
        if here == protected {
            return Err(unproved("inside a protected directory"));
        }
        let above = File::from(openat(
            &directory,
            "..",
            OFlag::O_PATH | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC,
            Mode::empty(),
        )?);
        if let Some(after_first_parent) = after_first_parent.take() {
            after_first_parent();
        }
        if identity(&above)? == here && mount_id(&above)? == mount_id(&directory)? {
            return Ok(());
        }
        directory = above;
    }
    Err(unproved("no filesystem root reached"))
}

fn locate<'a>(mounts: &'a [Mount], id: u64, path: &Path) -> io::Result<(&'a Mount, PathBuf)> {
    let mount = mounts
        .iter()
        .find(|mount| mount.id == id)
        .ok_or_else(|| unproved("an unlisted mount"))?;
    let relative = path
        .strip_prefix(&mount.point)
        .map_err(|_| unproved("a path outside its mount"))?;
    Ok((mount, mount.root.join(relative)))
}

fn aliases<'a>(
    mounts: &'a [Mount],
    source: &'a Mount,
    physical: &'a Path,
) -> impl Iterator<Item = (&'a Mount, PathBuf)> {
    mounts.iter().filter_map(move |mount| {
        if mount.device != source.device {
            return None;
        }
        let relative = physical.strip_prefix(&mount.root).ok()?;
        Some((mount, mount.point.join(relative)))
    })
}

fn parse(table: &[u8]) -> io::Result<Vec<Mount>> {
    table
        .split(|byte| *byte == b'\n')
        .filter(|line| !line.is_empty())
        .map(|line| {
            let fields: Vec<_> = line.split(|byte| *byte == b' ').collect();
            let [id, _, device, root, point, ..] = fields[..] else {
                return Err(unproved("an unreadable mount table"));
            };
            let id = std::str::from_utf8(id)
                .ok()
                .and_then(|id| id.parse().ok())
                .ok_or_else(|| unproved("an unreadable mount table"))?;
            Ok(Mount {
                id,
                device: device.to_vec(),
                root: unescape(root),
                point: unescape(point),
            })
        })
        .collect()
}

/// The table writes space, tab, newline and backslash as three octal digits.
fn unescape(field: &[u8]) -> PathBuf {
    let mut bytes = Vec::with_capacity(field.len());
    let mut rest = field;
    while let Some((&first, tail)) = rest.split_first() {
        let octal = (first == b'\\')
            .then(|| tail.get(..3))
            .flatten()
            .and_then(|digits| std::str::from_utf8(digits).ok())
            .and_then(|digits| u8::from_str_radix(digits, 8).ok());
        match octal {
            Some(byte) => {
                bytes.push(byte);
                rest = &tail[3..];
            }
            None => {
                bytes.push(first);
                rest = tail;
            }
        }
    }
    PathBuf::from(OsString::from_vec(bytes))
}

fn unproved(why: &str) -> io::Error {
    io::Error::new(
        io::ErrorKind::PermissionDenied,
        format!("object is not proved outside the protected directory: {why}"),
    )
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::data_dir::confined::ConfinedDir;
    use std::fs;
    use std::os::unix::fs::symlink;

    /// An invented data directory beside an invented source directory.
    fn invented() -> (tempfile::TempDir, ConfinedDir) {
        let temp = tempfile::tempdir().expect("invented project");
        fs::create_dir_all(temp.path().join("data/blobs")).expect("data directory");
        fs::create_dir(temp.path().join("data-sibling")).expect("sibling");
        fs::write(temp.path().join("data/blobs/object"), b"private").expect("protected");
        fs::write(temp.path().join("data-sibling/object"), b"ordinary").expect("ordinary");
        let root = ConfinedDir::open(&temp.path().join("data")).expect("hold data directory");
        (temp, root)
    }

    fn proves(path: &Path, root: &ConfinedDir) -> bool {
        outside(&File::open(path).expect("open invented object"), root).is_ok()
    }

    #[test]
    fn direct_linked_and_renamed_spellings_of_a_protected_object_are_refused() {
        let (temp, root) = invented();
        let at = |name: &str| temp.path().join(name);
        assert!(proves(&at("data-sibling/object"), &root));
        assert!(!proves(&at("data"), &root));
        assert!(!proves(&at("data/blobs/object"), &root));
        assert!(!proves(&at("data-sibling/../data/blobs/object"), &root));
        symlink(at("data/blobs"), at("ancestor")).expect("linked ancestor");
        symlink(at("data/blobs/object"), at("final")).expect("linked name");
        assert!(!proves(&at("ancestor/object"), &root));
        assert!(!proves(&at("final"), &root));

        // The held directory stays protected under its new name, and what takes
        // its old name is not it.
        fs::rename(at("data"), at("moved")).expect("move the data directory");
        fs::create_dir(at("data")).expect("replacement directory");
        fs::write(at("data/decoy"), b"ordinary").expect("decoy");
        assert!(!proves(&at("moved/blobs/object"), &root));
        assert!(proves(&at("data/decoy"), &root));
    }

    #[test]
    fn a_kernel_filesystem_object_has_no_proof() {
        let (_temp, root) = invented();
        assert!(!proves(Path::new("/proc/self/status"), &root));
    }

    /// `/srv/data` is protected. The table is invented: a bind mount needs
    /// privilege that a test does not have.
    const TABLE: &[u8] = b"1 0 8:1 / / rw - ext4 /dev/a rw\n\
        2 1 8:1 /srv/data/blobs /mnt/alias\\040of\\040blobs rw - ext4 /dev/a rw\n\
        3 1 8:1 /home /mnt/home rw - ext4 /dev/a rw\n\
        4 1 8:2 / /srv/data/volume rw - ext4 /dev/b rw\n\
        5 1 8:2 /deep /mnt/volume-alias rw - ext4 /dev/b rw\n\
        6 1 8:3 / /mnt/other rw - ext4 /dev/c rw\n";

    #[test]
    fn ancestry_follows_the_held_parent_during_protected_root_replacement() {
        let (temp, root) = invented();
        let at = |name: &str| temp.path().join(name);
        let parent = File::open(at("data/blobs")).expect("hold the parent");
        let root = File::from(root.as_fd().try_clone_to_owned().expect("clone held root"));
        let protected = identity(&root).expect("identify held root");
        fs::rename(at("data"), at("moved")).expect("move the protected root");
        fs::create_dir_all(at("data/blobs")).expect("replace its old spelling");

        let error =
            outside_ancestors(&parent, protected, || {}).expect_err("held parent stays protected");
        assert!(error.to_string().contains("inside a protected directory"));
        let replacement = File::open(at("data/blobs")).expect("hold the replacement");
        outside_ancestors(&replacement, protected, || {})
            .expect("replacement is outside the held root");
    }

    #[test]
    fn moving_a_directory_during_the_walk_preserves_the_held_source_boundary() {
        for (moved, source, is_protected) in [
            ("parent", "parent/data/blobs/object", true),
            ("parent/data", "parent/data/blobs/object", true),
            ("parent", "parent/ordinary/nested/object", false),
        ] {
            let (temp, root) = invented();
            let at = |name: &str| temp.path().join(name);
            fs::create_dir_all(at("parent/ordinary/nested")).expect("ordinary source folders");
            fs::rename(at("data"), at("parent/data")).expect("place the protected root");
            fs::write(at("parent/ordinary/nested/object"), b"ordinary").expect("ordinary source");
            let root = File::from(root.as_fd().try_clone_to_owned().expect("clone held root"));
            let held = File::from(
                openat(AT_FDCWD, at(source).as_path(), OFlag::O_PATH, Mode::empty())
                    .expect("hold the source without opening it for reading"),
            );
            let mut moved_during_walk = false;
            let result = check_alias(
                &held,
                identity(&root).expect("identify held root"),
                mount_id(&held).expect("identify the source mount"),
                &at(source),
                || {
                    fs::rename(at(moved), at("moved")).expect("move during the descriptor walk");
                    moved_during_walk = true;
                },
            );
            assert!(
                moved_during_walk,
                "the walk reached the rendezvous: {moved}"
            );
            if is_protected {
                let error = result.expect_err("held protected identity must be refused");
                assert!(error.to_string().contains("inside a protected directory"));
            } else {
                result.expect("held ordinary source is still outside");
                assert_eq!(
                    fs::read(format!("/proc/self/fd/{}", held.as_raw_fd()))
                        .expect("read only from the checked descriptor"),
                    b"ordinary",
                );
            }
        }
    }

    fn names(mount: u64, path: &str) -> io::Result<Vec<(u64, PathBuf)>> {
        let mounts = parse(TABLE).expect("invented table");
        let (source, physical) = locate(&mounts, mount, Path::new(path))?;
        Ok(aliases(&mounts, source, &physical)
            .map(|(mount, path)| (mount.id, path))
            .collect())
    }

    #[test]
    fn bind_and_nested_mount_aliases_are_placed_inside_their_filesystem() {
        for (mount, path, expected) in [
            (1, "/srv/notes", vec![(1, "/srv/notes")]),
            (
                3,
                "/mnt/home/file",
                vec![(1, "/home/file"), (3, "/mnt/home/file")],
            ),
            (
                6,
                "/mnt/other/srv/data/file",
                vec![(6, "/mnt/other/srv/data/file")],
            ),
            (
                2,
                "/mnt/alias of blobs/object",
                vec![
                    (1, "/srv/data/blobs/object"),
                    (2, "/mnt/alias of blobs/object"),
                ],
            ),
            (
                4,
                "/srv/data/volume/file",
                vec![(4, "/srv/data/volume/file")],
            ),
            (
                5,
                "/mnt/volume-alias/file",
                vec![
                    (4, "/srv/data/volume/deep/file"),
                    (5, "/mnt/volume-alias/file"),
                ],
            ),
        ] {
            let got = names(mount, path).expect("a named location");
            let expected: Vec<_> = expected
                .into_iter()
                .map(|(id, path)| (id, PathBuf::from(path)))
                .collect();
            assert_eq!(got, expected);
        }
        assert!(names(9, "/srv/notes").is_err());
        assert!(names(3, "/srv/notes").is_err());
    }
}
