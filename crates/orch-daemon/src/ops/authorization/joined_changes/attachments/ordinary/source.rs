//! Linux descriptor handling for ordinary sources.
use std::fs::{File, Metadata};
use std::os::fd::AsRawFd;
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use nix::errno::Errno;
use nix::fcntl::{AT_FDCWD, OFlag, OpenHow, ResolveFlag, openat, openat2};
use nix::sys::stat::Mode;
use nix::sys::statfs::{PROC_SUPER_MAGIC, fstatfs};
use orch_proto::error::ErrorBody;

use crate::ops::protocol3::refuse;

/// Acquire only an O_PATH descriptor from the request path. The caller must
/// prove this held object's provenance against the daemon's protected roots
/// before it gets a readable descriptor. The request path is never reopened.
pub(super) fn open_checked(
    path: &Path,
    proc_fds: &File,
    verify_provenance: impl FnOnce(&File) -> Result<(), ErrorBody>,
) -> Result<(File, u64), ErrorBody> {
    let (held, metadata) = inspect(path)?;
    verify_provenance(&held)?;

    // Only this internal lookup follows a magic link. The runtime supplies
    // its own held proc descriptor directory, never a request-derived path.
    if fstatfs(proc_fds)
        .map_err(|_| uncertain(path))?
        .filesystem_type()
        != PROC_SUPER_MAGIC
    {
        return Err(uncertain(path));
    }
    let fd_name = held.as_raw_fd().to_string();
    let file = openat(
        proc_fds,
        fd_name.as_str(),
        OFlag::O_RDONLY | OFlag::O_CLOEXEC | OFlag::O_NONBLOCK | OFlag::O_NOCTTY,
        Mode::empty(),
    )
    .map(File::from)
    .map_err(|error| {
        refuse(&format!(
            "Cannot read attachment: {}: {error}",
            path.display()
        ))
    })?;
    let opened = metadata_of(&file, path)?;
    if !opened.is_file()
        || opened.nlink() != 1
        || (opened.dev(), opened.ino()) != (metadata.dev(), metadata.ino())
    {
        return Err(uncertain(path));
    }
    Ok((file, opened.len()))
}

fn inspect(path: &Path) -> Result<(File, Metadata), ErrorBody> {
    if !path.is_absolute() {
        return Err(refuse("attachment source paths must be absolute"));
    }
    let held = openat2(
        AT_FDCWD,
        path,
        OpenHow::new()
            .flags(OFlag::O_PATH | OFlag::O_CLOEXEC)
            .resolve(ResolveFlag::RESOLVE_NO_MAGICLINKS),
    )
    .map(File::from)
    .map_err(|error| match error {
        Errno::ENOENT | Errno::ENOTDIR => {
            refuse(&format!("Attachment file not found: {}", path.display()))
        }
        _ => refuse(&format!(
            "Cannot resolve attachment source: {}: {error}",
            path.display()
        )),
    })?;
    let metadata = metadata_of(&held, path)?;
    if !metadata.is_file() {
        return Err(refuse(&format!(
            "Attachment is not a regular file: {}",
            path.display()
        )));
    }
    if metadata.nlink() != 1 {
        return Err(uncertain(path));
    }
    Ok((held, metadata))
}

fn metadata_of(file: &File, path: &Path) -> Result<Metadata, ErrorBody> {
    file.metadata().map_err(|error| {
        refuse(&format!(
            "Cannot read attachment metadata: {}: {error}",
            path.display()
        ))
    })
}

pub(super) fn uncertain(path: &Path) -> ErrorBody {
    refuse(&format!(
        "Cannot prove attachment source identity: {}",
        path.display()
    ))
}

#[cfg(test)]
mod tests {
    use super::*;
    use nix::unistd::mkfifo;
    use std::fs;
    use std::io::Read;
    use std::os::unix::fs::symlink;

    #[test]
    fn inspecting_an_eligible_link_holds_its_original_inode_across_ancestor_replacement() {
        let temp = tempfile::tempdir().expect("invented attachment project");
        let directory = temp.path().join("directory");
        fs::create_dir(&directory).expect("create source directory");
        let source = directory.join("file");
        fs::write(&source, b"original").expect("write original");
        let alias = temp.path().join("eligible-link");
        symlink(&source, &alias).expect("create eligible symbolic link");
        let (mut held, original) = inspect(&alias).expect("hold eligible link target");
        assert_eq!(original.len(), 8);
        fs::rename(&directory, temp.path().join("moved")).expect("replace ancestor");
        fs::create_dir(&directory).expect("create replacement directory");
        fs::write(&source, b"replacement").expect("write replacement");
        let current = held.metadata().expect("stat held file");
        assert_eq!(
            (current.dev(), current.ino()),
            (original.dev(), original.ino())
        );
        assert_ne!(
            current.ino(),
            fs::metadata(&source).expect("stat replacement").ino()
        );
        assert!(held.read(&mut [0]).is_err(), "O_PATH cannot read bytes");
    }

    #[test]
    fn missing_directory_fifo_and_hard_link_never_reach_provenance() {
        let temp = tempfile::tempdir().expect("invented attachment project");
        let missing = temp.path().join("missing");
        let fifo = temp.path().join("fifo");
        mkfifo(&fifo, Mode::S_IRUSR | Mode::S_IWUSR).expect("create FIFO without writer");
        let original = temp.path().join("original");
        fs::write(&original, b"fixture").expect("write original");
        let alias = temp.path().join("alias");
        fs::hard_link(&original, &alias).expect("create hard-link alias");
        let directory = File::open(temp.path()).expect("hold synthetic directory");

        for (source, message) in [
            (missing.as_path(), "Attachment file not found"),
            (temp.path(), "Attachment is not a regular file"),
            (&fifo, "Attachment is not a regular file"),
            (&alias, "Cannot prove attachment source identity"),
        ] {
            let error = open_checked(source, &directory, |_| {
                panic!("refused source reached provenance")
            })
            .expect_err("source must be refused before reopening");
            assert!(error.message.starts_with(message), "{:?}", error.message);
        }
    }

    #[test]
    fn an_unproved_regular_source_never_yields_a_readable_handle() {
        let temp = tempfile::tempdir().expect("invented attachment project");
        let path = temp.path().join("file");
        fs::write(&path, b"private").expect("seed refused source");
        let directory = File::open(temp.path()).expect("hold synthetic directory");
        let error = open_checked(&path, &directory, |_| Err(refuse("unproved source")))
            .expect_err("provenance refused");
        assert_eq!(error.message.as_str(), "unproved source");
        let error = open_checked(&path, &directory, |_| Ok(()))
            .expect_err("non-proc descriptor directory refused");
        assert!(
            error
                .message
                .starts_with("Cannot prove attachment source identity")
        );
    }
}
