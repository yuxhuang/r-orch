//! Switched-off T23 restore: the removal R138 leaves to the next command or
//! start after a stop before the marker. The restore command and the joined
//! start call this, and neither is reachable yet.
//!
//! Three kinds of leftover go, each recognised by the exact name a restore
//! gives it and the kind of entry it makes: a staging directory, removed with
//! what it holds; a temporary marker file; and an empty directory for the
//! replaced state. Anything else stays, a directory for the replaced state that
//! holds something included. While anything has the marker's name nothing is
//! removed.
//!
//! All of this holds for a tree that nothing else changes meanwhile: the data
//! directory's lock keeps another orch out, not another writer of the files.
#[cfg(test)]
use super::cut;
use super::{PRE_RESTORE, Result, STAGING, marker};
use crate::data_dir::{
    DataDir,
    confined::{ConfinedDir, ConfinedError, EntryIdentity, FileAccess},
};
use std::{
    ffi::OsStr,
    fs::File,
    io,
    os::fd::{AsFd, BorrowedFd},
};

/// What one sweep removed (R138 has them counted).
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct Swept {
    pub staging: usize,
    pub temporaries: usize,
    pub pre_restore: usize,
}

/// Each effect on the disk passes this before it happens, as in the swap, and
/// so does the open of `backups/`.
#[derive(Debug)]
pub(super) enum Step<'a> {
    /// Open the directory that holds the replaced states.
    OpenBackups,
    /// Remove what a staging directory holds, which is never read.
    Empty(&'a OsStr),
    Remove(&'a OsStr),
    Sync(BorrowedFd<'a>),
}

type Gate<'a> = &'a mut dyn FnMut(Step<'_>) -> io::Result<()>;

/// The caller holds `data` from before this call and has no restore of its own
/// between staging and its marker, and nothing else changes the tree. The first error stops the sweep, and the
/// next one finishes it. A return without error means the removals are synced,
/// those of an earlier stopped sweep included.
pub fn sweep(data: &DataDir) -> Result<Swept> {
    sweep_at(data, &mut |_| Ok(()))
}

pub(super) fn sweep_at(data: &DataDir, gate: Gate<'_>) -> Result<Swept> {
    let root = data.root();
    let names = root.list()?;
    if names.iter().any(|name| name == marker::NAME) {
        return Err(io::Error::other(
            "restore sweep refused: a marker of an unfinished restore stands",
        )
        .into());
    }
    // Opened before the first removal, so that a `backups` that is refused
    // leaves everything as it is.
    let backups = open_backups(root, "backups", gate)?;
    let mut swept = Swept::default();
    for name in &names {
        let Some(name_text) = name.to_str() else {
            continue;
        };
        if is_staging(name_text) {
            let Some(staging) = directory(root, name)? else {
                continue;
            };
            gate(Step::Empty(name))?;
            #[cfg(test)]
            let change = cut::change("empty", || cut::entry(root, name));
            staging.remove_contents()?;
            #[cfg(test)]
            drop(change);
            gate(Step::Remove(name))?;
            #[cfg(test)]
            let change = cut::change("unlink", || cut::entry(root, name));
            root.remove_empty_child(name, &staging)?;
            #[cfg(test)]
            drop(change);
            swept.staging += 1;
        } else if is_temporary(name_text)
            && let Some(held) = own_file(root, name)?
        {
            gate(Step::Remove(name))?;
            #[cfg(test)]
            let change = cut::change("unlink", || cut::entry(root, name));
            // Only the file that is held: another one by this name stays.
            if root.remove_recorded_file(name, EntryIdentity::of(&held)?)? {
                swept.temporaries += 1;
            }
            #[cfg(test)]
            drop(change);
        }
    }
    sync(root, gate)?;

    let Some(backups) = backups else {
        return Ok(swept);
    };
    for name in backups.list()? {
        if !name.to_str().is_some_and(is_pre_restore) {
            continue;
        }
        let Some(replaced) = directory(&backups, &name)? else {
            continue;
        };
        // One that holds something is what a completed restore keeps.
        if !replaced.list()?.is_empty() {
            continue;
        }
        gate(Step::Remove(&name))?;
        #[cfg(test)]
        let change = cut::change("unlink", || cut::entry(&backups, &name));
        backups.remove_empty_child(&name, &replaced)?;
        #[cfg(test)]
        drop(change);
        swept.pre_restore += 1;
    }
    sync(&backups, gate)?;
    Ok(swept)
}

/// `backups/`, under its `name` in `parent`, or nothing where no entry has
/// that name. A mount there is an error, since the data directory's lock does
/// not cover what another file system holds, and so is a link or another kind
/// of entry.
pub(super) fn open_backups(
    parent: &ConfinedDir,
    name: &str,
    gate: Gate<'_>,
) -> std::result::Result<Option<ConfinedDir>, ConfinedError> {
    gate(Step::OpenBackups)?;
    match parent.open_dir_no_mount(name) {
        Ok(dir) => Ok(Some(dir)),
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error),
    }
}

/// `restore-staging-<random>`, as staging names it.
fn is_staging(name: &str) -> bool {
    name.strip_prefix(STAGING)
        .is_some_and(|random| marker::is_hex(random, 32))
}

/// `restore-in-progress.tmp-<random>`, as the publication of a marker names it.
pub(super) fn is_temporary(name: &str) -> bool {
    name.strip_prefix(marker::NAME)
        .and_then(|rest| rest.strip_prefix(".tmp-"))
        .is_some_and(|random| marker::is_hex(random, 32))
}

/// `pre-restore-<time>`, as staging names it.
fn is_pre_restore(name: &str) -> bool {
    name.strip_prefix(PRE_RESTORE).is_some_and(marker::is_time)
}

/// The directory at `name`, or nothing where a link or another kind of entry
/// has the name. A mount there is an error.
fn directory(parent: &ConfinedDir, name: &OsStr) -> Result<Option<ConfinedDir>> {
    match parent.open_dir_no_mount(name) {
        Ok(dir) => Ok(Some(dir)),
        Err(ConfinedError::Symlink(_)) => Ok(None),
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotADirectory => Ok(None),
        Err(error) => Err(error.into()),
    }
}

/// The file at `name`, held, where it is a regular file with no second name, as
/// one that was created exclusively and never linked is. A mount there is an
/// error.
pub(super) fn own_file(parent: &ConfinedDir, name: &OsStr) -> Result<Option<File>> {
    // By name first, so that no other kind of entry is opened.
    match parent.check_file(name, FileAccess::Modify) {
        Ok(()) => Ok(Some(
            parent.open_file_no_mount(name, FileAccess::Untrusted)?,
        )),
        Err(
            ConfinedError::Symlink(_) | ConfinedError::WrongType(_) | ConfinedError::HardLink(_),
        ) => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn sync(dir: &ConfinedDir, gate: Gate<'_>) -> Result<()> {
    gate(Step::Sync(dir.as_fd()))?;
    #[cfg(test)]
    let _change = cut::change("sync", || cut::held(dir));
    Ok(dir.sync()?)
}
