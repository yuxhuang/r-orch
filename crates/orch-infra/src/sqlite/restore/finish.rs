//! Switched-off T23 restore: R138 step 5 of a forward restore. Nothing calls
//! this.
//!
//! It takes what a completed [`super::swap`] leaves. The checks list the
//! directories and read the marker, `orch.db` and the `generation` file, and
//! SQLite opens nothing, so a check that fails leaves everything as it stood,
//! the marker included. The empty staging directory goes next and the marker
//! last.
//!
//! The staging directory must still stand, empty: a restore stopped after its
//! removal is [`super::continue_restore`]'s. An archive import's marker is
//! refused, since none of R115's discovery checks is made here.
#[cfg(test)]
use super::cut;
use super::{
    GENERATION, Result, SqliteError, Staged, hash_database_file,
    layout::{Observed, RecoveryRead, classify},
    marker::{self, MAX_BYTES, MEMBERS, Marker},
    read_generation_file,
    swap::present,
};
#[cfg(test)]
use crate::data_dir::DataDir;
use crate::data_dir::confined::{ConfinedDir, ConfinedError, EntryIdentity, FileAccess};
use std::{
    ffi::{OsStr, OsString},
    io::{self, Read},
    os::fd::{AsFd, BorrowedFd},
};

/// Each effect on the disk passes this before it happens, as in the swap.
#[derive(Debug)]
pub(super) enum Step<'a> {
    RemoveStaging,
    RemoveMarker,
    Sync(BorrowedFd<'a>),
}

type Gate<'a> = &'a mut dyn FnMut(Step<'_>) -> io::Result<()>;

/// The caller holds `data` under the restore lock from step 1 on, and nothing
/// has a database of it open.
#[cfg(test)]
pub(crate) fn finish(data: &DataDir) -> Result<()> {
    finish_at(data, &mut |_| Ok(()))
}

#[cfg(test)]
pub(super) fn finish_at(data: &DataDir, gate: Gate<'_>) -> Result<()> {
    let root = data.root();
    let (marker, identity) = standing(root)?;
    if marker.direction != marker::Direction::Forward {
        return Err(refused("the marker's direction is back"));
    }
    let staging_name = marker.staging_directory();
    let staging = directory(root, &staging_name)?;
    let replaced = directory(
        &directory(root, "backups")?,
        &marker.pre_restore_directory(),
    )?;
    finish_members(root, &staging, &replaced, &marker, identity, gate)
}

pub(super) fn finish_held(root: &ConfinedDir, staged: &Staged, expected: &Marker) -> Result<()> {
    staged.check_directories(root)?;
    let (marker, identity) = standing(root)?;
    if &marker != expected {
        return Err(refused("the published marker changed"));
    }
    finish_members(
        root,
        &staged.directories.staging,
        &staged.directories.replaced,
        &marker,
        identity,
        &mut |_| Ok(()),
    )
}

fn finish_members(
    root: &ConfinedDir,
    staging: &ConfinedDir,
    replaced: &ConfinedDir,
    marker: &Marker,
    identity: EntryIdentity,
    gate: Gate<'_>,
) -> Result<()> {
    check_layout(root, staging, replaced, marker)?;
    check_state(root, marker)?;

    // The marker is all that tells of an unfinished restore, so the moves are
    // synced once more before anything goes.
    sync(replaced, gate)?;
    sync(root, gate)?;
    gate(Step::RemoveStaging)?;
    #[cfg(test)]
    let change = cut::change("unlink", || cut::entry(root, marker.staging_directory()));
    root.remove_empty_child(marker.staging_directory(), staging)?;
    #[cfg(test)]
    drop(change);
    sync(root, gate)?;
    gate(Step::RemoveMarker)?;
    #[cfg(test)]
    let change = cut::change("unlink", || cut::entry(root, marker::NAME));
    // Only the file that was read: another one by this name stays.
    if !root.remove_recorded_file(OsStr::new(marker::NAME), identity)? {
        return Err(refused("the marker changed after it was read"));
    }
    #[cfg(test)]
    drop(change);
    // Nothing is refused by now: the restore is in place.
    sync(root, gate).map_err(|error| {
        io::Error::other(format!(
            "restore finish: the marker is removed, but its removal may not be durable: {error}"
        ))
        .into()
    })
}

/// The standing marker of a plain restore, and which file it was read from.
pub(super) fn standing(root: &ConfinedDir) -> Result<(Marker, EntryIdentity)> {
    let file = match root.open_file_no_mount(marker::NAME, FileAccess::Untrusted) {
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {
            return Err(refused("no marker of an unfinished restore stands"));
        }
        file => file?,
    };
    let identity = EntryIdentity::of(&file)?;
    let mut bytes = Vec::new();
    file.take(MAX_BYTES as u64 + 1).read_to_end(&mut bytes)?;
    Ok((Marker::decode(&bytes)?, identity))
}

/// R138's final layout: every staged member at its live name and none left in
/// staging, every replaced member aside, no `-wal` or `-shm` at a live name,
/// and each kept member where it was or nowhere.
fn check_layout(
    root: &ConfinedDir,
    staging: &ConfinedDir,
    replaced: &ConfinedDir,
    marker: &Marker,
) -> Result<()> {
    if let Some(name) = staging.list()?.first() {
        return Err(refused(format_args!(
            "{name:?} is left in the staging directory"
        )));
    }
    let live = members(root)?;
    // A link or another type under a member's name is not the member.
    members(replaced)?;
    let replaced = replaced.list()?;
    let observed = Observed {
        live: &live,
        staging: Some(&[]),
        pre_restore: Some(&replaced),
    };
    // Every marker stages `orch.db`, so with staging empty the table reads it as
    // installed, and its rule across members then leaves nothing replaced at a
    // live name: what it accepts here is the final layout.
    classify(marker, RecoveryRead::Forward, observed)?;
    Ok(())
}

/// The members that stand in `dir`.
fn members(dir: &ConfinedDir) -> Result<Vec<OsString>> {
    let mut names = Vec::new();
    for member in &MEMBERS {
        if present(dir, member)? {
            names.push(member.name.into());
        }
    }
    Ok(names)
}

/// The database and the generation at their live names are the ones the
/// marker records. Both are read as files (R102).
fn check_state(root: &ConfinedDir, marker: &Marker) -> Result<()> {
    let database = root.open_file_no_mount("orch.db", FileAccess::Untrusted)?;
    if hash_database_file(database)? != marker.database_sha256 {
        return Err(refused("orch.db does not hash to what the marker holds"));
    }
    let generation =
        read_generation_file(root.open_file_no_mount(GENERATION, FileAccess::Untrusted)?)?;
    if generation != marker.generation {
        return Err(refused(
            "the generation file does not hold the marker's generation",
        ));
    }
    Ok(())
}

#[cfg(test)]
fn directory(parent: &ConfinedDir, name: &str) -> Result<ConfinedDir> {
    parent
        .open_dir_no_mount(name)
        .map_err(|error| refused(format_args!("{name}: {error}")))
}

fn sync(dir: &ConfinedDir, gate: Gate<'_>) -> Result<()> {
    gate(Step::Sync(dir.as_fd()))?;
    #[cfg(test)]
    let _change = cut::change("sync", || cut::held(dir));
    Ok(dir.sync()?)
}

fn refused(reason: impl std::fmt::Display) -> SqliteError {
    io::Error::other(format!("restore finish refused: {reason}")).into()
}

#[cfg(test)]
mod tests;
