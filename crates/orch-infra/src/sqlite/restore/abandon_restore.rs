//! Switched-off T23 restore: R138 `--abandon` of a plain restore. Nothing calls
//! this.
//!
//! The holder is published on the non-creating lock before the marker is read.
//! Each stage is then taken from what [`recover::admit`] finds on the disk, so
//! a stopped run is finished by running this again. The eligible temporary
//! marker files go first and the direction `back` is published before the first
//! rename. The moved-in members return to staging and then the replaced ones to
//! their live names. Only when admission finds that end reached do the staging
//! directory, the directory for the replaced state and the marker go, in that
//! order. SQLite opens nothing. Admission refuses an archive import's marker:
//! R115's rules for it are not built here.
//!
//! The marker that is removed is the file that the last read took its bytes
//! from. That holds only for a tree with no other writer (see [`recover`]): the
//! removal looks at the name again before it unlinks it.
use super::{
    Result, SqliteError, finish,
    layout::MemberState,
    marker::{self, Direction, MEMBERS, Marker},
    recover::{self, Admitted, Boundary, Command, Route, admit, clear_at},
    swap::{self, Phase, move_member},
    sweep::open_backups,
};
use crate::data_dir::{
    DataDir, Holder,
    confined::{ConfinedDir, ConfinedError},
    stopped::StoppedGuard,
};
use std::{
    io,
    os::fd::{AsFd, BorrowedFd},
};

/// Each effect on the disk passes this before it happens, as in the swap.
#[derive(Debug)]
pub(super) enum Step<'a> {
    /// The temporary marker cleanup that admission allows.
    Cleanup(recover::Step<'a>),
    /// The publication of the `back` marker, a move or a sync. A move carries
    /// the phase of the swap that it undoes.
    Swap(swap::Step<'a>),
    EmptyStaging,
    RemoveStaging,
    RemoveReplaced,
    RemoveMarker,
}

type Gate<'a> = &'a mut dyn FnMut(Step<'_>) -> io::Result<()>;

/// Put the replaced state back. `false` means that no unfinished restore stands.
/// The non-creating lock of `guard` is held until this returns.
pub(crate) fn abandon(guard: StoppedGuard, holder: &Holder) -> Result<bool> {
    abandon_at(guard, holder, &mut |_| Ok(()))
}

pub(super) fn abandon_at(guard: StoppedGuard, holder: &Holder, gate: Gate<'_>) -> Result<bool> {
    let (done, _data) = abandon_held(guard, holder, &mut |_| Ok(()), &mut |_, step| gate(step))?;
    Ok(done)
}

/// [`abandon_at`] that hands the still locked data directory back. `judge` sees
/// what was admitted before the first effect and may refuse it.
pub(super) fn abandon_held(
    guard: StoppedGuard,
    holder: &Holder,
    judge: &mut dyn FnMut(&Admitted<'_>) -> io::Result<()>,
    gate: &mut dyn FnMut(Boundary, Step<'_>) -> io::Result<()>,
) -> Result<(bool, DataDir)> {
    let data = guard.recover(holder).map_err(refused)?;
    let done = abandon_locked(&data, judge, &mut |step| {
        gate(Boundary::BeforeUnlink, step)
    })?;
    if done {
        sync(data.root().as_fd(), &mut |step| {
            gate(Boundary::FinalSync, step)
        })
        .map_err(|error| {
            io::Error::other(format!(
                "restore abandonment: the replaced state is back and the marker is removed, \
                 but its removal may not be durable: {error}"
            ))
        })?;
    }
    Ok((done, data))
}

fn abandon_locked(
    data: &DataDir,
    judge: &mut dyn FnMut(&Admitted<'_>) -> io::Result<()>,
    gate: Gate<'_>,
) -> Result<bool> {
    let root = data.root();
    let Some(admitted) = admit(root, Command::Abandon)? else {
        return Ok(false);
    };
    judge(&admitted)?;
    let mut marker = admitted.marker.clone();
    // What has to stand until the end: the admitted bytes, or those of the one
    // publication of `back`.
    let mut bytes = admitted.bytes.clone();
    clear_at(data, admitted, &mut |step| gate(Step::Cleanup(step)))?;
    if marker.direction == Direction::Forward {
        marker.direction = Direction::Back;
        bytes = swap::publish(root, &marker, Some(&bytes), &mut |step| {
            gate(Step::Swap(step))
        })?;
    }

    let staging = directory(root, &marker.staging_directory())?;
    let backups = open_backups(root, "backups", &mut |_| Ok(()))?;
    let replaced = match &backups {
        Some(backups) => directory(backups, &marker.pre_restore_directory())?,
        None => None,
    };
    // A stopped run may have left the syncs of its last rename owed.
    for dir in [replaced.as_ref(), staging.as_ref(), Some(root)]
        .into_iter()
        .flatten()
    {
        sync(dir.as_fd(), gate)?;
    }

    let mut route = admitted_route(data, &bytes)?;
    if let Route::MoveBack(states) = route {
        let (Some(staging), Some(replaced)) = (&staging, &replaced) else {
            return Err(refused("a directory of the restore is gone"));
        };
        move_back(root, staging, replaced, &marker, states, gate)?;
        route = admitted_route(data, &bytes)?;
    }
    // R138's check of what was put back is its test for the end.
    if route != Route::CleanUpBack {
        return Err(refused("the replaced state is not back"));
    }

    let (read, identity) = finish::standing(root)?;
    if read != marker {
        return Err(refused("the standing marker changed"));
    }
    if let Some(staging) = &staging {
        gate(Step::EmptyStaging)?;
        staging.remove_contents()?;
        gate(Step::RemoveStaging)?;
        root.remove_empty_child(marker.staging_directory(), staging)?;
    }
    // Also when it was already gone: a stopped run may not have synced that.
    sync(root.as_fd(), gate)?;
    if let Some(backups) = &backups {
        if let Some(replaced) = &replaced {
            gate(Step::RemoveReplaced)?;
            backups.remove_empty_child(marker.pre_restore_directory(), replaced)?;
        }
        sync(backups.as_fd(), gate)?;
    }
    gate(Step::RemoveMarker)?;
    data.check_lock_names().map_err(refused)?;
    recover::remove_marker(root, identity, &bytes)?;
    Ok(true)
}

/// The route from what lies on the disk now, under the marker bytes that this
/// run works from and the lock that still has its names.
fn admitted_route(data: &DataDir, bytes: &[u8]) -> Result<Route> {
    data.check_lock_names().map_err(refused)?;
    let admitted = admit(data.root(), Command::Abandon)?
        .filter(|admitted| admitted.bytes == bytes)
        .ok_or_else(|| refused("the standing marker changed"))?;
    Ok(admitted.route)
}

/// Both phases run in the reverse order of the members, and no replaced member
/// comes back while a staged one is still at a live name.
fn move_back(
    root: &ConfinedDir,
    staging: &ConfinedDir,
    replaced: &ConfinedDir,
    marker: &Marker,
    states: [MemberState; MEMBERS.len()],
    gate: Gate<'_>,
) -> Result<()> {
    let gate = &mut |step: swap::Step<'_>| gate(Step::Swap(step));
    for (member, state) in MEMBERS.iter().zip(states).rev() {
        if state == MemberState::Installed {
            move_member(Phase::In, member, root, staging, gate)?;
        }
    }
    for ((member, state), was_live) in MEMBERS.iter().zip(states).zip(marker.replaced).rev() {
        // A replaced member lies aside once it moved out, and stays there when
        // the staged one moved in.
        let aside = matches!(
            state,
            MemberState::ReplacedArchived | MemberState::Installed
        );
        if was_live && aside {
            move_member(Phase::Out, member, replaced, root, gate)?;
        }
    }
    Ok(())
}

/// The directory at `name`, or nothing where no entry has that name.
fn directory(parent: &ConfinedDir, name: &str) -> Result<Option<ConfinedDir>> {
    match parent.open_dir_no_mount(name) {
        Ok(dir) => Ok(Some(dir)),
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(error.into()),
    }
}

fn sync(fd: BorrowedFd<'_>, gate: Gate<'_>) -> Result<()> {
    swap::sync(fd, &mut |step| gate(Step::Swap(step)))
}

fn refused(reason: impl std::fmt::Display) -> SqliteError {
    io::Error::other(format!("restore abandonment refused: {reason}")).into()
}

#[cfg(test)]
mod tests;
