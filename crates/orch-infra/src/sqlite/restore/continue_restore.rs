//! Switched-off T23 restore: R138 `--continue` of a plain restore. Nothing calls
//! this.
//!
//! It locks the existing `orch.lock` without creating anything and publishes the
//! holder before it reads the restore (P1). Under a `forward` marker it removes
//! the temporary marker files, finishes every move out and only then every move
//! in, and ends with step 5, also where the staging directory is already gone.
//! `orch.db` and the `generation` file are read as files and SQLite opens
//! nothing. A step that fails before marker removal leaves it for the next
//! `--continue`.
//!
//! [`recover::admit`] decides what is refused: an abandonment, a layout no step
//! leaves, a marker of a newer orch and an archive import's marker, since none of
//! R115's discovery checks is made here. The restore report and D-1's
//! recomputation are not built.
use super::{
    GENERATION, Result, SqliteError, finish, hash_database_file,
    layout::MemberState,
    marker::{self, MEMBERS, Marker},
    read_generation_file,
    recover::{self, Admitted, Boundary, Command, Route, admit, clear_at},
    swap::{self, Phase, move_member},
    sweep::{is_temporary, own_file},
};
use crate::data_dir::{
    DataDir, DataDirError, Holder,
    confined::{ConfinedDir, ConfinedError, EntryIdentity, FileAccess},
    stopped::StoppedGuard,
};
use std::{
    io,
    os::fd::{AsFd, BorrowedFd},
    path::Path,
};

/// Each effect on the disk passes this before it happens, as in the swap.
#[derive(Debug)]
pub(super) enum Step<'a> {
    Cleanup(recover::Step<'a>),
    Move(swap::Step<'a>),
    End(finish::Step<'a>),
}

type Gate<'a> = &'a mut dyn FnMut(Step<'_>) -> io::Result<()>;

/// Custody stays apart, so that a held directory keeps its holder and exit code.
#[derive(Debug, thiserror::Error)]
pub(crate) enum ContinueError {
    #[error(transparent)]
    Custody(#[from] DataDirError),
    #[error(transparent)]
    Restore(#[from] SqliteError),
}

/// The restore that was finished, with the data directory still locked.
#[derive(Debug)]
pub(crate) struct Continued {
    pub data: DataDir,
    /// What the report reads: the lineage, the generation, where the replaced
    /// state lies and the confirmation as it was given.
    pub marker: Marker,
}

/// Nothing is asked again (D-1.2). `None` means nothing has the standing
/// marker's name: no restore is unfinished, only the holder record was written
/// and any leftover is for [`super::sweep`].
pub(crate) fn continue_restore(
    data_dir: &Path,
    holder: &Holder,
) -> std::result::Result<Option<Continued>, ContinueError> {
    continue_at(data_dir, holder, &mut |_| Ok(()))
}

pub(super) fn continue_at(
    data_dir: &Path,
    holder: &Holder,
    gate: Gate<'_>,
) -> std::result::Result<Option<Continued>, ContinueError> {
    let guard = StoppedGuard::acquire(data_dir)?;
    let (data, marker) =
        continue_held(guard, holder, &mut |_| Ok(()), &mut |_, step| gate(step))?;
    Ok(marker.map(|marker| Continued { data, marker }))
}

/// [`continue_at`] under a lock that the caller already holds. `judge` sees what
/// was admitted before the first effect and may refuse it. The marker has to
/// keep the bytes that it saw until the end. The data directory stays locked
/// for the caller's last custody check, even when there was no marker.
pub(super) fn continue_held(
    guard: StoppedGuard,
    holder: &Holder,
    judge: &mut dyn FnMut(&Admitted<'_>) -> io::Result<()>,
    gate: &mut dyn FnMut(Boundary, Step<'_>) -> io::Result<()>,
) -> std::result::Result<(DataDir, Option<Marker>), ContinueError> {
    // The holder stands before anything of the restore is read.
    let data = guard.recover(holder)?;
    let Some(admitted) = admit(data.root(), Command::Continue)? else {
        return Ok((data, None));
    };
    judge(&admitted).map_err(SqliteError::from)?;
    let bytes = admitted.bytes.clone();
    let before_unlink: Gate<'_> = &mut |step| gate(Boundary::BeforeUnlink, step);
    if let Route::MoveForward(states) = admitted.route {
        let marker = admitted.marker.clone();
        check_names(&data)?;
        clear_at(&data, admitted, &mut |step| {
            before_unlink(Step::Cleanup(step))
        })?;
        finish_moves(data.root(), &marker, states, before_unlink)?;
    }
    let marker = conclude(&data, &bytes, before_unlink)?;
    sync(data.root().as_fd(), &mut |step| {
        gate(Boundary::FinalSync, step)
    })
    .map_err(|error| {
        io::Error::other(format!(
            "restore continue: the marker is removed, but its removal may not be durable: {error}"
        ))
    })
    .map_err(SqliteError::from)?;
    Ok((data, Some(marker)))
}

/// R138's swap from where it stopped: every replaced member that is still live
/// goes aside, and only then does each staged member that is not in yet come to
/// its live name.
fn finish_moves(
    root: &ConfinedDir,
    marker: &Marker,
    states: [MemberState; MEMBERS.len()],
    gate: Gate<'_>,
) -> Result<()> {
    let staging = root.open_dir_no_mount(marker.staging_directory())?;
    let replaced = replaced_directory(root, marker)?;
    // The stopped run may not have synced its last move. No other is made first.
    for dir in [&staging, &replaced, root] {
        swap::sync(dir.as_fd(), &mut |step| gate(Step::Move(step)))?;
    }
    for (member, state) in MEMBERS.iter().zip(states) {
        if state == MemberState::ReplacedLive {
            move_member(Phase::Out, member, root, &replaced, &mut |step| {
                gate(Step::Move(step))
            })?;
        }
    }
    for ((member, state), staged) in MEMBERS.iter().zip(states).zip(marker.staged) {
        if staged && state != MemberState::Installed {
            move_member(Phase::In, member, &staging, root, &mut |step| {
                gate(Step::Move(step))
            })?;
        }
    }
    Ok(())
}

/// Step 5 and what follows it, the marker last. `bytes` are the admitted
/// marker's.
fn conclude(data: &DataDir, bytes: &[u8], gate: Gate<'_>) -> Result<Marker> {
    let root = data.root();
    // Only this file is removed at the end: another one by its name stays.
    let file = root.open_file_no_mount(marker::NAME, FileAccess::Untrusted)?;
    let identity = EntryIdentity::of(&file)?;
    // Admission reads the layout again. `FinalCheck` is the final one: every
    // staged member at its live name, every replaced one aside and no log beside
    // them.
    let Some(Admitted {
        marker,
        bytes: standing,
        route: Route::FinalCheck,
        ..
    }) = admit(root, Command::Continue)?
    else {
        return Err(refused("the final layout is not in place"));
    };
    if standing != bytes {
        return Err(refused("the marker's bytes changed after it was admitted"));
    }
    check_state(root, &marker)?;

    // The marker is all that tells of an unfinished restore, so nothing goes
    // until what was just read is synced.
    sync(replaced_directory(root, &marker)?.as_fd(), gate)?;
    check_names(data)?;
    // Its first act is the data directory's sync, and its last one also covers a
    // staging directory that a stopped run removed and did not sync.
    clear_temporaries(root, gate)?;
    let staging_name = marker.staging_directory();
    match root.open_dir_no_mount(&staging_name) {
        Ok(staging) => {
            gate(Step::End(finish::Step::RemoveStaging))?;
            root.remove_empty_child(&staging_name, &staging)?;
            sync(root.as_fd(), gate)?;
        }
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
        Err(error) => return Err(error.into()),
    }
    gate(Step::End(finish::Step::RemoveMarker))?;
    check_names(data)?;
    recover::remove_marker(root, identity, bytes)?;
    Ok(marker)
}

/// The database and the generation at their live names are the ones the marker
/// records. Both are read as files (R102).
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

/// [`clear_at`] refuses a `FinalCheck`, since step 5 must pass first. Here it
/// has, so its removal is made: every eligible file is checked before any goes,
/// none is read, and the data directory is synced before and after, also with
/// none to remove.
fn clear_temporaries(root: &ConfinedDir, gate: Gate<'_>) -> Result<()> {
    let mut temporaries = Vec::new();
    for name in root.list()? {
        if name.to_str().is_some_and(is_temporary)
            && let Some(file) = own_file(root, &name)?
        {
            temporaries.push((name, EntryIdentity::of(&file)?));
        }
    }
    gate(Step::Cleanup(recover::Step::Sync(root.as_fd())))?;
    root.sync()?;
    for (name, identity) in temporaries {
        gate(Step::Cleanup(recover::Step::Remove(&name)))?;
        if !root.remove_recorded_file(&name, identity)? {
            return Err(refused(format_args!("temporary marker changed: {name:?}")));
        }
    }
    gate(Step::Cleanup(recover::Step::Sync(root.as_fd())))?;
    Ok(root.sync()?)
}

fn replaced_directory(root: &ConfinedDir, marker: &Marker) -> Result<ConfinedDir> {
    Ok(root
        .open_dir_no_mount("backups")?
        .open_dir_no_mount(marker.pre_restore_directory())?)
}

/// The data directory's path and `orch.lock` still name what is held.
fn check_names(data: &DataDir) -> Result<()> {
    data.check_lock_names().map_err(refused)
}

fn sync(fd: BorrowedFd<'_>, gate: Gate<'_>) -> Result<()> {
    gate(Step::End(finish::Step::Sync(fd)))?;
    Ok(nix::unistd::fsync(fd).map_err(io::Error::from)?)
}

fn refused(reason: impl std::fmt::Display) -> SqliteError {
    io::Error::other(format!("restore continue refused: {reason}")).into()
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests;
