//! R138's `--abandon` of an archive import, up to the discovery transition.
//! It takes the data directory lock, publishes the holder and
//! verifies what `--continue` would, the drift of the two discovery entries
//! apart: those are left as they are, and so is the recovery record. Each stage
//! is taken from what lies on the disk, so a stopped run is finished by running
//! this again. SQLite opens nothing.
//!
//! The order is that of the plain restore's abandonment, which reads only its
//! own marker: the eligible temporary marker files, the direction `back`, the
//! staged members to staging and the replaced ones to their live names, then the
//! staging directory, the directory for the replaced state and the marker.
//! Everything is verified again before the first of those removals. The recovery
//! scratch is then retired under the same lock.
use super::{
    super::{remove_temporaries, scratch, standing, temporaries},
    Command,
    binding::{self, Selection, Verified},
    read_layout,
    record::BootId,
    resume::ResumeError,
    retire::retire_held,
};
use crate::{
    data_dir::{
        DataDir, Holder,
        confined::{ConfinedDir, EntryIdentity, FileAccess},
        stopped::StoppedGuard,
    },
    sqlite::{
        Result, SqliteError,
        restore::{
            abandon_restore::Step,
            layout::MemberState,
            marker::{
                self, MEMBERS,
                archive::{ArchiveDirection, ArchiveMarker},
            },
            recover::{self, Route, refused},
            swap::{self, Phase, move_member},
            sweep::open_backups,
        },
    },
};
use std::{
    ffi::OsStr,
    io,
    os::fd::{AsFd, BorrowedFd},
    path::Path,
};

type Gate<'a> = &'a mut dyn FnMut(Step<'_>) -> io::Result<()>;

/// Put the replaced state back and hand the still locked data directory on.
/// None means nothing has the standing marker's name, and then nothing but the
/// holder record was written. The destination comes from the owner's own
/// selection. On any error the caller starts again.
pub(in crate::sqlite::restore) fn abandon(
    data_dir: &Path,
    holder: &Holder,
    data_home: &Path,
    project_dir: &Path,
) -> std::result::Result<Option<DataDir>, ResumeError> {
    let data = StoppedGuard::acquire(data_dir)?.recover(holder)?;
    abandon_held(data, data_home, project_dir)
}

/// Use custody already acquired by the recovery caller. A finished undo
/// retires the scratch before returning that same lock.
pub(in crate::sqlite::restore) fn abandon_held(
    data: DataDir,
    data_home: &Path,
    project_dir: &Path,
) -> std::result::Result<Option<DataDir>, ResumeError> {
    let data = held_at(data, data_home, project_dir, BootId::current, &mut |_| {
        Ok(())
    })?;
    if let Some(data) = &data {
        retire_held(data)?;
    }
    Ok(data)
}

#[cfg(all(test, target_os = "linux"))]
pub(super) fn abandon_at(
    data_dir: &Path,
    holder: &Holder,
    data_home: &Path,
    project_dir: &Path,
    boot: impl FnOnce() -> Result<BootId>,
    gate: Gate<'_>,
) -> std::result::Result<Option<DataDir>, ResumeError> {
    // The holder stands before anything of the restore is read.
    let data = StoppedGuard::acquire(data_dir)?.recover(holder)?;
    held_at(data, data_home, project_dir, boot, gate)
}

fn held_at(
    data: DataDir,
    data_home: &Path,
    project_dir: &Path,
    boot: impl FnOnce() -> Result<BootId>,
    gate: Gate<'_>,
) -> std::result::Result<Option<DataDir>, ResumeError> {
    data.check_lock_names()?;
    if !data
        .root()
        .has_entry(OsStr::new(marker::NAME))
        .map_err(SqliteError::from)?
    {
        return Ok(None);
    }
    let abandonment = Abandonment {
        selection: Selection {
            data: &data,
            data_home,
            project_dir,
        },
        boot: boot()?,
    };
    abandonment.run(gate)?;
    Ok(Some(data))
}

/// The owner's selection and the boot of this run.
struct Abandonment<'a> {
    selection: Selection<'a>,
    boot: BootId,
}

impl Abandonment<'_> {
    /// Every check of recovery, afresh. It refuses a `discovery` marker.
    fn verify(&self) -> Result<Verified> {
        binding::verify_with_boot(&self.selection, Command::Abandon, || Ok(self.boot.clone()))?
            .ok_or_else(|| refused("the standing archive marker disappeared"))
    }

    fn run(&self, gate: Gate<'_>) -> Result<()> {
        let data = self.selection.data;
        let root = data.root();
        let admitted = self.verify()?;
        let temporaries = temporaries(root)?;
        data.check_lock_names().map_err(refused)?;
        remove_temporaries(root, temporaries, &mut |step| gate(Step::Cleanup(step)))?;

        // What has to stand until the end: these bytes, or those of the one
        // publication of `back`.
        let mut bytes =
            standing(root)?.ok_or_else(|| refused("the standing archive marker disappeared"))?;
        let current = self.verify()?;
        let mut marker = ArchiveMarker::decode(&bytes)?;
        if marker != admitted.layout.marker
            || marker != current.layout.marker
            || admitted.layout.route != current.layout.route
            || !same_destination(&admitted, &current)?
        {
            return Err(refused("recovery observations changed after admission"));
        }
        if marker.direction() == ArchiveDirection::Forward {
            marker = marker.back()?;
            bytes = swap::archive::publish(data, &marker, Some(&bytes), &mut |step| {
                gate(Step::Swap(step))
            })?;
        }

        let fields = marker.common();
        let staging = scratch(root, &fields.staging_directory())?;
        let backups = open_backups(root, "backups", &mut |_| Ok(()))?;
        let replaced = match &backups {
            Some(backups) => scratch(backups, &fields.pre_restore_directory())?,
            None => None,
        };
        // A stopped run may have left the syncs of its last rename owed.
        for dir in [replaced.as_ref(), staging.as_ref(), Some(root)]
            .into_iter()
            .flatten()
        {
            sync(dir.as_fd(), gate)?;
        }

        let mut next = route(data, &bytes)?;
        if let Route::MoveBack(states) = next {
            let (Some(staging), Some(replaced)) = (&staging, &replaced) else {
                return Err(refused("a directory of the restore is gone"));
            };
            move_back(root, staging, replaced, fields.replaced, states, gate)?;
            next = route(data, &bytes)?;
        }
        // R138's check of what was put back is its test for the end.
        if next != Route::CleanUpBack {
            return Err(refused("the replaced state is not back"));
        }
        // Nothing that could still be needed goes before all of this holds.
        let verified = self.verify()?;
        if verified.layout.marker != marker || !same_destination(&admitted, &verified)? {
            return Err(refused("recovery observations changed during abandonment"));
        }

        let identity =
            EntryIdentity::of(&root.open_file_no_mount(marker::NAME, FileAccess::Untrusted)?)?;
        if let Some(staging) = &staging {
            gate(Step::EmptyStaging)?;
            data.check_lock_names().map_err(refused)?;
            staging.remove_contents()?;
            gate(Step::RemoveStaging)?;
            root.remove_empty_child(fields.staging_directory(), staging)?;
        }
        // Also when it was already gone: a stopped run may not have synced that.
        sync(root.as_fd(), gate)?;
        if let Some(backups) = &backups {
            if let Some(replaced) = &replaced {
                gate(Step::RemoveReplaced)?;
                backups.remove_empty_child(fields.pre_restore_directory(), replaced)?;
            }
            sync(backups.as_fd(), gate)?;
        }
        gate(Step::RemoveMarker)?;
        data.check_lock_names().map_err(refused)?;
        recover::remove_marker(root, identity, &bytes)?;
        sync(root.as_fd(), gate).map_err(|error| {
            io::Error::other(format!(
                "restore abandonment: the replaced state is back and the marker is removed, \
                 but its removal may not be durable: {error}"
            ))
            .into()
        })
    }
}

/// What the members' moves leave untouched: the record, the destination and the
/// scratch that holds the retained input.
fn same_destination(admitted: &Verified, current: &Verified) -> Result<bool> {
    Ok(admitted.record == current.record
        && admitted.observed == current.observed
        && binding::identity(&admitted.scratch)? == binding::identity(&current.scratch)?)
}

/// The route from what lies on the disk now, under the marker bytes that this
/// run works from and the lock that still has its names.
fn route(data: &DataDir, bytes: &[u8]) -> Result<Route> {
    data.check_lock_names().map_err(refused)?;
    let layout = read_layout(data.root(), Command::Abandon)?
        .ok_or_else(|| refused("the standing archive marker disappeared"))?;
    recover::verify_marker(data.root(), bytes)?;
    Ok(layout.route)
}

/// R138's order, as the plain restore's abandonment has it: both phases run in
/// the reverse order of the members, and no replaced member comes back while a
/// staged one is still at a live name.
fn move_back(
    root: &ConfinedDir,
    staging: &ConfinedDir,
    replaced: &ConfinedDir,
    was_live: [bool; MEMBERS.len()],
    states: [MemberState; MEMBERS.len()],
    gate: Gate<'_>,
) -> Result<()> {
    let gate = &mut |step: swap::Step<'_>| gate(Step::Swap(step));
    for (member, state) in MEMBERS.iter().zip(states).rev() {
        if state == MemberState::Installed {
            move_member(Phase::In, member, root, staging, gate)?;
        }
    }
    for ((member, state), was_live) in MEMBERS.iter().zip(states).zip(was_live).rev() {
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

fn sync(fd: BorrowedFd<'_>, gate: Gate<'_>) -> Result<()> {
    swap::sync(fd, &mut |step| gate(Step::Swap(step)))
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests;
