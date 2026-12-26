//! Resume the archive's seven-member swap under the existing lock. The
//! caller gets the lock back only after the final layout and payload checks.
use super::{
    Command, binding, list_scratch, member_present, read_layout,
    resume::Resumed,
    retained::{self, Manifest},
};
use crate::{
    data_dir::confined::ConfinedDir,
    sqlite::{
        Result,
        restore::{
            layout::MemberState,
            marker::{MEMBERS, Member, archive::ArchiveMarker},
            recover::{Inventory, Route, observed_members, refused, scratch},
            swap::{self, Phase, Step},
        },
    },
};
use std::{ffi::OsString, os::fd::AsFd, path::Path};

type Gate<'a> = &'a mut dyn FnMut(Step<'_>) -> std::io::Result<()>;

/// Complete only the member transfer. Discovery and marker retirement are
/// later actions. On any error the caller must start again with a fresh
/// restart preflight.
pub(in crate::sqlite::restore) fn finish_members(
    resumed: Resumed,
    data_home: &Path,
    project_dir: &Path,
) -> Result<Resumed> {
    finish_at(resumed, data_home, project_dir, || {}, &mut |_| Ok(()))
}

fn finish_at(
    mut resumed: Resumed,
    data_home: &Path,
    project_dir: &Path,
    before_reopen: impl FnOnce(),
    gate: Gate<'_>,
) -> Result<Resumed> {
    let selection = binding::Selection {
        data: &resumed.data,
        data_home,
        project_dir,
    };
    let verify = || {
        binding::verify_with_manifest(&selection, Command::Continue, || {
            Ok(resumed.record.boot_id.clone())
        })?
        .ok_or_else(|| refused("the standing archive marker disappeared"))
    };
    let (admitted, manifest) = verify()?;
    if admitted.layout != resumed.layout || admitted.record != resumed.record {
        return Err(refused("the archive recovery state changed after restart"));
    }

    before_reopen();
    let root = resumed.data.root();
    let marker = &admitted.layout.marker;
    let fields = marker.common();
    let staging = scratch(root, &fields.staging_directory())?;
    let backups = root.open_dir_no_mount("backups")?;
    let replaced = backups.open_dir_no_mount(fields.pre_restore_directory())?;

    // Recheck the complete inventory through the handles used for the moves.
    // In particular, an absent staging directory and an empty one can both
    // select FinalCheck but require different parent syncs.
    let reopened = Inventory {
        live: observed_members(root, member_present)?,
        staging: staging.as_ref().map(checked_scratch_members).transpose()?,
        pre_restore: Some(checked_scratch_members(&replaced)?),
    };
    if admitted.layout.inventory.as_ref() != Some(&reopened) {
        return Err(refused(
            "the archive transfer inventory changed after admission",
        ));
    }

    let states = match admitted.layout.route {
        Route::MoveForward(states) => Some(states),
        Route::FinalCheck => None,
        _ => return Err(refused("the archive recovery route is not forward")),
    };
    let pending = |index| {
        states.is_some_and(|states| {
            matches!(
                states[index],
                MemberState::ReplacedLive | MemberState::ReplacedArchived | MemberState::Staged
            )
        }) && fields.staged[index]
    };
    let member_parent = |index| {
        if pending(index) {
            staging
                .as_ref()
                .ok_or_else(|| refused("the archive staging directory disappeared"))
        } else {
            Ok(root)
        }
    };
    if states.is_some() {
        verify_payload(member_parent, marker, &manifest)?;
    }
    resumed.data.check_lock_names().map_err(refused)?;

    // A previous process can stop after a rename and before either sync.
    // Settle the move's parents even if no members remain to be moved.
    swap::sync(root.as_fd(), gate)?;
    swap::sync(replaced.as_fd(), gate)?;
    if let Some(staging) = &staging {
        swap::sync(staging.as_fd(), gate)?;
    }
    if let Some(states) = states {
        for (member, state) in MEMBERS.iter().zip(states) {
            if state == MemberState::ReplacedLive {
                check_source(root, member)?;
                swap::move_member(Phase::Out, member, root, &replaced, gate)?;
            }
        }
        for (index, member) in MEMBERS.iter().enumerate().filter(|(i, _)| pending(*i)) {
            let from = member_parent(index)?;
            check_source(from, member)?;
            swap::move_member(Phase::In, member, from, root, gate)?;
        }
    }

    let installed = read_layout(root, Command::Continue)?
        .ok_or_else(|| refused("the standing archive marker disappeared"))?;
    if installed.marker != *marker || installed.route != Route::FinalCheck {
        return Err(refused(
            "the archive recovery state changed during transfer",
        ));
    }
    verify_payload(|_| Ok(root), marker, &manifest)?;
    resumed.data.check_lock_names().map_err(refused)?;
    resumed.layout = installed;
    Ok(resumed)
}

fn verify_payload<'a>(
    parent: impl Fn(usize) -> Result<&'a ConfinedDir>,
    marker: &ArchiveMarker,
    manifest: &Manifest,
) -> Result<()> {
    let fields = marker.common();
    if retained::hash_member_database(parent(0)?)? != fields.database_sha256 {
        return Err(refused(
            "the archive transfer database is not the staged one",
        ));
    }
    if retained::read_member_generation(parent(6)?)? != fields.generation {
        return Err(refused(
            "the archive transfer generation is not the marker's",
        ));
    }
    retained::verify_swap_directories(parent, marker, manifest)
}

fn checked_scratch_members(dir: &ConfinedDir) -> Result<Vec<OsString>> {
    let mut members = observed_members(dir, member_present)?;
    members.sort();
    if members != list_scratch(dir)? {
        return Err(refused(
            "the archive transfer scratch inventory has unexpected or changed entries",
        ));
    }
    Ok(members)
}

fn check_source(parent: &ConfinedDir, member: &Member) -> Result<()> {
    if !member_present(parent, member)? {
        return Err(refused(format_args!(
            "the source member {} disappeared",
            member.name
        )));
    }
    Ok(())
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests;
