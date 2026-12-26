//! R138's ordinary layout table, over observations made by the caller under
//! the restore lock. The caller checks entry types and confinement before
//! counting a member as present. A layout the table accepts allows no change
//! by itself.
use super::{
    Result,
    marker::{CommonFields, MEMBERS, Marker, archive::ArchiveMarker},
};
use std::{ffi::OsString, io};

#[derive(Debug, Clone, Copy)]
pub(super) enum RecoveryRead {
    Forward,
    /// Supply this only after the separate R138 back-end check ruled out
    /// cleanup. That check precedes enumeration of ordinary staging names.
    BackBeforeEnd,
}

pub(super) struct Observed<'a> {
    pub(super) live: &'a [OsString],
    /// `None` means the directory is absent. An empty slice means it exists.
    pub(super) staging: Option<&'a [OsString]>,
    pub(super) pre_restore: Option<&'a [OsString]>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum MemberState {
    ReplacedLive,
    ReplacedArchived,
    Staged,
    Installed,
    Kept,
    Absent,
}

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Classification {
    Ordinary([MemberState; MEMBERS.len()]),
    /// Route to the separate forward-final check. No layout has been accepted.
    ForwardStagingMissing,
}

pub(super) fn classify(
    marker: &Marker,
    read: RecoveryRead,
    observed: Observed<'_>,
) -> Result<Classification> {
    marker.check()?;
    table(marker.common(), read, observed)
}

/// The same table for an archive marker, which is checked when it is made.
pub(super) fn classify_archive(
    marker: &ArchiveMarker,
    read: RecoveryRead,
    observed: Observed<'_>,
) -> Result<Classification> {
    table(marker.common(), read, observed)
}

/// Private, so that only the fields of a checked marker reach it.
fn table(
    fields: CommonFields<'_>,
    read: RecoveryRead,
    observed: Observed<'_>,
) -> Result<Classification> {
    let staging = match (read, observed.staging) {
        (RecoveryRead::Forward, None) => return Ok(Classification::ForwardStagingMissing),
        (RecoveryRead::BackBeforeEnd, None) => {
            return Err(refused("staging is absent before abandonment has ended"));
        }
        (_, Some(names)) => scratch_members(names, "staging")?,
    };
    let pre_restore = observed
        .pre_restore
        .ok_or_else(|| refused("the pre-restore directory is absent"))?;
    let archived = scratch_members(pre_restore, "pre-restore")?;
    let full = fields.staged[3];
    let mut states = [MemberState::Absent; MEMBERS.len()];

    for (index, member) in MEMBERS.iter().enumerate() {
        let kept = !full && matches!(member.name, "blobs" | "repos");
        let live = observed.live.iter().any(|name| name == member.name);
        let places = (live, staging[index], archived[index]);
        states[index] = member_state(fields.replaced[index], fields.staged[index], kept, places)
            .ok_or_else(|| {
                let (live, staging, archived) = places;
                refused(format_args!(
                    "unexpected placement for {} (live={live}, staging={staging}, pre-restore={archived})",
                    member.name
                ))
            })?;
    }

    if let Some(installed) = states
        .iter()
        .position(|state| *state == MemberState::Installed)
    {
        // These can only be replaced members. Name a live SQLite companion
        // before the general phase refusal so it can be identified directly.
        for name in ["orch.db-wal", "orch.db-shm"] {
            if observed.live.iter().any(|entry| entry == name) {
                return Err(refused(format_args!(
                    "{name} is live beside installed {}",
                    MEMBERS[installed].name
                )));
            }
        }
        if let Some(old) = states
            .iter()
            .position(|state| *state == MemberState::ReplacedLive)
        {
            return Err(refused(format_args!(
                "{} is installed while replaced {} is still live",
                MEMBERS[installed].name, MEMBERS[old].name
            )));
        }
    }

    // R138 also fixes the order inside each phase. `--abandon` moves back in the
    // reverse order, so this holds for the forward reads alone.
    if matches!(read, RecoveryRead::Forward) {
        if let Some((later, earlier)) = moved_ahead(fields.replaced, &states, |state| {
            state != MemberState::ReplacedLive
        }) {
            return Err(refused(format_args!(
                "{later} is moved out while {earlier} before it is still live"
            )));
        }
        if let Some((later, earlier)) = moved_ahead(fields.staged, &states, |state| {
            state == MemberState::Installed
        }) {
            return Err(refused(format_args!(
                "{later} is installed while {earlier} before it is still in staging"
            )));
        }
    }

    Ok(Classification::Ordinary(states))
}

/// Of the members that one phase moves, the first that is moved although an
/// earlier one is not, and that earlier one.
fn moved_ahead(
    moves: [bool; MEMBERS.len()],
    states: &[MemberState; MEMBERS.len()],
    moved: fn(MemberState) -> bool,
) -> Option<(&'static str, &'static str)> {
    let mut waiting = None;
    for ((member, moves), &state) in MEMBERS.iter().zip(moves).zip(states) {
        if !moves {
            continue;
        }
        if !moved(state) {
            waiting.get_or_insert(member.name);
        } else if let Some(earlier) = waiting {
            return Some((member.name, earlier));
        }
    }
    None
}

/// The tuple is presence at the live name, in staging and in pre-restore.
fn member_state(
    replaced: bool,
    staged: bool,
    kept: bool,
    places: (bool, bool, bool),
) -> Option<MemberState> {
    use MemberState::*;
    match (replaced, staged, kept, places) {
        (true, true, false, (true, true, false)) | (true, false, false, (true, false, false)) => {
            Some(ReplacedLive)
        }
        (true, true, false, (false, true, true)) | (true, false, false, (false, false, true)) => {
            Some(ReplacedArchived)
        }
        (true, true, false, (true, false, true)) | (false, true, false, (true, false, false)) => {
            Some(Installed)
        }
        (false, true, false, (false, true, false)) => Some(Staged),
        (false, false, true, (_, false, false)) => Some(Kept),
        (false, false, false, (false, false, false)) => Some(Absent),
        _ => None,
    }
}

fn scratch_members(names: &[OsString], directory: &str) -> Result<[bool; MEMBERS.len()]> {
    let mut present = [false; MEMBERS.len()];
    for name in names {
        let index = MEMBERS
            .iter()
            .position(|member| name == member.name)
            .ok_or_else(|| refused(format_args!("unexpected name in {directory}: {name:?}")))?;
        present[index] = true;
    }
    Ok(present)
}

fn refused(reason: impl std::fmt::Display) -> crate::sqlite::SqliteError {
    io::Error::other(format!("restore layout refused: {reason}")).into()
}

#[cfg(test)]
mod tests;
