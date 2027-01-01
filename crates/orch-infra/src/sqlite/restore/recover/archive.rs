//! An archive import's recovery (R115 at the R138 boundary). [`read_layout`] reads the marker and where the members lie;
//! [`binding::verify`] adds the checks of the destination, the recovery record,
//! the retained input and the discovery entries. These reads write nothing and
//! admit nothing. A caller that acts on them still owes, under the data
//! directory lock, the holder record before them and the syncs that come before
//! any change. [`writer`] writes the recovery record and nothing else.
//! [`resume`] keeps that order for a restart of `--continue`, up to its first
//! restore action.
pub(in crate::sqlite::restore) mod abandon;
pub(in crate::sqlite::restore) mod binding;
pub(in crate::sqlite::restore) mod publish;
pub(in crate::sqlite::restore) mod record;
pub(in crate::sqlite::restore) mod resume;
mod retained;
pub(in crate::sqlite::restore) mod retire;
pub(in crate::sqlite::restore) mod transfer;
pub(in crate::sqlite::restore) mod writer;

use super::{Command, Inventory, Route, mount_refusal, observe, refused, standing};
use crate::{
    data_dir::{
        DataDir,
        confined::{ConfinedDir, ConfinedError, FileAccess},
    },
    sqlite::{
        Result,
        restore::{
            layout::classify_archive,
            marker::{
                Direction, MEMBERS, Member,
                archive::{ArchiveDirection, ArchiveMarker},
            },
        },
    },
};

use std::{
    ffi::{OsStr, OsString},
    io,
    os::unix::ffi::OsStrExt,
    path::Path,
};

/// Continue a fresh import after its first marker was published. A missing
/// marker here is a failure, unlike an explicit recovery with no marker.
pub(in crate::sqlite::restore) fn resume_published(
    data: DataDir,
    data_home: &Path,
    project_dir: &Path,
) -> std::result::Result<DataDir, resume::ResumeError> {
    let resumed = resume::resume_held(data, data_home, project_dir)?
        .ok_or_else(|| refused("the published archive marker disappeared"))?;
    Ok(complete(resumed, data_home, project_dir)?)
}

/// Finish either the first run or a restart with its original lock, including
/// retirement after discovery and marker removal are durable.
pub(in crate::sqlite::restore) fn complete(
    resumed: resume::Resumed,
    data_home: &Path,
    project_dir: &Path,
) -> Result<DataDir> {
    let finished = transfer::finish_members(resumed, data_home, project_dir)?;
    let data = publish::publish_discovery(finished, data_home, project_dir)?;
    retire::retire_held(&data)?;
    Ok(data)
}

fn member_present(parent: &ConfinedDir, member: &Member) -> Result<bool> {
    let opened = if member.directory {
        parent.open_dir_no_mount(member.name).map(drop)
    } else {
        parent
            .open_file_no_mount(member.name, FileAccess::Untrusted)
            .map(drop)
    };
    // Treat only a missing name as absence. A mount, link or wrong type refuses
    // even if this member will not supply the incoming payload.
    match opened {
        Ok(()) => Ok(true),
        Err(ConfinedError::Io(error)) if error.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(ConfinedError::Io(error))
            if member.directory && error.kind() == io::ErrorKind::NotADirectory =>
        {
            Err(ConfinedError::WrongType(member.name.into()).into())
        }
        Err(error) => Err(mount_refusal(
            member.name,
            error,
            "remove the mount crossing while stopped",
        )),
    }
}

fn list_scratch(dir: &ConfinedDir) -> std::result::Result<Vec<OsString>, ConfinedError> {
    let mut entries = dir.entries()?;
    bounded_names(
        entries.iter().map(|entry| entry.map_err(io::Error::from)),
        |entry| OsStr::from_bytes(entry.file_name().to_bytes()),
    )
}

/// An accepted inventory contains only distinct fixed names. Keep the first
/// unexpected name for the layout diagnostic, then stop reading the directory.
fn bounded_names<T>(
    entries: impl Iterator<Item = io::Result<T>>,
    name: impl Fn(&T) -> &OsStr,
) -> std::result::Result<Vec<OsString>, ConfinedError> {
    let mut names = Vec::new();
    for entry in entries {
        let entry = entry?;
        let name = name(&entry);
        if name == "." || name == ".." {
            continue;
        }
        if names.iter().any(|seen| seen == name) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "duplicate archive scratch entry",
            )
            .into());
        }
        names.push(name.to_owned());
        if !MEMBERS.iter().any(|member| name == member.name) {
            break;
        }
    }
    names.sort();
    Ok(names)
}

/// What one read found. It holds no temporary file to remove and no lock, and
/// [`super::clear_at`] does not take it.
#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite::restore) struct LayoutRead {
    pub(in crate::sqlite::restore) marker: ArchiveMarker,
    /// Where the layout leads `command`. It is no permission to go there.
    pub(in crate::sqlite::restore) route: Route,
    inventory: Option<Inventory>,
}

/// None means nothing has the standing marker's name. A plain marker is refused
/// here as an archive marker is by [`super::admit`].
pub(in crate::sqlite::restore) fn read_layout(
    root: &ConfinedDir,
    command: Command,
) -> Result<Option<LayoutRead>> {
    let Some(bytes) = standing(root)? else {
        return Ok(None);
    };
    let marker = ArchiveMarker::decode(&bytes)?;
    let direction = match marker.direction() {
        ArchiveDirection::Discovery if command == Command::Abandon => {
            return Err(refused("discovery publication has begun; use --continue"));
        }
        ArchiveDirection::Forward | ArchiveDirection::Discovery => Direction::Forward,
        ArchiveDirection::Back => Direction::Back,
    };
    let (route, inventory) = observe(
        root,
        command,
        direction,
        marker.common(),
        member_present,
        list_scratch,
        &|read, observed| classify_archive(&marker, read, observed),
    )?;
    // `discovery` is published only after the final layout check.
    if marker.direction() == ArchiveDirection::Discovery && route != Route::FinalCheck {
        return Err(refused(
            "discovery publication has begun but members are still to be moved",
        ));
    }
    Ok(Some(LayoutRead {
        marker,
        route,
        inventory,
    }))
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests;

#[cfg(test)]
#[cfg(target_os = "linux")]
mod s8_tests;

#[cfg(test)]
#[cfg(target_os = "linux")]
mod db_export_import;
