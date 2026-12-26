//! An archive import's recovery (R115 at the R138 boundary), which nothing
//! calls. [`read_layout`] reads the marker and where the members lie;
//! [`binding::verify`] adds the checks of the destination, the recovery record,
//! the retained input and the discovery entries. These reads write nothing and
//! admit nothing. A caller that acts on them still owes, under the data
//! directory lock, the holder record before them and the syncs that come before
//! any change. [`writer`] writes the recovery record and nothing else.
//! [`resume`] keeps that order for a restart of `--continue`, up to its first
//! restore action.
pub(in crate::sqlite::restore) mod binding;
pub(in crate::sqlite::restore) mod record;
pub(in crate::sqlite::restore) mod resume;
mod retained;
pub(in crate::sqlite::restore) mod writer;

use super::{Command, Route, observe, refused, standing};
use crate::{
    data_dir::confined::ConfinedDir,
    sqlite::{
        Result,
        restore::{
            layout::classify_archive,
            marker::{
                Direction,
                archive::{ArchiveDirection, ArchiveMarker},
            },
        },
    },
};

/// What one read found. It holds no temporary file to remove and no lock, and
/// [`super::clear_at`] does not take it.
#[derive(Debug)]
pub(in crate::sqlite::restore) struct LayoutRead {
    pub(in crate::sqlite::restore) marker: ArchiveMarker,
    /// Where the layout leads `command`. It is no permission to go there.
    pub(in crate::sqlite::restore) route: Route,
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
    let route = observe(
        root,
        command,
        direction,
        marker.common(),
        &|read, observed| classify_archive(&marker, read, observed),
    )?;
    // `discovery` is published only after the final layout check.
    if marker.direction() == ArchiveDirection::Discovery && route != Route::FinalCheck {
        return Err(refused(
            "discovery publication has begun but members are still to be moved",
        ));
    }
    Ok(Some(LayoutRead { marker, route }))
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests;
