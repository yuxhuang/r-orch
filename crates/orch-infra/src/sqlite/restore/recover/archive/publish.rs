//! R115's last actions of an archive import's `--continue`: the two discovery
//! entries and then the marker's removal, under the lock that the restart took.
//! It moves no member, leaves the recovery scratch in place and opens no database.
//!
//! The marker turns to `discovery` before either entry is written. An entry is
//! staged as an unnamed file beside its name, synced, bound in the recovery
//! record and only then linked, never over an entry that stands. The project
//! record and its parent are durable before the pointer is looked at. A stopped
//! run leaves nothing of an unlinked entry, so another restart is all it takes.
//! An error authorizes nothing and undoes nothing: discovery goes forward only.
use super::{
    Command, LayoutRead,
    binding::{self, Found, Selection, Verified},
    record::{BootId, Expected, Record},
    resume::Resumed,
    writer::{self, Staged},
};
use crate::{
    data_dir::{
        DataDir,
        confined::{ConfinedDir, ConfinedError, EntryIdentity, FileAccess},
    },
    sqlite::{
        Result,
        restore::{
            marker::{
                self,
                archive::{ArchiveDirection, ArchiveMarker},
            },
            recover::{self, Route, refused},
            swap,
        },
    },
};
use nix::sys::stat::{Mode, fstat};
use std::{
    ffi::OsStr,
    fs::File,
    io,
    os::{
        fd::{AsFd, BorrowedFd},
        unix::fs::FileExt,
    },
    path::Path,
};

/// The two discovery entries, in the order in which they are published.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Entry {
    ProjectRecord,
    Pointer,
}

impl Entry {
    const fn what(self) -> &'static str {
        match self {
            Self::ProjectRecord => "project record",
            Self::Pointer => "project pointer",
        }
    }

    const fn mode(self) -> nix::libc::mode_t {
        match self {
            Self::ProjectRecord => 0o600,
            Self::Pointer => 0o644,
        }
    }

    fn expected(self, record: &Record) -> Expected {
        match self {
            Self::ProjectRecord => record.project_record,
            Self::Pointer => record.pointer,
        }
    }

    /// The entry's name and what it holds.
    fn named(self, record: &Record) -> Result<(String, String)> {
        Ok(match self {
            Self::ProjectRecord => (
                binding::record_name(&record.project_id),
                binding::record_mapping(&record.data_dir.path)?,
            ),
            Self::Pointer => (
                binding::POINTER.to_owned(),
                binding::pointer_mapping(&record.project_id),
            ),
        })
    }
}

/// Each step that changes or syncs something passes this before it happens.
#[derive(Debug)]
pub(super) enum Step<'a> {
    Marker(swap::Step<'a>),
    Stage(Entry),
    Record(writer::Step<'a>),
    Link(Entry),
    Sync(BorrowedFd<'a>),
    RemoveStaging,
    RemoveMarker,
}

type Gate<'a> = &'a mut dyn FnMut(Step<'_>) -> io::Result<()>;

/// Take a restart whose members are all in place to the end of discovery, and
/// hand the still locked data directory back. On any error the caller starts
/// again with a fresh restart.
pub(in crate::sqlite::restore) fn publish_discovery(
    resumed: Resumed,
    data_home: &Path,
    project_dir: &Path,
) -> Result<DataDir> {
    publish_at(resumed, data_home, project_dir, &mut |_| Ok(()))
}

pub(super) fn publish_at(
    resumed: Resumed,
    data_home: &Path,
    project_dir: &Path,
    gate: Gate<'_>,
) -> Result<DataDir> {
    let Resumed {
        data,
        layout,
        record,
    } = resumed;
    let publication = Publication {
        selection: Selection {
            data: &data,
            data_home,
            project_dir,
        },
        boot: record.boot_id.clone(),
    };
    let marker = publication.admit(&layout, &record)?;
    let (marker, bytes) = publication.turn(marker, gate)?;

    let parents = [
        publication.publish(Entry::ProjectRecord, gate)?,
        publication.publish(Entry::Pointer, gate)?,
    ];
    publication.settle(&marker, &parents, gate)?;
    publication.retire_marker(&marker, &bytes, gate)?;
    Ok(data)
}

/// The owner's selection and the boot of the restart that this run goes on from.
struct Publication<'a> {
    selection: Selection<'a>,
    boot: BootId,
}

impl Publication<'_> {
    /// Every check of recovery, afresh.
    fn verify(&self) -> Result<Verified> {
        binding::verify_with_boot(&self.selection, Command::Continue, || Ok(self.boot.clone()))?
            .ok_or_else(|| refused("the standing archive marker disappeared"))
    }

    /// Hold what stands to what the restart handed over, with every member in
    /// place. Nothing has changed when this refuses.
    fn admit(&self, layout: &LayoutRead, record: &Record) -> Result<ArchiveMarker> {
        let admitted = self.verify()?;
        if admitted.layout != *layout || admitted.record != *record {
            return Err(refused("the archive recovery state changed after restart"));
        }
        if admitted.layout.route != Route::FinalCheck {
            return Err(refused("members are still to be moved"));
        }
        Ok(admitted.layout.marker)
    }

    /// Publish `discovery`, or make the one that stands durable. The bytes are
    /// what has to stand until the marker is removed.
    fn turn(&self, marker: ArchiveMarker, gate: Gate<'_>) -> Result<(ArchiveMarker, Vec<u8>)> {
        let root = self.selection.data.root();
        let bytes = standing(root)?;
        if ArchiveMarker::decode(&bytes)? != marker {
            return Err(refused("the standing marker changed"));
        }
        self.selection.data.check_lock_names().map_err(refused)?;
        if marker.direction() == ArchiveDirection::Discovery {
            sync(root.as_fd(), gate)?;
            return Ok((marker, bytes));
        }
        let turned = marker.discovery()?;
        let bytes =
            swap::archive::publish(self.selection.data, &turned, Some(&bytes), &mut |step| {
                gate(Step::Marker(step))
            })?;
        Ok((turned, bytes))
    }

    /// The directory that holds `entry`, opened from the owner's selection and
    /// held to the record.
    fn parent(&self, entry: Entry, record: &Record) -> Result<ConfinedDir> {
        let (selected, recorded) = match entry {
            Entry::ProjectRecord => (self.selection.data_home, record.data_home.identity),
            Entry::Pointer => (self.selection.project_dir, record.project_dir.identity),
        };
        let mut dir = ConfinedDir::open(&selected.canonicalize()?)?;
        let moved = || {
            refused(format_args!(
                "the parent of the {} is not the recorded one",
                entry.what()
            ))
        };
        if binding::identity(&dir)? != recorded {
            return Err(moved());
        }
        if entry == Entry::ProjectRecord {
            dir = dir.open_dir("projects")?;
            if binding::identity(&dir)? != record.projects {
                return Err(moved());
            }
        }
        Ok(dir)
    }

    /// Publish one entry where nothing has its name, or keep the one that the
    /// record binds, and leave its parent durable.
    fn publish(&self, entry: Entry, gate: Gate<'_>) -> Result<ConfinedDir> {
        // The record as it stands, which the entry before may have rewritten.
        let record = self.verify()?.record;
        let parent = self.parent(entry, &record)?;
        let (name, mapping) = entry.named(&record)?;
        let expected = entry.expected(&record);
        let taken = || {
            refused(format_args!(
                "the {} is not the one that was recorded",
                entry.what()
            ))
        };
        match binding::found(&parent, &name, mapping.as_bytes())? {
            Found::Absent => {
                if matches!(expected, Expected::Present(_)) {
                    return Err(refused(format_args!("the {} is gone", entry.what())));
                }
                self.stage_and_link(entry, &record, &parent, &name, mapping.as_bytes(), gate)?;
            }
            Found::Mapping { identity, mode } => match expected {
                Expected::Present(confirmed) if confirmed == identity => {}
                Expected::Staged(bound) if bound == identity && mode == entry.mode() => {}
                _ => return Err(taken()),
            },
            Found::Other => return Err(taken()),
        }
        // A stopped run may have linked the record and not synced its parent.
        if entry == Entry::ProjectRecord {
            sync(parent.as_fd(), gate)?;
        }
        Ok(parent)
    }

    fn stage_and_link(
        &self,
        entry: Entry,
        record: &Record,
        parent: &ConfinedDir,
        name: &str,
        mapping: &[u8],
        gate: Gate<'_>,
    ) -> Result<()> {
        gate(Step::Stage(entry))?;
        // Synced, and unnamed until it is linked.
        let staged = parent.stage_publication(mapping, Mode::from_bits_truncate(entry.mode()))?;
        check_staged(&staged, entry, mapping)?;
        let files = match entry {
            Entry::ProjectRecord => Staged {
                project_record: Some(&staged),
                pointer: None,
            },
            Entry::Pointer => Staged {
                project_record: None,
                pointer: Some(&staged),
            },
        };
        writer::rebind_at(
            &self.selection,
            &files,
            || Ok(self.boot.clone()),
            &mut |step| gate(Step::Record(step)),
        )?;
        gate(Step::Link(entry))?;
        // The held directory is still the one at its path.
        let named = self.parent(entry, record)?;
        if binding::identity(&named)? != binding::identity(parent)? {
            return Err(refused(format_args!(
                "the parent of the {} is not the recorded one",
                entry.what()
            )));
        }
        self.selection.data.check_lock_names().map_err(refused)?;
        match parent.link_publication(&staged, OsStr::new(name)) {
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists => Err(refused(
                format_args!("the {} appeared while it was published", entry.what()),
            )),
            linked => Ok(linked?),
        }
    }

    /// Sync both entries and then both parents, and check everything again
    /// before anything that recovery needs is removed.
    fn settle(
        &self,
        marker: &ArchiveMarker,
        parents: &[ConfinedDir; 2],
        gate: Gate<'_>,
    ) -> Result<()> {
        let record = self.verify()?.record;
        for (entry, parent) in [Entry::ProjectRecord, Entry::Pointer]
            .into_iter()
            .zip(parents)
        {
            let (name, _) = entry.named(&record)?;
            let file = parent.open_file_no_mount(name, FileAccess::Untrusted)?;
            sync(file.as_fd(), gate)?;
        }
        for parent in parents {
            sync(parent.as_fd(), gate)?;
        }
        let settled = self.verify()?;
        if settled.layout.marker != *marker
            || settled.layout.route != Route::FinalCheck
            || settled.record != record
            || settled.observed.project_record.mapping_identity().is_none()
            || settled.observed.pointer.mapping_identity().is_none()
        {
            return Err(refused("the discovery entries are not both published"));
        }
        Ok(())
    }

    /// The empty staging directory and then the marker.
    fn retire_marker(&self, marker: &ArchiveMarker, bytes: &[u8], gate: Gate<'_>) -> Result<()> {
        let data = self.selection.data;
        let root = data.root();
        let name = marker.common().staging_directory();
        if let Some(staging) = recover::scratch(root, &name)? {
            gate(Step::RemoveStaging)?;
            data.check_lock_names().map_err(refused)?;
            root.remove_empty_child(&name, &staging)?;
        }
        // Also when it was already gone: a stopped run may not have synced that.
        sync(root.as_fd(), gate)?;
        gate(Step::RemoveMarker)?;
        data.check_lock_names().map_err(refused)?;
        let identity =
            EntryIdentity::of(&root.open_file_no_mount(marker::NAME, FileAccess::Untrusted)?)?;
        recover::remove_marker(root, identity, bytes)?;
        sync(root.as_fd(), gate).map_err(|error| {
            io::Error::other(format!(
                "restore recovery: the marker is removed but its removal may not be durable; \
                 run the command again: {error}"
            ))
            .into()
        })
    }
}

/// Before its identity is bound: one unnamed file of this user with the expected
/// content and mode.
fn check_staged(file: &File, entry: Entry, mapping: &[u8]) -> Result<()> {
    let stat = fstat(file).map_err(io::Error::from)?;
    let mut bytes = vec![0; mapping.len()];
    file.read_exact_at(&mut bytes, 0)?;
    if stat.st_nlink != 0
        || stat.st_uid != nix::unistd::geteuid().as_raw()
        || stat.st_mode & 0o7777 != entry.mode()
        || usize::try_from(stat.st_size) != Ok(mapping.len())
        || bytes != mapping
    {
        return Err(refused(format_args!(
            "the staged {} is not what was written",
            entry.what()
        )));
    }
    Ok(())
}

/// The bytes of the marker that stands.
fn standing(root: &ConfinedDir) -> Result<Vec<u8>> {
    recover::standing(root)?.ok_or_else(|| refused("the standing archive marker disappeared"))
}

fn sync(fd: BorrowedFd<'_>, gate: Gate<'_>) -> Result<()> {
    gate(Step::Sync(fd))?;
    Ok(nix::unistd::fsync(fd).map_err(io::Error::from)?)
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests;
