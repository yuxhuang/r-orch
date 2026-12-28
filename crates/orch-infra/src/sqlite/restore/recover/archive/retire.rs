//! Retire proven archive scratch under the stopped lock after marker removal.
use super::{record, refused};
use crate::{
    data_dir::{
        DataDir, DataDirError, RESTORE_MARKER,
        confined::{ConfinedDir, ConfinedError, EntryIdentity, FileAccess, identity_changed},
        stopped::StoppedGuard,
    },
    sqlite::{Result, SqliteError},
};
use nix::{
    fcntl::AtFlags,
    sys::stat::{FileStat, SFlag, fstat, fstatat},
    unistd::geteuid,
};
use std::{
    ffi::{OsStr, OsString},
    io,
    os::unix::ffi::OsStrExt,
};

const MAX_ENTRIES: usize = 1_114_382;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Step {
    LookupMarker,
    GuardSync,
    ScratchSync,
    RemoveRecord,
    ParentSync,
}

pub(in crate::sqlite::restore) fn retire(guard: &StoppedGuard) -> Result<()> {
    retire_at(guard, MAX_ENTRIES, &mut |_| Ok(()))
}

fn retire_at(
    guard: &StoppedGuard,
    max_entries: usize,
    gate: &mut dyn FnMut(Step) -> io::Result<()>,
) -> Result<()> {
    retire_from(|| guard.root(), max_entries, gate)
}

/// Reclaim scratch while the completing operation still holds its lock.
pub(in crate::sqlite::restore) fn retire_held(data: &DataDir) -> Result<()> {
    retire_from(
        || {
            data.check_lock_names()?;
            Ok(data.root())
        },
        MAX_ENTRIES,
        &mut |_| Ok(()),
    )
}

fn retire_from<'a>(
    checked_root: impl Fn() -> std::result::Result<&'a ConfinedDir, DataDirError>,
    max_entries: usize,
    gate: &mut dyn FnMut(Step) -> io::Result<()>,
) -> Result<()> {
    let parent_name = OsStr::new(".");
    let marker_name = OsStr::new(RESTORE_MARKER);
    let scratch_name = OsStr::new(record::SCRATCH);
    let record_name = OsStr::new(record::NAME);
    let check_custody = || {
        checked_root().map_err(|error| match error {
            DataDirError::Io(source) | DataDirError::Confined(ConfinedError::Io(source)) => {
                named_io(parent_name, source)
            }
            DataDirError::Confined(error) => error.into(),
            error => named_io(parent_name, io::Error::other(error)),
        })
    };
    let root = check_custody()?;
    gate(Step::LookupMarker).map_err(|error| named_io(marker_name, error))?;
    if root
        .has_entry(marker_name)
        .map_err(|error| named_io(marker_name, error))?
    {
        return Err(refused(format_args!("{RESTORE_MARKER} stands")));
    }
    let scratch = match root.open_dir_no_mount(scratch_name) {
        Ok(dir) => {
            check_directory(root, scratch_name, &dir)?;
            Some(dir)
        }
        Err(ConfinedError::Io(error)) if error.kind() == io::ErrorKind::NotFound => None,
        Err(error) => return Err(entry_error(scratch_name, error)),
    };
    let mut remaining = max_entries;
    let inventory = scratch
        .as_ref()
        .map(|dir| {
            count(&mut remaining, scratch_name)?;
            inventory(dir, scratch_name, Layout::Scratch, &mut remaining)
        })
        .transpose()?;
    gate(Step::GuardSync).map_err(|error| named_io(parent_name, error))?;
    check_custody()?;
    root.sync()
        .map_err(|error| entry_error(parent_name, error))?;

    let (Some(scratch), Some(children)) = (scratch, inventory) else {
        return Ok(());
    };
    root.check_held_dir(scratch_name, &scratch)
        .map_err(|error| entry_error(scratch_name, error))?;
    let mut record = None;
    for entry in children {
        if entry.name.as_ref() == record_name {
            record = Some(entry);
        } else {
            entry.remove(&scratch)?;
        }
    }
    gate(Step::ScratchSync).map_err(|error| named_io(scratch_name, error))?;
    scratch
        .sync()
        .map_err(|error| entry_error(scratch_name, error))?;
    if let Some(record) = record {
        gate(Step::RemoveRecord).map_err(|error| named_io(record_name, error))?;
        record.remove(&scratch)?;
    }
    root.remove_held_dir(scratch_name, &scratch)
        .map_err(|error| entry_error(scratch_name, error))?;
    gate(Step::ParentSync).map_err(|error| named_io(parent_name, error))?;
    root.sync()
        .map_err(|error| entry_error(parent_name, error))?;
    Ok(())
}

#[derive(Clone, Copy)]
enum Layout {
    Scratch,
    Input,
    Blobs,
    Hashes,
    First([u8; 2]),
    Second([u8; 2], [u8; 2]),
    Repos,
}

impl Layout {
    /// The only permitted entries. Missing children are legal after a stop
    /// during extraction or retirement.
    fn child(self, name: &[u8]) -> Result<Option<Self>> {
        let kind = match (self, name) {
            (Self::Scratch, b"input") => Some(Self::Input),
            (Self::Scratch, b"record.json") => None,
            (Self::Scratch, name)
                if name
                    .strip_prefix(b"record.json.tmp-")
                    .is_some_and(|id| hex(id, 32)) =>
            {
                None
            }
            (Self::Input, b"manifest.json" | b"orch.db") => None,
            (Self::Input, b"repos") => Some(Self::Repos),
            (Self::Input, b"blobs") => Some(Self::Blobs),
            (Self::Blobs, b"sha256") => Some(Self::Hashes),
            (Self::Hashes, [a, b]) if hex(name, 2) => Some(Self::First([*a, *b])),
            (Self::First(first), [c, d]) if hex(name, 2) => Some(Self::Second(first, [*c, *d])),
            (Self::Second(first, second), name)
                if hex(name, 64) && name.starts_with(&first) && name[2..4] == second =>
            {
                None
            }
            _ => {
                return Err(refused(format_args!(
                    "unexpected entry {:?} in archive recovery scratch",
                    OsStr::from_bytes(name),
                )));
            }
        };
        Ok(kind)
    }
}

fn hex(name: &[u8], length: usize) -> bool {
    name.len() == length && name.iter().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
}

struct Entry {
    name: Box<OsStr>,
    identity: EntryIdentity,
    children: Option<Vec<Entry>>,
}

impl Entry {
    fn remove(self, parent: &ConfinedDir) -> Result<()> {
        let context = |error| entry_error(&self.name, error);
        parent
            .check_recorded_entry(&self.name, self.identity)
            .map_err(context)?;
        if let Some(children) = self.children {
            let child = open_directory(parent, &self.name)?;
            if child.identity().map_err(context)? != self.identity {
                return Err(identity_changed(&self.name).into());
            }
            for entry in children {
                entry.remove(&child)?;
            }
            parent
                .remove_held_dir(&self.name, &child)
                .map_err(context)?;
        } else if !parent
            .remove_recorded_file(&self.name, self.identity)
            .map_err(context)?
        {
            return Err(identity_changed(&self.name).into());
        }
        Ok(())
    }
}

fn count(remaining: &mut usize, name: &OsStr) -> Result<()> {
    *remaining = remaining.checked_sub(1).ok_or_else(|| {
        refused(format_args!(
            "too many archive recovery entries at {name:?}"
        ))
    })?;
    Ok(())
}

fn inventory(
    dir: &ConfinedDir,
    dir_name: &OsStr,
    layout: Layout,
    remaining: &mut usize,
) -> Result<Vec<Entry>> {
    let mut entries = dir
        .entries()
        .map_err(|error| entry_error(dir_name, error))?;
    let mut known = Vec::new();
    for entry in entries.iter() {
        let entry = entry.map_err(|error| named_io(dir_name, io::Error::from(error)))?;
        let name = OsStr::from_bytes(entry.file_name().to_bytes());
        if name == "." || name == ".." {
            continue;
        }
        count(remaining, name)?;
        let kind = layout.child(name.as_bytes())?;
        let (identity, children) = if let Some(kind) = kind {
            let child = open_directory(dir, name)?;
            let identity = child.identity().map_err(|error| entry_error(name, error))?;
            (identity, Some(inventory(&child, name, kind, remaining)?))
        } else {
            (regular_file(dir, name)?, None)
        };
        known.push(Entry {
            name: name.into(),
            identity,
            children,
        });
    }
    Ok(known)
}

fn open_directory(parent: &ConfinedDir, name: &OsStr) -> Result<ConfinedDir> {
    let child = parent
        .open_dir_no_mount(name)
        .map_err(|error| entry_error(name, error))?;
    check_directory(parent, name, &child)?;
    Ok(child)
}

fn check_directory(parent: &ConfinedDir, name: &OsStr, child: &ConfinedDir) -> Result<()> {
    let held = fstat(child).map_err(|error| named_io(name, io::Error::from(error)))?;
    private(name, &held, 0o700)?;
    parent
        .check_held_dir(name, child)
        .map_err(|error| entry_error(name, error))
}

fn regular_file(parent: &ConfinedDir, name: &OsStr) -> Result<EntryIdentity> {
    let context = |error| entry_error(name, error);
    let named = fstatat(parent, name, AtFlags::AT_SYMLINK_NOFOLLOW)
        .map_err(|error| named_io(name, io::Error::from(error)))?;
    if SFlag::from_bits_truncate(named.st_mode) != SFlag::S_IFREG || named.st_nlink != 1 {
        return Err(refused(format_args!(
            "{name:?} is not a single-link regular file"
        )));
    }
    let file = parent
        .open_file_no_mount(name, FileAccess::Untrusted)
        .map_err(context)?;
    let held = fstat(&file).map_err(|error| named_io(name, io::Error::from(error)))?;
    private(name, &held, 0o600)?;
    parent.check_held_entry(name, &file).map_err(context)?;
    EntryIdentity::of(&file).map_err(context)
}

fn private(name: &OsStr, stat: &FileStat, mode: nix::libc::mode_t) -> Result<()> {
    if stat.st_uid != geteuid().as_raw() || stat.st_mode & 0o7777 != mode {
        return Err(refused(format_args!(
            "{name:?} is not this user's private entry"
        )));
    }
    Ok(())
}

fn entry_error(name: &OsStr, error: ConfinedError) -> SqliteError {
    match error {
        ConfinedError::Io(source) => named_io(name, source),
        named => named.into(),
    }
}

#[derive(Debug, thiserror::Error)]
#[error("archive recovery entry {name:?}: {source}{remedy}")]
struct NamedIoError {
    name: OsString,
    source: io::Error,
    remedy: &'static str,
}

fn named_io(name: &OsStr, source: io::Error) -> SqliteError {
    let remedy = if source.raw_os_error() == Some(nix::libc::EXDEV) {
        "; mount crossing: remove the mount crossing while stopped"
    } else {
        ""
    };
    io::Error::new(
        source.kind(),
        NamedIoError {
            name: name.to_owned(),
            source,
            remedy,
        },
    )
    .into()
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
