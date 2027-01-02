//! The one writer of an archive import's recovery record, and the confirmation
//! that it records. Nothing calls it. It publishes no marker and no discovery
//! entry, and it opens no database.
//!
//! The caller holds the data directory under the restore lock throughout, and
//! goes in this order: [`create_scratch`]; extract and verify the backup into
//! `input/` there; [`confirm`]; only then publish the first marker. Under a
//! standing marker [`rebind`] rewrites the record, and the caller acts on that
//! only after it returned. An error authorizes nothing, even where the new
//! record already stands. What a failure before the marker leaves is unmarked
//! scratch, whose reclamation (R115) is not built.
use super::{
    Command, LayoutRead,
    binding::{self, Found, Observed, Selection, Verified},
    record::{self, BootId, Expected, Identity, Place, Record},
};
use crate::{
    data_dir::{
        DataDir,
        confined::{ConfinedDir, ConfinedError, FileAccess},
        paths::validate_project_id,
    },
    sqlite::{
        Result,
        restore::{
            marker::{self, archive::ArchiveDirection},
            random_hex,
            recover::{refused, scratch},
        },
    },
};
use nix::sys::stat::fstat;
use std::{
    ffi::OsStr,
    fs::File,
    io::{self, Write},
    os::fd::{AsFd, BorrowedFd},
    path::Path,
};

/// What preflight established about the archive and its verified backup.
pub(in crate::sqlite::restore) struct Import<'a> {
    pub(in crate::sqlite::restore) project_id: &'a str,
    /// Of the archive's bytes as admitted.
    pub(in crate::sqlite::restore) archive_sha256: &'a str,
    /// Every task id of the verified backup's database, exactly as it holds
    /// them. The caller owes R117's checks of that database; the ids are
    /// recorded as given, since recovery does not open it.
    pub(in crate::sqlite::restore) task_ids: &'a [String],
}

/// The discovery files that publication has staged and not yet published.
/// Before handing off a descriptor, the publisher must prove exclusive
/// staging in the checked parent with the expected mapping, mode and link
/// count, and successfully sync that same file. This writer binds its identity.
#[derive(Default)]
pub(in crate::sqlite::restore) struct Staged<'a> {
    pub(in crate::sqlite::restore) project_record: Option<&'a File>,
    pub(in crate::sqlite::restore) pointer: Option<&'a File>,
}

/// Each step of a publication passes this before it happens, as in the swap.
#[derive(Debug)]
pub(super) enum Step<'a> {
    WriteRecord,
    PublishRecord,
    Sync(BorrowedFd<'a>),
}

pub(in crate::sqlite::restore) const MAX_RECORD_BYTES: u64 = record::MAX_BYTES;

type Gate<'a> = &'a mut dyn FnMut(Step<'_>) -> io::Result<()>;

/// Make the private scratch directory, which must not exist yet, and sync it and
/// the data directory. The verified backup is extracted below it.
pub(in crate::sqlite::restore) fn create_scratch(data: &DataDir) -> Result<ConfinedDir> {
    let root = data.root();
    unmarked(root)?;
    Ok(root.create_dir(record::SCRATCH)?)
}

/// Read the destination, ask `consent` with the names of the workspaces that the
/// restored tasks would adopt, and record what was agreed to. `consent` returns
/// an error to decline, and then nothing has changed. The destination is read
/// again afterwards and must be as it was shown. An absent `<data home>/projects`
/// is made only then. The record and the retained input are durable on return.
pub(in crate::sqlite::restore) fn confirm(
    selection: &Selection<'_>,
    import: &Import<'_>,
    consent: impl FnOnce(&[&str]) -> Result<()>,
) -> Result<Record> {
    confirm_at(selection, import, BootId::current, consent, &mut |_| Ok(()))
}

pub(super) fn confirm_at(
    selection: &Selection<'_>,
    import: &Import<'_>,
    boot: impl FnOnce() -> Result<BootId>,
    consent: impl FnOnce(&[&str]) -> Result<()>,
    gate: Gate<'_>,
) -> Result<Record> {
    validate_project_id(import.project_id).map_err(|_| refused("the project id is not valid"))?;
    if !marker::is_hex(import.archive_sha256, 64) {
        return Err(refused("the archive digest is not valid"));
    }
    // Before the owner is asked: without it nothing can be recorded.
    let boot_id = boot()?;
    let root = selection.data.root();
    unmarked(root)?;
    let directory = private_scratch(root)?;
    check_record_absent(&directory)?;
    let input = scratch(&directory, record::INPUT)?
        .ok_or_else(|| refused("the retained input is missing"))?;

    let (shown, _) = observe(selection, import.project_id, import.task_ids)?;
    let names: Vec<&str> = shown.adoptions.keys().map(String::as_str).collect();
    consent(&names)?;

    let (mut agreed, home) = observe(selection, import.project_id, import.task_ids)?;
    let changed = || refused("the destination changed while it was confirmed");
    if agreed != shown {
        return Err(changed());
    }
    check_unconfirmed(root, &directory)?;
    let created = if agreed.projects.is_none() {
        let projects = home.create_dir("projects")?;
        agreed.projects = Some(binding::identity(&projects)?);
        Some(projects)
    } else {
        None
    };

    let present = |found: &Found| {
        found
            .mapping_identity()
            .map_or(Expected::Absent, Expected::Present)
    };
    let record = Record {
        format: record::FORMAT,
        boot_id,
        project_id: import.project_id.to_owned(),
        archive_sha256: import.archive_sha256.to_owned(),
        data_dir: agreed.data_dir.clone(),
        project_dir: agreed.project_dir.clone(),
        data_home: agreed.data_home.clone(),
        projects: agreed.projects.ok_or_else(changed)?,
        project_record: present(&agreed.project_record),
        pointer: present(&agreed.pointer),
        task_ids: import.task_ids.to_vec(),
        adoptions: agreed.adoptions.clone(),
    };
    let bytes = encode(&record)?;
    sync_input(&input, gate)?;
    publish(root, &directory, &bytes, gate, || {
        let (now, _) = observe(selection, &record.project_id, &record.task_ids)?;
        if now != agreed {
            return Err(changed());
        }
        check_unconfirmed(root, &directory)
    })?;
    drop(created);
    Ok(record)
}

/// Rewrite the record of an unfinished import that `--continue` may go on with:
/// the current boot id, and each identity as it was checked just now. `staged`
/// binds files before they are published, which only the `discovery` marker
/// allows. The task ids, the binding and the paths stay as confirmed.
pub(in crate::sqlite::restore) fn rebind(
    selection: &Selection<'_>,
    staged: &Staged<'_>,
) -> Result<Record> {
    rebind_at(selection, staged, BootId::current, &mut |_| Ok(()))
}

pub(super) fn rebind_at(
    selection: &Selection<'_>,
    staged: &Staged<'_>,
    boot: impl FnOnce() -> Result<BootId>,
    gate: Gate<'_>,
) -> Result<Record> {
    let boot_id = boot()?;
    // Every check of recovery, under the boot rule and with no drift passed over.
    let verified = binding::verify_with_boot(selection, Command::Continue, || Ok(boot_id.clone()))?
        .ok_or_else(|| refused("no import is unfinished"))?;
    rewrite(selection, verified, boot_id, staged, gate).map(|(_, record)| record)
}

/// Rewrite the record from a verification made under the same lock and boot.
/// The layout that was verified comes back with it.
pub(super) fn rewrite(
    selection: &Selection<'_>,
    verified: Verified,
    boot_id: BootId,
    staged: &Staged<'_>,
    gate: Gate<'_>,
) -> Result<(LayoutRead, Record)> {
    let publishing = verified.layout.marker.direction() == ArchiveDirection::Discovery;
    if !publishing && (staged.project_record.is_some() || staged.pointer.is_some()) {
        return Err(refused("nothing is staged before the discovery transition"));
    }
    let record = verified.record;
    let same_boot = boot_id == record.boot_id;
    let checked = verified.observed;
    let changed = || refused("the destination changed under the lock");
    let record = Record {
        boot_id,
        data_dir: checked.data_dir.clone(),
        project_dir: checked.project_dir.clone(),
        data_home: checked.data_home.clone(),
        projects: checked.projects.ok_or_else(changed)?,
        project_record: rebound(
            record.project_record,
            checked.project_record.mapping_identity(),
            staged.project_record,
            same_boot,
        )?,
        pointer: rebound(
            record.pointer,
            checked.pointer.mapping_identity(),
            staged.pointer,
            same_boot,
        )?,
        adoptions: checked.adoptions.clone(),
        ..record
    };
    let bytes = encode(&record)?;
    let root = selection.data.root();
    publish(root, &verified.scratch, &bytes, gate, || {
        let (now, _) = observe(selection, &record.project_id, &record.task_ids)?;
        if now != checked {
            return Err(changed());
        }
        selection.data.check_lock_names().map_err(refused)?;
        check_scratch_name(root, &verified.scratch)
    })?;
    Ok((verified.layout, record))
}

/// What one discovery name is recorded to hold after a rewrite. `recorded` and
/// `stands` have passed recovery's comparison.
fn rebound(
    recorded: Expected,
    stands: Option<Identity>,
    staged: Option<&File>,
    same_boot: bool,
) -> Result<Expected> {
    if let Some(file) = staged {
        if stands.is_some() || matches!(recorded, Expected::Present(_)) {
            return Err(refused("a file is staged for a name that is taken"));
        }
        let stat = fstat(file).map_err(io::Error::from)?;
        return Ok(Expected::Staged(Identity::of(&stat)));
    }
    Ok(match (recorded, stands) {
        (Expected::Present(_), Some(now)) => Expected::Present(now),
        (Expected::Staged(_), Some(now)) => Expected::Staged(now),
        (Expected::Absent, None) => Expected::Absent,
        (Expected::Staged(bound), None) if same_boot => Expected::Staged(bound),
        // An earlier boot's device number cannot be checked for a file that is
        // not there, so the binding is dropped and staging binds anew.
        (Expected::Staged(_), None) => Expected::Absent,
        (Expected::Present(_), None) | (Expected::Absent, Some(_)) => {
            return Err(refused("the discovery entries changed under the lock"));
        }
    })
}

/// Read the complete destination and keep the checked data home for creation.
fn observe(
    selection: &Selection<'_>,
    project_id: &str,
    task_ids: &[String],
) -> Result<(Observed, ConfinedDir)> {
    let database = selection.data.database_path();
    let data = database
        .parent()
        .ok_or_else(|| refused("the data directory has no path"))?;
    let (named, data_dir) = place(data)?;
    if binding::identity(selection.data.root())? != binding::identity(&named)? {
        return Err(refused("the data directory is not the locked one"));
    }
    let record_mapping = binding::record_mapping(&data_dir.path)?;
    let (project, project_dir) = place(selection.project_dir)?;
    let (home, data_home) = place(selection.data_home)?;
    binding::private(&home, "data home")?;

    let mut projects = None;
    let mut project_record = Found::Absent;
    if let Some(parent) = binding::existing(home.open_dir("projects"))? {
        binding::private(&parent, "record parent")?;
        projects = Some(binding::identity(&parent)?);
        project_record = entry(
            &parent,
            &binding::record_name(project_id),
            &record_mapping,
            "project record",
        )?;
    }
    let pointer = entry(
        &project,
        binding::POINTER,
        &binding::pointer_mapping(project_id),
        "project pointer",
    )?;
    Ok((
        Observed {
            data_dir,
            project_dir,
            data_home,
            projects,
            project_record,
            pointer,
            adoptions: binding::adoptions(&project, task_ids)?,
        },
        home,
    ))
}

/// The canonical form of a selected directory, and what stands there.
fn place(selected: &Path) -> Result<(ConfinedDir, Place)> {
    let path = selected.canonicalize()?;
    let dir = ConfinedDir::open(&path)?;
    let identity = binding::identity(&dir)?;
    let path = path
        .into_os_string()
        .into_string()
        .map_err(|_| refused("a selected path is not UTF-8"))?;
    Ok((dir, Place { path, identity }))
}

fn entry(parent: &ConfinedDir, name: &str, mapping: &str, what: &str) -> Result<Found> {
    match binding::found(parent, name, mapping.as_bytes())? {
        found @ (Found::Absent | Found::Mapping { .. }) => Ok(found),
        Found::Other => Err(refused(format_args!(
            "the {what} holds something else than this import's mapping"
        ))),
    }
}

/// Nothing may have the standing marker's name: the record under a marker is
/// that import's, and only [`rebind`] replaces it.
fn unmarked(root: &ConfinedDir) -> Result<()> {
    if root.has_entry(OsStr::new(marker::NAME))? {
        return Err(refused("a marker of an unfinished restore stands"));
    }
    Ok(())
}

fn private_scratch(root: &ConfinedDir) -> Result<ConfinedDir> {
    record::private_scratch(root)?.ok_or_else(|| refused("the recovery scratch is missing"))
}

fn check_scratch_name(root: &ConfinedDir, directory: &ConfinedDir) -> Result<()> {
    if binding::identity(&private_scratch(root)?)? != binding::identity(directory)? {
        return Err(refused("the recovery scratch changed under the lock"));
    }
    Ok(())
}

fn check_unconfirmed(root: &ConfinedDir, directory: &ConfinedDir) -> Result<()> {
    unmarked(root)?;
    check_scratch_name(root, directory)?;
    check_record_absent(directory)
}

fn check_record_absent(directory: &ConfinedDir) -> Result<()> {
    if directory.has_entry(OsStr::new(record::NAME))? {
        return Err(refused("a recovery record stands already"));
    }
    Ok(())
}

/// Sync the retained input children first, without crossing a mount.
fn sync_input(directory: &ConfinedDir, gate: Gate<'_>) -> Result<()> {
    for name in directory.list()? {
        match directory.open_dir_no_mount(&name) {
            Ok(child) => sync_input(&child, gate)?,
            Err(ConfinedError::Io(error)) if error.kind() == io::ErrorKind::NotADirectory => {
                let file = directory.open_file_no_mount(&name, FileAccess::Untrusted)?;
                sync(file.as_fd(), gate)?;
            }
            Err(error) => return Err(error.into()),
        }
    }
    sync(directory.as_fd(), gate)
}

/// One JSON object within the reader's bound.
fn encode(record: &Record) -> Result<Vec<u8>> {
    let mut bytes = BoundedRecord {
        bytes: Vec::new(),
        limit: MAX_RECORD_BYTES as usize,
    };
    serde_json::to_writer(&mut bytes, record).map_err(io::Error::from)?;
    Ok(bytes.bytes)
}

struct BoundedRecord {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for BoundedRecord {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        let remaining = self.limit - self.bytes.len();
        if bytes.len() > remaining {
            return Err(io::Error::other(
                "the recovery record is larger than its bound",
            ));
        }
        if self.bytes.len() + bytes.len() > self.bytes.capacity() {
            self.bytes
                .reserve_exact(bytes.len().max(self.bytes.capacity()).min(remaining));
        }
        self.bytes.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

/// Written under a name of its own, 0600, synced and renamed onto the record's
/// name, so that the record is the old one, the new one or, at first, absent.
/// Then its directory and that directory's parent are synced.
fn publish(
    root: &ConfinedDir,
    directory: &ConfinedDir,
    bytes: &[u8],
    gate: Gate<'_>,
    check_binding: impl FnOnce() -> Result<()>,
) -> Result<()> {
    // What was read may not be durable yet. Nothing changes until it is.
    sync(root.as_fd(), gate)?;
    let temporary = format!("{}.tmp-{}", record::NAME, random_hex());
    gate(Step::WriteRecord)?;
    let mut file = directory.create_file(&temporary)?;
    file.write_all(bytes)?;
    sync(file.as_fd(), gate)?;
    gate(Step::PublishRecord)?;
    check_binding()?;
    directory.rename(&temporary, directory, record::NAME)?;
    sync(directory.as_fd(), gate)?;
    sync(root.as_fd(), gate)
}

fn sync(fd: BorrowedFd<'_>, gate: Gate<'_>) -> Result<()> {
    gate(Step::Sync(fd))?;
    Ok(nix::unistd::fsync(fd).map_err(io::Error::from)?)
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests;

#[cfg(test)]
#[test]
fn recovery_record_json_writer_stops_at_its_byte_bound() {
    let mut output = BoundedRecord {
        bytes: Vec::new(),
        limit: 7,
    };
    serde_json::to_writer(&mut output, &["abc"]).expect("exact limit");
    assert_eq!(output.bytes, b"[\"abc\"]");

    let mut output = BoundedRecord {
        bytes: Vec::new(),
        limit: 6,
    };
    let error = serde_json::to_writer(&mut output, &["abc"]).expect_err("one byte over");
    assert!(
        error.to_string().contains("larger than its bound"),
        "{error}"
    );
    assert_eq!(output.bytes, b"[\"abc\"");
}
