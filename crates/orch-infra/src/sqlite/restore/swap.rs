//! Switched-off T23 restore swap: R138 step 3 and step 4, forward only. Nothing
//! calls this.
//!
//! [`prepare`] admits the staged state, and [`install`] publishes
//! the marker that they allow and moves the members. An archive import takes the
//! same checks and publishes a marker of its own through [`archive`], which
//! moves no member.
//!
//! The marker is published whole before anything moves. Then every replaced
//! member goes to `backups/pre-restore-<time>/`, and only then every staged
//! member comes to its live name, with both directories synced after each move.
//! An error stops at once and leaves everything, the marker included, for
//! [`super::continue_restore`] and [`super::abandon_restore`]. A completed swap
//! is taken by [`super::finish`], R138's step 5. This step opens no SQLite connection.
//!
//! A database-only restore has no blobs and no repositories to put in place of
//! the live ones, so R138 keeps those two members (R76, R124): its marker calls
//! both neither replaced nor staged, and they stay at their live names or stay
//! absent.
#[cfg(test)]
use super::cut;
use super::{
    Confirmation, PRE_RESTORE, Preconditions, Result, STAGING, Staged, hash_database_file,
    marker::{self, Direction, MEMBERS, Marker, Member},
    random_hex, read_generation_file, recover, walk_staged_tree,
};
use crate::data_dir::{
    DataDir,
    backup::restore::{Entry, Kind, verify_staged_payload},
    confined::{ConfinedDir, ConfinedError, FileAccess},
};
use std::{
    ffi::OsString,
    io::{self, Write},
    os::fd::{AsFd, BorrowedFd},
};

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) enum Phase {
    Out,
    In,
}

/// Each effect on the disk passes this before it happens, so that a test sees
/// the order and can stop before any one of them.
#[derive(Debug)]
pub(super) enum Step<'a> {
    WriteMarker,
    PublishMarker,
    Move(Phase, &'static str),
    Sync(BorrowedFd<'a>),
}

type Gate<'a> = &'a mut dyn FnMut(Step<'_>) -> io::Result<()>;

#[cfg(test)]
pub(super) type MountProbe = dyn Fn(&std::ffi::OsStr) -> io::Result<()> + Send + Sync;

pub(super) mod archive;

/// What the marker keeps of step 1 beside what [`Preconditions`] holds.
pub(crate) struct Record<'a> {
    /// The backup directory's name. It is shown, and a continuation looks for
    /// it in `backups/` alone, read only.
    pub backup: &'a str,
    pub manifest_sha256: &'a str,
    /// [`Marker::destination_sha256`].
    pub destination_sha256: &'a str,
    pub confirmation: Confirmation,
}

/// Install and finish with the staging and archive handles acquired by staging.
pub(super) fn install<E: From<crate::sqlite::SqliteError>>(
    data: &DataDir,
    prepared: Prepared,
    files: &[Entry<'_>],
    check_custody: impl FnOnce() -> std::result::Result<(), E>,
    #[cfg(test)] mount_probe: &MountProbe,
) -> std::result::Result<Staged, E> {
    let root = data.root();
    let revalidate = || {
        prepared.check_staging(
            root,
            files,
            #[cfg(test)]
            mount_probe,
        )?;
        check_custody()?;
        if replaced_members(root, prepared.marker.staged[3])? != prepared.marker.replaced {
            return Err(
                refused("the members of the replaced state changed after admission").into(),
            );
        }
        Ok(())
    };
    if let Err(error) = revalidate() {
        let _ = prepared.staged.discard(root);
        return Err(error);
    }
    let Prepared { marker, staged } = prepared;
    move_prepared(root, &staged, &marker, &mut |_| Ok(()))?;
    super::finish::finish_held(root, &staged, &marker)?;
    Ok(staged)
}

#[cfg(test)]
pub(crate) fn swap(
    data: &DataDir,
    pre: &Preconditions<'_>,
    record: &Record<'_>,
    staged: &Staged,
) -> Result<()> {
    swap_at(data, pre, record, staged, &mut |_| Ok(()))
}

#[cfg(test)]
pub(super) fn swap_at(
    data: &DataDir,
    pre: &Preconditions<'_>,
    record: &Record<'_>,
    staged: &Staged,
    gate: Gate<'_>,
) -> Result<()> {
    let marker = prepare_marker(data, pre, record, staged)?;
    move_prepared(data.root(), staged, &marker, gate)
}

fn move_prepared(
    root: &ConfinedDir,
    staged: &Staged,
    marker: &Marker,
    gate: Gate<'_>,
) -> Result<()> {
    let dirs = &staged.directories;
    publish_checked(root, marker, gate, || {
        staged.check_directories(root)?;
        if stands(root, marker::NAME)? {
            return Err(refused("a marker of an unfinished restore stands"));
        }
        Ok(())
    })?;
    for (member, _) in MEMBERS.iter().zip(marker.replaced).filter(|(_, r)| *r) {
        move_member(Phase::Out, member, root, &dirs.replaced, gate)?;
    }
    for (member, _) in MEMBERS.iter().zip(marker.staged).filter(|(_, s)| *s) {
        move_member(Phase::In, member, &dirs.staging, root, gate)?;
    }
    Ok(())
}

/// A candidate with its checked, unpublished marker and original handles.
pub(super) struct Prepared {
    marker: Marker,
    staged: Staged,
}

impl Prepared {
    pub(super) fn staged(&self) -> &Staged {
        &self.staged
    }

    pub(super) fn check_staging(
        &self,
        root: &ConfinedDir,
        files: &[Entry<'_>],
        #[cfg(test)] mount_probe: &MountProbe,
    ) -> Result<()> {
        let staged = &self.staged;
        check_scratch(root, staged, &self.marker)?;
        let staging = &staged.directories.staging;
        walk_staged_tree(
            staging,
            0,
            &mut |_| Ok(()),
            #[cfg(test)]
            mount_probe,
        )?;
        let database = staging.open_file_no_mount("orch.db", FileAccess::Untrusted)?;
        if hash_database_file(database)? != staged.database_sha256 {
            return Err(refused("the staged database changed after admission"));
        }
        let generation = staging.open_file_no_mount("generation", FileAccess::Untrusted)?;
        if read_generation_file(generation)? != staged.generation {
            return Err(refused("the staged generation changed after admission"));
        }
        if !staging.open_dir_no_mount("spool")?.list()?.is_empty() {
            return Err(refused("the staged spool is not empty"));
        }
        verify_staged_payload(staging, files).map_err(io::Error::other)?;
        Ok(())
    }
}

pub(super) fn prepare(
    data: &DataDir,
    pre: &Preconditions<'_>,
    record: &Record<'_>,
    staged: Staged,
) -> Result<Prepared> {
    match prepare_marker(data, pre, record, &staged) {
        Ok(marker) => Ok(Prepared { marker, staged }),
        Err(error) => {
            let _ = staged.discard(data.root());
            Err(error)
        }
    }
}

/// Check step 3 and describe its marker without publishing anything.
fn prepare_marker(
    data: &DataDir,
    pre: &Preconditions<'_>,
    record: &Record<'_>,
    staged: &Staged,
) -> Result<Marker> {
    pre.established()?;
    let full = pre.kind == Kind::Full;
    let part = |name: &str, start: &str| name.strip_prefix(start).unwrap_or_default().to_owned();
    let mut marker = Marker {
        format: 1,
        staging: part(&staged.directory, STAGING),
        replaced_at: part(&staged.pre_restore, PRE_RESTORE),
        backup: record.backup.to_owned(),
        manifest_sha256: record.manifest_sha256.to_owned(),
        destination_sha256: record.destination_sha256.to_owned(),
        lineage: staged.lineage.clone(),
        generation: staged.generation.clone(),
        confirmation: record.confirmation,
        direction: Direction::Forward,
        database_sha256: staged.database_sha256.clone(),
        replaced: [false; 7],
        staged: [true, false, false, full, full, true, true],
    };
    // Before a name is built from it.
    marker.check()?;

    let root = data.root();
    check_scratch(root, staged, &marker)?;
    marker.replaced = replaced_members(root, full)?;
    Ok(marker)
}

fn replaced_members(root: &ConfinedDir, full: bool) -> Result<[bool; 7]> {
    let mut replaced = [false; 7];
    for (index, member) in MEMBERS.iter().enumerate() {
        let kept = !full && matches!(member.name, "blobs" | "repos");
        // A kept member is held to its type all the same.
        replaced[index] = present(root, member)? && !kept;
        if replaced[index] {
            if member.directory {
                root.open_dir_no_mount(member.name)?;
            } else {
                root.open_file_no_mount(member.name, FileAccess::Modify)?;
            }
        }
    }
    Ok(replaced)
}

fn check_scratch(root: &ConfinedDir, staged: &Staged, marker: &Marker) -> Result<()> {
    // Whole or not, it is an unfinished restore, and publishing would replace it.
    if stands(root, marker::NAME)? {
        return Err(refused("a marker of an unfinished restore stands"));
    }
    staged.check_directories(root)?;
    let staging = &staged.directories.staging;
    let mut members: Vec<_> = MEMBERS
        .iter()
        .zip(marker.staged)
        .filter(|(_, staged)| *staged)
        .map(|(member, _)| OsString::from(member.name))
        .collect();
    members.sort();
    // Exactly the staged members: a log beside the database is never installed.
    if staging.list()? != members {
        return Err(refused("the staging directory does not hold its members"));
    }
    for (member, _) in MEMBERS.iter().zip(marker.staged).filter(|(_, s)| *s) {
        if !present(staging, member)? {
            return Err(refused(format_args!(
                "staged member {} disappeared",
                member.name
            )));
        }
    }
    if !staged.directories.replaced.list()?.is_empty() {
        return Err(refused("the directory for the replaced state is not empty"));
    }
    Ok(())
}

/// Whether anything at all has this name.
fn stands(dir: &ConfinedDir, name: &str) -> Result<bool> {
    Ok(dir.list()?.iter().any(|listed| listed == name))
}

/// Whether the member is at its name, refusing what is no such member: a link,
/// another type, or a file that has a second name. No file is opened.
pub(super) fn present(dir: &ConfinedDir, member: &Member) -> Result<bool> {
    let found = if member.directory {
        dir.open_dir(member.name).map(drop)
    } else {
        dir.check_file(member.name, FileAccess::Modify)
    };
    match found {
        Ok(()) => Ok(true),
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error.into()),
    }
}

/// [`publish_whole`] for a plain marker. Back publication replaces only the
/// admitted bytes. Return the bytes that were published and synced.
pub(super) fn publish(
    root: &ConfinedDir,
    marker: &Marker,
    expected: Option<&[u8]>,
    gate: Gate<'_>,
) -> Result<Vec<u8>> {
    publish_checked(root, marker, gate, || match expected {
        Some(expected) => recover::verify_marker(root, expected),
        None => Ok(()),
    })
}

fn publish_checked(
    root: &ConfinedDir,
    marker: &Marker,
    gate: Gate<'_>,
    admit: impl FnOnce() -> Result<()>,
) -> Result<Vec<u8>> {
    let bytes = marker.encode()?;
    // What is published is what a reader accepts, the size included.
    Marker::decode(&bytes)?;
    publish_whole(root, &bytes, gate, admit)?;
    Ok(bytes)
}

/// R138's whole-file sequence, for a marker of either format: written under a
/// name of its own, synced and, once `admit` has passed, renamed onto the
/// marker's name, so the marker is absent or whole.
fn publish_whole(
    root: &ConfinedDir,
    bytes: &[u8],
    gate: Gate<'_>,
    admit: impl FnOnce() -> Result<()>,
) -> Result<()> {
    let temporary = format!("{}.tmp-{}", marker::NAME, random_hex());
    gate(Step::WriteMarker)?;
    #[cfg(test)]
    let change = cut::change("create", || cut::entry(root, &temporary));
    let mut file = root.create_file(&temporary)?;
    #[cfg(test)]
    drop(change);
    #[cfg(test)]
    let change = cut::change("write", || cut::held(&file));
    file.write_all(bytes)?;
    #[cfg(test)]
    drop(change);
    sync(file.as_fd(), gate)?;
    gate(Step::PublishMarker)?;
    admit()?;
    #[cfg(test)]
    let change = cut::rename(root, &temporary, root, marker::NAME);
    root.rename(&temporary, root, marker::NAME)?;
    #[cfg(test)]
    drop(change);
    sync(root.as_fd(), gate)
}

pub(super) fn move_member(
    phase: Phase,
    member: &Member,
    from: &ConfinedDir,
    to: &ConfinedDir,
    gate: Gate<'_>,
) -> Result<()> {
    gate(Step::Move(phase, member.name))?;
    #[cfg(test)]
    let change = cut::rename(from, member.name, to, member.name);
    if member.directory {
        from.rename_dir(member.name, to, member.name)?;
    } else {
        // renameat would replace a file that is there.
        if stands(to, member.name)? {
            return Err(refused(format!(
                "{} already stands where it was to move",
                member.name
            )));
        }
        from.rename(member.name, to, member.name)?;
    }
    #[cfg(test)]
    drop(change);
    sync(from.as_fd(), gate)?;
    sync(to.as_fd(), gate)
}

pub(super) fn sync(fd: BorrowedFd<'_>, gate: Gate<'_>) -> Result<()> {
    gate(Step::Sync(fd))?;
    #[cfg(test)]
    let _change = cut::change("sync", || cut::held(fd));
    Ok(nix::unistd::fsync(fd).map_err(io::Error::from)?)
}

fn refused(message: impl std::fmt::Display) -> crate::sqlite::SqliteError {
    io::Error::other(format!("restore swap refused: {message}")).into()
}
