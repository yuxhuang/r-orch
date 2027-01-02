//! Switched-off T23 restore swap: R138 step 3 and step 4, forward only. Nothing
//! calls this.
//!
//! [`prepare`] is step 3's checks, which write nothing, and [`swap`] publishes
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
use super::{
    Confirmation, PRE_RESTORE, Preconditions, Result, STAGING, Staged,
    marker::{self, Direction, MEMBERS, Marker, Member},
    random_hex, recover,
};
use crate::data_dir::{
    DataDir,
    backup::restore::Kind,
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

/// The caller holds `data` under the restore lock from step 1 on, and passes
/// what [`super::stage`] returned there for `pre`.
pub(crate) fn swap(
    data: &DataDir,
    pre: &Preconditions<'_>,
    record: &Record<'_>,
    staged: &Staged,
) -> Result<()> {
    swap_at(data, pre, record, staged, &mut |_| Ok(()))
}

pub(super) fn swap_at(
    data: &DataDir,
    pre: &Preconditions<'_>,
    record: &Record<'_>,
    staged: &Staged,
    gate: Gate<'_>,
) -> Result<()> {
    let Prepared {
        marker,
        staging,
        replaced,
        ..
    } = prepare(data, pre, record, staged)?;
    let root = data.root();
    publish(root, &marker, None, gate)?;
    for (member, _) in MEMBERS.iter().zip(marker.replaced).filter(|(_, r)| *r) {
        move_member(Phase::Out, member, root, &replaced, gate)?;
    }
    for (member, _) in MEMBERS.iter().zip(marker.staged).filter(|(_, s)| *s) {
        move_member(Phase::In, member, &staging, root, gate)?;
    }
    Ok(())
}

/// What step 3's checks allow: the marker, not yet published, and the two
/// directories that its members move between.
pub(super) struct Prepared {
    marker: Marker,
    pub(super) staging: ConfinedDir,
    backups: ConfinedDir,
    replaced: ConfinedDir,
}

impl Prepared {
    pub(super) fn check_directories(&self, root: &ConfinedDir) -> Result<()> {
        root.check_child_dir(self.marker.staging_directory(), &self.staging)?;
        root.check_child_dir("backups", &self.backups)?;
        self.backups
            .check_child_dir(self.marker.pre_restore_directory(), &self.replaced)?;
        Ok(())
    }

    /// A pre-publication refusal can clean up the two directories this restore
    /// owns. If custody has changed, leave the markerless sweep to handle it.
    pub(super) fn discard(&self, root: &ConfinedDir) -> Result<()> {
        if stands(root, marker::NAME)? {
            return Err(refused("a marker of an unfinished restore stands"));
        }
        self.check_directories(root)?;
        self.staging.remove_contents()?;
        root.remove_empty_child(self.marker.staging_directory(), &self.staging)?;
        self.backups
            .remove_empty_child(self.marker.pre_restore_directory(), &self.replaced)?;
        self.backups.sync()?;
        Ok(root.sync()?)
    }
}

/// Every check of step 3. It writes nothing.
pub(super) fn prepare(
    data: &DataDir,
    pre: &Preconditions<'_>,
    record: &Record<'_>,
    staged: &Staged,
) -> Result<Prepared> {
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
    // Whole or not, it is an unfinished restore, and publishing would replace it.
    if stands(root, marker::NAME)? {
        return Err(refused("a marker of an unfinished restore stands"));
    }
    let staging = root.open_dir_no_mount(marker.staging_directory())?;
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
        present(&staging, member)?;
    }
    let backups = root.open_dir_no_mount("backups")?;
    let replaced = backups.open_dir_no_mount(marker.pre_restore_directory())?;
    if !replaced.list()?.is_empty() {
        return Err(refused("the directory for the replaced state is not empty"));
    }
    for (index, member) in MEMBERS.iter().enumerate() {
        let kept = !full && matches!(member.name, "blobs" | "repos");
        // A kept member is held to its type all the same.
        marker.replaced[index] = present(root, member)? && !kept;
        if marker.replaced[index] {
            if member.directory {
                root.open_dir_no_mount(member.name)?;
            } else {
                root.open_file_no_mount(member.name, FileAccess::Modify)?;
            }
        }
    }
    Ok(Prepared {
        marker,
        staging,
        backups,
        replaced,
    })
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
    let bytes = marker.encode()?;
    // What is published is what a reader accepts, the size included.
    Marker::decode(&bytes)?;
    publish_whole(root, &bytes, gate, || match expected {
        Some(expected) => recover::verify_marker(root, expected),
        None => Ok(()),
    })?;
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
    let mut file = root.create_file(&temporary)?;
    file.write_all(bytes)?;
    sync(file.as_fd(), gate)?;
    gate(Step::PublishMarker)?;
    admit()?;
    root.rename(&temporary, root, marker::NAME)?;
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
    sync(from.as_fd(), gate)?;
    sync(to.as_fd(), gate)
}

pub(super) fn sync(fd: BorrowedFd<'_>, gate: Gate<'_>) -> Result<()> {
    gate(Step::Sync(fd))?;
    Ok(nix::unistd::fsync(fd).map_err(io::Error::from)?)
}

fn refused(message: impl std::fmt::Display) -> crate::sqlite::SqliteError {
    io::Error::other(format!("restore swap refused: {message}")).into()
}
