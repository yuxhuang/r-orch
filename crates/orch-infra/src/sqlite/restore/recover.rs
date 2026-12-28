//! Switched-off R138 recovery admission. The caller must hold the stopped
//! restore lock across admission and cleanup, with no other writer of the tree.
//! [`archive`] reads an archive import's layout and admits nothing.
use super::{
    Result, SqliteError,
    layout::{Classification, MemberState, Observed, RecoveryRead, classify},
    marker::{CommonFields, Direction, MAX_BYTES, MEMBERS, Marker, Member, NAME},
    swap::present,
    sweep::{is_temporary, open_backups, own_file},
};
use crate::data_dir::{
    DataDir,
    confined::{ConfinedDir, ConfinedError, EntryIdentity, FileAccess},
};
use std::{
    ffi::{OsStr, OsString},
    fs::File,
    io::{self, Read},
    os::fd::{AsFd, BorrowedFd},
};

pub(super) mod archive;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Command {
    Continue,
    Abandon,
}

type States = [MemberState; MEMBERS.len()];

#[derive(Debug, PartialEq, Eq)]
pub(super) enum Route {
    MoveForward(States),
    FinalCheck,
    TurnBack(States),
    MoveBack(States),
    CleanUpBack,
}

#[derive(Debug)]
pub(super) struct Admitted<'a> {
    root: &'a ConfinedDir,
    command: Command,
    pub(super) marker: Marker,
    /// The bytes that `marker` was read from. A later read that differs in any
    /// of them is another marker, also where it holds the same values.
    pub(super) bytes: Vec<u8>,
    pub(super) route: Route,
    temporaries: Vec<(OsString, EntryIdentity)>,
}

#[derive(Debug)]
pub(super) enum Step<'a> {
    Remove(&'a OsStr),
    Sync(BorrowedFd<'a>),
}

type Gate<'a> = &'a mut dyn FnMut(Step<'_>) -> io::Result<()>;

/// The final sync is owed even if legacy custody can no longer be verified.
pub(super) enum Boundary {
    BeforeUnlink,
    FinalSync,
}

/// Reads only. None means nothing has the standing marker's name.
pub(super) fn admit(root: &ConfinedDir, command: Command) -> Result<Option<Admitted<'_>>> {
    let Some(bytes) = standing(root)? else {
        return Ok(None);
    };
    let marker = Marker::decode(&bytes)?;
    let (route, _) = observe(
        root,
        command,
        marker.direction,
        marker.common(),
        present,
        ConfinedDir::list,
        &|read, observed| classify(&marker, read, observed),
    )?;

    let temporaries = temporaries(root)?;
    Ok(Some(Admitted {
        root,
        command,
        marker,
        bytes,
        route,
        temporaries,
    }))
}

type Temporaries = Vec<(OsString, EntryIdentity)>;

/// The temporary marker files that recovery may remove. Every eligible name is
/// checked before any is removed. Their bytes are never read.
fn temporaries(root: &ConfinedDir) -> Result<Temporaries> {
    let mut temporaries = Vec::new();
    for name in root.list()? {
        if name.to_str().is_some_and(is_temporary)
            && let Some(file) = own_file(root, &name)?
        {
            temporaries.push((name, EntryIdentity::of(&file)?));
        }
    }
    Ok(temporaries)
}

/// The bytes at the standing marker's name, one more than the bound at most.
fn standing(root: &ConfinedDir) -> Result<Option<Vec<u8>>> {
    match root.check_file(NAME, FileAccess::Modify) {
        Ok(()) => {}
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(error) => return Err(error.into()),
    }
    let file = root.open_file_no_mount(NAME, FileAccess::Untrusted)?;
    Ok(Some(read_bytes(file)?))
}

fn read_bytes(file: File) -> Result<Vec<u8>> {
    let mut bytes = Vec::new();
    file.take(MAX_BYTES as u64 + 1).read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Read the marker under the held root immediately before changing its name.
pub(super) fn verify_marker(root: &ConfinedDir, expected: &[u8]) -> Result<()> {
    if standing(root)?.as_deref() != Some(expected) {
        return Err(refused("the marker's bytes changed after it was admitted"));
    }
    Ok(())
}

/// Unlink only the file previously read and only while its bytes agree.
pub(super) fn remove_marker(
    root: &ConfinedDir,
    identity: EntryIdentity,
    expected: &[u8],
) -> Result<()> {
    let file = root.open_file_no_mount(NAME, FileAccess::Untrusted)?;
    if EntryIdentity::of(&file)? != identity {
        return Err(refused("the marker changed after it was read"));
    }
    if read_bytes(file)? != expected {
        return Err(refused("the marker's bytes changed after it was admitted"));
    }
    if !root.remove_recorded_file(OsStr::new(NAME), identity)? {
        return Err(refused("the marker changed after it was read"));
    }
    Ok(())
}

#[derive(Debug, PartialEq, Eq)]
struct Inventory {
    live: Vec<OsString>,
    staging: Option<Vec<OsString>>,
    pre_restore: Option<Vec<OsString>>,
}

type ListScratch = fn(&ConfinedDir) -> std::result::Result<Vec<OsString>, ConfinedError>;

/// R138's reads for either kind of marker: where the members lie and the route
/// that follows. `fields` and `classify` are those of one checked marker, and
/// `direction` is `back` once its abandonment has begun.
fn observe(
    root: &ConfinedDir,
    command: Command,
    direction: Direction,
    fields: CommonFields<'_>,
    member_present: fn(&ConfinedDir, &Member) -> Result<bool>,
    list_scratch: ListScratch,
    classify: &dyn Fn(RecoveryRead, Observed<'_>) -> Result<Classification>,
) -> Result<(Route, Option<Inventory>)> {
    if command == Command::Continue && direction == Direction::Back {
        return Err(refused("abandonment has begun; use --abandon"));
    }

    let staging = scratch(root, &fields.staging_directory())?;
    let backups = open_backups(root, "backups", &mut |_| Ok(())).map_err(|error| {
        mount_refusal(
            "backups",
            error,
            "relocate backups/ onto the data directory's mount while stopped; use an export archive for a copy on another mount",
        )
    })?;
    let replaced = match backups {
        Some(backups) => scratch(&backups, &fields.pre_restore_directory())?,
        None => None,
    };

    let live = observed_members(root, member_present)?;
    let pre_restore = replaced.as_ref().map(list_scratch).transpose()?;
    if direction == Direction::Back
        && ended(fields, &live, staging.as_ref(), pre_restore.as_deref())?
    {
        return Ok((Route::CleanUpBack, None));
    }
    let staging_names = staging.as_ref().map(list_scratch).transpose()?;
    if command == Command::Abandon && direction == Direction::Forward && staging.is_none() {
        return Err(refused("staging is gone; use --continue"));
    }
    for dir in [&staging, &replaced].into_iter().flatten() {
        observed_members(dir, member_present)?;
    }
    // With staging gone, validate the final placements as if it were
    // empty. The table's missing-staging result alone validates nothing.
    let read = match direction {
        Direction::Forward => RecoveryRead::Forward,
        Direction::Back => RecoveryRead::BackBeforeEnd,
    };
    let staging = match read {
        RecoveryRead::Forward => Some(staging_names.as_deref().unwrap_or_default()),
        RecoveryRead::BackBeforeEnd => staging_names.as_deref(),
    };
    let Classification::Ordinary(states) = classify(
        read,
        Observed {
            live: &live,
            staging,
            pre_restore: pre_restore.as_deref(),
        },
    )?
    else {
        return Err(refused("final placements were not checked"));
    };
    let route = match (command, direction) {
        (Command::Continue, _) if staging.is_some_and(|names| names.is_empty()) => {
            Route::FinalCheck
        }
        (Command::Continue, _) => Route::MoveForward(states),
        (Command::Abandon, Direction::Forward) => Route::TurnBack(states),
        (Command::Abandon, Direction::Back) => Route::MoveBack(states),
    };
    Ok((
        route,
        Some(Inventory {
            live,
            staging: staging_names,
            pre_restore,
        }),
    ))
}

/// The first restore change. An interrupted cleanup must be admitted again.
pub(super) fn clear_at(data: &DataDir, admitted: Admitted<'_>, gate: Gate<'_>) -> Result<usize> {
    let root = data.root();
    if !std::ptr::eq(root, admitted.root) {
        return Err(refused(
            "cleanup requires the same locked root as admission",
        ));
    }
    if admitted.route == Route::FinalCheck {
        return Err(refused(
            "the final database and generation check must pass first",
        ));
    }
    let current = admit(root, admitted.command)?
        .ok_or_else(|| refused("the standing marker disappeared after admission"))?;
    if current.bytes != admitted.bytes
        || current.route != admitted.route
        || current.temporaries != admitted.temporaries
    {
        return Err(refused("recovery observations changed after admission"));
    }

    remove_temporaries(root, admitted.temporaries, gate)
}

/// An admitted recovery's first change to restore state: sync the data
/// directory, remove the temporary marker files that were checked and are
/// still the same, and sync it again, even when there were none.
fn remove_temporaries(
    root: &ConfinedDir,
    temporaries: Temporaries,
    gate: Gate<'_>,
) -> Result<usize> {
    // What admission read may not be durable yet. Nothing changes until it is.
    gate(Step::Sync(root.as_fd()))?;
    root.sync()?;

    let count = temporaries.len();
    for (name, identity) in temporaries {
        let file = own_file(root, &name)?
            .ok_or_else(|| refused(format_args!("temporary marker changed: {name:?}")))?;
        if EntryIdentity::of(&file)? != identity {
            return Err(refused(format_args!("temporary marker changed: {name:?}")));
        }
        gate(Step::Remove(&name))?;
        if !root.remove_recorded_file(&name, identity)? {
            return Err(refused(format_args!("temporary marker changed: {name:?}")));
        }
    }
    // A previous attempt may have stopped after unlink and before sync.
    gate(Step::Sync(root.as_fd()))?;
    root.sync()?;
    Ok(count)
}

fn scratch(parent: &ConfinedDir, name: &str) -> Result<Option<ConfinedDir>> {
    match parent.open_dir_no_mount(name) {
        Ok(dir) => Ok(Some(dir)),
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(error) => Err(mount_refusal(
            name,
            error,
            "remove the mount crossing while stopped",
        )),
    }
}

fn observed_members(
    dir: &ConfinedDir,
    member_present: fn(&ConfinedDir, &Member) -> Result<bool>,
) -> Result<Vec<OsString>> {
    let mut names = Vec::new();
    for member in &MEMBERS {
        if member_present(dir, member)? {
            names.push(member.name.into());
        }
    }
    Ok(names)
}

fn ended(
    fields: CommonFields<'_>,
    live: &[OsString],
    staging: Option<&ConfinedDir>,
    pre_restore: Option<&[OsString]>,
) -> Result<bool> {
    if pre_restore.is_some_and(|names| !names.is_empty()) {
        return Ok(false);
    }
    let full = fields.staged[3];
    for (member, replaced) in MEMBERS.iter().zip(fields.replaced) {
        let kept = !full && matches!(member.name, "blobs" | "repos");
        if kept {
            if let Some(staging) = staging
                && staging.has_entry(OsStr::new(member.name))?
            {
                return Ok(false);
            }
        } else if live.iter().any(|name| name == member.name) != replaced {
            return Ok(false);
        }
    }
    Ok(true)
}

fn mount_refusal(name: &str, error: ConfinedError, remedy: &str) -> SqliteError {
    if matches!(&error, ConfinedError::Io(e) if e.raw_os_error() == Some(nix::libc::EXDEV)) {
        return refused(format_args!("mount crossing at {name:?}; {remedy}"));
    }
    error.into()
}

fn refused(reason: impl std::fmt::Display) -> SqliteError {
    io::Error::other(format!("restore recovery refused: {reason}")).into()
}
