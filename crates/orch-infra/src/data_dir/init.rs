//! R34 `orch init` for a 1.1 project.
//!
//! Create only in an empty destination. Keep custody through the durable
//! database and discovery record, then publish the pointer last. Both
//! discovery files and matching storage ownership are required for a repeat.
use super::confined::{ConfinedDir, ConfinedError, FileAccess};
use super::paths::{RecordParent, default_name_from_canonical, parse_record_path};
use super::{
    DataDir, DataDirError, FIXED_DIRS, Holder, ImportGuard, RESTORE_MARKER, check_existing_entries,
    holder_record, local_filesystem, private_dir, private_file, read_holder, same_inode,
};
use crate::sqlite::SqliteError;
use crate::sqlite::init::{Claim, Ownership, inspect, seed};
use nix::fcntl::{Flock, FlockArg};
use nix::sys::stat::Mode;
use std::fs::File;
use std::io::{self, Read, Seek, Write};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::fs::MetadataExt;
use std::path::{Component, Path, PathBuf};

const POINTER: &str = ".orch-project";
const STATE: &str = ".orchestry";
const LOCK: &str = "orch.lock";

impl DataDir {
    /// Acquire an existing startup directory. Refuse interrupted restores
    /// under the same lock the caller will keep through SQLite open (R138).
    pub fn acquire_for_start(path: &Path, holder: &Holder) -> Result<Self, DataDirError> {
        if !path.is_absolute() {
            return Err(invalid("data directory must be absolute"));
        }
        let root = ConfinedDir::open(path)?;
        private_dir(&root)?;
        if !local_filesystem(&root)? {
            return Err(DataDirError::NetworkFilesystem);
        }

        let file = match root.open_file_if_present(LOCK, FileAccess::Modify)? {
            Some(file) => file,
            None => {
                // With no lock inode there is no restore to wait for. Keep a
                // damaged layout with a standing marker intact as well.
                refuse_restore_marker(&root)?;
                match root.create_file(LOCK) {
                    Ok(file) => file,
                    Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists => {
                        root.open_file(LOCK, FileAccess::Modify)?
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        };
        private_file(&file)?;
        let mut lock = match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
            Ok(lock) => lock,
            Err((file, nix::errno::Errno::EWOULDBLOCK)) => {
                return Err(DataDirError::Held(read_holder(file)?));
            }
            Err((_, e)) => return Err(io::Error::from(e).into()),
        };
        let path = path.canonicalize()?;
        same_inode(&root, &ConfinedDir::open(&path)?)?;
        let named = root.open_file(LOCK, FileAccess::Untrusted)?;
        same_inode(&*lock, &named)?;
        // A restore may have taken and released the lock before this start.
        // Check before publishing the holder or recreating any moved member.
        refuse_restore_marker(&root)?;

        let record = holder_record(holder)?;
        lock.set_len(0)?;
        lock.rewind()?;
        lock.write_all(&record)?;
        lock.sync_all()?;
        for name in FIXED_DIRS {
            private_dir(&root.ensure_dir(name)?)?;
        }
        let blobs = root.open_dir("blobs")?;
        for name in ["sha256", "tmp"] {
            private_dir(&blobs.ensure_dir(name)?)?;
        }
        private_dir(&root.open_dir("spool")?.ensure_dir("finish")?)?;
        root.sync()?;
        Ok(Self {
            path,
            root,
            _lock: lock,
            #[cfg(feature = "test-support")]
            release_witness: None,
            _legacy: None,
        })
    }
}

fn refuse_restore_marker(root: &ConfinedDir) -> Result<(), DataDirError> {
    if root.has_entry(RESTORE_MARKER.as_ref())? {
        return Err(DataDirError::UnfinishedRestore);
    }
    Ok(())
}

#[derive(Debug, thiserror::Error)]
pub enum InitError {
    #[error(transparent)]
    Location(#[from] DataDirError),
    #[error(transparent)]
    Database(#[from] SqliteError),
}

impl From<io::Error> for InitError {
    fn from(error: io::Error) -> Self {
        Self::Location(error.into())
    }
}

impl From<ConfinedError> for InitError {
    fn from(error: ConfinedError) -> Self {
        Self::Location(error.into())
    }
}

pub(crate) struct InitRequest<'a> {
    pub(crate) project_dir: &'a Path,
    pub(crate) data_home: &'a Path,
    /// The caller's `ORCH_DATA_DIR`, when set.
    pub(crate) data_dir: Option<&'a Path>,
    /// Run by an agent or MCP, which creates with preapproval off (R133).
    pub(crate) agent_context: bool,
    pub(crate) holder: &'a Holder,
}

/// The outcome, with the stored trust policy for the caller to report.
#[derive(Debug, PartialEq, Eq)]
pub struct Initialized {
    pub project_id: String,
    pub data_dir: PathBuf,
    /// Whether this call established the project, or found it established.
    pub created: bool,
    pub preapproval: bool,
}

#[derive(Debug, Clone, Copy)]
pub(crate) enum Step<'a> {
    Destination,
    Holder,
    Layout,
    Seed,
    StateDir,
    Record,
    Pointer,
    Done,
    /// The sync that makes this name durable.
    #[cfg_attr(
        not(test),
        allow(dead_code, reason = "barrier path is used by fault injection")
    )]
    Barrier(&'a Path),
}

pub(crate) type Proceed<'a> = dyn FnMut(Step<'_>) -> io::Result<()> + 'a;

/// The composition must supply `orch_client::scan_legacy_state`. The client
/// and storage crates have no dependency on one another.
type LegacyScan = fn(BorrowedFd<'_>, &Path) -> Result<bool, String>;

/// Make `project_dir` a project, or verify a complete existing project.
/// `proceed` is given each creation step before it starts, and its error ends the call.
pub(crate) fn initialize(
    request: &InitRequest<'_>,
    scan_legacy: LegacyScan,
    proceed: &mut Proceed<'_>,
) -> Result<Initialized, InitError> {
    // Up to the destination's creation, everything only reads.
    if !request.project_dir.is_absolute() {
        return Err(invalid("the project directory must be absolute").into());
    }
    let project_path = request.project_dir.canonicalize()?;
    let project = ConfinedDir::open(&project_path)?;
    // One init of a project at a time, whatever data home each was given.
    let _exclusion = project
        .lock(FlockArg::LockExclusiveNonblock)
        .map_err(|error| {
            if error.kind() == io::ErrorKind::WouldBlock {
                DataDirError::Held("another init of this project".into())
            } else {
                error.into()
            }
        })?;
    let directory = project_path
        .to_str()
        .ok_or_else(|| invalid("the project directory is not UTF-8"))?;
    let id = default_name_from_canonical(&project_path);
    let pointer = read_pointer(&project, &id)?;
    let state = present_dir(&project, STATE)?;
    let check_legacy = |state: Option<&ConfinedDir>| {
        if let Some(state) = state
            && scan_legacy(state.as_fd(), &project_path.join(STATE)).map_err(invalid)?
        {
            return Err(invalid(
                "the project holds 1.0 state and no pointer; run orch import --dry-run",
            ));
        }
        Ok(())
    };
    if pointer.is_none() {
        check_legacy(state.as_ref())?;
    } else if state.is_none() {
        return Err(invalid("the .orch-project pointer has no .orchestry directory").into());
    }

    let home = outside(&project, request.data_home)?;
    let mut records = RecordParent::admit(&home, &id)?;
    let resolved = records
        .recorded()
        .map(|path| outside(&project, path))
        .transpose()?;
    let chosen = request
        .data_dir
        .map(|path| outside(&project, path))
        .transpose()?;
    if chosen.is_some() && resolved.is_some() && chosen != resolved {
        return Err(invalid("the project record names another data directory").into());
    }
    let destination = match chosen.or_else(|| resolved.clone()) {
        Some(path) => path,
        None => outside(&project, &home.join(&id))?,
    };
    if destination == home
        || home.starts_with(&destination)
        || destination.starts_with(home.join("projects"))
    {
        return Err(overlaps().into());
    }
    let line = destination
        .to_str()
        .ok_or_else(|| invalid("the data directory is not UTF-8"))?;
    parse_record_path(format!("{line}\n").as_bytes())?;
    let complete = pointer.is_some() && records.recorded().is_some();
    let verify = |records: &mut RecordParent,
                  state: Option<&ConfinedDir>,
                  expected_pointer: Option<&File>,
                  data: (&ConfinedDir, bool)|
     -> Result<(), DataDirError> {
        (|| {
            same_inode(&project, &ConfinedDir::open(&project_path)?)?;
            match (expected_pointer, read_pointer(&project, &id)?) {
                (None, None) => {}
                (Some(held), Some(named)) => same_inode(held, &named)?,
                _ => return Err(invalid("the .orch-project pointer appeared or disappeared")),
            }
            if let Some(state) = state {
                project.check_held_dir(STATE.as_ref(), state)?;
            } else if project.has_entry(STATE.as_ref())? {
                return Err(invalid("the .orchestry directory appeared"));
            }
            if expected_pointer.is_none() {
                check_legacy(state)?;
            }
            records.check()?;
            still_apart(&project, records, data)
        })()
        .map_err(changed)
    };

    let (anchor, anchor_path) = deepest(&destination)?;
    let whole = anchor_path == destination;
    proceed(Step::Destination)?;
    let verify_destination = |records: &mut RecordParent, anchor: &ConfinedDir, at: &Path| {
        let whole = at == destination;
        let (current_dir, current_path) = deepest(&destination)?;
        let exists = current_path == destination;
        if exists != whole {
            return Err(changed(invalid(
                "the data directory appeared or disappeared",
            )));
        }
        same_inode(anchor, &ConfinedDir::open(at)?).map_err(changed)?;
        if whole {
            same_inode(anchor, &current_dir).map_err(changed)?;
            private_dir(anchor)?;
            refuse_restore_marker(anchor)?;
        }
        verify(
            records,
            state.as_ref(),
            pointer.as_ref(),
            (&current_dir, exists),
        )?;
        if !local_filesystem(&current_dir)? {
            return Err(DataDirError::NetworkFilesystem);
        }
        Ok(())
    };
    verify_destination(&mut records, &anchor, anchor_path)?;

    let claim = Claim {
        project_id: &id,
        project_dir: directory,
        name: project_path
            .file_name()
            .and_then(|name| name.to_str())
            .unwrap_or(&id),
    };
    let lock_destination = |root: &ConfinedDir| {
        root.lock(FlockArg::LockExclusiveNonblock).map_err(|error| {
            if error.kind() == io::ErrorKind::WouldBlock {
                DataDirError::Held("another init of this data directory".into())
            } else {
                error.into()
            }
        })
    };
    // Exclude other initializers even when there is no lock file yet. The
    // ordinary data lock takes over when it exists and protects SQLite reads.
    let existing_exclusion = whole.then(|| lock_destination(&anchor)).transpose()?;
    if whole && !is_empty(&anchor, None)? {
        check_existing_entries(&anchor)?;
        let guard = match ImportGuard::acquire(&destination) {
            Ok(guard) => guard,
            Err(DataDirError::Confined(ConfinedError::Io(e)))
                if e.kind() == io::ErrorKind::NotFound =>
            {
                return Err(refused(&destination, "it has no data lock").into());
            }
            Err(error) => return Err(error.into()),
        };
        proceed(Step::Holder)?;
        same_inode(&anchor, &guard.root).map_err(changed)?;
        verify_destination(&mut records, &guard.root, &destination)?;
        guard.check_identity().map_err(changed)?;
        let ownership = inspect(&guard.root, &destination.join("orch.db"), &claim)
            .map_err(|_| refused(&destination, "its database ownership could not be read"))?;
        let preapproval = match ownership {
            Ownership::Owned(preapproval) => preapproval,
            Ownership::Foreign(why) => return Err(refused(&destination, why).into()),
        };
        if !complete {
            return Err(refused(
                &destination,
                "the pointer and project record are incomplete",
            )
            .into());
        }
        verify_destination(&mut records, &guard.root, &destination)?;
        guard.check_identity().map_err(changed)?;
        return Ok(Initialized {
            project_id: id,
            data_dir: destination,
            created: false,
            preapproval,
        });
    }
    if pointer.is_some() || records.recorded().is_some() {
        return Err(refused(
            &destination,
            "the pointer or project record has no initialized data",
        )
        .into());
    }

    holder_record(request.holder)?;
    proceed(Step::Holder)?;
    verify_destination(&mut records, &anchor, anchor_path)?;
    let root = if whole {
        anchor
    } else {
        create_dirs(&destination, anchor_path, anchor)?
    };
    let new_exclusion = (!whole).then(|| lock_destination(&root)).transpose()?;
    verify_destination(&mut records, &root, &destination)?;
    if !is_empty(&root, None)? {
        return Err(refused(&destination, "it holds unrelated files").into());
    }
    let lock = root.create_file(LOCK)?;
    let guard = ImportGuard::acquire(&destination)?;
    same_inode(&*guard.lock, &lock).map_err(changed)?;
    same_inode(&root, &guard.root).map_err(changed)?;
    proceed(Step::Layout)?;
    verify_destination(&mut records, &guard.root, &destination)?;
    if !is_empty(&guard.root, Some(LOCK))? {
        return Err(refused(&destination, "it holds unrelated files").into());
    }
    let data = guard
        .into_data_dir(request.holder)
        .map_err(|failed| failed.error)?;
    // The data lock remains held through publication.
    drop((existing_exclusion, new_exclusion));
    records.create().map_err(changed)?;
    let unchanged = |records: &mut RecordParent, state: Option<&ConfinedDir>, pointer| {
        data.check_identity().map_err(changed)?;
        verify(records, state, pointer, (data.root(), true))
    };

    proceed(Step::Seed)?;
    unchanged(&mut records, state.as_ref(), None)?;
    let preapproval = !request.agent_context;
    seed(&data, &claim, preapproval)?;
    for name in ["orch.db", "orch.db-wal"] {
        if let Some(file) = data.root().open_file_if_present(name, FileAccess::Read)? {
            proceed(Step::Barrier(&destination.join(name)))?;
            file.sync_all()?;
        }
    }
    proceed(Step::Barrier(&destination))?;
    data.root().sync()?;
    sync_ancestors(&destination, proceed)?;

    proceed(Step::StateDir)?;
    unchanged(&mut records, state.as_ref(), None)?;
    let state = match state {
        Some(state) => state,
        None => project.ensure_dir(STATE)?,
    };
    proceed(Step::Barrier(&project_path.join(STATE)))?;
    state.sync()?;
    proceed(Step::Barrier(&project_path))?;
    project.sync()?;

    proceed(Step::Record)?;
    unchanged(&mut records, Some(&state), None)?;
    records.publish(&destination)?;
    proceed(Step::Barrier(&home.join("projects")))?;
    if let Some(projects) = records.projects() {
        projects.sync()?;
    }
    proceed(Step::Barrier(&home))?;
    records.anchor().sync()?;
    sync_ancestors(&home, proceed)?;

    proceed(Step::Pointer)?;
    unchanged(&mut records, Some(&state), None)?;
    let pointer = project.publish_new_file(
        POINTER.as_ref(),
        format!("{id}\n").as_bytes(),
        Mode::from_bits_truncate(0o644),
    )?;
    proceed(Step::Done)?;
    unchanged(&mut records, Some(&state), Some(&pointer))?;
    Ok(Initialized {
        project_id: id,
        data_dir: destination,
        created: true,
        preapproval,
    })
}

fn invalid(message: impl Into<String>) -> DataDirError {
    DataDirError::InvalidLocation(message.into())
}

fn refused(path: &Path, why: &str) -> DataDirError {
    invalid(format!(
        "data directory {path:?} refused: {why}. You may choose another folder, or remove this one only if you started this creation and know it is safe."
    ))
}

fn changed(error: DataDirError) -> DataDirError {
    invalid(format!(
        "a directory, pointer, lock or record changed during init: {error}"
    ))
}

fn overlaps() -> DataDirError {
    invalid("the data directory overlaps the record directory")
}

/// Whether the project already carries its pointer. Anything else under that
/// name is somebody's and stays.
fn read_pointer(project: &ConfinedDir, id: &str) -> Result<Option<File>, DataDirError> {
    let Some(file) = project.open_file_if_present(POINTER, FileAccess::Untrusted)? else {
        return Ok(None);
    };
    let mut bytes = Vec::new();
    (&file).take(65).read_to_end(&mut bytes)?;
    if bytes != format!("{id}\n").as_bytes() {
        return Err(invalid(format!(
            "{POINTER} does not name this project; it is left as it is"
        )));
    }
    Ok(Some(file))
}

fn present_dir(parent: &ConfinedDir, name: &str) -> Result<Option<ConfinedDir>, DataDirError> {
    match parent.open_dir(name) {
        Ok(dir) => Ok(Some(dir)),
        Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => Ok(None),
        Err(e) => Err(e.into()),
    }
}

/// `path` as it resolves, refused unless it is apart from the project: neither
/// is, holds or lies below the other. Judged by the identities of the opened
/// directories, so a link, or a second mount of either of the two, is seen
/// through. A second mount of a directory *inside* the project is not: nothing
/// above it leads back to the project, and without reading the mount table that
/// cannot be proven. First use has to settle it.
fn outside(project: &ConfinedDir, path: &Path) -> Result<PathBuf, DataDirError> {
    let resolved = resolve_location(path)?;
    let (anchor, at) = deepest(&resolved)?;
    if !apart(project, &anchor, at == resolved)? {
        return Err(invalid(format!(
            "data location {resolved:?} must be disjoint from the project"
        )));
    }
    Ok(resolved)
}

/// The deepest existing directory of `path` and its ancestors, held open.
fn deepest(path: &Path) -> Result<(ConfinedDir, &Path), DataDirError> {
    for dir in path.ancestors() {
        match ConfinedDir::open(dir) {
            Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::NotFound => {}
            opened => return Ok((opened?, dir)),
        }
    }
    Err(invalid("no part of a data location exists"))
}

/// Whether a location is outside the project and, when it exists as a `whole`,
/// not around it either.
fn apart(project: &ConfinedDir, location: &ConfinedDir, whole: bool) -> Result<bool, DataDirError> {
    Ok(!below(location, project)? && !(whole && below(project, location)?))
}

/// Disjointness again, of everything that is held: the roots from the project,
/// and the destination from the record directory.
fn still_apart(
    project: &ConfinedDir,
    records: &RecordParent,
    (data, whole): (&ConfinedDir, bool),
) -> Result<(), DataDirError> {
    // A missing data home may well be created above the project's own parent.
    let mut disjoint =
        apart(project, data, whole)? && apart(project, records.anchor(), records.home().is_some())?;
    if let Some(projects) = records.projects() {
        disjoint &= apart(project, projects, true)?;
        if below(data, projects)? || (whole && below(projects, data)?) {
            return Err(overlaps());
        }
    }
    if !disjoint {
        return Err(invalid(
            "a data location is no longer disjoint from the project",
        ));
    }
    if let Some(home) = records.home()
        && whole
        && below(home, data)?
    {
        return Err(overlaps());
    }
    Ok(())
}

/// Whether `inner` is `outer` or lies below it, going up from the open `inner`.
fn below(inner: &ConfinedDir, outer: &ConfinedDir) -> Result<bool, DataDirError> {
    let outer = outer.identity()?;
    let mut here = inner.identity()?;
    let mut dir = inner.parent_dir()?;
    loop {
        if here == outer {
            return Ok(true);
        }
        let up = dir.identity()?;
        // The root is above itself.
        if up == here {
            return Ok(false);
        }
        here = up;
        dir = dir.parent_dir()?;
    }
}

/// `path` with what exists of it resolved and the missing rest appended.
/// Refuses a link as the last name, a link to nowhere and what cannot be seen.
fn resolve_location(path: &Path) -> Result<PathBuf, DataDirError> {
    if !path.is_absolute() || path.components().any(|part| part == Component::ParentDir) {
        return Err(invalid("a data location must be absolute and free of '..'"));
    }
    let path: PathBuf = path.components().collect();
    let mut existing = path.as_path();
    let mut missing = Vec::new();
    loop {
        match existing.symlink_metadata() {
            Ok(found) if missing.is_empty() && found.is_symlink() => {
                return Err(invalid(format!(
                    "data location {existing:?} is a symbolic link"
                )));
            }
            Ok(_) => break,
            Err(e) if e.kind() == io::ErrorKind::NotFound => {
                let (parent, name) = existing
                    .parent()
                    .zip(existing.file_name())
                    .ok_or_else(|| invalid("no part of a data location exists"))?;
                missing.push(name);
                existing = parent;
            }
            Err(e) => return Err(e.into()),
        }
    }
    let mut resolved = existing.canonicalize()?;
    resolved.extend(missing.iter().rev());
    Ok(resolved)
}

/// Start from the verified ancestor. The destination itself must still be
/// absent at the exclusive mkdir, even when another project's home now exists.
fn create_dirs(
    path: &Path,
    at: &Path,
    mut anchor: ConfinedDir,
) -> Result<ConfinedDir, DataDirError> {
    let tail = path
        .strip_prefix(at)
        .map_err(|_| invalid("the data directory moved"))?;
    let last = tail
        .file_name()
        .ok_or_else(|| invalid("a data location has no name"))?;
    for part in tail.parent().into_iter().flat_map(Path::components) {
        anchor = anchor.ensure_dir(part)?;
        private_dir(&anchor)?;
    }
    Ok(anchor.create_dir(last)?)
}

fn is_empty(root: &ConfinedDir, except: Option<&str>) -> Result<bool, DataDirError> {
    let mut listing = root.entries()?;
    for entry in listing.iter() {
        let entry = entry.map_err(io::Error::from)?;
        let name = entry.file_name().to_bytes();
        if !matches!(name, b"." | b"..") && Some(name) != except.map(str::as_bytes) {
            return Ok(false);
        }
    }
    Ok(true)
}

/// Sync the directories that name `path`, through the first one that another
/// user owns.
fn sync_ancestors(path: &Path, proceed: &mut Proceed<'_>) -> Result<(), DataDirError> {
    let owner = nix::unistd::geteuid().as_raw();
    for dir in path.ancestors().skip(1) {
        let owned = dir.metadata()?.uid() == owner;
        let file = match File::open(dir) {
            Ok(file) => file,
            Err(e) if !owned && e.kind() == io::ErrorKind::PermissionDenied => break,
            Err(e) => return Err(e.into()),
        };
        proceed(Step::Barrier(dir))?;
        file.sync_all()?;
        if !owned {
            break;
        }
    }
    Ok(())
}

#[cfg(test)]
#[cfg(target_os = "linux")]
mod tests;
