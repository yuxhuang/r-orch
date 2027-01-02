//! R34 `orch init` for a 1.1 project.
//!
//! Create only in an empty destination. Keep custody through the durable
//! database and discovery record, then publish the pointer last. Both
//! discovery files and matching storage ownership are required for a repeat.
use super::confined::{ConfinedDir, ConfinedError, FileAccess};
use super::paths::{RecordParent, default_name_from_canonical, parse_record_path};
#[cfg(target_os = "linux")]
use super::private_entry;
use super::{
    DataDir, DataDirError, FIXED_DIRS, Holder, ImportGuard, LegacyGuard, RESTORE_MARKER,
    check_existing_entries, holder_record, local_filesystem, private_dir, private_file,
    read_holder, same_inode,
};
use crate::sqlite::SqliteError;
use crate::sqlite::init::{Claim, Ownership, inspect, seed, seed_with_settings};
use nix::fcntl::{Flock, FlockArg};
use nix::sys::stat::{Mode, fchmod, mkdirat};
#[cfg(target_os = "linux")]
use nix::{
    fcntl::{OFlag, openat},
    sys::stat::{SFlag, fstat},
};
use std::ffi::OsStr;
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
        Self::acquire_start(
            path,
            holder,
            &mut None,
            &mut None,
            || Ok(()),
            false,
            File::write,
        )
    }

    /// The caller owns any guard as soon as flock succeeds, even when the
    /// subsequent identity, restore, holder or layout checks fail.
    /// `admit` orders each individual mutation against startup cancellation.
    #[doc(hidden)]
    pub fn acquire_for_start_in(
        path: &Path,
        holder: &Holder,
        native: &mut Option<Flock<File>>,
        legacy: &mut Option<LegacyGuard>,
        admit: impl FnMut() -> io::Result<()>,
    ) -> Result<Self, DataDirError> {
        Self::acquire_start(path, holder, native, legacy, admit, true, File::write)
    }

    fn acquire_start(
        path: &Path,
        holder: &Holder,
        native: &mut Option<Flock<File>>,
        legacy: &mut Option<LegacyGuard>,
        mut admit: impl FnMut() -> io::Result<()>,
        recover_creation: bool,
        mut write: impl FnMut(&mut File, &[u8]) -> io::Result<usize>,
    ) -> Result<Self, DataDirError> {
        if !path.is_absolute() {
            return Err(invalid("data directory must be absolute"));
        }
        let root = ConfinedDir::open(path)?;
        private_dir(&root)?;
        if !local_filesystem(&root)? {
            return Err(DataDirError::NetworkFilesystem);
        }

        let file = match open_start_lock(&root, path, recover_creation, &mut admit)? {
            Some(file) => file,
            None => {
                // With no lock inode there is no restore to wait for. Keep a
                // damaged layout with a standing marker intact as well.
                refuse_restore_marker(&root)?;
                let mode = Mode::S_IRUSR | Mode::S_IWUSR;
                admit()?;
                match root.create_held_file(OsStr::new(LOCK), mode) {
                    Ok(file) => {
                        admit()?;
                        ConfinedDir::set_file_mode(&file, mode)?;
                        file
                    }
                    Err(ConfinedError::Io(e)) if e.kind() == io::ErrorKind::AlreadyExists => {
                        if recover_creation {
                            open_start_lock(&root, path, true, &mut admit)?.ok_or_else(|| {
                                invalid("startup lock disappeared during creation")
                            })?
                        } else {
                            root.open_file(LOCK, FileAccess::Modify)?
                        }
                    }
                    Err(e) => return Err(e.into()),
                }
            }
        };
        private_file(&file)?;
        admit()?;
        *native = Some(match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
            Ok(lock) => lock,
            Err((file, nix::errno::Errno::EWOULDBLOCK)) => {
                return Err(DataDirError::Held(read_holder(file)?));
            }
            Err((_, e)) => return Err(io::Error::from(e).into()),
        });
        let lock = native.as_mut().expect("the native startup lock is held");
        let path = path.canonicalize()?;
        same_inode(&root, &ConfinedDir::open(&path)?)?;
        let named = root.open_file(LOCK, FileAccess::Untrusted)?;
        same_inode(&**lock, &named)?;
        // A restore may have taken and released the lock before this start.
        // Check before publishing the holder or recreating any moved member.
        refuse_restore_marker(&root)?;

        let record = holder_record(holder)?;
        admit()?;
        lock.set_len(0)?;
        lock.rewind()?;
        let mut remaining = record.as_slice();
        while !remaining.is_empty() {
            admit()?;
            match write(lock, remaining) {
                Ok(0) => return Err(io::Error::from(io::ErrorKind::WriteZero).into()),
                Ok(written) => remaining = &remaining[written..],
                Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
                Err(error) => return Err(error.into()),
            }
        }
        admit()?;
        lock.sync_all()?;
        for name in FIXED_DIRS {
            ensure_start_dir(&root, name, recover_creation, &mut admit)?;
        }
        let blobs = root.open_dir("blobs")?;
        for name in ["sha256", "tmp"] {
            ensure_start_dir(&blobs, name, recover_creation, &mut admit)?;
        }
        ensure_start_dir(
            &root.open_dir("spool")?,
            "finish",
            recover_creation,
            &mut admit,
        )?;
        admit()?;
        root.sync()?;
        Ok(Self {
            path,
            root,
            _lock: native.take().expect("the native startup lock is held"),
            #[cfg(feature = "test-support")]
            release_witness: None,
            _legacy: legacy.take(),
        })
    }
}

fn open_start_lock(
    root: &ConfinedDir,
    path: &Path,
    recover_creation: bool,
    admit: &mut impl FnMut() -> io::Result<()>,
) -> Result<Option<File>, DataDirError> {
    #[cfg(not(target_os = "linux"))]
    let _ = (path, recover_creation, admit);
    #[cfg(target_os = "linux")]
    if recover_creation {
        let Some(entry) = hold_start_entry(root, LOCK)? else {
            return Ok(None);
        };
        let stat = fstat(&entry).map_err(io::Error::from)?;
        if SFlag::from_bits_truncate(stat.st_mode) == SFlag::S_IFLNK {
            return Err(ConfinedError::Symlink(LOCK.into()).into());
        }
        if SFlag::from_bits_truncate(stat.st_mode) != SFlag::S_IFREG {
            return Err(ConfinedError::WrongType(LOCK.into()).into());
        }
        if stat.st_nlink != 1 {
            return Err(ConfinedError::HardLink(LOCK.into()).into());
        }
        private_entry(&stat)?;
        let mode = stat.st_mode & 0o7777;
        if mode & 0o600 != 0o600 && mode & !0o600 == 0 && stat.st_size == 0 {
            // A lock created but not yet chmodded has no holder. Repair only
            // that shape, and leave an unfinished restore alone.
            same_inode(root, &ConfinedDir::open(&path.canonicalize()?)?)?;
            refuse_restore_marker(root)?;
            repair_start_mode(root, LOCK.as_ref(), &entry, 0o600, admit)?;
        }
        let file = root.open_file(LOCK, FileAccess::Modify)?;
        same_inode(&entry, &file)?;
        return Ok(Some(file));
    }
    Ok(root.open_file_if_present(LOCK, FileAccess::Modify)?)
}

#[cfg(target_os = "linux")]
fn hold_start_entry(root: &ConfinedDir, name: &str) -> Result<Option<File>, DataDirError> {
    match openat(
        root.as_fd(),
        name,
        OFlag::O_PATH | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => Ok(Some(File::from(fd))),
        Err(nix::errno::Errno::ENOENT) => Ok(None),
        Err(error) => Err(io::Error::from(error).into()),
    }
}

#[cfg(target_os = "linux")]
fn repair_start_mode(
    root: &ConfinedDir,
    name: &OsStr,
    validated: &File,
    mode: u32,
    admit: &mut impl FnMut() -> io::Result<()>,
) -> Result<(), DataDirError> {
    let entry = root.hold_recovery_entry_no_mount(name).map_err(|error| {
        if name != "backups" {
            return DataDirError::from(error);
        }
        // Match the later startup backup check when recovery refuses first.
        let cause = match &error {
            ConfinedError::Io(error)
                if error.raw_os_error() == Some(nix::errno::Errno::EXDEV as i32) =>
            {
                "backups/ crosses the data directory's mount"
            }
            _ => "cannot verify that backups/ shares the data directory's mount",
        };
        io::Error::other(format!(
            "{cause}: {error}. Leave restore files intact, return backups/ to the data \
             directory's mount while the daemon is stopped and the directory is idle, then use \
             an export archive for a copy on another disk"
        ))
        .into()
    })?;
    same_inode(validated, &entry)?;
    root.check_held_entry(name, &entry)?;
    admit()?;
    ConfinedDir::set_held_entry_mode(&entry, mode)?;
    Ok(())
}

// All callers pass fixed layout components. Separate mkdir, mode and sync
// admissions so a stalled open cannot start any of them after cancellation.
fn ensure_start_dir(
    root: &ConfinedDir,
    name: &str,
    recover_creation: bool,
    admit: &mut impl FnMut() -> io::Result<()>,
) -> Result<(), DataDirError> {
    admit()?;
    let mode = Mode::S_IRWXU;
    let created = match mkdirat(root.as_fd(), name, mode) {
        Ok(()) => true,
        Err(nix::errno::Errno::EEXIST) => false,
        Err(nix::errno::Errno::ELOOP) => return Err(ConfinedError::Symlink(name.into()).into()),
        Err(error) => return Err(ConfinedError::Io(error.into()).into()),
    };
    #[cfg(target_os = "linux")]
    if recover_creation {
        let entry = hold_start_entry(root, name)?
            .ok_or_else(|| invalid("startup layout directory disappeared"))?;
        let stat = fstat(&entry).map_err(io::Error::from)?;
        if SFlag::from_bits_truncate(stat.st_mode) == SFlag::S_IFLNK {
            return Err(ConfinedError::Symlink(name.into()).into());
        }
        if SFlag::from_bits_truncate(stat.st_mode) != SFlag::S_IFDIR {
            return Err(ConfinedError::WrongType(name.into()).into());
        }
        private_entry(&stat)?;
        let bits = stat.st_mode & 0o7777;
        if created || bits != 0o700 && bits & !0o700 == 0 {
            repair_start_mode(root, name.as_ref(), &entry, 0o700, admit)?;
        }
        let dir = root.open_dir(name)?;
        same_inode(&entry, &dir)?;
        // Existing entries may have been interrupted after chmod but before
        // either sync, so finish both barriers on reacquisition too.
        return sync_start_dir(root, &dir, admit);
    }
    #[cfg(not(target_os = "linux"))]
    let _ = recover_creation;
    let dir = root.open_dir(name)?;
    if created {
        admit()?;
        fchmod(dir.as_fd(), mode).map_err(io::Error::from)?;
        sync_start_dir(root, &dir, admit)?;
    }
    private_dir(&dir)
}

fn sync_start_dir(
    root: &ConfinedDir,
    dir: &ConfinedDir,
    admit: &mut impl FnMut() -> io::Result<()>,
) -> Result<(), DataDirError> {
    admit()?;
    dir.sync()?;
    admit()?;
    root.sync()?;
    Ok(())
}

impl ImportGuard {
    /// Read-only startup diagnostics keep the raw lock in caller custody
    /// before checking the path or existing entries. The import command still
    /// uses its ordinary acquisition and refusal cleanup.
    #[doc(hidden)]
    pub fn acquire_for_start_diagnostic(
        path: &Path,
        native: &mut Option<Flock<File>>,
        retained: &mut Option<Self>,
        admit: impl FnOnce() -> io::Result<()>,
    ) -> Result<(), DataDirError> {
        if !path.is_absolute() {
            return Err(invalid("data directory must be absolute"));
        }
        let root = ConfinedDir::open(path)?;
        private_dir(&root)?;
        if !local_filesystem(&root)? {
            return Err(DataDirError::NetworkFilesystem);
        }
        let file = root.open_file(LOCK, FileAccess::Untrusted)?;
        private_file(&file)?;
        admit()?;
        *native = Some(match Flock::lock(file, FlockArg::LockExclusiveNonblock) {
            Ok(lock) => lock,
            Err((_, nix::errno::Errno::EWOULDBLOCK)) => {
                return Err(DataDirError::Held("existing import destination".into()));
            }
            Err((_, error)) => return Err(io::Error::from(error).into()),
        });
        *retained = Some(Self {
            path: path.canonicalize()?,
            root,
            lock: native.take().expect("the import diagnostic lock is held"),
        });
        let guard = retained
            .as_ref()
            .expect("the import diagnostic kept custody");
        guard.check_identity()?;
        check_existing_entries(&guard.root)?;
        Ok(())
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
    #[error("the project holds 1.0 state and no pointer; run orch import --dry-run")]
    LegacyState,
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

/// The initial CLI settings and the contents of the two AP6 authored files.
pub struct InitSettings<'a> {
    pub name: Option<&'a str>,
    pub adapter: &'a str,
    pub prompt_mode: orch_domain::PromptMode,
    /// Prepare the repository and select workspace mode for an admitted new
    /// project, while the init locks are held. Called with the admitted project
    /// directory, for all file access in it, and its canonical name, for Git.
    pub prepare_workspace:
        &'a dyn Fn(&ConfinedDir, &Path) -> io::Result<orch_domain::WorkspaceMode>,
    pub gitignore: &'a str,
    pub workspace_exclude: &'a str,
}

impl InitSettings<'_> {
    fn authored_files(&self) -> [(&'static str, &[u8]); 2] {
        [
            (".gitignore", self.gitignore.as_bytes()),
            ("workspace-exclude", self.workspace_exclude.as_bytes()),
        ]
    }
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
    initialize_with_settings(request, scan_legacy, None, proceed)
}

pub(crate) fn initialize_with_settings(
    request: &InitRequest<'_>,
    scan_legacy: LegacyScan,
    settings: Option<&InitSettings<'_>>,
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
    let has_legacy = |state: Option<&ConfinedDir>| match state {
        Some(state) => scan_legacy(state.as_fd(), &project_path.join(STATE)).map_err(invalid),
        None => Ok(false),
    };
    if pointer.is_none() {
        if has_legacy(state.as_ref())? {
            return Err(InitError::LegacyState);
        }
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
                if let Some(settings) = settings {
                    for (name, _) in settings.authored_files() {
                        state.open_file_if_present(name, FileAccess::Untrusted)?;
                    }
                }
            } else if project.has_entry(STATE.as_ref())? {
                return Err(invalid("the .orchestry directory appeared"));
            }
            if expected_pointer.is_none() && has_legacy(state)? {
                return Err(invalid(InitError::LegacyState.to_string()));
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
        name: settings
            .and_then(|settings| settings.name)
            .unwrap_or_else(|| {
                project_path
                    .file_name()
                    .and_then(|name| name.to_str())
                    .unwrap_or(&id)
            }),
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
    if let Some(settings) = settings {
        let workspace_mode = (settings.prepare_workspace)(&project, &project_path)?;
        unchanged(&mut records, state.as_ref(), None)?;
        seed_with_settings(&data, &claim, preapproval, Some((settings, workspace_mode)))?;
    } else {
        seed(&data, &claim, preapproval)?;
    }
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
    if let Some(settings) = settings {
        unchanged(&mut records, Some(&state), None)?;
        for (name, bytes) in settings.authored_files() {
            if state
                .open_file_if_present(name, FileAccess::Untrusted)?
                .is_none()
            {
                state.publish_new_file(name.as_ref(), bytes, Mode::S_IRUSR | Mode::S_IWUSR)?;
            }
        }
    }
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

#[cfg(all(test, target_os = "linux"))]
mod restart_tests {
    use super::*;
    use crate::data_dir::LockKind;
    use crate::data_dir::confined::RECOVERY_MOUNT_OPEN_FAULT;
    use nix::errno::Errno;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn startup_backup_mode_recovery_checks_mount_before_chmod() {
        let data = tempfile::tempdir().expect("create a private synthetic data root");
        let backups = data.path().join("backups");
        std::fs::create_dir(&backups).expect("create the incomplete backups directory");
        std::fs::set_permissions(&backups, std::fs::Permissions::from_mode(0o600))
            .expect("leave backups without owner search permission");
        let root = ConfinedDir::open(data.path()).expect("open the synthetic data root");

        for (errno, cause) in [
            (Errno::EXDEV, "backups/ crosses the data directory's mount"),
            (
                Errno::ENOSYS,
                "cannot verify that backups/ shares the data directory's mount",
            ),
        ] {
            RECOVERY_MOUNT_OPEN_FAULT.set(Some(errno));
            let mut admissions = 0;
            let result = ensure_start_dir(&root, "backups", true, &mut || {
                admissions += 1;
                Ok(())
            });
            let diagnostic = result.expect_err("refuse unverified backups").to_string();
            assert!(diagnostic.starts_with(cause), "{diagnostic}");
            assert!(diagnostic.contains("Leave restore files intact"));
            assert!(diagnostic.contains("then use an export archive"));
            assert_eq!(admissions, 1, "only mkdir may be admitted");
            assert_eq!(
                std::fs::metadata(&backups)
                    .expect("stat the refused backups directory")
                    .permissions()
                    .mode()
                    & 0o7777,
                0o600
            );
        }

        ensure_start_dir(&root, "backups", true, &mut || Ok(()))
            .expect("recover the held same-mount backups directory");
        let recovered = root
            .open_dir_no_mount("backups")
            .expect("reopen the recovered directory on the same mount");
        assert_eq!(
            fstat(recovered.as_fd())
                .expect("stat recovered backups")
                .st_mode
                & 0o7777,
            0o700
        );
    }

    #[test]
    fn reacquires_after_a_real_short_holder_write() {
        let scratch = tempfile::tempdir().expect("create a private synthetic root");
        let data = scratch.path().join("data");
        let legacy = scratch.path().join("legacy");
        for dir in [&data, &legacy] {
            std::fs::create_dir(dir).expect("create the synthetic directory");
            std::fs::set_permissions(dir, std::fs::Permissions::from_mode(0o700))
                .expect("set the private directory mode");
        }
        let legacy_lock = legacy.join(".daemon-owner.lock");
        std::fs::write(&legacy_lock, b"untouched legacy holder").expect("seed the legacy holder");
        let lock = data.join(LOCK);
        let mut holder = Holder {
            kind: LockKind::Daemon,
            pid: 11,
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "test".into(),
        };
        std::fs::write(&lock, b"long old holder that must be removed")
            .expect("seed the old holder");
        std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o600))
            .expect("set the private lock mode");
        let mut legacy_guard = LegacyGuard::acquire(&legacy).expect("take legacy custody");
        let mut native = None;
        let mut admitted = 0;
        let result = DataDir::acquire_start(
            &data,
            &holder,
            &mut native,
            &mut legacy_guard,
            || {
                admitted += 1;
                if admitted == 4 {
                    return Err(io::Error::other("stop before the remainder"));
                }
                Ok(())
            },
            true,
            |lock, bytes| {
                assert!(bytes.len() > 8);
                lock.write(&bytes[..8])
            },
        );
        assert!(
            matches!(result, Err(DataDirError::Io(error)) if error.to_string() == "stop before the remainder")
        );
        assert!(native.is_some());
        assert!(matches!(
            LegacyGuard::acquire(&legacy),
            Err(DataDirError::LegacyHeld)
        ));
        let bytes = std::fs::read(&lock).expect("read the genuine partial holder");
        assert_eq!(
            bytes,
            holder_record(&holder).expect("serialize the test holder")[..8]
        );
        assert!(!data.join("blobs").exists());
        drop(native.take());
        drop(legacy_guard.take());

        holder.pid = 22;
        legacy_guard = LegacyGuard::acquire(&legacy).expect("reacquire the legacy lock");
        let recovered = DataDir::acquire_for_start_in(
            &data,
            &holder,
            &mut native,
            &mut legacy_guard,
            || Ok(()),
        )
        .expect("reacquire and rewrite the partial holder");
        assert!(matches!(
            LegacyGuard::acquire(&legacy),
            Err(DataDirError::LegacyHeld)
        ));
        assert_eq!(
            std::fs::read(lock).expect("read the rewritten holder"),
            holder_record(&holder).expect("serialize the replacement holder")
        );
        assert_eq!(
            std::fs::read(legacy_lock).expect("read unchanged legacy bytes"),
            b"untouched legacy holder"
        );
        drop(recovered);
    }

    #[test]
    fn startup_mode_recovery_preserves_a_marked_restore_and_refuses_a_link() {
        let data = tempfile::tempdir().expect("create a private synthetic data root");
        // `tempdir` follows the umask, and a shared mode is refused before
        // the marker is read.
        std::fs::set_permissions(data.path(), std::fs::Permissions::from_mode(0o700))
            .expect("set the private directory mode");
        let lock = data.path().join(LOCK);
        let marker = data.path().join(RESTORE_MARKER);
        let holder = Holder {
            kind: LockKind::Daemon,
            pid: 22,
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "test".into(),
        };
        std::fs::File::create(&lock).expect("create the empty lock prefix");
        std::fs::set_permissions(&lock, std::fs::Permissions::from_mode(0o400))
            .expect("leave the restricted lock mode");
        std::fs::write(&marker, b"synthetic restore").expect("mark the unfinished restore");
        let mut admits = 0;
        let mut acquire = || {
            DataDir::acquire_for_start_in(data.path(), &holder, &mut None, &mut None, || {
                admits += 1;
                Ok(())
            })
        };
        let refused = acquire();
        assert!(
            matches!(refused, Err(DataDirError::UnfinishedRestore)),
            "{:?}",
            refused.err()
        );
        assert_eq!(
            std::fs::read(&marker).expect("read the retained marker"),
            b"synthetic restore"
        );
        std::fs::remove_file(&marker).expect("remove the fixture marker for the link case");
        let alias = data.path().join("alias");
        std::fs::hard_link(&lock, &alias).expect("link the restricted fixture inode");
        assert!(matches!(
            acquire(),
            Err(DataDirError::Confined(ConfinedError::HardLink(_)))
        ));
        assert_eq!(admits, 0);
        assert_eq!(
            std::fs::metadata(alias)
                .expect("stat the linked inode")
                .mode()
                & 0o7777,
            0o400
        );
        assert!(!data.path().join("blobs").exists());
    }
}
