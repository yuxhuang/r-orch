//! Read-only 1.1 project selection (spec R34, R107, R135).
//!
//! The order is 1.0's. `ORCH_SOCKET` picks the endpoint and never the
//! project; the project is `ORCH_PROJECT_ROOT`, else the nearest ancestor of
//! the working directory holding the pointer file.

use super::{Project, validate_socket, validate_start_socket};
use crate::{ClientConfig, ClientError, NoDaemon};
use nix::dir::Dir;
use nix::errno::Errno;
use nix::fcntl::{AtFlags, OFlag, openat};
use nix::sys::stat::{Mode, SFlag, fstatat};
use orch_proto::path::escape_controls;
use std::ffi::OsStr;
use std::fs::OpenOptions;
use std::io::{ErrorKind, Read};
use std::os::fd::{AsFd, BorrowedFd};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::OpenOptionsExt;
use std::path::{Path, PathBuf};

const POINTER_FILE: &str = ".orch-project";
/// R107: the longest id and its newline.
const MAX_POINTER_BYTES: u64 = 64;
/// What `orch import` makes rows of (spec "Import rules"), with the type it
/// takes there. Any one is 1.0 state, as the importer asks for no other. 1.1
/// writes none (AP6), so `workspaces/`, the authored files and orch-peer's own
/// do not count.
const LEGACY_STATE: [(&str, SFlag); 10] = [
    ("config.yml", SFlag::S_IFREG),
    ("state.json", SFlag::S_IFREG),
    ("tasks", SFlag::S_IFDIR),
    ("agents", SFlag::S_IFDIR),
    ("goals", SFlag::S_IFDIR),
    ("teams", SFlag::S_IFDIR),
    ("messages", SFlag::S_IFDIR),
    ("context", SFlag::S_IFDIR),
    ("runs", SFlag::S_IFDIR),
    ("attachments", SFlag::S_IFDIR),
];
/// `templates/` counts only for what `orch import` takes there, a name ending in
/// `.md`. The organisation templates in `~/.orchestry/templates/` are
/// directories whose names hold no dot, so they are no project's state.
const LEGACY_TEMPLATES: &str = "templates";
const TEMPLATE_SUFFIX: &[u8] = b".md";
/// The most entries of `templates/` looked through; 1.0 writes one.
const MAX_TEMPLATE_ENTRIES: usize = 1024;
const IMPORT_HINT: &str = "orch import --dry-run";
const UNREADABLE_DIRECTORY: &str =
    "it is not a directory that can be read, and no link is followed";

#[derive(Debug)]
pub(crate) struct Selection {
    /// The project directory and the pinned identity of its `.orchestry/`.
    pub(crate) project: Project,
    /// The project id its pointer holds.
    pub(crate) id: String,
    /// The validated `ORCH_SOCKET`, when set.
    pub(crate) socket: Option<PathBuf>,
}

#[derive(Debug, thiserror::Error)]
pub(crate) enum PointerError {
    /// Something is there, a pointer (R107) or 1.0 state, and it cannot be
    /// accepted.
    #[error("refusing `{}`: {reason}", escape_controls(&path.to_string_lossy()))]
    Refused { path: PathBuf, reason: &'static str },
    /// R34: 1.0 state and no pointer.
    #[error("`{}` holds 1.0 state and is not imported", escape_controls(&root.to_string_lossy()))]
    Unimported { root: PathBuf },
    #[error(transparent)]
    Client(#[from] ClientError),
}

#[cfg(test)]
impl PointerError {
    pub(crate) fn exit_code(&self) -> i32 {
        match self {
            Self::Refused { .. } => 2,
            Self::Unimported { .. } => 3,
            Self::Client(error) => error.exit_code(),
        }
    }

    pub(crate) fn hint(&self) -> Option<&'static str> {
        matches!(self, Self::Unimported { .. }).then_some(IMPORT_HINT)
    }
}

impl From<PointerError> for ClientError {
    fn from(error: PointerError) -> Self {
        use orch_proto::error::{ErrorBody, ErrorCode, Execution};
        match error {
            PointerError::Refused { .. } => Self::InvalidArguments(error.to_string()),
            PointerError::Unimported { .. } => Self::Remote(
                ErrorBody::new(
                    ErrorCode::NotInitialized,
                    &error.to_string(),
                    Execution::NotExecuted,
                )
                .with_hint(IMPORT_HINT),
            ),
            PointerError::Client(error) => error,
        }
    }
}

/// Resolve the project of `config` without creating or changing anything.
pub(crate) fn resolve(config: &ClientConfig) -> Result<Selection, PointerError> {
    resolve_endpoint(config, validate_socket)
}

/// [`resolve`] for an explicit start, whose `ORCH_SOCKET` may name a parent
/// that does not exist yet: the daemon creates it private (1.0's start
/// contract).
pub(crate) fn resolve_for_start(config: &ClientConfig) -> Result<Selection, PointerError> {
    resolve_endpoint(config, validate_start_socket)
}

fn resolve_endpoint(
    config: &ClientConfig,
    validate: fn(&Path, Option<&Path>) -> Result<(), ClientError>,
) -> Result<Selection, PointerError> {
    if let Some(socket) = &config.socket {
        validate(socket, config.test_socket_root.as_deref())?;
    }
    let (root, id) = match &config.project_root {
        // As named: no walk, no fallback and no redirect out of a checkout.
        Some(root) => {
            let root = root.canonicalize().map_err(|_| not_initialized())?;
            let id = project_id_at(&root)?.ok_or_else(not_initialized)?;
            (root, id)
        }
        None => nearest(&config.cwd)?,
    };
    Ok(Selection {
        // The 1.0 checks of `.orchestry/`, whose identity the handshake keeps.
        project: Project::discover(&config.cwd, Some(&root))?,
        id,
        socket: config.socket.clone(),
    })
}

fn not_initialized() -> PointerError {
    ClientError::from(NoDaemon::NotInitialized).into()
}

/// The closest ancestor that is a project decides, also when it is refused: a
/// farther one is never guessed.
fn nearest(cwd: &Path) -> Result<(PathBuf, String), PointerError> {
    for dir in cwd.ancestors() {
        if let Some(id) = project_id_at(dir)? {
            let dir = dir.canonicalize().map_err(|_| not_initialized())?;
            return Ok((owner(dir, &id)?, id));
        }
    }
    Err(not_initialized())
}

/// R135: a checkout below `<owner>/.orchestry/workspaces/` may carry the
/// owner's pointer. The project is then the outermost such owner.
fn owner(mut root: PathBuf, id: &str) -> Result<PathBuf, PointerError> {
    let found = root.clone();
    for above in found.ancestors().skip(1) {
        let checkout = root
            .strip_prefix(above.join(".orchestry/workspaces"))
            .is_ok_and(|rest| !rest.as_os_str().is_empty());
        if checkout && read_pointer(above)?.as_deref() == Some(id) {
            root = above.to_path_buf();
        }
    }
    Ok(root)
}

/// The id of the project at `dir`; `None` where nothing says it is one.
fn project_id_at(dir: &Path) -> Result<Option<String>, PointerError> {
    if let Some(id) = read_pointer(dir)? {
        return Ok(Some(id));
    }
    if holds_legacy_state(dir)? {
        return Err(PointerError::Unimported {
            root: dir.to_path_buf(),
        });
    }
    Ok(None)
}

/// R34's "1.0 state", looked up from the descriptor of `.orchestry/`.
/// A link or an entry of another type is refused, as `orch import` refuses it
/// (R103): passing over it would let a farther project be guessed.
fn holds_legacy_state(dir: &Path) -> Result<bool, PointerError> {
    let path = dir.join(".orchestry");
    let flags = OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    let refuse = |path| PointerError::Refused {
        path,
        reason: UNREADABLE_DIRECTORY,
    };
    let state = match OpenOptions::new()
        .read(true)
        .custom_flags(flags.bits())
        .open(&path)
    {
        Ok(state) => state,
        // No entry of that name, or `dir` itself is not a directory.
        Err(e) if is_absent(&e) && path.symlink_metadata().is_err() => return Ok(false),
        Err(_) => return Err(refuse(path)),
    };
    legacy_state(state.as_fd(), &path)
}

/// Apply R34's legacy discovery rules to an already opened `.orchestry/`.
///
/// `path` is used only to render refusals. The caller keeps the descriptor
/// open and checks that it still belongs to the project.
pub fn scan_legacy_state(state: BorrowedFd<'_>, path: &Path) -> Result<bool, String> {
    legacy_state(state, path).map_err(|error| error.to_string())
}

fn legacy_state(state: BorrowedFd<'_>, path: &Path) -> Result<bool, PointerError> {
    for (name, kind) in LEGACY_STATE {
        if holds(state, path, name.as_ref(), kind, Presence::Optional)? {
            return Ok(true);
        }
    }
    let templates = LEGACY_TEMPLATES;
    if !holds(
        state,
        path,
        templates.as_ref(),
        SFlag::S_IFDIR,
        Presence::Optional,
    )? {
        return Ok(false);
    }
    let path = path.join(templates);
    let flags = OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    match openat(state, templates, flags, Mode::empty()) {
        Ok(opened) => holds_template(opened.as_fd(), &path),
        Err(_) => Err(PointerError::Refused {
            path,
            reason: UNREADABLE_DIRECTORY,
        }),
    }
}

/// Whether the opened `templates/`, found at `at`, holds a template. It is read
/// to the end even after one is found, so that a link or another type under such
/// a name is refused whatever the listing order.
fn holds_template(dir: BorrowedFd<'_>, at: &Path) -> Result<bool, PointerError> {
    let refuse = |reason| PointerError::Refused {
        path: at.to_path_buf(),
        reason,
    };
    let unread = || refuse("1.0 state cannot be ruled out");
    // A duplicate of the descriptor, not a path: the listing is of the directory
    // it holds, whatever its path names by now. A directory that may be listed
    // and not searched could not be reopened from it.
    let listing = dir.try_clone_to_owned().map_err(|_| unread())?;
    let mut listing = Dir::from_fd(listing).map_err(|_| unread())?;
    let (mut seen, mut found) = (0, false);
    for entry in listing.iter() {
        let entry = entry.map_err(|_| unread())?;
        let name = OsStr::from_bytes(entry.file_name().to_bytes());
        if name == "." || name == ".." {
            continue;
        }
        if seen == MAX_TEMPLATE_ENTRIES {
            return Err(refuse("it holds too many entries to rule 1.0 state out"));
        }
        seen += 1;
        if name.as_bytes().ends_with(TEMPLATE_SUFFIX) {
            found |= holds(dir, at, name, SFlag::S_IFREG, Presence::Listed)?;
        }
    }
    Ok(found)
}

enum Presence {
    Optional,
    Listed,
}

/// Whether `dir`, found at `at`, holds `name` as an entry of this type.
fn holds(
    dir: BorrowedFd<'_>,
    at: &Path,
    name: &OsStr,
    kind: SFlag,
    presence: Presence,
) -> Result<bool, PointerError> {
    let reason = match fstatat(dir, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
        Ok(stat) if SFlag::from_bits_truncate(stat.st_mode) & SFlag::S_IFMT == kind => {
            return Ok(true);
        }
        Ok(_) => "it is a link or not of the type 1.0 writes",
        // A listed name is evidence of state even if the entry has since moved.
        Err(Errno::ENOENT) if matches!(presence, Presence::Optional) => return Ok(false),
        Err(_) => "1.0 state cannot be ruled out",
    };
    Err(PointerError::Refused {
        path: at.join(name),
        reason,
    })
}

fn is_absent(error: &std::io::Error) -> bool {
    matches!(error.kind(), ErrorKind::NotFound | ErrorKind::NotADirectory)
}

/// R107: judged by the descriptor just opened. `None` only when nothing is
/// there.
fn read_pointer(dir: &Path) -> Result<Option<String>, PointerError> {
    let path = dir.join(POINTER_FILE);
    let refuse = |reason| PointerError::Refused {
        path: path.clone(),
        reason,
    };
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags((OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_NOCTTY).bits())
        .open(&path)
    {
        Ok(file) => file,
        Err(e) if is_absent(&e) => return Ok(None),
        Err(_) => return Err(refuse("it cannot be opened, and no link is followed")),
    };
    if !file.metadata().is_ok_and(|meta| meta.is_file()) {
        return Err(refuse("it is not a regular file"));
    }
    let bytes = read_bounded(file).map_err(|_| refuse("it cannot be read"))?;
    parse_pointer(&bytes)
        .map(Some)
        .ok_or_else(|| refuse("it does not hold one project id and a newline"))
}

/// No further than one byte past the longest pointer, whatever the size.
fn read_bounded(source: impl Read) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    source.take(MAX_POINTER_BYTES + 1).read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// One id of 1 to 63 bytes and a newline. The daemon side states the same rule
/// in `orch-infra`, which this crate may not depend on.
fn parse_pointer(bytes: &[u8]) -> Option<String> {
    let id = bytes.strip_suffix(b"\n")?;
    let valid = (1..MAX_POINTER_BYTES as usize).contains(&id.len())
        && id
            .iter()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'-'));
    if !valid {
        return None;
    }
    String::from_utf8(id.to_vec()).ok()
}

mod record;
pub(super) use record::{RunError, open_data_directory, open_run_below, open_run_directory};

/// Resolve the data directory of an already selected project (R33, R107).
/// Takes explicit inputs so callers and tests need no process-global settings.
pub fn resolve_data_dir(
    data_dir: Option<&Path>,
    data_home: &Path,
    id: &str,
) -> Result<PathBuf, ClientError> {
    record::locate(data_dir, data_home, id)
        .map(|location| location.data)
        .map_err(|error| ClientError::InvalidArguments(error.to_string()))
}

#[cfg(test)]
mod tests;

#[cfg(test)]
mod scanner_boundary_tests {
    use super::{holds_legacy_state, scan_legacy_state};
    use std::fs::{self, File};
    use std::os::fd::AsFd;
    use std::os::unix::ffi::OsStrExt;
    use std::os::unix::fs::symlink;

    #[test]
    fn the_exported_scanner_uses_the_signed_discovery_rules() -> std::io::Result<()> {
        let project = tempfile::tempdir()?;
        let state = project.path().join(".orchestry");
        let templates = state.join("templates");
        fs::create_dir_all(&templates)?;
        let opened = File::open(&state)?;
        let exported = || scan_legacy_state(opened.as_fd(), &state);
        let discovery = || holds_legacy_state(project.path()).map_err(|error| error.to_string());
        assert_eq!(exported(), Ok(false));
        assert_eq!(exported(), discovery());

        fs::write(
            templates.join(std::ffi::OsStr::from_bytes(b"\xff.md")),
            b"synthetic",
        )?;
        assert_eq!(exported(), Ok(true));
        assert_eq!(exported(), discovery());

        symlink("absent", templates.join("ambiguous.md"))?;
        assert!(exported().is_err());
        assert_eq!(exported(), discovery());
        fs::remove_file(templates.join("ambiguous.md"))?;
        for index in 0..1024 {
            fs::write(templates.join(index.to_string()), b"")?;
        }
        assert!(exported().is_err_and(|reason| reason.contains("too many entries")));
        assert_eq!(exported(), discovery());

        // Its path is used for messages only, even when the directory moved.
        fs::rename(&state, project.path().join("held"))?;
        fs::create_dir(&state)?;
        assert_eq!(discovery(), Ok(false));
        assert!(exported().is_err());
        Ok(())
    }
}
