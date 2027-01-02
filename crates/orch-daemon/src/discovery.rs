//! Project selection, endpoint choice and `daemon.json` publication (design
//! D4, spec R2/R33).
//!
//! Everything here runs in the owner process only. Clients read the published
//! record through `orch-client`; nothing in this module repairs an endpoint on
//! a client's behalf.

// Inactive until T24 wires the start to the recorded project directory.
#[cfg_attr(
    not(test),
    allow(dead_code, reason = "slice 5 supplies locked native startup")
)]
pub(crate) mod native;
#[allow(dead_code, reason = "inactive until T24 wires the daemon start")]
pub(crate) mod relocation;

use crate::DaemonError;
use crate::gitignore::{GitignoreError, ensure_runtime_gitignore};
use nix::errno::Errno;
use nix::fcntl::{OFlag, openat};
use nix::libc;
use nix::sys::stat::Mode;
use orch_infra::data_dir::confined::{ConfinedDir, FileAccess};
use orch_proto::discovery::{
    DISCOVERY_FILE, DaemonRecord, MAX_DISCOVERY_BYTES, MAX_SOCKET_PATH_BYTES,
};
use orch_proto::handshake::ProjectId;
use sha2::{Digest, Sha256};
use std::fs::{DirBuilder, File, OpenOptions};
use std::io::{self, Read, Write};
use std::os::unix::ffi::OsStrExt;
use std::os::unix::fs::{DirBuilderExt, FileTypeExt, MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};

/// `.orchestry/run`: the daemon-owned private directory (socket, transfers, discovery stage).
pub(crate) const RUN_DIR: &str = "run";
pub(crate) const SOCKET_NAME: &str = "orch.sock";
pub(crate) const STATE_DIR: &str = ".orchestry";

/// The project root a daemon start serves (D4 rows 2–3): an explicit
/// `ORCH_PROJECT_ROOT` wins and never falls back to the cwd; otherwise the
/// nearest ancestor of `cwd` holding `.orchestry/`. The result is canonical.
pub fn select_project_root(explicit: Option<&Path>, cwd: &Path) -> Result<PathBuf, DaemonError> {
    if let Some(root) = explicit {
        if root.as_os_str().is_empty() || !root.is_absolute() {
            return Err(DaemonError::InvalidArguments(format!(
                "ORCH_PROJECT_ROOT must be an absolute path, got {}",
                orch_proto::path::escape_controls(&root.to_string_lossy())
            )));
        }
        let root = root
            .canonicalize()
            .map_err(|_| DaemonError::NotInitialized)?;
        return if root.join(STATE_DIR).is_dir() {
            Ok(root)
        } else {
            Err(DaemonError::NotInitialized)
        };
    }
    cwd.ancestors()
        .find(|dir| dir.join(STATE_DIR).is_dir())
        .ok_or(DaemonError::NotInitialized)?
        .canonicalize()
        .map_err(|source| io_error("resolve the project root", source))
}

/// R107: whether `root` holds a project pointer, which makes it a SQLite
/// project. Read from the opened directory, following no link. Anything there
/// that is not exactly one project id and a newline is refused, never taken
/// for an absent pointer.
pub(crate) fn is_pointed(root: &Path) -> Result<bool, DaemonError> {
    let refused = || {
        DaemonError::InvalidArguments(format!(
            "refusing `{}`: it is not a readable project pointer",
            orch_proto::path::escape_controls(&root.join(".orch-project").to_string_lossy())
        ))
    };
    let dir = ConfinedDir::open(root).map_err(|_| refused())?;
    let Some(file) = dir
        .open_file_if_present(".orch-project", FileAccess::Untrusted)
        .map_err(|_| refused())?
    else {
        return Ok(false);
    };
    let mut bytes = Vec::new();
    // One byte past the longest pointer: a 63-byte id and its newline.
    file.take(65)
        .read_to_end(&mut bytes)
        .map_err(|_| refused())?;
    let id = std::str::from_utf8(&bytes)
        .ok()
        .and_then(|text| text.strip_suffix('\n'))
        .ok_or_else(refused)?;
    orch_infra::data_dir::paths::validate_project_id(id).map_err(|_| refused())?;
    Ok(true)
}

/// Reject what can never be dialled: empty, relative, NUL or over the
/// 100-byte budget. Never truncates (D4).
pub(crate) fn validate_socket_path(path: &Path) -> Result<(), DaemonError> {
    let bytes = path.as_os_str().as_bytes();
    let shown = || orch_proto::path::escape_controls(&path.to_string_lossy());
    if bytes.is_empty() || !path.is_absolute() {
        return Err(DaemonError::InvalidArguments(format!(
            "socket path must be absolute, got {:?}",
            shown()
        )));
    }
    if bytes.contains(&0) {
        return Err(DaemonError::InvalidArguments(
            "socket path contains a NUL byte".into(),
        ));
    }
    if bytes.len() > MAX_SOCKET_PATH_BYTES {
        return Err(DaemonError::InvalidArguments(format!(
            "socket path {} is {} bytes, more than the {MAX_SOCKET_PATH_BYTES}-byte limit; \
             set ORCH_SOCKET to a shorter absolute path, e.g. ORCH_SOCKET=/tmp/orch-$USER/orch.sock",
            shown(),
            bytes.len()
        )));
    }
    Ok(())
}

/// The endpoint a start binds: `explicit` (`ORCH_SOCKET`) as given, else
/// `<root>/.orchestry/run/orch.sock` when that fits the budget, else
/// `<tmpdir>/orch-<sha256(root)[..16]>/orch.sock`.
pub(crate) fn endpoint(
    root: &Path,
    explicit: Option<&Path>,
    tmpdir: &Path,
) -> Result<PathBuf, DaemonError> {
    endpoint_in(&root.join(STATE_DIR).join(RUN_DIR), root, explicit, tmpdir)
}

fn endpoint_in(
    run: &Path,
    identity: &Path,
    explicit: Option<&Path>,
    tmpdir: &Path,
) -> Result<PathBuf, DaemonError> {
    if let Some(path) = explicit {
        validate_socket_path(path)?;
        return Ok(path.to_path_buf());
    }
    let default = run.join(SOCKET_NAME);
    if default.as_os_str().len() <= MAX_SOCKET_PATH_BYTES {
        return Ok(default);
    }
    let fallback = tmpdir
        .join(format!("orch-{}", root_hash(identity)))
        .join(SOCKET_NAME);
    validate_socket_path(&fallback)?;
    Ok(fallback)
}

/// First 16 hex digits of SHA-256 over the canonical root's raw bytes.
pub(crate) fn root_hash(root: &Path) -> String {
    let digest = Sha256::digest(root.as_os_str().as_bytes());
    digest
        .iter()
        .take(8)
        .map(|byte| format!("{byte:02x}"))
        .collect()
}

/// Open a directory without following a final symlink. The descriptor is
/// what is checked, so a swap after the check cannot redirect it.
fn open_dir_nofollow(path: &Path) -> io::Result<File> {
    OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_DIRECTORY | libc::O_NOFOLLOW)
        .open(path)
}

/// Create a private 0700 directory, or accept an existing one only when the
/// descriptor shows the euid as owner and no group/world bits. An existing
/// directory is never chmodded or chowned (SE-4).
pub(crate) fn prepare_private_dir(dir: &Path) -> Result<(), DaemonError> {
    let shown = || dir.display().to_string();
    match DirBuilder::new().mode(0o700).create(dir) {
        Ok(()) => {}
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => {}
        Err(source) => return Err(io_error(&format!("create {}", shown()), source)),
    }
    let file = open_dir_nofollow(dir).map_err(|source| {
        DaemonError::InvalidArguments(format!(
            "{} is not a private directory ({}); set ORCH_SOCKET to a short path in a \
             directory you own",
            shown(),
            describe_open_error(dir, &source)
        ))
    })?;
    let meta = file
        .metadata()
        .map_err(|source| io_error(&format!("stat {}", shown()), source))?;
    let euid = nix::unistd::geteuid().as_raw();
    if meta.uid() != euid || meta.mode() & 0o077 != 0 {
        return Err(DaemonError::InvalidArguments(format!(
            "{} must be owned by uid {euid} with no group or world access (it is uid {}, \
             mode {:o}); it is not changed automatically. Remove it or set ORCH_SOCKET to a \
             short path in a directory you own",
            shown(),
            meta.uid(),
            meta.mode() & 0o777
        )));
    }
    Ok(())
}

fn describe_open_error(path: &Path, error: &io::Error) -> &'static str {
    // O_NOFOLLOW reports a final symlink as ELOOP on Linux and as ENOTDIR
    // with O_DIRECTORY on macOS; name it the same way on both.
    if std::fs::symlink_metadata(path).is_ok_and(|meta| meta.file_type().is_symlink()) {
        return "it is a symbolic link";
    }
    match error.raw_os_error() {
        Some(libc::ELOOP) => "it is a symbolic link",
        Some(libc::ENOTDIR) => "it is not a directory",
        Some(libc::ENOENT) => "it does not exist",
        Some(libc::EACCES) => "permission denied",
        _ => "it cannot be opened",
    }
}

/// `(st_dev, st_ino)` of `<root>/.orchestry`, opened `O_DIRECTORY |
/// O_NOFOLLOW` so a symlink replacing `.orchestry` itself is rejected while a
/// symlinked root alias resolves to the same identity (RT6, SE-18).
pub(crate) fn project_identity(root: &Path) -> Result<(ProjectId, std::fs::Metadata), DaemonError> {
    let dir = root.join(STATE_DIR);
    let file = open_dir_nofollow(&dir).map_err(|source| match source.raw_os_error() {
        Some(libc::ENOENT) => DaemonError::NotInitialized,
        _ => DaemonError::InvalidArguments(format!(
            "{} is not usable ({})",
            dir.display(),
            describe_open_error(&dir, &source)
        )),
    })?;
    let meta = file
        .metadata()
        .map_err(|source| io_error(&format!("stat {}", dir.display()), source))?;
    Ok((
        ProjectId {
            dev: meta.dev(),
            ino: meta.ino(),
        },
        meta,
    ))
}

/// Start refuses (exit 2) unless the euid owns `.orchestry` and it is not
/// group/world-writable. Its mode is never changed (SE-3, SE-21).
pub(crate) fn check_state_dir_owner(
    root: &Path,
    meta: &std::fs::Metadata,
) -> Result<(), DaemonError> {
    let euid = nix::unistd::geteuid().as_raw();
    if meta.uid() != euid || meta.mode() & 0o022 != 0 {
        return Err(DaemonError::InvalidArguments(state_dir_refusal(
            root,
            meta.uid(),
            euid,
            meta.mode(),
        )));
    }
    Ok(())
}

fn state_dir_refusal(root: &Path, uid: u32, euid: u32, mode: u32) -> String {
    let state = root.join(".orchestry");
    let project_display = orch_proto::path::escape_controls(&root.to_string_lossy());
    let state_display = orch_proto::path::escape_controls(&state.to_string_lossy());
    if uid != euid {
        return format!(
            "Refusing project `{project_display}`: `{state_display}` is owned by uid {uid}, \
             but this process runs as uid {euid}; run as the project owner/select your project. \
             No permissions were changed."
        );
    }
    format!(
        "Refusing project `{project_display}`: `{state_display}` is group/world-writable \
         (mode {:04o}). No permissions were changed. For an owner-only project, run \
         `chmod 700 {}` as its owner, keep its parent directories and ACLs under trusted \
         control, then start explicitly with `(cd {} && orch daemon start)`. If other \
         accounts could already write state, verify or restore it from trusted data before starting.",
        mode & 0o7777,
        shell_quote_path(&state),
        shell_quote_path(root),
    )
}

// Both callers quote directories. Keep advice printable even when the CLI
// escapes terminal controls; fixed octal operands also preserve non-UTF-8.
fn shell_quote_path(path: &Path) -> String {
    if let Some(path) = path.to_str()
        && !path.chars().any(char::is_control)
    {
        return format!("'{}'", path.replace('\'', "'\\''"));
    }
    let bytes = path.as_os_str().as_encoded_bytes();
    let mut encoded = String::new();
    for byte in bytes {
        encoded.push_str(&format!("\\{byte:03o}"));
    }
    // Shell substitution strips trailing newlines. A directory's `/.` alias
    // preserves its identity and keeps that newline inside the quoted word.
    if bytes.ends_with(b"\n") {
        encoded.push_str("\\057\\056");
    }
    format!("\"$(printf '{encoded}')\"")
}

/// What occupies an endpoint path before bind.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum SocketState {
    Absent,
    /// A same-owner socket nobody listens on: safe for the owning start to
    /// remove. Carries the inode that was probed.
    Stale {
        dev: u64,
        ino: u64,
    },
    /// Something accepts connections: never removed.
    Live,
    /// A same-owner socket the probe could not reach for a reason other than
    /// "nobody listens" (permission, resources, ...): it may still be live,
    /// so it is never removed. Carries the probe's error kind.
    Indeterminate(io::ErrorKind),
    /// A symlink, regular file, other file type or another user's socket:
    /// never removed.
    Unsafe(&'static str),
}

/// Classify `path` by `lstat` plus a connect probe (D4: only a proven stale
/// same-owner socket may be replaced). Only `ECONNREFUSED` proves that nobody
/// listens; `EACCES` on a live listener whose socket mode denies us, or a
/// full backlog, says nothing about staleness and is `Indeterminate`.
pub(crate) async fn classify_socket(path: &Path) -> Result<SocketState, DaemonError> {
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(SocketState::Absent),
        Err(source) => return Err(io_error(&format!("stat {}", path.display()), source)),
    };
    let kind = meta.file_type();
    if kind.is_symlink() {
        return Ok(SocketState::Unsafe("a symbolic link"));
    }
    if !kind.is_socket() {
        return Ok(SocketState::Unsafe(if kind.is_file() {
            "a regular file"
        } else {
            "not a socket"
        }));
    }
    if meta.uid() != nix::unistd::geteuid().as_raw() {
        return Ok(SocketState::Unsafe("a socket owned by another user"));
    }
    let probe = tokio::time::timeout(
        orch_proto::handshake::CONNECT_TIMEOUT,
        tokio::net::UnixStream::connect(path),
    )
    .await;
    Ok(match probe {
        // A timeout means a listener exists but is slow: treat it as live.
        Err(_) | Ok(Ok(_)) => SocketState::Live,
        Ok(Err(error)) => match error.kind() {
            io::ErrorKind::NotFound => SocketState::Absent,
            io::ErrorKind::ConnectionRefused => SocketState::Stale {
                dev: meta.dev(),
                ino: meta.ino(),
            },
            kind => SocketState::Indeterminate(kind),
        },
    })
}

/// Unlink `path` only if it is still the probed inode, so a socket that a
/// racing process bound after the probe is left alone. An absent path and
/// another file at it leave nothing to remove. A path that cannot be examined
/// or unlinked is an error: the socket may still be there.
pub(crate) fn remove_if_same(path: &Path, dev: u64, ino: u64) -> Result<(), DaemonError> {
    let absent = |error: io::Error| match error.kind() {
        io::ErrorKind::NotFound => Ok(()),
        _ => Err(error),
    };
    let meta = match std::fs::symlink_metadata(path) {
        Ok(meta) => meta,
        Err(error) => {
            return absent(error)
                .map_err(|source| io_error(&format!("stat {}", path.display()), source));
        }
    };
    if !meta.file_type().is_socket() || meta.dev() != dev || meta.ino() != ino {
        return Ok(());
    }
    std::fs::remove_file(path)
        .or_else(absent)
        .map_err(|source| io_error(&format!("remove {}", path.display()), source))
}

/// Bind the endpoint inside its private 0700 parent, then set the socket to
/// 0600 before anything is published (R2, SE-3's in-directory variant). No
/// one but the euid can traverse the parent, so the moment between `bind(2)`
/// and `chmod(2)` grants nobody access. The process umask is never changed:
/// it is process-wide, and even a short 0177 window makes directories that
/// other threads (or tests) create at that moment unusable (mode 0600).
/// Returns the listener and the socket's inode. A failure after the bind
/// takes that socket back, and says so if it could not.
pub(crate) fn bind_private(
    path: &Path,
) -> Result<(std::os::unix::net::UnixListener, u64, u64), DaemonError> {
    let listener = std::os::unix::net::UnixListener::bind(path)
        .map_err(|source| io_error(&format!("bind {}", path.display()), source))?;
    // The inode first: without it no later step may remove anything here.
    let bound = std::fs::symlink_metadata(path).map_err(|source| {
        let context = format!("stat {} (the bound socket is left there)", path.display());
        io_error(&context, source)
    })?;
    let (dev, ino) = (bound.dev(), bound.ino());
    if let Err(error) = restrict(&listener, path) {
        return Err(match remove_if_same(path, dev, ino) {
            Ok(()) => error,
            Err(left) => DaemonError::InvalidArguments(format!("{error}; {left}")),
        });
    }
    Ok((listener, dev, ino))
}

fn restrict(listener: &std::os::unix::net::UnixListener, path: &Path) -> Result<(), DaemonError> {
    use std::os::unix::fs::PermissionsExt;
    let meta = std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o600))
        .and_then(|()| std::fs::symlink_metadata(path))
        .map_err(|source| io_error(&format!("restrict {}", path.display()), source))?;
    if !meta.file_type().is_socket() || meta.mode() & 0o777 != 0o600 {
        return Err(DaemonError::InvalidArguments(format!(
            "{} could not be restricted to mode 0600",
            path.display()
        )));
    }
    listener
        .set_nonblocking(true)
        .map_err(|source| io_error("configure the listener", source))
}

pub(crate) fn discovery_path(root: &Path) -> PathBuf {
    root.join(STATE_DIR).join(DISCOVERY_FILE)
}

/// The lifecycle owns the stage name until it publishes or discards it.
pub(crate) struct StagedRecord {
    target: PathBuf,
    temp: Option<PathBuf>,
    file: Arc<File>,
}

impl StagedRecord {
    /// Call under the project owner guard after preparing the private run
    /// directory. Allocate `run/daemon.json.<pid>.<serial>.tmp` exclusively.
    /// Try the next serial if the candidate name is occupied. Ownership
    /// and mode cannot establish provenance, so leave every occupant
    /// in place. Late workers hold only an open file, so a name can
    /// never give them access to a successor's stage.
    pub(crate) fn create(root: &Path) -> Result<Self, DaemonError> {
        static NEXT_STAGE: AtomicU64 = AtomicU64::new(0);
        Self::create_after_ignoring(root, ensure_runtime_gitignore, |root| {
            Self::create_numbered(root, &NEXT_STAGE)
        })
    }

    fn create_after_ignoring<Ensure, Allocate>(
        root: &Path,
        ensure_ignore: Ensure,
        allocate: Allocate,
    ) -> Result<Self, DaemonError>
    where
        Ensure: FnOnce(&Path) -> Result<usize, GitignoreError>,
        Allocate: FnOnce(&Path) -> Result<Self, DaemonError>,
    {
        // Install the run/ rule before the stage name can be seen by Git.
        // A refusal is a warning (R2), so startup can still publish.
        if let Err(error) = ensure_ignore(root) {
            tracing::warn!(op = error.op, code = ?error.code, "runtime .gitignore entries not ensured");
        }
        allocate(root)
    }

    fn create_numbered(root: &Path, next: &AtomicU64) -> Result<Self, DaemonError> {
        let target = discovery_path(root);
        let run_dir = root.join(STATE_DIR).join(RUN_DIR);
        let failure =
            |source| io_error(&format!("stage discovery in {}", run_dir.display()), source);
        let (temp, file) = loop {
            let serial = next.fetch_add(1, Ordering::Relaxed);
            let temp = run_dir.join(format!(
                "{DISCOVERY_FILE}.{}.{serial}.tmp",
                std::process::id()
            ));
            // `O_EXCL` never follows a final symlink, opens no FIFO and
            // creates nothing over an existing entry of any kind.
            match OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .custom_flags(libc::O_NOFOLLOW)
                .open(&temp)
            {
                Ok(file) => break (temp, file),
                Err(error) if error.kind() == io::ErrorKind::AlreadyExists => continue,
                Err(error) => return Err(failure(error)),
            }
        };
        Ok(Self {
            target,
            temp: Some(temp),
            file: Arc::new(file),
        })
    }

    pub(crate) fn writer(&self) -> Arc<File> {
        Arc::clone(&self.file)
    }

    fn check_identity(&self, path: &Path) -> io::Result<()> {
        let found = std::fs::symlink_metadata(path)?;
        let owned = self.file.metadata()?;
        if (found.dev(), found.ino()) != (owned.dev(), owned.ino()) {
            return Err(io::Error::other("discovery stage was replaced"));
        }
        Ok(())
    }

    /// Atomically replace the visible record after its writer has synced it.
    pub(crate) fn publish(self) -> Result<(), DaemonError> {
        self.publish_with(|temp, target| std::fs::rename(temp, target))
    }

    fn publish_with(
        mut self,
        rename: impl FnOnce(&Path, &Path) -> io::Result<()>,
    ) -> Result<(), DaemonError> {
        let temp = self.temp.as_ref().expect("unpublished discovery record");
        self.check_identity(temp)
            .and_then(|()| rename(temp, &self.target))
            .map_err(|source| {
                let mut context = format!("publish {}", self.target.display());
                if source.raw_os_error() == Some(libc::EXDEV) {
                    context
                        .push_str(" (keep .orchestry/run and .orchestry on the same filesystem)");
                }
                io_error(&context, source)
            })?;
        self.temp = None;
        Ok(())
    }

    /// Unlink before releasing the guard, even if write or sync is still
    /// blocked. The worker can finish on its unlinked inode.
    pub(crate) fn discard(mut self) -> Result<(), DaemonError> {
        self.unlink()
            .map_err(|source| io_error("discard discovery stage", source))
    }

    fn unlink(&mut self) -> io::Result<()> {
        if let Some(temp) = self.temp.take() {
            match self
                .check_identity(&temp)
                .and_then(|()| std::fs::remove_file(&temp))
            {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(source) => return Err(source),
            }
        }
        Ok(())
    }
}

impl Drop for StagedRecord {
    fn drop(&mut self) {
        if let Err(error) = self.unlink() {
            tracing::warn!(kind = ?error.kind(), "discovery stage cleanup failed");
        }
    }
}

/// The blocking worker encodes, writes and syncs through a descriptor. The
/// lifecycle alone can publish or unlink the staged record's name.
pub(crate) fn write_stage(
    mut file: &File,
    record: &DaemonRecord,
    sync: impl FnOnce(&File) -> io::Result<()>,
) -> Result<(), DaemonError> {
    let mut bytes = serde_json::to_vec_pretty(record)
        .map_err(|_| DaemonError::InvalidArguments("daemon.json could not be encoded".into()))?;
    bytes.push(b'\n');
    if bytes.len() > MAX_DISCOVERY_BYTES {
        return Err(DaemonError::InvalidArguments(format!(
            "daemon.json would be {} bytes, more than the {MAX_DISCOVERY_BYTES}-byte limit",
            bytes.len()
        )));
    }
    let failure = |source| io_error("write discovery stage", source);
    file.write_all(&bytes).map_err(failure)?;
    sync(file).map_err(failure)
}

/// Read `daemon.json` the way a client must (D4): no symlink, no blocking on
/// a FIFO, regular file owned by the euid with no group/world bits, bounded.
pub(crate) fn read_record(root: &Path) -> Result<Option<DaemonRecord>, DaemonError> {
    let path = discovery_path(root);
    let file = match OpenOptions::new()
        .read(true)
        .custom_flags(libc::O_NOFOLLOW | libc::O_NONBLOCK)
        .open(&path)
    {
        Ok(file) => file,
        Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
        Err(source) => return Err(io_error(&format!("open {}", path.display()), source)),
    };
    Ok(private_record_bytes(file, &path)?.and_then(|bytes| DaemonRecord::decode(&bytes).ok()))
}

/// The bounded bytes of an opened `daemon.json`, or `None` unless it is a
/// regular file of the euid with no group/world bits, within the limit.
fn private_record_bytes(mut file: File, path: &Path) -> Result<Option<Vec<u8>>, DaemonError> {
    let meta = file
        .metadata()
        .map_err(|source| io_error(&format!("stat {}", path.display()), source))?;
    if !meta.file_type().is_file()
        || meta.uid() != nix::unistd::geteuid().as_raw()
        || meta.mode() & 0o077 != 0
        || meta.len() > MAX_DISCOVERY_BYTES as u64
    {
        return Ok(None);
    }
    let mut bytes = Vec::with_capacity(meta.len() as usize);
    (&mut file)
        .take(MAX_DISCOVERY_BYTES as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|source| io_error(&format!("read {}", path.display()), source))?;
    Ok(Some(bytes))
}

/// [`read_record`] for a stopped restore (R138 step 1), which has to tell an
/// absent record from one it cannot trust. Open its state relative to the
/// checked destination and return that directory for the caller to hold
/// through endpoint observation. No directory means only that nothing has its
/// name, and then there is no record. No record means only that it is absent.
pub(crate) fn read_restore_record(
    root: &Path,
    destination: &File,
) -> Result<(Option<File>, Option<DaemonRecord>), DaemonError> {
    let dir = root.join(STATE_DIR);
    let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_DIRECTORY | OFlag::O_CLOEXEC;
    let state = match openat(destination, STATE_DIR, flags, Mode::empty()) {
        Ok(state) => File::from(state),
        Err(Errno::ENOENT) => return Ok((None, None)),
        Err(errno) => {
            return Err(io_error(&format!("open {}", dir.display()), errno.into()));
        }
    };
    let meta = state
        .metadata()
        .map_err(|source| io_error(&format!("stat {}", dir.display()), source))?;
    check_state_dir_owner(root, &meta)?;
    let path = discovery_path(root);
    // Relative to the checked directory: a swapped `.orchestry` redirects nothing.
    let flags = OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC;
    let file = match openat(&state, DISCOVERY_FILE, flags, Mode::empty()) {
        Ok(file) => File::from(file),
        Err(Errno::ENOENT) => return Ok((Some(state), None)),
        Err(errno) => return Err(io_error(&format!("open {}", path.display()), errno.into())),
    };
    let destination = ProjectId {
        dev: meta.dev(),
        ino: meta.ino(),
    };
    let record = private_record_bytes(file, &path)?
        .and_then(|bytes| DaemonRecord::decode(&bytes).ok())
        .filter(|record| record.project_id == destination)
        .ok_or_else(|| {
            DaemonError::InvalidArguments(format!("{} cannot be trusted", path.display()))
        })?;
    Ok((Some(state), Some(record)))
}

/// Remove `daemon.json` only when it is this daemon's generation, so a stop
/// never deletes a successor's record.
pub(crate) fn remove_own_record(root: &Path, instance: &str) {
    if let Ok(Some(record)) = read_record(root)
        && record.instance.as_str() == instance
    {
        let _ = std::fs::remove_file(discovery_path(root));
    }
}

pub(crate) fn io_error(context: &str, source: io::Error) -> DaemonError {
    DaemonError::Io {
        context: context.to_owned(),
        source,
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::os::unix::fs::PermissionsExt;

    #[test]
    fn default_endpoint_boundary_is_100_bytes_inclusive() {
        let tmp = Path::new("/t");
        // "/.orchestry/run/orch.sock" is 25 bytes.
        let suffix = "/.orchestry/run/orch.sock".len();
        let root_at = |len: usize| PathBuf::from(format!("/{}", "a".repeat(len - 1)));

        let fits = root_at(100 - suffix);
        let chosen = endpoint(&fits, None, tmp).unwrap();
        assert_eq!(chosen.as_os_str().len(), 100);
        assert_eq!(chosen, fits.join(".orchestry/run/orch.sock"));

        let over = root_at(101 - suffix);
        let chosen = endpoint(&over, None, tmp).unwrap();
        assert_eq!(
            chosen,
            PathBuf::from(format!("/t/orch-{}/orch.sock", root_hash(&over)))
        );
    }

    #[test]
    fn fallback_hash_is_sha256_prefix_of_the_raw_root_bytes() {
        let root = Path::new("/some/project");
        let full: String = Sha256::digest(b"/some/project")
            .iter()
            .map(|b| format!("{b:02x}"))
            .collect();
        assert_eq!(root_hash(root), full[..16]);
        assert_ne!(root_hash(root), root_hash(Path::new("/some/project2")));
    }

    #[test]
    fn too_long_fallback_and_override_are_rejected_not_truncated() {
        let root = PathBuf::from(format!("/{}", "r".repeat(120)));
        let tmp = PathBuf::from(format!("/{}", "t".repeat(90)));
        let error = endpoint(&root, None, &tmp).unwrap_err().to_string();
        assert!(error.contains("ORCH_SOCKET"), "{error}");

        let long = PathBuf::from(format!("/{}", "s".repeat(100)));
        assert!(endpoint(&root, Some(&long), &tmp).is_err());
        assert!(endpoint(&root, Some(Path::new("rel/orch.sock")), &tmp).is_err());
        assert!(endpoint(&root, Some(Path::new("")), &tmp).is_err());
        let exact = PathBuf::from(format!("/{}", "s".repeat(99)));
        assert_eq!(endpoint(&root, Some(&exact), &tmp).unwrap(), exact);
    }

    #[test]
    fn private_dir_is_created_0700_and_foreign_modes_are_refused_unchanged() {
        let temp = tempfile::tempdir().unwrap();
        let dir = temp.path().join("run");
        prepare_private_dir(&dir).unwrap();
        assert_eq!(std::fs::metadata(&dir).unwrap().mode() & 0o777, 0o700);
        // Idempotent on the private directory it created.
        prepare_private_dir(&dir).unwrap();

        let open = temp.path().join("open");
        std::fs::create_dir(&open).unwrap();
        std::fs::set_permissions(&open, std::fs::Permissions::from_mode(0o755)).unwrap();
        assert!(prepare_private_dir(&open).is_err());
        assert_eq!(std::fs::metadata(&open).unwrap().mode() & 0o777, 0o755);

        let link = temp.path().join("link");
        std::os::unix::fs::symlink(&dir, &link).unwrap();
        let error = prepare_private_dir(&link).unwrap_err().to_string();
        assert!(error.contains("symbolic link"), "{error}");
    }

    #[test]
    fn identity_accepts_root_aliases_and_rejects_a_symlinked_state_dir() {
        let temp = tempfile::tempdir().unwrap();
        let root = temp.path().join("p");
        std::fs::create_dir_all(root.join(".orchestry")).unwrap();
        let alias = temp.path().join("alias");
        std::os::unix::fs::symlink(&root, &alias).unwrap();
        let (a, _) = project_identity(&root).unwrap();
        let (b, _) = project_identity(&alias).unwrap();
        assert_eq!(a, b);

        let other = temp.path().join("q");
        std::fs::create_dir_all(&other).unwrap();
        std::os::unix::fs::symlink(root.join(".orchestry"), other.join(".orchestry")).unwrap();
        assert!(matches!(
            project_identity(&other),
            Err(DaemonError::InvalidArguments(_))
        ));
        assert!(matches!(
            project_identity(temp.path()),
            Err(DaemonError::NotInitialized)
        ));
    }

    #[test]
    fn permission_advice_quotes_path_bytes_and_escapes_prose_controls() {
        for (path, expected) in [
            ("/tmp/owner's project", "'/tmp/owner'\\''s project'"),
            (
                "/tmp/line\nnext",
                r#""$(printf '\057\164\155\160\057\154\151\156\145\012\156\145\170\164')""#,
            ),
            ("-leading-dash", "'-leading-dash'"),
            ("/tmp/$(echo bad);`id`", "'/tmp/$(echo bad);`id`'"),
        ] {
            assert_eq!(shell_quote_path(Path::new(path)), expected);
        }
        use std::os::unix::ffi::OsStrExt;
        let raw = Path::new(std::ffi::OsStr::from_bytes(b"/tmp/\xff'\n"));
        assert_eq!(
            shell_quote_path(raw),
            r#""$(printf '\057\164\155\160\057\377\047\012\057\056')""#
        );
        let message = state_dir_refusal(Path::new("/tmp/owner's\nproject"), 42, 42, 0o775);
        for part in [
            "Refusing project `/tmp/owner's\\u{a}project`",
            "`/tmp/owner's\\u{a}project/.orchestry`",
            "is group/world-writable (mode 0775)",
            "No permissions were changed.",
            "`chmod 700 ",
            " && orch daemon start)`",
            "as its owner",
            "keep its parent directories and ACLs under trusted control",
            "verify or restore it from trusted data before starting",
        ] {
            assert!(message.contains(part), "missing {part:?}: {message}");
        }
        assert!(!message.contains('\n'), "{message}");
        let owner = state_dir_refusal(Path::new("/tmp/project"), 41, 42, 0o775);
        for part in [
            "/tmp/project/.orchestry",
            "owned by uid 41",
            "runs as uid 42",
            "run as the project owner/select your project",
            "No permissions were changed.",
        ] {
            assert!(owner.contains(part), "{owner}");
        }
        assert!(!owner.contains("chmod"));
        assert!(!owner.contains("sudo"));
        assert!(!owner.contains("chown"));
    }

    #[test]
    fn writable_state_dir_is_refused_and_not_chmodded() {
        let temp = tempfile::tempdir().unwrap();
        let state = temp.path().join(".orchestry");
        std::fs::create_dir(&state).unwrap();
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o775)).unwrap();
        let (_, meta) = project_identity(temp.path()).unwrap();
        assert!(check_state_dir_owner(temp.path(), &meta).is_err());
        assert_eq!(std::fs::metadata(&state).unwrap().mode() & 0o777, 0o775);
        std::fs::set_permissions(&state, std::fs::Permissions::from_mode(0o755)).unwrap();
        let (_, meta) = project_identity(temp.path()).unwrap();
        check_state_dir_owner(temp.path(), &meta).unwrap();
    }

    fn short_dir() -> tempfile::TempDir {
        tempfile::Builder::new()
            .prefix("od-")
            .permissions(std::os::unix::fs::PermissionsExt::from_mode(0o700))
            .tempdir_in("/tmp")
            .unwrap()
    }

    #[test]
    fn stale_socket_helper_binds_without_descendants() {
        let Some(path) = std::env::var_os("ORCH_TEST_DISCOVERY_STALE_SOCKET") else {
            return;
        };
        let (_listener, _, _) = bind_private(Path::new(&path)).unwrap();
    }

    #[tokio::test]
    async fn stale_socket_classification_never_targets_files_links_or_live_listeners() {
        let dir = short_dir();
        let path = dir.path().join("s");
        assert_eq!(classify_socket(&path).await.unwrap(), SocketState::Absent);

        // Live: a bound, listening socket.
        let live_path = dir.path().join("live");
        let (listener, _, _) = bind_private(&live_path).unwrap();
        let _listener = tokio::net::UnixListener::from_std(listener).unwrap();
        assert_eq!(
            classify_socket(&live_path).await.unwrap(),
            SocketState::Live
        );
        // The stale descriptor never enters this runner, where a sibling's
        // fork could retain it. The child binds without spawning descendants;
        // waiting for its exit proves the socket has no remaining listener.
        let output = tokio::process::Command::new(std::env::current_exe().unwrap())
            .args([
                "--exact",
                "discovery::tests::stale_socket_helper_binds_without_descendants",
                "--nocapture",
            ])
            .env_clear()
            .env("HOME", dir.path())
            .env("TMPDIR", dir.path())
            .env(
                "ORCHESTRY_GLOBAL_CONFIG_PATH",
                dir.path().join("global.yml"),
            )
            .env("ORCH_TEST_DISCOVERY_STALE_SOCKET", &path)
            .current_dir(dir.path())
            .kill_on_drop(true)
            .output()
            .await
            .unwrap();
        assert!(output.status.success(), "stale socket helper: {output:?}");
        let state = classify_socket(&path).await.unwrap();
        let SocketState::Stale { dev, ino } = state else {
            panic!("expected stale, got {state:?}");
        };
        remove_if_same(&path, dev, ino).unwrap();
        assert!(!path.exists());

        std::fs::write(&path, b"x").unwrap();
        assert_eq!(
            classify_socket(&path).await.unwrap(),
            SocketState::Unsafe("a regular file")
        );
        std::fs::remove_file(&path).unwrap();
        std::os::unix::fs::symlink("/tmp", &path).unwrap();
        assert_eq!(
            classify_socket(&path).await.unwrap(),
            SocketState::Unsafe("a symbolic link")
        );
    }

    /// `EACCES` from a live listener whose socket mode denies the probe is
    /// not proof that nobody listens (board 1 C2 / security F4).
    #[tokio::test]
    async fn an_unreachable_live_listener_is_indeterminate_not_stale() {
        if nix::unistd::geteuid().is_root() {
            eprintln!("skipped: euid 0 ignores socket permissions (EACCES is unreachable)");
            return;
        }
        let dir = short_dir();
        let path = dir.path().join("s");
        let (_listener, _, _) = bind_private(&path).unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o000)).unwrap();
        assert_eq!(
            classify_socket(&path).await.unwrap(),
            SocketState::Indeterminate(io::ErrorKind::PermissionDenied)
        );
    }

    #[test]
    fn remove_if_same_leaves_a_replaced_inode_alone() {
        let dir = short_dir();
        let path = dir.path().join("s");
        let (first, dev, ino) = bind_private(&path).unwrap();
        drop(first);
        // A second name keeps the first inode allocated while the successor
        // binds; Linux ext4 would otherwise hand the freed number straight
        // back and the successor would look like the probed socket.
        std::fs::hard_link(&path, dir.path().join("keep")).unwrap();
        std::fs::remove_file(&path).unwrap();
        let (_second, _, ino2) = bind_private(&path).unwrap();
        assert_ne!(ino, ino2, "precondition: the successor is a new inode");
        remove_if_same(&path, dev, ino).unwrap();
        assert!(path.exists(), "a successor's socket must survive");
    }

    #[test]
    fn remove_if_same_reports_a_socket_it_cannot_examine_or_unlink() {
        use std::os::unix::fs::PermissionsExt;
        let dir = short_dir();
        let run = dir.path().join("run");
        prepare_private_dir(&run).unwrap();
        let path = run.join("s");
        let (_listener, dev, ino) = bind_private(&path).unwrap();
        let mode = |mode| {
            std::fs::set_permissions(&run, std::fs::Permissions::from_mode(mode)).unwrap();
        };
        // No search permission: the path cannot be examined.
        mode(0o600);
        let unexamined = remove_if_same(&path, dev, ino);
        // No write permission: the entry cannot be unlinked.
        mode(0o500);
        let kept = remove_if_same(&path, dev, ino);
        mode(0o700);
        let unexamined = unexamined.expect_err("an unexamined path").to_string();
        assert!(unexamined.contains("stat "), "{unexamined}");
        let kept = kept.expect_err("a kept socket").to_string();
        assert!(kept.contains("remove "), "{kept}");
        std::fs::remove_file(&path).expect("the socket was still there");
        remove_if_same(&path, dev, ino).expect("an absent socket leaves nothing to remove");
    }

    #[test]
    fn socket_is_bound_0600_in_its_private_parent() {
        let dir = short_dir();
        let run = dir.path().join("run");
        prepare_private_dir(&run).unwrap();
        let path = run.join("s");
        let (_listener, _, _) = bind_private(&path).unwrap();
        assert_eq!(
            std::fs::symlink_metadata(&path).unwrap().mode() & 0o777,
            0o600
        );
        assert_eq!(std::fs::metadata(&run).unwrap().mode() & 0o777, 0o700);
    }

    pub(super) fn record(root: &Path, instance: &str) -> DaemonRecord {
        use orch_proto::path::WirePath;
        DaemonRecord {
            schema: orch_proto::discovery::DISCOVERY_SCHEMA,
            project_root: WirePath::new(root).unwrap(),
            project_id: ProjectId { dev: 1, ino: 2 },
            socket: WirePath::new("/tmp/x.sock").unwrap(),
            pid: 42,
            binary: orch_proto::bounded::BoundedString::new("0.13.0").unwrap(),
            protocol: 1,
            executable: WirePath::new("/bin/orch").unwrap(),
            started_at: orch_proto::bounded::BoundedString::new("now").unwrap(),
            instance: orch_proto::bounded::BoundedString::new(instance).unwrap(),
        }
    }

    #[test]
    fn discovery_record_is_private_atomic_and_removed_only_by_its_generation() {
        let temp = state_dir();
        let path = discovery_path(temp.path());
        let staged = StagedRecord::create(temp.path()).unwrap();
        let stage_path = staged.temp.clone().unwrap();
        let run = temp.path().join(".orchestry/run");
        assert_eq!(stage_path.parent(), Some(run.as_path()));
        assert_eq!(std::fs::metadata(&run).unwrap().mode() & 0o777, 0o700);
        assert_eq!(
            std::fs::metadata(&stage_path).unwrap().mode() & 0o777,
            0o600
        );
        write_stage(&staged.writer(), &record(temp.path(), "i1"), File::sync_all).unwrap();
        let inode = std::fs::metadata(&stage_path).unwrap().ino();
        assert!(!path.exists());
        staged.publish().unwrap();
        assert!(!stage_path.exists());
        assert_eq!(std::fs::metadata(&path).unwrap().ino(), inode);
        assert_eq!(std::fs::metadata(&path).unwrap().mode() & 0o777, 0o600);
        assert_eq!(
            read_record(temp.path()).unwrap().unwrap().instance.as_str(),
            "i1"
        );
        remove_own_record(temp.path(), "other");
        assert!(path.exists());
        remove_own_record(temp.path(), "i1");
        assert!(!path.exists());
    }

    fn state_dir() -> tempfile::TempDir {
        let temp = tempfile::tempdir().unwrap();
        std::fs::create_dir(temp.path().join(".orchestry")).unwrap();
        prepare_private_dir(&temp.path().join(".orchestry/run")).unwrap();
        temp
    }

    #[test]
    fn cross_device_publication_refuses_and_discards_only_its_stage() {
        let temp = state_dir();
        let root = temp.path();
        let occupant = stage_at(root, 0);
        std::fs::write(&occupant, b"unrelated").unwrap();
        let occupant_inode = std::fs::metadata(&occupant).unwrap().ino();
        let stage = StagedRecord::create_numbered(root, &AtomicU64::new(0)).unwrap();
        let staged_path = stage_at(root, 1);
        write_stage(&stage.writer(), &record(root, "i1"), File::sync_all).unwrap();
        let error = stage
            .publish_with(|from, to| {
                assert_eq!(from, staged_path);
                assert_eq!(to, root.join(".orchestry/daemon.json"));
                assert!(from.exists());
                Err(io::Error::from_raw_os_error(libc::EXDEV))
            })
            .unwrap_err();

        assert!(
            error.to_string().contains("on the same filesystem"),
            "{error}"
        );
        assert!(matches!(
            error,
            DaemonError::Io { source, .. } if source.raw_os_error() == Some(libc::EXDEV)
        ));
        assert!(!discovery_path(root).exists());
        assert!(!staged_path.exists());
        assert_eq!(std::fs::read(&occupant).unwrap(), b"unrelated");
        assert_eq!(std::fs::metadata(&occupant).unwrap().ino(), occupant_inode);
    }

    fn git(root: &Path, args: &[&str]) -> String {
        let ignore = root.join(".orchestry/.gitignore");
        // Git's blocking open of an ignore FIFO needs a writer before it can
        // handle the empty input. Hold one only for Git, never for maintenance.
        let _fifo_peer = std::fs::symlink_metadata(&ignore)
            .is_ok_and(|meta| meta.file_type().is_fifo())
            .then(|| {
                OpenOptions::new()
                    .read(true)
                    .write(true)
                    .custom_flags(libc::O_NONBLOCK)
                    .open(&ignore)
                    .unwrap()
            });
        let output = std::process::Command::new("git")
            .args(args)
            .current_dir(root)
            .env_clear()
            .env("PATH", "/usr/bin:/bin")
            .env("HOME", root)
            .env("TMPDIR", root)
            .env("GIT_CONFIG_NOSYSTEM", "1")
            .env("GIT_CONFIG_GLOBAL", "/dev/null")
            .env("GIT_TERMINAL_PROMPT", "0")
            .stdin(std::process::Stdio::null())
            .output()
            .unwrap();
        assert!(
            output.status.success(),
            "git {args:?}: {}",
            String::from_utf8_lossy(&output.stderr)
        );
        String::from_utf8(output.stdout).unwrap()
    }

    #[derive(Clone, Default)]
    struct IgnoreWarnings(Arc<std::sync::Mutex<Vec<String>>>);

    impl tracing::Subscriber for IgnoreWarnings {
        fn enabled(&self, meta: &tracing::Metadata<'_>) -> bool {
            *meta.level() == tracing::Level::WARN
        }
        fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
            tracing::span::Id::from_u64(1)
        }
        fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
        fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
        fn enter(&self, _: &tracing::span::Id) {}
        fn exit(&self, _: &tracing::span::Id) {}
        fn event(&self, event: &tracing::Event<'_>) {
            struct Fields(String);

            impl tracing::field::Visit for Fields {
                fn record_debug(
                    &mut self,
                    field: &tracing::field::Field,
                    value: &dyn std::fmt::Debug,
                ) {
                    use std::fmt::Write as _;
                    write!(self.0, " {}={value:?}", field.name()).unwrap();
                }
            }

            let mut fields = Fields(String::new());
            event.record(&mut fields);
            self.0.lock().unwrap().push(fields.0);
        }
    }

    fn assert_stage_index(
        setup: impl FnOnce(&Path),
        ensure_ignore: impl FnOnce(&Path) -> Result<usize, GitignoreError>,
        refusal: Option<&str>,
    ) {
        let temp = state_dir();
        let root = temp.path();
        git(root, &["init", "--quiet", "--template="]);
        let state = root.join(".orchestry");
        let control = state.join("config.yml");
        std::fs::write(&control, "control: before\n").unwrap();
        git(root, &["add", ".orchestry/config.yml"]);
        std::fs::write(&control, "control: after\n").unwrap();
        setup(&state.join(".gitignore"));

        let warnings = IgnoreWarnings::default();
        let stage = tracing::subscriber::with_default(warnings.clone(), || {
            StagedRecord::create_after_ignoring(root, ensure_ignore, |root| {
                let stage = StagedRecord::create_numbered(root, &AtomicU64::new(0)).unwrap();
                let path = stage.temp.as_ref().unwrap();
                let relative = path.strip_prefix(root).unwrap().to_str().unwrap();
                assert_eq!(path.parent(), Some(state.join("run").as_path()));
                assert_eq!(std::fs::metadata(path).unwrap().len(), 0);
                let logged = warnings.0.lock().unwrap();
                let ignored = git(
                    root,
                    &[
                        "ls-files",
                        "--others",
                        "--ignored",
                        "--exclude-standard",
                        "--",
                        relative,
                    ],
                );
                if let Some(refusal) = refusal {
                    assert_eq!(logged.len(), 1, "{logged:?}");
                    assert!(logged[0].contains("runtime .gitignore entries not ensured"));
                    assert!(logged[0].ends_with(refusal), "{logged:?}");
                    assert!(ignored.is_empty(), "ignored before writing: {ignored}");
                } else {
                    assert!(logged.is_empty(), "{logged:?}");
                    assert_eq!(ignored, format!("{relative}\n"), "ignore at creation");
                }
                eprintln!(
                    "stage at creation: {relative}, ignored={}; warnings={logged:?}",
                    !ignored.is_empty()
                );
                Ok(stage)
            })
        })
        .unwrap();

        let path = stage.temp.as_ref().unwrap().clone();
        let relative = path.strip_prefix(root).unwrap().to_str().unwrap();
        write_stage(&stage.writer(), &record(root, "i1"), File::sync_all).unwrap();
        git(root, &["add", ".orchestry"]);
        assert_eq!(
            git(root, &["show", ":.orchestry/config.yml"]),
            "control: after\n",
            "the modified tracked control must be indexed"
        );
        let index_paths = || git(root, &["ls-files", "--", ".orchestry/run/"]);
        let index = index_paths();
        if refusal.is_some() {
            assert_eq!(index, format!("{relative}\n"));
            assert_eq!(
                git(root, &["show", &format!(":{relative}")]).as_bytes(),
                std::fs::read(&path).unwrap()
            );
        } else {
            assert!(index.is_empty(), "indexed {index}");
        }
        stage.discard().unwrap();
        assert!(!path.exists());
        assert_eq!(index_paths(), index, "stage cleanup leaves the index alone");
        assert_eq!(
            warnings.0.lock().unwrap().len(),
            usize::from(refusal.is_some())
        );
        eprintln!(
            "git add indexed the modified config; stage index entries: {}",
            index.lines().count()
        );
    }

    #[test]
    fn fresh_start_ignores_the_stage_at_creation() {
        assert_stage_index(|_| {}, ensure_runtime_gitignore, None);
    }

    #[test]
    fn legacy_upgrade_ignores_the_stage_at_creation() {
        assert_stage_index(
            |ignore| std::fs::write(ignore, "*.lock\n").unwrap(),
            ensure_runtime_gitignore,
            None,
        );
    }

    #[test]
    fn existing_run_rule_ignores_the_stage_at_creation() {
        assert_stage_index(
            |ignore| std::fs::write(ignore, "*.lock\nrun/\n").unwrap(),
            ensure_runtime_gitignore,
            None,
        );
    }

    #[test]
    fn ignore_symlink_warns_once_and_leaves_the_stage_indexable() {
        assert_stage_index(
            |ignore| {
                let target = ignore.with_file_name("legacy-ignore");
                std::fs::write(&target, "*.lock\n").unwrap();
                std::os::unix::fs::symlink(target, ignore).unwrap();
            },
            ensure_runtime_gitignore,
            Some(r#"op="open" code=Symlink"#),
        );
    }

    #[test]
    fn oversized_ignore_warns_once_and_leaves_the_stage_indexable() {
        assert_stage_index(
            |ignore| std::fs::write(ignore, vec![b'x'; 64 * 1024 + 1]).unwrap(),
            ensure_runtime_gitignore,
            Some(r#"op="read" code=TooLarge"#),
        );
    }

    #[test]
    fn ignore_fifo_warns_once_and_leaves_the_stage_indexable() {
        assert_stage_index(
            |ignore| {
                nix::unistd::mkfifo(
                    ignore,
                    nix::sys::stat::Mode::S_IRUSR | nix::sys::stat::Mode::S_IWUSR,
                )
                .unwrap()
            },
            ensure_runtime_gitignore,
            Some(r#"op="stat" code=NotRegularFile"#),
        );
    }

    #[test]
    fn foreign_ignore_owner_warns_once_and_leaves_the_stage_indexable() {
        use crate::gitignore::GitignoreErrorCode;

        assert_stage_index(
            |ignore| std::fs::write(ignore, "*.lock\n").unwrap(),
            // Exercise the startup response without requiring a privileged chown.
            |_| {
                Err(GitignoreError {
                    op: "stat",
                    code: GitignoreErrorCode::ForeignOwner,
                })
            },
            Some(r#"op="stat" code=ForeignOwner"#),
        );
    }

    #[test]
    fn ignore_io_error_warns_once_and_leaves_the_stage_indexable() {
        assert_stage_index(
            |ignore| std::fs::create_dir(ignore).unwrap(),
            ensure_runtime_gitignore,
            Some(r#"op="open" code=Io(EISDIR)"#),
        );
    }

    fn stage_at(root: &Path, serial: u64) -> PathBuf {
        root.join(".orchestry/run").join(format!(
            "{DISCOVERY_FILE}.{}.{serial}.tmp",
            std::process::id()
        ))
    }

    fn run_entries(root: &Path) -> Vec<String> {
        let mut names: Vec<String> = std::fs::read_dir(root.join(".orchestry/run"))
            .unwrap()
            .map(|entry| entry.unwrap().file_name().to_string_lossy().into_owned())
            .collect();
        names.sort();
        names
    }

    /// Entries the daemon did not create, one per kind a collision can meet.
    /// Each is small, owned by the euid and private where it is a file, which
    /// is exactly what the earlier reclaim rule took for daemon residue.
    struct Occupants {
        root: PathBuf,
        file: (PathBuf, u64),
        public: (PathBuf, u64),
        linked: (PathBuf, u64),
        link: PathBuf,
        symlink: PathBuf,
        outside: PathBuf,
        dir: PathBuf,
        fifo: PathBuf,
    }

    impl Occupants {
        /// Plant occupants at serials 0..=6 of this process's stage names.
        fn plant(root: &Path) -> Self {
            let put = |serial: u64, mode: u32, bytes: &[u8]| {
                let path = stage_at(root, serial);
                let mut file = OpenOptions::new()
                    .create_new(true)
                    .write(true)
                    .mode(mode)
                    .open(&path)
                    .unwrap();
                file.write_all(bytes).unwrap();
                let ino = file.metadata().unwrap().ino();
                (path, ino)
            };
            let file = put(0, 0o600, b"uncommitted notes, not a daemon record\n");
            let public = put(1, 0o644, b"world readable bytes");
            let linked = put(2, 0o600, b"a second name exists");
            let link = root.join(".orchestry/run/elsewhere");
            std::fs::hard_link(&linked.0, &link).unwrap();
            let outside = root.join("outside");
            std::fs::write(&outside, b"target of a link").unwrap();
            let symlink = stage_at(root, 3);
            std::os::unix::fs::symlink(&outside, &symlink).unwrap();
            let dir = stage_at(root, 4);
            std::fs::create_dir(&dir).unwrap();
            let fifo = stage_at(root, 5);
            nix::unistd::mkfifo(&fifo, nix::sys::stat::Mode::from_bits_truncate(0o600)).unwrap();
            // A dangling link is also an occupant.
            std::os::unix::fs::symlink(root.join("nowhere"), stage_at(root, 6)).unwrap();
            Self {
                root: root.to_path_buf(),
                file,
                public,
                linked,
                link,
                symlink,
                outside,
                dir,
                fifo,
            }
        }

        /// Serial 7 is the first free name.
        const FIRST_FREE: u64 = 7;

        fn assert_untouched(&self) {
            for (path, ino) in [&self.file, &self.public, &self.linked] {
                let meta = std::fs::symlink_metadata(path).unwrap();
                assert!(meta.is_file(), "{} changed kind", path.display());
                assert_eq!(meta.ino(), *ino, "{} was replaced", path.display());
            }
            assert_eq!(
                std::fs::read(&self.file.0).unwrap(),
                b"uncommitted notes, not a daemon record\n"
            );
            assert_eq!(
                std::fs::read(&self.public.0).unwrap(),
                b"world readable bytes"
            );
            assert_eq!(
                std::fs::read(&self.linked.0).unwrap(),
                b"a second name exists"
            );
            assert_eq!(std::fs::read(&self.link).unwrap(), b"a second name exists");
            assert_eq!(
                std::fs::symlink_metadata(&self.linked.0).unwrap().nlink(),
                2
            );
            assert_eq!(std::fs::read_link(&self.symlink).unwrap(), self.outside);
            assert_eq!(std::fs::read(&self.outside).unwrap(), b"target of a link");
            assert!(std::fs::symlink_metadata(&self.dir).unwrap().is_dir());
            assert!(
                std::fs::symlink_metadata(&self.fifo)
                    .unwrap()
                    .file_type()
                    .is_fifo()
            );
            assert!(std::fs::read_link(stage_at(&self.root, 6)).is_ok());
        }
    }

    #[test]
    fn pre_existing_entries_at_stage_names_survive_creation_publication_and_cleanup() {
        for outcome in ["publish", "discard", "drop"] {
            let temp = state_dir();
            let occupants = Occupants::plant(temp.path());
            let next = AtomicU64::new(0);
            let stage = StagedRecord::create_numbered(temp.path(), &next).unwrap();
            let expected = stage_at(temp.path(), Occupants::FIRST_FREE);
            assert_eq!(stage.temp.as_deref(), Some(expected.as_path()), "{outcome}");
            occupants.assert_untouched();
            write_stage(&stage.writer(), &record(temp.path(), "i1"), File::sync_all).unwrap();
            occupants.assert_untouched();
            match outcome {
                "publish" => {
                    stage.publish().unwrap();
                    assert!(read_record(temp.path()).unwrap().is_some());
                }
                "discard" => stage.discard().unwrap(),
                _ => drop(stage),
            }
            occupants.assert_untouched();
            assert!(!expected.exists(), "{outcome}: the stage name was left");
            assert_eq!(
                run_entries(temp.path()).len(),
                8,
                "{outcome}: {:?}",
                run_entries(temp.path())
            );
        }
    }

    #[test]
    fn startup_succeeds_beside_a_private_small_file_at_the_first_candidate_name() {
        // The shape the previous reclaim rule deleted: user-owned, 0600, one
        // link, far below the record bound.
        let temp = state_dir();
        let slot = stage_at(temp.path(), 0);
        std::fs::write(&slot, b"unrelated").unwrap();
        std::fs::set_permissions(&slot, std::fs::Permissions::from_mode(0o600)).unwrap();
        let ino = std::fs::metadata(&slot).unwrap().ino();
        let next = AtomicU64::new(0);
        let stage = StagedRecord::create_numbered(temp.path(), &next).unwrap();
        stage.discard().unwrap();
        assert_eq!(std::fs::read(&slot).unwrap(), b"unrelated");
        assert_eq!(std::fs::metadata(&slot).unwrap().ino(), ino);
    }

    #[test]
    fn crash_residue_is_kept_and_never_blocks_the_next_start() {
        // A predecessor that died mid-write leaves a partial record under a
        // name of the same shape. Residue cannot be told from an occupant, so
        // the next start leaves it and takes the next serial.
        let temp = state_dir();
        let residue = stage_at(temp.path(), 0);
        std::fs::write(&residue, b"{\"schema\": 1, \"project_root\": \"/par").unwrap();
        let dead = temp
            .path()
            .join(".orchestry/run/daemon.json.999999999.0.tmp");
        std::fs::write(&dead, b"{\"schema\"").unwrap();
        for _ in 0..2 {
            let next = AtomicU64::new(0);
            let stage = StagedRecord::create_numbered(temp.path(), &next).unwrap();
            write_stage(&stage.writer(), &record(temp.path(), "i1"), File::sync_all).unwrap();
            stage.publish().unwrap();
            assert_eq!(
                std::fs::read(&residue).unwrap(),
                b"{\"schema\": 1, \"project_root\": \"/par"
            );
            assert_eq!(std::fs::read(&dead).unwrap(), b"{\"schema\"");
        }
        assert_eq!(
            read_record(temp.path()).unwrap().unwrap().instance.as_str(),
            "i1"
        );
    }

    #[test]
    fn simultaneous_starts_with_the_same_process_id_take_distinct_names() {
        // Two allocators that both begin at serial 0 model a process id that
        // was reused, or a hostile racer: exclusive create arbitrates.
        let temp = state_dir();
        let root = temp.path().to_path_buf();
        let gate = Arc::new(std::sync::Barrier::new(8));
        let workers: Vec<_> = (0..8)
            .map(|_| {
                let (root, gate) = (root.clone(), Arc::clone(&gate));
                std::thread::spawn(move || {
                    let next = AtomicU64::new(0);
                    gate.wait();
                    StagedRecord::create_numbered(&root, &next).unwrap()
                })
            })
            .collect();
        let stages: Vec<_> = workers.into_iter().map(|w| w.join().unwrap()).collect();
        let mut names: Vec<_> = stages.iter().map(|s| s.temp.clone().unwrap()).collect();
        names.sort();
        names.dedup();
        assert_eq!(names.len(), 8);
        drop(stages);
        assert!(run_entries(temp.path()).is_empty());
    }

    #[test]
    fn an_interrupted_write_leaves_unrelated_bytes_and_a_reused_name_to_the_successor() {
        let temp = state_dir();
        let occupants = Occupants::plant(temp.path());
        let next = AtomicU64::new(0);
        let stage = StagedRecord::create_numbered(temp.path(), &next).unwrap();
        let name = stage.temp.clone().unwrap();
        let writer = stage.writer();
        let (held_tx, held_rx) = std::sync::mpsc::channel::<()>();
        let (release_tx, release_rx) = std::sync::mpsc::channel::<()>();
        let record = record(temp.path(), "retired");
        let worker = std::thread::spawn(move || {
            write_stage(&writer, &record, |file| {
                held_tx.send(()).unwrap();
                release_rx.recv().unwrap();
                file.sync_all()
            })
        });
        // The worker is blocked inside the sync with its bytes already
        // written; the lifecycle discards while it is still blocked.
        held_rx.recv().unwrap();
        assert!(std::fs::metadata(&name).unwrap().len() > 0);
        stage.discard().unwrap();
        assert!(!name.exists());
        occupants.assert_untouched();

        // A successor that takes the same serial gets the freed name.
        let again = AtomicU64::new(Occupants::FIRST_FREE);
        let successor = StagedRecord::create_numbered(temp.path(), &again).unwrap();
        assert_eq!(successor.temp.as_deref(), Some(name.as_path()));
        write_stage(
            &successor.writer(),
            &self::record(temp.path(), "successor"),
            File::sync_all,
        )
        .unwrap();
        release_tx.send(()).unwrap();
        worker.join().unwrap().unwrap();
        successor.publish().unwrap();
        assert_eq!(
            read_record(temp.path()).unwrap().unwrap().instance.as_str(),
            "successor"
        );
        occupants.assert_untouched();
    }

    #[test]
    fn disposal_removes_only_its_own_name_and_never_a_replacement() {
        let temp = state_dir();
        // A second name for the stage (what a concurrent copy or link leaves)
        // does not stop the daemon removing its own name, and the bytes stay.
        let next = AtomicU64::new(0);
        let stage = StagedRecord::create_numbered(temp.path(), &next).unwrap();
        let name = stage.temp.clone().unwrap();
        write_stage(&stage.writer(), &record(temp.path(), "i1"), File::sync_all).unwrap();
        let extra = temp.path().join(".orchestry/collected");
        std::fs::hard_link(&name, &extra).unwrap();
        stage.discard().unwrap();
        assert!(!name.exists());
        assert!(DaemonRecord::decode(&std::fs::read(&extra).unwrap()).is_ok());

        // A different file moved onto the name is not the daemon's: neither
        // cleanup nor publication touches it.
        for publish in [false, true] {
            let stage = StagedRecord::create_numbered(temp.path(), &next).unwrap();
            let name = stage.temp.clone().unwrap();
            let imposter = temp.path().join("imposter");
            std::fs::write(&imposter, b"someone else's file").unwrap();
            std::fs::rename(&imposter, &name).unwrap();
            let outcome = if publish {
                stage.publish()
            } else {
                stage.discard()
            };
            assert!(outcome.is_err(), "publish={publish}");
            assert_eq!(std::fs::read(&name).unwrap(), b"someone else's file");
            assert!(!discovery_path(temp.path()).exists(), "publish={publish}");
            std::fs::remove_file(&name).unwrap();
        }

        // Dropping a stage whose name was replaced also leaves the occupant.
        let stage = StagedRecord::create_numbered(temp.path(), &next).unwrap();
        let name = stage.temp.clone().unwrap();
        std::fs::remove_file(&name).unwrap();
        std::fs::write(&name, b"successor bytes").unwrap();
        drop(stage);
        assert_eq!(std::fs::read(&name).unwrap(), b"successor bytes");
    }

    #[test]
    fn discovery_read_ignores_fifos_links_and_public_files() {
        let temp = state_dir();
        let path = discovery_path(temp.path());
        nix::unistd::mkfifo(&path, nix::sys::stat::Mode::from_bits_truncate(0o600)).unwrap();
        assert!(
            read_record(temp.path()).unwrap().is_none(),
            "a FIFO must not hang"
        );
        std::fs::remove_file(&path).unwrap();

        let staged = StagedRecord::create(temp.path()).unwrap();
        write_stage(&staged.writer(), &record(temp.path(), "i1"), File::sync_all).unwrap();
        staged.publish().unwrap();
        std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o644)).unwrap();
        assert!(read_record(temp.path()).unwrap().is_none());
    }

    fn read_fixture_restore_record(root: &Path) -> Result<Option<DaemonRecord>, DaemonError> {
        let destination = open_dir_nofollow(root).expect("open the invented destination");
        read_restore_record(root, &destination).map(|(_, record)| record)
    }

    fn private_restore_temp() -> tempfile::TempDir {
        let temp = tempfile::Builder::new()
            .permissions(std::fs::Permissions::from_mode(0o700))
            .tempdir()
            .expect("create the invented project");
        std::fs::set_permissions(temp.path(), std::fs::Permissions::from_mode(0o700))
            .expect("set the fixture root mode independently of the umask");
        temp
    }

    fn make_private_restore_dir(path: &Path) {
        std::fs::DirBuilder::new()
            .mode(0o700)
            .create(path)
            .expect("create a private fixture directory");
        std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o700))
            .expect("set the fixture directory mode independently of the umask");
    }

    fn private_state_dir() -> tempfile::TempDir {
        let temp = private_restore_temp();
        make_private_restore_dir(&temp.path().join(STATE_DIR));
        temp
    }

    fn own_record(root: &Path) -> DaemonRecord {
        let mut own = record(root, "i1");
        own.project_id = project_identity(root)
            .expect("identify the fixture state")
            .0;
        own
    }

    fn put_record(root: &Path, bytes: &[u8]) {
        let path = discovery_path(root);
        let mut file = std::fs::OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .expect("create the fixture record");
        file.set_permissions(std::fs::Permissions::from_mode(0o600))
            .expect("make the fixture record private");
        file.write_all(bytes).expect("write the discovery fixture");
    }

    #[test]
    fn restore_read_tells_an_absent_record_from_a_sound_one() {
        let temp = private_state_dir();
        let root = temp.path();
        assert_eq!(
            read_fixture_restore_record(root).expect("no record stands"),
            None
        );
        let own = own_record(root);
        put_record(
            root,
            &serde_json::to_vec(&own).expect("encode a sound record"),
        );
        assert_eq!(
            read_fixture_restore_record(root).expect("a sound record"),
            Some(own)
        );
    }

    #[test]
    fn restore_read_uses_the_open_destination_after_rename() {
        let temp = private_restore_temp();
        let root = temp.path().join("original");
        make_private_restore_dir(&root);
        make_private_restore_dir(&root.join(STATE_DIR));
        let own = own_record(&root);
        put_record(
            &root,
            &serde_json::to_vec(&own).expect("encode the original record"),
        );
        let destination = open_dir_nofollow(&root).expect("hold the original destination");

        std::fs::rename(&root, temp.path().join("moved")).expect("move the original destination");
        make_private_restore_dir(&root);
        make_private_restore_dir(&root.join(STATE_DIR));
        put_record(&root, b"{");

        let (_, record) = read_restore_record(&root, &destination)
            .expect("read the record from the opened destination");
        assert_eq!(record, Some(own));
    }

    #[test]
    fn restore_read_refuses_what_a_client_would_ignore() {
        let mut other_project = record(Path::new("/elsewhere"), "i1");
        other_project.project_id = ProjectId { dev: 1, ino: 2 };
        let mut schema = other_project.clone();
        schema.schema += 1;
        type Plant = Box<dyn Fn(&Path)>;
        let bytes = |bytes: Vec<u8>| -> Plant { Box::new(move |root| put_record(root, &bytes)) };
        let sound_but = |change: fn(&Path)| -> Plant {
            Box::new(move |root| {
                put_record(
                    root,
                    &serde_json::to_vec(&own_record(root))
                        .expect("encode a sound record before changing it"),
                );
                change(&discovery_path(root));
            })
        };
        let cases: [(&str, Plant); 6] = [
            ("malformed", bytes(b"{".to_vec())),
            (
                "schema",
                bytes(
                    serde_json::to_vec(&schema)
                        .expect("encode a record with an unsupported schema"),
                ),
            ),
            (
                "another project",
                bytes(
                    serde_json::to_vec(&other_project)
                        .expect("encode a record for a different project"),
                ),
            ),
            (
                "oversize",
                sound_but(|path| {
                    let mut bytes =
                        std::fs::read(path).expect("read the record before making it oversized");
                    bytes.resize(MAX_DISCOVERY_BYTES + 1, b' ');
                    std::fs::write(path, bytes).expect("write the oversized record");
                }),
            ),
            (
                "public",
                sound_but(|path| {
                    std::fs::set_permissions(path, std::fs::Permissions::from_mode(0o640))
                        .expect("make the record group-readable");
                }),
            ),
            (
                "fifo",
                Box::new(|root| {
                    nix::unistd::mkfifo(
                        &discovery_path(root),
                        nix::sys::stat::Mode::from_bits_truncate(0o600),
                    )
                    .expect("create the fixture FIFO");
                }),
            ),
        ];
        for (name, plant) in cases {
            let temp = private_state_dir();
            plant(temp.path());
            let refused = read_fixture_restore_record(temp.path());
            assert!(
                matches!(refused, Err(DaemonError::InvalidArguments(_))),
                "{name}: {refused:?}"
            );
        }
    }

    #[test]
    fn restore_read_follows_no_link_and_needs_a_state_dir_of_its_own() {
        let source = private_state_dir();
        let sound =
            serde_json::to_vec(&own_record(source.path())).expect("encode the source record");
        put_record(source.path(), &sound);

        // A linked record.
        let temp = private_state_dir();
        std::os::unix::fs::symlink(discovery_path(source.path()), discovery_path(temp.path()))
            .expect("link the discovery record");
        assert!(
            read_fixture_restore_record(temp.path()).is_err(),
            "a linked record"
        );

        // A linked `.orchestry`, whose record is sound where it lies.
        let linked = private_restore_temp();
        std::os::unix::fs::symlink(
            source.path().join(".orchestry"),
            linked.path().join(".orchestry"),
        )
        .expect("link the fixture state directory");
        assert!(
            read_fixture_restore_record(linked.path()).is_err(),
            "a linked state dir"
        );

        // No `.orchestry` at all holds no record, and reading makes none.
        let bare = private_restore_temp();
        assert_eq!(
            read_fixture_restore_record(bare.path()).expect("no state dir"),
            None
        );
        assert!(!bare.path().join(STATE_DIR).exists());

        // A `.orchestry` that is not a directory, and one that others can write.
        let file = private_restore_temp();
        std::fs::write(file.path().join(STATE_DIR), b"").expect("write a file in its place");
        assert!(
            read_fixture_restore_record(file.path()).is_err(),
            "a file for a state dir"
        );
        std::fs::set_permissions(
            source.path().join(".orchestry"),
            std::fs::Permissions::from_mode(0o770),
        )
        .expect("make the fixture state group-writable");
        assert!(
            read_fixture_restore_record(source.path()).is_err(),
            "a writable state dir"
        );
    }
}
