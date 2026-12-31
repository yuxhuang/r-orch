//! Bounded discovery (D1/D4) and the explicit stop owner-release check.
mod pointer;
pub use pointer::{resolve_data_dir, scan_legacy_state};

use crate::{ClientConfig, ClientError, NoDaemon};
use nix::fcntl::{OFlag, openat};
use nix::sys::stat::Mode;
use nix::unistd::geteuid;
use orch_proto::bounded::Id;
use orch_proto::discovery::{
    DISCOVERY_FILE, DaemonRecord, MAX_DISCOVERY_BYTES, MAX_SOCKET_PATH_BYTES,
};
use orch_proto::error::NoDaemonDetail;
use orch_proto::handshake::ProjectId;
use orch_proto::path::{WirePath, escape_controls};
use std::fs::{File, OpenOptions};
use std::io::{self, Read};
use std::os::unix::fs::{MetadataExt, OpenOptionsExt};
use std::path::{Path, PathBuf};

/// An initialized project selected independently of the endpoint. The open
/// state-directory descriptor pins its dev/ino through discovery lookup.
#[derive(Debug)]
pub struct Project {
    pub root: PathBuf,
    pub id: ProjectId,
    state_dir: File,
    pointer_id: Option<String>,
    pinned: Option<Pinned>,
}

/// The data directory of a pointed project, held open from before anything was
/// sent, and the daemon that the discovery record in it named.
#[derive(Debug)]
struct Pinned {
    data: File,
    pid: u32,
    socket: WirePath,
    instance: Id,
}

/// The daemon a stop asked, whose release it waits for.
#[derive(Debug)]
pub(crate) struct Owner {
    pub(crate) pid: u32,
    /// The instance in its authenticated welcome.
    pub(crate) instance: Id,
    /// The path of the listener that was dialed, when the kernel names one.
    pub(crate) socket: Option<PathBuf>,
}

impl Project {
    /// An explicit root overrides cwd; an invalid explicit root never falls
    /// back. Symlink aliases to a root are fine; `.orchestry` itself is not.
    pub fn discover(cwd: &Path, explicit_root: Option<&Path>) -> Result<Self, ClientError> {
        let root = match explicit_root {
            Some(root) => root.to_path_buf(),
            None => cwd
                .ancestors()
                .find(|p| p.join(".orchestry").symlink_metadata().is_ok())
                .ok_or(NoDaemon::NotInitialized)?
                .to_path_buf(),
        };
        let root = root.canonicalize().map_err(|_| NoDaemon::NotInitialized)?;
        let state_dir = OpenOptions::new()
            .read(true)
            .custom_flags((OFlag::O_DIRECTORY | OFlag::O_NOFOLLOW | OFlag::O_CLOEXEC).bits())
            .open(root.join(".orchestry"))
            .map_err(|_| NoDaemon::NotInitialized)?;
        let meta = state_dir.metadata().map_err(|_| NoDaemon::NotInitialized)?;
        if meta.uid() != geteuid().as_raw() || meta.mode() & 0o022 != 0 {
            let cause = state_dir_refusal(&root, meta.uid(), geteuid().as_raw(), meta.mode());
            return Err(ClientError::InvalidArguments(format!(
                "{cause} A refused project does not prove a daemon is absent."
            )));
        }
        Ok(Self {
            root,
            id: ProjectId {
                dev: meta.dev(),
                ino: meta.ino(),
            },
            state_dir,
            pointer_id: None,
            pinned: None,
        })
    }

    /// Select the pointed-to project while retaining the handshake's state-directory identity.
    pub(crate) fn from_pointer(config: &ClientConfig) -> Result<Self, ClientError> {
        Ok(Self::selected(pointer::resolve(config)?, config))
    }

    /// [`Self::from_pointer`] for an explicit start, whose `ORCH_SOCKET` may
    /// name a parent that does not exist yet (1.0's start contract).
    pub(crate) fn from_pointer_for_start(config: &ClientConfig) -> Result<Self, ClientError> {
        Ok(Self::selected(pointer::resolve_for_start(config)?, config))
    }

    fn selected(
        pointer::Selection {
            mut project,
            id,
            socket,
        }: pointer::Selection,
        config: &ClientConfig,
    ) -> Self {
        debug_assert_eq!(socket, config.socket);
        project.pinned = pointer::open_data_directory(&id)
            .ok()
            .and_then(|data| project.pin(data, config.socket.as_deref()));
        project.pointer_id = Some(id);
        project
    }

    /// Whether the project was selected by its `.orch-project` pointer.
    pub(crate) fn is_pointed(&self) -> bool {
        self.pointer_id.is_some()
    }

    /// Test seam for scripted protocol 3 callers.
    #[cfg(test)]
    pub(crate) fn pointed_by(config: &crate::ClientConfig) -> Self {
        let selected = pointer::resolve(config).expect("an invented pointed project");
        let mut project = selected.project;
        project.pointer_id = Some(selected.id);
        project
    }

    pub(crate) fn failure(&self, detail: NoDaemonDetail) -> NoDaemon {
        NoDaemon::no_daemon(&self.root.to_string_lossy(), detail)
    }

    pub(crate) fn wrong_project(&self, actual: &WirePath) -> NoDaemon {
        NoDaemon::WrongProject {
            expected: escape_controls(&self.root.to_string_lossy()),
            actual: actual.display_escaped(),
        }
    }

    /// Pins `data` only if it holds a record of this project, and, with an
    /// explicit socket, one that names that socket. An override or a changed
    /// mapping can lead to another daemon's directory, whose free lock says
    /// nothing about this one.
    fn pin(&self, data: File, socket: Option<&Path>) -> Option<Pinned> {
        let run = pointer::open_run_below(&data, Path::new("run")).ok()?;
        let record = self.record_in(&run).ok()?;
        if socket.is_some_and(|socket| socket != record.socket.as_path()) {
            return None;
        }
        Some(Pinned {
            data,
            pid: record.pid,
            socket: record.socket,
            instance: record.instance,
        })
    }

    /// Explicit stop only: observe process exit or briefly probe the stable
    /// lock inodes. Never create/unlink a lock or touch its contents. A
    /// pointed project is released when the lock of its pinned data directory
    /// is free, the record there named the PID, instance and dialed socket of
    /// `owner`, and no 1.0 owner lock is held; without such a directory only
    /// the process exit counts. A file project needs its 1.0 owner lock free.
    pub(crate) fn owner_released(&self, owner: &Owner) -> bool {
        if let Some(pid) = i32::try_from(owner.pid).ok().filter(|pid| *pid > 0)
            && nix::sys::signal::kill(nix::unistd::Pid::from_raw(pid), None)
                == Err(nix::errno::Errno::ESRCH)
        {
            return true;
        }
        let legacy = lock_is_free(&self.state_dir, ".daemon-owner.lock");
        if self.pointer_id.is_none() {
            return legacy == Some(true);
        }
        self.pinned.as_ref().is_some_and(|pinned| {
            pinned.pid == owner.pid
                && pinned.instance == owner.instance
                && owner.socket.as_deref() == Some(pinned.socket.as_path())
                && native_released(&pinned.data, legacy)
        })
    }

    /// Read once, without following a substituted directory or discovery
    /// symlink. Nonblocking open also prevents a FIFO from hanging the client.
    pub fn read_record(&self) -> Result<DaemonRecord, ClientError> {
        let run;
        let record_dir = if let Some(id) = &self.pointer_id {
            run = pointer::open_run_directory(id).map_err(|error| match error {
                pointer::RunError::Absent => self.failure(NoDaemonDetail::NoDiscovery).into(),
                pointer::RunError::Refused(error) => ClientError::from(error),
            })?;
            &run
        } else {
            &self.state_dir
        };
        self.record_in(record_dir)
    }

    fn record_in(&self, record_dir: &File) -> Result<DaemonRecord, ClientError> {
        let fd = openat(
            record_dir,
            DISCOVERY_FILE,
            OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
            Mode::empty(),
        )
        .map_err(|e| {
            self.failure(if e == nix::errno::Errno::ENOENT {
                NoDaemonDetail::NoDiscovery
            } else {
                NoDaemonDetail::UnsafeDiscovery
            })
        })?;
        let file = File::from(fd);
        let meta = file
            .metadata()
            .map_err(|_| self.failure(NoDaemonDetail::UnsafeDiscovery))?;
        if !meta.is_file()
            || meta.uid() != geteuid().as_raw()
            || meta.mode() & 0o077 != 0
            || meta.len() > MAX_DISCOVERY_BYTES as u64
        {
            return Err(self.failure(NoDaemonDetail::UnsafeDiscovery).into());
        }
        let mut bytes = Vec::new();
        file.take(MAX_DISCOVERY_BYTES as u64 + 1)
            .read_to_end(&mut bytes)
            .map_err(|_| self.failure(NoDaemonDetail::UnsafeDiscovery))?;
        let record = DaemonRecord::decode(&bytes)
            .map_err(|_| self.failure(NoDaemonDetail::UnsafeDiscovery))?;
        if record.project_id != self.id {
            return Err(self.wrong_project(&record.project_root).into());
        }
        Ok(record)
    }
}

/// Whether the existing lock `name` in `dir` can be taken. `None` when there is
/// no such name; anything that cannot be trusted counts as held.
fn lock_is_free(dir: &File, name: &str) -> Option<bool> {
    use nix::fcntl::{Flock, FlockArg};
    let fd = match openat(
        dir,
        name,
        OFlag::O_RDONLY | OFlag::O_NOFOLLOW | OFlag::O_NONBLOCK | OFlag::O_CLOEXEC,
        Mode::empty(),
    ) {
        Ok(fd) => fd,
        Err(nix::errno::Errno::ENOENT) => return None,
        Err(_) => return Some(false),
    };
    let file = File::from(fd);
    let Ok(meta) = file.metadata() else {
        return Some(false);
    };
    if !meta.is_file() || meta.uid() != geteuid().as_raw() || meta.mode() & 0o077 != 0 {
        return Some(false);
    }
    Some(Flock::lock(file, FlockArg::LockExclusiveNonblock).is_ok())
}

/// A SQLite daemon has let go once `orch.lock` in its data directory is free,
/// and a 1.0 owner lock, which a native project need not have, is not held.
fn native_released(data: &File, legacy: Option<bool>) -> bool {
    lock_is_free(data, "orch.lock") == Some(true) && legacy != Some(false)
}

pub(crate) fn validate_socket(path: &Path, test_root: Option<&Path>) -> Result<(), ClientError> {
    validate_socket_within(path, test_root, |parent| parent.canonicalize().ok())
}

/// The endpoint an explicit start binds. A dial needs the socket's parent to
/// exist; a start does not, because the daemon creates a missing parent
/// private before it binds (1.0's start contract). Under a test socket root
/// the nearest ancestor that exists is judged instead, and only plain names
/// may be missing below it: a `..` named where nothing exists yet is resolved
/// by whoever creates the path, past the ancestor this settles on.
pub(crate) fn validate_start_socket(
    path: &Path,
    test_root: Option<&Path>,
) -> Result<(), ClientError> {
    validate_socket_within(path, test_root, |parent| {
        let mut below = parent;
        loop {
            match below.canonicalize() {
                Ok(existing) => return Some(existing),
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(_) => return None,
            }
            // A path ending in `..` has no file name.
            below.file_name()?;
            below = below.parent()?;
        }
    })
}

fn validate_socket_within(
    path: &Path,
    test_root: Option<&Path>,
    resolve_parent: impl Fn(&Path) -> Option<PathBuf>,
) -> Result<(), ClientError> {
    let raw = path.as_os_str().as_encoded_bytes();
    if !path.is_absolute()
        || raw.is_empty()
        || raw.contains(&0)
        || raw.len() > MAX_SOCKET_PATH_BYTES
    {
        return Err(ClientError::InvalidArguments(
            "invalid socket path; set ORCH_SOCKET to a short absolute path (at most 100 bytes)"
                .into(),
        ));
    }
    if let Some(root) = test_root {
        // Canonicalize the parent, not the socket: absent endpoints must still
        // reach NoDaemon, while a symlink parent must never escape the root.
        let confined = root
            .canonicalize()
            .ok()
            .zip(path.parent().and_then(&resolve_parent))
            .is_some_and(|(root, parent)| parent.starts_with(root));
        if !confined {
            return Err(ClientError::InvalidArguments(
                "refusing to connect outside the test socket root".into(),
            ));
        }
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

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_native_owner_is_released_only_with_both_locks_free() {
        use nix::fcntl::{Flock, FlockArg};
        let scratch = tempfile::tempdir().expect("an invented data directory");
        let path = scratch.path().join("orch.lock");
        let data = File::open(scratch.path()).expect("open it");
        assert!(!native_released(&data, None), "no lock file proves nothing");
        assert!(!path.exists(), "the probe creates nothing");
        OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(&path)
            .expect("the lock file");
        assert!(native_released(&data, None));
        assert!(native_released(&data, Some(true)));
        assert!(!native_released(&data, Some(false)), "1.0 lock held");
        let holder = Flock::lock(
            File::open(&path).expect("open the lock"),
            FlockArg::LockExclusiveNonblock,
        )
        .expect("hold the data lock");
        assert!(!native_released(&data, None));
        drop(holder);
        assert!(native_released(&data, None));
    }

    /// An invented data directory: `orch.lock`, and a record when `named` says
    /// which process, socket and instance it names.
    fn data_directory(root: &Path, name: &str, named: Option<(u32, &Path, &str)>) -> PathBuf {
        use std::io::Write;
        use std::os::unix::fs::DirBuilderExt;
        let data = root.join(name);
        for dir in [data.clone(), data.join("run")] {
            std::fs::DirBuilder::new()
                .mode(0o700)
                .create(dir)
                .expect("a private directory");
        }
        let private = |path: PathBuf| {
            OpenOptions::new()
                .write(true)
                .create_new(true)
                .mode(0o600)
                .open(path)
                .expect("a private file")
        };
        private(data.join("orch.lock"));
        if let Some((pid, socket, instance)) = named {
            let wire = |path: &Path| WirePath::new(path).expect("an invented path");
            let id = |text: &str| orch_proto::bounded::Id::new(text).expect("an invented id");
            let record = DaemonRecord {
                schema: orch_proto::discovery::DISCOVERY_SCHEMA,
                project_root: wire(root),
                project_id: ProjectId { dev: 7, ino: 11 },
                socket: wire(socket),
                pid,
                binary: orch_proto::bounded::BoundedString::new("fixture").expect("short"),
                protocol: 3,
                executable: wire(&root.join("inert-image")),
                started_at: id("2026-01-01T00:00:00Z"),
                instance: id(instance),
            };
            private(data.join("run").join(DISCOVERY_FILE))
                .write_all(&serde_json::to_vec(&record).expect("encode the record"))
                .expect("write the record");
        }
        data
    }

    #[test]
    fn only_the_daemons_own_directory_certifies_its_release() {
        use nix::fcntl::{Flock, FlockArg};
        let scratch = tempfile::tempdir().expect("an invented tree");
        let root = scratch.path();
        // Alive, so that only the lock path can answer.
        let pid = u32::try_from(nix::unistd::Pid::this().as_raw()).expect("a positive pid");
        let socket = root.join("override.sock");
        let instance = "daemon_asked";
        let elsewhere = root.join("b.sock");
        let own = data_directory(root, "own", Some((pid, &socket, instance)));
        let other_socket = data_directory(root, "other-socket", Some((pid, &elsewhere, instance)));
        let other_process =
            data_directory(root, "other-process", Some((pid + 1, &socket, instance)));
        // As a stale record with a reused PID would read: only the instance differs.
        let other_instance = data_directory(
            root,
            "other-instance",
            Some((pid, &socket, "daemon_earlier")),
        );
        let unrecorded = data_directory(root, "unrecorded", None);
        let owner = |socket: Option<&Path>| Owner {
            pid,
            instance: Id::new(instance).expect("an invented id"),
            socket: socket.map(Path::to_path_buf),
        };
        let asked = owner(Some(&socket));
        let holder = Flock::lock(
            File::open(own.join("orch.lock")).expect("open the lock"),
            FlockArg::LockExclusiveNonblock,
        )
        .expect("the daemon still holds its own lock");
        let project = |data: &Path| {
            let mut project = Project {
                root: root.to_path_buf(),
                id: ProjectId { dev: 7, ino: 11 },
                state_dir: File::open(root).expect("open the state directory"),
                pointer_id: Some("prj_1".into()),
                pinned: None,
            };
            let data = File::open(data).expect("open the data directory");
            project.pinned = project.pin(data, Some(&socket));
            project
        };

        for idle in [&other_socket, &other_process, &other_instance, &unrecorded] {
            assert!(!project(idle).owner_released(&asked), "{}", idle.display());
        }
        let pinned = project(&own);
        assert!(!pinned.owner_released(&asked), "its lock is held");
        drop(holder);
        assert!(pinned.owner_released(&asked));
        for undialed in [owner(Some(&elsewhere)), owner(None)] {
            assert!(!pinned.owner_released(&undialed), "{undialed:?}");
        }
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

    /// 1.0's start contract: the daemon creates a missing `ORCH_SOCKET`
    /// parent private, so a start under a test socket root admits one below
    /// the root. A dial still needs the parent, and what exists is judged the
    /// same way for both: nothing on the way to the socket may leave the
    /// root, by name, by link or by `..`.
    #[test]
    fn a_start_socket_parent_may_be_missing_below_the_test_root() {
        let scratch = tempfile::tempdir().expect("an invented test socket root");
        let root = scratch.path().canonicalize().expect("the root");
        let sibling = tempfile::tempdir().expect("an invented sibling");
        let sibling = sibling.path().canonicalize().expect("the sibling");
        let link = root.join("link");
        std::os::unix::fs::symlink(&sibling, &link).expect("a link leaving the root");
        let outside_test_root = "refusing to connect outside the test socket root";

        // Missing below the root: admitted for a start, refused for a dial.
        let fresh = root.join("fresh/deeper/s");
        validate_start_socket(&fresh, Some(&root)).expect("a missing parent below the root");
        let dial = validate_socket(&fresh, Some(&root)).expect_err("a dial needs the parent");
        assert_eq!(dial.exit_code(), 2, "{dial}");
        assert!(dial.to_string().contains(outside_test_root), "{dial}");

        // Existing parents are judged as for a dial, whatever is below them.
        let refused = [
            sibling.join("s"),
            sibling.join("missing/s"),
            link.join("s"),
            link.join("missing/s"),
            root.join("../")
                .join(sibling.file_name().unwrap())
                .join("missing/s"),
            PathBuf::from("/nonexistent/orch.sock"),
            root.join("missing/../s"),
            root.join("missing/../../s"),
        ];
        for socket in &refused {
            let error = validate_start_socket(socket, Some(&root)).expect_err("leaves the root");
            assert_eq!(error.exit_code(), 2, "{}: {error}", socket.display());
            assert!(
                error.to_string().contains(outside_test_root),
                "{}: {error}",
                socket.display()
            );
            let error = validate_socket(socket, Some(&root)).expect_err("leaves the root");
            assert_eq!(error.exit_code(), 2, "{}: {error}", socket.display());
        }

        // An existing parent inside the root, and the shape rules, hold for both.
        validate_start_socket(&root.join("s"), Some(&root)).expect("inside the root");
        validate_socket(&root.join("s"), Some(&root)).expect("inside the root");
        let long = format!("/{}", "s".repeat(100));
        for socket in [
            PathBuf::from("relative/s"),
            PathBuf::new(),
            PathBuf::from(&long),
        ] {
            assert_eq!(
                validate_start_socket(&socket, Some(&root))
                    .expect_err("an unusable endpoint")
                    .exit_code(),
                2,
                "{}",
                socket.display()
            );
        }
        assert!(
            !root.join("fresh").exists(),
            "a start check creates nothing"
        );
    }
}
