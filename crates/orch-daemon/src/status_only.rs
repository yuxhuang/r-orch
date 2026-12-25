//! A status-only trial server: one project's `db.status` over a
//! private socket, read from a copy of a completed import.
//!
//! It is trial code and not the daemon. It starts no hub, coordinator, engine,
//! timer, peer or child process, serves one read per connection and no other
//! operation, and speaks protocol 3 alone, so no installed client or daemon
//! changes with it.

use std::fs::File;
use std::io::{BufRead as _, BufReader as FileReader, ErrorKind, Read as _};
use std::os::unix::fs::{MetadataExt as _, PermissionsExt as _};
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

use orch_core::clock::Clock as _;
use orch_core::store::Caller;
use orch_engine::db_status::{self, DatabaseFacts, DbStatusError, Origin, SyncMode};
use orch_infra::data_dir::confined::{ConfinedDir, FileAccess};
use orch_infra::data_dir::{DataDir, DataDirError, Holder, ImportGuard, LockKind, paths};
use orch_infra::import::completion::{CompletionError, read_completion_with_memory};
use orch_infra::import::memory::Budget;
use orch_infra::sqlite::{SqliteMemory, SqliteStorage, StorageOptions, Synchronous};
use orch_proto::bounded::{BoundedString, Id};
use orch_proto::discovery::MAX_SOCKET_PATH_BYTES;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_FRAME_BYTES, RequestId, WRITE_TIMEOUT};
use orch_proto::handshake::{
    CallerKind, HANDSHAKE_TIMEOUT, HandshakeReply, HelloFrame, Intent, MAX_HANDSHAKE_BYTES,
    ProjectId, Reject, RejectCode, Welcome,
};
use orch_proto::ndjson::{self, FrameReader};
use orch_proto::ops::OpClass;
use orch_proto::path::WirePath;
use orch_proto::v3::db_status::{
    AllMissing, Completeness, DbStatusFrame, DbStatusResult, JournalMode, SyncMode as WireSync,
};
use orch_proto::v3::response::{ErrFrame3, OkFrame3};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt as _, BufReader};
use tokio::net::UnixListener;
use tokio::signal::unix::{SignalKind, signal};

use crate::listener::peer_of;
use crate::ops::OpContext;
use crate::ops::authorization::db_status::DbStatusBinding;
use crate::session::Peer;

/// What the operator names.
#[derive(Debug, Clone)]
pub struct StatusOnlyOptions {
    pub project: PathBuf,
    /// A copy of the data directory a completed import of `project` wrote.
    pub data_dir: PathBuf,
    pub socket: PathBuf,
    /// The data home the import published its project record in. The record
    /// names the original, and without it no directory is accepted.
    pub data_home: Option<PathBuf>,
    /// The writer's `synchronous` is `FULL` rather than `NORMAL`.
    pub full_sync: bool,
}

/// Why the server did not start, or did not stop cleanly. No message names a
/// path.
#[derive(Debug, thiserror::Error)]
pub enum StatusOnlyError {
    #[error("{0}")]
    Refused(&'static str),
    #[error("{0}")]
    DataDir(#[from] DataDirError),
    #[error("{0}")]
    Failed(&'static str),
}

impl StatusOnlyError {
    pub fn exit_code(&self) -> u8 {
        match self {
            Self::Refused(_) => 2,
            Self::DataDir(error) => u8::try_from(error.exit_code()).unwrap_or(1),
            Self::Failed(_) => 1,
        }
    }
}

/// Serve until `SIGINT` or `SIGTERM`. A refused start listens on nothing, and one
/// that a check refused has published no holder record and laid nothing out.
/// `log` takes one line for the start, each connection and the stop.
pub async fn serve_status_only(
    options: StatusOnlyOptions,
    log: fn(&str),
) -> Result<(), StatusOnlyError> {
    // Registered first, so that a signal during the start still stops cleanly.
    let mut interrupt = signal(SignalKind::interrupt())
        .map_err(|_| StatusOnlyError::Failed("cannot install the signal handlers"))?;
    let mut terminate = signal(SignalKind::terminate())
        .map_err(|_| StatusOnlyError::Failed("cannot install the signal handlers"))?;

    let project = Project::read(&options.project)?;
    // A second start stops here, with the holder's record and exit 4.
    let (data_path, guard) = claim_copy(&options, &project.name, || {})?;
    // Every check that can refuse the start is made under that lock, before the
    // holder record and the layout are written.
    let socket = free_socket(&options.socket)?;
    let memory = completed_import(&project, &data_path)?;
    let data = Arc::new(
        guard
            .into_data_dir(&holder())
            .map_err(|failed| failed.error)?,
    );
    let storage = open(&options, data.clone(), memory)?;
    let trial = Trial::new(project, storage);
    let (listener, made) = match bind(&socket) {
        Ok(bound) => bound,
        Err(error) => {
            // The refusal is the answer; nothing was served.
            let _ = trial.storage.close().await;
            return Err(error);
        }
    };

    log(if options.full_sync {
        "listening; writer sync mode full"
    } else {
        "listening; writer sync mode normal"
    });
    // One connection at a time, and a signal is taken between two of them.
    loop {
        tokio::select! {
            biased;
            _ = interrupt.recv() => break,
            _ = terminate.recv() => break,
            accepted = listener.accept() => match accepted {
                Ok((stream, _)) => {
                    let peer = peer_of(&stream);
                    let ended = trial.connection(stream, peer).await;
                    log(&format!(
                        "{ended}; factory calls {}, status reads {}",
                        trial.factory_calls.load(Ordering::SeqCst),
                        trial.status_reads.load(Ordering::SeqCst),
                    ));
                }
                Err(_) => tokio::time::sleep(Duration::from_millis(50)).await,
            },
        }
    }

    trial.storage.close().await.map_err(|_| {
        StatusOnlyError::Failed(
            "the storage did not close; keep the socket and the data directory as they are",
        )
    })?;
    drop(trial);
    drop(data);
    // The listener stays open until its path is judged: a bound socket keeps its
    // inode, so no file put there meanwhile can pass as the socket.
    remove_socket(&socket, made)?;
    drop(listener);
    log("stopped");
    Ok(())
}

fn holder() -> Holder {
    Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: orch_infra::SystemClock.now_iso(),
        binary_version: orch_proto::BINARY_VERSION.into(),
        executable: "orch-db-trial".into(),
    }
}

/// The served project: its root, the identity a hello names and the name the
/// import filed it under.
struct Project {
    root: PathBuf,
    wire_root: WirePath,
    identity: ProjectId,
    name: String,
}

impl Project {
    fn read(given: &Path) -> Result<Self, StatusOnlyError> {
        const UNREADABLE: StatusOnlyError =
            StatusOnlyError::Refused("the project directory cannot be read");
        let root = given.canonicalize().map_err(|_| UNREADABLE)?;
        let state = root
            .join(".orchestry")
            .symlink_metadata()
            .map_err(|_| UNREADABLE)?;
        if !state.is_dir()
            || state.uid() != nix::unistd::geteuid().as_raw()
            || state.mode() & 0o022 != 0
        {
            return Err(StatusOnlyError::Refused(
                "the project's .orchestry must be your own directory, not writable by others",
            ));
        }
        Ok(Self {
            wire_root: WirePath::new(&root).map_err(|_| UNREADABLE)?,
            identity: ProjectId {
                dev: state.dev(),
                ino: state.ino(),
            },
            name: paths::default_name(&root)?,
            root,
        })
    }
}

/// The data directory, locked, once it is shown to be a fresh copy of the one
/// the import wrote: the files an import leaves exist, none is a link to another
/// directory's file, the import's record names another directory as the
/// original, and the database holds the original's bytes. The lock is taken
/// without writing and the returned guard has published nothing, so a refused
/// directory is left as it was. SQLite opens neither directory here.
/// `contended` runs between a refused lock and the read of the holder's record;
/// only a test gives it work.
fn claim_copy(
    options: &StatusOnlyOptions,
    project: &str,
    contended: impl FnOnce(),
) -> Result<(PathBuf, ImportGuard), StatusOnlyError> {
    const NOT_A_COPY: StatusOnlyError = StatusOnlyError::Refused(
        "the data directory holds no database and lock: name a copy of a completed import",
    );
    const LINKED: StatusOnlyError = StatusOnlyError::Refused(
        "a database file of the data directory is a link or not a regular file: make a real copy",
    );
    const ORIGINAL: StatusOnlyError = StatusOnlyError::Refused(
        "the data directory is the one the import wrote: name a copy of it",
    );
    const UNKNOWN: StatusOnlyError = StatusOnlyError::Refused(
        "no record names this project's original data directory: \
         start with the HOME or ORCH_DATA_HOME the import had",
    );
    const DIFFERS: StatusOnlyError = StatusOnlyError::Refused(
        "the database is not the recorded original's: name a fresh copy of it",
    );
    let given = std::path::absolute(&options.data_dir).map_err(|_| NOT_A_COPY)?;
    if !given.symlink_metadata().is_ok_and(|entry| entry.is_dir()) {
        return Err(NOT_A_COPY);
    }
    let data = given.canonicalize().map_err(|_| NOT_A_COPY)?;
    for (name, required) in [
        ("orch.db", true),
        ("orch.lock", true),
        ("orch.db-wal", false),
        ("orch.db-shm", false),
        ("orch.db-journal", false),
    ] {
        match data.join(name).symlink_metadata() {
            Ok(entry) if entry.is_file() && entry.nlink() == 1 => {}
            Ok(_) => return Err(LINKED),
            Err(error) if error.kind() == ErrorKind::NotFound && !required => {}
            Err(_) => return Err(NOT_A_COPY),
        }
    }
    let written = options
        .data_home
        .as_deref()
        .and_then(|home| paths::read_project_record(home, project).ok())
        .ok_or(UNKNOWN)?;
    if identity(&written).map_err(|_| UNKNOWN)? == identity(&data).map_err(|_| NOT_A_COPY)? {
        return Err(ORIGINAL);
    }
    let guard = match ImportGuard::acquire(&data) {
        Ok(guard) => guard,
        // The refusal stands even if the holder has gone since: taking the lock
        // to name it would write to a directory nothing has compared. A holder
        // may have folded the log into its database, so a held copy is not
        // compared.
        Err(held @ DataDirError::Held(_)) => {
            contended();
            return Err(holder_record(&data).map_or(held, DataDirError::Held).into());
        }
        Err(error) => return Err(error.into()),
    };
    // Compared under the lock. Two imports never write the same database: each
    // draws its own lineage. The index file is left out, as SQLite rebuilds it
    // from the log.
    for name in ["orch.db", "orch.db-wal"] {
        if !same_bytes(&data.join(name), &written.join(name)).map_err(|_| DIFFERS)? {
            return Err(DIFFERS);
        }
    }
    Ok((data, guard))
}

/// What the lock file of a held directory records, in the form
/// `DataDir::acquire` reports it. It only reads: nothing is made or locked.
fn holder_record(data: &Path) -> Option<String> {
    let lock = ConfinedDir::open(data)
        .and_then(|root| root.open_file("orch.lock", FileAccess::Untrusted))
        .ok()?;
    let mut record = String::new();
    lock.take(4097).read_to_string(&mut record).ok()?;
    Some(format!("{record:?}"))
}

/// Whether two files hold the same bytes, a missing one holding none. Anything
/// but a regular file is an error.
fn same_bytes(left: &Path, right: &Path) -> std::io::Result<bool> {
    fn database_file(path: &Path) -> std::io::Result<Option<(File, u64)>> {
        match path.symlink_metadata() {
            Ok(entry) if entry.is_file() => Ok(Some((File::open(path)?, entry.len()))),
            Ok(_) => Err(ErrorKind::InvalidData.into()),
            Err(error) if error.kind() == ErrorKind::NotFound => Ok(None),
            Err(error) => Err(error),
        }
    }
    let (left, right) = (database_file(left)?, database_file(right)?);
    let length = |file: &Option<(File, u64)>| file.as_ref().map_or(0, |(_, length)| *length);
    if length(&left) != length(&right) {
        return Ok(false);
    }
    let (Some((left, _)), Some((right, _))) = (left, right) else {
        return Ok(true);
    };
    let (mut left, mut right) = (FileReader::new(left), FileReader::new(right));
    loop {
        let (ours, theirs) = (left.fill_buf()?, right.fill_buf()?);
        let both = ours.len().min(theirs.len());
        if both == 0 {
            return Ok(ours.len() == theirs.len());
        }
        if ours[..both] != theirs[..both] {
            return Ok(false);
        }
        left.consume(both);
        right.consume(both);
    }
}

fn identity(path: &Path) -> std::io::Result<(u64, u64)> {
    let entry = path.symlink_metadata()?;
    Ok((entry.dev(), entry.ino()))
}

/// Refuse anything but a completed import of this project at this root. The
/// caller holds the directory's lock. SQLite reads the copy here and may keep
/// its index and log files beside the database. Returns the memory context the
/// storage opens with.
fn completed_import(project: &Project, data_path: &Path) -> Result<SqliteMemory, StatusOnlyError> {
    let memory = SqliteMemory::new(Budget::new(Default::default()))
        .map_err(|_| StatusOnlyError::Failed("cannot set the SQLite memory budget"))?;
    let found =
        read_completion_with_memory(data_path, &project.name, &memory).map_err(|error| {
            StatusOnlyError::Refused(match error {
                CompletionError::Schema => "the database is not of the schema this build ships",
                CompletionError::Memory(_) | CompletionError::InvalidSnapshot => {
                    "the import completion record cannot be read"
                }
            })
        })?;
    let Some((record, _)) = &found.completion else {
        return Err(StatusOnlyError::Refused(
            "the database holds no completed import of this project",
        ));
    };
    let root = std::fs::metadata(&project.root)
        .map_err(|_| StatusOnlyError::Refused("the project directory cannot be read"))?;
    if (record.project_dir_dev, record.project_dir_ino) != (root.dev(), root.ino()) {
        return Err(StatusOnlyError::Refused(
            "the project directory is not the one the import read",
        ));
    }
    drop(found);
    Ok(memory)
}

fn open(
    options: &StatusOnlyOptions,
    data: Arc<DataDir>,
    memory: SqliteMemory,
) -> Result<SqliteStorage, StatusOnlyError> {
    let synchronous = if options.full_sync {
        Synchronous::Full
    } else {
        Synchronous::Normal
    };
    SqliteStorage::open_with_memory(
        data,
        StorageOptions {
            synchronous,
            ..StorageOptions::default()
        },
        memory,
    )
    .map_err(|_| StatusOnlyError::Failed("cannot open the storage"))
}

/// The socket goes into a directory only this user can reach, under a name that
/// nothing holds yet: a leftover socket is the operator's to judge.
fn free_socket(given: &Path) -> Result<PathBuf, StatusOnlyError> {
    const PRIVATE: StatusOnlyError =
        StatusOnlyError::Refused("the socket's directory must be your own, with mode 0700");
    let socket = std::path::absolute(given).map_err(|_| PRIVATE)?;
    if socket.as_os_str().len() > MAX_SOCKET_PATH_BYTES {
        return Err(StatusOnlyError::Refused(
            "the socket path is longer than 100 bytes",
        ));
    }
    let parent = socket.parent().ok_or(PRIVATE)?;
    let directory = parent.symlink_metadata().map_err(|_| PRIVATE)?;
    if !directory.is_dir()
        || directory.uid() != nix::unistd::geteuid().as_raw()
        || directory.mode() & 0o077 != 0
    {
        return Err(PRIVATE);
    }
    match socket.symlink_metadata() {
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(socket),
        _ => Err(StatusOnlyError::Refused("the socket path already exists")),
    }
}

/// The listener and the identity of the socket it made.
fn bind(socket: &Path) -> Result<(UnixListener, (u64, u64)), StatusOnlyError> {
    const UNBOUND: StatusOnlyError = StatusOnlyError::Failed("cannot listen on the socket");
    let listener = UnixListener::bind(socket).map_err(|_| UNBOUND)?;
    std::fs::set_permissions(socket, std::fs::Permissions::from_mode(0o600))
        .map_err(|_| UNBOUND)?;
    let made = identity(socket).map_err(|_| UNBOUND)?;
    Ok((listener, made))
}

/// Remove the socket this process made. Anything else at its path, nothing
/// there, or an error leaves the path as it is and fails the stop.
fn remove_socket(socket: &Path, made: (u64, u64)) -> Result<(), StatusOnlyError> {
    if !identity(socket).is_ok_and(|now| now == made) {
        return Err(StatusOnlyError::Failed(
            "the socket this server made cannot be confirmed at its path; nothing there was removed",
        ));
    }
    std::fs::remove_file(socket)
        .map_err(|_| StatusOnlyError::Failed("cannot remove the socket; it was left as it is"))
}

struct Trial {
    euid: u32,
    project: Project,
    storage: SqliteStorage,
    /// Calls of the factory and reads of the status since the start.
    factory_calls: AtomicU64,
    status_reads: AtomicU64,
}

impl Trial {
    fn new(project: Project, storage: SqliteStorage) -> Self {
        Self {
            euid: nix::unistd::geteuid().as_raw(),
            project,
            storage,
            factory_calls: AtomicU64::new(0),
            status_reads: AtomicU64::new(0),
        }
    }

    /// One connection: the daemon's checks in the daemon's order, then at most
    /// one request. Returns how it ended, in words that carry nothing the peer
    /// sent.
    async fn connection<S>(&self, stream: S, peer: Peer) -> &'static str
    where
        S: AsyncRead + AsyncWrite + Unpin,
    {
        // The kernel's uid, before a byte is read or written.
        if peer.uid != Some(self.euid) {
            return "closed: peer user";
        }
        let (read, mut write) = tokio::io::split(stream);
        let mut reader = FrameReader::new(BufReader::new(read));
        let Ok(Ok(Some(line))) =
            tokio::time::timeout(HANDSHAKE_TIMEOUT, reader.read_line(MAX_HANDSHAKE_BYTES)).await
        else {
            return "closed: no hello";
        };
        let Ok(HelloFrame { hello }) = ndjson::decode::<HelloFrame>(&line) else {
            return "closed: not a hello";
        };
        if hello.project_id != self.project.identity {
            reject(
                &mut write,
                RejectCode::WrongProject,
                "this server serves a different project",
                Some(self.project.wire_root.clone()),
            )
            .await;
            return "refused: project";
        }
        if hello.intent != Intent::Session {
            reject(
                &mut write,
                RejectCode::StopFailed,
                "this trial server takes a status read only; stop it with Ctrl-C",
                None,
            )
            .await;
            return "refused: intent";
        }
        if hello.protocol != orch_proto::v3::PROTOCOL
            || hello.binary.as_str() != orch_proto::BINARY_VERSION
        {
            self.welcome(&mut write, false).await;
            return "refused: version";
        }
        let Ok(session) = hello.session_identity() else {
            reject(
                &mut write,
                RejectCode::HandshakeFailed,
                "session hello has an invalid caller or mode",
                None,
            )
            .await;
            return "refused: session";
        };
        if !self.welcome(&mut write, true).await {
            return "closed: peer gone";
        }
        let Ok(Ok(Some(line))) =
            tokio::time::timeout(HANDSHAKE_TIMEOUT, reader.read_line(MAX_FRAME_BYTES)).await
        else {
            return "closed: no request";
        };
        let Ok(frame) = DbStatusFrame::decode(&line) else {
            return "refused: request";
        };

        let connection = OpContext::new(session);
        // Bound once, after the checks above, and retired with the connection.
        let mut binding = DbStatusBinding::local_owner(&connection, &self.project.name);
        let request = connection.for_request(frame.id, OpClass::Read, None);
        let answer = self.answer(&binding, &request).await;
        binding.retire();
        reply(&mut write, frame.id, answer).await
    }

    async fn answer(
        &self,
        binding: &DbStatusBinding,
        request: &OpContext,
    ) -> Result<DbStatusResult, ErrorBody> {
        // The trial admits the declared command line alone. The matrix also
        // admits the dashboard, so the narrowing is made here, ahead of it.
        let declared = &request.session.caller;
        if declared.kind != CallerKind::Cli || declared.agent_id.is_some() {
            return Err(not_permitted());
        }
        binding
            .admit(&self.project.name, request, |authority| {
                self.factory_calls.fetch_add(1, Ordering::SeqCst);
                self.read(authority.caller.clone())
            })?
            .await
    }

    async fn read(&self, caller: Caller) -> Result<DbStatusResult, ErrorBody> {
        let status =
            db_status::execute(&self.storage, caller, Origin::Local, |caller| async move {
                self.status_reads.fetch_add(1, Ordering::SeqCst);
                let facts = self.storage.database_status(caller).await?;
                Ok(DatabaseFacts {
                    tasks: facts.tasks,
                    schema_version: facts.schema_version,
                    journal_mode: facts.journal_mode,
                    writer_sync: match facts.writer_sync {
                        Synchronous::Normal => SyncMode::Normal,
                        Synchronous::Full => SyncMode::Full,
                    },
                })
            })
            .await
            .map_err(|error| match error {
                DbStatusError::NotPermitted => not_permitted(),
                DbStatusError::Store(_) => unreadable(),
            })?;
        Ok(DbStatusResult {
            completeness: Completeness::Incomplete,
            tasks: status.tasks,
            schema_version: status.schema_version,
            journal_mode: JournalMode::new(status.journal_mode).map_err(|_| unreadable())?,
            writer_sync: match status.writer_sync {
                SyncMode::Normal => WireSync::Normal,
                SyncMode::Full => WireSync::Full,
            },
            wal_backlog_bytes: status.wal_backlog_bytes,
            oldest_read_ms: status
                .oldest_read
                .map(|age| u64::try_from(age.as_millis()).unwrap_or(u64::MAX)),
            missing: AllMissing,
        })
    }

    /// Whether the welcome was written.
    async fn welcome<W: AsyncWrite + Unpin>(&self, write: &mut W, compatible: bool) -> bool {
        let pid = std::process::id();
        let (Ok(binary), Ok(instance)) = (
            Id::new(orch_proto::BINARY_VERSION),
            Id::new(format!("trial-{pid}")),
        ) else {
            return false;
        };
        let welcome = HandshakeReply::welcome(Welcome {
            protocol: orch_proto::v3::PROTOCOL,
            binary,
            project_root: self.project.wire_root.clone(),
            project_id: self.project.identity,
            instance,
            pid,
            compatible,
            stop_state: None,
        });
        ndjson::write_frame(write, &welcome, MAX_HANDSHAKE_BYTES)
            .await
            .is_ok()
    }
}

async fn reject<W: AsyncWrite + Unpin>(
    write: &mut W,
    code: RejectCode,
    message: &str,
    project_root: Option<WirePath>,
) {
    let reject = HandshakeReply::reject(Reject {
        code,
        message: BoundedString::new(message).unwrap_or_default(),
        sessions: None,
        cap: None,
        project_root,
    });
    // The connection is closed either way.
    let _ = ndjson::write_frame(write, &reject, MAX_HANDSHAKE_BYTES).await;
}

async fn reply<W: AsyncWrite + Unpin>(
    write: &mut W,
    id: RequestId,
    answer: Result<DbStatusResult, ErrorBody>,
) -> &'static str {
    let (written, ended) = match answer
        .and_then(|report| serde_json::value::to_raw_value(&report).map_err(|_| unreadable()))
    {
        // A read commits nothing and no watermark is read for it.
        Ok(ok) => (
            tokio::time::timeout(
                WRITE_TIMEOUT,
                ndjson::write_frame(write, &OkFrame3::applied(id, ok, 0), MAX_FRAME_BYTES),
            )
            .await,
            "answered",
        ),
        Err(err) => (
            tokio::time::timeout(
                WRITE_TIMEOUT,
                ndjson::write_frame(write, &ErrFrame3 { id, err }, MAX_FRAME_BYTES),
            )
            .await,
            "refused: not permitted or unreadable",
        ),
    };
    let _ = write.shutdown().await;
    if matches!(written, Ok(Ok(()))) {
        ended
    } else {
        "closed: the reply was not written"
    }
}

fn not_permitted() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::NotPermitted,
        "database status is for the local command line only",
        Execution::NotExecuted,
    )
}

/// The store's own text can name a path, so it is not passed on.
fn unreadable() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        "the database status could not be read",
        Execution::NotExecuted,
    )
}

#[cfg(test)]
mod tests {
    use orch_proto::handshake::{Caller as WireCaller, Session, SessionMode};

    use super::*;

    /// A served project over an empty database of this build's schema.
    fn trial() -> (tempfile::TempDir, Trial) {
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        std::fs::set_permissions(
            root.path().join(".orchestry"),
            std::fs::Permissions::from_mode(0o700),
        )
        .unwrap();
        let project = Project::read(root.path()).unwrap();
        let data = DataDir::acquire(&root.path().join("data"), &holder()).unwrap();
        let storage = SqliteStorage::open_with_memory(
            Arc::new(data),
            StorageOptions::default(),
            SqliteMemory::new(Budget::new(Default::default())).unwrap(),
        )
        .unwrap();
        (root, Trial::new(project, storage))
    }

    fn session(kind: CallerKind) -> OpContext {
        OpContext::new(Session {
            caller: WireCaller {
                kind,
                agent_id: None,
                pid: None,
            },
            mode: SessionMode::Normal,
        })
    }

    fn counts(trial: &Trial) -> (u64, u64) {
        (
            trial.factory_calls.load(Ordering::SeqCst),
            trial.status_reads.load(Ordering::SeqCst),
        )
    }

    #[test]
    fn only_a_fresh_copy_of_the_recorded_original_is_claimed() {
        let root = tempfile::tempdir().unwrap();
        let base = root.path().canonicalize().unwrap();
        let write = |path: PathBuf, bytes: &[u8]| {
            std::fs::write(&path, bytes).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o600)).unwrap();
        };
        // A data directory as far as provenance reads one.
        let directory = |name: &str| {
            let path = base.join(name);
            std::fs::create_dir(&path).unwrap();
            std::fs::set_permissions(&path, std::fs::Permissions::from_mode(0o700)).unwrap();
            write(path.join("orch.db"), b"invented database");
            write(path.join("orch.lock"), b"");
            path
        };
        let (original, copy) = (directory("original"), directory("copy"));
        let home = base.join("home");
        let options = |data_dir: &Path, data_home: Option<&Path>| StatusOnlyOptions {
            project: base.clone(),
            data_dir: data_dir.into(),
            socket: base.join("status.sock"),
            data_home: data_home.map(Path::to_path_buf),
            full_sync: false,
        };
        // The refusal, or nothing when the directory is claimed and released.
        let refusal = |data_dir: &Path, data_home: Option<&Path>| {
            claim_copy(&options(data_dir, data_home), "invented", || {})
                .err()
                .map(|error| error.to_string())
                .unwrap_or_default()
        };
        let differs = |what: &str| {
            let refused = refusal(&copy, Some(&home));
            assert!(
                refused.contains("name a fresh copy of it"),
                "{what}: {refused}"
            );
        };
        let lock_of = |data: &Path| std::fs::read(data.join("orch.lock")).unwrap();

        // No record, or no data home to look in: the original is unknown.
        for data_home in [Some(home.as_path()), None] {
            let refused = refusal(&copy, data_home);
            assert!(refused.contains("start with the HOME"), "{refused}");
        }
        paths::write_project_record(&home, "invented", &original).unwrap();
        let refused = refusal(&original, Some(&home));
        assert!(refused.contains("name a copy of it"), "{refused}");

        write(copy.join("orch.db"), b"invented Database");
        differs("another database of the same length");
        assert!(lock_of(&copy).is_empty(), "a refused directory was written");
        write(copy.join("orch.db"), b"invented database");
        assert_eq!(refusal(&copy, Some(&home)), "");
        // A claim alone publishes no holder record and lays nothing out.
        assert!(lock_of(&copy).is_empty());
        assert!(!copy.join("blobs").exists());

        // An empty log holds what no log holds.
        write(copy.join("orch.db-wal"), b"");
        assert_eq!(refusal(&copy, Some(&home)), "");
        write(copy.join("orch.db-wal"), b"frame");
        differs("a log the original does not have");
        std::fs::remove_file(copy.join("orch.db-wal")).unwrap();
        write(original.join("orch.db-wal"), b"frame");
        differs("the original's log left out");
        std::fs::remove_file(original.join("orch.db-wal")).unwrap();

        // A held copy names its holder, whatever it has done to its database.
        // First the holder stays, then it lets go between the refused lock and
        // the read of its record: the refusal is the same and nothing is written.
        let mut other = holder();
        other.executable = "invented holder".into();
        let mut held = Some(DataDir::acquire(&copy, &other).unwrap());
        write(copy.join("orch.db"), b"written by its holder");
        // One part of the layout is taken out, so that laying it out again shows.
        std::fs::remove_dir(copy.join("repos")).unwrap();
        let record = lock_of(&copy);
        for release in [false, true] {
            let refused = claim_copy(&options(&copy, Some(&home)), "invented", || {
                if release {
                    drop(held.take());
                }
            })
            .unwrap_err();
            assert_eq!(refused.exit_code(), 4, "{release}: {refused}");
            let refused = refused.to_string();
            assert!(refused.contains("data directory held by"), "{refused}");
            assert!(refused.contains("invented holder"), "{refused}");
            assert_eq!(lock_of(&copy), record, "{release}");
            assert!(!copy.join("repos").exists(), "{release}");
        }
        assert!(held.is_none());
        drop(ImportGuard::acquire(&copy).expect("the holder let go"));

        assert_eq!(
            std::fs::read(original.join("orch.db")).unwrap(),
            b"invented database"
        );
        assert!(lock_of(&original).is_empty());
        assert!(!original.join("blobs").exists());
    }

    #[test]
    fn a_socket_that_cannot_be_confirmed_or_removed_stays_and_fails_the_stop() {
        let root = tempfile::tempdir().unwrap();
        let chmod = |mode| {
            std::fs::set_permissions(root.path(), std::fs::Permissions::from_mode(mode)).unwrap();
        };
        // Any file serves: a removal looks at nothing but the identity.
        let (socket, moved) = (root.path().join("status.sock"), root.path().join("moved"));
        std::fs::write(&socket, b"ours").unwrap();
        let made = identity(&socket).unwrap();
        let refused = || remove_socket(&socket, made).unwrap_err().to_string();

        std::fs::rename(&socket, &moved).unwrap();
        assert!(refused().contains("cannot be confirmed"), "nothing there");
        std::fs::write(&socket, b"another").unwrap();
        assert!(refused().contains("cannot be confirmed"), "another file");
        assert_eq!(std::fs::read(&socket).unwrap(), b"another");
        std::fs::rename(&moved, &socket).unwrap();

        // Root removes from any directory.
        if !nix::unistd::geteuid().is_root() {
            chmod(0o500);
            let refused = refused();
            chmod(0o700);
            assert!(refused.contains("cannot remove"), "{refused}");
            assert!(socket.exists());
        }
        remove_socket(&socket, made).unwrap();
        assert!(!socket.exists());
    }

    #[tokio::test]
    async fn a_peer_of_another_or_unknown_user_gets_no_byte() {
        let (_root, trial) = trial();
        for uid in [None, Some(trial.euid.wrapping_add(1))] {
            let (server, mut client) = tokio::io::duplex(4096);
            let ended = trial.connection(server, Peer { uid, pid: None }).await;
            assert_eq!(ended, "closed: peer user", "{uid:?}");
            let mut received = Vec::new();
            tokio::io::AsyncReadExt::read_to_end(&mut client, &mut received)
                .await
                .unwrap();
            assert!(received.is_empty(), "{uid:?}");
        }
        assert_eq!(counts(&trial), (0, 0));
        trial.storage.close().await.unwrap();
    }

    #[tokio::test]
    async fn only_the_command_line_of_this_connection_and_project_is_read() {
        let (_root, trial) = trial();
        let cli = session(CallerKind::Cli);
        let other_project = DbStatusBinding::local_owner(&cli, "other");
        let other_connection =
            DbStatusBinding::local_owner(&session(CallerKind::Cli), &trial.project.name);
        let mut retired = DbStatusBinding::local_owner(&cli, &trial.project.name);
        retired.retire();
        for (what, binding) in [
            ("another project", other_project),
            ("another connection", other_connection),
            ("retired", retired),
        ] {
            let refused = trial.answer(&binding, &cli).await.unwrap_err();
            assert_eq!(refused.code, ErrorCode::NotPermitted, "{what}");
        }
        for kind in [
            CallerKind::Tui,
            CallerKind::Web,
            CallerKind::Mcp,
            CallerKind::Agent,
        ] {
            let connection = session(kind);
            let binding = DbStatusBinding::local_owner(&connection, &trial.project.name);
            let refused = trial.answer(&binding, &connection).await.unwrap_err();
            assert_eq!(refused.code, ErrorCode::NotPermitted, "{kind:?}");
        }
        assert_eq!(counts(&trial), (0, 0));

        let binding = DbStatusBinding::local_owner(&cli, &trial.project.name);
        let report = trial.answer(&binding, &cli).await.unwrap();
        assert_eq!(report.tasks, 0);
        assert_eq!(report.completeness, Completeness::Incomplete);
        assert_eq!(counts(&trial), (1, 1));
        trial.storage.close().await.unwrap();
    }
}
