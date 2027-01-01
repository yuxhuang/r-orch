//! Switched-off T23 `orch db vacuum` (R79): the offline rebuild and its owner
//! façade. No command is registered and nothing calls the façade yet.
//!
//! The rebuild is `VACUUM INTO` a staged file in the data directory, checked and
//! then renamed onto `orch.db`. A plain `VACUUM` writes a temporary copy and a
//! log of the database's size each, so the database's size above the floor (spec,
//! "`orch db` commands") would not bound it.
//!
//! The lock of the stopped directory is held from the first step to the return.
//! A stop before the rename leaves the database as it was and the staged file,
//! which the next vacuum removes. From the rename on the database is the whole
//! rebuild.
use super::{
    ConnectionRole, SqliteError, Synchronous,
    connection::verify::{IntegrityMode, check_integrity},
    migrations::DiskSpace,
    open_connection,
};
use crate::data_dir::{
    DataDir, DataDirError, Holder,
    backup::restore::manifest::admission::floor,
    confined::{ConfinedDir, ConfinedError, FileAccess},
    paths,
    stopped::{Database, StoppedGuard},
};
use nix::{errno::Errno, fcntl::AtFlags, sys::stat::fstatat};
use rusqlite::{Connection, OpenFlags};
use std::{
    io::{self, Read},
    path::{Path, PathBuf},
};

#[cfg(test)]
mod tests;

/// The staged rebuild in the data directory, and what SQLite may put beside it.
const STAGED: &str = "orch.db.vacuum";
const STAGED_NAMES: [&str; 4] = [
    STAGED,
    "orch.db.vacuum-journal",
    "orch.db.vacuum-wal",
    "orch.db.vacuum-shm",
];
/// Gone once the last connection is closed. A log that stays would be replayed
/// onto whatever file has the database's name.
const SIDECARS: [&str; 6] = [
    "orch.db-wal",
    "orch.db-shm",
    "orch.db-journal",
    "orch.db.vacuum-journal",
    "orch.db.vacuum-wal",
    "orch.db.vacuum-shm",
];
const IN_USE: &str = "the database is open elsewhere";

#[derive(Debug, thiserror::Error)]
pub(super) enum VacuumError {
    /// Another holder, an unfinished restore or an unfit data directory.
    #[error(transparent)]
    Custody(#[from] DataDirError),
    #[error(
        "quota_exceeded: vacuum refused: not enough free space: available {available}, \
         required {required}"
    )]
    Space { available: u64, required: u64 },
    #[error(transparent)]
    Rebuild(#[from] SqliteError),
}

/// Each effect on the disk passes this before it happens.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Step {
    /// Write the staged rebuild.
    Copy,
    /// Read the staged rebuild back.
    Verify,
    /// Rename it onto the database.
    Publish,
    /// Sync the data directory.
    Sync,
}

type Gate<'a> = &'a mut dyn FnMut(Step) -> io::Result<()>;

/// Where one offline vacuum runs. The caller has refused an agent context
/// before this.
pub struct Place<'a> {
    /// The canonical project directory.
    pub project: &'a Path,
    pub data_home: &'a Path,
    /// `ORCH_DATA_DIR`, when set. It chooses the folder and nothing else.
    pub data_dir: Option<&'a Path>,
    pub holder: &'a Holder,
}

impl Place<'_> {
    /// The data directory of the id in the project's pointer file.
    fn resolve(&self) -> Result<PathBuf, Refusal> {
        let mut bytes = Vec::new();
        ConfinedDir::open(self.project)
            .and_then(|project| project.open_file(".orch-project", FileAccess::Untrusted))
            .map_err(DataDirError::from)?
            .take(65)
            .read_to_end(&mut bytes)
            .map_err(DataDirError::from)?;
        let id = std::str::from_utf8(&bytes)
            .ok()
            .and_then(|text| text.strip_suffix('\n'))
            .ok_or(Cause::Pointer)?;
        paths::validate_project_id(id)?;
        Ok(paths::resolve(self.data_dir, self.data_home, id)?)
    }
}

/// Why a vacuum did not complete: its text and its exit status.
#[derive(Debug, thiserror::Error)]
#[error(transparent)]
pub struct Refusal(#[from] Cause);

#[derive(Debug, thiserror::Error)]
enum Cause {
    #[error(transparent)]
    Location(#[from] DataDirError),
    #[error("vacuum refused: the project's pointer file holds no project id")]
    Pointer,
    #[error(transparent)]
    Vacuum(#[from] VacuumError),
}

impl From<DataDirError> for Refusal {
    fn from(error: DataDirError) -> Self {
        Self(error.into())
    }
}

impl Refusal {
    /// A held directory keeps the lock's status. A refusal without a status of
    /// its own is 1.
    pub fn exit_code(&self) -> i32 {
        match &self.0 {
            Cause::Location(error) | Cause::Vacuum(VacuumError::Custody(error)) => {
                error.exit_code()
            }
            Cause::Pointer | Cause::Vacuum(_) => 1,
        }
    }

    /// The protocol's `quota_exceeded`: the free space was measured and is too
    /// small. Nothing was changed but what a stopped vacuum had left.
    pub fn quota_exceeded(&self) -> bool {
        matches!(self.0, Cause::Vacuum(VacuumError::Space { .. }))
    }
}

/// R79 under AP7, in one process with no daemon: rebuild the database of the
/// project's stopped data directory. It creates no directory and no database,
/// and refuses while anything else holds the directory or a restore is
/// unfinished.
pub fn offline(at: &Place<'_>) -> Result<(), Refusal> {
    offline_at(at, DiskSpace::read, &mut |_| Ok(()))
}

fn offline_at(
    at: &Place<'_>,
    space: impl FnOnce(&DataDir) -> super::Result<DiskSpace>,
    gate: Gate<'_>,
) -> Result<(), Refusal> {
    Ok(vacuum_at(&at.resolve()?, at.holder, space, gate).map_err(Cause::from)?)
}

fn vacuum_at(
    path: &Path,
    holder: &Holder,
    space: impl FnOnce(&DataDir) -> super::Result<DiskSpace>,
    gate: Gate<'_>,
) -> Result<(), VacuumError> {
    let data = StoppedGuard::acquire(path)?.admit(holder, Database::Required)?;
    let root = data.root();
    // Before the space is measured: a stopped attempt's file occupies it.
    remove_staged(root)?;
    let size = database_bytes(root)?;
    admit_space(space(&data)?, size)?;
    let result = rebuild(&data, gate);
    if result.is_err() {
        // Best effort: the next vacuum removes what this leaves.
        let _ = remove_staged(root);
    }
    Ok(result?)
}

/// The database's size as it lies: the file, and what its log or journal can
/// still add to it. Read by name, so a refusal opens no connection and folds no
/// log.
fn database_bytes(root: &ConfinedDir) -> super::Result<u64> {
    let mut total = 0u64;
    for name in ["orch.db", "orch.db-wal", "orch.db-journal"] {
        let length = match fstatat(root, name, AtFlags::AT_SYMLINK_NOFOLLOW) {
            Ok(stat) => u64::try_from(stat.st_size)
                .map_err(|_| refused("the database's size is unknown"))?,
            Err(Errno::ENOENT) => 0,
            Err(error) => return Err(io::Error::from(error).into()),
        };
        // SQLite would make a new database of an empty file.
        if name == "orch.db" && length == 0 {
            return Err(refused("the database is empty"));
        }
        total = total
            .checked_add(length)
            .ok_or_else(|| refused("the database's size is unknown"))?;
    }
    Ok(total)
}

/// The database's size must be free above the floor of B11.
fn admit_space(space: DiskSpace, database: u64) -> Result<(), VacuumError> {
    if space.total == 0 {
        return Err(refused("the free space is unknown").into());
    }
    match floor(space.total).checked_add(database) {
        Some(required) if space.available >= required => Ok(()),
        required => Err(VacuumError::Space {
            available: space.available,
            required: required.unwrap_or(u64::MAX),
        }),
    }
}

fn rebuild(data: &DataDir, gate: Gate<'_>) -> super::Result<()> {
    let root = data.root();
    let path = data.database_path().with_file_name(STAGED);
    let path = path
        .to_str()
        .ok_or_else(|| refused("the data directory's path is not UTF-8"))?;
    {
        let mut live = open_connection(data, ConnectionRole::Writer, Synchronous::Full)?;
        // The log goes into the file first: the space that was admitted holds
        // the rebuild, not the rebuild beside a log.
        let busy: i64 = live.query_row("PRAGMA wal_checkpoint(TRUNCATE)", [], |row| row.get(0))?;
        if busy != 0 {
            return Err(refused(IN_USE));
        }
        // A rebuild can drop what a damaged tree no longer reaches.
        let snapshot = live.transaction()?;
        healthy(&snapshot)?;
        drop(snapshot);
        gate(Step::Copy)?;
        root.create_file(STAGED)?;
        live.execute("VACUUM INTO ?1", [path])?;
    }
    gate(Step::Verify)?;
    verify_staged(path)?;
    let names = root.list()?;
    if names
        .iter()
        .any(|name| SIDECARS.iter().any(|sidecar| name == sidecar))
    {
        return Err(refused(IN_USE));
    }
    gate(Step::Publish)?;
    root.open_file(STAGED, FileAccess::Read)?.sync_all()?;
    root.rename(STAGED, root, "orch.db")?;
    gate(Step::Sync)?;
    Ok(root.sync()?)
}

fn verify_staged(path: &str) -> super::Result<()> {
    let mut staged = Connection::open_with_flags(
        path,
        OpenFlags::SQLITE_OPEN_READ_WRITE | OpenFlags::SQLITE_OPEN_NOFOLLOW,
    )?;
    let snapshot = staged.transaction()?;
    healthy(&snapshot)?;
    drop(snapshot);
    // `VACUUM INTO` writes a rollback journal database, and a reader cannot
    // switch it back.
    let mode: String = staged.query_row("PRAGMA journal_mode=WAL", [], |row| row.get(0))?;
    if mode != "wal" {
        return Err(refused("the rebuild does not take the write-ahead log"));
    }
    staged.close().map_err(|(_, error)| error)?;
    Ok(())
}

/// The integrity and the references, on a connection that can write: a read-only
/// one does not check constraints.
fn healthy(snapshot: &Connection) -> super::Result<()> {
    check_integrity(snapshot, IntegrityMode::Full)
        .map_err(|failure| refused(format!("integrity_check failed: {failure:?}")))?;
    if snapshot.prepare("PRAGMA foreign_key_check")?.exists([])? {
        return Err(refused("the database fails foreign_key_check"));
    }
    Ok(())
}

fn remove_staged(root: &ConfinedDir) -> super::Result<()> {
    for name in STAGED_NAMES {
        match root.remove_file(name) {
            Ok(()) => {}
            Err(ConfinedError::Io(error)) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error.into()),
        }
    }
    Ok(())
}

fn refused(message: impl Into<String>) -> SqliteError {
    io::Error::other(format!("vacuum refused: {}", message.into())).into()
}
