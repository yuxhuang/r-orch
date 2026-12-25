//! Inactive `db.status` read (R72) for a future protocol 3 handler.
//!
//! It reports only what the log port and the storage's own status read back,
//! names the rest in [`MISSING`] so that an absent field is never read as zero or
//! healthy, and serves the local owner alone (R54). The caller hands in the
//! storage read, not its result, so that nothing is read for a refused caller.

mod combined;

use std::future::Future;
use std::time::Duration;

pub use combined::{Facts, Outcome, Report, Unchecked, Verification, execute_verified};
use orch_core::store::wal::{WalBacklog, WalStore};
use orch_core::store::{self, Caller, Principal, StoreError};

/// Where a request came from, as the dispatcher established it for the session.
/// It is never taken from the request.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Origin {
    /// The owner's own client on the local socket.
    Local,
    /// An MCP session, in any mode.
    Mcp,
    /// A client running in agent context.
    Agent,
    /// Anything that did not arrive over the local socket.
    Remote,
}

/// An R72 field, or one R121 and R126 add to it, that is not reported yet.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Missing {
    DatabasePath,
    /// Database, blob and log file lengths.
    Sizes,
    Generation,
    FreeSpaceAndFloor,
    /// Every table but tasks: the other lists decode each row to count it.
    OtherRowCounts,
    /// The last run of each job. The expiry job's table is not migrated yet.
    MaintenanceJobRuns,
    ImportRecord,
    /// The comparison of the import record with the 1.0 files (R121).
    LegacyChanges,
}

/// Every field this handler leaves out.
pub const MISSING: &[Missing] = &[
    Missing::DatabasePath,
    Missing::Sizes,
    Missing::Generation,
    Missing::FreeSpaceAndFloor,
    Missing::OtherRowCounts,
    Missing::MaintenanceJobRuns,
    Missing::ImportRecord,
    Missing::LegacyChanges,
];

/// The `synchronous` of the writer's connection.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum SyncMode {
    Normal,
    Full,
}

/// What a storage reads for the status, in the engine's own terms: the caller of
/// [`execute`] converts them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseFacts {
    /// Tasks of the caller's project.
    pub tasks: u64,
    /// The persisted number of the last applied migration (R21).
    pub schema_version: u32,
    /// The journal mode, as the database names it.
    pub journal_mode: String,
    /// The writer's mode, confirmed when it opened.
    pub writer_sync: SyncMode,
}

/// Counts, times and the database's own settings: no stored id, text or path.
/// The fields are not one state of the database, and none of them says that it is
/// healthy.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DbStatus {
    /// Tasks of the caller's project. Their details are not read, so damage there
    /// is for a verification to find.
    pub tasks: u64,
    /// The persisted number of the last applied migration (R21).
    pub schema_version: u32,
    /// The journal mode, as the database names it.
    pub journal_mode: String,
    /// The writer's mode, confirmed when it opened.
    pub writer_sync: SyncMode,
    /// Frames of the log not yet copied, in bytes (R126); not a file length.
    pub wal_backlog_bytes: Option<u64>,
    /// Age of the oldest read open before this one (R127).
    pub oldest_read: Option<Duration>,
    pub missing: &'static [Missing],
}

#[derive(Debug, thiserror::Error)]
pub enum DbStatusError {
    #[error("database status is for the local owner only")]
    NotPermitted,
    #[error(transparent)]
    Store(#[from] StoreError),
}

/// R54: the local owner alone, decided before anything is read.
fn permit(caller: &Caller, origin: Origin) -> Result<(), DbStatusError> {
    if origin != Origin::Local || !matches!(caller.principal, Principal::Owner { .. }) {
        return Err(DbStatusError::NotPermitted);
    }
    Ok(())
}

/// Reads the status of the caller's project through `read`, which is not called
/// for a refused caller. The log facts are the process's own, not the storage's,
/// and are sampled before `read` so that its snapshot is not reported as the
/// oldest.
pub async fn execute<F>(
    wal: &dyn WalStore,
    caller: Caller,
    origin: Origin,
    read: impl FnOnce(Caller) -> F,
) -> Result<DbStatus, DbStatusError>
where
    F: Future<Output = store::Result<DatabaseFacts>>,
{
    permit(&caller, origin)?;
    let log = wal.wal_backlog(caller.clone())?;
    let facts = read(caller).await?;
    Ok(combine(log, facts))
}

fn combine(log: WalBacklog, facts: DatabaseFacts) -> DbStatus {
    DbStatus {
        tasks: facts.tasks,
        schema_version: facts.schema_version,
        journal_mode: facts.journal_mode,
        writer_sync: facts.writer_sync,
        wal_backlog_bytes: log.bytes,
        oldest_read: log.oldest_read,
        missing: MISSING,
    }
}
