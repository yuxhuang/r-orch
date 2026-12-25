//! The database-wide facts of `orch db status` (R72), for the owner alone.
//! Inactive: nothing in the product calls it.

use super::{view::DatabaseFacts, *};

/// What one status read found. It is not one state of the database: the count,
/// the schema version and the journal mode come from one pinned snapshot, and the
/// writer's mode is what SQLite confirmed when the writer opened.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseStatus {
    /// Tasks of the caller's project. Their details are not read, so damage there
    /// is not found here.
    pub tasks: u64,
    /// The persisted number of the last applied migration (R21).
    pub schema_version: u32,
    /// The journal mode, as SQLite names it.
    pub journal_mode: String,
    /// The writer's `synchronous`, confirmed at open. It is no health check.
    pub writer_sync: Synchronous,
}

impl SqliteStorage {
    /// Reads the status from one snapshot. Anyone but the owner is refused before
    /// it opens, and a query that fails returns no part of the status.
    pub async fn database_status(&self, caller: Caller) -> store::Result<DatabaseStatus> {
        outbound::owner(&caller)?;
        let snapshot = self.snapshot(caller).await?;
        read(&snapshot, self.owner.sync).await
    }
}

/// The facts of a pinned snapshot. It is given no storage, so it opens no other.
pub(super) async fn read(
    snapshot: &Snapshot,
    writer_sync: Synchronous,
) -> store::Result<DatabaseStatus> {
    // The count refuses a project with an unfinished import, so it comes first.
    let tasks = snapshot.task_count().await?;
    let DatabaseFacts {
        schema_version,
        journal_mode,
    } = snapshot.database_facts().await?;
    Ok(DatabaseStatus {
        tasks,
        schema_version,
        journal_mode,
        writer_sync,
    })
}
