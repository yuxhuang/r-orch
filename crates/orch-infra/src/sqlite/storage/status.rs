//! The facts of `orch db status` (R72) that the database holds, for the owner
//! alone. Inactive: nothing in the product calls it.

use orch_core::store::expiry::ExpiryJob;

use super::{view::DatabaseFacts, *};
use crate::import::completion::{ImportComplete, LegacyFile};

mod records;
#[cfg(test)]
mod tests;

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

/// The status with the records R72 asks for, all from the snapshot of the
/// status. The path, the sizes, the free space and its floor and the changes to
/// legacy files are facts of the file system, not of the database.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DatabaseRecords {
    pub status: DatabaseStatus,
    /// The stored generation. Only a restore writes one, so `None` is a database
    /// no restore has written, not a generation of zero.
    pub generation: Option<String>,
    /// Rows of each table with a project, those of the caller's project.
    pub project_rows: Vec<(&'static str, u64)>,
    /// Rows of each table without a project, and the rows of no project in the
    /// tables that keep both.
    pub daemon_rows: Vec<(&'static str, u64)>,
    /// The last stored step of the lease expiry job in the caller's project.
    /// `None` is no stored step: either the job has stored none, or the database
    /// cannot store one and `unrecorded_jobs` names it.
    pub lease_expiry: Option<LeaseExpiry>,
    /// The maintenance jobs whose runs the database cannot store.
    pub unrecorded_jobs: &'static [&'static str],
    /// The completed import of the caller's project, with the manifest of each
    /// source file.
    pub import: Option<(ImportComplete, Vec<LegacyFile>)>,
}

/// A stored expiry step, which is not proof that its pass ended.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaseExpiry {
    pub job: ExpiryJob,
    /// False for a step stored under an earlier restore lineage.
    pub current_lineage: bool,
}

impl SqliteStorage {
    /// Reads the status from one snapshot. Anyone but the owner is refused before
    /// it opens, and a query that fails returns no part of the status.
    pub async fn database_status(&self, caller: Caller) -> store::Result<DatabaseStatus> {
        outbound::owner(&caller)?;
        let snapshot = self.snapshot(caller).await?;
        read(&snapshot, self.owner.sync).await
    }

    /// The status and the stored records, under the same rules as the status.
    /// It counts every row of each table, so it takes longer as they grow.
    pub async fn database_records(&self, caller: Caller) -> store::Result<DatabaseRecords> {
        outbound::owner(&caller)?;
        let snapshot = self.snapshot(caller).await?;
        read_records(&snapshot, self.owner.sync).await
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

/// [`read`] and the records of the same snapshot.
async fn read_records(
    snapshot: &Snapshot,
    writer_sync: Synchronous,
) -> store::Result<DatabaseRecords> {
    let status = read(snapshot, writer_sync).await?;
    snapshot
        .call(move |view| {
            let project = &view.caller.project;
            let stores_jobs = records::stores_jobs(view.tx)?;
            Ok(DatabaseRecords {
                status,
                generation: records::generation(view.tx)?,
                project_rows: records::project_rows(view.tx, project, stores_jobs)?,
                daemon_rows: records::daemon_rows(view.tx)?,
                lease_expiry: match stores_jobs {
                    true => records::lease_expiry(view.tx, project)?,
                    false => None,
                },
                unrecorded_jobs: records::unrecorded_jobs(stores_jobs),
                import: records::import(view.tx, project)?,
            })
        })
        .await
}
