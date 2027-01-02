//! The facts of `orch db status` (R72) that the database holds, for the owner
//! alone. Inactive: nothing in the product calls it.

use std::time::Instant;

use orch_core::store::expiry::ExpiryJob;
use tokio_util::sync::CancellationToken;

use super::{view::DatabaseFacts, *};
use crate::import::completion::{ImportComplete, LegacyFile};
use crate::sqlite::{
    connection::verify::IntegrityMode,
    verify::{self, Report as VerifyReport},
};

mod records;
pub(super) use records::import as import_record;
#[cfg(test)]
mod tests;

/// The record whose stored representation could not be decoded.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum DamagedStatusRecord {
    #[error("damaged generation")]
    Generation,
    #[error("damaged import record")]
    Import,
    #[error("damaged lease expiry record")]
    LeaseExpiry,
    #[error("damaged lease lineage")]
    LeaseLineage,
}

impl DamagedStatusRecord {
    /// Recover the fixed record name from a storage error.
    pub fn from_store_error(error: &StoreError) -> Option<Self> {
        let StoreError::Backend(orch_core::Error::Io { source, .. }) = error else {
            return None;
        };
        source.get_ref()?.downcast_ref::<Self>().copied()
    }

    fn into_sqlite(self) -> SqliteError {
        SqliteError::Store(StoreError::Backend(orch_core::Error::Io {
            context: self.to_string(),
            path: None,
            source: std::io::Error::other(self),
        }))
    }
}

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
    /// The stored copy generation, initialized at start and rotated by restore.
    /// `None` means no copy generation is recorded in the database.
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

/// What a test arms between the walk and the first status query. It is given
/// the cancellation of its own call and nothing of the storage.
#[cfg(any(test, feature = "test-support"))]
pub(super) type FactsHook = Box<dyn FnOnce(&CancellationToken) + Send>;

/// The bounds of one [`SqliteStorage::verified_status`].
#[derive(Debug, Clone, Copy)]
pub struct VerifyOptions {
    /// `quick_check` in place of `integrity_check`.
    pub quick: bool,
    /// Check the names, sizes and hashes of the blob store.
    pub blobs: bool,
    /// Ends the walk and the status read alike.
    pub deadline: Instant,
    /// The most rows or names each walk reads. It does not bound the status
    /// counts, which the deadline does.
    pub rows_per_walk: u64,
}

/// A verification and the status records of the same transaction.
#[derive(Debug)]
pub struct VerifiedStatus {
    pub verification: VerifyReport,
    pub facts: VerifiedFacts,
}

/// The status part of [`VerifiedStatus`].
#[derive(Debug)]
pub enum VerifiedFacts {
    NotRead,
    Read(Box<DatabaseRecords>),
    Failed(StoreError),
}

impl SqliteStorage {
    /// Read lengths from this database's held data directory. The blocking
    /// caller supplies the clock and Stop signal and holds no reader or writer.
    #[cfg(target_os = "linux")]
    pub fn status_file_sizes(
        &self,
        deadline: Instant,
        now: &dyn Fn() -> Instant,
        stopped: &dyn Fn() -> bool,
    ) -> store::Result<(
        std::path::PathBuf,
        std::result::Result<StatusSizes, StatusFilesStopped>,
    )> {
        let data = self
            .owner
            .data
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
            .ok_or_else(|| backend("SQLite storage is closed"))?;
        let control = super::file_facts::Control {
            deadline,
            now,
            stopped,
        };
        let sizes = super::file_facts::collect_sizes(&data, 1_000_000, &control);
        Ok((data.database_path(), sizes))
    }

    /// Test support: the next [`Self::verified_status`] that gets as far as its
    /// facts runs `hook` first, on the pinned transaction's thread, after the
    /// walk and before the first status query. Its own transaction stays open
    /// while `hook` runs, and writers are free to commit. A hook that was not
    /// reached stays armed. Another crate reaches this through the `test-support`
    /// feature in its dev-dependencies; product builds do not have it.
    #[cfg(any(test, feature = "test-support"))]
    pub fn before_next_verified_facts(&self, hook: impl FnOnce() + Send + 'static) {
        self.before_next_verified_facts_cancellable(move |_| hook());
    }

    /// As [`Self::before_next_verified_facts`], with the walk's cancellation.
    #[cfg(any(test, feature = "test-support"))]
    pub fn before_next_verified_facts_cancellable(
        &self,
        hook: impl FnOnce(&CancellationToken) + Send + 'static,
    ) {
        *self
            .owner
            .before_facts
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = Some(Box::new(hook));
    }

    /// Verifies the database (R73) and reads the records of
    /// [`Self::database_records`] on the same transaction, so both describe one
    /// state. Inactive: nothing in the product calls it, and the serving layer
    /// still has to check the owner's session before it does.
    ///
    /// The caller has to be the owner and `caller.project` the project that the
    /// daemon serves, `admitted_project`; anyone else gets `Unrepresentable`
    /// before the database is reached. An `Ok` is not a healthy database:
    /// - [`VerifyReport::pending`] names every check that did not finish, and a
    ///   report with one is not clean.
    /// - The status is [`VerifiedFacts::NotRead`] after damage, a fatal result or
    ///   a pin lost during the walk, and [`VerifiedFacts::Failed`] when it could
    ///   not be read or the pin did not outlast its last query. Neither discards
    ///   what the walk found. A walk that ended at a limit keeps the status.
    ///
    /// Each call opens its own CHECK-capable connection and blocks a thread, and
    /// nothing here limits how many run at once. `options.deadline` ends the walk
    /// and the status read, not a lock wait of opening the connection. A
    /// checkpoint can expire the pin as it can any read. Closing the storage or
    /// dropping the future cancels the call, and `close` does not wait for it, so
    /// the data directory stays held until it has ended.
    pub async fn verified_status(
        &self,
        caller: Caller,
        admitted_project: &str,
        options: VerifyOptions,
    ) -> store::Result<VerifiedStatus> {
        self.verified_status_cancellable(caller, admitted_project, options, std::future::pending())
            .await
    }

    /// The combined verification with cancellation from its runtime owner.
    /// A cancellation interrupts the walk and still waits for the worker, so
    /// the connection and directory stay owned until the report has settled.
    pub async fn verified_status_cancellable(
        &self,
        caller: Caller,
        admitted_project: &str,
        options: VerifyOptions,
        cancelled: impl Future<Output = ()> + Send,
    ) -> store::Result<VerifiedStatus> {
        outbound::owner(&caller)?;
        if caller.project != admitted_project {
            return Err(StoreError::Unrepresentable);
        }
        port(self.owner.shared.readable())?;
        let owner = self.owner.clone();
        let admitted = admitted_project.to_owned();
        let cancel = owner.shared.closing.child_token();
        let _abandoned = cancel.clone().drop_guard();
        let worker = {
            let cancel = cancel.clone();
            async move {
                tokio::task::spawn_blocking(move || {
                    on_one_pin(&owner, &caller, &admitted, options, cancel)
                })
                .await
            }
        };
        tokio::pin!(worker);
        let result = tokio::select! {
            biased;
            () = cancelled => {
                cancel.cancel();
                worker.await
            }
            result = &mut worker => result,
        };
        result.map_err(|_| backend("SQLite verification worker failed"))?
    }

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
        let sync = self.owner.sync;
        self.read_settled(caller, move |view| records_of(view, sync))
            .await
    }

    /// The startup check reads the records and whether a completed import lacks
    /// its project directory on one pin. Status can still inspect such a database.
    pub async fn database_records_for_start(
        &self,
        caller: Caller,
    ) -> store::Result<(DatabaseRecords, bool)> {
        outbound::owner(&caller)?;
        let snapshot = self.snapshot(caller).await?;
        let writer_sync = self.owner.sync;
        snapshot
            .call(move |view| {
                let records = records_of(view, writer_sync)?;
                let missing_directory =
                    records.import.is_some() && !records::has_project_directory(view.tx)?;
                Ok((records, missing_directory))
            })
            .await
    }
}

/// The facts of a pinned snapshot. It is given no storage, so it opens no other.
pub(super) async fn read(
    snapshot: &Snapshot,
    writer_sync: Synchronous,
) -> store::Result<DatabaseStatus> {
    snapshot
        .call(move |view| status_of(view, writer_sync))
        .await
}

fn status_of(view: &ReadView<'_, '_>, writer_sync: Synchronous) -> Result<DatabaseStatus> {
    // The count refuses a project with an unfinished import, so it comes first.
    let tasks = view.task_count()?;
    let DatabaseFacts {
        schema_version,
        journal_mode,
    } = view.database_facts()?;
    Ok(DatabaseStatus {
        tasks,
        schema_version,
        journal_mode,
        writer_sync,
    })
}

/// [`status_of`] and the records of the same transaction.
fn records_of(view: &ReadView<'_, '_>, writer_sync: Synchronous) -> Result<DatabaseRecords> {
    let status = status_of(view, writer_sync)?;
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
}

/// The walk, then the records, on the verifier's transaction. Blocks.
fn on_one_pin(
    owner: &Owner,
    caller: &Caller,
    admitted_project: &str,
    options: VerifyOptions,
    cancel: CancellationToken,
) -> store::Result<VerifiedStatus> {
    let shared = &*owner.shared;
    let data = owner
        .data
        .lock()
        .unwrap_or_else(std::sync::PoisonError::into_inner)
        .clone();
    let data = port(data.ok_or(SqliteError::WriterClosed))?;
    let request = verify::Request {
        caller,
        admitted_project,
        mode: if options.quick {
            IntegrityMode::Quick
        } else {
            IntegrityMode::Full
        },
        blobs: options.blobs,
        bounds: verify::Bounds {
            deadline: options.deadline,
            expired: Arc::default(),
            cancel: cancel.clone(),
            rows_per_walk: options.rows_per_walk,
        },
        failure: &shared.state,
        active: &shared.active_reads,
        #[cfg(test)]
        before_finish: None,
        #[cfg(test)]
        finding_limit: None,
    };
    let fatal = shared.state.fatal_observations();
    let (verification, read) = verify::verify_then(&data, &request, |tx| {
        #[cfg(any(test, feature = "test-support"))]
        {
            let hook = owner
                .before_facts
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .take();
            if let Some(hook) = hook {
                hook(&cancel);
            }
        }
        let view = ReadView::new(tx, caller, shared);
        port(view.observed(records_of(&view, owner.sync)))
    });
    let facts = match read {
        None => VerifiedFacts::NotRead,
        Some(Ok(Ok(records))) => VerifiedFacts::Read(Box::new(records)),
        Some(Ok(Err(error))) => VerifiedFacts::Failed(error),
        // Dropped with the pin, or after a fatal result on any connection.
        Some(Err(_)) => VerifiedFacts::Failed(
            port(shared.refuse_fresh_fatal(fatal))
                .err()
                .unwrap_or_else(|| backend("snapshot_expired")),
        ),
    };
    Ok(VerifiedStatus {
        verification,
        facts,
    })
}
