//! SQLite connection setup and forward-only schema migrations (T9).
//! The file backend remains the product backend until the T24 switch.
#[allow(
    dead_code,
    reason = "T23 backup stays switched off pending first-use admission"
)]
mod backup;
mod blob_delete;
pub use crate::data_dir::{
    backup::restore::manifest::admission::{ArchiveLimit, OverLimit},
    destination::DestinationFault,
};
pub use backup::{
    BackupRefusal, BackupRefused, ExportBackup, ExportRefusal, ExportReport, ExportSubject,
    KEPT_NOTICE as EXPORT_KEPT_NOTICE, NOTICE as EXPORT_NOTICE, Refused as ExportRefused,
};
pub use blob_delete::{BlobDeleteOutcome, DeletionExclusion, DeletionHold, submit_blob_delete};
mod connection;
mod expiry;
mod finish;
pub mod import_integrity;
#[allow(
    dead_code,
    reason = "T24 init stays switched off pending first-use admission"
)]
pub(crate) mod init;
mod memory;
#[allow(
    dead_code,
    reason = "T23 restore staging stays switched off pending first-use admission"
)]
pub(crate) mod restore;
pub use restore::archive_session::{ArchiveImportPlace, ArchiveImportSession};
pub use restore::facade::{
    Done as RestoreDone, Place as RestorePlace, Recovery as RestoreRecovery,
    Refusal as RestoreRefusal, RestorePreview, Session as RestoreSession,
};
/// The offline forms of `orch db restore`. No command is registered.
pub use restore::held::{HeldEffect, HeldFinish, HeldFinishes};
/// The removal of abandoned restore scratch that a start makes (R138).
pub use restore::{Swept as RestoreSwept, sweep as sweep_restore_scratch};
pub(crate) mod statement_cache;
mod vacuum;
pub use memory::SqliteMemory;
/// The offline form of `orch db vacuum`. No command is registered.
pub use vacuum::{Place as VacuumPlace, Refusal as VacuumRefusal, offline as vacuum_offline};
mod growth;
pub(crate) mod heap;
pub mod migrations;
pub use connection::{
    ConnectionHandle, ConnectionRole, Synchronous, open_connection, open_connection_with_memory,
};

#[derive(Debug, thiserror::Error)]
pub enum SqliteError {
    #[error(transparent)]
    Memory(#[from] crate::import::memory::MemoryFailure),
    #[error("snapshot_expired")]
    SnapshotExpired,
    #[error("stored task {task} failed {check} at {locator}")]
    TaskCorrupt {
        task: String,
        check: &'static str,
        locator: &'static str,
    },
    #[error("task object access failed: {0:?}")]
    TaskAccess(std::io::ErrorKind),
    /// Agent, Team, Run, Context, Config, Template or Goal: names the family and the identity's key
    /// form, never a text or a path.
    #[error("stored {family} form {form} failed {check} at {locator}")]
    EntityCorrupt {
        family: &'static str,
        form: i64,
        check: &'static str,
        locator: String,
    },
    #[error("entity object access failed: {0:?}")]
    EntityAccess(std::io::ErrorKind),
    #[error(transparent)]
    EntityPublication(crate::blob::BlobError),
    #[error(transparent)]
    TaskPublication(crate::blob::BlobError),
    #[error("SQLite counter {name} is missing for project {project} with existing rows")]
    CounterMissing { project: String, name: &'static str },
    #[error("SQLite counter {name} is negative ({value}) for project {project}")]
    CounterNegative {
        project: String,
        name: &'static str,
        value: i64,
    },
    #[error("SQLite counter {name} ({value}) is behind existing rows for project {project}")]
    CounterBehind {
        project: String,
        name: &'static str,
        value: i64,
    },
    #[error("value cannot be represented losslessly in the SQLite schema: {0}")]
    Unrepresentable(String),
    #[error("operation failed: {operation}; rollback failed: {rollback}")]
    OperationRollback {
        operation: Box<SqliteError>,
        rollback: rusqlite::Error,
    },
    #[error("transaction cannot commit after a failed operation rollback")]
    TransactionAborted,
    #[error("storage admission deadline or queue bound reached")]
    Overloaded,
    /// The shared failure state is latched (R128, R140): the writer refuses every
    /// mutation, no claim is granted and no checkpoint is called until a restart.
    #[error("storage_unavailable: {0}")]
    StorageUnavailable(Failure),
    #[error(transparent)]
    Store(#[from] orch_core::store::StoreError),
    #[error("stored run event is damaged: {0}")]
    EventCorrupt(String),
    #[error("stored intent is damaged: {0}")]
    IntentCorrupt(&'static str),
    #[error("stored lease data is damaged: {0}")]
    LeaseCorrupt(String),
    #[error("stored retry data is damaged: {0}")]
    RetryMessageCorrupt(&'static str),
    #[error("backup refused: retry completeness failed ({check}) for {}", .task.as_deref().unwrap_or("task unidentifiable"))]
    BackupRetryNaming {
        task: Option<String>,
        check: &'static str,
    },
    #[error("backup refused: the source does not belong to a single bound project")]
    BackupProject,
    /// R140: names the family, the stored key form, the check and the locator,
    /// never a text, a key or a path (R101).
    #[error("stored message form {form} failed {check} at {locator}")]
    MessageCorrupt {
        form: i64,
        check: &'static str,
        locator: &'static str,
    },
    #[error("SQLite writer is closed")]
    WriterClosed,
    /// The callback of a contained request panicked (spec Amendment 3). Its
    /// transaction was rolled back and the writer serves on; the caller resumes
    /// the panic from the payload.
    #[error("a storage callback panicked; its transaction was rolled back")]
    CallbackPanicked(CallbackPanic),
    #[error("SQLite connection and queue capacities must be greater than zero")]
    InvalidCapacity,
    #[error(transparent)]
    Sql(#[from] rusqlite::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error(transparent)]
    Confined(#[from] crate::data_dir::confined::ConfinedError),
    #[error("SQLite setting {name}: expected {expected}, read back {actual}")]
    Setting {
        name: &'static str,
        expected: String,
        actual: String,
    },
    #[error("database schema version {database} is newer than binary schema version {binary}")]
    NewerSchema { database: usize, binary: usize },
    #[error("schema migration refused: {0}")]
    Migration(String),
    #[error(
        "not enough free space for pre-migration copy: available {available}, required {required}"
    )]
    DiskFloor { available: u64, required: u64 },
    #[error("pre-migration backup verification failed: {0}")]
    Backup(String),
}
impl SqliteError {
    /// SQLite refused for `SQLITE_BUSY`: another connection held a lock the
    /// statement could not wait out.
    pub fn is_busy(&self) -> bool {
        matches!(
            self,
            Self::Sql(rusqlite::Error::SqliteFailure(failure, _))
                if failure.code == rusqlite::ErrorCode::DatabaseBusy
        )
    }

    /// The callback's own panic, when this answer carries one: as
    /// `CallbackPanicked`, or inside an `OperationRollback` when the request's
    /// rollback then failed too. Resume it on the caller with `resume_unwind`.
    pub fn callback_panic(&self) -> Option<&CallbackPanic> {
        match self {
            Self::CallbackPanicked(panic) => Some(panic),
            Self::OperationRollback { operation, .. } => operation.callback_panic(),
            _ => None,
        }
    }
}
pub type Result<T> = std::result::Result<T, SqliteError>;

#[allow(
    dead_code,
    reason = "event integration is internal until the combined storage adapter lands"
)]
pub(crate) mod events;
mod read_pool;
mod writer;
pub use events::{
    CustodyClaim, CustodyOwner, CustodyTail, EventBatch, EventProducer, EventProducerOptions,
    MaskedEvent, ProducerHeld, RefusedRows, Rejected, StopReport, Submission, SubmitFailure,
    TransactionReport,
};
pub use read_pool::{CheckpointObservation, ReadPool};
pub use retry_message::{RetryDeadline, RetryDeadlinePage};
pub use writer::contain::CallbackPanic;
pub use writer::expiry::{ExpirySubmitError, ExpiryWriter};
pub use writer::failure::{
    Class, Failure, FailureSource, FailureState, FatalCause, Observation, Role, classify,
};
pub use writer::policy::{RetryCode, WriteAccounting, WriteOutcome};
pub use writer::{Lane, WriteReceipt, Writer, WriterHandle};

#[cfg(test)]
fn test_data() -> (tempfile::TempDir, crate::data_dir::DataDir) {
    use crate::data_dir::{DataDir, Holder, LockKind};
    let temp = tempfile::tempdir().unwrap();
    let data = DataDir::acquire(
        &temp.path().join("data"),
        &Holder {
            kind: LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic/orch".into(),
        },
    )
    .unwrap();
    (temp, data)
}

#[cfg(test)]
/// Damage the root page of `table` in the database file, with no connection open:
/// the first statement that reads it answers `SQLITE_CORRUPT`. Synthetic data only.
pub(in crate::sqlite) fn corrupt_root_page(data: &crate::data_dir::DataDir, table: &str) {
    use std::io::{Seek, SeekFrom, Write};
    let conn = open_connection(data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
    conn.execute_batch("PRAGMA wal_checkpoint(TRUNCATE)")
        .unwrap();
    let root: i64 = conn
        .query_row(
            "SELECT rootpage FROM sqlite_master WHERE name=?1",
            [table],
            |r| r.get(0),
        )
        .unwrap();
    let size: i64 = conn
        .query_row("PRAGMA page_size", [], |r| r.get(0))
        .unwrap();
    let path = conn.path().unwrap().to_owned();
    drop(conn);
    let mut file = std::fs::OpenOptions::new().write(true).open(path).unwrap();
    file.seek(SeekFrom::Start(((root - 1) * size) as u64))
        .unwrap();
    file.write_all(&[0xFF]).unwrap();
    file.sync_all().unwrap();
}

#[allow(
    dead_code,
    reason = "internal goal persistence slice; full Storage and safety policy are not wired yet"
)]
mod goal_adapter;

#[allow(
    dead_code,
    reason = "Context, Config, Template and Goal mapping awaits the combined T10 Storage adapter"
)]
mod cctg;

#[allow(
    dead_code,
    reason = "Internal lease adapter awaits T10 Storage integration; issue 127 holds production wiring"
)]
mod leases;

#[allow(
    dead_code,
    reason = "Internal task paging awaits T10 hydration and public cursor integration"
)]
mod task_page;

#[allow(
    dead_code,
    reason = "internal attention mapping awaits T10 Storage composition"
)]
mod attention;

#[allow(
    dead_code,
    reason = "internal request-key persistence awaits the combined T10 Storage adapter"
)]
mod request_keys;

#[allow(
    dead_code,
    reason = "internal typed intents await the combined T10 Storage adapter"
)]
mod intents;

#[allow(
    dead_code,
    reason = "task format building blocks await lossless task CRUD integration"
)]
mod task_format;

#[allow(
    dead_code,
    reason = "inactive Agent/Team/Run detail format awaiting SQL mapping"
)]
mod agent_team_run;

#[allow(dead_code, reason = "private Task SQL awaits Storage composition")]
mod task_sql;

#[allow(dead_code, reason = "db.query is inactive until it is registered")]
mod query;
#[allow(
    dead_code,
    reason = "the shared time projection serves the inactive entity mappings"
)]
pub(crate) mod time_projection;
pub use query::{
    DEFAULT_ROWS as QUERY_DEFAULT_ROWS, MAX_ROWS as QUERY_MAX_ROWS, MAX_RUN as QUERY_MAX_RUN,
    MAX_STATEMENT_BYTES as QUERY_MAX_STATEMENT_BYTES, QueryCell, QueryError, QuerySink,
    StatementRefusal,
};
mod verify;
pub use verify::{
    Check as VerifyCheck, Finding as VerifyFinding, Name as FindingName, Report as VerifyReport,
    RetryCheck, Source as EpochSource, Stop as VerifyStop,
};

#[allow(
    dead_code,
    reason = "internal retry mapping awaits the combined T10 Storage adapter"
)]
mod retry_message;

#[allow(
    dead_code,
    reason = "private Task list awaits Storage composition and the public cursor wiring"
)]
mod task_adapter;

#[allow(
    dead_code,
    reason = "inactive borrowed entity router awaits the owned Storage session"
)]
mod entity_router;

#[allow(
    dead_code,
    reason = "inactive non-Task inline cursor awaits the key-taking leaves and the page PR"
)]
mod non_task_cursor;

#[allow(
    dead_code,
    reason = "Storage composition is being qualified before activation"
)]
mod storage;
pub use storage::{
    ActiveClaim, AttachedWork, AttachmentDamage, AttachmentRead, BlobReplayFence, BlobRetirement,
    BootstrapSnapshot, CloseState, CustodyRefused, DamagedStatusRecord, DatabaseRecords,
    DatabaseStatus, DispatchEnd, DueJob, DueTimeStore, ImportTaskSession, LeaseExpiry,
    MAX_ATTACHED_FILE_BYTES, MAX_ATTACHED_WRITE_BYTES, PeerRoute, PendingBlobPage,
    PublishedAttachments, RetainedWrite, SavedDispatch, SavedDispatchStore, SnapshotRetirement,
    SqliteStorage, SqliteTickSnapshot, StagedRunPrompt, StorageOptions, VerifiedFacts,
    VerifiedStatus, VerifyOptions, WalFigures, WriteAttempt, import_working_bytes,
};

#[cfg(test)]
mod r142_harness;
#[cfg(test)]
mod r142_physical;

pub(crate) use storage::ImportReadLease;
pub use storage::ImportReadWindow;
pub use storage::{
    EventPruneAdmission, EventPrunePass, FAILED_RETENTION_KEY, SUCCESS_RETENTION_KEY,
};
#[cfg(target_os = "linux")]
pub use storage::{StatusFileUnavailable, StatusFilesStopped, StatusSizes};

/// Opt-in synthetic SQLite settlement fixtures. Never enabled by default.
#[cfg(any(test, feature = "test-support"))]
pub mod test_support;
