//! The **inactive** reply of `db.status` behind [`DbStatusBinding`] (T22, R72):
//! nothing registers the operation and no connection reaches this.
//!
//! The records of one reply and its verification come from one transaction
//! ([`SqliteStorage::verified_status`]). The log facts and the commit ordinal are
//! the process's own, not that transaction's, and are taken before it opens.

use orch_core::store::StoreError;
use orch_core::store::wal::{WalBacklog, WalStore};
use orch_infra::sqlite::{
    DatabaseStatus, SqliteStorage, Synchronous, VerifiedFacts, VerifyOptions, VerifyReport,
    VerifyStop,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::v3::db_status::{
    AllMissing, Completeness, DbStatusFrame, DbStatusResult, JournalMode, SyncMode,
};
use orch_proto::v3::response::OkFrame3;

use super::{Authority, DbStatusBinding};
use crate::ops::OpContext;
use crate::ops::protocol3::read_error;

#[cfg(all(test, target_os = "linux"))]
mod tests;

/// What one admitted call made of its one read.
#[derive(Debug)]
pub(crate) struct StatusReply {
    /// The `db.status` frame, or why there is no status.
    pub(crate) status: Result<OkFrame3, ErrorBody>,
    /// What the walk established on the transaction of the status.
    /// `db.status` has no member for it, and a status says nothing about health.
    pub(crate) verification: VerifyReport,
}

impl DbStatusBinding {
    /// Answers `request` for the served `project`. A refused call takes no commit
    /// ordinal and reaches no storage. `options` are the daemon's own: the
    /// request has no argument.
    ///
    /// An `Err` is a call that was refused or made no verification. A status that
    /// could not be read is in [`StatusReply::status`], so that it does not
    /// discard what the walk found.
    pub(crate) async fn reply(
        &self,
        project: &str,
        connection: &OpContext,
        request: DbStatusFrame,
        storage: &SqliteStorage,
        options: VerifyOptions,
        commit_seq: impl FnOnce() -> u64,
    ) -> Result<StatusReply, ErrorBody> {
        self.admit(project, connection, |authority| {
            read(authority, request.id, storage, options, commit_seq)
        })?
        .await
    }
}

async fn read(
    authority: Authority<'_>,
    id: RequestId,
    storage: &SqliteStorage,
    options: VerifyOptions,
    commit_seq: impl FnOnce() -> u64,
) -> Result<StatusReply, ErrorBody> {
    // Both before the pin: the ordinal so that it is not newer than the records,
    // the log so that this read is not reported as its own oldest.
    let commit_seq = commit_seq();
    let log = storage
        .wal_backlog(authority.caller.clone())
        .map_err(|error| read_error(&error))?;
    let read = storage
        .verified_status(authority.caller.clone(), authority.project, options)
        .await
        .map_err(|error| read_error(&error))?;
    let status = match read.facts {
        VerifiedFacts::Read(records) => frame(id, commit_seq, &records.status, log),
        VerifiedFacts::Failed(error) => Err(read_error(&error)),
        VerifiedFacts::NotRead => Err(not_read(read.verification.stop())),
    };
    Ok(StatusReply {
        status,
        verification: read.verification,
    })
}

fn frame(
    id: RequestId,
    commit_seq: u64,
    facts: &DatabaseStatus,
    log: WalBacklog,
) -> Result<OkFrame3, ErrorBody> {
    let result = DbStatusResult {
        completeness: Completeness::Incomplete,
        tasks: facts.tasks,
        schema_version: facts.schema_version,
        journal_mode: JournalMode::new(facts.journal_mode.as_str()).map_err(|_| unreportable())?,
        writer_sync: match facts.writer_sync {
            Synchronous::Normal => SyncMode::Normal,
            Synchronous::Full => SyncMode::Full,
        },
        wal_backlog_bytes: log.bytes,
        oldest_read_ms: log
            .oldest_read
            .map(|age| u64::try_from(age.as_millis()))
            .transpose()
            .map_err(|_| unreportable())?,
        missing: AllMissing,
    };
    let body = serde_json::value::to_raw_value(&result).map_err(|_| unreportable())?;
    Ok(OkFrame3::applied(id, body, commit_seq))
}

/// A fact that the closed result cannot carry.
fn unreportable() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        "database status cannot be reported",
        Execution::NotExecuted,
    )
}

/// The verification gave no records: the public category of what ended it, in the
/// words storage errors have.
fn not_read(stop: Option<VerifyStop>) -> ErrorBody {
    let category = match stop {
        Some(VerifyStop::IntegrityDamage) => "storage_unavailable",
        Some(VerifyStop::SnapshotExpired) => "snapshot_expired",
        _ => "verification",
    };
    read_error(&StoreError::Backend(orch_core::Error::other(category)))
}
