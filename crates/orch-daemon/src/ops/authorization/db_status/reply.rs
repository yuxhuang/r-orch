//! The **inactive** reply of `db.status` behind [`DbStatusBinding`] (T22, R72):
//! nothing registers the operation and no connection reaches this.
//!
//! The commit ordinal and WAL facts precede the pinned records. Verification
//! has its own operation and a status makes no claim about database health.

use orch_core::store::{Caller, wal::WalBacklog};
use orch_infra::sqlite::{DatabaseRecords, DatabaseStatus, Synchronous};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::v3::db_status::{
    AllMissing, Completeness, DbStatusFrame, DbStatusResult, JournalMode, SyncMode,
};
use orch_proto::v3::response::OkFrame3;

use super::DbStatusBinding;
use crate::ops::OpContext;

#[cfg(target_os = "linux")]
pub(crate) mod report;

#[cfg(all(test, target_os = "linux"))]
pub(crate) mod tests;

impl DbStatusBinding {
    /// The supplier reads the WAL facts and one snapshot of the admitted
    /// project. Refusal invokes neither the supplier nor the ordinal.
    pub(crate) async fn reply<F>(
        &self,
        project: &str,
        connection: &OpContext,
        request: DbStatusFrame,
        records: impl FnOnce(Caller) -> F,
        commit_seq: impl FnOnce() -> u64,
    ) -> Result<OkFrame3, ErrorBody>
    where
        F: Future<Output = Result<(WalBacklog, DatabaseRecords), ErrorBody>>,
    {
        let (ordinal, read) = self.admit(project, connection, |authority| {
            (commit_seq(), records(authority.caller.clone()))
        })?;
        let (log, records) = read.await?;
        frame(request.id, ordinal, &records.status, log)
    }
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
