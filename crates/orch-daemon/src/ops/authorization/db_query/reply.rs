//! The **inactive** reply of `db.query` behind [`DbQueryBinding`] (T22, R74,
//! R130): nothing registers the operation and no connection reaches this.
//!
//! Storage runs the statement and keeps it to the diagnostic views
//! ([`SqliteStorage::query`]); this gives the rows to the bounded codec of the
//! result and says why a statement gave none. The joined router uses the same
//! encoder over its bounded query capability.

use std::time::Instant;

use orch_infra::sqlite::{
    QUERY_MAX_ROWS, QUERY_MAX_RUN, QueryCell, QueryError, QuerySink, SqliteStorage,
    StatementRefusal,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::v3::db_query::{MAX_ROWS, QueryRefusal, QueryResultEncoder, QueryValue};
use orch_proto::v3::response::OkFrame3;
use serde_json::value::RawValue;
use tokio::sync::OwnedSemaphorePermit;

use super::{Authority, DbQueryBinding};
use crate::ops::OpContext;
use crate::ops::protocol3::read_error;

#[cfg(all(test, target_os = "linux"))]
mod tests;

// Storage and the codec each hold R130's row ceiling. Were they to differ, the
// codec's limit would hide storage's.
const _: () = assert!(QUERY_MAX_ROWS as usize == MAX_ROWS);

/// One statement as the connection asks it.
pub(crate) struct DbQuery {
    pub(crate) id: RequestId,
    pub(crate) statement: String,
    /// The most rows to give back; storage has the default and the ceiling.
    pub(crate) limit: Option<u32>,
}

impl DbQueryBinding {
    /// Answers `query` for the served `project`. A refused call takes no commit
    /// ordinal and reaches no storage. `deadline` is the daemon's, which can only
    /// shorten the run that R130 allows.
    ///
    /// An `Ok` holds the whole result, which may be larger than one frame; what
    /// serves it streams it (D6). A statement that exceeds a bound gets no part
    /// of it.
    pub(crate) async fn reply(
        &self,
        project: &str,
        connection: &OpContext,
        query: DbQuery,
        storage: &SqliteStorage,
        deadline: Instant,
        commit_seq: impl FnOnce() -> u64,
    ) -> Result<OkFrame3, ErrorBody> {
        self.admit(project, connection, |authority| {
            read(authority, query, storage, deadline, commit_seq)
        })?
        .await
    }
}

async fn read(
    authority: Authority<'_>,
    query: DbQuery,
    storage: &SqliteStorage,
    deadline: Instant,
    commit_seq: impl FnOnce() -> u64,
) -> Result<OkFrame3, ErrorBody> {
    let caller = authority.caller.clone();
    reply_with(
        query,
        // Only the joined router delivers a result, and it brings the charge.
        None,
        deadline,
        commit_seq,
        |statement, limit, deadline, sink| async move {
            storage
                .query(caller, authority.project, statement, limit, deadline, sink)
                .await
                .map_err(query_error)
        },
    )
    .await
    .map(|(frame, _)| frame)
}

/// Encode one already-authorized query using only an operation-specific
/// executor. No storage handle crosses the joined request boundary.
///
/// `charge` is the room reserved for the result. It goes to the executor with
/// the sink, so it is held for as long as anything can still make rows, and
/// comes back with the frame, cut to the size of the result.
pub(in crate::ops::authorization) async fn reply_with<F>(
    query: DbQuery,
    charge: Option<OwnedSemaphorePermit>,
    deadline: Instant,
    commit_seq: impl FnOnce() -> u64,
    execute: impl FnOnce(String, Option<u32>, Instant, Encoding) -> F,
) -> Result<(OkFrame3, Option<OwnedSemaphorePermit>), ErrorBody>
where
    F: Future<Output = Result<Encoding, ErrorBody>>,
{
    // Before the pin, so that the ordinal is not newer than what was read.
    let commit_seq = commit_seq();
    // One deadline for the run and for the encoding of its rows.
    let deadline = deadline.min(Instant::now() + QUERY_MAX_RUN);
    let encoding = Encoding {
        deadline,
        encoder: None,
        charge,
    };
    let (body, mut charge) = execute(query.statement, query.limit, deadline, encoding)
        .await?
        .finish()
        .map_err(result_error)?;
    if let Some(charge) = &mut charge {
        let unused = charge.num_permits().saturating_sub(body.get().len());
        drop(charge.split(unused));
    }
    Ok((OkFrame3::applied(query.id, body, commit_seq), charge))
}

/// The rows of one statement on their way into the result.
pub(in crate::ops::authorization) struct Encoding {
    deadline: Instant,
    encoder: Option<QueryResultEncoder>,
    /// Released with the rows, wherever they are dropped.
    charge: Option<OwnedSemaphorePermit>,
}

impl Encoding {
    fn finish(self) -> Result<(Box<RawValue>, Option<OwnedSemaphorePermit>), QueryRefusal> {
        let body = self.encoder.ok_or(QueryRefusal::EncodingFailed)?.finish()?;
        Ok((body, self.charge))
    }
}

impl QuerySink for Encoding {
    type Error = QueryRefusal;

    fn columns(&mut self, names: &[&str]) -> Result<(), QueryRefusal> {
        let names: Vec<&[u8]> = names.iter().map(|name| name.as_bytes()).collect();
        self.encoder = Some(QueryResultEncoder::new(&names, self.deadline)?);
        Ok(())
    }

    fn row(&mut self, values: &[QueryCell<'_>]) -> Result<(), QueryRefusal> {
        let values: Vec<QueryValue<'_>> = values
            .iter()
            .map(|cell| match *cell {
                QueryCell::Integer(value) => QueryValue::Integer(value),
                QueryCell::Real(value) => QueryValue::Real(value),
                QueryCell::Text(value) => QueryValue::Text(value),
                QueryCell::Null => QueryValue::Null,
                QueryCell::Blob => QueryValue::Blob,
            })
            .collect();
        self.encoder
            .as_mut()
            .ok_or(QueryRefusal::EncodingFailed)?
            .push_row(&values)
    }
}

pub(in crate::ops::authorization) fn query_error(error: QueryError<QueryRefusal>) -> ErrorBody {
    use StatementRefusal as Statement;
    match error {
        QueryError::Refused(refusal) => {
            let code = match refusal {
                Statement::NotPermitted => ErrorCode::NotPermitted,
                Statement::StatementTooLong
                | Statement::NotOneStatement
                | Statement::InvalidStatement
                | Statement::InvalidLimit => ErrorCode::InvalidArguments,
                Statement::RowLimit | Statement::ValueTooLarge | Statement::Timeout => {
                    ErrorCode::QuotaExceeded
                }
            };
            no_result(code, &refusal.to_string())
        }
        QueryError::Sink(refusal) => result_error(refusal),
        QueryError::Storage(error) => read_error(&error),
    }
}

/// What the codec of the result refused.
fn result_error(refusal: QueryRefusal) -> ErrorBody {
    let code = match refusal {
        QueryRefusal::RowLimit | QueryRefusal::ByteLimit | QueryRefusal::Timeout => {
            ErrorCode::QuotaExceeded
        }
        QueryRefusal::UnsupportedBlob | QueryRefusal::NonFiniteReal | QueryRefusal::InvalidUtf8 => {
            ErrorCode::InvalidArguments
        }
        QueryRefusal::RowWidthMismatch | QueryRefusal::EncodingFailed => ErrorCode::General,
    };
    no_result(code, &refusal.to_string())
}

/// `name` is one of the fixed names of a refusal, never a part of the statement.
fn no_result(code: ErrorCode, name: &str) -> ErrorBody {
    ErrorBody::new(
        code,
        &format!("db.query gave no result: {name}"),
        Execution::NotExecuted,
    )
}
