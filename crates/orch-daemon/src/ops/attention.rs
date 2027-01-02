//! The owner's reads of the attention queue (T19, R81, R131), **inactive**:
//! `attention.list` and `attention.get` are not registered and no connection
//! reaches this.
//!
//! It adds no rule of its own. [`authorize`] decides under
//! [`DaemonOperation::ReadAttentionList`] or
//! [`DaemonOperation::ReadAttentionItem`] (R52 to R54), and a refused caller
//! observes no restart debt and reaches no storage.
//!
//! A reply covers the served project's records. Disk findings are daemon-wide
//! records and are not in it.
//!
//! A list's `total` is exact and comes from the snapshot of its page. The page
//! limit bounds the rows returned, not the stored rows read for them: a count
//! walks the filter from the first row, and the store passes over every row the
//! filter leaves out.

use std::future::Future;

use orch_core::store::attention::{self as stored, AttentionCursor, AttentionFilter};
use orch_core::store::{self, Caller, ReadSnapshot, StoreError};
use orch_domain::DomainError;
use orch_engine::attention_page;
use orch_engine::{NativeReadError, SnapshotWork};
use orch_proto::bounded::BoundedVec;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::RequestId;
use orch_proto::v3::attention::{
    Admission, AdmissionReason, AttentionError, AttentionGetArgs, AttentionId, AttentionItem,
    AttentionListArgs, AttentionListResult, Filter, continuation,
};
use orch_proto::v3::page::invalid_cursor_error;
use orch_proto::v3::response::OkFrame3;
use orch_proto::v3::revision::Revision;
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::value::RawValue;

use super::authorization::{Authority, DaemonOperation, Subject, authorize};
use super::protocol3::{read_error, refuse, store_error_with_execution};
use super::read_reply::ReadReply;

pub(super) type AttentionRead = Box<
    dyn for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, Result<ReadReply, ErrorBody>>
        + Send,
>;

/// The reply to `attention.list`. `debt` observes the restart debt of the
/// running owner now; it is asked before the page is read, for every admitted
/// list, and an unknown debt fails the list (E376). `observed_commit_seq` is
/// taken before either.
pub(super) async fn reply_list<F, R>(
    authority: &Authority<'_>,
    id: RequestId,
    args: &AttentionListArgs,
    read: impl FnOnce(Caller, AttentionRead) -> R,
    observed_commit_seq: u64,
    debt: impl FnOnce(Caller) -> F,
) -> Result<ReadReply, ErrorBody>
where
    F: Future<Output = store::Result<u64>>,
    R: Future<Output = Result<Result<ReadReply, ErrorBody>, NativeReadError>>,
{
    authorize(
        authority,
        Subject::Daemon(DaemonOperation::ReadAttentionList),
    )?;
    let project = authority.project;
    let page = args
        .page_args()
        .map_err(|error| refuse(&error.to_string()))?;
    let after = args.resume_after(project).map_err(|error| match error {
        AttentionError::Cursor => invalid_cursor_error(),
        _ => unreportable(),
    })?;
    let unresolved = debt(authority.caller.clone()).await.map_err(debt_error)?;

    let filter = match args.filter {
        Filter::All => AttentionFilter::All,
        Filter::Open => AttentionFilter::Open,
        Filter::Resolved => AttentionFilter::Resolved,
    };
    let after = after.map(|last| AttentionCursor::after(project, filter, last.get()));
    let caller = authority.caller.clone();
    let args = args.clone();
    let work: AttentionRead = Box::new(move |view| {
        Box::pin(async move {
            if view.caller() != &caller {
                return Err(not_permitted());
            }
            let read = attention_page::execute(
                view,
                filter,
                after.as_ref(),
                page.limit as usize,
                page.with_count,
            )
            .await
            .map_err(failed)?;

            let next_cursor = match (&read.page.next, read.page.items.last()) {
                (Some(_), Some(last)) => Some(
                    continuation(&caller.project, args.filter, attention_id(last.id)?)
                        .map_err(|_| unreportable())?,
                ),
                _ => None,
            };
            let items = read
                .page
                .items
                .into_iter()
                .map(item)
                .collect::<Result<Vec<_>, _>>()?;
            let result = AttentionListResult {
                items: BoundedVec::new(items).map_err(|_| unreportable())?,
                next_cursor,
                total: read.total,
                admission: (unresolved > 0).then_some(Admission {
                    reason: AdmissionReason::RestartRecovery,
                    unresolved,
                }),
            };
            let body = result
                .encode(&caller.project, &args)
                .map_err(|_| unreportable())?;
            reply(id, body, observed_commit_seq, "attention list")
        })
    });
    read(authority.caller.clone(), work)
        .await
        .map_err(native_error)?
}

/// The reply to `attention.get`: one record of the served project, open or
/// resolved, with no restart header.
pub(super) async fn reply_item<R>(
    authority: &Authority<'_>,
    id: RequestId,
    args: AttentionGetArgs,
    read: impl FnOnce(Caller, AttentionRead) -> R,
    observed_commit_seq: u64,
) -> Result<ReadReply, ErrorBody>
where
    R: Future<Output = Result<Result<ReadReply, ErrorBody>, NativeReadError>>,
{
    authorize(
        authority,
        Subject::Daemon(DaemonOperation::ReadAttentionItem),
    )?;
    let caller = authority.caller.clone();
    let work: AttentionRead = Box::new(move |view| {
        Box::pin(async move {
            if view.caller() != &caller {
                return Err(not_permitted());
            }
            let row = view
                .read_attention(args.id.get())
                .await
                .map_err(failed)?
                .ok_or_else(not_found)?;
            let body = encode_item(row, &caller.project, args)?;
            reply(id, body, observed_commit_seq, "attention item")
        })
    });
    read(authority.caller.clone(), work)
        .await
        .map_err(native_error)?
}

fn not_permitted() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::NotPermitted,
        "not permitted",
        Execution::NotExecuted,
    )
}

fn native_error(error: NativeReadError) -> ErrorBody {
    match error {
        NativeReadError::NotPermitted => not_permitted(),
        NativeReadError::Stopping => ErrorBody::new(
            ErrorCode::ShuttingDown,
            "daemon is stopping",
            Execution::NotExecuted,
        ),
        NativeReadError::Store(error) => failed(error),
    }
}

/// Both the point read and acknowledgement return this exact item encoding.
pub(super) fn encode_item(
    row: stored::Attention,
    project: &str,
    args: AttentionGetArgs,
) -> Result<Vec<u8>, ErrorBody> {
    item(row)?.encode(project, args).map_err(|_| unreportable())
}

fn item(row: stored::Attention) -> Result<AttentionItem, ErrorBody> {
    Ok(AttentionItem {
        id: attention_id(row.id)?,
        facts: wire(&row.facts)?,
        opened_at: row.opened_at,
        acknowledgement: row.acknowledgement.as_ref().map(wire).transpose()?,
        resolution: row.resolution.as_ref().map(wire).transpose()?,
        revision: Revision::new(row.revision.get()).ok_or_else(unreportable)?,
    })
}

/// The wire types read the stored form of each part and check it.
fn wire<T: DeserializeOwned>(part: &impl Serialize) -> Result<T, ErrorBody> {
    serde_json::to_value(part)
        .and_then(serde_json::from_value)
        .map_err(|_| unreportable())
}

fn attention_id(id: u64) -> Result<AttentionId, ErrorBody> {
    AttentionId::try_from(id).map_err(|_| unreportable())
}

fn reply(
    id: RequestId,
    body: Vec<u8>,
    observed_commit_seq: u64,
    entity: &str,
) -> Result<ReadReply, ErrorBody> {
    let body = String::from_utf8(body)
        .ok()
        .and_then(|body| RawValue::from_string(body).ok())
        .ok_or_else(unreportable)?;
    ReadReply::new(OkFrame3::applied(id, body, observed_commit_seq), || {
        entity.to_owned()
    })
}

fn failed(error: StoreError) -> ErrorBody {
    read_error(&error)
}

fn debt_error(error: StoreError) -> ErrorBody {
    match &error {
        // Unknown restart debt prevents the page read from starting.
        StoreError::Backend(orch_core::Error::Domain(DomainError::Other(message)))
            if message == "restart debt is unknown" =>
        {
            store_error_with_execution(&error, Execution::NotExecuted)
        }
        _ => failed(error),
    }
}

pub(super) fn not_found() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::NotFound,
        "entity not found",
        Execution::NotExecuted,
    )
}

/// A record that the closed result cannot carry.
pub(super) fn unreportable() -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        "attention cannot be reported",
        Execution::NotExecuted,
    )
}

#[cfg(all(test, target_os = "linux"))]
mod tests;
