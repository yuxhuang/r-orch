//! Inactive protocol 3 reply for `run.history` (issue 1091; spec "Protocol 3
//! read catalogue"). It keeps the result protocol 2 gives it: the last 30
//! events of each of the newest three finished runs, and then of the next
//! seven, each batch in time order and cut to its last 200 entries. The runs
//! and their events come from one snapshot.
//!
//! The encoded result stops at the transport ceiling. The events behind it are
//! bounded by count alone: the read port has no byte bound for a tail, so a
//! tail is read whole before its bytes are counted. That bound is needed before
//! first use.

use super::authorization::Authority;
use super::protocol3::{permit, read_error};
use super::read_reply::{ReadReply, too_large};
use crate::session::MAX_STREAMED_RESULT_BYTES;
use orch_core::store::{Entity, Filter, Page, PageRequest, ReadSnapshot, Record, Sort, Storage};
use orch_domain::{Run, RunStatus};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::ops::results::{HistoryEntry, RunHistory};
use orch_proto::v3::page::MAX_LIMIT;
use orch_proto::v3::{request::RequestFrame3, response::OkFrame3};
use serde::Serialize;
use serde_json::Value;
use serde_json::value::RawValue;
use std::io::{self, Write};

/// Finished runs shown, and how many of them make the first batch.
const RUNS: usize = 10;
const FIRST_BATCH: usize = 3;
/// Events read per run, and entries kept per batch.
const TAIL: usize = 30;
const BATCH_ENTRIES: usize = 200;

pub(super) mod host;

pub(super) const ENTITY: &str = "run history";

/// Answer `run.history` using the caller and commit ordinal observed by the
/// dispatcher. A failed read fails the reply; no part of a history is sent.
pub async fn history_reply<S: Storage + ?Sized>(
    storage: &S,
    authority: &Authority<'_>,
    request: &RequestFrame3,
    observed_commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    if !matches!(request.req, Request::RunHistory(_)) {
        return Err(super::invalid("this operation does not read run history"));
    }
    permit(authority, request)?;
    let snapshot = storage
        .read(authority.caller.clone())
        .await
        .map_err(|e| read_error(&e))?;
    let body = encode(&history(snapshot.as_ref()).await?, ENTITY)?;
    ReadReply::new(
        OkFrame3::applied(request.id, body, observed_commit_seq),
        || ENTITY.into(),
    )
}

pub(super) async fn history(snapshot: &dyn ReadSnapshot) -> Result<RunHistory, ErrorBody> {
    let runs = finished_runs(|page| async move {
        let all = Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        };
        snapshot.list(&all, &page).await
    })
    .await?;
    let (first, rest) = runs.split_at(runs.len().min(FIRST_BATCH));
    let mut batches = Vec::new();
    for batch in [first, rest] {
        if batch.is_empty() {
            continue;
        }
        let mut entries = Vec::new();
        for run in batch {
            let rows = snapshot
                .read_events_tail(&run.id, TAIL)
                .await
                .map_err(|e| read_error(&e))?;
            entries.extend(rows.into_iter().map(|row| HistoryEntry {
                timestamp: row.event.timestamp,
                run_id: run.id.clone(),
                agent_id: run.agent_id.clone(),
                task_id: run.task_id.clone(),
                event_type: row.event.event_type.as_str().into(),
                data: match row.event.data {
                    Value::String(text) => text,
                    other => other.to_string(),
                },
            }));
        }
        // Stable: equal times keep the newer run first.
        entries.sort_by(|left, right| left.timestamp.cmp(&right.timestamp));
        entries.drain(..entries.len().saturating_sub(BATCH_ENTRIES));
        batches.push(entries);
    }
    Ok(RunHistory { batches })
}

/// The newest finished runs, in the default run order: latest start first, then
/// by id. `list` reads one page of all runs from the reply's snapshot.
async fn finished_runs<F>(
    mut list: impl FnMut(PageRequest) -> F,
) -> Result<Vec<Box<Run>>, ErrorBody>
where
    F: Future<Output = orch_core::store::Result<Page<Record>>>,
{
    let mut page = PageRequest {
        limit: MAX_LIMIT as usize,
        cursor: None,
        sort: Sort::Default,
        with_count: false,
    };
    let mut runs = Vec::new();
    loop {
        let found = list(page.clone()).await.map_err(|e| read_error(&e))?;
        if found.items.is_empty() && found.next_cursor.is_some() {
            return Err(ErrorBody::new(
                ErrorCode::General,
                "the run list returned an empty page with a cursor",
                Execution::NotExecuted,
            ));
        }
        for record in found.items {
            if let Entity::Run(run) = record.entity
                && matches!(run.status, RunStatus::Succeeded | RunStatus::Failed)
            {
                runs.push(run);
                if runs.len() == RUNS {
                    return Ok(runs);
                }
            }
        }
        let Some(next) = found.next_cursor else {
            return Ok(runs);
        };
        page.cursor = Some(next);
    }
}

/// Encode a result, stopping at the ceiling.
pub(super) fn encode(result: &impl Serialize, entity: &str) -> Result<Box<RawValue>, ErrorBody> {
    let mut out = Bounded(Vec::new());
    serde_json::to_writer(&mut out, result).map_err(|_| too_large(entity))?;
    Ok(String::from_utf8(out.0)
        .ok()
        .and_then(|json| RawValue::from_string(json).ok())
        .expect("serde_json writes one JSON value in UTF-8"))
}

/// A result being encoded, never longer than the ceiling.
struct Bounded(Vec<u8>);

impl Write for Bounded {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        if bytes.len() > MAX_STREAMED_RESULT_BYTES - self.0.len() {
            return Err(io::ErrorKind::FileTooLarge.into());
        }
        self.0.extend_from_slice(bytes);
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
