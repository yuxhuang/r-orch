//! Inactive protocol 3 reply for `run.timings` (issue 1091; spec "Protocol 3
//! read catalogue"). For every task it gives the earliest start of its runs, and
//! for every goal its creation time, each with the time elapsed to its last
//! update once it has ended and to the sample until then. Both maps are in id
//! order.
//!
//! Tasks, goals and runs come from one snapshot, and the sample is one reading
//! of the storage clock taken after that snapshot is pinned
//! (`SqliteStorage::read_sampled`). The runs in the snapshot are the whole
//! running contribution, so no live state is merged in: a run is committed with
//! its start when its task is claimed and keeps that start, and a claim or
//! finish that commits after the pin is in the next reply. That holds only
//! where the SQLite lifecycle owns running state. Routing `run.timings` here
//! while `state.json` still owns it would drop running starts.
//!
//! The result has one entry per task and per goal, so its size has no count
//! bound. Each row is charged the shortest entry it can take before its map
//! holds it, and the walk stops once that alone is over the transport ceiling.
//! The finished result is then measured, and one over the ceiling is refused
//! before any of it is encoded. No part of a result is sent.
//!
//! A list whose walk comes round, to a cursor or a row it has given, fails the
//! reply (`CycleGuard`).
//!
//! What this does not bound: the port hands out whole records, a page at a time,
//! with no byte bound and no narrower projection for timings, and the number of
//! runs walked is not limited, so a list whose cursors and rows stay new is
//! walked for as long as it goes on.
//!
//! Nothing routes `run.timings` here yet.

use super::authorization::Authority;
use super::get_reply::CycleGuard;
use super::protocol3::{permit, read_error};
use super::read_reply::{ReadReply, too_large};
use crate::session::MAX_STREAMED_RESULT_BYTES;
use orch_core::clock::epoch_ms_from_iso;
use orch_core::store::{Entity, EntityKind, Filter, Page, PageRequest, Record, Sort};
use orch_domain::{TaskStatus, is_goal_terminal};
use orch_infra::sqlite::SqliteStorage;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::ops::Request;
use orch_proto::ops::results::{EntityTiming, TimingSnapshot};
use orch_proto::v3::page::MAX_LIMIT;
use orch_proto::v3::{request::RequestFrame3, response::OkFrame3};
use serde::Serialize;
use serde_json::value::RawValue;
use std::collections::BTreeMap;
use std::io::{self, Write};

pub(super) const ENTITY: &str = "run timings";

/// The shortest value an entry can have: two numbers of one digit.
const SHORTEST_TIMING: &str = r#"{"started_at_ms":0,"elapsed_ms":0}"#;

/// What one read of a list gives.
type Listed = orch_core::store::Result<Page<Record>>;

/// Answer `run.timings` using the caller and commit ordinal observed by the
/// dispatcher. A failed read fails the reply.
#[cfg_attr(
    not(test),
    expect(dead_code, reason = "inactive until run.timings is routed here")
)]
pub(super) async fn timings_reply(
    storage: &SqliteStorage,
    authority: &Authority<'_>,
    request: &RequestFrame3,
    observed_commit_seq: u64,
) -> Result<ReadReply, ErrorBody> {
    if !matches!(request.req, Request::RunTimings(_)) {
        return Err(super::invalid("this operation does not read run timings"));
    }
    permit(authority, request)?;
    let (snapshot, sampled_at_ms) = storage
        .read_sampled(authority.caller.clone())
        .await
        .map_err(|e| read_error(&e))?;
    let reader = snapshot.as_ref();
    let result = timings(
        |filter, page| async move { reader.list(&filter, &page).await },
        sampled_at_ms,
        MAX_STREAMED_RESULT_BYTES,
    )
    .await?;
    drop(snapshot);
    let body = encode(&result, MAX_STREAMED_RESULT_BYTES)?;
    ReadReply::new(
        OkFrame3::applied(request.id, body, observed_commit_seq),
        || ENTITY.into(),
    )
}

/// Where a task or goal started and where it ends, in epoch milliseconds.
#[derive(Clone, Copy)]
struct Span {
    start: Option<i64>,
    end: Option<i64>,
}

impl Span {
    /// A span that has ended ends at its last update, and one that has not at
    /// `now_ms`.
    fn new(start: Option<i64>, terminal: bool, updated: Option<&str>, now_ms: i64) -> Self {
        let end = if terminal {
            updated.and_then(epoch_ms_from_iso)
        } else {
            Some(now_ms)
        };
        Self { start, end }
    }

    fn timing(self) -> EntityTiming {
        EntityTiming {
            started_at_ms: self.start,
            // A start after the end, as when the wall clock stepped back, is no
            // time elapsed.
            elapsed_ms: self
                .start
                .zip(self.end)
                .map(|(start, end)| end.saturating_sub(start).max(0)),
        }
    }
}

/// The fewest bytes the result can take with the rows admitted so far, never
/// over the ceiling.
struct Least {
    bytes: usize,
    ceiling: usize,
}

impl Least {
    /// Charge the entry `id` is about to add to `map`.
    fn admit(&mut self, map: &BTreeMap<String, Span>, id: &str) -> Result<(), ErrorBody> {
        // The key, its colon, the value and, after the first entry, a comma.
        let rest = 1 + SHORTEST_TIMING.len() + usize::from(!map.is_empty());
        self.bytes = encoded_len(id, self.ceiling)?
            .checked_add(rest)
            .and_then(|entry| self.bytes.checked_add(entry))
            .filter(|bytes| *bytes <= self.ceiling)
            .ok_or_else(|| too_large(ENTITY))?;
        Ok(())
    }
}

/// Collect the timings from the lists of one snapshot, as `list` reads them,
/// refusing once even the shortest result for the rows seen would be over
/// `ceiling`.
pub(super) async fn timings<F>(
    mut list: impl FnMut(Filter, PageRequest) -> F,
    sampled_at_ms: i64,
    ceiling: usize,
) -> Result<TimingSnapshot, ErrorBody>
where
    F: Future<Output = Listed>,
{
    let empty = TimingSnapshot {
        sampled_at_ms,
        ..TimingSnapshot::default()
    };
    let mut least = Least {
        bytes: encoded_len(&empty, ceiling)?,
        ceiling,
    };

    let mut tasks = BTreeMap::new();
    walk(
        |page| {
            let all = Filter::Tasks {
                status: None,
                goal: None,
            };
            list(all, page)
        },
        |entity| {
            let task = match entity {
                Entity::Task(task) => task,
                other => return Err(wrong_kind(EntityKind::Task, &other)),
            };
            least.admit(&tasks, &task.id)?;
            let terminal = matches!(
                task.status,
                TaskStatus::Done | TaskStatus::Failed | TaskStatus::Cancelled
            );
            let span = Span::new(None, terminal, Some(&task.updated_at), sampled_at_ms);
            tasks.insert(task.id, span);
            Ok(())
        },
    )
    .await?;

    let mut goals = BTreeMap::new();
    walk(
        |page| list(Filter::Goals { status: None }, page),
        |entity| {
            let goal = match entity {
                Entity::Goal(goal) => goal,
                other => return Err(wrong_kind(EntityKind::Goal, &other)),
            };
            least.admit(&goals, &goal.id)?;
            let span = Span::new(
                epoch_ms_from_iso(&goal.created_at),
                is_goal_terminal(goal.status),
                goal.updated_at.as_deref(),
                sampled_at_ms,
            );
            goals.insert(goal.id, span);
            Ok(())
        },
    )
    .await?;

    // A run adds no entry, so one of an unlisted task is dropped.
    walk(
        |page| {
            let all = Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            };
            list(all, page)
        },
        |entity| {
            let run = match entity {
                Entity::Run(run) => run,
                other => return Err(wrong_kind(EntityKind::Run, &other)),
            };
            note_start(&mut tasks, &run.task_id, &run.started_at);
            Ok(())
        },
    )
    .await?;

    Ok(TimingSnapshot {
        tasks: timed(tasks),
        goals: timed(goals),
        sampled_at_ms,
    })
}

/// The refusal of a row of another kind than its list: the store is at fault,
/// and a result without the row would not say so.
fn wrong_kind(listed: EntityKind, found: &Entity) -> ErrorBody {
    ErrorBody::new(
        ErrorCode::General,
        &format!(
            "{ENTITY}: expected {listed:?} record, received {:?}",
            found.kind()
        ),
        Execution::NotExecuted,
    )
}

/// Give `row` every row of one list, a page at a time.
async fn walk<F>(
    mut list: impl FnMut(PageRequest) -> F,
    mut row: impl FnMut(Entity) -> Result<(), ErrorBody>,
) -> Result<(), ErrorBody>
where
    F: Future<Output = Listed>,
{
    let mut page = PageRequest {
        limit: MAX_LIMIT as usize,
        cursor: None,
        sort: Sort::Default,
        with_count: false,
    };
    let mut guard = CycleGuard::default();
    loop {
        let found = list(page.clone()).await.map_err(|e| read_error(&e))?;
        if found.items.is_empty() && found.next_cursor.is_some() {
            return Err(ErrorBody::new(
                ErrorCode::General,
                "a timing list returned an empty page with a cursor",
                Execution::NotExecuted,
            ));
        }
        // Before the rows are given, so that no page is counted a second time.
        if let Some(next) = &found.next_cursor
            && !guard.advances(&found.items, next)
        {
            return Err(ErrorBody::new(
                ErrorCode::General,
                "a timing list repeated a cursor or a row",
                Execution::NotExecuted,
            ));
        }
        for record in found.items {
            row(record.entity)?;
        }
        let Some(next) = found.next_cursor else {
            return Ok(());
        };
        page.cursor = Some(next);
    }
}

/// Keep the earlier of a task's start and `started`. A time that cannot be read
/// gives no start.
fn note_start(tasks: &mut BTreeMap<String, Span>, task: &str, started: &str) {
    if let Some(span) = tasks.get_mut(task)
        && let Some(start) = epoch_ms_from_iso(started)
    {
        span.start = Some(span.start.map_or(start, |old| old.min(start)));
    }
}

fn timed(spans: BTreeMap<String, Span>) -> BTreeMap<String, EntityTiming> {
    spans
        .into_iter()
        .map(|(id, span)| (id, span.timing()))
        .collect()
}

/// Encode a result of at most `ceiling` bytes. It is measured first, so one over
/// the ceiling is refused before any of it is built.
pub(super) fn encode(result: &TimingSnapshot, ceiling: usize) -> Result<Box<RawValue>, ErrorBody> {
    encoded_len(result, ceiling)?;
    Ok(serde_json::value::to_raw_value(result).expect("string keys and integers always encode"))
}

/// The length of `value` as JSON, or a refusal once it is over `ceiling`. No
/// encoded byte is kept.
fn encoded_len(value: &(impl Serialize + ?Sized), ceiling: usize) -> Result<usize, ErrorBody> {
    let mut count = Count { bytes: 0, ceiling };
    // Strings and integers: only the ceiling can fail this.
    serde_json::to_writer(&mut count, value).map_err(|_| too_large(ENTITY))?;
    Ok(count.bytes)
}

/// Bytes counted, never more than the ceiling.
struct Count {
    bytes: usize,
    ceiling: usize,
}

impl Write for Count {
    fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
        self.bytes = self
            .bytes
            .checked_add(bytes.len())
            .filter(|total| *total <= self.ceiling)
            .ok_or(io::ErrorKind::FileTooLarge)?;
        Ok(bytes.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests;
