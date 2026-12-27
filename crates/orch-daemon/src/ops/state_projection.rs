//! The 1.0 state document as one SQLite snapshot and its claims give it,
//! **inactive** (T24): `state.get`, and the whole of `status.get`.
//!
//! The claims are the only source of leases. Nothing here reads a file, and
//! nothing is left out: a run which contradicts its claim fails the whole view,
//! and so does a walk over the reply ceiling. The caller is already admitted,
//! and the snapshot and the claims are the ones opened for it.

#![cfg(target_os = "linux")]
#![allow(dead_code, reason = "the joined state view is inactive until T24")]

use super::get_reply::{CycleGuard, project_name};
use super::protocol3::{read_error, versioned};
use super::read_reply::too_large;
use crate::session::MAX_STREAMED_RESULT_BYTES;
use orch_core::clock::{epoch_ms_from_iso, iso_from_epoch_ms};
use orch_core::store::attention::{AttentionCursor, AttentionFilter, MAX_ATTENTION_PAGE};
use orch_core::store::finish::ProjectTotals;
use orch_core::store::{Entity, EntityKind, Filter, PageRequest, Principal, ReadSnapshot, Sort};
use orch_domain::{
    OrchestratorState, RemotePhase, RemoteRunRef, RetryEntry, RunStatus, RunningEntry, StateStats,
    TokenUsage, default_state,
};
use orch_infra::sqlite::ActiveClaim;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::v3::page::DEFAULT_LIMIT;
use serde::Serialize;
use serde_json::value::RawValue;

/// Retries a page: each row may carry a whole diagnostic.
const RETRY_PAGE: usize = 16;

/// The daemon's own process, as the daemon knows it. No row holds these.
#[derive(Debug, Clone)]
pub(super) struct DaemonProcess {
    pub(super) pid: u32,
    pub(super) started_at: String,
}

/// `status.get` on protocol 3, with the names of `StatusSummary`. Each task and
/// agent is its encoded row, which names its revision (R48).
#[derive(Serialize)]
pub(super) struct StatusView {
    project_name: String,
    tasks: Vec<Box<RawValue>>,
    agents: Vec<Box<RawValue>>,
    state: OrchestratorState,
    #[serde(skip_serializing_if = "Option::is_none")]
    open_attention: Option<u64>,
}

/// What a reply may still carry. A row is charged as it is encoded, so that a
/// walk stops before it holds more than any reply could.
struct Budget {
    left: usize,
    view: &'static str,
}

impl Budget {
    fn new(view: &'static str) -> Self {
        Self {
            left: MAX_STREAMED_RESULT_BYTES,
            view,
        }
    }

    fn charge<T: Serialize>(&mut self, row: &T) -> Result<Box<RawValue>, ErrorBody> {
        let encoded = serde_json::value::to_raw_value(row)
            .map_err(|_| damaged("result could not be encoded"))?;
        self.left = self
            .left
            .checked_sub(encoded.get().len())
            .ok_or_else(|| too_large(self.view))?;
        Ok(encoded)
    }
}

/// The state document alone.
pub(super) async fn state(
    snapshot: &dyn ReadSnapshot,
    claims: &[ActiveClaim],
    daemon: &DaemonProcess,
) -> Result<OrchestratorState, ErrorBody> {
    charged_state(snapshot, claims, daemon, &mut Budget::new("state")).await
}

/// The project's name, every task and agent in the order of 1.0, and the state.
/// `count_open` adds the number of open attention records; without it they are
/// not read at all.
pub(super) async fn status(
    snapshot: &dyn ReadSnapshot,
    claims: &[ActiveClaim],
    daemon: &DaemonProcess,
    reader: &Principal,
    count_open: bool,
) -> Result<StatusView, ErrorBody> {
    let mut budget = Budget::new("status");
    let project_name = project_name(snapshot).await?;
    budget.charge(&project_name)?;
    let tasks = Filter::Tasks {
        status: None,
        goal: None,
    };
    let tasks = rows(snapshot, &tasks, reader, &mut budget).await?;
    let agents = rows(snapshot, &Filter::Agents, reader, &mut budget).await?;
    let state = charged_state(snapshot, claims, daemon, &mut budget).await?;
    let open_attention = if count_open {
        Some(open_records(snapshot).await?)
    } else {
        None
    };
    Ok(StatusView {
        project_name,
        tasks,
        agents,
        state,
        open_attention,
    })
}

async fn charged_state(
    snapshot: &dyn ReadSnapshot,
    claims: &[ActiveClaim],
    daemon: &DaemonProcess,
    budget: &mut Budget,
) -> Result<OrchestratorState, ErrorBody> {
    let mut state = default_state();
    state.pid = Some(daemon.pid);
    state.started_at = Some(daemon.started_at.clone());
    state.onboarding_completed = Some(onboarding(snapshot).await?);

    let mut running = Vec::new();
    // A task holds one lease, so it is in one of the two and in it once.
    for claim in claims {
        match running_entry(snapshot, claim).await? {
            Some(entry) => {
                budget.charge(&entry)?;
                running.push(entry);
            }
            None => {
                budget.charge(&claim.task)?;
                state.claimed.insert(claim.task.clone());
            }
        }
    }
    running
        .sort_by_cached_key(|entry| (epoch_ms_from_iso(&entry.started_at), entry.task_id.clone()));
    for entry in running {
        state.running.insert(entry.task_id.clone(), entry);
    }

    let mut after = None;
    loop {
        let page = snapshot
            .read_retries(after.as_ref(), RETRY_PAGE)
            .await
            .map_err(|e| read_error(&e))?;
        if page.rows.is_empty() && page.next.is_some() {
            return Err(damaged(
                "the retry list returned an empty page with a cursor",
            ));
        }
        for row in page.rows {
            let entry = RetryEntry {
                task_id: row.task,
                attempt: row.attempt,
                due_at: iso_from_epoch_ms(row.due_at),
                error: row.error,
            };
            budget.charge(&entry)?;
            state.retry_queue.push(entry);
        }
        match page.next {
            Some(next) => after = Some(next),
            None => break,
        }
    }

    let totals = snapshot.read_totals().await.map_err(|e| read_error(&e))?;
    state.stats = stats(totals)?;
    Ok(state)
}

/// Where 1.0 lists the task of `claim`: `None` is `claimed`, a run which is
/// still being prepared here. The run is dropped on return, as it carries its
/// prompt.
async fn running_entry(
    snapshot: &dyn ReadSnapshot,
    claim: &ActiveClaim,
) -> Result<Option<RunningEntry>, ErrorBody> {
    let record = snapshot
        .get(EntityKind::Run, &claim.run)
        .await
        .map_err(|e| read_error(&e))?;
    let Some(Entity::Run(run)) = record.map(|record| record.entity) else {
        return Err(damaged("a claim names no stored run"));
    };
    if run.id != claim.run || run.task_id != claim.task || run.agent_id != claim.agent {
        return Err(damaged("a claim and its run differ"));
    }
    let executing = match run.status {
        RunStatus::Preparing => false,
        RunStatus::Running => true,
        RunStatus::Succeeded | RunStatus::Failed | RunStatus::TimedOut | RunStatus::Cancelled => {
            return Err(damaged("a claim names a finished run"));
        }
    };
    if !executing && claim.peer.is_none() {
        return Ok(None);
    }
    let started = epoch_ms_from_iso(&run.started_at);
    let last_event_at = match claim.last_event_at {
        // An undated event is stored as 0 and never wins.
        Some(at) if at > 0 && started.is_none_or(|started| at > started) => iso_from_epoch_ms(at),
        _ => run.started_at.clone(),
    };
    // Storage knows only whether the worker acknowledged, so a phase it did not
    // see is never claimed: neither `unknown` nor an approval hint.
    let remote = claim.peer.as_ref().map(|route| RemoteRunRef {
        phase: match (executing, route.acknowledged) {
            (true, _) => RemotePhase::Running,
            (false, true) => RemotePhase::Queued,
            (false, false) => RemotePhase::Dispatched,
        },
        ..RemoteRunRef::new(route.alias.clone(), route.execution_key.clone())
    });
    Ok(Some(RunningEntry {
        run_id: run.id,
        agent_id: run.agent_id,
        task_id: run.task_id,
        // 1.0 wrote 0 for a run with no local process.
        pid: run.pid.unwrap_or(0),
        started_at: run.started_at,
        last_event_at,
        remote,
    }))
}

/// The importer's row. A project without one has not completed it.
async fn onboarding(snapshot: &dyn ReadSnapshot) -> Result<bool, ErrorBody> {
    let Some(row) = snapshot
        .get(EntityKind::Config, "onboarding_completed")
        .await
        .map_err(|e| read_error(&e))?
    else {
        return Ok(false);
    };
    match &row.entity {
        Entity::Config(entry) => serde_json::from_str(&entry.value).ok(),
        _ => None,
    }
    .ok_or_else(|| damaged("the stored onboarding state is not valid"))
}

/// The totals as 1.0 shows them: an unknown token count is 0.
fn stats(totals: ProjectTotals) -> Result<StateStats, ErrorBody> {
    let input = totals.tokens_input.unwrap_or(0);
    let output = totals.tokens_output.unwrap_or(0);
    let reasoning = totals.tokens_reasoning.unwrap_or(0);
    let total = input
        .checked_add(output)
        .and_then(|sum| sum.checked_add(reasoning))
        .ok_or_else(|| damaged("the stored token totals are too large"))?;
    Ok(StateStats {
        total_runs: totals.runs,
        total_tasks_completed: totals.tasks_completed,
        total_tasks_failed: totals.tasks_failed,
        total_tokens: TokenUsage {
            input,
            output,
            reasoning,
            total,
            cache_read: totals.tokens_cache_read.unwrap_or(0),
            cache_write: totals.tokens_cache_write.unwrap_or(0),
        },
        total_runtime_ms: totals.runtime_ms,
    })
}

/// Every row of one list in its default order, encoded for `reader`.
async fn rows(
    snapshot: &dyn ReadSnapshot,
    filter: &Filter,
    reader: &Principal,
    budget: &mut Budget,
) -> Result<Vec<Box<RawValue>>, ErrorBody> {
    let mut page = PageRequest {
        limit: DEFAULT_LIMIT as usize,
        cursor: None,
        sort: Sort::Default,
        with_count: false,
    };
    let mut guard = CycleGuard::default();
    let mut rows = Vec::new();
    loop {
        let found = snapshot
            .list(filter, &page)
            .await
            .map_err(|e| read_error(&e))?;
        if found.items.is_empty() && found.next_cursor.is_some() {
            return Err(damaged("a list returned an empty page with a cursor"));
        }
        for record in &found.items {
            rows.push(budget.charge(&versioned(record, reader)?)?);
        }
        let Some(next) = found.next_cursor else {
            return Ok(rows);
        };
        if !guard.advances(&found.items, &next) {
            return Err(damaged("a list repeated a cursor or a row"));
        }
        page.cursor = Some(next);
    }
}

/// A page has no total, so the open records are walked. Ids ascend.
async fn open_records(snapshot: &dyn ReadSnapshot) -> Result<u64, ErrorBody> {
    let mut after: Option<AttentionCursor> = None;
    let mut count = 0;
    let mut last = None;
    loop {
        let page = snapshot
            .read_attention_page(AttentionFilter::Open, after.as_ref(), MAX_ATTENTION_PAGE)
            .await
            .map_err(|e| read_error(&e))?;
        let reached = page.items.last().map(|row| row.id);
        count += page.items.len() as u64;
        let Some(next) = page.next else {
            return Ok(count);
        };
        if reached <= last {
            return Err(damaged("the attention list did not advance"));
        }
        last = reached;
        after = Some(next);
    }
}

fn damaged(message: &str) -> ErrorBody {
    ErrorBody::new(ErrorCode::General, message, Execution::NotExecuted)
}

#[cfg(test)]
mod tests {
    use super::*;
    use orch_proto::ops::results::StatusSummary;

    #[test]
    fn unknown_token_counts_show_as_zero_and_an_overflowing_total_fails() {
        let known = stats(ProjectTotals {
            tokens_input: Some(2),
            tokens_output: Some(3),
            tokens_cache_read: Some(7),
            ..ProjectTotals::default()
        })
        .expect("the totals add up")
        .total_tokens;
        assert_eq!(
            (known.input, known.output, known.reasoning, known.total),
            (2, 3, 0, 5)
        );
        assert_eq!((known.cache_read, known.cache_write), (7, 0));

        for totals in [
            ProjectTotals {
                tokens_input: Some(u64::MAX),
                tokens_output: Some(1),
                ..ProjectTotals::default()
            },
            ProjectTotals {
                tokens_input: Some(u64::MAX),
                tokens_reasoning: Some(1),
                ..ProjectTotals::default()
            },
        ] {
            let error = stats(totals).expect_err("the total does not fit");
            assert_eq!(error.code, ErrorCode::General);
            assert_eq!(error.execution, Execution::NotExecuted);
        }
    }

    #[test]
    fn a_walk_over_the_reply_ceiling_is_refused() {
        assert_eq!(Budget::new("status").left, MAX_STREAMED_RESULT_BYTES);
        let row = "invented";
        let bytes = serde_json::to_string(row).expect("a string encodes").len();
        let mut budget = Budget {
            left: 2 * bytes,
            view: "status",
        };
        budget.charge(&row).expect("the first row fits");
        budget.charge(&row).expect("a row at the ceiling fits");
        assert_eq!(
            budget.charge(&row).expect_err("nothing is left"),
            too_large("status")
        );
    }

    #[test]
    fn a_status_summary_without_a_count_keeps_its_bytes() {
        let bytes = format!(
            r#"{{"project_name":"invented","tasks":[],"agents":[],"state":{}}}"#,
            serde_json::to_string(&default_state()).expect("the state encodes")
        );
        let summary: StatusSummary = serde_json::from_str(&bytes).expect("the 1.0 bytes decode");
        assert_eq!(summary.open_attention, None);
        assert_eq!(
            serde_json::to_string(&summary).expect("the summary encodes"),
            bytes
        );
    }
}
