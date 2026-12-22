//! The storage execution of `orch db prune` (R62, R79): a dry run on read
//! snapshots and bounded Maintenance transactions on the writer. It is inactive:
//! no protocol operation, CLI command or timer calls it. Who may call it is the
//! dispatcher's decision, as for the port's `prune_events`.
use super::*;
use crate::sqlite::WriteAccounting;
use crate::sqlite::events::retention::{self, EventRetention};

/// The most events one `DELETE` removes. R27's 20 ms is looked at between
/// statements and never inside one, so a statement stays as small as the event
/// producer's.
const STATEMENT_EVENTS: usize = 32;
/// The most physical rows of one transaction (R27).
const TRANSACTION_ROWS: u64 = 1_000;
/// The time after which a transaction starts no further statement (R27).
const TRANSACTION_WORK: Duration = Duration::from_millis(20);
/// The most runs one read snapshot examines, so that no snapshot lasts long.
const SNAPSHOT_RUNS: usize = 64;

/// The events deleted, or for a dry run those that would be, and the runs that
/// held them.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(in crate::sqlite) struct PruneSummary {
    pub runs: u64,
    pub events: u64,
}

/// The elapsed clock of the 20 ms cut.
pub(super) type CutClock = Arc<dyn Fn() -> Instant + Send + Sync>;

/// What one snapshot selected.
struct Selection {
    runs: Vec<String>,
    events: u64,
    /// The last run examined, eligible or not. `None`: no run is left.
    after: Option<String>,
}

/// What one transaction did, meaningful only once it has committed.
#[derive(Debug, Default, Clone, Copy)]
struct Batch {
    /// Runs of the input that need no further statement.
    finished: usize,
    pruned: PruneSummary,
}

impl SqliteStorage {
    /// Deletes the events that `retention` no longer keeps in the caller's
    /// project; `dry_run` only counts them. It returns when nothing eligible is
    /// left. A failure undoes its own transaction, and the transactions before it
    /// stay committed, so a later call resumes where this one stopped.
    pub(in crate::sqlite) async fn prune_run_events(
        &self,
        caller: Caller,
        retention: EventRetention,
        dry_run: bool,
    ) -> store::Result<PruneSummary> {
        let clock: CutClock = Arc::new(Instant::now);
        self.prune_run_events_with(caller, retention, dry_run, clock, &mut |_| {})
            .await
    }

    /// `prune_run_events` with its cut clock given and every transaction's
    /// accounting reported.
    pub(super) async fn prune_run_events_with(
        &self,
        caller: Caller,
        retention: EventRetention,
        dry_run: bool,
        clock: CutClock,
        observe: &mut (dyn FnMut(WriteAccounting) + Send),
    ) -> store::Result<PruneSummary> {
        let now = self.owner.shared.clock.now_ms();
        let mut total = PruneSummary::default();
        let mut after = None;
        loop {
            let selection = self
                .select_prunable(caller.clone(), now, retention, after)
                .await?;
            if dry_run {
                total.runs += selection.runs.len() as u64;
                total.events += selection.events;
            } else {
                let runs: Arc<[String]> = selection.runs.into();
                let mut next = 0;
                while next < runs.len() {
                    let batch = self
                        .prune_batch(
                            caller.clone(),
                            runs.clone(),
                            next,
                            retention,
                            clock.clone(),
                            observe,
                        )
                        .await?;
                    next += batch.finished;
                    total.runs += batch.pruned.runs;
                    total.events += batch.pruned.events;
                }
            }
            if selection.after.is_none() {
                return Ok(total);
            }
            after = selection.after;
        }
    }

    /// Reads only, on a pooled snapshot: the dry run goes no further than this.
    async fn select_prunable(
        &self,
        caller: Caller,
        now: i64,
        retention: EventRetention,
        mut after: Option<String>,
    ) -> store::Result<Selection> {
        self.snapshot(caller)
            .await?
            .call(move |view| {
                let project = &view.caller.project;
                let mut runs = Vec::new();
                let mut events = 0;
                for _ in 0..SNAPSHOT_RUNS {
                    let Some(run) =
                        retention::next_run_with_events(view.tx, project, after.as_deref())?
                    else {
                        after = None;
                        break;
                    };
                    let disk = &view.shared.disk;
                    if retention::eligible(view.tx, disk, project, &run, now, retention)?.is_some()
                    {
                        events += retention::count_events(view.tx, project, &run)?;
                        runs.push(run.clone());
                    }
                    after = Some(run);
                }
                Ok(Selection {
                    runs,
                    events,
                    after,
                })
            })
            .await
    }

    /// One Maintenance transaction over `runs[from..]`. It is queued only after
    /// the one before it has committed (R26), and it is never rebuilt: what is
    /// left is still in the database for a later call.
    async fn prune_batch(
        &self,
        caller: Caller,
        runs: Arc<[String]>,
        from: usize,
        retention: EventRetention,
        clock: CutClock,
        observe: &mut (dyn FnMut(WriteAccounting) + Send),
    ) -> store::Result<Batch> {
        let done = Arc::new(Mutex::new(Batch::default()));
        let staged = done.clone();
        let attempt = self
            .retained_write(caller, store::Lane::Maintenance, None)
            .attempt_unit(Box::new(move |unit| {
                let batch = unit.prune_runs(&runs[from..], retention, &*clock)?;
                *staged
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) = batch;
                Ok(())
            }))
            .await?;
        observe(attempt.accounting);
        attempt.result?;
        let batch = *done
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        Ok(batch)
    }
}

impl Unit<'_, '_> {
    /// Statements of `prune_retained_events`, run by run, while the transaction
    /// has rows and time left. Each takes its events and one update of its run,
    /// so the budget counts both. The first statement always runs.
    fn prune_runs(
        &mut self,
        runs: &[String],
        retention: EventRetention,
        clock: &(dyn Fn() -> Instant + Send + Sync),
    ) -> store::Result<Batch> {
        let (started, before) = (clock(), self.tx.total_changes());
        let mut batch = Batch::default();
        let mut first = true;
        for run in runs {
            loop {
                let used = self.tx.total_changes() - before;
                // One row of what is left belongs to the run update.
                let room = TRANSACTION_ROWS.saturating_sub(used).saturating_sub(1);
                if room == 0
                    || !first && clock().saturating_duration_since(started) >= TRANSACTION_WORK
                {
                    return Ok(batch);
                }
                first = false;
                port(self.ensure_committable())?;
                let limit = STATEMENT_EVENTS.min(room as usize);
                let result = self
                    .router
                    .prune_retained_events(run, self.now, retention, limit);
                let Some(result) = self.observed(result)? else {
                    break;
                };
                batch.pruned.events += result.deleted as u64;
                if result.complete {
                    batch.pruned.runs += u64::from(result.deleted > 0);
                    break;
                }
            }
            batch.finished += 1;
        }
        Ok(batch)
    }
}
