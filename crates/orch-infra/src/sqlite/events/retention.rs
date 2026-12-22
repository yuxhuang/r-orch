//! Dormant R62 retention: the policy of one invocation, eligibility, and the
//! transaction of one run. Its one caller is the `db prune` driver
//! (`storage::prune`), which nothing calls yet.
use crate::blob::DiskBlobStore;
use crate::sqlite::Result;
use orch_core::store::events::PruneResult;
use rusqlite::Transaction;

/// `None` retains that outcome class forever. Values are whole days.
#[derive(Clone, Copy)]
pub(in crate::sqlite) struct EventRetention {
    pub success_days: Option<u32>,
    pub failed_days: Option<u32>,
}
impl Default for EventRetention {
    fn default() -> Self {
        Self {
            success_days: Some(90),
            failed_days: Some(365),
        }
    }
}

impl EventRetention {
    /// R79's `--older-than <days>` for one invocation: each class keeps the
    /// longer of its configured age and `days`, and `never` stays never.
    pub(in crate::sqlite) fn older_than(self, days: u32) -> Self {
        Self {
            success_days: self.success_days.map(|configured| configured.max(days)),
            failed_days: self.failed_days.map(|configured| configured.max(days)),
        }
    }

    /// What `db prune` says, dry or not, of each class of this configured
    /// policy whose events this invocation keeps for longer than asked: one set
    /// to `never`, or one configured above `older_than`.
    pub(in crate::sqlite) fn explain(self, older_than: Option<u32>) -> Vec<String> {
        [
            ("successful runs", "success_days", self.success_days),
            ("failed runs", "failed_days", self.failed_days),
        ]
        .into_iter()
        .filter_map(|(class, setting, configured)| {
            let kept = match (configured, older_than) {
                (None, None) => "events are kept forever by configuration (never)".to_owned(),
                (None, Some(n)) => format!(
                    "events are kept forever by configuration (never); --older-than {n} has no effect"
                ),
                (Some(days), Some(n)) if n < days => format!(
                    "kept for {days} days by configuration; --older-than {n} has no effect"
                ),
                (Some(_), _) => return None,
            };
            Some(format!(
                "{class}: {kept}. To prune sooner, change retention.events.{setting}."
            ))
        })
        .collect()
    }
}

/// Largest event batch. The transaction also updates one `runs` row, so events
/// plus that update stay within the 1,000 physical rows R27 allows a bulk write.
const MAX_EVENT_BATCH: usize = super::MAX_ROWS - 1;

/// An eligible run: where its bookkeeping is and what it holds.
pub(in crate::sqlite) struct Eligible {
    form: i64,
    key: String,
    count: Option<i64>,
    completed: bool,
}

/// One run's stored prune count before and after the units of one transaction.
#[derive(Clone)]
pub(in crate::sqlite) struct CountChange {
    pub form: i64,
    pub key: String,
    pub before: Option<i64>,
    pub after: i64,
}

/// What retention did for one run in a driver's transaction.
pub(in crate::sqlite) enum Retained {
    Ineligible,
    /// Eligible, and the transaction has no time left to start its unit.
    Deferred,
    /// The unit ran. There is no change when it found no event to delete.
    Pruned(PruneResult, Option<CountChange>),
}

impl Eligible {
    /// The run's prune count once `more` of its events are added to it. The dry
    /// run asks for all that are left, so it refuses what the prune would.
    pub(in crate::sqlite) fn total_after(&self, more: u64) -> Result<i64> {
        i64::try_from(more)
            .ok()
            .and_then(|more| self.count.unwrap_or(0).checked_add(more))
            .ok_or_else(|| damaged("prune count overflow"))
    }

    /// One atomic delete and its bookkeeping, stamped `stamp` when it deletes
    /// the last event. A run with no event left gets no write.
    pub(in crate::sqlite) fn prune(
        &self,
        tx: &Transaction<'_>,
        project: &str,
        run: &str,
        stamp: i64,
        max_rows: usize,
    ) -> Result<(PruneResult, Option<CountChange>)> {
        use rusqlite::params;

        super::bound(max_rows).map_err(super::execution)?;
        if self.completed {
            let none = PruneResult {
                deleted: 0,
                complete: true,
            };
            return Ok((none, None));
        }

        // A caller can catch a returned error. Keep deletion and bookkeeping
        // indivisible even then, just like the native entity helpers do.
        tx.execute_batch("SAVEPOINT retained_events_prune")?;
        let result = (|| {
            let result = super::prune_events(tx, project, run, max_rows.min(MAX_EVENT_BATCH))
                .map_err(super::execution)?;
            let mut change = None;
            if result.deleted > 0 {
                let total = self.total_after(result.deleted as u64)?;
                let changed = tx.execute(
                    "UPDATE runs SET events_pruned_count=?4,events_pruned_at=?5
                     WHERE project_id=?1 AND id_form=?2 AND id=?3",
                    params![
                        project,
                        self.form,
                        self.key,
                        total,
                        result.complete.then_some(stamp)
                    ],
                )?;
                if changed != 1 {
                    return Err(damaged("prune row missing"));
                }
                change = Some(CountChange {
                    form: self.form,
                    key: self.key.clone(),
                    before: self.count,
                    after: total,
                });
            }
            tx.execute_batch("RELEASE retained_events_prune")?;
            Ok((result, change))
        })();
        match result {
            Ok(value) => Ok(value),
            Err(operation) => match tx
                .execute_batch("ROLLBACK TO retained_events_prune; RELEASE retained_events_prune")
            {
                Ok(()) => Err(operation),
                Err(cleanup) => crate::sqlite::writer::contain::cleanup_failed(operation, cleanup),
            },
        }
    }
}

/// Whether the transaction that made `changes` is durable: the read-back of an
/// unknown COMMIT. It is atomic, so a mix of old and new counts is damage.
pub(in crate::sqlite) fn committed(
    tx: &Transaction<'_>,
    project: &str,
    changes: &[CountChange],
) -> Result<bool> {
    let mut found = 0;
    for change in changes {
        let stored: Option<i64> = tx.query_row(
            "SELECT events_pruned_count FROM runs WHERE project_id=?1 AND id_form=?2 AND id=?3",
            rusqlite::params![project, change.form, change.key],
            |r| r.get(0),
        )?;
        if stored == Some(change.after) {
            found += 1;
        } else if stored != change.before {
            return Err(damaged("prune count after an unknown commit"));
        }
    }
    match found {
        0 => Ok(changes.is_empty()),
        n if n == changes.len() => Ok(true),
        _ => Err(damaged("partial prune after an unknown commit")),
    }
}

/// Whether retention may delete this run's events. It only reads, so a dry run
/// and the prune select alike. `None` means not eligible.
pub(in crate::sqlite) fn eligible(
    tx: &Transaction<'_>,
    disk: &DiskBlobStore,
    project: &str,
    run: &str,
    now: i64,
    retention: EventRetention,
) -> Result<Option<Eligible>> {
    use crate::sqlite::agent_team_run::{Family, NativeSql};
    use crate::sqlite::entity_router::native;
    use orch_core::store::Entity;
    use orch_domain::RunStatus;
    use rusqlite::params;

    let reader = NativeSql::new(tx, disk, project, now);
    reader.ensure_committable().map_err(native)?;
    // Native and imported runs share this reader. Never trust just status or a
    // time projection: both must agree with the original, verified detail.
    let Some(record) = reader.get(Family::Run, run).map_err(native)? else {
        return Ok(None);
    };
    let Entity::Run(record) = record.entity else {
        return Err(damaged("run family"));
    };
    let days = match record.status {
        RunStatus::Succeeded => retention.success_days,
        RunStatus::Failed | RunStatus::TimedOut | RunStatus::Cancelled => retention.failed_days,
        RunStatus::Preparing | RunStatus::Running => return Ok(None),
    };
    let Some(days) = days else { return Ok(None) };
    // An imported opaque/submillisecond finish has unknown age, not age zero.
    let Some(finished) = record
        .finished_at
        .as_deref()
        .and_then(crate::sqlite::time_projection::rfc3339_millis)
    else {
        return Ok(None);
    };
    if i128::from(now) - i128::from(finished) <= i128::from(days) * 86_400_000 {
        return Ok(None);
    }
    // Physical Run keys distinguish literal digest text from indirect ids;
    // the events table instead holds the complete original run identity.
    let (form, key) = if run.len() <= crate::blob::INLINE_TEXT_MAX_BYTES {
        (0, run.to_owned())
    } else {
        (1, crate::blob::BlobHash::of(run.as_bytes()).to_string())
    };
    let (count, completed): (Option<i64>, Option<i64>) = tx.query_row(
        "SELECT events_pruned_count,events_pruned_at FROM runs
         WHERE project_id=?1 AND id_form=?2 AND id=?3",
        params![project, form, key],
        |r| Ok((r.get(0)?, r.get(1)?)),
    )?;
    if count.is_some_and(|n| n < 0) || (completed.is_some() && count.is_none()) {
        return Err(damaged("prune metadata"));
    }
    if completed.is_some() {
        let remains: bool = tx.query_row(
            "SELECT EXISTS(SELECT 1 FROM run_events WHERE project_id=?1 AND run_id=?2)",
            params![project, run],
            |r| r.get(0),
        )?;
        if remains {
            return Err(damaged("events after completed prune"));
        }
    }
    Ok(Some(Eligible {
        form,
        key,
        count,
        completed: completed.is_some(),
    }))
}

/// The next run of `project` after `after`, in run-id order, that holds an
/// event: one index seek, however many events the runs before it hold.
pub(in crate::sqlite) fn next_run_with_events(
    tx: &Transaction<'_>,
    project: &str,
    after: Option<&str>,
) -> Result<Option<String>> {
    use rusqlite::{OptionalExtension, params};
    let row = |r: &rusqlite::Row<'_>| r.get(0);
    Ok(match after {
        None => tx.query_row(
            "SELECT run_id FROM run_events WHERE project_id=?1 ORDER BY run_id LIMIT 1",
            params![project],
            row,
        ),
        Some(after) => tx.query_row(
            "SELECT run_id FROM run_events WHERE project_id=?1 AND run_id>?2
             ORDER BY run_id LIMIT 1",
            params![project, after],
            row,
        ),
    }
    .optional()?)
}

pub(in crate::sqlite) fn count_events(
    tx: &Transaction<'_>,
    project: &str,
    run: &str,
) -> Result<u64> {
    let count: i64 = tx.query_row(
        "SELECT count(*) FROM run_events WHERE project_id=?1 AND run_id=?2",
        rusqlite::params![project, run],
        |r| r.get(0),
    )?;
    // A count is never negative.
    Ok(count.unsigned_abs())
}

fn damaged(check: &str) -> crate::sqlite::SqliteError {
    crate::sqlite::SqliteError::EventCorrupt(check.into())
}
