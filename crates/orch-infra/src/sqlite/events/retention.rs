//! Dormant R62 retention transaction; no caller is activated here.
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

/// Largest event batch. The transaction also updates one `runs` row, so events
/// plus that update stay within the 1,000 physical rows R27 allows a bulk write.
const MAX_EVENT_BATCH: usize = super::MAX_ROWS - 1;

/// One run, one borrowed Maintenance transaction. `None` means not eligible.
/// The caller supplies UTC milliseconds and an authorized project/run identity.
/// `max_rows` is 1..=1,000 as for the raw port; at most 999 events go in one call.
pub(in crate::sqlite) fn prune_retained_events(
    tx: &Transaction<'_>,
    disk: &DiskBlobStore,
    project: &str,
    run: &str,
    now: i64,
    retention: EventRetention,
    max_rows: usize,
) -> Result<Option<PruneResult>> {
    use crate::sqlite::agent_team_run::{Family, NativeSql};
    use crate::sqlite::entity_router::native;
    use orch_core::store::Entity;
    use orch_domain::RunStatus;
    use rusqlite::params;

    super::bound(max_rows).map_err(super::execution)?;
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
        return Ok(Some(PruneResult {
            deleted: 0,
            complete: true,
        }));
    }

    // A caller can catch a returned error. Keep deletion and bookkeeping
    // indivisible even then, just like the native entity helpers do.
    tx.execute_batch("SAVEPOINT retained_events_prune")?;
    let result = (|| {
        let result = super::prune_events(tx, project, run, max_rows.min(MAX_EVENT_BATCH))
            .map_err(super::execution)?;
        let total = count
            .unwrap_or(0)
            .checked_add(result.deleted as i64)
            .ok_or_else(|| damaged("prune count overflow"))?;
        let changed = tx.execute(
            "UPDATE runs SET events_pruned_count=?4,events_pruned_at=?5
             WHERE project_id=?1 AND id_form=?2 AND id=?3",
            params![project, form, key, total, result.complete.then_some(now)],
        )?;
        if changed != 1 {
            return Err(damaged("prune row missing"));
        }
        tx.execute_batch("RELEASE retained_events_prune")?;
        Ok(Some(result))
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

fn damaged(check: &str) -> crate::sqlite::SqliteError {
    crate::sqlite::SqliteError::EventCorrupt(check.into())
}
