//! Claim-scoped presence after the retained producer has answered. No decoding
//! or blob access. The sole writer orders this unit behind accepted appends.
use std::sync::Arc;
use std::time::Duration;

use rusqlite::{OptionalExtension, Transaction, params};

use super::{Claim, MAX_STORED, Span, damaged};
use crate::sqlite::writer::policy::{Episode, WriteOutcome};
use crate::sqlite::{Lane, Result, SqliteError, WriterHandle};

#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum Cut {
    Release(u64),
    Reopen(Span),
    ClosedLoss(Span),
}

#[derive(Clone)]
pub(super) struct Plan {
    pub(super) claim: Arc<Claim>,
    pub(super) cut: Cut,
    pub(super) missing: Vec<Span>,
    pub(super) unknown: Option<Span>,
}

pub(super) struct Proof {
    pub(super) claim: Arc<Claim>,
    pub(super) cut: Cut,
}

impl Plan {
    /// The custody owner runs this on a blocking worker, outside the admission
    /// gate. Admission pressure only retries this unsubmitted coverage unit.
    pub(super) fn settle(self, writer: &WriterHandle) -> Result<Proof> {
        let plan = Arc::new(self);
        let episode = Episode::new(writer.failure_state(), None);
        let mut wait = Duration::from_millis(5);
        let receipt = loop {
            let job = plan.clone();
            match writer.submit_episode(
                Lane::Events,
                episode.clone(),
                move |tx| job.apply(tx),
                || {},
            ) {
                Ok(receipt) => break receipt,
                Err(SqliteError::Overloaded) => {
                    std::thread::sleep(wait);
                    wait = (wait * 2).min(Duration::from_millis(100));
                }
                Err(error) => return Err(error),
            }
        };
        if let Err(error) = receipt.wait() {
            if episode.snapshot().0 == WriteOutcome::Unknown {
                episode.settlement_failed();
            }
            return Err(error);
        }
        Ok(Proof {
            claim: plan.claim.clone(),
            cut: plan.cut,
        })
    }

    pub(super) fn apply(&self, tx: &Transaction<'_>) -> Result<()> {
        self.claim.check(tx)?;
        // Missing coverage is final; only unknown coverage can subtract rows
        // or existing gaps. Known missing intervals accept exact idempotence.
        for &span in &self.missing {
            record(tx, &self.claim, span)?;
        }
        if let Some(span) = self.unknown {
            let coverage = coverage(tx, &self.claim, span)?;
            let mut next = span.first;
            for covered in coverage {
                if covered.first > next {
                    record(tx, &self.claim, Span::new(next, covered.first - 1)?)?;
                }
                next = covered.last + 1;
            }
            if next <= span.last {
                record(tx, &self.claim, Span::new(next, span.last)?)?;
            }
        }
        if self.missing.is_empty() && self.unknown.is_none() {
            // Receipts proved the writes. Touch both scoped indexes to rule
            // out an unreadable table before issuing a release proof.
            let high = match self.cut {
                Cut::Release(high) => high,
                Cut::Reopen(span) | Cut::ClosedLoss(span) => span.last,
            };
            let args = params![self.claim.caller.project, self.claim.lease.run, high as i64];
            tx.query_row(
                "SELECT EXISTS(SELECT 1 FROM run_events WHERE project_id=?1 AND run_id=?2 AND seq<=?3)",
                args,
                |row| row.get::<_, bool>(0),
            )?;
            let latest = tx
                .query_row(
                    "SELECT after_seq,dropped FROM run_event_gaps
                 WHERE project_id=?1 AND run_id=?2 AND after_seq < ?3
                 ORDER BY after_seq DESC LIMIT 1",
                    args,
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()?;
            if let Some((after, count)) = latest {
                gap(after, count)?;
            }
        }
        Ok(())
    }
}

fn gap(after: i64, count: i64) -> Result<Span> {
    if after < 0 || count <= 0 {
        return Err(damaged("invalid stored gap"));
    }
    let after = after as u64;
    let end = after + count as u64;
    if end > MAX_STORED {
        return Err(damaged("invalid stored gap"));
    }
    Span::new(after + 1, end)
}

fn gaps(tx: &Transaction<'_>, claim: &Claim, span: Span, limit: u64) -> Result<Vec<Span>> {
    let mut read = tx.prepare_cached(
        "SELECT after_seq, dropped FROM run_event_gaps
         WHERE project_id=?1 AND run_id=?2 AND after_seq >= ?3 AND after_seq < ?4
         ORDER BY after_seq LIMIT ?5",
    )?;
    let project = &claim.caller.project;
    let run = &claim.lease.run;
    let after = (span.first - 1) as i64;
    let predecessor: Option<(i64, i64)> = tx
        .query_row(
            "SELECT after_seq,dropped FROM run_event_gaps
         WHERE project_id=?1 AND run_id=?2 AND after_seq < ?3
         ORDER BY after_seq DESC LIMIT 1",
            params![project, run, after],
            |row| Ok((row.get(0)?, row.get(1)?)),
        )
        .optional()?;
    let mut found: Vec<Span> = Vec::new();
    if let Some((after, count)) = predecessor {
        let prior = gap(after, count)?;
        if prior.last >= span.first {
            found.push(prior);
        }
    }
    let mut rows = read.query(params![project, run, after, span.last as i64, limit as i64])?;
    while let Some(row) = rows.next()? {
        let covered = gap(row.get(0)?, row.get(1)?)?;
        if found.last().is_some_and(|prev| prev.last >= covered.first) {
            return Err(damaged("stored gaps overlap"));
        }
        found.push(covered);
    }
    Ok(found)
}

fn coverage(tx: &Transaction<'_>, claim: &Claim, span: Span) -> Result<Vec<Span>> {
    if span.len() > super::BATCH_ROWS as u64 {
        return Err(damaged("unknown coverage exceeds one batch"));
    }
    let mut coverage = gaps(tx, claim, span, span.len())?;
    let mut statement = tx.prepare_cached(
        "SELECT seq FROM run_events
         WHERE project_id=?1 AND run_id=?2 AND seq BETWEEN ?3 AND ?4 ORDER BY seq",
    )?;
    let mut rows = statement.query(params![
        claim.caller.project,
        claim.lease.run,
        span.first as i64,
        span.last as i64
    ])?;
    while let Some(row) = rows.next()? {
        let seq = row.get::<_, i64>(0)? as u64;
        coverage.push(Span {
            first: seq,
            last: seq,
        });
    }
    coverage.sort_by_key(|covered| covered.first);
    let mut next = span.first;
    for covered in &mut coverage {
        covered.first = covered.first.max(span.first);
        covered.last = covered.last.min(span.last);
        if covered.first < next {
            return Err(damaged("stored event and gap overlap"));
        }
        next = covered.last + 1;
    }
    Ok(coverage)
}

pub(super) fn record(tx: &Transaction<'_>, claim: &Claim, span: Span) -> Result<()> {
    let has_row: bool = tx.query_row(
        "SELECT EXISTS (
             SELECT 1 FROM run_events WHERE project_id=?1 AND run_id=?2 AND seq BETWEEN ?3 AND ?4
         )",
        params![
            claim.caller.project,
            claim.lease.run,
            span.first as i64,
            span.last as i64
        ],
        |row| row.get(0),
    )?;
    if has_row {
        return Err(damaged("gap covers a stored event"));
    }
    match gaps(tx, claim, span, 2)?.as_slice() {
        [same] if *same == span => return Ok(()),
        [] => {}
        _ => return Err(damaged("conflicting stored gap")),
    }
    super::super::record_event_gap(
        tx,
        &claim.caller.project,
        &claim.lease.run,
        span.first - 1,
        span.len(),
    )
    .map_err(super::super::execution)
}
