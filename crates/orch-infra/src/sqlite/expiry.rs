//! Typed storage for the lease expiry job on an existing SQLite transaction.
//! The caller owns project scope, writer admission, and commit or rollback.

use orch_core::store::StoreError;
use orch_core::store::expiry::{ExpiryEffect, ExpiryJob, ExpiryStepKind};
use rusqlite::{OptionalExtension, Row, Transaction, params, types::Type};

use super::{Result, leases};

pub(super) const PERIOD_MS: i64 = 10_000;

pub(super) const READ: &str = "
SELECT lineage, due_at, submission, step, pass_due, task_id, run_id,
       agent_id, epoch, effect, finding, at
  FROM maintenance_jobs
 WHERE project_id = ?1 AND job = 'leases.expire'";

/// Returns the physical evidence, including foreign-lineage history for settlement.
pub(super) fn read_job(tx: &Transaction<'_>, project: &str) -> Result<Option<ExpiryJob>> {
    Ok(tx.query_row(READ, [project], decode).optional()?)
}

/// Compare and replace in the same transaction as the caller's effects. The
/// serialized writer holds this transaction across the read and the upsert.
pub(super) fn record_step(
    tx: &Transaction<'_>,
    project: &str,
    submission: u64,
    pass_due: Option<i64>,
    step: &ExpiryStepKind,
    next_due: Option<i64>,
    at: i64,
) -> Result<()> {
    let lineage = leases::lineage(tx)?;
    check_lineage(&lineage)?;
    let previous = read_job(tx, project)?;
    let current = previous.as_ref().filter(|job| job.lineage == lineage);
    let expected_submission = current.map_or(1, |job| job.submission + 1);
    if submission != expected_submission {
        return Err(StoreError::StaleExpiryStep.into());
    }

    // Every step names its pass's original D, absent without a current row.
    let due = current.and_then(|job| job.due_at);
    if pass_due != due {
        return Err(StoreError::StaleExpiryStep.into());
    }
    let (kind, due_at, task, run, agent, epoch, effect, finding) = match step {
        ExpiryStepKind::Row {
            task,
            run,
            agent,
            epoch,
            effect,
            finding,
        } => {
            if next_due.is_some() || *epoch == 0 {
                return Err(StoreError::Unrepresentable.into());
            }
            (
                "row",
                due,
                Some(task.as_str()),
                Some(run.as_str()),
                Some(agent.as_str()),
                Some(sql_integer(*epoch)?),
                Some(effect_text(*effect)),
                finding.map(sql_integer).transpose()?,
            )
        }
        ExpiryStepKind::Complete => {
            let computed = following_due(due, at).ok_or(StoreError::CounterExhausted)?;
            if next_due != Some(computed) {
                return Err(StoreError::Unrepresentable.into());
            }
            ("complete", next_due, None, None, None, None, None, None)
        }
    };

    // Inline: the adapter source audit exempts only a literal first argument.
    tx.execute(
        "INSERT INTO maintenance_jobs (
             project_id, job, lineage, due_at, submission, step, pass_due,
             task_id, run_id, agent_id, epoch, effect, finding, at
         )
         VALUES (?1, 'leases.expire', ?2, ?3, ?4, ?5, ?6, ?7, ?8, ?9, ?10, ?11, ?12, ?13)
         ON CONFLICT (project_id, job) DO UPDATE SET
             lineage = excluded.lineage, due_at = excluded.due_at,
             submission = excluded.submission, step = excluded.step, pass_due = excluded.pass_due,
             task_id = excluded.task_id, run_id = excluded.run_id, agent_id = excluded.agent_id,
             epoch = excluded.epoch, effect = excluded.effect, finding = excluded.finding, at = excluded.at",
        params![
            project,
            lineage,
            due_at,
            sql_integer(submission)?,
            kind,
            pass_due,
            task,
            run,
            agent,
            epoch,
            effect,
            finding,
            at,
        ],
    )?;
    Ok(())
}

/// The due a completion records: `max(D, at) + 10_000`, or `at + 10_000` for a
/// first pass. `None` on overflow.
fn following_due(pass_due: Option<i64>, at: i64) -> Option<i64> {
    pass_due
        .map_or(at, |due| due.max(at))
        .checked_add(PERIOD_MS)
}

fn sql_integer(value: u64) -> std::result::Result<i64, StoreError> {
    i64::try_from(value).map_err(|_| StoreError::Unrepresentable)
}

fn effect_text(effect: ExpiryEffect) -> &'static str {
    match effect {
        ExpiryEffect::ReleaseTerminal => "release_terminal",
        ExpiryEffect::CancelOwned => "cancel_owned",
        ExpiryEffect::CancelUnowned => "cancel_unowned",
    }
}

pub(super) fn decode(row: &Row<'_>) -> rusqlite::Result<ExpiryJob> {
    let lineage: String = row.get(0)?;
    check_lineage(&lineage)?;
    let due_at: Option<i64> = row.get(1)?;
    let submission = unsigned(2, row.get(2)?)?;
    if submission == 0 {
        return Err(damaged(2, Type::Integer, "invalid expiry submission"));
    }

    let kind: String = row.get(3)?;
    let pass_due: Option<i64> = row.get(4)?;
    let task = row.get(5)?;
    let run = row.get(6)?;
    let agent = row.get(7)?;
    let epoch = row
        .get::<_, Option<i64>>(8)?
        .map(|value| unsigned(8, value))
        .transpose()?;
    let effect: Option<String> = row.get(9)?;
    let finding = row
        .get::<_, Option<i64>>(10)?
        .map(|value| unsigned(10, value))
        .transpose()?;
    let at = row.get(11)?;

    let step = match (kind.as_str(), task, run, agent, epoch, effect.as_deref()) {
        ("row", Some(task), Some(run), Some(agent), Some(epoch), Some(effect)) if epoch > 0 => {
            ExpiryStepKind::Row {
                task,
                run,
                agent,
                epoch,
                effect: match effect {
                    "release_terminal" => ExpiryEffect::ReleaseTerminal,
                    "cancel_owned" => ExpiryEffect::CancelOwned,
                    "cancel_unowned" => ExpiryEffect::CancelUnowned,
                    _ => return Err(damaged(9, Type::Text, "invalid expiry effect")),
                },
                finding,
            }
        }
        ("complete", None, None, None, None, None) if due_at.is_some() && finding.is_none() => {
            ExpiryStepKind::Complete
        }
        _ => return Err(damaged(3, Type::Text, "invalid expiry step shape")),
    };
    // A row step preserves D. A completion records the due that follows from
    // its own D and time, so one that overflows matches no stored value.
    let derived_due = match &step {
        ExpiryStepKind::Row { .. } => pass_due,
        ExpiryStepKind::Complete => following_due(pass_due, at),
    };
    if due_at != derived_due {
        return Err(damaged(1, Type::Integer, "inconsistent expiry due"));
    }

    Ok(ExpiryJob {
        lineage,
        due_at,
        submission,
        pass_due,
        step,
        at,
    })
}

fn unsigned(column: usize, value: i64) -> rusqlite::Result<u64> {
    u64::try_from(value).map_err(|_| damaged(column, Type::Integer, "negative expiry counter"))
}

pub(super) fn check_lineage(lineage: &str) -> rusqlite::Result<()> {
    if lineage.len() == 32
        && lineage
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
    {
        Ok(())
    } else {
        Err(damaged(0, Type::Text, "invalid expiry lineage"))
    }
}

fn damaged(column: usize, kind: Type, reason: &'static str) -> rusqlite::Error {
    rusqlite::Error::FromSqlConversionFailure(
        column,
        kind,
        Box::new(std::io::Error::new(std::io::ErrorKind::InvalidData, reason)),
    )
}

#[cfg(test)]
mod tests;
