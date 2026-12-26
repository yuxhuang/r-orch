//! Run fields shared by history selection and a future timing fold.
mod detail;

use super::team_charge::{REPLY_WORKSPACE, overloaded, reserve};
use super::{NativeError, NativeResult, NativeSql};
use crate::blob::{BlobHash, INLINE_TEXT_MAX_BYTES};
use crate::sqlite::statement_cache::CompiledQuery as _;
use orch_domain::RunStatus;
use rusqlite::{Row, types::ValueRef};
use std::{cmp::Ordering, mem::size_of, sync::Arc};
use tokio::sync::{OwnedSemaphorePermit, Semaphore};

// Preserve history's three recent and seven older runs.
const HISTORY_RUNS: usize = 10;

const SCAN: &str = "SELECT id,id_form,id_sha256,id_bytes,
                           task_id,task_id_form,task_id_sha256,task_id_bytes,
                           started_at_text,started_at_text_form,started_at_text_sha256,started_at_text_bytes,
                           status,started_at,revision
                      FROM runs INDEXED BY sqlite_autoindex_runs_1 WHERE project_id=?1
                     ORDER BY id_form,id COLLATE BINARY";

#[derive(Debug)]
pub(in crate::sqlite) struct RunProjection {
    id: String,
    task_id: String,
    started_at: String,
    status: RunStatus,
    // Remains held while the strings are dropped.
    _charge: OwnedSemaphorePermit,
}

impl RunProjection {
    #[allow(dead_code, reason = "T17 projection consumers are inactive")]
    pub(in crate::sqlite) fn fields(&self) -> (&str, &str, &str, RunStatus) {
        (&self.id, &self.task_id, &self.started_at, self.status)
    }
}

#[derive(Debug)]
pub(in crate::sqlite) struct FinishedRuns {
    runs: Vec<RunProjection>,
    _workspace: OwnedSemaphorePermit,
}

impl FinishedRuns {
    #[allow(dead_code, reason = "T17 history is inactive")]
    pub(in crate::sqlite) fn runs(&self) -> &[RunProjection] {
        &self.runs
    }
}

pub(in crate::sqlite) fn finished(
    sql: &NativeSql<'_, '_>,
    budget: &Arc<Semaphore>,
    check: impl FnMut() -> NativeResult<()>,
) -> NativeResult<FinishedRuns> {
    let workspace = reserve(budget, REPLY_WORKSPACE)?;
    let mut runs: Vec<RunProjection> = Vec::with_capacity(HISTORY_RUNS);
    scan(sql, budget, check, |candidate| {
        if matches!(candidate.status, RunStatus::Succeeded | RunStatus::Failed) {
            let at = runs.partition_point(|run| {
                candidate
                    .started_at
                    .cmp(&run.started_at)
                    .then_with(|| run.id.cmp(&candidate.id))
                    .is_lt()
            });
            if at < HISTORY_RUNS {
                if runs.len() == HISTORY_RUNS {
                    runs.pop();
                }
                runs.insert(at, candidate);
            }
        }
        Ok(())
    })?;
    Ok(FinishedRuns {
        runs,
        _workspace: workspace,
    })
}

// Only the scan owns the physical boundary. A visitor can fold the exact
// projection in physical order without a cursor or a vector of all Run rows.
fn scan(
    sql: &NativeSql<'_, '_>,
    budget: &Arc<Semaphore>,
    check: impl FnMut() -> NativeResult<()>,
    mut visit: impl FnMut(RunProjection) -> NativeResult<()>,
) -> NativeResult<()> {
    let mut scan = Scan {
        sql,
        budget,
        check,
        work: reserve(budget, 0)?,
    };
    (scan.check)()?;
    let _project = reserve(budget, sql.project.len() as u64)?;
    let mut stmt = sql.tx.compiled_prepare(SCAN)?;
    let mut rows = stmt.query([sql.project])?;
    let mut last: Option<(i64, String, OwnedSemaphorePermit)> = None;
    loop {
        (scan.check)()?;
        let visit_charge = reserve(budget, size_of::<RunProjection>() as u64)?;
        let Some(row) = rows.next()? else {
            return (scan.check)();
        };
        scan.work.merge(visit_charge);

        let form = integer(row, 1).unwrap_or(-1);
        let id = Field::read(row, 0, form, "/id", true)?;
        if let Some((previous_form, previous_id, _)) = &last
            && (form, id.stored).cmp(&(*previous_form, previous_id)) != Ordering::Greater
        {
            return Err(damaged(form, "physical scan progress", "/id"));
        }

        // The boundary and statement bindings can coexist with the new
        // boundary and all projections. Charge the borrowed key before copying.
        let boundary = reserve(budget, id.stored.len() as u64)?;
        let binding_bytes = (id.stored.len() as u64)
            .checked_add(sql.project.len() as u64)
            .and_then(|bytes| bytes.checked_mul(2))
            .ok_or_else(overloaded)?;
        let _bindings = reserve(budget, binding_bytes)?;
        let task = Field::read(row, 4, form, "/task_id", true)?;
        let start = Field::read(row, 8, form, "/started_at", false)?;
        let status = raw_text(row, 12)
            .and_then(|text| {
                RunStatus::ALL
                    .into_iter()
                    .find(|status| status.as_str().as_bytes() == text)
            })
            .ok_or_else(|| damaged(form, "native status", "/status"))?;
        let instant = match row.get_ref(13)? {
            ValueRef::Null => None,
            ValueRef::Integer(value) => Some(value),
            _ => return Err(damaged(form, "native instant", "/started_at")),
        };
        if integer(row, 14).is_none_or(|revision| revision <= 0) {
            return Err(damaged(form, "native revision", ""));
        }
        let projection = scan.project(form, id, task, start, status, instant)?;
        last = Some((form, id.stored.to_owned(), boundary));
        visit(projection)?;
    }
}

struct Scan<'a, 'tx, 'conn, F> {
    sql: &'a NativeSql<'tx, 'conn>,
    budget: &'a Arc<Semaphore>,
    check: F,
    // Monotonic charge for visits and bytes examined, including excluded
    // rows. Unlike the scratch and output charges this ends with the scan.
    work: OwnedSemaphorePermit,
}

#[derive(Clone, Copy)]
struct Field<'a> {
    stored: &'a str,
    hash: Option<BlobHash>,
    bytes: u64,
    locator: &'static str,
}

impl<'a> Field<'a> {
    fn read(
        row: &'a Row<'_>,
        at: usize,
        run_form: i64,
        locator: &'static str,
        identity: bool,
    ) -> NativeResult<Self> {
        let invalid = || damaged(run_form, "native text projection", locator);
        let stored = raw_text(row, at).ok_or_else(invalid)?;
        let (hash, bytes) = match (
            integer(row, at + 1),
            row.get_ref(at + 2)?,
            row.get_ref(at + 3)?,
        ) {
            (Some(0), ValueRef::Null, ValueRef::Null) if stored.len() <= INLINE_TEXT_MAX_BYTES => {
                (None, stored.len() as u64)
            }
            (Some(1), ValueRef::Text(hash), ValueRef::Integer(bytes))
                if bytes > INLINE_TEXT_MAX_BYTES as i64
                    && if identity {
                        hash == stored
                    } else {
                        stored.is_empty()
                    } =>
            {
                (Some(parse_hash(hash).ok_or_else(invalid)?), bytes as u64)
            }
            _ => return Err(invalid()),
        };
        let stored = std::str::from_utf8(stored).map_err(|_| invalid())?;
        Ok(Self {
            stored,
            hash,
            bytes,
            locator,
        })
    }
}

fn integer(row: &Row<'_>, at: usize) -> Option<i64> {
    row.get(at).ok()
}

fn raw_text<'a>(row: &'a Row<'_>, at: usize) -> Option<&'a [u8]> {
    match row.get_ref(at).ok()? {
        ValueRef::Text(bytes) => Some(bytes),
        _ => None,
    }
}

fn parse_hash(bytes: &[u8]) -> Option<BlobHash> {
    if bytes.len() != 64
        || !bytes
            .iter()
            .all(|b| b.is_ascii_digit() || matches!(b, b'a'..=b'f'))
    {
        return None;
    }
    std::str::from_utf8(bytes).ok()?.parse().ok()
}

fn damaged(form: i64, check: &'static str, locator: &'static str) -> NativeError {
    NativeError::Corrupt {
        family: "run",
        form,
        check,
        locator: locator.into(),
    }
}

#[cfg(test)]
mod tests;
