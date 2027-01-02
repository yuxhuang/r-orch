//! The lease and task-epoch subset of T22 (R73).
//!
//! The caller owns authorization, the read snapshot, the SQLite damage check
//! that precedes this walk, and any deadline/progress handler. This walk uses
//! fixed reads on that snapshot. It neither opens nor repairs a database.
use std::{collections::HashMap, ops::ControlFlow};

use orch_core::store::{attention::check_id, intents::MAX_ID_BYTES};
use rusqlite::{OptionalExtension, Transaction, params, types::ValueRef};

use crate::blob::{BlobHash, INLINE_TEXT_MAX_BYTES, MAX_BLOB_BYTES};

// The project-leading keys support these ordered walks. CASE keeps unbounded
// column values out of the result, including non-integer values in numeric
// columns. A damaged index record can still cost SQLite memory before CASE
// runs. The caller must do the SQLite damage check first.
const LEASES: &str = "SELECT
    CASE WHEN typeof(task_id)='text' AND octet_length(task_id)<=?2 THEN task_id END,
    CASE WHEN typeof(run_id)='text' AND octet_length(run_id)<=?2 THEN run_id END,
    CASE WHEN typeof(epoch)='integer' THEN epoch END
    FROM main.leases WHERE project_id=?1 ORDER BY task_id";

const COUNTERS: &str = "SELECT
    CASE WHEN typeof(task_id)='text' AND octet_length(task_id)<=?2 THEN task_id END,
    CASE WHEN typeof(next_epoch)='integer' THEN next_epoch END
    FROM main.task_epochs WHERE project_id=?1 ORDER BY task_id";

const RUNS: &str = "SELECT
    CASE WHEN typeof(id)='text' AND octet_length(id)<=?2 THEN id END,
    CASE WHEN typeof(id_form)='integer' THEN id_form END,
    CASE WHEN typeof(task_id)='text' AND octet_length(task_id)<=?2 THEN task_id END,
    CASE WHEN typeof(task_id_form)='integer' THEN task_id_form END,
    CASE WHEN typeof(task_id_bytes)='integer' THEN task_id_bytes END,
    CASE WHEN typeof(epoch)='integer' THEN epoch END,
    CASE
      WHEN epoch IS NULL AND run_no IS NULL AND counted IS NULL AND attempt_no IS NULL THEN 0
      WHEN typeof(epoch)='integer' AND typeof(run_no)='integer' THEN 1
    END
    FROM main.runs WHERE project_id=?1 ORDER BY id_form,id";

// The run a lease names, read by its primary key: whether the lease's task and
// epoch match its claim, and whether a claimed run has finished. A finished run
// holds no lease, whatever epoch a surviving one carries. NULL is a status
// that says neither.
const LEASED_RUN: &str = "SELECT
    task_id_form IS 0 AND task_id IS ?3 AND typeof(epoch)='integer' AND epoch IS ?4,
    CASE
      WHEN typeof(epoch)<>'integer' OR status IN ('preparing','running') THEN 0
      WHEN status IN ('succeeded','failed','timed_out','cancelled') THEN 1
    END
    FROM main.runs WHERE project_id=?1 AND id_form=0 AND id=?2";

const COUNTER: &str = "SELECT CASE WHEN typeof(next_epoch)='integer' THEN next_epoch END
    FROM main.task_epochs WHERE project_id=?1 AND task_id=?2";

// Only indirect imports need an in-memory reverse lookup. Cap the number of
// entries independently of project size; ordinary IDs use the SQL key.
const MAX_INDIRECT_COUNTERS: usize = 4096;

#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) enum Name {
    Id(String),
    Digest(BlobHash),
}

impl Name {
    fn inline(id: &str) -> Self {
        if check_id(id).is_ok() {
            Self::Id(id.to_owned())
        } else {
            Self::Digest(BlobHash::of(id.as_bytes()))
        }
    }
}

enum Key<'a> {
    Inline(&'a str),
    Indirect(BlobHash),
}

impl<'a> Key<'a> {
    fn stored(text: Option<&'a str>, form: Option<i64>) -> Option<Self> {
        match (text?, form?) {
            (id, 0) => Some(Self::Inline(id)),
            (digest, 1) => digest.parse().ok().map(Self::Indirect),
            _ => None,
        }
    }

    fn name(&self) -> Name {
        match self {
            Self::Inline(id) => Name::inline(id),
            Self::Indirect(digest) => Name::Digest(*digest),
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::sqlite) enum Source {
    Lease,
    Counter,
    Run,
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) enum Problem {
    NoMatchingRun,
    FinishedRun,
    UnreadableStatus,
    CounterBelowOne(i64),
    EpochBelowMinimum(i64),
    EpochAtOrAboveNext { epoch: i64, next_epoch: i64 },
    UnreadableIdentity,
    UnreadableEpoch,
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) struct Finding {
    pub source: Source,
    pub name: Option<Name>,
    pub problem: Problem,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(in crate::sqlite) enum Stop {
    Snapshot,
    RowLimit,
    FindingLimit,
    Sink,
    Unreadable,
    IndirectCounterLimit,
    /// Extended SQLite result code, with the native message discarded.
    Sqlite(i32),
}

impl From<rusqlite::Error> for Stop {
    fn from(error: rusqlite::Error) -> Self {
        match error {
            rusqlite::Error::SqliteFailure(code, _) => Self::Sqlite(code.extended_code),
            _ => Self::Unreadable,
        }
    }
}

#[derive(Debug, PartialEq, Eq)]
pub(in crate::sqlite) enum Outcome {
    Clean,
    Faulty,
    Incomplete(Stop),
}

struct Scan<C, F> {
    /// Told the failed check where a Run's own record is proved corrupt, before
    /// any finding of that row. A damaged lease or epoch counter proves none.
    corrupt_run: C,
    sink: F,
    rows_left: u64,
    findings_left: usize,
    faulty: bool,
    unreadable: bool,
}

impl<C: FnMut(&'static str), F: FnMut(Finding) -> ControlFlow<()>> Scan<C, F> {
    fn row(&mut self) -> Result<(), Stop> {
        self.rows_left = self.rows_left.checked_sub(1).ok_or(Stop::RowLimit)?;
        Ok(())
    }

    fn emit(&mut self, finding: Finding) -> Result<(), Stop> {
        self.findings_left = self
            .findings_left
            .checked_sub(1)
            .ok_or(Stop::FindingLimit)?;
        self.faulty = true;
        match (self.sink)(finding) {
            ControlFlow::Continue(()) => Ok(()),
            ControlFlow::Break(()) => Err(Stop::Sink),
        }
    }

    fn unreadable(
        &mut self,
        source: Source,
        name: Option<Name>,
        problem: Problem,
    ) -> Result<(), Stop> {
        self.unreadable = true;
        self.emit(Finding {
            source,
            name,
            problem,
        })
    }

    fn epoch(
        &mut self,
        source: Source,
        key: &Key<'_>,
        epoch: i64,
        next: Option<i64>,
    ) -> Result<(), Stop> {
        let minimum = if source == Source::Lease { 1 } else { 0 };
        if epoch < minimum {
            self.emit(Finding {
                source,
                name: Some(key.name()),
                problem: Problem::EpochBelowMinimum(epoch),
            })?;
        }
        if let Some(next_epoch) = next
            && epoch >= next_epoch
        {
            self.emit(Finding {
                source,
                name: Some(key.name()),
                problem: Problem::EpochAtOrAboveNext { epoch, next_epoch },
            })?;
        }
        Ok(())
    }
}

fn text(value: ValueRef<'_>) -> Option<&str> {
    match value {
        ValueRef::Text(bytes) => std::str::from_utf8(bytes).ok(),
        _ => None,
    }
}

fn counter(tx: &Transaction<'_>, project: &str, task: &str) -> Result<Option<i64>, Stop> {
    let value = tx
        .query_row(COUNTER, params![project, task], |row| row.get(0))
        .optional()?;
    // A missing row starts at one, as in claim_lease. A present unreadable
    // counter is reported in the independent counter pass.
    Ok(value.unwrap_or(Some(1)))
}

fn leases(
    tx: &Transaction<'_>,
    project: &str,
    scan: &mut Scan<impl FnMut(&'static str), impl FnMut(Finding) -> ControlFlow<()>>,
) -> Result<(), Stop> {
    let mut query = tx.prepare(LEASES)?;
    let mut rows = query.query(params![project, MAX_ID_BYTES as i64])?;
    while let Some(row) = rows.next()? {
        scan.row()?;
        let task = text(row.get_ref(0)?);
        let run = text(row.get_ref(1)?);
        let epoch: Option<i64> = row.get(2)?;
        if task.is_none() || run.is_none() {
            scan.unreadable(
                Source::Lease,
                task.map(Name::inline),
                Problem::UnreadableIdentity,
            )?;
        }
        let Some(epoch) = epoch else {
            scan.unreadable(
                Source::Lease,
                task.map(Name::inline),
                Problem::UnreadableEpoch,
            )?;
            continue;
        };
        let Some(task) = task else { continue };
        if let Some(run) = run {
            let named: Option<(bool, Option<bool>)> = tx
                .query_row(LEASED_RUN, params![project, run, task, epoch], |r| {
                    Ok((r.get(0)?, r.get(1)?))
                })
                .optional()?;
            // Read through the lease, but it is the named Run's own column.
            if matches!(named, Some((_, None))) {
                (scan.corrupt_run)("projection");
            }
            if !named.is_some_and(|(matched, _)| matched) {
                scan.emit(Finding {
                    source: Source::Lease,
                    name: Some(Name::inline(task)),
                    problem: Problem::NoMatchingRun,
                })?;
            }
            match named {
                Some((_, Some(true))) => scan.emit(Finding {
                    source: Source::Lease,
                    name: Some(Name::inline(task)),
                    problem: Problem::FinishedRun,
                })?,
                Some((_, None)) => scan.unreadable(
                    Source::Lease,
                    Some(Name::inline(task)),
                    Problem::UnreadableStatus,
                )?,
                _ => (),
            }
        }
        scan.epoch(
            Source::Lease,
            &Key::Inline(task),
            epoch,
            counter(tx, project, task)?,
        )?;
    }
    Ok(())
}

#[derive(Default)]
struct IndirectCounters {
    by_digest: HashMap<BlobHash, (usize, Option<i64>)>,
    skipped_key: bool,
}

fn counters(
    tx: &Transaction<'_>,
    project: &str,
    scan: &mut Scan<impl FnMut(&'static str), impl FnMut(Finding) -> ControlFlow<()>>,
) -> Result<IndirectCounters, Stop> {
    let mut result = IndirectCounters::default();
    let mut query = tx.prepare(COUNTERS)?;
    let mut rows = query.query(params![project, MAX_BLOB_BYTES as i64])?;
    while let Some(row) = rows.next()? {
        scan.row()?;
        let task = text(row.get_ref(0)?);
        let next: Option<i64> = row.get(1)?;
        if task.is_none() {
            result.skipped_key = true;
            scan.unreadable(Source::Counter, None, Problem::UnreadableIdentity)?;
        }
        match next {
            Some(value) if value < 1 => scan.emit(Finding {
                source: Source::Counter,
                name: task.map(Name::inline),
                problem: Problem::CounterBelowOne(value),
            })?,
            None => scan.unreadable(
                Source::Counter,
                task.map(Name::inline),
                Problem::UnreadableEpoch,
            )?,
            _ => (),
        }
        // Native Run history stores a digest for task IDs over the inline
        // threshold, but task_epochs still stores the original full ID.
        if let Some(task) = task.filter(|task| task.len() > INLINE_TEXT_MAX_BYTES) {
            if result.by_digest.len() == MAX_INDIRECT_COUNTERS {
                return Err(Stop::IndirectCounterLimit);
            }
            let key = BlobHash::of(task.as_bytes());
            if result.by_digest.insert(key, (task.len(), next)).is_some() {
                return Err(Stop::Unreadable);
            }
        }
    }
    Ok(result)
}

fn runs(
    tx: &Transaction<'_>,
    project: &str,
    counters: &IndirectCounters,
    scan: &mut Scan<impl FnMut(&'static str), impl FnMut(Finding) -> ControlFlow<()>>,
) -> Result<(), Stop> {
    let mut query = tx.prepare(RUNS)?;
    let mut rows = query.query(params![project, INLINE_TEXT_MAX_BYTES as i64])?;
    while let Some(row) = rows.next()? {
        scan.row()?;
        let run = Key::stored(text(row.get_ref(0)?), row.get(1)?);
        let task = Key::stored(text(row.get_ref(2)?), row.get(3)?);
        if run.is_none() || task.is_none() {
            (scan.corrupt_run)("identity");
            scan.unreadable(
                Source::Run,
                run.as_ref().map(Key::name),
                Problem::UnreadableIdentity,
            )?;
        }
        // Legacy native runs with no allocation tuple have no epoch to check.
        let allocated: Option<bool> = row.get(6)?;
        if allocated == Some(false) {
            continue;
        }
        let Some(epoch) = row
            .get::<_, Option<i64>>(5)?
            .filter(|_| allocated == Some(true))
        else {
            (scan.corrupt_run)("claim tuple");
            scan.unreadable(
                Source::Run,
                run.as_ref().map(Key::name),
                Problem::UnreadableEpoch,
            )?;
            continue;
        };
        let (Some(run), Some(task)) = (run, task) else {
            continue;
        };
        let next = match task {
            Key::Inline(task) => counter(tx, project, task)?,
            Key::Indirect(digest) => {
                let bytes: Option<i64> = row.get(4)?;
                let valid_length = bytes.is_some_and(|length| {
                    (INLINE_TEXT_MAX_BYTES as i64 + 1..=MAX_BLOB_BYTES as i64).contains(&length)
                });
                match counters.by_digest.get(&digest) {
                    Some(&(actual, next)) if bytes == Some(actual as i64) => next,
                    known if !valid_length || known.is_some() => {
                        (scan.corrupt_run)("identity");
                        scan.unreadable(
                            Source::Run,
                            Some(run.name()),
                            Problem::UnreadableIdentity,
                        )?;
                        None
                    }
                    // An omitted key could own this run. Its earlier finding already
                    // records incomplete coverage; do not guess which counter applies.
                    _ if counters.skipped_key => None,
                    _ => Some(1),
                }
            }
        };
        scan.epoch(Source::Run, &run, epoch, next)?;
    }
    Ok(())
}

/// Walks at most the caller's row and finding budgets, including a read of the
/// next row to distinguish exhaustion from a complete scan at the exact limit.
/// A sink break is terminal even if it receives the last finding. Findings
/// already accepted by the sink remain valid if a later row cannot be read.
pub(in crate::sqlite) fn verify(
    tx: &Transaction<'_>,
    project: &str,
    max_rows: u64,
    max_findings: usize,
    corrupt_run: impl FnMut(&'static str),
    sink: impl FnMut(Finding) -> ControlFlow<()>,
) -> Outcome {
    if tx.is_autocommit() {
        return Outcome::Incomplete(Stop::Snapshot);
    }
    let mut scan = Scan {
        corrupt_run,
        sink,
        rows_left: max_rows,
        findings_left: max_findings,
        faulty: false,
        unreadable: false,
    };
    let result = (|| {
        leases(tx, project, &mut scan)?;
        let indirect = counters(tx, project, &mut scan)?;
        runs(tx, project, &indirect, &mut scan)
    })();
    match result {
        Err(error) => Outcome::Incomplete(error),
        Ok(()) if tx.is_autocommit() => Outcome::Incomplete(Stop::Snapshot),
        Ok(()) if scan.unreadable => Outcome::Incomplete(Stop::Unreadable),
        Ok(()) if scan.faulty => Outcome::Faulty,
        Ok(()) => Outcome::Clean,
    }
}

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;

    use orch_domain::RunStatus;
    use rusqlite::Connection;

    use super::*;
    use crate::sqlite::leases::tests::{grant, new, owner};
    use crate::sqlite::migrations::migrate;
    use crate::sqlite::{ConnectionRole, Synchronous, open_connection, test_data};

    fn schema(conn: &Connection) {
        for sql in &crate::sqlite::migrations::SHIPPED_STEPS[..4] {
            conn.execute_batch(sql).unwrap();
        }
    }

    fn db() -> Connection {
        let conn = Connection::open_in_memory().unwrap();
        schema(&conn);
        conn
    }

    fn run(conn: &Connection, project: &str, id: &str, task: &str, epoch: Option<i64>) {
        conn.execute(
            "INSERT INTO runs(project_id,id,task_id,agent_id,run_no,counted,epoch,status,revision)
             VALUES (?1,?2,?3,'synthetic-agent',?4,CASE WHEN ?4 IS NOT NULL THEN 0 END,?4,'running',1)",
            params![project, id, task, epoch],
        )
        .unwrap();
    }

    fn set_status(conn: &Connection, id: &str, status: &str) {
        let changed = conn
            .execute("UPDATE runs SET status=?2 WHERE id=?1", params![id, status])
            .unwrap();
        assert_eq!(changed, 1, "{id}");
    }

    fn set_counter(conn: &Connection, project: &str, task: &str, next_epoch: i64) {
        conn.execute(
            "INSERT INTO task_epochs(project_id,task_id,next_epoch) VALUES (?1,?2,?3)
             ON CONFLICT(project_id,task_id) DO UPDATE SET next_epoch=excluded.next_epoch",
            params![project, task, next_epoch],
        )
        .unwrap();
    }

    fn lease(tx: &Transaction<'_>, project: &str, task: &str, id: &str) {
        let agent = format!("agent-{task}");
        grant(tx, &owner(project), new(task, &agent, id), 0);
    }

    fn collect(tx: &Transaction<'_>, project: &str) -> (Outcome, Vec<Finding>) {
        let mut findings = Vec::new();
        let result = verify(
            tx,
            project,
            1000,
            1000,
            |_| (),
            |finding| {
                findings.push(finding);
                ControlFlow::Continue(())
            },
        );
        (result, findings)
    }

    fn named(source: Source, name: &str, problem: Problem) -> Finding {
        Finding {
            source,
            name: Some(Name::Id(name.into())),
            problem,
        }
    }

    #[test]
    fn clean_snapshot_accepts_unallocated_history_released_leases_and_retained_counters() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        lease(&tx, "p", "active", "current");
        run(&tx, "p", "current", "active", Some(1));
        run(&tx, "p", "legacy", "never-issued", None);
        run(&tx, "p", "historical-zero", "unallocated", Some(0));
        run(&tx, "p", "released-run", "released", Some(7));
        set_status(&tx, "released-run", "succeeded");
        set_counter(&tx, "p", "released", 19);
        set_counter(&tx, "p", "pruned", i64::MAX);
        set_counter(&tx, "p", "first", 1);
        assert_eq!(collect(&tx, "p"), (Outcome::Clean, vec![]));
        assert_eq!(collect(&tx, "empty"), (Outcome::Clean, vec![]));
    }

    #[test]
    fn lease_run_project_task_and_epoch_must_all_match() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        for task in [
            "absent",
            "epoch",
            "other-project",
            "other-task",
            "unallocated",
        ] {
            lease(&tx, "p", task, task);
        }
        run(&tx, "p", "epoch", "epoch", Some(0));
        run(&tx, "q", "other-project", "other-project", Some(1));
        run(&tx, "p", "other-task", "different", Some(0));
        run(&tx, "p", "unallocated", "unallocated", None);
        run(&tx, "p", "other-project-run", "other-project", Some(1));
        set_counter(&tx, "q", "other-project", 2);
        assert_eq!(
            collect(&tx, "p"),
            (
                Outcome::Faulty,
                [
                    "absent",
                    "epoch",
                    "other-project",
                    "other-task",
                    "unallocated"
                ]
                .map(|task| named(Source::Lease, task, Problem::NoMatchingRun))
                .into()
            )
        );
        assert_eq!(collect(&tx, "q"), (Outcome::Clean, vec![]));
    }

    #[test]
    fn three_passes_keep_independent_findings_and_use_exclusive_upper_bound() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        lease(&tx, "p", "boundary", "matching");
        run(&tx, "p", "matching", "boundary", Some(1));
        set_counter(&tx, "p", "boundary", 1);
        set_counter(&tx, "q", "boundary", 50);
        lease(&tx, "p", "no-counter", "absent");
        tx.execute("DELETE FROM task_epochs WHERE task_id='no-counter'", [])
            .unwrap();
        set_counter(&tx, "p", "negative", i64::MIN);
        set_counter(&tx, "p", "zero", 0);
        run(&tx, "p", "history-above", "history", Some(9));
        set_counter(&tx, "p", "history", 2);
        run(&tx, "p", "history-no-counter", "without", Some(1));
        set_counter(&tx, "q", "without", 5);
        let outside = |epoch, next_epoch| Problem::EpochAtOrAboveNext { epoch, next_epoch };
        assert_eq!(
            collect(&tx, "p"),
            (
                Outcome::Faulty,
                vec![
                    named(Source::Lease, "boundary", outside(1, 1)),
                    named(Source::Lease, "no-counter", Problem::NoMatchingRun),
                    named(Source::Lease, "no-counter", outside(1, 1)),
                    named(
                        Source::Counter,
                        "negative",
                        Problem::CounterBelowOne(i64::MIN)
                    ),
                    named(Source::Counter, "zero", Problem::CounterBelowOne(0)),
                    named(Source::Run, "history-above", outside(9, 2)),
                    named(Source::Run, "history-no-counter", outside(1, 1)),
                    named(Source::Run, "matching", outside(1, 1)),
                ]
            )
        );
    }

    #[test]
    fn lease_zero_is_invalid_even_if_the_historical_run_can_hold_zero() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        lease(&tx, "p", "task", "run");
        run(&tx, "p", "run", "task", Some(0));
        tx.execute("UPDATE leases SET epoch=0", []).unwrap();
        set_counter(&tx, "p", "task", 1);
        assert_eq!(
            collect(&tx, "p"),
            (
                Outcome::Faulty,
                vec![named(Source::Lease, "task", Problem::EpochBelowMinimum(0))]
            )
        );

        tx.execute_batch("PRAGMA ignore_check_constraints=ON; UPDATE runs SET epoch=-1;")
            .unwrap();
        assert_eq!(
            collect(&tx, "p"),
            (
                Outcome::Faulty,
                vec![
                    named(Source::Lease, "task", Problem::NoMatchingRun),
                    named(Source::Lease, "task", Problem::EpochBelowMinimum(0)),
                    named(Source::Run, "run", Problem::EpochBelowMinimum(-1)),
                ]
            )
        );
    }

    #[test]
    fn indirect_import_uses_full_id_watermark_even_when_literal_digest_exists() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        let long_task = "t".repeat(INLINE_TEXT_MAX_BYTES + 1);
        let digest = BlobHash::of(long_task.as_bytes()).to_string();
        lease(&tx, "p", &digest, "indirect-run");
        run(&tx, "p", "literal-run", &digest, Some(1));
        set_counter(&tx, "p", &long_task, 4);
        set_counter(&tx, "q", &long_task, 50);
        tx.execute(
            "INSERT INTO runs(project_id,id,task_id,task_id_form,task_id_sha256,task_id_bytes,
                              agent_id,run_no,counted,epoch,status,revision)
             VALUES ('p','indirect-run',?1,1,?1,?2,'agent',1,0,3,'running',1)",
            params![digest, long_task.len() as i64],
        )
        .unwrap();
        assert_eq!(
            collect(&tx, "p"),
            (
                Outcome::Faulty,
                vec![named(Source::Lease, &digest, Problem::NoMatchingRun),]
            )
        );
        tx.execute("DELETE FROM leases", []).unwrap();
        assert_eq!(collect(&tx, "p"), (Outcome::Clean, vec![]));

        for (next_epoch, expected) in [(3, 3), (0, 1)] {
            if next_epoch == 0 {
                tx.execute(
                    "DELETE FROM task_epochs WHERE project_id='p' AND task_id=?1",
                    [&long_task],
                )
                .unwrap();
            } else {
                set_counter(&tx, "p", &long_task, next_epoch);
            }
            assert_eq!(
                collect(&tx, "p"),
                (
                    Outcome::Faulty,
                    vec![named(
                        Source::Run,
                        "indirect-run",
                        Problem::EpochAtOrAboveNext {
                            epoch: 3,
                            next_epoch: expected,
                        }
                    ),]
                )
            );
        }
    }

    #[test]
    fn lease_that_outlives_a_finished_claimed_run_is_a_named_finding() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        lease(&tx, "p", "task", "run");
        run(&tx, "p", "run", "task", Some(1));
        for status in RunStatus::ALL {
            set_status(&tx, "run", status.as_str());
            let expected = match status {
                RunStatus::Preparing | RunStatus::Running => (Outcome::Clean, vec![]),
                RunStatus::Succeeded
                | RunStatus::Failed
                | RunStatus::TimedOut
                | RunStatus::Cancelled => (
                    Outcome::Faulty,
                    vec![named(Source::Lease, "task", Problem::FinishedRun)],
                ),
            };
            assert_eq!(collect(&tx, "p"), expected, "{status}");
        }
    }

    #[test]
    fn finished_run_finding_follows_the_named_run_and_keeps_identity_findings() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        // What a closure at row 9 can leave: the claim holds epoch 1, the lease epoch 2.
        set_counter(&tx, "p", "other-epoch", 2);
        lease(&tx, "p", "other-epoch", "other-epoch-run");
        run(&tx, "p", "other-epoch-run", "other-epoch", Some(1));
        set_status(&tx, "other-epoch-run", "cancelled");
        lease(&tx, "p", "missing", "missing-run");
        lease(&tx, "p", "unclaimed", "unclaimed-run");
        run(&tx, "p", "unclaimed-run", "unclaimed", None);
        set_status(&tx, "unclaimed-run", "succeeded");
        lease(&tx, "p", "foreign", "foreign-run");
        run(&tx, "q", "foreign-run", "foreign", Some(1));
        set_status(&tx, "foreign-run", "succeeded");
        assert_eq!(
            collect(&tx, "p"),
            (
                Outcome::Faulty,
                vec![
                    named(Source::Lease, "foreign", Problem::NoMatchingRun),
                    named(Source::Lease, "missing", Problem::NoMatchingRun),
                    named(Source::Lease, "other-epoch", Problem::NoMatchingRun),
                    named(Source::Lease, "other-epoch", Problem::FinishedRun),
                    named(Source::Lease, "unclaimed", Problem::NoMatchingRun),
                ]
            )
        );
    }

    #[test]
    fn equal_epoch_wrong_task_terminal_run_reports_both_lease_findings() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        lease(&tx, "p", "lease-task", "run");
        run(&tx, "p", "run", "other-task", Some(1));
        set_status(&tx, "run", "succeeded");
        set_counter(&tx, "p", "lease-task", 2);
        set_counter(&tx, "p", "other-task", 2);

        assert_eq!(
            collect(&tx, "p"),
            (
                Outcome::Faulty,
                vec![
                    named(Source::Lease, "lease-task", Problem::NoMatchingRun),
                    named(Source::Lease, "lease-task", Problem::FinishedRun),
                ]
            )
        );
    }

    #[test]
    fn leased_run_with_an_unrecognized_status_is_incomplete_not_clean() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        lease(&tx, "p", "task", "run");
        run(&tx, "p", "run", "task", Some(1));
        set_status(&tx, "run", "private-payload");
        assert_eq!(
            collect(&tx, "p"),
            (
                Outcome::Incomplete(Stop::Unreadable),
                vec![named(Source::Lease, "task", Problem::UnreadableStatus)]
            )
        );
    }

    #[test]
    fn indirect_counter_map_completes_at_4096_entries_and_stops_at_the_next() {
        // A file database: the long keys then stay out of the process-wide
        // SQLite heap. WITHOUT ROWID stores each of them once.
        let dir = tempfile::tempdir().unwrap();
        let mut conn = Connection::open(dir.path().join("boundary.db")).unwrap();
        schema(&conn);
        conn.execute_batch(
            "PRAGMA synchronous=OFF;
             DROP TABLE task_epochs;
             CREATE TABLE task_epochs (
               project_id TEXT NOT NULL, task_id TEXT NOT NULL,
               next_epoch INTEGER NOT NULL, lost_streak INTEGER NOT NULL DEFAULT 0,
               PRIMARY KEY (project_id, task_id)
             ) STRICT, WITHOUT ROWID;",
        )
        .unwrap();
        let tx = conn.transaction().unwrap();
        let width = INLINE_TEXT_MAX_BYTES + 1;
        // As SQL builds it below; wider than the padding `format!` allows.
        let long = |number: usize| format!("{}{number:04}", "0".repeat(width - 4));
        let imported = |first: usize, last: usize| {
            tx.execute(
                "WITH RECURSIVE n(i) AS (SELECT ?1 UNION ALL SELECT i+1 FROM n WHERE i<?2)
                 INSERT INTO task_epochs(project_id,task_id,next_epoch)
                 SELECT 'p', printf('%0*d',?3,i), 7 FROM n",
                params![first as i64, last as i64, width as i64],
            )
            .unwrap();
        };
        // Both findings precede the long keys, which sort after "0".
        lease(&tx, "p", "orphan", "absent");
        set_counter(&tx, "p", "0", 0);
        imported(1, 4096);

        // The last retained key, an imported history row and a literal id that
        // has the same text as its digest, each with its own watermark.
        let digest = BlobHash::of(long(4096).as_bytes()).to_string();
        tx.execute(
            "INSERT INTO runs(project_id,id,task_id,task_id_form,task_id_sha256,task_id_bytes,
                              agent_id,run_no,counted,epoch,status,revision)
             VALUES ('p','imported-run',?1,1,?1,?2,'agent',1,0,7,'succeeded',1)",
            params![digest, width as i64],
        )
        .unwrap();
        run(&tx, "p", "literal-run", &digest, Some(9));
        set_counter(&tx, "p", &digest, 10);

        let walk = || {
            let mut findings = Vec::new();
            let outcome = verify(
                &tx,
                "p",
                10_000,
                10,
                |_| (),
                |finding| {
                    findings.push(finding);
                    ControlFlow::Continue(())
                },
            );
            (outcome, findings)
        };
        let earlier = || {
            vec![
                named(Source::Lease, "orphan", Problem::NoMatchingRun),
                named(Source::Counter, "0", Problem::CounterBelowOne(0)),
            ]
        };
        let mut complete = earlier();
        complete.push(named(
            Source::Run,
            "imported-run",
            Problem::EpochAtOrAboveNext {
                epoch: 7,
                next_epoch: 7,
            },
        ));
        assert_eq!(walk(), (Outcome::Faulty, complete));

        imported(4097, 4097);
        assert_eq!(
            walk(),
            (Outcome::Incomplete(Stop::IndirectCounterLimit), earlier())
        );
    }

    #[test]
    fn binding_stop_and_budgets_preserve_findings_without_false_completion() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        for task in ["a", "b"] {
            set_counter(&tx, "p", task, 0);
        }
        for (max_rows, max_findings, sink_stops, expected, count) in [
            (2, 2, false, Outcome::Faulty, 2),
            (1, 2, false, Outcome::Incomplete(Stop::RowLimit), 1),
            (2, 1, false, Outcome::Incomplete(Stop::FindingLimit), 1),
            (2, 0, false, Outcome::Incomplete(Stop::FindingLimit), 0),
            (2, 2, true, Outcome::Incomplete(Stop::Sink), 1),
            (0, 2, false, Outcome::Incomplete(Stop::RowLimit), 0),
        ] {
            let mut seen = Vec::new();
            let result = verify(
                &tx,
                "p",
                max_rows,
                max_findings,
                |_| (),
                |finding| {
                    seen.push(finding);
                    if sink_stops {
                        ControlFlow::Break(())
                    } else {
                        ControlFlow::Continue(())
                    }
                },
            );
            assert_eq!(result, expected);
            assert_eq!(seen.len(), count);
            if let Some(first) = seen.first() {
                assert_eq!(
                    first,
                    &named(Source::Counter, "a", Problem::CounterBelowOne(0))
                );
            }
        }
        assert_eq!(
            verify(&tx, "empty", 0, 0, |_| (), |_| unreachable!()),
            Outcome::Clean
        );
    }

    #[test]
    fn malformed_rows_continue_and_redact_details_before_reporting_incomplete() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        lease(&tx, "p", "bad-run", "private-payload");
        lease(&tx, "p", "invalid-utf8", "short");
        tx.execute_batch(
            "UPDATE leases SET run_id=printf('%0130d',0) WHERE task_id='bad-run';
             UPDATE leases SET run_id=CAST(X'ff' AS TEXT) WHERE task_id='invalid-utf8';
             INSERT INTO task_epochs(project_id,task_id,next_epoch)
              VALUES ('p','private-payload'||char(10),0);
             PRAGMA ignore_check_constraints=ON;
             INSERT INTO runs(project_id,id,task_id,agent_id,run_no,counted,status,revision)
              VALUES ('p','broken','other','agent',1,0,'failed',1);",
        )
        .unwrap();
        set_counter(&tx, "p", "z-counter", 0);
        assert_eq!(
            collect(&tx, "p"),
            (
                Outcome::Incomplete(Stop::Unreadable),
                vec![
                    named(Source::Lease, "bad-run", Problem::UnreadableIdentity),
                    named(Source::Lease, "invalid-utf8", Problem::UnreadableIdentity),
                    Finding {
                        source: Source::Counter,
                        name: Some(Name::Digest(BlobHash::of(b"private-payload\n"))),
                        problem: Problem::CounterBelowOne(0),
                    },
                    named(Source::Counter, "z-counter", Problem::CounterBelowOne(0)),
                    named(Source::Run, "broken", Problem::UnreadableEpoch),
                ]
            )
        );
    }

    #[test]
    fn counter_projection_bounds_values_and_bad_storage_type_is_incomplete() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        // A deliberately malformed schema exercises the value reader after admission.
        tx.execute_batch(
            "DROP TABLE task_epochs;
             CREATE TABLE task_epochs (
               project_id TEXT, task_id TEXT, next_epoch, PRIMARY KEY(project_id,task_id)
             );
             INSERT INTO task_epochs VALUES ('p','too-long-for-probe',0);
             INSERT INTO task_epochs VALUES ('p','typed',printf('%04096d',0));
             INSERT INTO task_epochs VALUES ('p','zero',0);",
        )
        .unwrap();
        let key: Option<String> = tx
            .query_row(COUNTERS, params!["p", 8], |r| r.get(0))
            .unwrap();
        assert_eq!(key, None);
        assert_eq!(
            collect(&tx, "p"),
            (
                Outcome::Incomplete(Stop::Unreadable),
                vec![
                    named(
                        Source::Counter,
                        "too-long-for-probe",
                        Problem::CounterBelowOne(0)
                    ),
                    named(Source::Counter, "typed", Problem::UnreadableEpoch),
                    named(Source::Counter, "zero", Problem::CounterBelowOne(0)),
                ]
            )
        );
    }

    #[test]
    fn ended_snapshot_is_incomplete_even_without_findings() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        tx.execute_batch("COMMIT").unwrap();
        assert_eq!(
            collect(&tx, "p"),
            (Outcome::Incomplete(Stop::Snapshot), vec![])
        );
    }

    #[test]
    fn rejected_sql_and_native_interrupt_never_become_clean() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        tx.execute_batch("ALTER TABLE main.runs RENAME TO synthetic_private_run_storage")
            .unwrap();
        let (result, findings) = collect(&tx, "p");
        assert_eq!(
            result,
            Outcome::Incomplete(Stop::Sqlite(rusqlite::ffi::SQLITE_ERROR))
        );
        assert!(findings.is_empty());
        tx.rollback().unwrap();

        let interrupt = conn.get_interrupt_handle();
        let tx = conn.transaction().unwrap();
        set_counter(&tx, "p", "a", 0);
        set_counter(&tx, "p", "b", 0);
        let mut seen = Vec::new();
        let result = verify(
            &tx,
            "p",
            10,
            10,
            |_| (),
            |finding| {
                seen.push(finding);
                interrupt.interrupt();
                ControlFlow::Continue(())
            },
        );
        assert_eq!(
            result,
            Outcome::Incomplete(Stop::Sqlite(rusqlite::ffi::SQLITE_INTERRUPT))
        );
        assert_eq!(
            seen,
            [named(Source::Counter, "a", Problem::CounterBelowOne(0))]
        );
    }

    #[test]
    fn all_walks_share_supplied_read_only_wal_snapshot() {
        let (_root, data) = test_data();
        let mut writer =
            open_connection(&data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        migrate(&data, &mut writer).unwrap();
        run(&writer, "p", "previous", "one", Some(1));
        set_counter(&writer, "p", "one", 2);

        let mut reader =
            open_connection(&data, ConnectionRole::Reader, Synchronous::Normal).unwrap();
        assert!(reader.is_readonly(rusqlite::MAIN_DB).unwrap());
        let tx = reader.transaction().unwrap();
        let count = tx
            .query_row("SELECT count(*) FROM runs", [], |row| row.get::<_, i64>(0))
            .unwrap();
        assert_eq!(count, 1);
        set_counter(&writer, "p", "one", 0);
        let changes = writer.total_changes();
        assert_eq!(collect(&tx, "p"), (Outcome::Clean, vec![]));
        assert_eq!(tx.total_changes(), 0);
        assert_eq!(writer.total_changes(), changes);
        tx.rollback().unwrap();
        let tx = reader.transaction().unwrap();
        assert_eq!(
            collect(&tx, "p"),
            (
                Outcome::Faulty,
                vec![
                    named(Source::Counter, "one", Problem::CounterBelowOne(0)),
                    named(
                        Source::Run,
                        "previous",
                        Problem::EpochAtOrAboveNext {
                            epoch: 1,
                            next_epoch: 0
                        }
                    ),
                ]
            )
        );
    }

    #[test]
    fn orders_are_index_streams_and_main_cannot_be_shadowed_by_temp_schema() {
        let mut conn = db();
        let tx = conn.transaction().unwrap();
        tx.execute_batch("CREATE TEMP TABLE task_epochs AS SELECT * FROM main.task_epochs")
            .unwrap();
        tx.execute(
            "INSERT INTO main.task_epochs(project_id,task_id,next_epoch) VALUES ('p','t',0)",
            [],
        )
        .unwrap();
        let mut searches = BTreeSet::new();
        for (sql, table) in [
            (LEASES, "leases"),
            (COUNTERS, "task_epochs"),
            (RUNS, "runs"),
        ] {
            let mut plan = tx.prepare(&format!("EXPLAIN QUERY PLAN {sql}")).unwrap();
            let steps = plan
                .query_map(params!["p", 128], |r| r.get::<_, String>(3))
                .unwrap();
            for step in steps {
                let step = step.unwrap();
                assert!(!step.contains("TEMP B-TREE"), "{step}");
                if step.contains("SEARCH") && step.contains(table) && step.contains("project_id=?")
                {
                    searches.insert(table);
                }
            }
        }
        assert_eq!(searches, BTreeSet::from(["leases", "runs", "task_epochs"]));
        assert_eq!(
            collect(&tx, "p"),
            (
                Outcome::Faulty,
                vec![named(Source::Counter, "t", Problem::CounterBelowOne(0))]
            )
        );
    }
}
