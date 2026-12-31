//! The storage execution of `events.prune` and `orch db prune` (R62, R79): a
//! dry run on read snapshots and bounded Maintenance transactions on the writer.
//! It is inactive: no protocol operation, CLI command or timer calls it. Who may
//! call it, and with which configured retention, is the caller's decision, as
//! for the port's `prune_events`.
use std::collections::HashMap;
use std::sync::MutexGuard;

use super::daemon::Evidence;
use super::*;
use crate::sqlite::WriteAccounting;
use crate::sqlite::events::retention::{self, CountChange, EventRetention, Retained};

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
/// held them. A pass counts each run it deleted from once, even if that takes
/// several transactions.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub(in crate::sqlite) struct PruneSummary {
    pub runs: u64,
    pub events: u64,
}

/// What one invocation did or would do, and why it keeps what a caller may
/// expect it to prune.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(in crate::sqlite) struct PruneReport {
    pub pruned: PruneSummary,
    pub explanations: Vec<String>,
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
#[derive(Default)]
struct Batch {
    /// Runs of the input that need no further statement.
    finished: usize,
    pruned: PruneSummary,
    /// Whether the first unfinished run of the input is already in this pass's
    /// `runs`. Runs are pruned in order, so one flag covers all of them.
    counted: bool,
    /// What an unknown COMMIT is read back against.
    changes: Vec<CountChange>,
}

/// The read-back of one batch after an unknown COMMIT.
struct BatchEvidence(Arc<Mutex<Batch>>);

#[async_trait]
impl Evidence for BatchEvidence {
    async fn committed(&self, snapshot: &Snapshot) -> store::Result<bool> {
        let changes = self
            .0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .changes
            .clone();
        snapshot
            .call(move |view| retention::committed(view.tx, &view.caller.project, &changes))
            .await
    }
}

#[derive(Debug, PartialEq, Eq, thiserror::Error)]
pub enum EventPruneAdmission {
    #[error("event prune is stopping")]
    Stopping,
    #[error("event prune is already running")]
    Busy,
    #[error("event prune batch settlement is unresolved")]
    Unsettled,
}

impl EventPruneAdmission {
    /// A running pass was interrupted at one of its boundaries.
    pub fn is_interruption(error: &StoreError) -> bool {
        matches!(
            error,
            StoreError::Backend(orch_core::Error::Domain(orch_domain::DomainError::Other(text)))
                if text == "prune_interrupted"
        )
    }
}

impl From<EventPruneAdmission> for StoreError {
    fn from(error: EventPruneAdmission) -> Self {
        match error {
            EventPruneAdmission::Stopping => backend("prune_interrupted"),
            EventPruneAdmission::Busy => backend("overloaded"),
            EventPruneAdmission::Unsettled => backend("storage_unavailable"),
        }
    }
}

#[derive(Default)]
struct PassState {
    sealed: bool,
    cancelled: bool,
    unsettled: bool,
}

#[cfg(any(test, feature = "test-support"))]
type ReceiptHold = (oneshot::Sender<()>, oneshot::Receiver<()>);

struct PassGate {
    state: Mutex<PassState>,
    active: tokio::sync::watch::Sender<bool>,
    #[cfg(any(test, feature = "test-support"))]
    hold_receipt: Mutex<Option<ReceiptHold>>,
    #[cfg(any(test, feature = "test-support"))]
    observe_drain: Mutex<Option<oneshot::Sender<()>>>,
    #[cfg(test)]
    before_handover: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Default for PassGate {
    fn default() -> Self {
        Self {
            state: Mutex::default(),
            active: tokio::sync::watch::channel(false).0,
            #[cfg(any(test, feature = "test-support"))]
            hold_receipt: Mutex::default(),
            #[cfg(any(test, feature = "test-support"))]
            observe_drain: Mutex::default(),
            #[cfg(test)]
            before_handover: Mutex::default(),
        }
    }
}

impl PassGate {
    #[cfg(any(test, feature = "test-support"))]
    fn hold_next_receipt(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        let (entered, ready) = oneshot::channel();
        let (release, held) = oneshot::channel();
        assert!(
            self.hold_receipt
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .replace((entered, held))
                .is_none()
        );
        (ready, release)
    }

    fn lock(&self) -> MutexGuard<'_, PassState> {
        self.state
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }
}

#[derive(Default)]
pub(super) struct PrunePasses(Mutex<HashMap<String, Arc<PassGate>>>);

impl PrunePasses {
    fn project(&self, project: &str) -> Arc<PassGate> {
        self.0
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .entry(project.to_owned())
            .or_default()
            .clone()
    }
}

pub(super) struct PruneLease(Arc<PassGate>);

impl PruneLease {
    fn check(&self) -> std::result::Result<(), EventPruneAdmission> {
        let state = self.0.lock();
        if state.sealed || state.cancelled {
            return Err(EventPruneAdmission::Stopping);
        }
        Ok(())
    }

    // The fence covers the enqueue itself. No SQL, receipt wait or
    // reconciliation runs while holding this lock.
    pub(super) fn hand_over<T>(&self, submit: impl FnOnce() -> Result<T>) -> Result<T> {
        #[cfg(test)]
        {
            let probe = self
                .0
                .before_handover
                .lock()
                .expect("lock the test's pre-handover probe")
                .take();
            if let Some(probe) = probe {
                probe();
            }
        }
        let state = self.0.lock();
        if state.sealed || state.cancelled {
            Err(SqliteError::Store(EventPruneAdmission::Stopping.into()))
        } else {
            submit()
        }
    }

    #[cfg(any(test, feature = "test-support"))]
    pub(super) async fn hold_receipt(&self) {
        let hold = self
            .0
            .hold_receipt
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        if let Some((entered, release)) = hold {
            let _ = entered.send(());
            let _ = release.await;
        }
    }

    pub(super) fn settlement_failed(&self) {
        self.0.lock().unsettled = true;
    }
}

impl Drop for PruneLease {
    fn drop(&mut self) {
        let _state = self.0.lock();
        #[cfg(any(test, feature = "test-support"))]
        self.0
            .hold_receipt
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take();
        self.0.active.send_replace(false);
    }
}

/// One project pass. The current writer child shares the lease, so dropping
/// this driver closes its submissions while retaining accepted batch custody.
pub struct EventPrunePass {
    storage: SqliteStorage,
    caller: Caller,
    lease: Arc<PruneLease>,
}

impl Drop for EventPrunePass {
    fn drop(&mut self) {
        self.lease.0.lock().cancelled = true;
    }
}

/// The two configured ages read from the same project snapshot.
pub const SUCCESS_RETENTION_KEY: &str = "retention.events.success_days";
pub const FAILED_RETENTION_KEY: &str = "retention.events.failed_days";

impl EventPrunePass {
    /// Fixture-only rendezvous after writer admission and receipt registration.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold_next_receipt(&self) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.lease.0.hold_next_receipt()
    }

    #[cfg(any(test, feature = "test-support"))]
    pub fn observe_drain(&self) -> oneshot::Receiver<()> {
        let (entered, ready) = oneshot::channel();
        assert!(
            self.lease
                .0
                .observe_drain
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner)
                .replace(entered)
                .is_none()
        );
        ready
    }

    pub async fn retention_rows(&self) -> store::Result<(Option<Record>, Option<Record>)> {
        self.lease.check()?;
        let view = self.storage.read(self.caller.clone()).await?;
        let success = view.get(EntityKind::Config, SUCCESS_RETENTION_KEY).await?;
        let failed = view.get(EntityKind::Config, FAILED_RETENTION_KEY).await?;
        Ok((success, failed))
    }

    /// Read the invocation cutoff before polling the request's cancellation
    /// again. The same cutoff is then used for selection and every batch.
    pub fn cutoff(&self) -> i64 {
        self.storage.owner.shared.clock.now_ms()
    }

    pub async fn run(
        self,
        success_days: Option<u32>,
        failed_days: Option<u32>,
        older_than: Option<u32>,
        dry_run: bool,
    ) -> store::Result<(u64, u64, Vec<String>)> {
        let cutoff = self.cutoff();
        self.run_at(cutoff, success_days, failed_days, older_than, dry_run)
            .await
    }

    pub async fn run_at(
        self,
        cutoff: i64,
        success_days: Option<u32>,
        failed_days: Option<u32>,
        older_than: Option<u32>,
        dry_run: bool,
    ) -> store::Result<(u64, u64, Vec<String>)> {
        let report = self
            .run_with(
                cutoff,
                EventRetention {
                    success_days,
                    failed_days,
                },
                older_than,
                dry_run,
                Arc::new(Instant::now),
                &mut |_| {},
            )
            .await?;
        Ok((
            report.pruned.runs,
            report.pruned.events,
            report.explanations,
        ))
    }
}

impl SqliteStorage {
    /// Try once, before reading policy, ages or candidates.
    pub fn begin_event_prune(
        &self,
        caller: Caller,
    ) -> std::result::Result<EventPrunePass, EventPruneAdmission> {
        let gate = self.owner.shared.prune_passes.project(&caller.project);
        {
            let mut state = gate.lock();
            if state.sealed {
                return Err(EventPruneAdmission::Stopping);
            }
            if state.unsettled {
                return Err(EventPruneAdmission::Unsettled);
            }
            if *gate.active.borrow() {
                return Err(EventPruneAdmission::Busy);
            }
            state.cancelled = false;
            // Register ownership before any child can be scheduled.
            gate.active.send_replace(true);
        }
        Ok(EventPrunePass {
            storage: self.clone(),
            caller,
            lease: Arc::new(PruneLease(gate)),
        })
    }

    /// Arm the next pass of a synthetic served fixture.
    #[cfg(any(test, feature = "test-support"))]
    pub fn hold_next_event_prune_receipt(
        &self,
        project: &str,
    ) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
        self.owner
            .shared
            .prune_passes
            .project(project)
            .hold_next_receipt()
    }

    #[cfg(test)]
    pub(super) fn before_event_prune_handover(
        &self,
        project: &str,
        probe: impl FnOnce() + Send + 'static,
    ) {
        let gate = self.owner.shared.prune_passes.project(project);
        assert!(
            gate.before_handover
                .lock()
                .expect("lock the fixture's pre-handover probe")
                .replace(Box::new(probe))
                .is_none()
        );
    }

    /// Stop admitting new passes and new batches of the current pass.
    pub fn seal_event_prune(&self, project: &str) {
        self.owner
            .shared
            .prune_passes
            .project(project)
            .lock()
            .sealed = true;
    }

    /// Called after sealing and before stopping the storage workers.
    pub async fn drain_event_prune(&self, project: &str) -> store::Result<()> {
        let gate = self.owner.shared.prune_passes.project(project);
        let mut active = gate.active.subscribe();
        #[cfg(any(test, feature = "test-support"))]
        if let Some(observer) = gate
            .observe_drain
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .take()
        {
            let _ = observer.send(());
        }
        let _ = active.wait_for(|active| !active).await;
        if gate.lock().unsettled {
            return Err(EventPruneAdmission::Unsettled.into());
        }
        Ok(())
    }

    /// The daily job's pass (R62): `prune_run_events` under the configured ages
    /// in whole days, where `None` is `never`. Returns the runs that held the
    /// deleted events, then the events.
    pub async fn prune_retained_run_events(
        &self,
        caller: Caller,
        success_days: Option<u32>,
        failed_days: Option<u32>,
    ) -> store::Result<(u64, u64)> {
        let (runs, events, _) = self
            .begin_event_prune(caller)?
            .run(success_days, failed_days, None, false)
            .await?;
        Ok((runs, events))
    }

    /// Counts candidate runs and events and returns retention explanations using
    /// read snapshots. The caller supplies an authorized project and its policy.
    pub async fn preview_run_event_prune(
        &self,
        caller: Caller,
        success_days: Option<u32>,
        failed_days: Option<u32>,
        older_than: Option<u32>,
    ) -> store::Result<(u64, u64, Vec<String>)> {
        self.reported_prune(caller, success_days, failed_days, older_than, true)
            .await
    }

    /// The prune that `preview_run_event_prune` predicts. Its counts and its
    /// explanations are of one invocation and so of one cutoff: no other read
    /// can fail the answer after events are gone. The caller supplies an
    /// authorized project and its policy.
    pub async fn apply_run_event_prune(
        &self,
        caller: Caller,
        success_days: Option<u32>,
        failed_days: Option<u32>,
        older_than: Option<u32>,
    ) -> store::Result<(u64, u64, Vec<String>)> {
        self.reported_prune(caller, success_days, failed_days, older_than, false)
            .await
    }

    async fn reported_prune(
        &self,
        caller: Caller,
        success_days: Option<u32>,
        failed_days: Option<u32>,
        older_than: Option<u32>,
        dry_run: bool,
    ) -> store::Result<(u64, u64, Vec<String>)> {
        self.begin_event_prune(caller)?
            .run(success_days, failed_days, older_than, dry_run)
            .await
    }

    /// The test entry supplies the transaction clock and accounting observer.
    #[cfg(test)]
    pub(super) async fn prune_run_events_with(
        &self,
        caller: Caller,
        configured: EventRetention,
        older_than: Option<u32>,
        dry_run: bool,
        clock: CutClock,
        observe: &mut (dyn FnMut(WriteAccounting) + Send),
    ) -> store::Result<PruneReport> {
        let pass = self.begin_event_prune(caller)?;
        pass.run_with(
            pass.cutoff(),
            configured,
            older_than,
            dry_run,
            clock,
            observe,
        )
        .await
    }
}

impl EventPrunePass {
    /// Ages use one cutoff. Rows that become eligible behind the cursor wait
    /// for another pass. A failed batch leaves earlier commits in place.
    pub(super) async fn run_with(
        &self,
        cutoff: i64,
        configured: EventRetention,
        older_than: Option<u32>,
        dry_run: bool,
        clock: CutClock,
        observe: &mut (dyn FnMut(WriteAccounting) + Send),
    ) -> store::Result<PruneReport> {
        self.lease.check()?;
        let retention = older_than.map_or(configured, |days| configured.older_than(days));
        let mut total = PruneSummary::default();
        let mut after = None;
        loop {
            self.lease.check()?;
            let selection = self
                .storage
                .select_prunable(self.caller.clone(), cutoff, retention, after, dry_run)
                .await?;
            if dry_run {
                total.runs += selection.runs.len() as u64;
                total.events += selection.events;
            } else {
                let runs: Arc<[String]> = selection.runs.into();
                let mut next = 0;
                let mut counted = false;
                while next < runs.len() {
                    self.lease.check()?;
                    let batch = self
                        .prune_batch(
                            runs.clone(),
                            next,
                            counted,
                            cutoff,
                            retention,
                            clock.clone(),
                            observe,
                        )
                        .await?;
                    next += batch.finished;
                    counted = batch.counted;
                    total.runs += batch.pruned.runs;
                    total.events += batch.pruned.events;
                }
            }
            self.lease.check()?;
            if selection.after.is_none() {
                return Ok(PruneReport {
                    pruned: total,
                    explanations: configured.explain(older_than),
                });
            }
            after = selection.after;
        }
    }

    /// One Maintenance transaction over `runs[from..]`. It is queued only after
    /// the one before it has committed (R26), and it is never rebuilt: what is
    /// left is still in the database for a later call. An unknown COMMIT is read
    /// back with every lane held, even if this caller has gone.
    #[allow(clippy::too_many_arguments, reason = "one private call site")]
    async fn prune_batch(
        &self,
        runs: Arc<[String]>,
        from: usize,
        counted: bool,
        cutoff: i64,
        retention: EventRetention,
        clock: CutClock,
        observe: &mut (dyn FnMut(WriteAccounting) + Send),
    ) -> store::Result<Batch> {
        let done = Arc::new(Mutex::new(Batch::default()));
        let staged = done.clone();
        let storage = self.storage.clone();
        let (result, accounting) = self
            .storage
            .daemon_prune_batch(
                self.caller.clone(),
                self.lease.clone(),
                Box::new(move |unit| {
                    let batch = unit.prune_runs(
                        &runs[from..],
                        counted,
                        cutoff,
                        retention,
                        &*clock,
                        &storage,
                    )?;
                    *staged
                        .lock()
                        .unwrap_or_else(std::sync::PoisonError::into_inner) = batch;
                    Ok(())
                }),
                Arc::new(BatchEvidence(done.clone())),
            )
            .await;
        if let Some(accounting) = accounting {
            observe(accounting);
        }
        result?;
        let batch = std::mem::take(
            &mut *done
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner),
        );
        Ok(batch)
    }
}

impl SqliteStorage {
    fn custody_protects_from_prune(&self, project: &str, run: &str) -> bool {
        self.life
            .as_ref()
            .and_then(|life| life.custody.get())
            .is_some_and(|owner| owner.protects_from_prune(project, run))
    }

    /// Reads only, on a pooled snapshot: the dry run goes no further than this.
    async fn select_prunable(
        &self,
        caller: Caller,
        cutoff: i64,
        retention: EventRetention,
        mut after: Option<String>,
        dry_run: bool,
    ) -> store::Result<Selection> {
        let storage = self.clone();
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
                    if let Some(found) =
                        retention::eligible(view.tx, disk, project, &run, cutoff, retention)?
                        && !(dry_run && storage.custody_protects_from_prune(project, &run))
                    {
                        let left = retention::count_events(view.tx, project, &run)?;
                        found.total_after(left)?;
                        events += left;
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
}

impl Unit<'_, '_> {
    /// Units of `prune_retained_events`, run by run, while the transaction has
    /// rows and time left. Each takes its events and one update of its run, so
    /// the budget counts both. The 20 ms are looked at between a run's
    /// validation and its delete; the first delete always runs. `counted` says
    /// that an earlier transaction of this pass already counted `runs[0]`.
    fn prune_runs(
        &mut self,
        runs: &[String],
        counted: bool,
        cutoff: i64,
        retention: EventRetention,
        clock: &(dyn Fn() -> Instant + Send + Sync),
        storage: &SqliteStorage,
    ) -> store::Result<Batch> {
        let (started, before) = (clock(), self.tx.total_changes());
        let mut batch = Batch {
            counted,
            ..Batch::default()
        };
        let mut first = true;
        for run in runs {
            loop {
                let used = self.tx.total_changes() - before;
                // One row of what is left belongs to the run update.
                let room = TRANSACTION_ROWS.saturating_sub(used).saturating_sub(1);
                if room == 0 {
                    return Ok(batch);
                }
                port(self.ensure_committable())?;
                // An earlier selection or handover cannot authorize a delete.
                // A new fragment cannot commit on this writer between this
                // check and the delete, and Stop keeps captured ranges pinned.
                if storage.custody_protects_from_prune(&self.caller.project, run) {
                    break;
                }
                let limit = STATEMENT_EVENTS.min(room as usize);
                let admit =
                    || first || clock().saturating_duration_since(started) < TRANSACTION_WORK;
                let result = self
                    .router
                    .prune_retained_events(run, cutoff, retention, limit, admit);
                let (result, change) = match self.observed(result)? {
                    Retained::Ineligible => break,
                    Retained::Deferred => return Ok(batch),
                    Retained::Pruned(result, change) => (result, change),
                };
                first = false;
                if let Some(change) = change {
                    match batch.changes.last_mut() {
                        Some(last) if (last.form, &last.key) == (change.form, &change.key) => {
                            last.after = change.after;
                        }
                        _ => batch.changes.push(change),
                    }
                }
                batch.pruned.events += result.deleted as u64;
                // The first delete counts the run, including when a later
                // transaction ends the pass without a complete report.
                if result.deleted > 0 && !batch.counted {
                    batch.pruned.runs += 1;
                    batch.counted = true;
                }
                if result.complete {
                    break;
                }
            }
            batch.finished += 1;
            batch.counted = false;
        }
        Ok(batch)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::blob::DiskBlobStore;
    use crate::sqlite::{ConnectionRole, Synchronous, agent_team_run::NativeSql, open_connection};
    use orch_core::clock::{Clock, iso_from_epoch_ms};
    use orch_core::store::Principal;
    use rusqlite::trace::{TraceEvent, TraceEventCodes};
    use rusqlite::types::Value;

    const FINISHED: i64 = 1_767_225_600_000;
    const RUNS: usize = SNAPSHOT_RUNS * 2 + 1;

    struct RetentionClock;

    impl Clock for RetentionClock {
        fn now_ms(&self) -> i64 {
            FINISHED + 91 * 86_400_000
        }

        fn now_iso(&self) -> String {
            iso_from_epoch_ms(self.now_ms())
        }
    }

    fn seed(data: &crate::data_dir::DataDir) {
        let disk = DiskBlobStore::open(data.root()).unwrap();
        let mut conn = open_connection(data, ConnectionRole::Writer, Synchronous::Normal).unwrap();
        crate::sqlite::migrations::migrate(data, &mut conn).unwrap();
        let tx = conn.transaction().unwrap();
        let mut native = NativeSql::new(&tx, &disk, "p", FINISHED);
        for index in 0..RUNS {
            let id = format!("r-{index:03}");
            let run = serde_json::from_value(serde_json::json!({
                "id": id, "task_id": "t", "agent_id": "a", "attempt": 1,
                "status": "succeeded", "started_at": "2025-12-31T00:00:00Z",
                "finished_at": "2026-01-01T00:00:00Z", "workspace_path": "/synthetic",
                "prompt": "synthetic"
            }))
            .unwrap();
            native.create(Entity::Run(Box::new(run))).unwrap();
            tx.execute(
                "INSERT INTO run_events(project_id,run_id,seq,at,type,payload)
                 VALUES('p',?1,1,0,'agent_output',?2)",
                rusqlite::params![
                    id,
                    r#"{"timestamp":"2026-01-01T00:00:00Z","type":"agent_output","data":{}}"#
                ],
            )
            .unwrap();
            tx.execute(
                "INSERT INTO results(project_id,run_id,task_id,summary,created_at)
                 VALUES('p',?1,'t','retained result',0)",
                [&id],
            )
            .unwrap();
        }
        tx.commit().unwrap();
    }

    async fn contents(storage: &SqliteStorage, caller: Caller) -> Vec<Vec<Value>> {
        await_test_result(storage, "reading retained data", async {
            storage
                .snapshot(caller)
                .await?
                .call(|view| {
                    let mut contents = Vec::new();
                    for sql in [
                        "SELECT * FROM runs ORDER BY project_id,id_form,id",
                        "SELECT * FROM run_events ORDER BY project_id,run_id,seq",
                        "SELECT * FROM results ORDER BY project_id,run_id",
                    ] {
                        let mut statement = view.tx.prepare(sql)?;
                        let columns = statement.column_count();
                        let rows = statement.query_map([], |row| {
                            (0..columns).map(|column| row.get(column)).collect()
                        })?;
                        for row in rows {
                            contents.push(row?);
                        }
                    }
                    Ok(contents)
                })
                .await
        })
        .await
        .unwrap()
    }

    #[tokio::test]
    async fn cancelling_during_the_second_dry_run_page_releases_the_reader_without_changes() {
        let (_temp, data) = crate::sqlite::test_data();
        seed(&data);
        let (entered, second_page) = oneshot::channel();
        let (release, resume) = mpsc::channel();
        let pause = Mutex::new(Some((entered, resume)));
        let pages = Arc::new(std::sync::atomic::AtomicUsize::new(0));
        let traced_pages = pages.clone();
        let storage = SqliteStorage::open(
            Arc::new(data),
            StorageOptions {
                read_connections: 1,
                clock: Arc::new(RetentionClock),
                unbounded_read_admission: true,
                reader_setup: Some(Box::new(move |connection| {
                    let mut pause = pause.lock().unwrap().take();
                    let pages = traced_pages.clone();
                    let mut scanning = false;
                    connection
                        .trace_v2(
                            TraceEventCodes::SQLITE_TRACE_STMT,
                            Some(move |event: TraceEvent<'_>| {
                                let TraceEvent::Stmt(_, sql) = event else {
                                    return;
                                };
                                if sql == "BEGIN DEFERRED" {
                                    scanning = false;
                                }
                                if scanning || !sql.starts_with("SELECT run_id FROM run_events") {
                                    return;
                                }
                                scanning = true;
                                let page = pages.fetch_add(1, Ordering::SeqCst) + 1;
                                if page == 2
                                    && let Some((entered, resume)) = pause.take()
                                    && entered.send(()).is_ok()
                                {
                                    let _ = resume.recv_timeout(TEST_WAIT);
                                }
                            }),
                        )
                        .unwrap();
                })),
                ..Default::default()
            },
        )
        .unwrap();
        let caller = Caller {
            project: "p".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        let before = contents(&storage, caller.clone()).await;
        assert_eq!(before.len(), RUNS * 3);

        let preview = || storage.preview_run_event_prune(caller.clone(), Some(90), Some(365), None);
        let mut pending = Box::pin(preview());
        // The driver can start a second scanning snapshot only after the first
        // page succeeds. Pause inside SQLite on the first scan of page two.
        await_test_result(&storage, "the second dry-run page", async {
            tokio::select! {
                entered = second_page => entered.unwrap(),
                result = &mut pending => panic!("preview ended before cancellation: {result:?}"),
            }
        })
        .await;
        assert_eq!(pages.load(Ordering::SeqCst), 2);

        // This is the storage cancellation boundary used by the owner handler.
        // Drop the in-flight future before allowing its reader to finish.
        drop(pending);
        release.send(()).unwrap();

        let report = await_test_result(&storage, "reusing the dry-run reader", preview())
            .await
            .unwrap();
        assert_eq!(report, (RUNS as u64, RUNS as u64, vec![]));
        // Two scans from the cancelled call and three from the fresh preview.
        // The trace is installed only on the original pooled connection, so
        // an untraced replacement would also fail this assertion.
        assert_eq!(pages.load(Ordering::SeqCst), 5);
        assert_eq!(contents(&storage, caller).await, before);
        await_test_result(&storage, "closing the store", storage.close())
            .await
            .unwrap();
    }
}
