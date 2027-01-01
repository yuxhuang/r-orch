//! E761 proofs over a synthetic SQLite project: leased running runs of an
//! earlier generation, a bound runtime that a start built over them, and a
//! scripted process manager. Nothing here launches a process, reaches a real
//! agent CLI or opens a real project, and nothing is dispatched.

use std::{
    collections::BTreeMap,
    future::Future,
    pin::Pin,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, AtomicUsize, Ordering},
    },
    time::Duration,
};

use async_trait::async_trait;
use orch_core::{
    clock::{ElapsedOrigin, ElapsedSample, iso_from_epoch_ms},
    process::{
        HeldChild, HeldProcessManager, HeldSpawn, IdentifiedStop, ProcessIdentity, ProcessStart,
        SpawnReservation,
    },
    store::{
        Entity, EntityKind, Lane, Record, StorageExt, UnitOfWork,
        intents::{Intent, IntentPayload, MAX_ROWS},
        leases::{
            Lease,
            restart::{ExecutionIdentity, RestartBinding},
        },
        retries::Retry,
    },
};
use orch_domain::{Agent, AgentStatus, Run, RunStatus, Task, TaskStatus};

use super::*;
use crate::{
    container::{
        assembly::ElapsedSeam, diagnostic_fixture, finish_spool::port::FinishRecord,
        restart_authority::Authority,
    },
    orchestrator::lifecycle_v2::{
        assembly::recovery_fixture as real,
        coordinator::recovery::tests::{caller, runtime as bound, seed_offline_binding},
        finish::{CommitControl, CommitFault, disposal_record_for},
    },
};

/// Above Linux's `pid_max`, so no process a test launches is ever one of these.
const PID: u32 = 5_000_000;
/// The start identity a local binding spells for `PID`: `linux:<boot>:<ticks>`.
const START: &str = "linux:synthetic-boot:1";
const BOOT: &str = "synthetic-boot";
/// The clock every settlement is written at.
const AT: i64 = 100;
/// The first retry's wait under the default scheduling: base 10 s, attempt 1.
const FIRST_DELAY_MS: i64 = 10_000;

/// What runs inside the first stop of a test, once it is asked and before it
/// answers.
type During = Box<dyn FnOnce() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send>;
/// What runs inside the next observation of a test, before it answers.
type OnObserve = Box<dyn FnOnce(u32) + Send>;

/// What the kernel would answer for a pid now, and what each stop does.
#[derive(Default)]
struct Scripted {
    seen: Mutex<BTreeMap<u32, ProcessStart>>,
    fail_observation: AtomicBool,
    observations: AtomicUsize,
    on_observe: Mutex<Option<OnObserve>>,
    /// How long a stop takes to answer, as a slow exit would.
    stop_takes: Duration,
    /// What the stop of a pid answers; `Stopped` for a pid not named.
    answers: Mutex<BTreeMap<u32, std::result::Result<IdentifiedStop, orch_core::Error>>>,
    stops: Mutex<Vec<(ProcessIdentity, Duration)>>,
    in_flight: AtomicUsize,
    most_in_flight: AtomicUsize,
    /// Run inside the first stop, once asked and before it answers.
    during: Mutex<Option<During>>,
}

impl Scripted {
    fn alive(&self, pid: u32, start: &str) {
        self.seen
            .lock()
            .unwrap()
            .insert(pid, ProcessStart::from_recorded(start).unwrap());
    }
    fn gone(&self, pid: u32) {
        self.seen.lock().unwrap().remove(&pid);
    }
    fn refuse_stop(&self, pid: u32) {
        self.answers.lock().unwrap().insert(
            pid,
            Err(orch_core::Error::other(
                "stop requested but exit unconfirmed",
            )),
        );
    }
    fn reset_observations(&self) {
        self.observations.store(0, Ordering::SeqCst);
    }
    fn observations(&self) -> usize {
        self.observations.load(Ordering::SeqCst)
    }
    fn on_next_observe(&self, act: impl FnOnce(u32) + Send + 'static) {
        *self.on_observe.lock().expect("scripted observe hook lock") = Some(Box::new(act));
    }
    fn stops(&self) -> Vec<(ProcessIdentity, Duration)> {
        self.stops.lock().unwrap().clone()
    }
}

#[async_trait]
impl HeldProcessManager for Scripted {
    async fn spawn_held(
        &self,
        _: Box<dyn SpawnReservation>,
        _: HeldSpawn<'_>,
    ) -> orch_core::Result<HeldChild> {
        panic!("a stop launched a process")
    }
    fn observe(&self, pid: u32) -> orch_core::Result<Option<ProcessStart>> {
        self.observations.fetch_add(1, Ordering::SeqCst);
        let hook = self
            .on_observe
            .lock()
            .expect("scripted observe hook lock")
            .take();
        if let Some(hook) = hook {
            hook(pid);
        }
        if self.fail_observation.load(Ordering::SeqCst) {
            return Err(orch_core::Error::other("synthetic observation fault"));
        }
        Ok(self.seen.lock().unwrap().get(&pid).cloned())
    }
    async fn stop_identified(
        &self,
        identity: &ProcessIdentity,
        grace: Duration,
    ) -> orch_core::Result<IdentifiedStop> {
        self.stops.lock().unwrap().push((identity.clone(), grace));
        let flying = self.in_flight.fetch_add(1, Ordering::SeqCst) + 1;
        self.most_in_flight.fetch_max(flying, Ordering::SeqCst);
        let during = self.during.lock().unwrap().take();
        if let Some(during) = during {
            during().await;
        }
        tokio::time::sleep(self.stop_takes).await;
        self.in_flight.fetch_sub(1, Ordering::SeqCst);
        self.answers
            .lock()
            .unwrap()
            .remove(&identity.pid)
            .unwrap_or(Ok(IdentifiedStop::Stopped))
    }
}

/// A scripted elapsed source below the real guard: one reading until a test
/// moves it backwards (directly or on a chosen sample count), which stops the
/// authority for good.
#[derive(Debug, Clone)]
struct Elapsed {
    millis: Arc<Mutex<u64>>,
    samples: Arc<AtomicUsize>,
    regress_at: Arc<Mutex<Option<usize>>>,
}

impl Default for Elapsed {
    fn default() -> Self {
        Self {
            millis: Arc::new(Mutex::new(0)),
            samples: Arc::new(AtomicUsize::new(0)),
            regress_at: Arc::new(Mutex::new(None)),
        }
    }
}

impl Elapsed {
    fn at(millis: u64) -> Self {
        Self {
            millis: Arc::new(Mutex::new(millis)),
            ..Self::default()
        }
    }
    fn regress(&self) {
        *self.millis.lock().expect("scripted elapsed lock") -= 1;
    }
    fn samples(&self) -> usize {
        self.samples.load(Ordering::SeqCst)
    }
    /// Regress the clock on the `n`th subsequent sample (1-based).
    fn regress_on_sample_after(&self, n: usize) {
        let target = self.samples() + n;
        *self
            .regress_at
            .lock()
            .expect("scripted elapsed trigger lock") = Some(target);
    }
    /// What the authority reads, through the build's own scripted seam.
    fn seam(self) -> ElapsedSeam {
        ElapsedSeam::scripted(move |session| {
            let count = self.samples.fetch_add(1, Ordering::SeqCst) + 1;
            let mut millis = self.millis.lock().expect("scripted elapsed lock");
            let mut trigger = self
                .regress_at
                .lock()
                .expect("scripted elapsed trigger lock");
            if *trigger == Some(count) {
                *trigger = None;
                *millis -= 1;
            }
            Ok(ElapsedSample {
                origin: ElapsedOrigin {
                    boot_id: BOOT.into(),
                    session: session.to_owned(),
                },
                millis: *millis,
            })
        })
    }
}

/// The earlier generation, as the next start finds it.
struct Prior {
    record: FinishRecord,
}

/// `runs` leased running runs `r1`.. of tasks `t1`.. on agents `a1`.., each on
/// a recorded process above `pid_max` with `START`, then the store closed.
/// `binding` seeds an optional `RestartBinding` for the first run beside its
/// detail and SQL `local` projection; `intent` leaves each run a pending start
/// intent; `edit` changes the rows of the earlier generation before it ends.
async fn earlier(
    path: &std::path::Path,
    runs: u32,
    binding: Option<ExecutionIdentity>,
    intent: bool,
    edit: impl FnOnce(&mut dyn UnitOfWork, &Lease) -> orch_core::store::Result<()> + Send + 'static,
) -> Prior {
    let holder = real::data(path);
    let (store, _) = real::sqlite(&holder);
    let authority = Authority::begin(store.clone(), caller()).await.unwrap();
    let storage = authority.storage(&caller()).unwrap();
    let mut leases = Vec::new();
    let mut record = None;
    for n in 1..=runs {
        let (run, task, agent) = (format!("r{n}"), format!("t{n}"), format!("a{n}"));
        let seeded = disposal_record_for(storage.as_ref(), "proj", &run, &task, &agent).await;
        let (pid, start, add_intent) = (PID + n - 1, START.to_owned(), intent);
        let lease = storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Run, &run)?.unwrap();
                let Entity::Run(mut edit) = row.entity else {
                    unreachable!()
                };
                edit.pid = Some(pid);
                edit.process_start = Some(start);
                unit.update(Entity::Run(edit), row.revision)?;
                if add_intent {
                    unit.add_intent(&IntentPayload::ProcessStart { run: run.clone() }, 0)?;
                }
                unit.get_lease(&task)?
                    .ok_or(orch_core::store::StoreError::StaleEpoch)
            })
            .await
            .unwrap();
        leases.push(lease);
        record = Some(seeded);
    }
    let first = leases[0].clone();
    storage
        .transaction(caller(), Lane::Entities, move |unit| edit(unit, &first))
        .await
        .unwrap();
    let session = authority.session.sequence;
    drop(storage);
    store.close().await.unwrap();
    drop(authority);
    if let Some(evidence) = binding {
        let binding = RestartBinding {
            lease: leases[0].clone(),
            session,
            evidence,
        };
        let holder = holder.clone();
        tokio::task::spawn_blocking(move || seed_offline_binding(&holder, true, &binding))
            .await
            .unwrap();
    }
    drop(holder);
    Prior {
        record: record.expect("at least one run"),
    }
}

/// The same store reopened by a new generation: its start judges the earlier
/// leases (R41), then the test stops it.
struct Started {
    runtime: Runtime,
    storage: Arc<dyn orch_core::store::Storage>,
    store: Arc<real::SqliteStorage>,
    control: CommitControl,
    process: Arc<Scripted>,
    _fixture: diagnostic_fixture::Fixture,
    _root: tempfile::TempDir,
}

async fn restart(
    root: tempfile::TempDir,
    process: Scripted,
    elapsed: Option<Elapsed>,
    parked: Option<FinishRecord>,
) -> Started {
    let holder = real::data(&root.path().join("recovery-data"));
    let (store, control) = real::sqlite(&holder);
    // The store keeps its own share of the directory from here on.
    drop(holder);
    let authority = match elapsed.map(Elapsed::seam) {
        Some(ElapsedSeam {
            source: Some(source),
        }) => Authority::begin_with_source(store.clone(), caller(), source)
            .await
            .unwrap(),
        _ => Authority::begin(store.clone(), caller()).await.unwrap(),
    };
    let storage = authority.storage(&caller()).unwrap();
    let fixture = diagnostic_fixture::Fixture::new("memory").await;
    let ports = diagnostic_fixture::native_runtime_ports(fixture.root.path()).await;
    if let Some(record) = parked {
        ports.spool.persist(record).await.unwrap();
    }
    let process = Arc::new(process);
    let runtime = bound(
        &fixture,
        ports,
        Arc::new(authority),
        process.clone(),
        Arc::new(orch_core::test_support::FixedClock::at(AT)),
    )
    .await;
    Started {
        runtime,
        storage,
        store,
        control,
        process,
        _fixture: fixture,
        _root: root,
    }
}

impl Started {
    async fn close(self) {
        drop(self.close_and_keep_root().await);
    }

    async fn close_and_keep_root(self) -> tempfile::TempDir {
        let Self {
            runtime,
            storage,
            store,
            control,
            process,
            _fixture,
            _root,
        } = self;
        drop((runtime, storage, control, process));
        store.close().await.unwrap();
        drop(_fixture);
        _root
    }
}

/// The rows a settlement may write, for run `n`.
#[derive(Debug, Clone, PartialEq)]
struct Rows {
    run: Record,
    task: Record,
    agent: Record,
    lease: Option<Lease>,
    retry: Option<Retry>,
    intents: Vec<Intent>,
}

async fn rows(storage: &Arc<dyn orch_core::store::Storage>, n: u32) -> Rows {
    let view = storage.read(caller()).await.unwrap();
    let (run, task, agent) = (
        view.get(EntityKind::Run, &format!("r{n}"))
            .await
            .unwrap()
            .unwrap(),
        view.get(EntityKind::Task, &format!("t{n}"))
            .await
            .unwrap()
            .unwrap(),
        view.get(EntityKind::Agent, &format!("a{n}"))
            .await
            .unwrap()
            .unwrap(),
    );
    let lease = view.read_lease(&format!("t{n}")).await.unwrap();
    let retry = view.read_retry(&format!("t{n}")).await.unwrap();
    // The pending intents that name this run; another run's are not its rows.
    let run_id = format!("r{n}");
    let intents = view
        .read_pending_intents(0, MAX_ROWS)
        .await
        .unwrap()
        .into_iter()
        .filter(|intent| {
            matches!(
                &intent.payload,
                IntentPayload::ProcessStart { run } if *run == run_id
            )
        })
        .collect();
    Rows {
        run,
        task,
        agent,
        lease,
        retry,
        intents,
    }
}

fn run(row: &Rows) -> &Run {
    let Entity::Run(run) = &row.run.entity else {
        unreachable!()
    };
    run
}

fn task(row: &Rows) -> &Task {
    let Entity::Task(task) = &row.task.entity else {
        unreachable!()
    };
    task
}

fn agent(row: &Rows) -> &Agent {
    let Entity::Agent(agent) = &row.agent.entity else {
        unreachable!()
    };
    agent
}

fn case(n: u32, pid: RecordedPid) -> Case {
    Case {
        run: format!("r{n}"),
        task: format!("t{n}"),
        pid,
    }
}

fn recorded(pid: u32) -> RecordedPid {
    RecordedPid::Recorded(pid)
}

fn identity(pid: u32) -> ProcessIdentity {
    ProcessIdentity {
        pid,
        start: ProcessStart::from_recorded(START).unwrap(),
    }
}

fn local() -> ExecutionIdentity {
    ExecutionIdentity::Local {
        boot_id: BOOT.into(),
        pid: PID,
        start_ticks: 1,
    }
}

/// Run `edit` as one unit over `storage`, inside the first stop of `started`.
fn edit_during_stop(
    started: &Started,
    edit: impl FnOnce(&mut dyn UnitOfWork) -> orch_core::store::Result<()> + Send + 'static,
) {
    let storage = started.storage.clone();
    *started.process.during.lock().unwrap() = Some(Box::new(move || {
        Box::pin(async move {
            storage
                .transaction(caller(), Lane::Entities, edit)
                .await
                .unwrap();
        })
    }));
}

/// Run `act` once inside the first stop of `started`, before it answers.
fn act_during_stop(started: &Started, act: impl FnOnce() + Send + 'static) {
    *started.process.during.lock().unwrap() = Some(Box::new(move || {
        Box::pin(async move {
            act();
        })
    }));
}

/// B and C for a run that was stopped: the run is cancelled under the clock
/// with its identity kept, its lease released, its task back to the queue or
/// failed, its agent free and its start intent complete.
fn assert_settled(
    before: &Rows,
    after: &Rows,
    pid: u32,
    task_status: TaskStatus,
    retry: Option<(u32, i64)>,
) {
    assert_eq!(run(after).status, RunStatus::Cancelled);
    assert_eq!(
        run(after).finished_at.as_deref(),
        Some(iso_from_epoch_ms(AT).as_str())
    );
    assert_eq!(
        (run(after).pid, run(after).process_start.as_deref()),
        (Some(pid), Some(START)),
        "the settlement rewrote the identity"
    );
    assert!(after.lease.is_none(), "the lease was not released");
    assert_eq!(task(after).status, task_status);
    assert_eq!(after.retry.as_ref().map(|r| (r.attempt, r.due_at)), retry);
    assert_eq!(agent(after).status, AgentStatus::Idle);
    assert_eq!(agent(after).current_task, None);
    assert!(
        after.intents.is_empty(),
        "the start intent is still pending"
    );
    assert_ne!(after.run.revision, before.run.revision);
}

fn assert_untouched(before: &Rows, after: &Rows) {
    assert_eq!(after, before, "a case left in place wrote something");
}

/// A: the stop asks for exactly the recorded identity under the shared grace,
/// with and without an optional local `RestartBinding` (both variants carry
/// the SQL `local` projection compared against decoded run detail by SQLite's
/// run read). B: the original is confirmed gone, then one transaction settles
/// it. C: an owned task is retried, never cancelled.
#[tokio::test]
async fn an_identified_local_survivor_is_stopped_under_the_shared_grace_and_settled() {
    for binding in [None, Some(local())] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("recovery-data");
        earlier(&path, 1, binding, true, |_, _| Ok(())).await;
        let process = Scripted::default();
        process.alive(PID, START);
        let started = restart(root, process, None, None).await;
        assert_eq!(started.runtime.drain().await.restart_remaining, 1);
        let before = rows(&started.storage, 1).await;
        assert_eq!(task(&before).status, TaskStatus::InProgress);

        let report = started.runtime.shutdown().await;

        assert_eq!(
            report.survivors,
            Survivors {
                settled: vec![case(1, recorded(PID))],
                open: vec![],
                inventory_failed: false,
            }
        );
        assert_eq!(
            (report.restart_remaining, report.failed),
            (0, 0),
            "{report:?}"
        );
        assert_eq!(
            started.process.stops(),
            vec![(identity(PID), SURVIVOR_GRACE)]
        );
        assert_settled(
            &before,
            &rows(&started.storage, 1).await,
            PID,
            TaskStatus::Retrying,
            Some((2, AT + FIRST_DELAY_MS)),
        );
        started.close().await;
    }
}

/// C: an owned task out of attempts fails, as 1.0's shutdown had it, and
/// schedules nothing.
#[tokio::test]
async fn an_owned_task_out_of_attempts_fails_and_schedules_no_retry() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("recovery-data");
    earlier(&path, 1, None, true, |unit, _| {
        let row = unit.get(EntityKind::Task, "t1")?.unwrap();
        let Entity::Task(mut task) = row.entity else {
            unreachable!()
        };
        task.max_attempts = 1;
        unit.update(Entity::Task(task), row.revision)?;
        Ok(())
    })
    .await;
    let process = Scripted::default();
    process.alive(PID, START);
    let started = restart(root, process, None, None).await;
    let before = rows(&started.storage, 1).await;

    let report = started.runtime.shutdown().await;

    assert_eq!(report.survivors.settled, vec![case(1, recorded(PID))]);
    assert!(report.survivors.open.is_empty());
    assert_settled(
        &before,
        &rows(&started.storage, 1).await,
        PID,
        TaskStatus::Failed,
        None,
    );
    started.close().await;
}

#[tokio::test]
async fn survivor_shutdown_retry_uses_zero_based_delay_and_survives_restart() {
    for (attempt, expected_retry) in [
        (1, Some((2, 10_000))),
        (2, Some((3, 20_000))),
        (6, Some((7, 300_000))),
        (7, None),
    ] {
        let root = tempfile::tempdir().expect("private shutdown project");
        let path = root.path().join("recovery-data");
        earlier(&path, 1, None, true, move |unit, lease| {
            let row = unit
                .get(EntityKind::Task, &lease.task)?
                .expect("seeded task");
            let Entity::Task(mut task) = row.entity else {
                unreachable!()
            };
            task.attempts = attempt;
            task.max_attempts = 7;
            unit.update(Entity::Task(task), row.revision)?;
            let row = unit.get(EntityKind::Run, &lease.run)?.expect("seeded run");
            let Entity::Run(mut run) = row.entity else {
                unreachable!()
            };
            run.attempt = attempt;
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await;
        let process = Scripted::default();
        process.alive(PID, START);
        let started = restart(root, process, None, None).await;
        let before = rows(&started.storage, 1).await;
        let report = started.runtime.shutdown().await;
        assert_eq!(report.survivors.settled, vec![case(1, recorded(PID))]);
        assert!(report.survivors.open.is_empty());
        let settled = rows(&started.storage, 1).await;
        assert_settled(
            &before,
            &settled,
            PID,
            if expected_retry.is_some() {
                TaskStatus::Retrying
            } else {
                TaskStatus::Failed
            },
            expected_retry.map(|(next, delay)| (next, AT + delay)),
        );
        assert_eq!(task(&settled).attempts, attempt);

        let root = started.close_and_keep_root().await;
        let restarted = restart(root, Scripted::default(), None, None).await;
        let report = restarted.runtime.shutdown().await;
        assert_eq!(report.survivors, Survivors::default());
        assert_eq!(rows(&restarted.storage, 1).await, settled);
        restarted.close().await;
    }
}

/// B: `NotRunning` and `Replaced` both establish that the original is gone. A
/// pid that is nobody's, or another process's, is never signalled; a stop that
/// answers `Replaced` settles the same way.
#[tokio::test]
async fn a_process_found_gone_or_replaced_is_settled_and_a_replacement_is_never_signalled() {
    for (seen, answer, stops) in [
        (None, IdentifiedStop::Stopped, 0),
        (Some("linux:synthetic-boot:2"), IdentifiedStop::Stopped, 0),
        (Some(START), IdentifiedStop::Replaced, 1),
    ] {
        let root = tempfile::tempdir().unwrap();
        let path = root.path().join("recovery-data");
        earlier(&path, 1, None, true, |_, _| Ok(())).await;
        let process = Scripted::default();
        process.alive(PID, START);
        let started = restart(root, process, None, None).await;
        assert_eq!(started.runtime.drain().await.restart_remaining, 1);
        let before = rows(&started.storage, 1).await;
        // The kernel's answer moved after the start: a pid reused, a process
        // that ended on its own, or a stop that finds the pid replaced.
        match seen {
            Some(start) => started.process.alive(PID, start),
            None => started.process.gone(PID),
        }
        if stops == 1 {
            started
                .process
                .answers
                .lock()
                .unwrap()
                .insert(PID, Ok(answer));
        }

        let report = started.runtime.shutdown().await;

        assert_eq!(
            report.survivors.settled,
            vec![case(1, recorded(PID))],
            "{seen:?}"
        );
        assert!(report.survivors.open.is_empty(), "{seen:?}");
        assert_eq!(started.process.stops().len(), stops, "{seen:?}");
        assert_eq!(report.restart_remaining, 0, "{seen:?}");
        assert_settled(
            &before,
            &rows(&started.storage, 1).await,
            PID,
            TaskStatus::Retrying,
            Some((2, AT + FIRST_DELAY_MS)),
        );
        started.close().await;
    }
}

/// B: an exit that stays unconfirmed leaves every row and the lease as they
/// were, and the case is named. Nothing else fails: the count of earlier
/// leases is what makes the stop report 1.
#[tokio::test]
async fn an_unconfirmed_exit_leaves_the_rows_and_the_lease_untouched() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("recovery-data");
    earlier(&path, 1, None, true, |_, _| Ok(())).await;
    let process = Scripted::default();
    process.alive(PID, START);
    process.refuse_stop(PID);
    let started = restart(root, process, None, None).await;
    let before = rows(&started.storage, 1).await;

    let report = started.runtime.shutdown().await;

    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![],
            open: vec![Open {
                case: case(1, recorded(PID)),
                reason: Reason::ExitUnconfirmed,
            }],
            inventory_failed: false,
        }
    );
    assert_eq!((report.restart_remaining, report.failed), (1, 0));
    assert_eq!(
        started.process.stops(),
        vec![(identity(PID), SURVIVOR_GRACE)]
    );
    assert_untouched(&before, &rows(&started.storage, 1).await);
    started.close().await;
}

/// B: a process that cannot be observed is not signalled and nothing is written.
#[tokio::test]
async fn an_observation_error_never_signals_and_leaves_everything_untouched() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("recovery-data");
    earlier(&path, 1, None, true, |_, _| Ok(())).await;
    let process = Scripted::default();
    process.alive(PID, START);
    let started = restart(root, process, None, None).await;
    let before = rows(&started.storage, 1).await;
    started
        .process
        .fail_observation
        .store(true, Ordering::SeqCst);

    let report = started.runtime.shutdown().await;

    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![],
            open: vec![Open {
                case: case(1, recorded(PID)),
                reason: Reason::Observation,
            }],
            inventory_failed: false,
        }
    );
    assert!(
        started.process.stops().is_empty(),
        "an unobserved pid was signalled"
    );
    assert_eq!((report.restart_remaining, report.failed), (1, 0));
    assert_untouched(&before, &rows(&started.storage, 1).await);
    started.close().await;
}

/// B: ownership is rechecked in the settlement's own unit. A recorded identity
/// that changes while the process is being stopped contradicts the judgment:
/// the unit refuses, the rows and the lease stay, and the case is named.
#[tokio::test]
async fn a_recorded_identity_that_changes_before_the_settlement_refuses_it() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("recovery-data");
    earlier(&path, 1, None, true, |_, _| Ok(())).await;
    let process = Scripted::default();
    process.alive(PID, START);
    let started = restart(root, process, None, None).await;
    let before = rows(&started.storage, 1).await;
    edit_during_stop(&started, |unit| {
        let row = unit.get(EntityKind::Run, "r1")?.unwrap();
        let Entity::Run(mut run) = row.entity else {
            unreachable!()
        };
        run.process_start = Some("linux:synthetic-boot:2".into());
        unit.update(Entity::Run(run), row.revision)?;
        Ok(())
    });

    let report = started.runtime.shutdown().await;

    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![],
            open: vec![Open {
                case: case(1, recorded(PID)),
                reason: Reason::RecordsDisagree,
            }],
            inventory_failed: false,
        }
    );
    assert_eq!((report.restart_remaining, report.failed), (1, 0));
    let after = rows(&started.storage, 1).await;
    // Only the edit itself: the run still stands with its lease and its task.
    assert_eq!(run(&after).status, RunStatus::Running);
    assert_eq!(
        run(&after).process_start.as_deref(),
        Some("linux:synthetic-boot:2")
    );
    assert_eq!(after.lease, before.lease);
    assert_eq!(
        (after.task, after.agent, after.retry, after.intents),
        (before.task, before.agent, before.retry, before.intents)
    );
    started.close().await;
}

/// B: a lost restart authority settles nothing. The elapsed reading moves back
/// while the process is being stopped; the next sample stops the authority,
/// the unit is refused before it is queued, and the case is named.
#[tokio::test]
async fn a_lost_restart_authority_leaves_the_rows_and_the_lease_untouched() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("recovery-data");
    earlier(&path, 1, None, true, |_, _| Ok(())).await;
    let elapsed = Elapsed::at(1_000);
    let process = Scripted::default();
    process.alive(PID, START);
    let started = restart(root, process, Some(elapsed.clone()), None).await;
    let before = rows(&started.storage, 1).await;
    act_during_stop(&started, move || elapsed.regress());

    let report = started.runtime.shutdown().await;

    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![],
            open: vec![Open {
                case: case(1, recorded(PID)),
                reason: Reason::Authority,
            }],
            inventory_failed: false,
        }
    );
    assert_eq!(report.restart_remaining, 1);
    assert_untouched(&before, &rows(&started.storage, 1).await);
    started.close().await;
}

/// B: the settlement is one transaction. A commit that rolls back once the
/// process is stopped leaves every row and the lease as they were.
#[tokio::test]
async fn a_settlement_that_does_not_commit_changes_nothing() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("recovery-data");
    earlier(&path, 1, None, true, |_, _| Ok(())).await;
    let process = Scripted::default();
    process.alive(PID, START);
    let started = restart(root, process, None, None).await;
    let before = rows(&started.storage, 1).await;
    let control = started.control.clone();
    act_during_stop(&started, move || {
        control.arm(CommitFault::RolledBackUnknown).unwrap()
    });

    let report = started.runtime.shutdown().await;

    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![],
            open: vec![Open {
                case: case(1, recorded(PID)),
                reason: Reason::Settlement,
            }],
            inventory_failed: false,
        }
    );
    assert_eq!((report.restart_remaining, report.failed), (1, 0));
    assert_untouched(&before, &rows(&started.storage, 1).await);
    started.close().await;
}

/// C under R41's transfer rule: a task proven transferred to another agent is
/// freed to `todo` with its assignment, edits and history, and no retry is
/// written for it; the original agent is freed and the new one is not touched.
#[tokio::test]
async fn a_proven_transfer_frees_the_task_and_writes_no_retry() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("recovery-data");
    earlier(&path, 1, None, true, |unit, _| {
        let row = unit.get(EntityKind::Task, "t1")?.unwrap();
        let Entity::Task(mut task) = row.entity else {
            unreachable!()
        };
        task.title = "edited before the stop".into();
        task.assignee = Some("a2".into());
        unit.update(Entity::Task(task), row.revision)?;
        let mut other = orch_core::test_support::make_agent();
        other.id = "a2".into();
        other.name = "second".into();
        other.status = AgentStatus::Idle;
        other.current_task = None;
        unit.create(Entity::Agent(Box::new(other)))?;
        Ok(())
    })
    .await;
    let process = Scripted::default();
    process.alive(PID, START);
    let started = restart(root, process, None, None).await;
    let before = rows(&started.storage, 1).await;
    let other = async {
        let view = started.storage.read(caller()).await.unwrap();
        view.get(EntityKind::Agent, "a2").await.unwrap().unwrap()
    }
    .await;

    let report = started.runtime.shutdown().await;

    assert_eq!(report.survivors.settled, vec![case(1, recorded(PID))]);
    assert!(report.survivors.open.is_empty());
    assert_eq!(report.restart_remaining, 0);
    let after = rows(&started.storage, 1).await;
    assert_eq!(run(&after).status, RunStatus::Cancelled);
    assert!(after.lease.is_none());
    assert_eq!(task(&after).status, TaskStatus::Todo);
    assert_eq!(task(&after).assignee.as_deref(), Some("a2"));
    assert_eq!(task(&after).title, "edited before the stop");
    assert_eq!(task(&after).attempts, task(&before).attempts);
    assert!(after.retry.is_none(), "a transfer scheduled a retry");
    assert_eq!(agent(&after).status, AgentStatus::Idle);
    assert_eq!(agent(&after).current_task, None);
    let view = started.storage.read(caller()).await.unwrap();
    assert_eq!(
        view.get(EntityKind::Agent, "a2").await.unwrap().unwrap(),
        other
    );
    drop(view);
    started.close().await;
}

/// C: where R41's ownership test does not hold, the task and the agent are
/// left exactly as they were; the run is still cancelled and its lease released.
#[tokio::test]
async fn a_task_r41_does_not_own_is_left_as_it_was() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("recovery-data");
    earlier(&path, 1, None, true, |unit, _| {
        let row = unit.get(EntityKind::Agent, "a1")?.unwrap();
        let Entity::Agent(mut agent) = row.entity else {
            unreachable!()
        };
        agent.current_task = None;
        unit.update(Entity::Agent(agent), row.revision)?;
        Ok(())
    })
    .await;
    let process = Scripted::default();
    process.alive(PID, START);
    let started = restart(root, process, None, None).await;
    let before = rows(&started.storage, 1).await;

    let report = started.runtime.shutdown().await;

    assert_eq!(report.survivors.settled, vec![case(1, recorded(PID))]);
    assert!(report.survivors.open.is_empty());
    assert_eq!(report.restart_remaining, 0);
    let after = rows(&started.storage, 1).await;
    assert_eq!(run(&after).status, RunStatus::Cancelled);
    assert!(after.lease.is_none());
    assert_eq!(task(&after).status, TaskStatus::InProgress);
    assert_eq!(
        (after.task, after.agent, after.retry),
        (before.task, before.agent, before.retry)
    );
    started.close().await;
}

/// D: a run in protected custody, here behind a finish parked for another
/// lineage, is neither signalled nor settled, and is named.
#[tokio::test]
async fn a_run_in_protected_custody_is_neither_signalled_nor_settled() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("recovery-data");
    let mut prior = earlier(&path, 1, None, true, |_, _| Ok(())).await;
    prior.record.lineage = "earlier-synthetic-lineage".into();
    let process = Scripted::default();
    process.alive(PID, START);
    let started = restart(root, process, None, Some(prior.record)).await;
    assert_eq!(started.runtime.drain().await.restart_remaining, 1);
    let before = rows(&started.storage, 1).await;

    let report = started.runtime.shutdown().await;

    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![],
            open: vec![Open {
                case: case(1, recorded(PID)),
                reason: Reason::ProtectedCustody,
            }],
            inventory_failed: false,
        }
    );
    assert_eq!((report.restart_remaining, report.failed), (1, 0));
    assert!(
        started.process.stops().is_empty(),
        "a protected run was signalled"
    );
    assert_untouched(&before, &rows(&started.storage, 1).await);
    started.close().await;
}

/// D: a remote run, here one whose `local` is a peer's discovery record, is
/// refused by R41's stored facts before any process is observed, and is named.
#[tokio::test]
async fn a_remote_run_is_refused_by_the_stored_facts_and_left_alone() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("recovery-data");
    earlier(
        &path,
        1,
        Some(ExecutionIdentity::Peer {
            alias: "peer-1".into(),
            execution_key: "exec-1".into(),
            session: "session-1".into(),
        }),
        false,
        |_, _| Ok(()),
    )
    .await;
    let process = Scripted::default();
    process.alive(PID, START);
    let started = restart(root, process, None, None).await;
    assert_eq!(started.runtime.drain().await.restart_remaining, 1);
    let before = rows(&started.storage, 1).await;

    let report = started.runtime.shutdown().await;

    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![],
            open: vec![Open {
                case: case(1, recorded(PID)),
                reason: Reason::RecordsDisagree,
            }],
            inventory_failed: false,
        }
    );
    assert_eq!((report.restart_remaining, report.failed), (1, 0));
    assert!(
        started.process.stops().is_empty(),
        "a remote run was signalled"
    );
    assert_untouched(&before, &rows(&started.storage, 1).await);
    started.close().await;
}

/// Clarification 1: several survivors share one grace. Three slow exits, each
/// as long as the next, are asked side by side, and the stop waits for them
/// about as long as for one.
#[tokio::test]
async fn several_survivors_are_stopped_side_by_side_under_one_grace() {
    const SLOW: Duration = Duration::from_millis(300);
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("recovery-data");
    earlier(&path, 3, None, true, |_, _| Ok(())).await;
    let mut process = Scripted::default();
    for n in 0..3 {
        process.alive(PID + n, START);
    }
    process.stop_takes = SLOW;
    let started = restart(root, process, None, None).await;
    assert_eq!(started.runtime.drain().await.restart_remaining, 3);
    let before = [
        rows(&started.storage, 1).await,
        rows(&started.storage, 2).await,
        rows(&started.storage, 3).await,
    ];

    let report = started.runtime.shutdown().await;

    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![
                case(1, recorded(PID)),
                case(2, recorded(PID + 1)),
                case(3, recorded(PID + 2))
            ],
            open: vec![],
            inventory_failed: false,
        }
    );
    assert_eq!((report.restart_remaining, report.failed), (0, 0));
    assert_eq!(started.process.most_in_flight.load(Ordering::SeqCst), 3);
    let mut asked = started.process.stops();
    asked.sort_by_key(|(identity, _)| identity.pid);
    assert_eq!(
        asked,
        vec![
            (identity(PID), SURVIVOR_GRACE),
            (identity(PID + 1), SURVIVOR_GRACE),
            (identity(PID + 2), SURVIVOR_GRACE),
        ]
    );
    for (n, before) in before.into_iter().enumerate() {
        let n = u32::try_from(n).unwrap() + 1;
        assert_settled(
            &before,
            &rows(&started.storage, n).await,
            PID + n - 1,
            TaskStatus::Retrying,
            Some((2, AT + FIRST_DELAY_MS)),
        );
    }
    started.close().await;
}

/// Reporting: a stop that cannot settle one of two survivors names that case
/// and nothing else, with as many names as earlier leases left.
#[tokio::test]
async fn a_stop_names_each_case_it_leaves_open_and_nothing_else() {
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("recovery-data");
    earlier(&path, 2, None, true, |_, _| Ok(())).await;
    let process = Scripted::default();
    process.alive(PID, START);
    process.alive(PID + 1, START);
    process.refuse_stop(PID);
    let started = restart(root, process, None, None).await;
    let before = [
        rows(&started.storage, 1).await,
        rows(&started.storage, 2).await,
    ];

    let report = started.runtime.shutdown().await;

    assert_eq!(report.survivors.settled, vec![case(2, recorded(PID + 1))]);
    assert_eq!(
        report.survivors.open,
        vec![Open {
            case: case(1, recorded(PID)),
            reason: Reason::ExitUnconfirmed,
        }]
    );
    assert_eq!(report.survivors.open.len(), report.restart_remaining);
    assert_eq!(report.failed, 0);
    assert_untouched(&before[0], &rows(&started.storage, 1).await);
    assert_settled(
        &before[1],
        &rows(&started.storage, 2).await,
        PID + 1,
        TaskStatus::Retrying,
        Some((2, AT + FIRST_DELAY_MS)),
    );
    started.close().await;
}

/// Captures structured tracing events emitted by `Survivors::tell` so tests
/// can verify the logged fields without stdout or external subscribers.
#[derive(Default, Clone)]
struct CapturedLogs(Arc<Mutex<Vec<BTreeMap<String, String>>>>);

impl CapturedLogs {
    fn events(&self) -> Vec<BTreeMap<String, String>> {
        self.0.lock().expect("captured log lock").clone()
    }
}

struct FieldVisitor(BTreeMap<String, String>);

impl tracing::field::Visit for FieldVisitor {
    fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
        self.0.insert(field.name().to_owned(), format!("{value:?}"));
    }
    fn record_str(&mut self, field: &tracing::field::Field, value: &str) {
        self.0.insert(field.name().to_owned(), value.to_owned());
    }
    fn record_u64(&mut self, field: &tracing::field::Field, value: u64) {
        self.0.insert(field.name().to_owned(), value.to_string());
    }
}

impl tracing::Subscriber for CapturedLogs {
    fn enabled(&self, _metadata: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _span: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _span: &tracing::span::Id, _values: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _span: &tracing::span::Id, _follows: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        let mut visitor = FieldVisitor(BTreeMap::new());
        event.record(&mut visitor);
        self.0.lock().expect("captured log lock").push(visitor.0);
    }
    fn enter(&self, _span: &tracing::span::Id) {}
    fn exit(&self, _span: &tracing::span::Id) {}
}

/// SR-1: if restart authority is lost while checking a later lease after an
/// earlier lease already passed eligibility and was queued, neither survivor
/// is observed or signalled during shutdown, both are reported with their
/// recorded pids, and every row and lease stays untouched.
#[tokio::test]
async fn authority_lost_while_checking_a_later_lease_never_signals_an_earlier_queued_survivor() {
    let root = tempfile::tempdir().expect("tempdir for queue loss test");
    let path = root.path().join("recovery-data");
    earlier(&path, 2, None, true, |_, _| Ok(())).await;
    let elapsed = Elapsed::at(1_000);
    let process = Scripted::default();
    process.alive(PID, START);
    process.alive(PID + 1, START);
    let started = restart(root, process, Some(elapsed.clone()), None).await;
    assert_eq!(started.runtime.drain().await.restart_remaining, 2);
    let before = [
        rows(&started.storage, 1).await,
        rows(&started.storage, 2).await,
    ];
    started.process.reset_observations();
    // Sample 1: r1 pre-eligibility sample_stop.
    // Sample 2: r1 fenced inspect -> r1 passes eligibility and enters `eligible`.
    // Sample 3: r2 pre-eligibility sample_stop -> regresses and latches loss!
    let base_samples = elapsed.samples();
    elapsed.regress_on_sample_after(3);

    let report = started.runtime.shutdown().await;

    assert!(
        elapsed.samples() >= base_samples + 3,
        "test must reach r2's eligibility sample after queueing r1"
    );
    assert_eq!(
        started.process.observations(),
        0,
        "queued survivor must not be observed after known authority loss"
    );
    assert!(
        started.process.stops().is_empty(),
        "queued survivor must never be signalled after known authority loss"
    );
    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![],
            open: vec![
                Open {
                    case: case(1, recorded(PID)),
                    reason: Reason::Authority,
                },
                Open {
                    case: case(2, recorded(PID + 1)),
                    reason: Reason::Authority,
                },
            ],
            inventory_failed: false,
        }
    );
    assert_eq!((report.restart_remaining, report.failed), (2, 0));
    assert_untouched(&before[0], &rows(&started.storage, 1).await);
    assert_untouched(&before[1], &rows(&started.storage, 2).await);
    started.close().await;
}

/// SR-1: if restart authority is lost right after observing a matching pid and
/// before `stop_identified` is called, the signal admission check refuses the
/// stop and never signals that survivor or any queued sibling.
#[tokio::test]
async fn authority_lost_between_observation_and_stop_never_signals() {
    let root = tempfile::tempdir().expect("tempdir for observation boundary loss test");
    let path = root.path().join("recovery-data");
    earlier(&path, 2, None, true, |_, _| Ok(())).await;
    let elapsed = Elapsed::at(1_000);
    let process = Scripted::default();
    process.alive(PID, START);
    process.alive(PID + 1, START);
    let started = restart(root, process, Some(elapsed.clone()), None).await;
    assert_eq!(started.runtime.drain().await.restart_remaining, 2);
    let before = [
        rows(&started.storage, 1).await,
        rows(&started.storage, 2).await,
    ];
    started.process.reset_observations();
    let trigger = elapsed.clone();
    started.process.on_next_observe(move |pid| {
        assert_eq!(pid, PID, "first observation must be r1");
        trigger.regress();
    });

    let report = started.runtime.shutdown().await;

    assert_eq!(
        started.process.observations(),
        1,
        "only r1 was observed before authority loss stopped the wave"
    );
    assert!(
        started.process.stops().is_empty(),
        "no process may be signalled once authority is lost before stop admission"
    );
    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![],
            open: vec![
                Open {
                    case: case(1, recorded(PID)),
                    reason: Reason::Authority,
                },
                Open {
                    case: case(2, recorded(PID + 1)),
                    reason: Reason::Authority,
                },
            ],
            inventory_failed: false,
        }
    );
    assert_eq!((report.restart_remaining, report.failed), (2, 0));
    assert_untouched(&before[0], &rows(&started.storage, 1).await);
    assert_untouched(&before[1], &rows(&started.storage, 2).await);
    started.close().await;
}

/// SR-1: if restart authority is lost while one survivor's stop is starting in
/// the wave, a queued sibling that has not yet been admitted is neither
/// observed nor signalled, and nothing settles.
#[tokio::test]
async fn authority_lost_during_one_stop_never_signals_a_queued_sibling() {
    let root = tempfile::tempdir().expect("tempdir for queued sibling loss test");
    let path = root.path().join("recovery-data");
    earlier(&path, 2, None, true, |_, _| Ok(())).await;
    let elapsed = Elapsed::at(1_000);
    let mut process = Scripted::default();
    process.alive(PID, START);
    process.alive(PID + 1, START);
    process.stop_takes = Duration::from_millis(50);
    let started = restart(root, process, Some(elapsed.clone()), None).await;
    assert_eq!(started.runtime.drain().await.restart_remaining, 2);
    let before = [
        rows(&started.storage, 1).await,
        rows(&started.storage, 2).await,
    ];
    started.process.reset_observations();
    act_during_stop(&started, move || elapsed.regress());

    let report = started.runtime.shutdown().await;

    assert_eq!(
        started.process.stops(),
        vec![(identity(PID), SURVIVOR_GRACE)],
        "queued sibling r2 must not be signalled after r1's stop saw authority loss"
    );
    assert_eq!(
        started.process.observations(),
        1,
        "queued sibling r2 must not even be observed after authority loss"
    );
    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![],
            open: vec![
                Open {
                    case: case(1, recorded(PID)),
                    reason: Reason::Authority,
                },
                Open {
                    case: case(2, recorded(PID + 1)),
                    reason: Reason::Authority,
                },
            ],
            inventory_failed: false,
        }
    );
    assert_eq!((report.restart_remaining, report.failed), (2, 0));
    assert_untouched(&before[0], &rows(&started.storage, 1).await);
    assert_untouched(&before[1], &rows(&started.storage, 2).await);
    started.close().await;
}

/// B1 + SR-2: when restart authority is already lost before eligibility runs,
/// every standing survivor is still named with its recorded pid (never `none`),
/// nothing is observed or signalled, and every row and lease stays untouched.
#[tokio::test]
async fn authority_lost_before_eligibility_names_every_open_survivor_with_its_recorded_pid() {
    let root = tempfile::tempdir().expect("tempdir for pre-eligibility authority loss");
    let path = root.path().join("recovery-data");
    earlier(&path, 2, None, true, |_, _| Ok(())).await;
    let elapsed = Elapsed::at(1_000);
    let process = Scripted::default();
    process.alive(PID, START);
    process.alive(PID + 1, START);
    let started = restart(root, process, Some(elapsed.clone()), None).await;
    assert_eq!(started.runtime.drain().await.restart_remaining, 2);
    let before = [
        rows(&started.storage, 1).await,
        rows(&started.storage, 2).await,
    ];
    started.process.reset_observations();
    elapsed.regress();

    let report = started.runtime.shutdown().await;

    assert_eq!(started.process.observations(), 0);
    assert!(started.process.stops().is_empty());
    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![],
            open: vec![
                Open {
                    case: case(1, recorded(PID)),
                    reason: Reason::Authority,
                },
                Open {
                    case: case(2, recorded(PID + 1)),
                    reason: Reason::Authority,
                },
            ],
            inventory_failed: false,
        }
    );
    assert_eq!((report.restart_remaining, report.failed), (2, 0));
    assert_untouched(&before[0], &rows(&started.storage, 1).await);
    assert_untouched(&before[1], &rows(&started.storage, 2).await);
    started.close().await;
}

/// SR-2 + B1: if reading the earlier-lease inventory fails at shutdown, the
/// stop records an explicit inventory failure, retains and logs every cached
/// survivor with its run, task and recorded pid (no command line or env),
/// signals nothing, leaves every row and lease untouched, and stays unclean.
#[tokio::test]
async fn an_inventory_read_failure_reports_the_failure_names_cached_survivors_with_pids_and_keeps_the_stop_unclean()
 {
    let root = tempfile::tempdir().expect("tempdir for inventory failure test");
    let path = root.path().join("recovery-data");
    earlier(&path, 2, None, true, |_, _| Ok(())).await;
    let process = Scripted::default();
    process.alive(PID, START);
    process.alive(PID + 1, START);
    let started = restart(root, process, None, None).await;
    assert_eq!(started.runtime.drain().await.restart_remaining, 2);
    let before = [
        rows(&started.storage, 1).await,
        rows(&started.storage, 2).await,
    ];
    started.process.reset_observations();

    // Force every storage read during shutdown to fail.
    started
        .store
        .close()
        .await
        .expect("close store to force inventory read failure");

    let logs = CapturedLogs::default();
    let report = tracing::instrument::WithSubscriber::with_subscriber(
        started.runtime.shutdown(),
        logs.clone(),
    )
    .await;

    assert_eq!(started.process.observations(), 0);
    assert!(started.process.stops().is_empty());
    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![],
            open: vec![
                Open {
                    case: case(1, recorded(PID)),
                    reason: Reason::Inventory,
                },
                Open {
                    case: case(2, recorded(PID + 1)),
                    reason: Reason::Inventory,
                },
            ],
            inventory_failed: true,
        }
    );
    assert_eq!(report.restart_remaining, 2);

    // Verify structured log output names the inventory failure and every open
    // case with run, task and pid, and never includes argv/env fields.
    let events = logs.events();
    assert!(
        events.iter().any(|fields| {
            fields
                .get("message")
                .is_some_and(|msg| msg.contains("could not read the earlier-lease inventory"))
                && fields.get("open_cases").map(String::as_str) == Some("2")
        }),
        "missing explicit inventory-failure log: {events:?}"
    );
    for (run_id, task_id, pid_str) in [
        ("r1", "t1", PID.to_string()),
        ("r2", "t2", (PID + 1).to_string()),
    ] {
        assert!(
            events.iter().any(|fields| {
                fields.get("run").map(String::as_str) == Some(run_id)
                    && fields.get("task").map(String::as_str) == Some(task_id)
                    && fields.get("pid").map(String::as_str) == Some(pid_str.as_str())
                    && fields.get("reason").map(String::as_str) == Some(Reason::Inventory.as_str())
            }),
            "missing logged open case for {run_id}: {events:?}"
        );
    }

    // Reopen the database on disk and verify every row and lease stayed intact.
    let Started {
        runtime,
        storage,
        store,
        control,
        process,
        _fixture,
        _root,
    } = started;
    drop((runtime, storage, store, control, process, _fixture));
    let holder = real::data(&_root.path().join("recovery-data"));
    let (reopened, _) = real::sqlite(&holder);
    let reopened_storage: Arc<dyn orch_core::store::Storage> = reopened.clone();
    assert_untouched(&before[0], &rows(&reopened_storage, 1).await);
    assert_untouched(&before[1], &rows(&reopened_storage, 2).await);
    drop(reopened_storage);
    reopened.close().await.expect("close reopened store");
    drop((holder, _root));
}

/// SR-2: refused survivors preserve a recorded pid even when start identity is
/// missing (`Reason::NoIdentity`), distinguish a run with no recorded pid
/// (`none`) from one whose run detail is absent/unreadable (`unavailable`),
/// and emit each in logs.
#[tokio::test]
async fn refused_survivors_distinguish_recorded_missing_and_unavailable_pids() {
    // 1. Run with recorded pid but missing process_start -> NoIdentity + Recorded(PID).
    {
        let root = tempfile::tempdir().expect("tempdir for pid-only refusal");
        let path = root.path().join("recovery-data");
        earlier(&path, 1, None, true, |_, _| Ok(())).await;
        let process = Scripted::default();
        process.alive(PID, START);
        let started = restart(root, process, None, None).await;
        started
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                let row = unit
                    .get(EntityKind::Run, "r1")?
                    .expect("seeded run r1 exists");
                let Entity::Run(mut edit) = row.entity else {
                    unreachable!()
                };
                edit.process_start = None;
                unit.update(Entity::Run(edit), row.revision)?;
                Ok(())
            })
            .await
            .expect("clear process_start after startup");
        let before = rows(&started.storage, 1).await;
        let logs = CapturedLogs::default();
        let report = tracing::instrument::WithSubscriber::with_subscriber(
            started.runtime.shutdown(),
            logs.clone(),
        )
        .await;

        assert_eq!(
            report.survivors,
            Survivors {
                settled: vec![],
                open: vec![Open {
                    case: case(1, recorded(PID)),
                    reason: Reason::NoIdentity,
                }],
                inventory_failed: false,
            }
        );
        assert!(started.process.stops().is_empty());
        assert_eq!((report.restart_remaining, report.failed), (1, 0));
        assert_untouched(&before, &rows(&started.storage, 1).await);
        assert!(logs.events().iter().any(|fields| {
            fields.get("run").map(String::as_str) == Some("r1")
                && fields.get("pid").map(String::as_str) == Some(PID.to_string().as_str())
        }));
        started.close().await;
    }

    // 2. Run with no recorded pid and no start identity -> NoIdentity + Missing ("none").
    {
        let root = tempfile::tempdir().expect("tempdir for missing-pid refusal");
        let path = root.path().join("recovery-data");
        earlier(&path, 1, None, true, |_, _| Ok(())).await;
        let process = Scripted::default();
        process.alive(PID, START);
        let started = restart(root, process, None, None).await;
        started
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                let row = unit
                    .get(EntityKind::Run, "r1")?
                    .expect("seeded run r1 exists");
                let Entity::Run(mut edit) = row.entity else {
                    unreachable!()
                };
                edit.pid = None;
                edit.process_start = None;
                unit.update(Entity::Run(edit), row.revision)?;
                Ok(())
            })
            .await
            .expect("clear pid and process_start after startup");
        let before = rows(&started.storage, 1).await;
        let logs = CapturedLogs::default();
        let report = tracing::instrument::WithSubscriber::with_subscriber(
            started.runtime.shutdown(),
            logs.clone(),
        )
        .await;

        assert_eq!(
            report.survivors,
            Survivors {
                settled: vec![],
                open: vec![Open {
                    case: case(1, RecordedPid::Missing),
                    reason: Reason::NoIdentity,
                }],
                inventory_failed: false,
            }
        );
        assert_eq!(RecordedPid::Missing.as_text(), "none");
        assert!(started.process.stops().is_empty());
        assert_eq!((report.restart_remaining, report.failed), (1, 0));
        assert_untouched(&before, &rows(&started.storage, 1).await);
        assert!(logs.events().iter().any(|fields| {
            fields.get("run").map(String::as_str) == Some("r1")
                && fields.get("pid").map(String::as_str) == Some("none")
        }));
        started.close().await;
    }

    // 3. Standing earlier lease whose run detail is absent -> Unavailable ("unavailable").
    {
        let root = tempfile::tempdir().expect("tempdir for unavailable-pid refusal");
        let path = root.path().join("recovery-data");
        let holder = real::data(&path);
        let (store, _) = real::sqlite(&holder);
        let authority = Authority::begin(store.clone(), caller())
            .await
            .expect("begin prior authority");
        let storage = authority.storage(&caller()).expect("prior storage");
        storage
            .transaction(caller(), Lane::Entities, |unit| {
                let outcome = unit.claim_lease(
                    &orch_core::store::leases::NewLease {
                        task: "t1".into(),
                        agent: "a1".into(),
                        run: "r1".into(),
                    },
                    0,
                )?;
                assert!(
                    matches!(outcome, orch_core::store::leases::ClaimOutcome::Granted(_)),
                    "orphaned lease must be granted"
                );
                Ok(())
            })
            .await
            .expect("seed orphaned lease");
        drop(storage);
        store.close().await.expect("close prior store");
        drop((authority, holder));

        let started = restart(root, Scripted::default(), None, None).await;
        assert_eq!(started.runtime.drain().await.restart_remaining, 1);
        let logs = CapturedLogs::default();
        let report = tracing::instrument::WithSubscriber::with_subscriber(
            started.runtime.shutdown(),
            logs.clone(),
        )
        .await;

        assert_eq!(
            report.survivors,
            Survivors {
                settled: vec![],
                open: vec![Open {
                    case: case(1, RecordedPid::Unavailable),
                    reason: Reason::RecordsDisagree,
                }],
                inventory_failed: false,
            }
        );
        assert_eq!(RecordedPid::Unavailable.as_text(), "unavailable");
        assert!(started.process.stops().is_empty());
        assert_eq!((report.restart_remaining, report.failed), (1, 0));
        let view = started.storage.read(caller()).await.expect("read snapshot");
        assert!(
            view.read_lease("t1")
                .await
                .expect("read orphaned lease")
                .is_some(),
            "orphaned lease must stay untouched"
        );
        drop(view);
        assert!(logs.events().iter().any(|fields| {
            fields.get("run").map(String::as_str) == Some("r1")
                && fields.get("pid").map(String::as_str) == Some("unavailable")
        }));
        started.close().await;
    }
}

/// SR-2 + B1: under partial results (one refused by remote binding, one
/// settled cleanly, one whose exit stays unconfirmed), every unended survivor
/// is named with its recorded pid and exact reason while the eligible one
/// settles cleanly.
#[tokio::test]
async fn a_partial_stop_names_every_unended_survivor_with_its_recorded_pid() {
    let root = tempfile::tempdir().expect("tempdir for partial results test");
    let path = root.path().join("recovery-data");
    earlier(
        &path,
        3,
        Some(ExecutionIdentity::Peer {
            alias: "peer-1".into(),
            execution_key: "exec-1".into(),
            session: "session-1".into(),
        }),
        false,
        |unit, _| {
            unit.add_intent(&IntentPayload::ProcessStart { run: "r2".into() }, 0)?;
            unit.add_intent(&IntentPayload::ProcessStart { run: "r3".into() }, 0)?;
            Ok(())
        },
    )
    .await;
    let process = Scripted::default();
    process.alive(PID, START);
    process.alive(PID + 1, START);
    process.alive(PID + 2, START);
    process.refuse_stop(PID + 2);
    let started = restart(root, process, None, None).await;
    assert_eq!(started.runtime.drain().await.restart_remaining, 3);
    let before = [
        rows(&started.storage, 1).await,
        rows(&started.storage, 2).await,
        rows(&started.storage, 3).await,
    ];

    let report = started.runtime.shutdown().await;

    assert_eq!(report.survivors.settled, vec![case(2, recorded(PID + 1))]);
    assert_eq!(
        report.survivors.open,
        vec![
            Open {
                case: case(1, recorded(PID)),
                reason: Reason::RecordsDisagree,
            },
            Open {
                case: case(3, recorded(PID + 2)),
                reason: Reason::ExitUnconfirmed,
            },
        ]
    );
    assert!(!report.survivors.inventory_failed);
    assert_eq!(report.survivors.open.len(), report.restart_remaining);
    assert_eq!((report.restart_remaining, report.failed), (2, 0));
    let mut asked = started.process.stops();
    asked.sort_by_key(|(id, _)| id.pid);
    assert_eq!(
        asked,
        vec![
            (identity(PID + 1), SURVIVOR_GRACE),
            (identity(PID + 2), SURVIVOR_GRACE),
        ],
        "remote r1 must not be signalled while local r2 and r3 are stopped"
    );
    assert_untouched(&before[0], &rows(&started.storage, 1).await);
    assert_settled(
        &before[1],
        &rows(&started.storage, 2).await,
        PID + 1,
        TaskStatus::Retrying,
        Some((2, AT + FIRST_DELAY_MS)),
    );
    assert_untouched(&before[2], &rows(&started.storage, 3).await);
    started.close().await;
}

/// SR-3: settlement resolves every pending `ProcessStart` intent for the
/// settled run atomically inside the settlement transaction, without relying
/// on a fallible pre-scan, while leaving another open run's intent pending.
#[tokio::test]
async fn settlement_closes_every_pending_start_intent_for_the_run_and_leaves_others_pending() {
    let root = tempfile::tempdir().expect("tempdir for atomic intent settlement test");
    let path = root.path().join("recovery-data");
    earlier(&path, 2, None, true, |unit, _| {
        // Add a second pending ProcessStart intent for r1 to prove in-unit
        // enumeration closes all of them atomically.
        unit.add_intent(&IntentPayload::ProcessStart { run: "r1".into() }, 1)?;
        Ok(())
    })
    .await;
    let process = Scripted::default();
    process.alive(PID, START);
    process.alive(PID + 1, START);
    process.refuse_stop(PID + 1);
    let started = restart(root, process, None, None).await;
    let before = [
        rows(&started.storage, 1).await,
        rows(&started.storage, 2).await,
    ];
    assert_eq!(before[0].intents.len(), 2);
    assert_eq!(before[1].intents.len(), 1);

    let report = started.runtime.shutdown().await;

    assert_eq!(report.survivors.settled, vec![case(1, recorded(PID))]);
    assert_eq!(
        report.survivors.open,
        vec![Open {
            case: case(2, recorded(PID + 1)),
            reason: Reason::ExitUnconfirmed,
        }]
    );
    assert_settled(
        &before[0],
        &rows(&started.storage, 1).await,
        PID,
        TaskStatus::Retrying,
        Some((2, AT + FIRST_DELAY_MS)),
    );
    assert_untouched(&before[1], &rows(&started.storage, 2).await);
    started.close().await;
}

/// E773 + M1: a fast survivor settles immediately (committing its run
/// cancellation, lease release and retry row) and logs "ended or found gone"
/// while a slower sibling is still blocked inside `stop_identified`, never
/// waiting behind the slower survivor.
#[tokio::test]
async fn a_fast_survivor_settles_while_a_slow_sibling_is_still_stopping() {
    let root = tempfile::tempdir().expect("tempdir for independent settlement test");
    let path = root.path().join("recovery-data");
    earlier(&path, 2, None, true, |_, _| Ok(())).await;
    let process = Scripted::default();
    process.alive(PID, START);
    process.alive(PID + 1, START);
    let started = restart(root, process, None, None).await;
    assert_eq!(started.runtime.drain().await.restart_remaining, 2);
    let before = [
        rows(&started.storage, 1).await,
        rows(&started.storage, 2).await,
    ];

    // Hold r1's sibling r2 inside `stop_identified` until the test proves r1
    // has already committed its settlement to SQLite. Make r1 already gone so
    // `during` runs on r2 (the only `stop_identified` call).
    started.process.gone(PID);
    let (slow_entered_tx, slow_entered_rx) = tokio::sync::oneshot::channel();
    let (release_slow_tx, release_slow_rx) = tokio::sync::oneshot::channel();
    *started.process.during.lock().expect("scripted during lock") = Some(Box::new(move || {
        Box::pin(async move {
            let _ = slow_entered_tx.send(());
            let _ = release_slow_rx.await;
        })
    }));

    let logs = CapturedLogs::default();
    let shutdown = tracing::instrument::WithSubscriber::with_subscriber(
        started.runtime.shutdown(),
        logs.clone(),
    );
    let observer = async {
        tokio::time::timeout(Duration::from_secs(5), slow_entered_rx)
            .await
            .expect("slow sibling r2 must enter stop_identified")
            .expect("slow entered channel open");

        // While r2 is STILL blocked inside stop_identified, r1 must already be
        // settled in SQLite and logged with M1's "ended or found gone" wording.
        tokio::time::timeout(Duration::from_secs(5), async {
            loop {
                let current = rows(&started.storage, 1).await;
                let retrying = matches!(
                    &current.task.entity,
                    Entity::Task(task) if task.status == TaskStatus::Retrying
                );
                if current.lease.is_none() && retrying {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("fast sibling r1 must settle before slow sibling r2 finishes stopping");

        assert_settled(
            &before[0],
            &rows(&started.storage, 1).await,
            PID,
            TaskStatus::Retrying,
            Some((2, AT + FIRST_DELAY_MS)),
        );
        assert_untouched(&before[1], &rows(&started.storage, 2).await);
        assert!(
            logs.events().iter().any(|fields| {
                fields.get("run").map(String::as_str) == Some("r1")
                    && fields
                        .get("message")
                        .is_some_and(|msg| msg.contains("ended or found gone"))
            }),
            "M1 log for already-gone settled survivor r1 missing: {:?}",
            logs.events()
        );

        release_slow_tx
            .send(())
            .expect("release slow sibling stop_identified");
    };

    let (report, ()) = tokio::join!(shutdown, observer);

    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![case(1, recorded(PID)), case(2, recorded(PID + 1))],
            open: vec![],
            inventory_failed: false,
        }
    );
    assert_eq!((report.restart_remaining, report.failed), (0, 0));
    assert_settled(
        &before[1],
        &rows(&started.storage, 2).await,
        PID + 1,
        TaskStatus::Retrying,
        Some((2, AT + FIRST_DELAY_MS)),
    );
    started.close().await;
}

/// M2 + E773 + E777: a pre-signal storage failure during `eligible()` (such as
/// the writer cutoff expiring before eligibility runs) never signals and
/// reports `Reason::Inspection` rather than `Reason::Settlement`, naming run,
/// task and pid once with the conditional R41 restart notice.
#[tokio::test]
async fn a_pre_signal_storage_read_error_is_reported_as_inspection_not_settlement() {
    let root = tempfile::tempdir().expect("tempdir for pre-signal inspection error test");
    let path = root.path().join("recovery-data");
    earlier(&path, 1, None, true, |_, _| Ok(())).await;
    let process = Scripted::default();
    process.alive(PID, START);
    let started = restart(root, process, None, None).await;
    assert_eq!(started.runtime.drain().await.restart_remaining, 1);
    let before = rows(&started.storage, 1).await;
    started.process.reset_observations();

    // Expire the writer drain deadline before shutdown: read snapshots in
    // earlier_standing() still succeed, while eligible()'s fenced check fails
    // before any observation or signal.
    started
        .store
        .set_write_drain_deadline(std::time::Instant::now());

    let logs = CapturedLogs::default();
    let report = tracing::instrument::WithSubscriber::with_subscriber(
        started.runtime.shutdown(),
        logs.clone(),
    )
    .await;

    assert_eq!(started.process.observations(), 0);
    assert!(started.process.stops().is_empty());
    assert_eq!(
        report.survivors,
        Survivors {
            settled: vec![],
            open: vec![Open {
                case: case(1, recorded(PID)),
                reason: Reason::Inspection,
            }],
            inventory_failed: false,
        }
    );
    assert_eq!((report.restart_remaining, report.failed), (1, 0));
    assert_untouched(&before, &rows(&started.storage, 1).await);
    let events = logs.events();
    let matching = events
        .iter()
        .filter(|fields| {
            fields.get("run").map(String::as_str) == Some("r1")
                && fields.get("task").map(String::as_str) == Some("t1")
                && fields.get("pid").map(String::as_str) == Some(PID.to_string().as_str())
                && fields.get("outcome").map(String::as_str) == Some("open")
                && fields.get("reason").map(String::as_str) == Some(Reason::Inspection.as_str())
                && fields.get("message").is_some_and(|msg| {
                    msg.contains("restart rechecks identity under R41")
                        && msg.contains("matching live survivor remains leased")
                        && msg.contains("if the process is gone, R41 closes the run and cancels")
                        && msg.contains("operator retry only")
                        && !msg.contains("will cancel")
                })
        })
        .count();
    assert_eq!(
        matching, 1,
        "M2/E777 conditional R41 inspection open log must appear once: {events:?}"
    );
    started.close().await;
}

/// #1591: a survivor that carries the merge warning stays Cancelled with no
/// retry, so the daemon never runs possibly merged work again by itself.
#[tokio::test]
async fn a_survivor_with_the_merge_warning_is_cancelled_and_not_retried() {
    let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
    let root = tempfile::tempdir().unwrap();
    let path = root.path().join("recovery-data");
    let marked = warning.clone();
    earlier(&path, 1, None, true, move |unit, _| {
        let row = unit.get(EntityKind::Run, "r1")?.unwrap();
        let Entity::Run(mut run) = row.entity else {
            unreachable!()
        };
        run.error = Some(marked);
        unit.update(Entity::Run(run), row.revision)?;
        Ok(())
    })
    .await;
    let process = Scripted::default();
    process.alive(PID, START);
    let started = restart(root, process, None, None).await;
    let before = rows(&started.storage, 1).await;

    let report = started.runtime.shutdown().await;

    assert_eq!(report.survivors.settled, vec![case(1, recorded(PID))]);
    let after = rows(&started.storage, 1).await;
    assert_settled(&before, &after, PID, TaskStatus::Cancelled, None);
    assert_eq!(run(&after).error.as_deref(), Some(warning.as_str()));
    started.close().await;
}
