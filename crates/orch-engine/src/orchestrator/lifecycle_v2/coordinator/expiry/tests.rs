use super::*;
use crate::container::{
    diagnostic_fixture,
    finish_spool::port::{
        FinishRecord, FinishSpool, FinishTraversal, Result as SpoolResult, SelectedFinish,
        Selection, SpoolError, TraversalStep,
    },
    restart_authority::Authority,
};
use crate::orchestrator::lifecycle_v2::{
    assembly::Supervision,
    coordinator::{
        BOUND_TEST, Blocked, Control, Dispatch, Outcome,
        recovery::tests::{
            Processes, caller,
            expiry_storage::{
                FixtureData, FixtureStore, boot_id, open, replace_session, unreadable_intent,
            },
            runtime, seed_offline_binding,
        },
        tests::BoundProbe,
    },
    finish::{
        disposal_record_for,
        owner::{Disposition, Failure, Handoff, Owner, Withheld},
    },
};
use orch_core::{
    clock::Clock,
    store::{
        Caller, CommitEvidence, Lane, ReadSnapshot, Storage, StorageExt, WriteWork,
        expiry::{ExpiryJob, ExpiryStepKind},
        intents::IntentPayload,
    },
    test_support::FixedClock,
};
use std::collections::BTreeSet;
use std::sync::{
    Mutex as StdMutex,
    atomic::{AtomicBool, AtomicI64},
};
use tokio::sync::oneshot;
use tokio_util::sync::CancellationToken;

mod binding;
mod retention;

const PID: u32 = 12345;

/// One stop at a named point. The test learns when it is reached and lets it go.
struct Hold {
    reached: oneshot::Sender<()>,
    release: oneshot::Receiver<()>,
}

type HoldSlot = StdMutex<Option<(&'static str, Hold)>>;

fn arm(slot: &HoldSlot, run: &'static str) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (reached, was_reached) = oneshot::channel();
    let (let_go, release) = oneshot::channel();
    *slot.lock().expect("hold slot") = Some((run, Hold { reached, release }));
    (was_reached, let_go)
}

async fn stop_at(slot: &HoldSlot, run: &str) {
    let held = slot
        .lock()
        .expect("hold slot")
        .take_if(|(held, _)| *held == run);
    if let Some((_, hold)) = held {
        let _ = hold.reached.send(());
        let _ = hold.release.await;
    }
}

#[derive(Default)]
struct Faults {
    traversal_fails: AtomicBool,
    leaves_unexamined: AtomicBool,
    persist_panics: AtomicBool,
    lookup_fails: StdMutex<Option<&'static str>>,
    lookup: HoldSlot,
    persist: HoldSlot,
}

/// The native spool behind the failures and stops custody has to survive.
struct FaultSpool {
    inner: Arc<dyn FinishSpool>,
    faults: Arc<Faults>,
}

#[async_trait::async_trait]
impl FinishSpool for FaultSpool {
    async fn persist(&self, finish: FinishRecord) -> SpoolResult<()> {
        assert!(
            !self.faults.persist_panics.swap(false, Ordering::AcqRel),
            "synthetic finish worker failure"
        );
        stop_at(&self.faults.persist, &finish.run).await;
        self.inner.persist(finish).await
    }

    async fn select(&self) -> SpoolResult<Selection> {
        self.inner.select().await
    }

    async fn traverse(&self, cursor: &FinishTraversal) -> SpoolResult<TraversalStep> {
        if self.faults.traversal_fails.load(Ordering::Acquire) {
            return Err(SpoolError::Unavailable);
        }
        let mut step = self.inner.traverse(cursor).await?;
        if self.faults.leaves_unexamined.load(Ordering::Acquire) && step.entry.is_none() {
            step.unexamined = 1;
        }
        Ok(step)
    }

    async fn select_exact(
        &self,
        finish: FinishRecord,
    ) -> SpoolResult<Option<Arc<dyn SelectedFinish>>> {
        let failing = *self.faults.lookup_fails.lock().expect("lookup fault");
        if failing == Some(finish.run.as_str()) {
            return Err(SpoolError::Unavailable);
        }
        stop_at(&self.faults.lookup, &finish.run).await;
        self.inner.select_exact(finish).await
    }
}

/// The storage clock. An armed stop holds the writer thread inside the unit that
/// samples it next.
struct GateClock {
    time: Arc<FixedClock>,
    /// How far the writer's clock runs ahead of the runtime's.
    ahead_ms: AtomicI64,
    stop: StdMutex<Option<(oneshot::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
}

impl GateClock {
    /// Stop the member's expiry row: arm at the process observation, which
    /// follows the fenced read and comes just before the row is submitted.
    fn arm_at_row(
        self: &Arc<Self>,
        processes: &Processes,
    ) -> (oneshot::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (reached, was_reached) = oneshot::channel();
        let (let_go, release) = std::sync::mpsc::channel();
        let clock = self.clone();
        processes.at_next_observation(move || {
            *clock.stop.lock().expect("clock stop") = Some((reached, release));
        });
        (was_reached, let_go)
    }

    /// Stop the next unit that samples the storage clock.
    fn arm_next(&self) -> (oneshot::Receiver<()>, std::sync::mpsc::Sender<()>) {
        let (reached, was_reached) = oneshot::channel();
        let (let_go, release) = std::sync::mpsc::channel();
        *self.stop.lock().expect("clock stop") = Some((reached, release));
        (was_reached, let_go)
    }
}

impl Clock for GateClock {
    fn now_ms(&self) -> i64 {
        let stop = self.stop.lock().expect("clock stop").take();
        if let Some((reached, release)) = stop {
            let _ = reached.send(());
            let _ = release.recv_timeout(std::time::Duration::from_secs(10));
        }
        self.time.now_ms() + self.ahead_ms.load(Ordering::Acquire)
    }

    fn now_iso(&self) -> String {
        self.time.now_iso()
    }
}

#[derive(Clone, Copy)]
enum Identity {
    Matching,
    RunPidMismatch,
    OtherBoot,
}

async fn seed_member(
    store: &Arc<FixtureStore>,
    data: &Arc<FixtureData>,
    session: i64,
    [run_id, task_id, agent_id]: [&'static str; 3],
    identity: Identity,
) -> (FinishRecord, RestartBinding) {
    let finish = disposal_record_for(store.as_ref(), "proj", run_id, task_id, agent_id).await;
    let mut boot_id = boot_id();
    if matches!(identity, Identity::OtherBoot) {
        boot_id = if boot_id == "00000000-0000-0000-0000-000000000000" {
            "00000000-0000-0000-0000-000000000001".into()
        } else {
            "00000000-0000-0000-0000-000000000000".into()
        };
    }
    let start_ticks = 42;
    let start = format!("linux:{boot_id}:{start_ticks}");
    let lease = store
        .transaction(caller(), Lane::Entities, move |unit| {
            let record = unit.get(EntityKind::Run, run_id)?.expect("seeded Run");
            let Entity::Run(mut run) = record.entity else {
                unreachable!();
            };
            run.pid = Some(if matches!(identity, Identity::RunPidMismatch) {
                PID + 1
            } else {
                PID
            });
            run.process_start = Some(start);
            unit.update(Entity::Run(run), record.revision)?;
            Ok(unit.get_lease(task_id)?.expect("seeded lease"))
        })
        .await
        .expect("persist the Run process identity");
    let binding = RestartBinding {
        lease,
        session,
        evidence: ExecutionIdentity::Local {
            boot_id,
            pid: PID,
            start_ticks,
        },
    };
    // The production reserve path requires a live kernel identity. Seed
    // the historical fixture row directly while no expiry work is queued.
    seed_offline_binding(data, true, &binding);
    (finish, binding)
}

struct Fixture {
    coordinator: Arc<Runtime>,
    writer: Arc<Mutex<ExpiryWriter>>,
    store: Arc<FixtureStore>,
    data: Arc<FixtureData>,
    authority: Arc<Authority>,
    spool: Arc<dyn FinishSpool>,
    faults: Arc<Faults>,
    clock: Arc<FixedClock>,
    storage_clock: Arc<GateClock>,
    processes: Arc<Processes>,
    finish: FinishRecord,
    binding: RestartBinding,
    at: i64,
    _fixture: diagnostic_fixture::Fixture,
}

impl Fixture {
    async fn new(identity: Identity) -> Self {
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let clock = Arc::new(FixedClock::at(100));
        let storage_clock = Arc::new(GateClock {
            time: clock.clone(),
            ahead_ms: AtomicI64::new(0),
            stop: Default::default(),
        });
        let (data, store) = open(fixture.root.path(), storage_clock.clone());
        let authority = Arc::new(
            Authority::begin(store.clone(), caller())
                .await
                .expect("open restart authority"),
        );
        let mut ports = diagnostic_fixture::native_runtime_ports(fixture.root.path()).await;
        let spool = ports.spool.clone();
        let faults = Arc::new(Faults::default());
        ports.spool = Arc::new(FaultSpool {
            inner: spool.clone(),
            faults: faults.clone(),
        });
        let processes = Arc::new(Processes::new(None));
        let coordinator = Arc::new(
            runtime(
                &fixture,
                ports,
                authority.clone(),
                processes.clone(),
                clock.clone(),
            )
            .await,
        );

        // Install a same-generation member after the empty startup sweep. The
        // process port reports absence without launching or signalling a child.
        let (finish, binding) = seed_member(
            &store,
            &data,
            authority.session.sequence,
            ["r1", "t1", "a1"],
            identity,
        )
        .await;
        let at = binding.lease.expires_at + 1;
        clock.set_ms(at);
        let writer = Arc::new(Mutex::new(
            authority
                .open_expiry(store.clone())
                .await
                .expect("open the expiry writer"),
        ));
        Self {
            coordinator,
            writer,
            store,
            data,
            authority,
            spool,
            faults,
            clock,
            storage_clock,
            processes,
            finish,
            binding,
            at,
            _fixture: fixture,
        }
    }

    async fn view(&self) -> Box<dyn ReadSnapshot> {
        self.store.read(caller()).await.expect("read fixture state")
    }

    async fn run(&self) -> Record {
        self.view()
            .await
            .get(EntityKind::Run, "r1")
            .await
            .expect("read the fixture Run")
            .expect("seeded Run")
    }

    async fn pass(&self) -> Result<bool, Error> {
        self.coordinator.expire(self.writer.clone()).await
    }

    async fn park_finish(&self) {
        let mut stale = self.finish.clone();
        stale.lineage = "earlier-synthetic-lineage".into();
        self.spool
            .persist(stale)
            .await
            .expect("persist parked finish fixture");
        let report = self
            .coordinator
            .finish
            .recover()
            .await
            .expect("examine the finish spool");
        assert!(self.coordinator.finish.examined().await);
        assert!(report.recovery_required);
        assert!(!report.claims_allowed());
    }

    async fn assert_retained(&self, before: Record) {
        let view = self.view().await;
        assert_eq!(
            view.get(EntityKind::Run, "r1")
                .await
                .expect("read the retained Run"),
            Some(before)
        );
        assert_eq!(
            view.read_lease("t1")
                .await
                .expect("read the retained lease"),
            Some(self.binding.lease.clone())
        );
    }

    async fn decision(&self, observed: RestartBinding, record: Record) -> Option<ExpiryStepKind> {
        let session = self.authority.session.clone();
        let lease = self.binding.lease.clone();
        let at = self.at;
        self.store
            .transaction(caller(), Lane::Claims, move |unit| {
                decide(unit, &caller(), &session, &lease, &observed, &record, at)
            })
            .await
            .expect("settle the writer callback")
    }

    /// Another due run with its own task and agent. Returns its finish.
    async fn add_independent(&self, ids: [&'static str; 3]) -> FinishRecord {
        seed_member(
            &self.store,
            &self.data,
            self.authority.session.sequence,
            ids,
            Identity::Matching,
        )
        .await
        .0
    }

    async fn member(&self) -> Result<(), Error> {
        self.coordinator
            .expire_member(&mut *self.writer.lock().await, self.binding.lease.clone())
            .await
    }

    async fn assert_ended(&self, run: &str, task: &str) {
        let view = self.view().await;
        let Some(Entity::Run(run)) = view
            .get(EntityKind::Run, run)
            .await
            .expect("read the ended Run")
            .map(|record| record.entity)
        else {
            panic!("expected the seeded Run");
        };
        assert_eq!(run.status, RunStatus::Cancelled);
        assert_eq!(
            view.read_lease(task).await.expect("read the ended lease"),
            None
        );
    }

    async fn assert_untouched(&self, before: Record) {
        self.assert_retained(before).await;
        let job = self.view().await.read_expiry_job().await;
        assert!(job.expect("read the expiry job").is_none());
    }

    /// Both claim routes, the admission gate and the start worker's own, refuse
    /// on the finish report alone.
    async fn assert_claims_closed(&self) {
        let runtime = &self.coordinator;
        assert_eq!(
            runtime
                .continuations
                .restart_remaining
                .load(Ordering::Acquire),
            0
        );
        assert!(!runtime.finish.report().await.claims_allowed());
        assert!(matches!(
            runtime.admit_claim().await.expect("claim admission"),
            Err(Blocked::Recovery)
        ));
        let started = crate::orchestrator::lifecycle_v2::coordinator::execute(
            runtime.deps.clone(),
            runtime.finish.clone(),
            runtime.serial.clone(),
            Dispatch {
                task: "t1".into(),
                agent: "a1".into(),
                key: "claims-closed".into(),
                explicit: true,
            },
            crate::joined_controls::Origin::Automatic,
            Arc::new(Control::new()),
            runtime.authority.clone(),
            runtime.continuations.clone(),
            &mut None,
        )
        .await
        .expect("start worker");
        assert!(matches!(started, Outcome::Blocked(Blocked::Recovery)));
    }

    async fn close(self) {
        self.coordinator.shutdown().await;
        self.store.close().await.expect("close fixture storage");
    }
}

#[tokio::test]
async fn due_ordinary_member_is_cancelled_and_pass_completes() {
    let f = Fixture::new(Identity::Matching).await;
    assert!(f.pass().await.unwrap());
    let view = f.view().await;
    assert_eq!(view.read_lease("t1").await.unwrap(), None);
    assert_eq!(
        view.read_expiry_job().await.unwrap().unwrap().step,
        ExpiryStepKind::Complete
    );
    drop(view);
    f.close().await;
}

#[tokio::test]
async fn pending_process_start_keeps_the_due_member() {
    let f = Fixture::new(Identity::Matching).await;
    f.store
        .transaction(caller(), Lane::Entities, |unit| {
            unit.add_intent(&IntentPayload::ProcessStart { run: "r1".into() }, 1)
        })
        .await
        .unwrap();
    let before = f.run().await;
    assert!(f.pass().await.unwrap());
    f.assert_retained(before).await;
    f.close().await;
}

#[tokio::test]
async fn member_with_parked_finish_stays_owned_by_finish_recovery() {
    let f = Fixture::new(Identity::Matching).await;
    f.park_finish().await;
    let before = f.run().await;
    f.coordinator
        .expire_member(&mut *f.writer.lock().await, f.binding.lease.clone())
        .await
        .unwrap();
    f.assert_retained(before).await;
    f.close().await;
}

#[tokio::test]
async fn parked_finish_keeps_its_run_while_an_independent_run_expires() {
    let f = Fixture::new(Identity::Matching).await;
    f.add_independent(["r2", "t2", "a2"]).await;
    let replayed = f.add_independent(["r3", "t3", "a3"]).await;
    f.spool.persist(replayed).await.unwrap();
    // One traversal replays and retires r3's finish and parks r1's. Having
    // changed the spool it reports itself unstable, though it reached its end.
    f.park_finish().await;
    let report = f.coordinator.finish.report().await;
    assert!(!report.recovered && !report.claims_allowed());
    let before = f.run().await;
    assert!(f.pass().await.unwrap());
    f.assert_retained(before).await;
    f.assert_ended("r2", "t2").await;
    assert_eq!(
        f.view()
            .await
            .read_expiry_job()
            .await
            .unwrap()
            .unwrap()
            .step,
        ExpiryStepKind::Complete
    );
    assert_eq!(f.coordinator.finish.report().await.contended_expiries, 0);
    f.assert_claims_closed().await;
    // A later, stable traversal changes neither answer.
    assert!(f.coordinator.finish.report().await.recovered);
    assert!(f.pass().await.is_ok());
    f.assert_claims_closed().await;
    f.close().await;
}

#[tokio::test]
async fn unapplied_file_or_failed_lookup_defers_only_its_member() {
    for lookup_fails in [false, true] {
        let f = Fixture::new(Identity::Matching).await;
        f.add_independent(["r2", "t2", "a2"]).await;
        if lookup_fails {
            *f.faults.lookup_fails.lock().unwrap() = Some("r1");
        } else {
            // Published after the traversal, so only its file holds custody.
            f.spool.persist(f.finish.clone()).await.unwrap();
        }
        let before = f.run().await;
        assert!(f.pass().await.unwrap());
        f.assert_retained(before).await;
        f.assert_ended("r2", "t2").await;
        f.close().await;
    }
}

#[tokio::test]
async fn incomplete_traversal_defers_the_whole_pass_until_one_completes() {
    let f = Fixture::new(Identity::Matching).await;
    let before = f.run().await;
    f.faults.traversal_fails.store(true, Ordering::Release);
    assert!(f.coordinator.finish.recover().await.is_err());
    // The earlier traversal still stands as examined; the latest one is short.
    assert!(f.coordinator.finish.examined().await);
    assert!(matches!(f.pass().await, Err(Error::Unchecked)));
    assert!(matches!(f.member().await, Err(Error::Unchecked)));
    f.assert_untouched(before.clone()).await;

    f.faults.traversal_fails.store(false, Ordering::Release);
    // A traversal that ends with an entry unexamined is incomplete too.
    f.faults.leaves_unexamined.store(true, Ordering::Release);
    f.coordinator.finish.recover().await.unwrap();
    assert!(!f.coordinator.finish.examined().await);
    assert!(matches!(f.pass().await, Err(Error::Unchecked)));
    assert!(matches!(f.member().await, Err(Error::Unchecked)));
    f.assert_untouched(before).await;

    f.faults.leaves_unexamined.store(false, Ordering::Release);
    f.coordinator.finish.recover().await.unwrap();
    assert!(f.pass().await.unwrap());
    f.assert_ended("r1", "t1").await;
    f.close().await;
}

#[tokio::test]
async fn incomplete_removal_inventory_defers_the_whole_pass_until_one_completes() {
    let f = Fixture::new(Identity::Matching).await;
    let before = f.run().await;
    unreadable_intent(&f.data, false);
    assert!(f.coordinator.finish.recover().await.is_err());
    let report = f.coordinator.finish.report().await;
    assert!(report.recovered && report.inventory_incomplete);
    assert!(matches!(f.pass().await, Err(Error::Unchecked)));
    assert!(matches!(f.member().await, Err(Error::Unchecked)));
    f.assert_untouched(before).await;

    unreadable_intent(&f.data, true);
    f.coordinator.finish.recover().await.unwrap();
    assert!(f.pass().await.unwrap());
    f.assert_ended("r1", "t1").await;
    f.close().await;
}

/// The runtime's store, refusing its next write and its next snapshot once each.
#[derive(Default)]
struct StoreFaults {
    write: AtomicBool,
    read: AtomicBool,
}

struct RefusesOnce {
    inner: Arc<dyn Storage>,
    faults: Arc<StoreFaults>,
}

fn refusal(armed: &AtomicBool) -> orch_core::store::Result<()> {
    if armed.swap(false, Ordering::AcqRel) {
        return Err(orch_core::store::StoreError::Backend(
            orch_core::Error::other("synthetic refusal"),
        ));
    }
    Ok(())
}

#[async_trait::async_trait]
impl Storage for RefusesOnce {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        refusal(&self.faults.read)?;
        self.inner.read(caller).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.inner.write(caller, lane, work).await
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        refusal(&self.faults.write)?;
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

#[tokio::test]
async fn failed_spent_classification_defers_the_whole_pass_until_one_completes() {
    let faults = Arc::new(StoreFaults::default());
    let installed = faults.clone();
    let probe = BoundProbe::installing(
        move |deps, spool| {
            deps.storage = Arc::new(RefusesOnce {
                inner: deps.storage.clone(),
                faults: installed,
            });
            spool
        },
        |_| {},
    );
    let f = BOUND_TEST
        .scope(probe, Fixture::new(Identity::Matching))
        .await;
    f.add_independent(["r2", "t2", "a2"]).await;
    let finish = f.coordinator.finish.clone();
    finish.recover().await.unwrap();
    assert!(finish.examined().await);

    // r1's finish then spends its budget. The completed inventory still stands.
    // The budget is shorter than the first retry wait: one refusal spends it.
    *finish.retry_budget.lock().unwrap() = Some(std::time::Duration::from_millis(40));
    faults.write.store(true, Ordering::Release);
    assert_eq!(
        finish.submit(f.finish.clone()).await,
        Err(Failure::RetrySpent)
    );
    assert!(finish.expiry_inventory_known().await);
    let before = f.run().await;
    let view = f.view().await;
    let other = view.get(EntityKind::Run, "r2").await.unwrap();
    let other_lease = view.read_lease("t2").await.unwrap().expect("r2 lease");
    drop(view);

    // The next pass meets the spent file, then cannot read its lease.
    faults.read.store(true, Ordering::Release);
    assert_eq!(finish.recover().await.unwrap_err(), Failure::Storage);
    assert!(!faults.read.load(Ordering::Acquire), "fault not consumed");
    assert!(finish.examined().await);
    assert!(finish.parked_leases().await.is_empty());
    let pass = f.pass().await;
    assert!(matches!(pass, Err(Error::Unchecked)), "{pass:?}");
    assert!(matches!(f.member().await, Err(Error::Unchecked)));
    let member = f
        .coordinator
        .expire_member(&mut *f.writer.lock().await, other_lease.clone())
        .await;
    assert!(matches!(member, Err(Error::Unchecked)), "{member:?}");
    f.assert_untouched(before.clone()).await;
    let view = f.view().await;
    assert_eq!(view.get(EntityKind::Run, "r2").await.unwrap(), other);
    assert_eq!(view.read_lease("t2").await.unwrap(), Some(other_lease));
    drop(view);
    assert!(!finish.expiry_inventory_known().await);
    let report = finish.report().await;
    assert!(!report.recovered && !report.inventory_incomplete && !report.failed);
    assert_eq!(report.retry_spent, 1);

    // A pass that classifies the lease reopens expiry. r1 stays parked.
    finish.recover().await.unwrap();
    assert_eq!(
        finish.parked_leases().await,
        std::slice::from_ref(&f.binding.lease)
    );
    assert!(f.pass().await.unwrap());
    f.assert_retained(before).await;
    f.assert_ended("r2", "t2").await;
    assert_eq!(
        f.view()
            .await
            .read_expiry_job()
            .await
            .unwrap()
            .unwrap()
            .step,
        ExpiryStepKind::Complete
    );
    f.close().await;
}

#[tokio::test]
async fn failed_finish_worker_defers_the_whole_pass() {
    let f = Fixture::new(Identity::Matching).await;
    let other = f.add_independent(["r2", "t2", "a2"]).await;
    let before = f.run().await;
    f.faults.persist_panics.store(true, Ordering::Release);
    assert!(f.coordinator.finish.submit(other).await.is_err());
    // A later traversal joins the dead worker and retries its record.
    let mut report = f.coordinator.finish.recover().await.unwrap();
    for _ in 0..100 {
        if report.failed {
            break;
        }
        tokio::task::yield_now().await;
        report = f.coordinator.finish.recover().await.unwrap();
    }
    assert!(report.failed && report.recovered);
    assert!(matches!(f.pass().await, Err(Error::Unchecked)));
    assert!(matches!(f.member().await, Err(Error::Unchecked)));
    f.assert_untouched(before).await;
    f.close().await;
}

#[tokio::test]
async fn held_finish_serial_defers_members_and_the_next_pass_settles_them() {
    let f = Fixture::new(Identity::Matching).await;
    let other = f.add_independent(["r2", "t2", "a2"]).await;
    let before = f.run().await;
    let (reached, release) = arm(&f.faults.persist, "r2");
    let finish = f.coordinator.finish.clone();
    let settling = tokio::spawn(async move { finish.submit(other).await });
    reached.await.expect("the finish holds its serial lock");

    let completed = tokio::time::timeout(std::time::Duration::from_secs(5), f.pass())
        .await
        .expect("expiry waited for a finish settlement");
    assert!(completed.unwrap());
    f.assert_retained(before).await;
    assert_eq!(f.coordinator.finish.report().await.contended_expiries, 2);
    // The coordinator lock is free again while the finish is still settling.
    drop(f.coordinator.serial.try_lock().expect("serial released"));

    release.send(()).unwrap();
    assert_eq!(settling.await.unwrap(), Ok(Disposition::Committed));
    let due = f
        .view()
        .await
        .read_expiry_job()
        .await
        .unwrap()
        .unwrap()
        .due_at
        .unwrap();
    f.clock.set_ms(due);
    assert!(f.pass().await.unwrap());
    f.assert_ended("r1", "t1").await;
    assert_eq!(f.coordinator.finish.report().await.contended_expiries, 2);
    f.close().await;
}

#[tokio::test]
async fn finish_registered_during_the_custody_lookup_keeps_its_run() {
    let f = Fixture::new(Identity::Matching).await;
    let (reached, release) = arm(&f.faults.lookup, "r1");
    {
        let member = f.member();
        tokio::pin!(member);
        tokio::select! {
            biased;
            result = &mut member => panic!("member settled before its lookup: {result:?}"),
            reached = reached => reached.unwrap(),
        }
        let submit = f.coordinator.finish.submit(f.finish.clone());
        tokio::pin!(submit);
        assert!(futures::poll!(&mut submit).is_pending());
        assert_eq!(f.coordinator.finish.report().await.active, 1);
        release.send(()).unwrap();
        member.await.unwrap();
        assert!(f.view().await.read_expiry_job().await.unwrap().is_none());
        assert_eq!(submit.await, Ok(Disposition::Committed));
    }
    // The run was still Running when its own finish reached the writer.
    let Entity::Run(run) = f.run().await.entity else {
        panic!("expected the seeded Run");
    };
    assert_eq!(run.status, RunStatus::Failed);
    f.close().await;
}

#[tokio::test]
async fn finish_registration_waits_until_the_member_row_has_settled() {
    let f = Fixture::new(Identity::Matching).await;
    let mut writer = f.writer.lock().await;
    let (reached, release) = f.storage_clock.arm_at_row(&f.processes);
    {
        let member = f
            .coordinator
            .expire_member(&mut writer, f.binding.lease.clone());
        tokio::pin!(member);
        tokio::select! {
            biased;
            result = &mut member => panic!("member settled without its row: {result:?}"),
            reached = reached => reached.unwrap(),
        }
        let submit = f.coordinator.finish.submit(f.finish.clone());
        tokio::pin!(submit);
        assert!(futures::poll!(&mut submit).is_pending());
        let state = tokio::time::timeout(
            std::time::Duration::from_millis(200),
            f.coordinator.finish.report(),
        )
        .await;
        assert!(state.is_err(), "finish state was free during the row");
        release.send(()).unwrap();
        member.await.unwrap();
        submit.await.expect("the late finish settles");
    }
    drop(writer);
    f.assert_ended("r1", "t1").await;
    f.close().await;
}

#[tokio::test]
async fn run_pid_disagreeing_with_binding_keeps_the_due_member() {
    let f = Fixture::new(Identity::RunPidMismatch).await;
    let before = f.run().await;
    assert!(f.pass().await.unwrap());
    f.assert_retained(before).await;
    f.close().await;
}

#[tokio::test]
async fn pass_refuses_without_r41_recovery_even_after_finish_traversal() {
    let f = Fixture::new(Identity::Matching).await;
    assert!(f.coordinator.finish.report().await.claims_allowed());
    // Empty inventory isolates the pass guard from the independent member guard.
    let lease = f.binding.lease.clone();
    f.store
        .transaction(caller(), Lane::Claims, move |unit| {
            unit.release_lease(&lease.task, &lease.lineage, lease.epoch)
        })
        .await
        .unwrap();
    assert!(f.coordinator.expiry_recovered.swap(false, Ordering::AcqRel));
    assert!(matches!(f.pass().await, Err(Error::Unchecked)));
    assert!(f.view().await.read_expiry_job().await.unwrap().is_none());
    f.close().await;
}

#[tokio::test]
async fn registered_control_without_renewal_keeps_the_due_member() {
    let f = Fixture::new(Identity::Matching).await;
    let before = f.run().await;
    f.coordinator
        .cancels
        .lock()
        .unwrap()
        .insert("t1".into(), Arc::new(Control::new()));
    assert!(f.pass().await.unwrap());
    f.assert_retained(before).await;
    f.coordinator.cancels.lock().unwrap().remove("t1");
    f.close().await;
}

#[tokio::test]
async fn historical_binding_from_other_boot_keeps_the_due_member() {
    let f = Fixture::new(Identity::OtherBoot).await;
    let before = f.run().await;
    assert!(f.pass().await.unwrap());
    f.assert_retained(before).await;
    f.close().await;
}

#[tokio::test]
async fn changed_binding_invalidates_previous_writer_observation() {
    let f = Fixture::new(Identity::Matching).await;
    let before = f.run().await;
    let mut observed = f.binding.clone();
    let ExecutionIdentity::Local { start_ticks, .. } = &mut observed.evidence else {
        unreachable!()
    };
    *start_ticks -= 1;
    assert_eq!(f.decision(observed, before.clone()).await, None);
    f.assert_retained(before).await;
    f.close().await;
}

#[tokio::test]
async fn newer_run_revision_invalidates_previous_writer_observation() {
    let f = Fixture::new(Identity::Matching).await;
    let before = f.run().await;
    let old = before.clone();
    f.store
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.update(old.entity, old.revision)
        })
        .await
        .unwrap();
    let updated = f.run().await;
    assert_ne!(updated.revision, before.revision);
    assert_eq!(updated.entity, before.entity);
    assert_eq!(f.decision(f.binding.clone(), before).await, None);
    f.assert_retained(updated).await;
    f.close().await;
}

#[tokio::test]
async fn replaced_restart_session_cannot_complete_expiry_or_advance_due() {
    let f = Fixture::new(Identity::Matching).await;
    // The data-dir owner grants one session per lifetime. Model the
    // mismatched durable head just before the writer callback in this fixture.
    replace_session(&f.data, &f.authority.session);
    assert!(matches!(
        f.authority
            .expire_complete(&mut *f.writer.lock().await)
            .await,
        Err(ExpirySubmitError::NotCommitted(StoreError::StaleEpoch))
    ));
    assert!(f.view().await.read_expiry_job().await.unwrap().is_none());
    f.close().await;
}

/// One way the finish owner's checked view stops being usable.
#[derive(Clone, Copy, Debug)]
enum Loss {
    /// A refresh is between its traversal and its removal inventory, so the
    /// previous inventory result still stands.
    Refreshing,
    FailedInventory,
    ShortTraversal,
    FailedWorker,
}

const LOSSES: [Loss; 4] = [
    Loss::Refreshing,
    Loss::FailedInventory,
    Loss::ShortTraversal,
    Loss::FailedWorker,
];

type Refresh = (oneshot::Sender<()>, tokio::task::JoinHandle<()>);

type Pass = tokio::task::JoinHandle<Result<bool, Error>>;

/// A wait that a broken guard would never satisfy fails the test instead of
/// hanging it. The bound is only a hang guard: no assertion depends on timing.
async fn within<T>(what: &str, wait: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(std::time::Duration::from_secs(60), wait)
        .await
        .expect(what)
}

impl Fixture {
    async fn job(&self) -> Option<ExpiryJob> {
        self.view()
            .await
            .read_expiry_job()
            .await
            .expect("read the expiry job")
    }

    fn start_pass(&self) -> Pass {
        let (coordinator, writer) = (self.coordinator.clone(), self.writer.clone());
        tokio::spawn(async move { coordinator.expire(writer).await })
    }

    /// Stop an admitted pass before capture, then hold the coordinator lock
    /// so it cannot judge a member or write completion during the view change.
    async fn admitted_pass(&self) -> (tokio::sync::OwnedMutexGuard<()>, Pass) {
        let (reached, ready) = oneshot::channel();
        let (release, resume) = oneshot::channel();
        *self
            .coordinator
            .before_expiry_capture
            .lock()
            .expect("expiry capture barrier") = Some((reached, resume));
        let gate = self.coordinator.serial.clone().lock_owned().await;
        let pass = self.start_pass();
        within("roster capture", ready)
            .await
            .expect("capture is waiting");
        release.send(()).expect("release roster capture");
        (gate, pass)
    }

    /// Start a pass over r1 and stop it between r1's committed row and the
    /// completion unit: the test queues for the coordinator lock while the
    /// member still holds it.
    async fn pass_after_last_row(&self) -> (tokio::sync::OwnedMutexGuard<()>, Pass) {
        let (reached, release) = self.storage_clock.arm_at_row(&self.processes);
        let pass = self.start_pass();
        within("the member row", reached)
            .await
            .expect("the member row is in the writer");
        let mut gate = std::pin::pin!(self.coordinator.serial.clone().lock_owned());
        assert!(futures::poll!(&mut gate).is_pending());
        release.send(()).expect("the writer waits on the row");
        (within("the coordinator lock", gate).await, pass)
    }

    async fn lose_view(&self, loss: Loss) -> Option<Refresh> {
        let finish = self.coordinator.finish.clone();
        match loss {
            Loss::Refreshing => {
                let (reached, was_reached) = oneshot::channel();
                let (let_go, release) = oneshot::channel::<()>();
                let refresh = tokio::spawn(async move {
                    finish
                        .recover_with(|_| async move {
                            let _ = reached.send(());
                            let _ = release.await;
                            Handoff::default()
                        })
                        .await
                        .expect("the held refresh completes");
                });
                within("the refresh", was_reached)
                    .await
                    .expect("the refresh holds serial");
                return Some((let_go, refresh));
            }
            Loss::FailedInventory => {
                unreadable_intent(&self.data, false);
                assert!(within("the recovery", finish.recover()).await.is_err());
            }
            Loss::ShortTraversal => {
                self.faults.traversal_fails.store(true, Ordering::Release);
                assert!(within("the recovery", finish.recover()).await.is_err());
            }
            Loss::FailedWorker => {
                let mut dead = self.finish.clone();
                dead.run = "r9".into();
                self.faults.persist_panics.store(true, Ordering::Release);
                assert!(
                    within("the dead worker", finish.submit(dead))
                        .await
                        .is_err()
                );
                for _ in 0..100 {
                    let _ = within("the recovery", finish.recover()).await;
                    if finish.report().await.failed {
                        break;
                    }
                    tokio::task::yield_now().await;
                }
                assert!(finish.report().await.failed);
            }
        }
        None
    }

    /// Restore the view where the loss allows it. A failed worker is permanent
    /// for this process, so it answers false.
    async fn restore_view(&self, loss: Loss, refresh: Option<Refresh>) -> bool {
        match loss {
            Loss::Refreshing => {
                let (let_go, refresh) = refresh.expect("a held refresh");
                let_go.send(()).expect("the refresh waits");
                within("the refresh task", refresh)
                    .await
                    .expect("the refresh task");
            }
            Loss::FailedInventory => unreadable_intent(&self.data, true),
            Loss::ShortTraversal => self.faults.traversal_fails.store(false, Ordering::Release),
            Loss::FailedWorker => return false,
        }
        within("the recovery", self.coordinator.finish.recover())
            .await
            .expect("restore the checked view");
        true
    }
}

#[tokio::test]
async fn view_lost_before_an_empty_roster_completes_keeps_due_and_rebuilds_the_roster() {
    for loss in LOSSES {
        let f = Fixture::new(Identity::Matching).await;
        assert!(within("the first pass", f.pass()).await.unwrap());
        let before = f.job().await.expect("a completed pass");
        f.clock.set_ms(before.due_at.expect("a committed due"));
        let (gate, pass) = f.admitted_pass().await;
        let lost = f.lose_view(loss).await;
        drop(gate);
        let answer = within("the pass", pass).await.unwrap();
        assert!(
            matches!(answer, Err(Error::Unchecked)),
            "{loss:?}: {answer:?}"
        );
        assert_eq!(f.job().await.as_ref(), Some(&before), "{loss:?}");

        // A lease taken after the refused attempt belongs to the retry: the
        // incomplete pass is rebuilt from the head at the same due.
        f.add_independent(["r2", "t2", "a2"]).await;
        let expires = f.view().await.read_lease("t2").await.unwrap().unwrap();
        let due = before.due_at.expect("a committed due");
        f.clock.set_ms(due.max(expires.expires_at + 1));
        if f.restore_view(loss, lost).await {
            assert!(within("the retry", f.pass()).await.unwrap(), "{loss:?}");
            f.assert_ended("r2", "t2").await;
            assert!(f.job().await.unwrap().due_at > before.due_at, "{loss:?}");
        } else {
            assert!(matches!(
                within("the retry", f.pass()).await,
                Err(Error::Unchecked)
            ));
            assert_eq!(f.job().await.as_ref(), Some(&before));
        }
        f.close().await;
    }
}

#[tokio::test]
async fn view_lost_after_the_last_row_keeps_the_row_and_records_no_completion() {
    for loss in LOSSES {
        let f = Fixture::new(Identity::Matching).await;
        let (gate, pass) = f.pass_after_last_row().await;
        let lost = f.lose_view(loss).await;
        drop(gate);
        let answer = within("the pass", pass).await.unwrap();
        assert!(
            matches!(answer, Err(Error::Unchecked)),
            "{loss:?}: {answer:?}"
        );
        f.assert_ended("r1", "t1").await;
        let job = f.job().await.expect("the committed row");
        assert!(
            matches!(job.step, ExpiryStepKind::Row { .. }),
            "{loss:?}: {job:?}"
        );
        assert_eq!(job.due_at, None, "{loss:?}");
        if f.restore_view(loss, lost).await {
            assert!(within("the retry", f.pass()).await.unwrap(), "{loss:?}");
            assert_eq!(f.job().await.unwrap().step, ExpiryStepKind::Complete);
        }
        f.close().await;
    }
}

#[tokio::test]
async fn refresh_holding_serial_is_an_unknown_view_and_not_publication_contention() {
    let f = Fixture::new(Identity::Matching).await;
    let before = f.run().await;
    let (gate, pass) = f.admitted_pass().await;
    let lost = f.lose_view(Loss::Refreshing).await;
    drop(gate);
    let answer = within("the pass", pass).await.unwrap();
    assert!(matches!(answer, Err(Error::Unchecked)), "{answer:?}");
    assert!(matches!(
        within("the member", f.member()).await,
        Err(Error::Unchecked)
    ));
    assert_eq!(f.coordinator.finish.report().await.contended_expiries, 0);
    f.assert_untouched(before).await;

    assert!(f.restore_view(Loss::Refreshing, lost).await);
    assert!(within("the retry", f.pass()).await.unwrap());
    f.assert_ended("r1", "t1").await;
    f.close().await;
}

#[tokio::test]
async fn worker_failure_recorded_during_the_lookup_keeps_the_member_and_due() {
    let f = Fixture::new(Identity::Matching).await;
    let dead = f.add_independent(["r2", "t2", "a2"]).await;
    let late = f.add_independent(["r3", "t3", "a3"]).await;
    let before = f.run().await;
    f.faults.persist_panics.store(true, Ordering::Release);
    assert!(
        within("the dead worker", f.coordinator.finish.submit(dead))
            .await
            .is_err()
    );
    // Dead, but nothing has joined it yet: the pass is admitted.
    assert!(!f.coordinator.finish.report().await.failed);

    let (reached, release) = arm(&f.faults.lookup, "r1");
    let pass = f.start_pass();
    within("the lookup", reached)
        .await
        .expect("the member holds custody for its lookup");
    {
        // Another finish joins the dead worker without taking `serial`.
        let mut late = std::pin::pin!(f.coordinator.finish.submit(late));
        assert!(futures::poll!(&mut late).is_pending());
        assert!(f.coordinator.finish.report().await.failed);
        release.send(()).unwrap();

        let answer = within("the pass", pass).await.unwrap();
        assert!(matches!(answer, Err(Error::Unchecked)), "{answer:?}");
        f.assert_untouched(before).await;
        assert_eq!(
            within("the late finish", late).await,
            Ok(Disposition::Committed)
        );
    }
    f.close().await;
}

#[tokio::test]
async fn completion_holds_the_checked_view_until_its_unit_settles() {
    let f = Fixture::new(Identity::Matching).await;
    let (gate, pass) = f.pass_after_last_row().await;
    let (reached, release) = f.storage_clock.arm_next();
    drop(gate);
    within("the completion unit", reached)
        .await
        .expect("the completion unit is in the writer");
    let state = tokio::time::timeout(
        std::time::Duration::from_millis(200),
        f.coordinator.finish.report(),
    )
    .await;
    assert!(state.is_err(), "finish state was free during completion");
    let coordinator = f.coordinator.clone();
    let mut stopping = tokio::spawn(async move { coordinator.shutdown().await });
    assert!(futures::poll!(&mut stopping).is_pending());
    release.send(()).unwrap();
    assert!(within("the pass", pass).await.unwrap().unwrap());
    within("the shutdown", stopping)
        .await
        .expect("shutdown after the settled completion");
    assert_eq!(f.job().await.unwrap().step, ExpiryStepKind::Complete);
    f.close().await;
}

#[tokio::test]
async fn view_lost_after_the_last_member_was_contended_keeps_due_and_retries_it() {
    for loss in LOSSES {
        let f = Fixture::new(Identity::Matching).await;
        let before = f.run().await;
        // A publication for a run outside the roster holds `serial`.
        let mut other = f.finish.clone();
        other.run = "r8".into();
        let (publishing, publish) = arm(&f.faults.persist, "r8");
        let finish = f.coordinator.finish.clone();
        let settling = tokio::spawn(async move { finish.submit(other).await });
        within("the publication", publishing)
            .await
            .expect("the publication holds serial");

        let (gate, pass) = f.admitted_pass().await;
        // Hold finish state, so the member stops while it counts its contention
        // and the test can queue for the coordinator lock behind it.
        let state = f
            .coordinator
            .finish
            .expiry_view()
            .await
            .expect("a known view");
        drop(gate);
        within("the member took the coordinator lock", async {
            while f.coordinator.serial.try_lock().is_ok() {
                tokio::task::yield_now().await;
            }
        })
        .await;
        let mut gate = std::pin::pin!(f.coordinator.serial.clone().lock_owned());
        assert!(futures::poll!(&mut gate).is_pending());
        drop(state);
        let gate = within("the coordinator lock", gate).await;
        assert_eq!(f.coordinator.finish.report().await.contended_expiries, 1);
        publish.send(()).expect("the publication waits");
        let _ = within("the publication outcome", settling)
            .await
            .expect("the publication settles");

        let lost = f.lose_view(loss).await;
        drop(gate);
        let answer = within("the pass", pass).await.expect("the pass task");
        assert!(
            matches!(answer, Err(Error::Unchecked)),
            "{loss:?}: {answer:?}"
        );
        f.assert_untouched(before).await;
        if f.restore_view(loss, lost).await {
            assert!(
                within("the retry", f.pass()).await.expect("the retry"),
                "{loss:?}"
            );
            f.assert_ended("r1", "t1").await;
        }
        f.close().await;
    }
}

/// Storage whose next snapshot waits for the test.
struct HeldReads {
    inner: Arc<dyn Storage>,
    stop: HoldSlot,
}

#[async_trait::async_trait]
impl Storage for HeldReads {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        stop_at(&self.stop, "read").await;
        self.inner.read(caller).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.inner.write(caller, lane, work).await
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

#[tokio::test]
async fn joined_inventory_is_an_unknown_view_until_a_refresh_completes() {
    let f = Fixture::new(Identity::Matching).await;
    let held = Arc::new(HeldReads {
        inner: f.store.clone(),
        stop: Default::default(),
    });
    let owner = Owner::new(
        held.clone(),
        f.spool.clone(),
        caller(),
        f.finish.lineage.clone(),
    );
    assert!(
        within("the owner recovery", owner.recover())
            .await
            .unwrap()
            .claims_allowed()
    );
    assert!(owner.expiry_inventory_known().await);

    let (reached, release) = arm(&held.stop, "read");
    let joined = owner.clone();
    let joined = tokio::spawn(async move { joined.joined_report().await });
    within("the joined read", reached)
        .await
        .expect("the joined report is reading removals");
    assert!(!owner.expiry_inventory_known().await);
    assert!(matches!(
        within("the member custody", owner.expiry_custody("r1"))
            .await
            .map(|_| ()),
        Err(Withheld::Unknown)
    ));
    let report = owner.report().await;
    assert_eq!(report.contended_expiries, 0);
    assert!(report.claims_allowed(), "claims do not read the refresh");
    release.send(()).unwrap();
    within("the joined report", joined).await.unwrap();
    assert!(owner.expiry_inventory_known().await);

    // An abandoned inventory never reported: fail closed until one does.
    let (reached, _release) = arm(&held.stop, "read");
    {
        let mut abandoned = std::pin::pin!(owner.joined_report());
        tokio::select! {
            biased;
            _ = &mut abandoned => panic!("the inventory read was not held"),
            reached = within("the abandoned read", reached) => reached.unwrap(),
        }
    }
    assert!(!owner.expiry_inventory_known().await);
    within("the owner recovery", owner.recover()).await.unwrap();
    assert!(owner.expiry_inventory_known().await);
    within("the owner shutdown", owner.shutdown())
        .await
        .unwrap();
    f.close().await;
}

#[tokio::test]
async fn sqlite_expired_run_accepts_usage_from_original_claim() {
    let f = Fixture::new(Identity::Matching).await;
    assert!(f.pass().await.unwrap());
    assert!(f.view().await.read_lease("t1").await.unwrap().is_none());
    super::super::super::finish::tests::assert_original_claim_fills_only_missing_usage(
        f.store.clone(),
        f.coordinator.finish.clone(),
        caller(),
        f.finish.clone(),
        None,
    )
    .await;
    f.close().await;
}

/// #1591: expiry closes a marked run that no worker supervises. The run keeps
/// its warning and the task gets no retry.
#[tokio::test]
async fn expiry_closes_a_marked_run_with_its_warning_and_no_retry() {
    let c = Fixture::new(Identity::Matching).await;
    let warning = format!("{}branch synthetic", orch_domain::Run::MERGE_STARTED_PREFIX);
    let marked = warning.clone();
    c.store
        .transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Run, "r1")?.expect("seeded Run");
            let Entity::Run(mut run) = row.entity else {
                unreachable!();
            };
            run.error = Some(marked);
            unit.update(Entity::Run(run), row.revision)?;
            Ok(())
        })
        .await
        .expect("mark the run");

    c.member().await.expect("judge the member");

    c.assert_ended("r1", "t1").await;
    let view = c.view().await;
    let Some(Entity::Run(run)) = view
        .get(EntityKind::Run, "r1")
        .await
        .expect("read the ended Run")
        .map(|record| record.entity)
    else {
        panic!("expected the seeded Run");
    };
    assert_eq!(run.error.as_deref(), Some(warning.as_str()));
    let Some(Entity::Task(task)) = view
        .get(EntityKind::Task, "t1")
        .await
        .expect("read the task")
        .map(|record| record.entity)
    else {
        panic!("expected the seeded Task");
    };
    assert_eq!(task.status, TaskStatus::Cancelled);
    assert_eq!(view.read_retry("t1").await.expect("read the retry"), None);
}
