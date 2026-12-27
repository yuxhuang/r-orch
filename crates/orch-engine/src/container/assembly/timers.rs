//! The inactive maintenance timer of this assembly (R43, R139): the five jobs
//! with a stored due time, and lease expiry. Nothing in production starts it.
//!
//! At a stop, what the timer has handed to storage before the fence is
//! admitted, a due save and a passive checkpoint included. After the fence it
//! hands over nothing, and [`Timers::settled`] returns once the driver, an
//! admitted expiry pass and every admitted operation have ended. Storage closes
//! after that. No bound is applied here: the bound of a stop is its owner's.
//!
//! Not built here: the performance of pending intents (only finished ones are
//! deleted), attention evaluation, context and message expiry, the event prune,
//! the blob sweep and the daemon-wide attention queue.

use std::{
    collections::BTreeMap,
    sync::{Arc, Mutex, OnceLock, PoisonError},
    time::Duration,
};

use async_trait::async_trait;
use futures::{FutureExt, future::BoxFuture};
use orch_core::{
    clock::Clock,
    error::{Error, Result},
    store::{
        self, Caller, CommitEvidence, Lane, ReadSnapshot, Storage, StoreError, WriteWork,
        wal::{CheckpointCall, WalBacklog, WalStore},
    },
};
use orch_infra::sqlite::{DueJob, DueTimeStore, SqliteStorage};
use tokio::{sync::RwLock, task::JoinHandle};
use tokio_util::sync::CancellationToken;

use super::{Inactive, store_error};
use crate::{
    attention::persist::Evaluator,
    maintenance::{
        driver::{Driver, Stopped},
        handlers::{DueTimes, WithOptimize},
        jobs::wal::WalCheckpoint,
        optimize::Optimizer,
        prune::Retention,
        timer::Job,
    },
    orchestrator::lifecycle_v2::assembly::TimerExpiry,
};

/// The jobs that have a stored due time, and the key that stores each.
const STORED: [(Job, DueJob); 5] = [
    (Job::PerformIntents, DueJob::PerformIntents),
    (Job::ExpireRequestKeys, DueJob::ExpireRequestKeys),
    (Job::CheckpointWal, DueJob::CheckpointWal),
    (Job::ExpireAttention, DueJob::ExpireAttention),
    (Job::OptimizeDb, DueJob::OptimizeDb),
];

/// R84's `attention.resolved_retention_days`, which no setting carries yet.
const ATTENTION_RETENTION: Duration = Duration::from_secs(90 * 24 * 60 * 60);

fn stopping() -> StoreError {
    StoreError::Backend(Error::other("the maintenance timer is stopping"))
}

/// Admits the timer's operations and keeps each one until it returns.
#[derive(Clone, Default)]
struct Handover {
    /// Held over the check of the stop and the first poll of a submission.
    fence: Arc<Mutex<()>>,
    /// The stop of the driver, of the checkpoint job and of the expiry pass.
    stop: CancellationToken,
    /// Each admitted operation holds a read of it until it returns.
    admitted: Arc<RwLock<()>>,
}

impl Handover {
    /// Hand `submission` to storage unless the fence is up. Its first poll is
    /// where storage takes the operation over: a write is queued, a due save
    /// is spawned and a checkpoint is given to its blocking thread. The rest
    /// runs on a task of its own, so a caller that stops waiting neither
    /// cancels it nor lets it out of the settlement.
    async fn admit<T: Send + 'static>(
        &self,
        mut submission: BoxFuture<'static, store::Result<T>>,
    ) -> store::Result<T> {
        let operation = {
            let _fence = self.fence.lock().unwrap_or_else(PoisonError::into_inner);
            if self.stop.is_cancelled() {
                return Err(stopping());
            }
            // Refused only while a settlement waits, which follows the fence.
            let held = self
                .admitted
                .clone()
                .try_read_owned()
                .map_err(|_| stopping())?;
            if let Some(answer) = submission.as_mut().now_or_never() {
                return answer;
            }
            tokio::spawn(async move {
                let answer = submission.await;
                drop(held);
                answer
            })
        };
        operation.await.unwrap_or_else(|_| {
            Err(StoreError::Backend(Error::other(
                "a maintenance operation was lost",
            )))
        })
    }

    /// Once this returns, nothing more is handed over. `first` runs before the
    /// stop is raised, with no handover under way.
    fn close(&self, first: impl FnOnce()) {
        let _fence = self.fence.lock().unwrap_or_else(PoisonError::into_inner);
        first();
        self.stop.cancel();
    }

    async fn settled(&self) {
        drop(self.admitted.write().await);
    }
}

/// One storage port as the timer reaches it: every change goes through the
/// handover.
struct Fenced<P: ?Sized> {
    port: Arc<P>,
    handover: Handover,
}

impl<P: ?Sized> Fenced<P> {
    fn new(port: Arc<P>, handover: &Handover) -> Self {
        Self {
            port,
            handover: handover.clone(),
        }
    }
}

#[async_trait]
impl Storage for Fenced<dyn Storage> {
    async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
        self.port.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> store::Result<()> {
        let port = self.port.clone();
        self.handover
            .admit(async move { port.write(caller, lane, work).await }.boxed())
            .await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> store::Result<()> {
        let port = self.port.clone();
        self.handover
            .admit(
                async move { port.write_daemon_owned(caller, lane, work, evidence).await }.boxed(),
            )
            .await
    }
}

#[async_trait]
impl WalStore for Fenced<dyn WalStore> {
    fn wal_backlog(&self, caller: Caller) -> store::Result<WalBacklog> {
        self.port.wal_backlog(caller)
    }

    async fn checkpoint_wal(&self, caller: Caller) -> store::Result<CheckpointCall> {
        let port = self.port.clone();
        self.handover
            .admit(async move { port.checkpoint_wal(caller).await }.boxed())
            .await
    }
}

#[async_trait]
impl DueTimes for Fenced<dyn DueTimes> {
    async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
        let port = self.port.clone();
        self.handover
            .admit(async move { port.save(job, due_at).await }.boxed())
            .await
    }
}

#[async_trait]
impl Optimizer for Fenced<dyn Optimizer> {
    async fn optimize_database(&self, caller: Caller) -> store::Result<()> {
        let port = self.port.clone();
        self.handover
            .admit(async move { port.optimize_database(caller).await }.boxed())
            .await
    }
}

struct SqliteDueTimes(DueTimeStore);

#[async_trait]
impl DueTimes for SqliteDueTimes {
    async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
        let Some(&(_, stored)) = STORED.iter().find(|(known, _)| *known == job) else {
            return Err(StoreError::Unrepresentable);
        };
        self.0.save(stored, due_at).await
    }
}

struct SqliteOptimizer(Arc<SqliteStorage>);

#[async_trait]
impl Optimizer for SqliteOptimizer {
    async fn optimize_database(&self, caller: Caller) -> store::Result<()> {
        self.0.optimize_database(caller).await
    }
}

/// The ports that the jobs change storage through, before the fence is put on
/// them.
struct Ports {
    storage: Arc<dyn Storage>,
    wal: Arc<dyn WalStore>,
    due: Arc<dyn DueTimes>,
    optimizer: Arc<dyn Optimizer>,
}

impl Ports {
    fn of(storage: Arc<SqliteStorage>, due: DueTimeStore) -> Self {
        Self {
            storage: storage.clone(),
            wal: storage.clone(),
            due: Arc::new(SqliteDueTimes(due)),
            optimizer: Arc::new(SqliteOptimizer(storage)),
        }
    }
}

/// The timer of one inactive runtime.
pub(super) struct Timers {
    clock: Arc<dyn Clock>,
    handover: Handover,
    expiry: OnceLock<Arc<TimerExpiry>>,
    driver: tokio::sync::Mutex<Option<JoinHandle<Stopped>>>,
}

impl Timers {
    pub(super) fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            handover: Handover::default(),
            expiry: OnceLock::new(),
            driver: Default::default(),
        }
    }

    /// The fence of a stop. Once this returns the timer starts no job and hands
    /// nothing to storage. The runtime's admission closes before the shared stop
    /// is raised, as the expiry binding's close requires.
    pub(super) fn close(&self) {
        self.handover.close(|| {
            if let Some(expiry) = self.expiry.get() {
                expiry.close();
            }
        });
    }

    /// Wait for the driver, then for an admitted expiry pass and every admitted
    /// operation. Only [`close`](Self::close) ends the driver. A waiter that
    /// goes away leaves all of it here for the next one.
    pub(super) async fn settled(&self) {
        {
            let mut driver = self.driver.lock().await;
            if let Some(task) = driver.as_mut() {
                if task.await.is_err() {
                    tracing::warn!("the maintenance timer was lost");
                }
                *driver = None;
            }
        }
        if let Some(expiry) = self.expiry.get() {
            expiry.settled().await;
        }
        self.handover.settled().await;
    }
}

impl Inactive {
    /// Start this runtime's maintenance timer. It opens the one expiry writer of
    /// the runtime's authority, so a second start is refused. Inactive: only
    /// tests call it.
    pub(super) async fn start_timers(&self) -> Result<()> {
        let due = self
            .storage
            .due_times(self.caller.clone())
            .map_err(store_error)?;
        let saved = due.load().await.map_err(store_error)?;
        self.start_timers_over(saved, Ports::of(self.storage.clone(), due))
            .await
    }

    async fn start_timers_over(&self, saved: BTreeMap<DueJob, i64>, ports: Ports) -> Result<()> {
        let mut driver = self.timers.driver.lock().await;
        let handover = self.timers.handover.clone();
        if handover.stop.is_cancelled() || self.work.is_sealed() {
            return Err(Error::other("inactive runtime is stopping"));
        }
        let expiry = self
            .lifecycle
            .timer_expiry(self.storage.clone(), handover.stop.clone())
            .await
            .map_err(store_error)?;
        let expiry = self.timers.expiry.get_or_init(|| Arc::new(expiry)).clone();
        // A close that came before the owner was set did not reach the runtime.
        if handover.stop.is_cancelled() {
            expiry.close();
            return Err(Error::other("inactive runtime is stopping"));
        }

        // A job with no due time is due at once, and no row is written for it
        // until it has run.
        let clock = self.timers.clock.clone();
        let now = clock.now_ms();
        let mut loaded: BTreeMap<Job, i64> = STORED
            .iter()
            .filter_map(|&(job, key)| saved.get(&key).map(|&due| (job, due)))
            .collect();
        if let Some(due) = expiry.due_at() {
            loaded.insert(Job::LeaseExpiry, due);
        }
        let first: BTreeMap<Job, i64> = STORED
            .iter()
            .map(|&(job, _)| (job, now))
            .chain([(Job::LeaseExpiry, now)])
            .collect();

        let storage: Arc<dyn Storage> = Arc::new(Fenced::new(ports.storage, &handover));
        let wal = WalCheckpoint::new(
            Arc::new(Fenced::new(ports.wal, &handover)),
            self.caller.clone(),
            clock.clone(),
            handover.stop.clone(),
            loaded.get(&Job::CheckpointWal).copied().unwrap_or(now),
        );
        let mut handlers = super::retention::handlers(
            self.storage.clone(),
            self.caller.clone(),
            clock.clone(),
            Retention::default(),
            expiry,
            wal,
            Arc::new(Fenced::new(ports.due, &handover)),
        );
        // The jobs change storage through the fence. The event prune is given no
        // due time here, so its pruner is never called.
        handlers.storage = storage.clone();
        let evaluator = Evaluator::new(storage, self.caller.principal.clone());
        let optimizer: Fenced<dyn Optimizer> = Fenced::new(ports.optimizer, &handover);
        let caller = self.caller.clone();
        let stop = handover.stop.clone();
        *driver = Some(tokio::spawn(async move {
            let attention = handlers.with_attention_expiry(&evaluator, ATTENTION_RETENTION);
            let jobs = WithOptimize {
                jobs: &attention,
                optimizer: &optimizer,
                clock: clock.as_ref(),
                caller,
            };
            // Every admitted operation is kept by the handover, so the driver
            // need not wait for a checkpoint of its own.
            Driver::with_defaults(loaded, first)
                .run(&jobs, clock.as_ref(), stop, Duration::ZERO)
                .await
        }));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::container::assembly::{
        NativeRuntime,
        tests::{fixture_root, holder, seams},
        with_stop_test_runtime,
    };
    use orch_core::store::{
        ConfigEntry, Entity, EntityKind, Filter, PageRequest, Principal, Record, StorageExt,
        leases::ClaimedRunOutcome,
    };
    use orch_infra::{data_dir::DataDir, process::EnvSnapshot};
    use std::{
        os::unix::fs::PermissionsExt,
        path::Path,
        pin::pin,
        sync::atomic::{AtomicUsize, Ordering},
    };
    use tokio::sync::{Notify, Semaphore};

    fn caller() -> Caller {
        Caller {
            project: "synthetic-timers".into(),
            principal: Principal::Owner {
                identity: "synthetic-owner".into(),
            },
        }
    }

    async fn open(root: &Path) -> NativeRuntime {
        std::fs::create_dir(root.join(".orchestry")).unwrap();
        let image = root.join("unused-held-image");
        std::fs::write(&image, b"#!/bin/sh\nexit 127\n").unwrap();
        std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700)).unwrap();
        let data = Arc::new(DataDir::acquire(&root.join("data"), &holder()).unwrap());
        Box::pin(NativeRuntime::build(
            root.to_path_buf(),
            data,
            caller(),
            image,
            EnvSnapshot {
                base: vec![("HOME".into(), root.as_os_str().into())],
                forced: vec![],
            },
            seams(root),
        ))
        .await
        .unwrap()
    }

    /// One finished run of an invented task, written through storage.
    async fn seed_run(storage: &SqliteStorage) {
        let mut run = orch_core::test_support::make_run();
        run.id = "run_seeded".into();
        run.task_id = "tsk_seeded".into();
        run.agent_id = "agt_seeded".into();
        run.status = orch_domain::RunStatus::Succeeded;
        run.finished_at = Some("2026-01-01T00:00:00Z".into());
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, 0)?
                else {
                    panic!("fresh seeded claim is blocked");
                };
                unit.release_lease(&lease.task, &lease.lineage, lease.epoch)
            })
            .await
            .unwrap();
    }

    async fn runs(storage: &SqliteStorage) -> Vec<Record> {
        let view = storage.read(caller()).await.unwrap();
        let all = Filter::Runs {
            task: None,
            agent: None,
            finished_since: None,
        };
        let page = view.list(&all, &PageRequest::default()).await.unwrap();
        page.items
    }

    /// Where an operation waits after it was handed over.
    struct Gate {
        entered: Notify,
        entries: AtomicUsize,
        release: Semaphore,
    }

    impl Default for Gate {
        fn default() -> Self {
            Self {
                entered: Notify::new(),
                entries: AtomicUsize::new(0),
                release: Semaphore::new(0),
            }
        }
    }

    impl Gate {
        async fn pass(&self) {
            self.entries.fetch_add(1, Ordering::SeqCst);
            self.entered.notify_one();
            self.release.acquire().await.unwrap().forget();
        }

        fn open(&self) {
            self.release.add_permits(1_000);
        }

        fn entries(&self) -> usize {
            self.entries.load(Ordering::SeqCst)
        }
    }

    /// A checkpoint held in its setup, before the real one.
    struct HeldWal {
        real: Arc<dyn WalStore>,
        gate: Arc<Gate>,
        succeeded: Arc<Mutex<Vec<bool>>>,
    }

    #[async_trait]
    impl WalStore for HeldWal {
        fn wal_backlog(&self, caller: Caller) -> store::Result<WalBacklog> {
            self.real.wal_backlog(caller)
        }

        async fn checkpoint_wal(&self, caller: Caller) -> store::Result<CheckpointCall> {
            self.gate.pass().await;
            let answer = self.real.checkpoint_wal(caller).await;
            self.succeeded
                .lock()
                .unwrap()
                .push(matches!(answer, Ok(CheckpointCall::Succeeded(_))));
            answer
        }
    }

    /// Due saves held before the real ones.
    struct HeldDue {
        real: Arc<dyn DueTimes>,
        gate: Arc<Gate>,
        saved: Arc<Mutex<Vec<(Job, i64)>>>,
    }

    #[async_trait]
    impl DueTimes for HeldDue {
        async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
            self.gate.pass().await;
            self.real.save(job, due_at).await?;
            self.saved.lock().unwrap().push((job, due_at));
            Ok(())
        }
    }

    async fn real_ports(engine: &Inactive) -> (BTreeMap<DueJob, i64>, DueTimeStore, Ports) {
        let due = engine.storage.due_times(caller()).unwrap();
        let saved = due.load().await.unwrap();
        let ports = Ports::of(engine.storage.clone(), due.clone());
        (saved, due, ports)
    }

    /// Poll `settled` until the driver has been joined, and show that it still
    /// waits. A settlement that skipped what is held would be ready by then.
    async fn waits_past_the_driver(timers: &Timers, settled: &mut (impl Future + Unpin)) {
        loop {
            assert!(
                futures::poll!(&mut *settled).is_pending(),
                "settled while an admitted operation is held"
            );
            if timers
                .driver
                .try_lock()
                .is_ok_and(|driver| driver.is_none())
            {
                break;
            }
            tokio::task::yield_now().await;
        }
        for _ in 0..100 {
            tokio::task::yield_now().await;
            assert!(
                futures::poll!(&mut *settled).is_pending(),
                "settled while an admitted operation is held"
            );
        }
    }

    #[test]
    fn a_checkpoint_held_in_its_setup_keeps_stop_pending_and_storage_open() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let runtime = open(root.path()).await;
            let engine = runtime.inner.clone();
            seed_run(&engine.storage).await;
            let before = runs(&engine.storage).await;
            assert_eq!(before.len(), 1, "the query shows a written run");

            let gate = Arc::new(Gate::default());
            let succeeded = Arc::new(Mutex::new(Vec::new()));
            let (saved, _, mut ports) = real_ports(&engine).await;
            ports.wal = Arc::new(HeldWal {
                real: ports.wal,
                gate: gate.clone(),
                succeeded: succeeded.clone(),
            });
            engine.start_timers_over(saved, ports).await.unwrap();
            gate.entered.notified().await;
            assert_eq!(runs(&engine.storage).await, before);
            drop(engine);

            let mut stop = runtime.stop();
            assert!(
                tokio::time::timeout(Duration::from_millis(500), stop.wait())
                    .await
                    .is_err(),
                "the stop did not wait for the admitted checkpoint"
            );
            assert!(succeeded.lock().unwrap().is_empty());

            gate.open();
            stop.wait().await.as_ref().expect("a settled stop");
            // It ran against storage that was still open, and only once.
            assert_eq!(*succeeded.lock().unwrap(), [true]);
            assert_eq!(gate.entries(), 1);
        });
    }

    #[test]
    fn a_due_save_whose_waiter_is_dropped_is_still_waited_for() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let runtime = open(root.path()).await;
            let engine = runtime.inner.clone();
            let gate = Arc::new(Gate::default());
            let landed = Arc::new(Mutex::new(Vec::new()));
            let (saved, due, mut ports) = real_ports(&engine).await;
            ports.due = Arc::new(HeldDue {
                real: ports.due,
                gate: gate.clone(),
                saved: landed.clone(),
            });
            engine.start_timers_over(saved, ports).await.unwrap();
            gate.entered.notified().await;

            engine.timers.close();
            let admitted = gate.entries();
            let mut settled = pin!(engine.timers.settled());
            waits_past_the_driver(&engine.timers, &mut settled).await;
            assert!(landed.lock().unwrap().is_empty());

            gate.open();
            settled.await;
            // Every admitted save landed, and no other was handed over.
            let landed = landed.lock().unwrap().clone();
            assert_eq!(landed.len(), admitted);
            assert_eq!(gate.entries(), admitted);
            let stored = due.load().await.unwrap();
            for (job, at) in landed {
                let (_, key) = STORED.iter().find(|(known, _)| *known == job).unwrap();
                assert_eq!(stored.get(key), Some(&at), "{job:?}");
            }
            Box::pin(runtime.shutdown()).await;
        });
    }

    #[test]
    fn a_held_expiry_pass_keeps_settlement_pending_and_completes_nothing() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let runtime = open(root.path()).await;
            let engine = runtime.inner.clone();
            seed_run(&engine.storage).await;
            let before = runs(&engine.storage).await;
            engine.start_timers().await.unwrap();
            let expiry = engine.timers.expiry.get().unwrap().clone();
            // Taken before the driver first runs, so the pass stops here.
            let writer = expiry.hold_writer().await;
            // The pass is admitted once its settlement has something to wait for.
            while futures::poll!(pin!(expiry.settled())).is_ready() {
                tokio::task::yield_now().await;
            }

            engine.timers.close();
            let mut settled = pin!(engine.timers.settled());
            waits_past_the_driver(&engine.timers, &mut settled).await;

            drop(writer);
            settled.await;
            let view = engine.storage.read(caller()).await.unwrap();
            assert_eq!(view.read_expiry_job().await.unwrap(), None);
            drop(view);
            assert_eq!(runs(&engine.storage).await, before);
            Box::pin(runtime.shutdown()).await;
        });
    }

    #[test]
    fn nothing_is_handed_over_after_the_fence() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let runtime = open(root.path()).await;
            let engine = runtime.inner.clone();
            let gate = Arc::new(Gate::default());
            gate.open();
            let succeeded = Arc::new(Mutex::new(Vec::new()));
            let landed = Arc::new(Mutex::new(Vec::new()));
            let (_, due, ports) = real_ports(&engine).await;
            let handover = Handover::default();
            let storage: Arc<dyn Storage> = Arc::new(Fenced::new(ports.storage, &handover));
            let wal: Fenced<dyn WalStore> = Fenced::new(
                Arc::new(HeldWal {
                    real: ports.wal,
                    gate: gate.clone(),
                    succeeded: succeeded.clone(),
                }),
                &handover,
            );
            let saves: Fenced<dyn DueTimes> = Fenced::new(
                Arc::new(HeldDue {
                    real: ports.due,
                    gate: gate.clone(),
                    saved: landed.clone(),
                }),
                &handover,
            );
            let optimizer: Fenced<dyn Optimizer> = Fenced::new(ports.optimizer, &handover);
            let entry = |key: &str| {
                Entity::Config(ConfigEntry {
                    key: key.into(),
                    value: "synthetic".into(),
                })
            };
            let first = entry("before");
            let second = entry("after");

            storage
                .transaction(caller(), Lane::Maintenance, move |unit| unit.create(first))
                .await
                .unwrap();
            wal.checkpoint_wal(caller()).await.unwrap();
            saves.save(Job::OptimizeDb, 1).await.unwrap();
            optimizer.optimize_database(caller()).await.unwrap();

            handover.close(|| {});
            let refused = storage
                .transaction(caller(), Lane::Maintenance, move |unit| unit.create(second))
                .await;
            assert!(refused.is_err());
            assert!(wal.checkpoint_wal(caller()).await.is_err());
            assert!(saves.save(Job::OptimizeDb, 2).await.is_err());
            assert!(optimizer.optimize_database(caller()).await.is_err());
            handover.settled().await;

            // Storage is still open: only the fence kept the second ones out.
            assert_eq!(gate.entries(), 2);
            assert_eq!(*succeeded.lock().unwrap(), [true]);
            assert_eq!(due.load().await.unwrap()[&DueJob::OptimizeDb], 1);
            let view = engine.storage.read(caller()).await.unwrap();
            assert!(
                view.get(EntityKind::Config, "before")
                    .await
                    .unwrap()
                    .is_some()
            );
            assert!(
                view.get(EntityKind::Config, "after")
                    .await
                    .unwrap()
                    .is_none()
            );
            drop(view);
            Box::pin(runtime.shutdown()).await;
        });
    }

    #[test]
    fn the_five_stored_jobs_and_expiry_run_once_started_and_no_run_appears() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let runtime = open(root.path()).await;
            let engine = runtime.inner.clone();
            seed_run(&engine.storage).await;
            let before = runs(&engine.storage).await;
            let due = engine.storage.due_times(caller()).unwrap();
            assert!(due.load().await.unwrap().is_empty());

            engine.start_timers().await.unwrap();
            assert!(engine.start_timers().await.is_err());
            loop {
                let stored = due.load().await.unwrap();
                let view = engine.storage.read(caller()).await.unwrap();
                let expiry = view.read_expiry_job().await.unwrap();
                if stored.len() == STORED.len() && expiry.is_some_and(|job| job.due_at.is_some()) {
                    break;
                }
                drop(view);
                tokio::time::sleep(Duration::from_millis(20)).await;
            }

            engine.timers.close();
            engine.timers.settled().await;
            assert!(engine.start_timers().await.is_err());
            assert_eq!(runs(&engine.storage).await, before);
            Box::pin(runtime.shutdown()).await;
        });
    }
}
