//! The inactive maintenance timer of this assembly (R43, R139): the jobs with a
//! stored due time, and lease expiry. Nothing in production starts it.
//!
//! At a stop, what the timer has handed to storage before the fence is
//! admitted, a read, a due save and a passive checkpoint included. After the
//! fence it hands over nothing, and [`Timers::settled`] returns once the driver,
//! an admitted expiry pass and every admitted operation have ended. Storage
//! closes after that. No bound is applied here: the bound of a stop is its
//! owner's. A page of row expiry is one operation: it is handed over once and
//! ends when its read transaction has ended. Each read on an attention
//! snapshot also crosses the fence, without opening a different snapshot.
//!
//! The attention evaluation measures the machine through a probe that the
//! starter supplies. Nothing outside tests implements one.
//!
//! The timer owns the blob deletion walks and retries pending process stops
//! through the live cancellation owner. Other pending intent kinds and the
//! daemon-wide attention queue are separate.

use std::{
    collections::BTreeMap,
    io,
    num::NonZeroU64,
    path::Path,
    sync::{Arc, Mutex, MutexGuard, OnceLock, PoisonError},
    time::Duration,
};

use async_trait::async_trait;
use futures::{FutureExt, future::BoxFuture};
use orch_core::{
    clock::Clock,
    error::{Error, Result},
    store::{
        self, Caller, CommitEvidence, Lane, ReadSnapshot, Storage, StoreError, WriteWork,
        expiry::{RowExpiryCursor, RowExpiryFamily, RowExpiryPage, RowExpiryStore},
        wal::{CheckpointCall, WalBacklog, WalStore},
    },
};
use orch_infra::sqlite::{DueJob, DueTimeStore, SqliteStorage};
use tokio::{sync::RwLock, task::JoinHandle};
use tokio_util::sync::CancellationToken;

mod attention_reads;
mod blob_maintenance;
mod event_prune;

use self::attention_reads::{AttentionReads, SettledAttention};
use super::{Inactive, Lifecycle, store_error};
use crate::{
    attention::{
        inputs::{DiskInput, DiskProbe},
        persist::Evaluator,
        waiting::WaitingInput,
    },
    disk_floor::FilesystemSpace,
    maintenance::{
        dispatch::SavedDispatch,
        driver::{Driver, Stopped},
        handlers::{
            AttentionEvaluation, AttentionSubjects, DueTimes, PendingStopPages,
            WithAttentionEvaluation, WithOptimize, WithPendingStops, WithRowExpiry, WithSweep,
        },
        jobs::wal::WalCheckpoint,
        optimize::Optimizer,
        pending_blobs::{PendingBlobPages, PendingPage, WithPendingBlobs},
        timer::Job,
    },
    orchestrator::lifecycle_v2::{assembly::TimerExpiry, process_stop},
    scheduler::metrics::{MonotonicClock, SystemMonotonic},
};

/// The jobs that have a stored due time, and the key that stores each.
const STORED: [(Job, DueJob); 10] = [
    (Job::PerformIntents, DueJob::PerformIntents),
    (Job::ExpireRequestKeys, DueJob::ExpireRequestKeys),
    (Job::ExpireContext, DueJob::ExpireContext),
    (Job::ExpireMessages, DueJob::ExpireMessages),
    (Job::EvaluateAttention, DueJob::EvaluateAttention),
    (Job::CheckpointWal, DueJob::CheckpointWal),
    (Job::PruneEvents, DueJob::PruneEvents),
    (Job::SweepBlobs, DueJob::SweepBlobs),
    (Job::ExpireAttention, DueJob::ExpireAttention),
    (Job::OptimizeDb, DueJob::OptimizeDb),
];

/// The spec gives both expiry periods "as in 1.0": its daemon loop expired
/// context every second, and its peer host swept messages every thirty.
const CONTEXT_PERIOD_MS: NonZeroU64 = NonZeroU64::new(1_000).expect("one second is not zero");
const MESSAGE_PERIOD_MS: NonZeroU64 =
    NonZeroU64::new(30 * 1_000).expect("thirty seconds is not zero");

/// R84's `attention.resolved_retention_days`, which no setting carries yet.
const ATTENTION_RETENTION: Duration = Duration::from_secs(90 * 24 * 60 * 60);

const STOP_PAGE_ROWS: usize = 16;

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
    /// Share the stop boundary while tracking the attention job's operations
    /// separately from checkpointing and the other maintenance jobs.
    fn attention(&self) -> Self {
        Self {
            fence: self.fence.clone(),
            stop: self.stop.clone(),
            admitted: Arc::new(RwLock::new(())),
        }
    }

    /// Keep Stop from closing admission until one submission is handed in.
    fn permit(&self) -> Option<MutexGuard<'_, ()>> {
        let fence = self.fence.lock().unwrap_or_else(PoisonError::into_inner);
        (!self.stop.is_cancelled()).then_some(fence)
    }

    /// Hand `submission` to storage unless the fence is up. Its first poll is
    /// where storage takes the operation over: a write, a page of row expiry
    /// or the opening of a snapshot is queued, a daemon-owned write and a due
    /// save are spawned and
    /// a checkpoint is given to its blocking thread. The rest runs on a task of
    /// its own, so a caller that stops waiting neither cancels it nor lets it
    /// out of the settlement.
    async fn admit<T: Send + 'static>(
        &self,
        mut submission: BoxFuture<'static, store::Result<T>>,
    ) -> store::Result<T> {
        let operation = {
            let _permit = self.permit().ok_or_else(stopping)?;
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
        Self::answer(operation).await
    }

    /// Admit an owned operation that makes its own fenced submissions. Its
    /// first poll belongs to the owned task because it can reach that same
    /// fence even if storage answers a read immediately.
    async fn retain<T: Send + 'static>(
        &self,
        work: impl Future<Output = store::Result<T>> + Send + 'static,
    ) -> store::Result<T> {
        let operation = {
            let _permit = self.permit().ok_or_else(stopping)?;
            let held = self
                .admitted
                .clone()
                .try_read_owned()
                .map_err(|_| stopping())?;
            tokio::spawn(async move {
                let _held = held;
                work.await
            })
        };
        Self::answer(operation).await
    }

    async fn answer<T>(operation: JoinHandle<store::Result<T>>) -> store::Result<T> {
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

/// One storage port as the timer reaches it: every read and change goes through
/// the handover.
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
        let port = self.port.clone();
        self.handover
            .admit(async move { port.read(caller).await }.boxed())
            .await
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
impl RowExpiryStore for Fenced<dyn RowExpiryStore> {
    async fn read_expiry_page(
        &self,
        caller: Caller,
        family: RowExpiryFamily,
        after: Option<&RowExpiryCursor>,
        limit: usize,
    ) -> store::Result<RowExpiryPage> {
        let port = self.port.clone();
        let after = after.cloned();
        self.handover
            .admit(
                async move {
                    port.read_expiry_page(caller, family, after.as_ref(), limit)
                        .await
                }
                .boxed(),
            )
            .await
    }

    async fn read_expiry_anchor(
        &self,
        caller: Caller,
        family: RowExpiryFamily,
    ) -> store::Result<Option<RowExpiryCursor>> {
        let port = self.port.clone();
        self.handover
            .admit(async move { port.read_expiry_anchor(caller, family).await }.boxed())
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

#[async_trait]
impl SavedDispatch for Fenced<dyn SavedDispatch> {
    async fn load(&self) -> store::Result<Option<bool>> {
        let port = self.port.clone();
        self.handover
            .admit(async move { port.load().await }.boxed())
            .await
    }

    async fn save(&self, enabled: bool) -> store::Result<()> {
        let port = self.port.clone();
        self.handover
            .admit(async move { port.save(enabled).await }.boxed())
            .await
    }
}

impl orch_infra::sqlite::BlobReplayFence for Handover {
    fn permit(&self) -> Option<impl Sized + '_> {
        Handover::permit(self)
    }
}

#[async_trait]
impl PendingBlobPages for Fenced<SqliteStorage> {
    async fn highest_pending(&self, caller: Caller) -> store::Result<Option<u64>> {
        let port = self.port.clone();
        self.handover
            .admit(async move { port.highest_pending_intent(caller).await }.boxed())
            .await
    }

    async fn replay_page(
        &self,
        caller: Caller,
        after: u64,
        through: u64,
        now_ms: i64,
    ) -> store::Result<PendingPage> {
        let port = self.port.clone();
        // Keep custody of the page until it returns. Each transfer within
        // the page must also cross the Stop fence.
        let handover = self.handover.clone();
        let page = self
            .handover
            .retain(async move {
                port.replay_pending_blob_page_fenced(caller, after, through, now_ms, handover)
                    .await
            })
            .await?;
        Ok(PendingPage {
            checking: page.checking,
            incomplete: page.incomplete,
            scanned: page.scanned,
            settled: page.settled,
            deferred: page.deferred,
            refused: page.refused,
            unconfirmed: page.unconfirmed,
            next: page.next,
        })
    }
}

struct StopPages {
    sample: Fenced<SqliteStorage>,
    caller: Caller,
    lifecycle: Arc<Lifecycle>,
}

#[async_trait]
impl PendingStopPages for StopPages {
    async fn highest_pending(&self) -> store::Result<Option<u64>> {
        self.sample.highest_pending(self.caller.clone()).await
    }

    async fn read_page(&self, after: u64, through: u64) -> store::Result<process_stop::StopPage> {
        let storage = self.sample.port.clone();
        let caller = self.caller.clone();
        let handover = self.sample.handover.clone();
        self.sample
            .handover
            .retain(async move {
                let rows = storage
                    .read_pending_intents_through(caller, after, through, STOP_PAGE_ROWS, handover)
                    .await?;
                process_stop::StopPage::new(rows, after, through, STOP_PAGE_ROWS)
            })
            .await
    }

    async fn retry_stop(&self, key: process_stop::StopKey) -> store::Result<()> {
        let lifecycle = self.lifecycle.clone();
        // Keep custody of an admitted attempt even if the driver drops its
        // waiter. Stop closes both admissions.
        self.sample
            .handover
            .retain(async move {
                process_stop::retry_stop(&lifecycle, key).await;
                Ok(())
            })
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

/// The ports that the jobs reach storage through, before the fence is put on
/// them.
struct Ports {
    storage: Arc<dyn Storage>,
    /// The pages that the two row expiry jobs walk.
    pages: Arc<dyn RowExpiryStore>,
    wal: Arc<dyn WalStore>,
    due: Arc<dyn DueTimes>,
    optimizer: Arc<dyn Optimizer>,
    /// The saved dispatch switch, which the evaluation reads.
    saved: Arc<dyn SavedDispatch>,
}

impl Ports {
    fn of(storage: Arc<SqliteStorage>, due: DueTimeStore, saved: Arc<dyn SavedDispatch>) -> Self {
        Self {
            storage: storage.clone(),
            pages: storage.clone(),
            wal: storage.clone(),
            due: Arc::new(SqliteDueTimes(due)),
            saved,
            optimizer: Arc::new(SqliteOptimizer(storage)),
        }
    }
}

/// What the attention evaluation observes the machine through.
struct Senses {
    disk: Arc<dyn DiskProbe>,
    monotonic: Arc<dyn MonotonicClock>,
}

/// Measures a directory that is not there through the one that holds it. The
/// workspaces directory is made with the first workspace.
struct OrParent(Arc<dyn DiskProbe>);

#[async_trait]
impl DiskProbe for OrParent {
    async fn space(&self, path: &Path) -> io::Result<FilesystemSpace> {
        let measured = self.0.space(path).await;
        match (measured, path.parent()) {
            (Err(error), Some(parent)) if error.kind() == io::ErrorKind::NotFound => {
                self.0.space(parent).await
            }
            (measured, _) => measured,
        }
    }
}

/// What a test sees of one runtime's maintenance passes.
#[cfg(test)]
struct Observed {
    /// The sample's waiter returned at its time limit.
    timed_out: Arc<tokio::sync::Notify>,
    /// The ordinary pass's wait for the read was polled and did not finish.
    ordinary_pending: tokio::sync::Notify,
    /// The driver's last wait, after the evaluation retired, did not finish.
    stop_pending: tokio::sync::Notify,
    startup_blob_walk: Mutex<Option<crate::maintenance::pending_blobs::StartupWalk>>,
    /// Durable due-time saves observed without opening a pooled read snapshot.
    due_saved: tokio::sync::watch::Sender<BTreeMap<Job, i64>>,
}

#[cfg(test)]
impl Default for Observed {
    fn default() -> Self {
        let (due_saved, _) = tokio::sync::watch::channel(BTreeMap::new());
        Self {
            timed_out: Arc::default(),
            ordinary_pending: tokio::sync::Notify::new(),
            stop_pending: tokio::sync::Notify::new(),
            startup_blob_walk: Mutex::default(),
            due_saved,
        }
    }
}

#[cfg(test)]
impl Observed {
    async fn wait_for_due(&self, what: &str, check: impl Fn(&BTreeMap<Job, i64>) -> bool) {
        let mut saved = self.due_saved.subscribe();
        tokio::time::timeout(Duration::from_secs(10), saved.wait_for(|due| check(due)))
            .await
            .unwrap_or_else(|_| panic!("never: {what}"))
            .expect("the timer's due-save channel stayed open");
    }
}

#[cfg(test)]
struct ObservedDue {
    real: Arc<dyn DueTimes>,
    saved: tokio::sync::watch::Sender<BTreeMap<Job, i64>>,
}

#[cfg(test)]
#[async_trait]
impl DueTimes for ObservedDue {
    async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
        self.real.save(job, due_at).await?;
        self.saved.send_modify(|due| {
            due.insert(job, due_at);
        });
        Ok(())
    }
}

/// `wait`, telling `pending` whenever a poll of it does not finish.
#[cfg(test)]
async fn noting_pending(wait: impl Future<Output = ()>, pending: &tokio::sync::Notify) {
    let mut wait = std::pin::pin!(wait);
    std::future::poll_fn(|context| {
        let polled = wait.as_mut().poll(context);
        if polled.is_pending() {
            pending.notify_one();
        }
        polled
    })
    .await;
}

/// The timer of one inactive runtime.
pub(super) struct Timers {
    clock: Arc<dyn Clock>,
    pub(super) completions: crate::maintenance::driver::JobCompletions,
    handover: Handover,
    expiry: OnceLock<Arc<TimerExpiry>>,
    driver: tokio::sync::Mutex<Option<JoinHandle<Stopped>>>,
    #[cfg(test)]
    observed: Arc<Observed>,
}

impl Timers {
    pub(super) fn new(clock: Arc<dyn Clock>) -> Self {
        Self {
            clock,
            completions: Default::default(),
            handover: Handover::default(),
            expiry: OnceLock::new(),
            driver: Default::default(),
            #[cfg(test)]
            observed: Arc::default(),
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
    /// Start this runtime's maintenance timer, with `disk` measuring for the
    /// attention evaluation. It opens the one expiry writer of the runtime's
    /// authority, so a second start is refused.
    pub(super) async fn start_timers(&self, disk: Arc<dyn DiskProbe>) -> Result<()> {
        let due = self
            .storage
            .due_times(self.caller.clone())
            .map_err(store_error)?;
        let saved = due.load().await.map_err(store_error)?;
        let senses = Senses {
            disk,
            monotonic: Arc::new(SystemMonotonic::new()),
        };
        let switch =
            super::saved_dispatch::bind(&self.storage, self.caller.clone()).map_err(store_error)?;
        let ports = Ports::of(self.storage.clone(), due, Arc::new(switch));
        self.start_timers_over(saved, ports, senses).await
    }

    async fn start_timers_over(
        &self,
        saved: BTreeMap<DueJob, i64>,
        ports: Ports,
        senses: Senses,
    ) -> Result<()> {
        let mut driver = self.timers.driver.lock().await;
        let handover = self.timers.handover.clone();
        if handover.stop.is_cancelled() || self.work.is_sealed() {
            return Err(Error::other("inactive runtime is stopping"));
        }
        if driver.is_some() {
            return Err(Error::other("maintenance is already started"));
        }
        let data = self
            .directory
            .upgrade()
            .ok_or_else(|| Error::other("inactive runtime is stopping"))?
            .database_path();
        let data = data
            .parent()
            .ok_or_else(|| Error::other("the database has no directory"))?;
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

        let storage: Arc<dyn Storage> = Arc::new(Fenced::new(ports.storage.clone(), &handover));
        let wal = WalCheckpoint::new(
            Arc::new(Fenced::new(ports.wal, &handover)),
            self.caller.clone(),
            clock.clone(),
            handover.stop.clone(),
            loaded.get(&Job::CheckpointWal).copied().unwrap_or(now),
        );
        #[cfg(test)]
        let due_port: Arc<dyn DueTimes> = Arc::new(ObservedDue {
            real: ports.due,
            saved: self.timers.observed.due_saved.clone(),
        });
        #[cfg(not(test))]
        let due_port = ports.due;
        let mut handlers = super::retention::handlers(
            self.storage.clone(),
            self.caller.clone(),
            clock.clone(),
            self.timers.event_pruner(self.storage.clone()),
            expiry,
            wal,
            Arc::new(Fenced::new(due_port, &handover)),
        );
        handlers.storage = storage.clone();
        let stop_pages = StopPages {
            sample: Fenced::new(self.storage.clone(), &handover),
            caller: self.caller.clone(),
            lifecycle: self.lifecycle.clone(),
        };
        let pages: Fenced<dyn RowExpiryStore> = Fenced::new(ports.pages, &handover);
        let attention_handover = handover.attention();
        let switch: Fenced<dyn SavedDispatch> = Fenced::new(ports.saved, &attention_handover);
        let storage: Arc<dyn Storage> =
            Arc::new(AttentionReads::new(ports.storage, &attention_handover));
        let evaluator = Arc::new(Evaluator::new(
            storage.clone(),
            self.caller.principal.clone(),
        ));
        let waiting = WaitingInput::new(
            storage,
            Arc::new(switch),
            self.caller.clone(),
            // No remote controller is served here.
            None,
            clock.clone(),
            senses.monotonic,
        );
        #[cfg(test)]
        let waiting = waiting.noting_timeout(self.timers.observed.timed_out.clone());
        let evaluation = AttentionEvaluation::new(AttentionSubjects {
            evaluator: evaluator.clone(),
            project: self.caller.project.clone(),
            clock: clock.clone(),
            data: DiskInput::new(senses.disk.clone(), data),
            workspaces: DiskInput::new(
                Arc::new(OrParent(senses.disk)),
                self.state_root.join("workspaces"),
            ),
            waiting: tokio::sync::Mutex::new(waiting),
        });
        let optimizer: Fenced<dyn Optimizer> = Fenced::new(ports.optimizer, &handover);
        let sweeper = Fenced::new(Arc::new(self.blob_sweeper()), &handover);
        let deletions = Fenced::new(self.storage.clone(), &handover);
        let caller = self.caller.clone();
        let stop = handover.stop.clone();
        let completions = self.timers.completions.clone();
        #[cfg(test)]
        let observed = self.timers.observed.clone();
        *driver = Some(tokio::spawn(async move {
            let attention = handlers.with_attention_expiry(&evaluator, ATTENTION_RETENTION);
            // Built once, so each expiry keeps its place from pass to pass.
            let rows = WithRowExpiry {
                jobs: &attention,
                handlers: &handlers,
                context_period: CONTEXT_PERIOD_MS,
                message_period: MESSAGE_PERIOD_MS,
            }
            .scanning(&pages);
            let evaluated = WithAttentionEvaluation {
                jobs: &rows,
                evaluation: &evaluation,
            };
            let settled = SettledAttention {
                jobs: &evaluated,
                handover: &attention_handover,
                #[cfg(test)]
                pending: &observed.ordinary_pending,
            };
            let jobs = WithOptimize {
                jobs: &settled,
                optimizer: &optimizer,
                clock: clock.as_ref(),
                caller: caller.clone(),
            };
            let sweep = WithSweep::new(&jobs, &sweeper, clock.as_ref(), caller.clone());
            let stops = WithPendingStops::new(&sweep, &handlers, &stop_pages, stop.clone());
            // Every admitted operation is kept by the handover, so the driver
            // need not wait for a checkpoint of its own.
            let mut driver = Driver::with_defaults(loaded, first)
                .recording(completions)
                // The driver knows no period for these two. Told one, it pulls a
                // stored time that is further ahead than that back in, and keeps
                // the stored time beside the pulled one.
                .with_period(Job::ExpireContext, CONTEXT_PERIOD_MS)
                .with_period(Job::ExpireMessages, MESSAGE_PERIOD_MS);
            let sweep_due = driver
                .start_job_now(Job::SweepBlobs, clock.now_ms())
                .expect("the timer always schedules a blob sweep");
            let jobs =
                WithPendingBlobs::new(&stops, &deletions, clock.as_ref(), caller, &stop, sweep_due);
            #[cfg(test)]
            let jobs = jobs.observing_startup(&observed.startup_blob_walk);
            let stopped = driver
                .run(&jobs, clock.as_ref(), stop.clone(), Duration::ZERO)
                .await;
            // The settlement waits for this task, and so for the probes.
            evaluation.retire().await;
            let last_read = attention_handover.settled();
            #[cfg(test)]
            let last_read = noting_pending(last_read, &observed.stop_pending);
            last_read.await;
            stopped
        }));
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::container::{
        EngineSeams,
        assembly::{
            NativeRuntime,
            tests::{fixture_root, holder, seams},
            with_stop_test_runtime,
        },
    };
    use crate::disk_floor::FilesystemSpace;
    use orch_core::{
        clock::iso_from_epoch_ms,
        storage::ContextEntry,
        store::{
            ConfigEntry, Entity, EntityKind, Filter, PageRequest, Principal, Record, Sort,
            StorageExt,
            attention::{
                Attention, AttentionFacts, AttentionFilter, DiskSubject, MAX_ATTENTION_PAGE,
                ResolutionReason,
            },
            leases::ClaimedRunOutcome,
        },
    };
    use orch_domain::{AgentStatus, Message, MessageChannel, MessageStatus, TaskStatus};
    use orch_infra::{
        blob::{BlobHash, INLINE_TEXT_MAX_BYTES},
        data_dir::DataDir,
        process::EnvSnapshot,
        sqlite::test_support::ExpiryScan,
    };
    use std::{
        io,
        os::unix::fs::PermissionsExt,
        path::{Path, PathBuf},
        pin::pin,
        sync::{
            atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering},
            mpsc,
        },
    };
    use tokio::sync::{Notify, Semaphore};

    /// 2026-01-02T00:00:00.000Z.
    const T0: i64 = 1_767_312_000_000;
    const GIB: u64 = 1024 * 1024 * 1024;

    /// UTC and monotonic time that move only when a test moves them.
    #[derive(Default)]
    struct Manual {
        passed_ms: AtomicU64,
    }

    impl Manual {
        fn advance_to(&self, ms: u64) {
            self.passed_ms.store(ms, Ordering::SeqCst);
        }
    }

    impl Clock for Manual {
        fn now_ms(&self) -> i64 {
            T0 + i64::try_from(self.passed_ms.load(Ordering::SeqCst))
                .expect("a test moves time by minutes")
        }

        fn now_iso(&self) -> String {
            iso_from_epoch_ms(self.now_ms())
        }
    }

    impl MonotonicClock for Manual {
        fn now(&self) -> Duration {
            Duration::from_millis(self.passed_ms.load(Ordering::SeqCst))
        }
    }

    /// An invented filesystem. No real one is measured.
    #[derive(Default)]
    struct Disk {
        /// Report less than the floor.
        low: bool,
        /// Refuse to measure the data directory.
        data_fails: bool,
        /// Never answer.
        held: bool,
        asked: Mutex<Vec<PathBuf>>,
        /// Held measurements whose future was dropped.
        abandoned: Arc<AtomicUsize>,
    }

    impl Disk {
        fn low() -> Arc<Self> {
            Arc::new(Self {
                low: true,
                ..Self::default()
            })
        }

        fn asked(&self) -> Vec<PathBuf> {
            self.asked
                .lock()
                .expect("the recorded paths are not poisoned")
                .clone()
        }
    }

    struct Dropped(Arc<AtomicUsize>);

    impl Drop for Dropped {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    #[async_trait]
    impl DiskProbe for Disk {
        async fn space(&self, path: &Path) -> io::Result<FilesystemSpace> {
            // As the system call would: nothing is measured at a missing path.
            tokio::fs::metadata(path).await?;
            self.asked
                .lock()
                .expect("the recorded paths are not poisoned")
                .push(path.to_owned());
            if self.held {
                let _dropped = Dropped(self.abandoned.clone());
                std::future::pending::<()>().await;
            }
            if self.data_fails && path.file_name().is_some_and(|name| name == "data") {
                return Err(io::Error::other("synthetic measurement failure"));
            }
            Ok(FilesystemSpace {
                available_bytes: if self.low { GIB } else { 100 * GIB },
                total_bytes: 200 * GIB,
            })
        }
    }

    /// Storage whose every change is refused.
    struct Refusing {
        real: Arc<dyn Storage>,
        refused: Arc<AtomicUsize>,
        on: AtomicBool,
    }

    #[async_trait]
    impl Storage for Refusing {
        async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
            self.real.read(caller).await
        }

        async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> store::Result<()> {
            if self.on.load(Ordering::SeqCst) {
                self.refused.fetch_add(1, Ordering::SeqCst);
                return Err(StoreError::CounterExhausted);
            }
            self.real.write(caller, lane, work).await
        }

        async fn write_daemon_owned(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> store::Result<()> {
            if self.on.load(Ordering::SeqCst) {
                self.refused.fetch_add(1, Ordering::SeqCst);
                return Err(StoreError::CounterExhausted);
            }
            self.real
                .write_daemon_owned(caller, lane, work, evidence)
                .await
        }
    }

    fn senses(disk: Arc<Disk>, time: Arc<Manual>) -> Senses {
        Senses {
            disk,
            monotonic: time,
        }
    }

    async fn start_over(engine: &Inactive, saved: BTreeMap<DueJob, i64>, ports: Ports) {
        let senses = senses(Arc::default(), Arc::default());
        engine
            .start_timers_over(saved, ports, senses)
            .await
            .expect("a started timer");
    }

    async fn start(engine: &Inactive, disk: &Arc<Disk>, time: &Arc<Manual>) {
        let (saved, _, ports) = real_ports(engine).await;
        engine
            .start_timers_over(saved, ports, senses(disk.clone(), time.clone()))
            .await
            .expect("a started timer");
    }

    /// Stop the runtime, which closes storage and gives up the directory.
    async fn stop(runtime: NativeRuntime) {
        let mut stop = runtime.stop();
        tokio::time::timeout(Duration::from_secs(10), stop.wait())
            .await
            .expect("the stop ends")
            .as_ref()
            .expect("a settled stop");
    }

    /// Poll until `done`, for at most ten seconds.
    async fn until(what: &str, mut done: impl AsyncFnMut() -> bool) {
        let polled = async {
            while !done().await {
                tokio::time::sleep(Duration::from_millis(20)).await;
            }
        };
        tokio::time::timeout(Duration::from_secs(10), polled)
            .await
            .unwrap_or_else(|_| panic!("never: {what}"));
    }

    /// Longer than two ticks of the driver.
    async fn two_ticks() {
        tokio::time::sleep(Duration::from_millis(2_500)).await;
    }

    const EXPIRED: &str = "2000-01-01T00:00:00.000Z";
    const LIVE: &str = "2999-01-01T00:00:00.000Z";

    fn context_row(id: String, expires: &str) -> Entity {
        Entity::Context(ContextEntry {
            key: id,
            value: "synthetic".into(),
            created_at: "2000-01-01T00:00:00.000Z".into(),
            updated_at: "2000-01-01T00:00:00.000Z".into(),
            ttl_ms: None,
            expires_at: Some(expires.into()),
        })
    }

    fn message_row(id: String, expires: &str) -> Entity {
        Entity::Message(Box::new(Message {
            id,
            channel: MessageChannel::Direct,
            from_agent_id: "sender".into(),
            to_agent_id: Some("receiver".into()),
            subject: "synthetic".into(),
            body: "synthetic".into(),
            created_at: "2000-01-01T00:00:00.000Z".into(),
            expires_at: Some(expires.into()),
            status: MessageStatus::Pending,
            delivered_at: None,
            team_id: None,
            reply_to: None,
        }))
    }

    async fn create(storage: &SqliteStorage, rows: Vec<Entity>) {
        create_for(storage, caller(), rows).await;
    }

    async fn create_for(storage: &SqliteStorage, owner: Caller, rows: Vec<Entity>) {
        storage
            .transaction(owner, Lane::Entities, move |unit| {
                for row in rows {
                    unit.create(row)?;
                }
                Ok(())
            })
            .await
            .expect("the invented rows are stored");
    }

    /// An expired context entry and message named `gone`, and one of each that
    /// stays.
    async fn seed_rows(storage: &SqliteStorage, gone: &str) {
        let rows = vec![
            context_row(gone.to_owned(), EXPIRED),
            context_row(format!("kept-{gone}"), LIVE),
            message_row(format!("msg_{gone}"), EXPIRED),
            message_row(format!("msg_kept-{gone}"), LIVE),
        ];
        create(storage, rows).await;
    }

    async fn ids(storage: &SqliteStorage, filter: Filter) -> Vec<String> {
        ids_for(storage, caller(), filter).await
    }

    async fn ids_for(storage: &SqliteStorage, owner: Caller, filter: Filter) -> Vec<String> {
        let view = storage.read(owner).await.expect("a read snapshot");
        let page = PageRequest {
            limit: 1_000,
            sort: Sort::Id,
            ..PageRequest::default()
        };
        let rows = view
            .list(&filter, &page)
            .await
            .expect("a page of rows")
            .items;
        let mut ids: Vec<String> = rows.iter().map(|row| row.entity.id().to_owned()).collect();
        ids.sort();
        ids
    }

    async fn contexts(storage: &SqliteStorage) -> Vec<String> {
        ids(storage, Filter::Context { live_at: None }).await
    }

    async fn messages(storage: &SqliteStorage) -> Vec<String> {
        ids(
            storage,
            Filter::Messages {
                recipient: None,
                participant: None,
            },
        )
        .await
    }

    /// Every item of a queue: the project's, or the daemon-wide one for `""`.
    async fn attention(storage: &SqliteStorage, project: &str) -> Vec<Attention> {
        let queue = Caller {
            project: project.into(),
            ..caller()
        };
        let view = storage.read(queue).await.expect("a read snapshot");
        let page = view
            .read_attention_page(AttentionFilter::All, None, MAX_ATTENTION_PAGE)
            .await
            .expect("an attention page");
        page.items
    }

    /// Both disk subjects of the invented project have an open item that records
    /// what [`Disk::low`] measures: 1 GiB free of 200 GiB, under a 5% floor.
    async fn assert_both_disk_floor_items_open(storage: &SqliteStorage) {
        let items = attention(storage, "").await;
        for subject in [
            DiskSubject::DataDirectory,
            DiskSubject::ProjectWorkspaces {
                project: caller().project,
            },
        ] {
            let low = AttentionFacts::DiskFloor {
                subject,
                free_bytes: GIB,
                floor_bytes: 10 * GIB,
            };
            assert!(
                items
                    .iter()
                    .any(|item| item.resolution.is_none() && item.facts == low),
                "no open disk floor item {low:?} in {items:?}"
            );
        }
    }

    /// The saved due times of context expiry, message expiry and evaluation.
    async fn additional(due: &DueTimeStore) -> [Option<i64>; 3] {
        let saved = due.load().await.expect("the saved due times");
        [
            DueJob::ExpireContext,
            DueJob::ExpireMessages,
            DueJob::EvaluateAttention,
        ]
        .map(|job| saved.get(&job).copied())
    }

    fn at(ms: i64) -> Option<i64> {
        Some(T0 + ms)
    }

    #[test]
    fn the_additional_jobs_keep_their_due_times_over_a_restart_and_never_run_early() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let disk = Disk::low();
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            seed_run(&engine.storage).await;
            let before = runs(&engine.storage).await;
            seed_rows(&engine.storage, "first").await;
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            assert_eq!(additional(&due).await, [None; 3]);

            // Never saved, so all three are due at the start.
            start(&engine, &disk, &time).await;
            let done = [at(1_000), at(30_000), at(30_000)];
            until("the first passes", async || additional(&due).await == done).await;
            assert_eq!(contexts(&engine.storage).await, ["kept-first"]);
            assert_eq!(messages(&engine.storage).await, ["msg_kept-first"]);
            // Both disk subjects, the workspaces through their state directory
            // while none has been made.
            let mut measured: Vec<_> = disk
                .asked()
                .iter()
                .map(|path| {
                    path.file_name()
                        .expect("a measured path has a name")
                        .to_owned()
                })
                .collect();
            measured.sort();
            assert_eq!(measured, [".orchestry", "data"]);
            assert_eq!(attention(&engine.storage, "").await.len(), 2);
            drop((engine, due));
            stop(runtime).await;

            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            assert_eq!(additional(&due).await, done);
            seed_rows(&engine.storage, "late").await;
            let disk = Disk::low();
            start(&engine, &disk, &time).await;
            two_ticks().await;
            assert_eq!(additional(&due).await, done, "a job ran early");
            assert_eq!(disk.asked(), Vec::<PathBuf>::new());
            let all_context = ["kept-first", "kept-late", "late"];
            assert_eq!(contexts(&engine.storage).await, all_context);
            let all_messages = ["msg_kept-first", "msg_kept-late", "msg_late"];
            assert_eq!(messages(&engine.storage).await, all_messages);

            // Context expiry alone comes due.
            time.advance_to(1_000);
            let one = [at(2_000), at(30_000), at(30_000)];
            until("context expiry", async || additional(&due).await == one).await;
            assert_eq!(contexts(&engine.storage).await, ["kept-first", "kept-late"]);
            assert_eq!(messages(&engine.storage).await, all_messages);
            assert_eq!(disk.asked(), Vec::<PathBuf>::new());

            time.advance_to(30_000);
            let all = [at(31_000), at(60_000), at(60_000)];
            until("the other two", async || additional(&due).await == all).await;
            assert_eq!(
                messages(&engine.storage).await,
                ["msg_kept-first", "msg_kept-late"]
            );
            assert_eq!(disk.asked().len(), 2);
            // Still the two items: an open one is not opened again.
            assert_eq!(attention(&engine.storage, "").await.len(), 2);
            assert_eq!(runs(&engine.storage).await, before);
            drop((engine, due));
            stop(runtime).await;
        });
    }

    #[test]
    fn event_pruning_waits_for_its_saved_deadline_after_restart() {
        with_stop_test_runtime(|| async {
            const PRUNE_AT: u64 = 45_000;
            const RUN: &str = "run_seeded";
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let event = prune_event();
            seed_run_with_event(&engine.storage, "seeded", Some(event.clone())).await;
            create(
                &engine.storage,
                vec![Entity::Config(ConfigEntry {
                    key: orch_infra::sqlite::SUCCESS_RETENTION_KEY.into(),
                    value: "0".into(),
                })],
            )
            .await;
            let due = engine.storage.due_times(caller()).expect("owner due times");
            let deadline = T0 + i64::try_from(PRUNE_AT).expect("the test offset fits");
            due.save(DueJob::PruneEvents, deadline)
                .await
                .expect("the future prune deadline is stored");
            drop((due, engine));
            stop(runtime).await;

            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let due = engine.storage.due_times(caller()).expect("owner due times");
            seed_rows(&engine.storage, "due").await;
            let disk = Disk::low();
            start(&engine, &disk, &time).await;
            let expiries = [at(1_000), at(30_000)];
            until("context and message expiry", async || {
                row_due(&due).await == expiries
            })
            .await;
            assert_eq!(contexts(&engine.storage).await, ["kept-due"]);
            assert_eq!(messages(&engine.storage).await, ["msg_kept-due"]);

            // The low disk is witnessed before the clock can reach the prune:
            // both filesystems measured and both items open.
            until("the first attention evaluation", async || {
                additional(&due).await[2] == at(30_000)
            })
            .await;
            let mut measured: Vec<_> = disk
                .asked()
                .iter()
                .map(|path| {
                    path.file_name()
                        .expect("a measured path has a name")
                        .to_owned()
                })
                .collect();
            measured.sort();
            assert_eq!(measured, [".orchestry", "data"]);
            assert_both_disk_floor_items_open(&engine.storage).await;

            time.advance_to(PRUNE_AT - 1);
            two_ticks().await;
            assert_eq!(due_of(&due, DueJob::PruneEvents).await, deadline);
            let view = engine
                .storage
                .read(caller())
                .await
                .expect("a snapshot before pruning");
            assert_eq!(
                view.read_events(RUN, 0, 2)
                    .await
                    .expect("the retained event"),
                [event]
            );
            drop(view);

            time.advance_to(PRUNE_AT);
            let next = deadline + 86_400_000;
            until("the daily prune deadline advances", async || {
                due_of(&due, DueJob::PruneEvents).await == next
            })
            .await;
            let view = engine
                .storage
                .read(caller())
                .await
                .expect("a snapshot after pruning");
            assert!(
                view.read_events(RUN, 0, 2)
                    .await
                    .expect("the pruned events")
                    .is_empty()
            );
            assert!(
                view.get(EntityKind::Run, RUN)
                    .await
                    .expect("read the preserved run")
                    .is_some()
            );
            drop(view);
            // Nothing resolved them: the prune ran while the disk was still low.
            assert_both_disk_floor_items_open(&engine.storage).await;
            drop((due, engine));
            stop(runtime).await;
        });
    }

    #[test]
    fn native_stop_waits_for_a_held_daily_prune_and_retries_after_reopen() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let event = prune_event();
            // The prune snapshot takes at most 64 runs. The last of these
            // needs another selection even if the first batch is fast.
            for n in 0..=64 {
                seed_run_with_event(&engine.storage, &format!("{n:02}"), Some(event.clone())).await;
            }
            create(
                &engine.storage,
                vec![Entity::Config(ConfigEntry {
                    key: orch_infra::sqlite::SUCCESS_RETENTION_KEY.into(),
                    value: "0".into(),
                })],
            )
            .await;
            let due = engine.storage.due_times(caller()).expect("owner due times");
            only_due(&due, DueJob::PruneEvents).await;

            let probe = engine
                .storage
                .begin_event_prune(caller())
                .expect("admit an unused pass to observe the native drain");
            let draining = probe.observe_drain();
            drop(probe);
            let (entered, release) = engine
                .storage
                .hold_next_event_prune_receipt(&caller().project);
            start(&engine, &Disk::low(), &time).await;
            entered
                .await
                .expect("the timer submitted a real prune batch");

            let mut stopping = runtime.stop();
            draining.await.expect("native Stop reached the prune drain");
            assert!(matches!(
                engine.storage.begin_event_prune(caller()),
                Err(orch_infra::sqlite::EventPruneAdmission::Stopping)
            ));
            drop((due, engine));
            assert!(futures::poll!(std::pin::pin!(stopping.wait())).is_pending());
            assert!(matches!(
                DataDir::acquire(&root.path().join("data"), &holder()),
                Err(orch_infra::data_dir::DataDirError::Held(_))
            ));
            release
                .send(())
                .expect("release the admitted prune receipt");
            stopping.wait().await.as_ref().expect("native Stop settles");

            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let due = engine
                .storage
                .due_times(caller())
                .expect("reopened due times");
            assert_eq!(due_of(&due, DueJob::PruneEvents).await, T0);
            let view = engine
                .storage
                .read(caller())
                .await
                .expect("reopened snapshot");
            assert!(
                view.read_events("run_00", 0, 2)
                    .await
                    .expect("read the settled batch")
                    .is_empty()
            );
            assert_eq!(
                view.read_events("run_64", 0, 2)
                    .await
                    .expect("read the event outside the admitted batch"),
                [event]
            );
            drop(view);

            start(&engine, &Disk::low(), &time).await;
            until("the previously due prune completes", async || {
                due_of(&due, DueJob::PruneEvents).await == T0 + 86_400_000
            })
            .await;
            let view = engine
                .storage
                .read(caller())
                .await
                .expect("snapshot after retry");
            assert!(
                view.read_events("run_64", 0, 2)
                    .await
                    .expect("read the retried prune")
                    .is_empty()
            );
            drop((view, due, engine));
            stop(runtime).await;
        });
    }

    /// A saved time further ahead than one period, as a clock set back leaves
    /// it, is pulled in at the start.
    #[test]
    fn a_saved_time_more_than_a_period_ahead_does_not_hold_a_job_back() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            seed_rows(&engine.storage, "first").await;
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            for job in [
                DueJob::ExpireContext,
                DueJob::ExpireMessages,
                DueJob::EvaluateAttention,
            ] {
                due.save(job, T0 + 3_600_000)
                    .await
                    .expect("a saved due time");
            }
            let disk = Disk::low();
            start(&engine, &disk, &time).await;
            two_ticks().await;
            assert_eq!(contexts(&engine.storage).await, ["first", "kept-first"]);

            time.advance_to(1_000);
            until("context expiry", async || {
                contexts(&engine.storage).await == ["kept-first"]
            })
            .await;
            assert_eq!(messages(&engine.storage).await.len(), 2);
            time.advance_to(30_000);
            until("the other two", async || {
                messages(&engine.storage).await == ["msg_kept-first"]
                    && additional(&due).await[2] == at(60_000)
            })
            .await;
            drop((engine, due));
            stop(runtime).await;
        });
    }

    /// A round reads page after page on a clock that does not move, and saves
    /// its next time only when it has ended.
    #[test]
    fn row_expiry_runs_a_whole_round_a_period() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            // One due row of each family, on the second page.
            let rows = (0..150).flat_map(|n| {
                let expires = if n == 120 { EXPIRED } else { LIVE };
                [
                    context_row(format!("r{n:03}"), expires),
                    message_row(format!("msg_r{n:03}"), expires),
                ]
            });
            create(&engine.storage, rows.collect()).await;
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            start(&engine, &Arc::default(), &time).await;
            until("the first rounds", async || {
                row_due(&due).await == [at(1_000), at(30_000)]
            })
            .await;
            assert_eq!(contexts(&engine.storage).await.len(), 149);
            assert_eq!(messages(&engine.storage).await.len(), 149);
            drop((engine, due));
            stop(runtime).await;
        });
    }

    /// Each row expiry job with the key of its due time and the family it walks.
    const ROW_FAMILIES: [(Job, DueJob, RowExpiryFamily); 2] = [
        (
            Job::ExpireContext,
            DueJob::ExpireContext,
            RowExpiryFamily::Context,
        ),
        (
            Job::ExpireMessages,
            DueJob::ExpireMessages,
            RowExpiryFamily::Message,
        ),
    ];

    fn period_of(family: RowExpiryFamily) -> i64 {
        match family {
            RowExpiryFamily::Context => 1_000,
            RowExpiryFamily::Message => 30_000,
        }
    }

    fn kind_of(family: RowExpiryFamily) -> EntityKind {
        match family {
            RowExpiryFamily::Context => EntityKind::Context,
            RowExpiryFamily::Message => EntityKind::Message,
        }
    }

    fn family_row(family: RowExpiryFamily, id: String, expires: &str) -> Entity {
        match family {
            RowExpiryFamily::Context => context_row(id, expires),
            RowExpiryFamily::Message => message_row(id, expires),
        }
    }

    /// Rows `r000` onwards, in the order that the walk reads them, of which
    /// those numbered in `expired` are due for removal.
    fn numbered(family: RowExpiryFamily, count: usize, expired: &[usize]) -> Vec<Entity> {
        (0..count)
            .map(|n| {
                let expires = if expired.contains(&n) { EXPIRED } else { LIVE };
                family_row(family, format!("r{n:03}"), expires)
            })
            .collect()
    }

    async fn family_ids(storage: &SqliteStorage, family: RowExpiryFamily) -> Vec<String> {
        match family {
            RowExpiryFamily::Context => contexts(storage).await,
            RowExpiryFamily::Message => messages(storage).await,
        }
    }

    /// Whether the row is stored, by a read of that row alone.
    async fn stored_row(storage: &SqliteStorage, family: RowExpiryFamily, id: &str) -> bool {
        let view = storage.read(caller()).await.expect("a read snapshot");
        let row = view.get(kind_of(family), id).await.expect("a point read");
        row.is_some()
    }

    /// Save `key` as due now and every other stored job an hour ahead, so that
    /// nothing else reaches a port that a test has scripted.
    async fn only_due(due: &DueTimeStore, key: DueJob) {
        for (_, stored) in STORED {
            let ahead = if stored == key { 0 } else { 3_600_000 };
            due.save(stored, T0 + ahead)
                .await
                .expect("a saved due time");
        }
    }

    async fn due_of(due: &DueTimeStore, key: DueJob) -> i64 {
        due.load().await.expect("the saved due times")[&key]
    }

    /// The saved due times of context and message expiry.
    async fn row_due(due: &DueTimeStore) -> [Option<i64>; 2] {
        let [context, messages, _] = additional(due).await;
        [context, messages]
    }

    type Scans = Arc<Mutex<Vec<ExpiryScan>>>;

    fn observe(storage: &SqliteStorage) -> Scans {
        let scans = Scans::default();
        let seen = scans.clone();
        storage.observe_expiry_pages(move |scan| {
            seen.lock().expect("the recorded pages").push(scan);
        });
        scans
    }

    /// Record every page, and hold each page of `family` on its reader's thread
    /// until the sender is dropped, or for ten seconds.
    fn hold_pages(
        storage: &SqliteStorage,
        family: RowExpiryFamily,
    ) -> (
        Scans,
        tokio::sync::mpsc::UnboundedReceiver<()>,
        mpsc::Sender<()>,
    ) {
        let scans = Scans::default();
        let seen = scans.clone();
        let (entered, at_page) = tokio::sync::mpsc::unbounded_channel();
        let (release, released) = mpsc::channel::<()>();
        let released = Mutex::new(released);
        storage.observe_expiry_pages(move |scan| {
            let held = scan.family == family;
            seen.lock().expect("the recorded pages").push(scan);
            if held {
                let _ = entered.send(());
                let released = released.lock().unwrap_or_else(PoisonError::into_inner);
                let _ = released.recv_timeout(Duration::from_secs(10));
            }
        });
        (scans, at_page, release)
    }

    /// The pages of `family` since the last call: `F` for a first page or `R`
    /// for a resumed one, then `locators/hydrations`, and `!` for a page that
    /// failed. Every one must have been asked for the runtime's own project.
    fn pages_of(scans: &Scans, family: RowExpiryFamily) -> Vec<String> {
        let mut scans = scans.lock().expect("the recorded pages");
        let (mine, others): (Vec<_>, Vec<_>) = std::mem::take(&mut *scans)
            .into_iter()
            .partition(|scan| scan.family == family);
        *scans = others;
        mine.into_iter()
            .map(|scan| {
                assert_eq!(scan.project, caller().project, "another project's page");
                format!(
                    "{} {}/{}{}",
                    if scan.resumed { "R" } else { "F" },
                    scan.locators,
                    scan.hydrations,
                    if scan.failed { "!" } else { "" },
                )
            })
            .collect()
    }

    /// What a test does with the first write it is asked for.
    enum FirstWrite {
        /// Hold it before it is made.
        Held(Arc<Gate>),
        /// Run its work, roll it back, and hold the answer.
        RolledBack(Arc<Gate>),
        /// Commit another change ahead of it.
        After(WriteWork),
    }

    /// Storage whose writes are counted, and whose first one a test may script.
    struct Writes {
        real: Arc<dyn Storage>,
        asked: Arc<AtomicUsize>,
        first: Mutex<Option<FirstWrite>>,
    }

    impl Writes {
        fn new(real: Arc<dyn Storage>, first: Option<FirstWrite>) -> Self {
            Self {
                real,
                asked: Arc::default(),
                first: Mutex::new(first),
            }
        }
    }

    #[async_trait]
    impl Storage for Writes {
        async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
            self.real.read(caller).await
        }

        async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> store::Result<()> {
            self.asked.fetch_add(1, Ordering::SeqCst);
            let first = self
                .first
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            match first {
                None => self.real.write(caller, lane, work).await,
                Some(FirstWrite::Held(gate)) => {
                    gate.pass().await;
                    self.real.write(caller, lane, work).await
                }
                Some(FirstWrite::RolledBack(gate)) => {
                    let undone: WriteWork = Box::new(move |unit| {
                        work(unit)?;
                        Err(Error::other("injected after the deletes").into())
                    });
                    let answer = self.real.write(caller, lane, undone).await;
                    gate.pass().await;
                    answer
                }
                Some(FirstWrite::After(change)) => {
                    self.real
                        .write(caller.clone(), Lane::Entities, change)
                        .await?;
                    self.real.write(caller, lane, work).await
                }
            }
        }

        async fn write_daemon_owned(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> store::Result<()> {
            self.real
                .write_daemon_owned(caller, lane, work, evidence)
                .await
        }
    }

    /// The first save of `job` is held, then refused.
    struct RefusedSave {
        real: Arc<dyn DueTimes>,
        job: Job,
        gate: Arc<Gate>,
        refused: AtomicBool,
    }

    #[async_trait]
    impl DueTimes for RefusedSave {
        async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
            if job == self.job && !self.refused.swap(true, Ordering::SeqCst) {
                self.gate.pass().await;
                return Err(StoreError::CounterExhausted);
            }
            self.real.save(job, due_at).await
        }
    }

    #[test]
    fn row_expiry_walk_reads_exact_native_counts_and_wraps() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let other = Caller {
                project: "invented-other".into(),
                ..caller()
            };
            for (_, _, family) in ROW_FAMILIES {
                create(&engine.storage, numbered(family, 201, &[])).await;
                let rows = numbered(family, 2, &[0, 1]);
                create_for(&engine.storage, other.clone(), rows).await;
            }
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            let scans = observe(&engine.storage);
            start(&engine, &Arc::default(), &time).await;

            // At each of these times each family is due once, for a round.
            for ms in [0, 30_000] {
                if ms == 30_000 {
                    for (_, _, family) in ROW_FAMILIES {
                        let kind = kind_of(family);
                        engine
                            .storage
                            .transaction(caller(), Lane::Entities, move |unit| {
                                let row = unit.get(kind, "r000")?.expect("the first row");
                                let due = family_row(family, "r000".into(), EXPIRED);
                                unit.update(due, row.revision)?;
                                Ok(())
                            })
                            .await
                            .expect("the first row is made due");
                    }
                }
                time.advance_to(ms);
                let now = i64::try_from(ms).expect("a test moves time by minutes");
                let done = [at(now + 1_000), at(now + 30_000)];
                until("a round of each family", async || {
                    row_due(&due).await == done
                })
                .await;
                for (_, _, family) in ROW_FAMILIES {
                    let round = ["F 100/100", "R 100/100", "R 1/1"];
                    assert_eq!(pages_of(&scans, family), round, "{family:?} at {ms}");
                    let left = family_ids(&engine.storage, family).await;
                    let (count, first) = if ms == 30_000 {
                        (200, "r001")
                    } else {
                        (201, "r000")
                    };
                    assert_eq!(left.len(), count, "{family:?} at {ms}");
                    assert_eq!(left[0], first, "{family:?} at {ms}");
                }
            }
            for filter in [
                Filter::Context { live_at: None },
                Filter::Messages {
                    recipient: None,
                    participant: None,
                },
            ] {
                let kept = ids_for(&engine.storage, other.clone(), filter).await;
                assert_eq!(kept, ["r000", "r001"]);
            }
            drop((engine, due));
            stop(runtime).await;
        });
    }

    #[test]
    fn a_fully_expired_round_ends_at_its_last_row_without_a_pause() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let all: Vec<usize> = (0..200).collect();
            for (_, _, family) in ROW_FAMILIES {
                create(&engine.storage, numbered(family, 200, &all)).await;
            }
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            let scans = observe(&engine.storage);
            start(&engine, &Arc::default(), &time).await;

            // The clock does not move: the next page needs no time to pass.
            let done = [at(1_000), at(30_000)];
            until("both walks", async || row_due(&due).await == done).await;
            for (_, _, family) in ROW_FAMILIES {
                assert_eq!(
                    pages_of(&scans, family),
                    ["F 100/100", "R 100/100"],
                    "{family:?}"
                );
                assert!(family_ids(&engine.storage, family).await.is_empty());
            }
            drop((engine, due));
            stop(runtime).await;
        });
    }

    #[test]
    fn a_refused_due_save_keeps_the_due_time_and_a_new_round_runs() {
        with_stop_test_runtime(|| async {
            for (job, key, family) in ROW_FAMILIES {
                let root = fixture_root();
                let time = Arc::new(Manual::default());
                let runtime = open_at(root.path(), time.clone()).await;
                let engine = runtime.inner.clone();
                create(&engine.storage, numbered(family, 150, &[10, 110])).await;
                let due = engine
                    .storage
                    .due_times(caller())
                    .expect("the due times of an owner");
                only_due(&due, key).await;
                let gate = Arc::new(Gate::default());
                let (saved, _, mut ports) = real_ports(&engine).await;
                ports.due = Arc::new(RefusedSave {
                    real: ports.due,
                    job,
                    gate: gate.clone(),
                    refused: AtomicBool::new(false),
                });
                let scans = observe(&engine.storage);
                engine
                    .start_timers_over(saved, ports, senses(Arc::default(), time.clone()))
                    .await
                    .expect("a started timer");

                gate.entered.notified().await;
                let round = ["F 100/100", "R 50/50"];
                assert_eq!(pages_of(&scans, family), round, "{family:?}");
                assert!(!stored_row(&engine.storage, family, "r010").await);
                assert!(!stored_row(&engine.storage, family, "r110").await);
                assert_eq!(due_of(&due, key).await, T0, "{family:?}");
                gate.open();

                let done = T0 + period_of(family);
                until("the next save", async || due_of(&due, key).await == done).await;
                let round = ["F 100/100", "R 48/48"];
                assert_eq!(pages_of(&scans, family), round, "{family:?}");
                drop((engine, due));
                stop(runtime).await;
            }
        });
    }

    #[test]
    fn a_fresh_timer_starts_both_walks_at_the_first_row() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            for (_, _, family) in ROW_FAMILIES {
                create(&engine.storage, numbered(family, 150, &[])).await;
            }
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            let scans = observe(&engine.storage);
            start(&engine, &Arc::default(), &time).await;
            let done = [at(1_000), at(30_000)];
            until("the first rounds", async || row_due(&due).await == done).await;
            for (_, _, family) in ROW_FAMILIES {
                let round = ["F 100/100", "R 50/50"];
                assert_eq!(pages_of(&scans, family), round, "{family:?}");
            }
            drop((engine, due));
            stop(runtime).await;

            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            let scans = observe(&engine.storage);
            time.advance_to(30_000);
            start(&engine, &Arc::default(), &time).await;
            let done = [at(31_000), at(60_000)];
            until("the rounds after it", async || row_due(&due).await == done).await;
            for (_, _, family) in ROW_FAMILIES {
                let round = ["F 100/100", "R 50/50"];
                assert_eq!(pages_of(&scans, family), round, "{family:?}");
            }
            drop((engine, due));
            stop(runtime).await;
        });
    }

    #[test]
    fn a_rolled_back_delete_reads_the_same_page_again() {
        with_stop_test_runtime(|| async {
            for (_, key, family) in ROW_FAMILIES {
                let root = fixture_root();
                let time = Arc::new(Manual::default());
                let runtime = open_at(root.path(), time.clone()).await;
                let engine = runtime.inner.clone();
                create(&engine.storage, numbered(family, 150, &[10])).await;
                let due = engine
                    .storage
                    .due_times(caller())
                    .expect("the due times of an owner");
                only_due(&due, key).await;
                let gate = Arc::new(Gate::default());
                let (saved, _, mut ports) = real_ports(&engine).await;
                let first = FirstWrite::RolledBack(gate.clone());
                ports.storage = Arc::new(Writes::new(ports.storage, Some(first)));
                let scans = observe(&engine.storage);
                engine
                    .start_timers_over(saved, ports, senses(Arc::default(), time.clone()))
                    .await
                    .expect("a started timer");

                gate.entered.notified().await;
                assert_eq!(pages_of(&scans, family), ["F 100/100"], "{family:?}");
                assert!(stored_row(&engine.storage, family, "r010").await);
                gate.open();

                let period = period_of(family);
                let done = T0 + period;
                until("the retry", async || due_of(&due, key).await == done).await;
                let round = ["F 100/100", "R 50/50"];
                assert_eq!(pages_of(&scans, family), round, "{family:?}");
                assert!(!stored_row(&engine.storage, family, "r010").await);
                drop((engine, due));
                stop(runtime).await;
            }
        });
    }

    /// A round that a stop cut in two has saved no time, so a restart finds it
    /// still due. While its second page is held, a claim goes in.
    #[test]
    fn a_stop_between_two_pages_keeps_the_round_due_for_a_restart() {
        with_stop_test_runtime(|| async {
            for (_, key, family) in ROW_FAMILIES {
                let root = fixture_root();
                let time = Arc::new(Manual::default());
                let runtime = open_at(root.path(), time.clone()).await;
                let engine = runtime.inner.clone();
                create(&engine.storage, numbered(family, 150, &[10, 110])).await;
                let due = engine
                    .storage
                    .due_times(caller())
                    .expect("the due times of an owner");
                only_due(&due, key).await;
                let (entered, mut at_second) = tokio::sync::mpsc::unbounded_channel();
                let (release, released) = mpsc::channel::<()>();
                let released = Mutex::new(released);
                engine.storage.observe_expiry_pages(move |scan| {
                    if scan.resumed {
                        let _ = entered.send(());
                        let released = released.lock().unwrap_or_else(PoisonError::into_inner);
                        let _ = released.recv_timeout(Duration::from_secs(10));
                    }
                });
                start(&engine, &Arc::default(), &time).await;
                at_second.recv().await.expect("the held second page");

                // The first page is committed, and the round holds no writer.
                assert!(!stored_row(&engine.storage, family, "r010").await);
                let claimed = Entity::Config(ConfigEntry {
                    key: "between-pages".into(),
                    value: "synthetic".into(),
                });
                engine
                    .storage
                    .transaction(caller(), Lane::Claims, move |unit| unit.create(claimed))
                    .await
                    .expect("a claim between two pages");
                assert!(stored_row(&engine.storage, family, "r110").await);

                engine.timers.close();
                {
                    let mut settled = pin!(engine.timers.settled());
                    waits_past_the_driver(&engine.timers, &mut settled).await;
                    drop(release);
                    settled.await;
                }
                assert!(stored_row(&engine.storage, family, "r110").await);
                assert_eq!(due_of(&due, key).await, T0, "{family:?}");
                drop((engine, due));
                stop(runtime).await;

                let runtime = open_at(root.path(), time.clone()).await;
                let engine = runtime.inner.clone();
                let due = engine
                    .storage
                    .due_times(caller())
                    .expect("the due times of an owner");
                start(&engine, &Arc::default(), &time).await;
                let done = T0 + period_of(family);
                until("the whole round", async || due_of(&due, key).await == done).await;
                assert!(!stored_row(&engine.storage, family, "r110").await);
                drop((engine, due));
                stop(runtime).await;
            }
        });
    }

    #[test]
    fn a_row_that_expires_behind_the_walk_is_gone_within_the_next_round() {
        with_stop_test_runtime(|| async {
            for (_, key, family) in ROW_FAMILIES {
                let root = fixture_root();
                let time = Arc::new(Manual::default());
                let runtime = open_at(root.path(), time.clone()).await;
                let engine = runtime.inner.clone();
                create(&engine.storage, numbered(family, 300, &[])).await;
                let due = engine
                    .storage
                    .due_times(caller())
                    .expect("the due times of an owner");
                only_due(&due, key).await;
                let scans = observe(&engine.storage);
                start(&engine, &Arc::default(), &time).await;
                let period = period_of(family);
                until("the first round", async || {
                    due_of(&due, key).await == T0 + period
                })
                .await;
                let round = ["F 100/100", "R 100/100", "R 100/100"];
                assert_eq!(pages_of(&scans, family), round, "{family:?}");

                let kind = kind_of(family);
                engine
                    .storage
                    .transaction(caller(), Lane::Entities, move |unit| {
                        let row = unit.get(kind, "r010")?.expect("the row to expire");
                        let expired = family_row(family, "r010".into(), EXPIRED);
                        unit.update(expired, row.revision)?;
                        Ok(())
                    })
                    .await
                    .expect("the row is made due");
                time.advance_to(u64::try_from(period).expect("a period is not negative"));
                until("the next round", async || {
                    due_of(&due, key).await == T0 + 2 * period
                })
                .await;
                assert_eq!(pages_of(&scans, family), round, "{family:?}");
                assert_eq!(family_ids(&engine.storage, family).await.len(), 299);
                assert!(!stored_row(&engine.storage, family, "r010").await);
                drop((engine, due));
                stop(runtime).await;
            }
        });
    }

    /// The text of a row that is kept in one object beside the database.
    fn long_text() -> String {
        "x".repeat(INLINE_TEXT_MAX_BYTES + 1)
    }

    /// 150 rows with the text of `r105` in an object, and where that object is
    /// in the fixture's data directory.
    async fn rows_with_an_object(
        root: &Path,
        storage: &SqliteStorage,
        family: RowExpiryFamily,
    ) -> PathBuf {
        let mut rows = numbered(family, 150, &[]);
        match &mut rows[105] {
            Entity::Context(entry) => entry.value = long_text(),
            Entity::Message(message) => message.body = long_text(),
            _ => panic!("a row of row expiry"),
        }
        create(storage, rows).await;
        let hash = BlobHash::of(long_text().as_bytes()).to_string();
        root.join("data/blobs/sha256")
            .join(&hash[0..2])
            .join(&hash[2..4])
            .join(&hash)
    }

    /// Make `r110` due between two rounds.
    async fn expire_r110(storage: &SqliteStorage, family: RowExpiryFamily) {
        let kind = kind_of(family);
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(kind, "r110")?.expect("the row to expire");
                let expired = family_row(family, "r110".into(), EXPIRED);
                unit.update(expired, row.revision)?;
                Ok(())
            })
            .await
            .expect("the row is made due");
    }

    #[test]
    fn a_damaged_message_page_is_counted_as_far_as_it_went_and_read_again_after_repair() {
        with_stop_test_runtime(|| async {
            let family = RowExpiryFamily::Message;
            let key = DueJob::ExpireMessages;
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let object = rows_with_an_object(root.path(), &engine.storage, family).await;
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            only_due(&due, key).await;
            let scans = observe(&engine.storage);
            start(&engine, &Arc::default(), &time).await;
            let done = T0 + 30_000;
            until("the first round", async || due_of(&due, key).await == done).await;
            assert_eq!(pages_of(&scans, family), ["F 100/100", "R 50/50"]);

            let aside = root.path().join("aside");
            std::fs::rename(&object, &aside).expect("move the object aside");
            expire_r110(&engine.storage, family).await;
            time.advance_to(30_000);
            let mut seen = Vec::new();
            until("a failed page", async || {
                seen.extend(pages_of(&scans, family));
                seen.len() > 1
            })
            .await;
            assert_eq!(due_of(&due, key).await, T0 + 30_000);
            assert!(stored_row(&engine.storage, family, "r110").await);

            std::fs::rename(&aside, &object).expect("put the object back");
            let done = T0 + 60_000;
            until("the repaired page", async || {
                due_of(&due, key).await == done
            })
            .await;
            seen.extend(pages_of(&scans, family));
            assert_eq!(seen.remove(0), "F 100/100");
            let (last, failed) = seen.split_last().expect("pages were recorded");
            assert_eq!(last, "R 50/50");
            assert!(!failed.is_empty());
            assert!(failed.iter().all(|page| page == "R 6/5!"), "{failed:?}");
            assert!(!stored_row(&engine.storage, family, "r110").await);
            drop((engine, due));
            stop(runtime).await;
        });
    }

    #[test]
    fn a_damaged_context_page_fails_storage_and_removes_nothing() {
        with_stop_test_runtime(|| async {
            let family = RowExpiryFamily::Context;
            let key = DueJob::ExpireContext;
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let object = rows_with_an_object(root.path(), &engine.storage, family).await;
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            only_due(&due, key).await;
            let scans = observe(&engine.storage);
            start(&engine, &Arc::default(), &time).await;
            let done = T0 + 1_000;
            until("the first round", async || due_of(&due, key).await == done).await;
            assert_eq!(pages_of(&scans, family), ["F 100/100", "R 50/50"]);
            assert!(engine.storage.failure_state().failure().is_none());

            std::fs::rename(&object, root.path().join("aside")).expect("move the object aside");
            expire_r110(&engine.storage, family).await;
            time.advance_to(1_000);
            let mut seen = Vec::new();
            until("a failed page", async || {
                seen.extend(pages_of(&scans, family));
                seen.len() > 1
            })
            .await;
            assert_eq!(seen.remove(0), "F 100/100");
            assert!(seen.iter().all(|page| page == "R 6/5!"), "{seen:?}");
            assert!(engine.storage.failure_state().failure().is_some());
            assert!(stored_row(&engine.storage, family, "r110").await);
            assert_eq!(due_of(&due, key).await, T0 + 1_000);

            drop((engine, due));
            // A latched storage need not stop cleanly, and must still stop.
            let mut stop = runtime.stop();
            let ended = tokio::time::timeout(Duration::from_secs(10), stop.wait()).await;
            assert!(ended.is_ok(), "the stop ends");
        });
    }

    #[test]
    fn a_renewed_or_recreated_row_survives_its_wired_pass() {
        with_stop_test_runtime(|| async {
            for (_, key, family) in ROW_FAMILIES {
                let root = fixture_root();
                let time = Arc::new(Manual::default());
                let runtime = open_at(root.path(), time.clone()).await;
                let engine = runtime.inner.clone();
                create(&engine.storage, numbered(family, 150, &[1, 2, 3])).await;
                let due = engine
                    .storage
                    .due_times(caller())
                    .expect("the due times of an owner");
                only_due(&due, key).await;
                let kind = kind_of(family);
                let change: WriteWork = Box::new(move |unit| {
                    let renewed = unit.get(kind, "r001")?.expect("the row to renew");
                    let live = family_row(family, "r001".into(), LIVE);
                    unit.update(live, renewed.revision)?;
                    let old = unit.get(kind, "r002")?.expect("the row to recreate");
                    unit.delete(kind, "r002", old.revision)?;
                    let new = unit.create(family_row(family, "r002".into(), EXPIRED))?;
                    assert_eq!(new.revision, old.revision);
                    assert_ne!(new.position, old.position);
                    Ok(())
                });
                let (saved, _, mut ports) = real_ports(&engine).await;
                let first = FirstWrite::After(change);
                ports.storage = Arc::new(Writes::new(ports.storage, Some(first)));
                let scans = observe(&engine.storage);
                engine
                    .start_timers_over(saved, ports, senses(Arc::default(), time.clone()))
                    .await
                    .expect("a started timer");

                let period = period_of(family);
                for (passes, pages, kept) in [
                    (0, ["F 100/100", "R 50/50"], [true, true, false]),
                    (1, ["F 100/100", "R 49/49"], [true, false, false]),
                ] {
                    time.advance_to(
                        u64::try_from(passes * period).expect("a time is not negative"),
                    );
                    let done = T0 + (passes + 1) * period;
                    until("the next round", async || due_of(&due, key).await == done).await;
                    assert_eq!(pages_of(&scans, family), pages, "{family:?} {passes}");
                    for (id, kept) in ["r001", "r002", "r003"].into_iter().zip(kept) {
                        let stored = stored_row(&engine.storage, family, id).await;
                        assert_eq!(stored, kept, "{family:?} {passes} {id}");
                    }
                }
                drop((engine, due));
                stop(runtime).await;
            }
        });
    }

    #[test]
    fn a_page_queued_before_the_fence_ends_and_a_later_one_is_never_queued() {
        with_stop_test_runtime(|| async {
            for (_, _, family) in ROW_FAMILIES {
                let root = fixture_root();
                let runtime = open(root.path()).await;
                let engine = runtime.inner.clone();
                create(&engine.storage, numbered(family, 3, &[])).await;
                let scans = observe(&engine.storage);
                let (_, _, ports) = real_ports(&engine).await;
                let handover = Handover::default();
                let pages: Fenced<dyn RowExpiryStore> = Fenced::new(ports.pages, &handover);
                // Every reader is held, so that a page can only wait its turn.
                let mut readers = Vec::new();
                for _ in 0..4 {
                    readers.push(engine.storage.read(caller()).await.expect("a held reader"));
                }

                let mut queued = pin!(pages.read_expiry_page(caller(), family, None, 100));
                assert!(futures::poll!(&mut queued).is_pending());
                handover.close(|| {});
                let late = pages.read_expiry_page(caller(), family, None, 100).await;
                assert!(late.is_err(), "{family:?} was asked after the fence");
                {
                    let mut settled = pin!(handover.settled());
                    assert!(
                        futures::poll!(&mut settled).is_pending(),
                        "settled with a page queued"
                    );
                    assert!(pages_of(&scans, family).is_empty());
                    drop(readers);
                    settled.await;
                }
                let page = queued.await.expect("the page queued before the fence");
                assert_eq!(page.rows.len(), 3);
                assert_eq!(pages_of(&scans, family), ["F 3/3"], "{family:?}");
                // Storage is still open: only the fence kept the second one out.
                assert_eq!(family_ids(&engine.storage, family).await.len(), 3);
                drop(engine);
                Box::pin(runtime.shutdown()).await;
            }
        });
    }

    /// The fence comes while one expiry job is in its native page or in its
    /// write. What was admitted ends before the settlement does, a page that
    /// was still out is followed by no write, and no due time is saved.
    #[test]
    fn a_stop_waits_for_a_held_row_expiry_operation_and_saves_no_due_time() {
        with_stop_test_runtime(|| async {
            for (job, key, family) in ROW_FAMILIES {
                for at_write in [false, true] {
                    let root = fixture_root();
                    let time = Arc::new(Manual::default());
                    let runtime = open_at(root.path(), time.clone()).await;
                    let engine = runtime.inner.clone();
                    seed_rows(&engine.storage, "first").await;
                    let due = engine
                        .storage
                        .due_times(caller())
                        .expect("the due times of an owner");
                    only_due(&due, key).await;
                    let gate = Arc::new(Gate::default());
                    let (saved, _, mut ports) = real_ports(&engine).await;
                    let (scans, mut at_page, release) = hold_pages(&engine.storage, family);
                    // One of the two is held: the page, or the write after it.
                    let release = if at_write {
                        let first = FirstWrite::Held(gate.clone());
                        ports.storage = Arc::new(Writes::new(ports.storage, Some(first)));
                        drop(release);
                        None
                    } else {
                        Some(release)
                    };
                    engine
                        .start_timers_over(saved, ports, senses(Arc::default(), time.clone()))
                        .await
                        .expect("a started timer");
                    if at_write {
                        gate.entered.notified().await;
                    } else {
                        at_page.recv().await.expect("the held page");
                    }

                    engine.timers.close();
                    {
                        let mut settled = pin!(engine.timers.settled());
                        waits_past_the_driver(&engine.timers, &mut settled).await;
                        drop(release);
                        gate.open();
                        settled.await;
                    }

                    let left = family_ids(&engine.storage, family).await.len();
                    let expected = if at_write { 1 } else { 2 };
                    assert_eq!(left, expected, "{job:?} held at its write: {at_write}");
                    assert_eq!(pages_of(&scans, family).len(), 1);
                    assert_eq!(due_of(&due, key).await, T0, "{job:?} saved a due time");
                    drop((engine, due));
                    stop(runtime).await;
                }
            }
        });
    }

    #[test]
    fn a_delete_is_not_asked_while_its_page_is_held() {
        with_stop_test_runtime(|| async {
            for (_, key, family) in ROW_FAMILIES {
                let root = fixture_root();
                let time = Arc::new(Manual::default());
                let runtime = open_at(root.path(), time.clone()).await;
                let engine = runtime.inner.clone();
                create(&engine.storage, numbered(family, 3, &[1])).await;
                let due = engine
                    .storage
                    .due_times(caller())
                    .expect("the due times of an owner");
                only_due(&due, key).await;
                let (saved, _, mut ports) = real_ports(&engine).await;
                let writes = Writes::new(ports.storage, None);
                let asked = writes.asked.clone();
                ports.storage = Arc::new(writes);
                let (scans, mut at_page, release) = hold_pages(&engine.storage, family);
                engine
                    .start_timers_over(saved, ports, senses(Arc::default(), time.clone()))
                    .await
                    .expect("a started timer");

                at_page.recv().await.expect("the held page");
                tokio::time::sleep(Duration::from_millis(300)).await;
                assert_eq!(asked.load(Ordering::SeqCst), 0, "{family:?}");
                drop(release);

                let done = T0 + period_of(family);
                until("the pass", async || due_of(&due, key).await == done).await;
                assert_eq!(asked.load(Ordering::SeqCst), 1, "{family:?}");
                assert_eq!(family_ids(&engine.storage, family).await.len(), 2);
                assert_eq!(pages_of(&scans, family), ["F 3/3"], "{family:?}");
                drop((engine, due));
                stop(runtime).await;
            }
        });
    }

    #[test]
    fn a_failed_additional_job_keeps_its_due_time_and_runs_after_a_restart() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            seed_rows(&engine.storage, "first").await;
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            for job in [
                DueJob::ExpireContext,
                DueJob::ExpireMessages,
                DueJob::EvaluateAttention,
            ] {
                due.save(job, T0 - 5).await.expect("a saved due time");
            }
            let kept = [at(-5); 3];

            // No change commits, so no job completes.
            let disk = Disk::low();
            let refused = Arc::new(AtomicUsize::new(0));
            let (saved, _, mut ports) = real_ports(&engine).await;
            ports.storage = Arc::new(Refusing {
                real: ports.storage,
                refused: refused.clone(),
                on: AtomicBool::new(true),
            });
            engine
                .start_timers_over(saved, ports, senses(disk.clone(), time.clone()))
                .await
                .expect("a started timer");
            // Two passes of two measurements each: the job was asked again.
            until("a second evaluation", async || disk.asked().len() >= 4).await;
            assert!(refused.load(Ordering::SeqCst) > 0);
            assert_eq!(additional(&due).await, kept);
            assert_eq!(contexts(&engine.storage).await, ["first", "kept-first"]);
            assert_eq!(messages(&engine.storage).await.len(), 2);
            assert_eq!(attention(&engine.storage, "").await, []);
            drop((engine, due));
            stop(runtime).await;

            // One measurement fails: the rest of the evaluation and the two
            // expiries go on, and the evaluation stays due.
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            let disk = Arc::new(Disk {
                low: true,
                data_fails: true,
                ..Disk::default()
            });
            start(&engine, &disk, &time).await;
            until("a second evaluation", async || disk.asked().len() >= 4).await;
            let expiries = [at(1_000), at(30_000), at(-5)];
            until("both expiries", async || additional(&due).await == expiries).await;
            assert_eq!(contexts(&engine.storage).await, ["kept-first"]);
            assert_eq!(messages(&engine.storage).await, ["msg_kept-first"]);
            let open = attention(&engine.storage, "").await;
            assert!(
                matches!(
                    &open[..],
                    [Attention {
                        facts: AttentionFacts::DiskFloor {
                            subject: DiskSubject::ProjectWorkspaces { .. },
                            ..
                        },
                        ..
                    }]
                ),
                "{open:?}"
            );
            drop((engine, due));
            stop(runtime).await;

            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            start(&engine, &Disk::low(), &time).await;
            until("the evaluation", async || {
                additional(&due).await[2] == at(30_000)
            })
            .await;
            assert_eq!(attention(&engine.storage, "").await.len(), 2);
            drop((engine, due));
            stop(runtime).await;
        });
    }

    #[test]
    fn a_held_measurement_is_not_overlapped_and_ends_with_the_stop() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            let disk = Arc::new(Disk {
                held: true,
                ..Disk::default()
            });
            start(&engine, &disk, &time).await;
            until("both measurements", async || disk.asked().len() == 2).await;
            // Many periods pass while the first pass has not ended.
            time.advance_to(300_000);
            two_ticks().await;
            assert_eq!(disk.asked().len(), 2);
            assert_eq!(disk.abandoned.load(Ordering::SeqCst), 0);
            assert_eq!(additional(&due).await[2], None);

            drop((engine, due));
            stop(runtime).await;
            assert_eq!(disk.abandoned.load(Ordering::SeqCst), 2);
        });
    }

    #[test]
    fn dispatch_off_with_work_is_evaluated_from_the_saved_switch() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            seed_run(&engine.storage).await;
            let before = runs(&engine.storage).await;
            engine
                .storage
                .transaction(caller(), Lane::Entities, |unit| {
                    let mut task = orch_core::test_support::make_task();
                    task.id = "tsk_waiting".into();
                    task.status = TaskStatus::Todo;
                    task.assignee = None;
                    unit.create(Entity::Task(Box::new(task)))?;
                    let mut agent = orch_core::test_support::make_agent();
                    agent.id = "agt_idle".into();
                    agent.status = AgentStatus::Idle;
                    agent.current_task = None;
                    unit.create(Entity::Agent(Box::new(agent)))?;
                    Ok(())
                })
                .await
                .expect("the invented work is stored");
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            let evaluated = async |next: i64| {
                until("an evaluation", async || {
                    additional(&due).await[2] == at(next)
                })
                .await;
            };

            // Never saved, so off. The wait is counted from the first sighting.
            start(&engine, &Arc::default(), &time).await;
            evaluated(30_000).await;
            assert_eq!(attention(&engine.storage, &caller().project).await, []);
            time.advance_to(600_000);
            evaluated(630_000).await;
            let items = attention(&engine.storage, &caller().project).await;
            assert_eq!(
                items.iter().map(|item| &item.facts).collect::<Vec<_>>(),
                [&AttentionFacts::DispatchOffWithWork {
                    waiting_tasks: 1,
                    oldest_waiting_at: T0,
                }]
            );
            assert!(items[0].resolution.is_none());

            let switch = engine
                .storage
                .saved_dispatch(caller())
                .expect("the switch of an owner");
            switch.save(true).await.expect("a saved switch");
            time.advance_to(630_000);
            evaluated(660_000).await;
            let items = attention(&engine.storage, &caller().project).await;
            assert_eq!(
                items[0].resolution.as_ref().map(|resolved| resolved.reason),
                Some(ResolutionReason::DispatchEnabled)
            );
            // A healthy disk opens nothing, and nothing was given out.
            assert_eq!(attention(&engine.storage, "").await, []);
            assert_eq!(runs(&engine.storage).await, before);
            drop((engine, due));
            stop(runtime).await;
        });
    }

    fn caller() -> Caller {
        Caller {
            project: "synthetic-timers".into(),
            principal: Principal::Owner {
                identity: "synthetic-owner".into(),
            },
        }
    }

    async fn open(root: &Path) -> NativeRuntime {
        open_at(root, seams(root).clock).await
    }

    /// Open the invented project under `root`, again after a stop.
    async fn open_at(root: &Path, clock: Arc<dyn Clock>) -> NativeRuntime {
        std::fs::create_dir_all(root.join(".orchestry")).expect("a state directory in the fixture");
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
            EngineSeams {
                clock,
                ..seams(root)
            },
        ))
        .await
        .unwrap()
    }

    mod pending_stops {
        use super::*;
        use crate::container::assembly::survivor_cutoff_tests::{open_scripted, owner as caller};
        use orch_core::{
            process::{
                HeldChild, HeldProcessManager, HeldSpawn, IdentifiedStop, ProcessIdentity,
                ProcessStart, SpawnReservation,
            },
            store::intents::IntentPayload,
            test_support::{make_agent, make_run, make_task},
        };
        use orch_domain::RunStatus;
        use tokio::sync::{mpsc, oneshot};

        const PID: u32 = 4_194_309;
        const START: &str = "linux:synthetic-timer-boot:1";
        const RUN: &str = "run_timer_stop";
        type StopCall = (ProcessIdentity, oneshot::Sender<IdentifiedStop>);

        struct Script(mpsc::UnboundedSender<StopCall>);

        #[async_trait]
        impl HeldProcessManager for Script {
            async fn spawn_held(
                &self,
                _: Box<dyn SpawnReservation>,
                _: HeldSpawn<'_>,
            ) -> orch_core::Result<HeldChild> {
                panic!("pending stops must never spawn a child")
            }

            fn observe(&self, _: u32) -> orch_core::Result<Option<ProcessStart>> {
                panic!("pending stops must use the recorded identity")
            }

            async fn stop_identified(
                &self,
                identity: &ProcessIdentity,
                _: Duration,
            ) -> orch_core::Result<IdentifiedStop> {
                let (reply, result) = oneshot::channel();
                self.0
                    .send((identity.clone(), reply))
                    .expect("record the stop");
                result
                    .await
                    .map_err(|_| Error::other("scripted unresolved stop"))
            }
        }

        async fn scripted(
            root: &Path,
            clock: Arc<Manual>,
            calls: mpsc::UnboundedSender<StopCall>,
        ) -> NativeRuntime {
            std::fs::create_dir_all(root.join(".orchestry")).expect("invented project state");
            let image = root.join("unused-held-image");
            std::fs::write(&image, b"#!/bin/sh\nexit 127\n").expect("write the unused image");
            std::fs::set_permissions(&image, std::fs::Permissions::from_mode(0o700))
                .expect("set unused image permissions");
            let mut runtime = Box::pin(open_scripted(root, &image, Arc::new(Script(calls)))).await;
            let engine =
                Arc::get_mut(&mut runtime.inner).expect("only the fixture owns the runtime");
            engine.timers.clock = clock;
            runtime
        }

        async fn seed(storage: &SqliteStorage, before_stop: usize) -> (u64, u64) {
            let (launch, stop, _) = seed_stops(storage, before_stop, None).await;
            (launch, stop)
        }

        async fn seed_stops(
            storage: &SqliteStorage,
            before_stop: usize,
            between_stops: Option<usize>,
        ) -> (u64, u64, Option<u64>) {
            storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    for n in 0..before_stop {
                        unit.add_intent(
                            &IntentPayload::WorkspaceRemove {
                                task: format!("tsk_timer_{n}"),
                            },
                            T0,
                        )?;
                    }
                    let mut task = make_task();
                    task.status = TaskStatus::InProgress;
                    let agent = make_agent();
                    task.assignee = Some(agent.id.clone());
                    let mut run = make_run();
                    run.id = RUN.into();
                    run.task_id = task.id.clone();
                    run.agent_id = agent.id.clone();
                    run.status = RunStatus::Running;
                    run.pid = Some(PID);
                    run.process_start = Some(START.into());
                    unit.create(Entity::Task(Box::new(task)))?;
                    unit.create(Entity::Agent(Box::new(agent)))?;
                    let ClaimedRunOutcome::Granted { record, lease, .. } =
                        unit.allocate_claimed_run(run.clone(), T0)?
                    else {
                        panic!("fixture lease refused");
                    };
                    let launch =
                        unit.add_intent(&IntentPayload::ProcessStart { run: RUN.into() }, T0)?;
                    let stop = unit.add_intent(&stop_payload(), T0)?;
                    let later = if let Some(padding) = between_stops {
                        for _ in 0..padding {
                            unit.add_intent(&workspace(), T0)?;
                        }
                        Some(unit.add_intent(&stop_payload(), T0)?.id)
                    } else {
                        None
                    };
                    run.status = RunStatus::Cancelled;
                    unit.update(Entity::Run(Box::new(run)), record.revision)?;
                    unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                    Ok((launch.id, stop.id, later))
                })
                .await
                .expect("seed committed intents")
        }

        async fn completion(storage: &SqliteStorage, id: u64) -> Option<i64> {
            storage
                .read(caller())
                .await
                .expect("open the intent snapshot")
                .read_intent(id)
                .await
                .expect("read the intent")
                .expect("intent remains in storage")
                .done_at
        }

        async fn entered(
            calls: &mut mpsc::UnboundedReceiver<StopCall>,
        ) -> oneshot::Sender<IdentifiedStop> {
            let (identity, answer) = tokio::time::timeout(Duration::from_secs(10), calls.recv())
                .await
                .expect("the due pass tries the stop")
                .expect("scripted stop call");
            assert_eq!(identity.pid, PID);
            assert_eq!(identity.start.as_str(), START);
            answer
        }

        async fn add_pending(storage: &SqliteStorage, payload: IntentPayload) -> u64 {
            storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    Ok(unit.add_intent(&payload, T0)?.id)
                })
                .await
                .expect("seed a pending intent")
        }

        fn workspace() -> IntentPayload {
            IntentPayload::WorkspaceRemove {
                task: "tsk_timer_workspace".into(),
            }
        }

        // Only the invented fixture database is made unreadable. Using valid
        // JSON of the wrong shape exercises the typed intent decoder.
        fn write_workspace_payload(engine: &Inactive, id: u64, payload: &str) {
            use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};

            let data = engine
                .directory
                .upgrade()
                .expect("invented fixture directory");
            let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                .expect("open a fixture connection");
            assert_eq!(
                conn.execute(
                    "UPDATE intents SET payload=?1 WHERE project_id=?2 AND id=?3",
                    (
                        payload,
                        caller().project,
                        i64::try_from(id).expect("fixture ID fits")
                    ),
                )
                .expect("update the invented workspace intent"),
                1
            );
        }

        async fn seed_finished(storage: &SqliteStorage, count: usize) -> u64 {
            storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    let old = T0 - 8 * 86_400_000;
                    let mut last = 0;
                    for _ in 0..count {
                        last = unit.add_intent(&workspace(), old)?.id;
                        unit.finish_intent(last, old)?;
                    }
                    Ok(last)
                })
                .await
                .expect("seed completed intents past retention")
        }

        async fn exists(storage: &SqliteStorage, id: u64) -> bool {
            storage
                .read(caller())
                .await
                .expect("open a fixture snapshot")
                .read_intent(id)
                .await
                .expect("read a fixture intent")
                .is_some()
        }

        fn stop_payload() -> IntentPayload {
            IntentPayload::ProcessStop { run: RUN.into() }
        }

        #[test]
        fn unreadable_pending_row_does_not_starve_retention_and_is_retried_next_round() {
            with_stop_test_runtime(|| async {
                let root = fixture_root();
                let time = Arc::new(Manual::default());
                let (send, mut calls) = mpsc::unbounded_channel();
                let runtime = scripted(root.path(), time.clone(), send).await;
                let engine = &runtime.inner;
                // Put the unreadable workspace on the second page. A retry
                // from the failed page alone would never revisit the first stop.
                let (_, first, last) = seed_stops(&engine.storage, 0, Some(15)).await;
                let id = last.expect("the sampled stop on the second page");
                let poison = id - 1;
                let expired = seed_finished(&engine.storage, 1).await;
                write_workspace_payload(engine, poison, "{}");

                engine
                    .start_timers(Arc::new(Disk::default()))
                    .await
                    .expect("start timer");
                drop(entered(&mut calls).await);
                engine
                    .timers
                    .observed
                    .wait_for_due("retention despite the failed page", |due| {
                        due.get(&Job::PerformIntents) == Some(&(T0 + 30_000))
                    })
                    .await;
                assert!(!exists(&engine.storage, expired).await);
                assert_eq!(completion(&engine.storage, first).await, None);
                assert_eq!(completion(&engine.storage, id).await, None);
                assert!(calls.try_recv().is_err());

                let repaired = serde_json::to_string(&workspace()).expect("encode fixture intent");
                write_workspace_payload(engine, poison, &repaired);
                time.advance_to(29_999);
                two_ticks().await;
                assert!(
                    calls.try_recv().is_err(),
                    "failed page was retried before its deadline"
                );
                time.advance_to(30_000);
                entered(&mut calls)
                    .await
                    .send(IdentifiedStop::Replaced)
                    .expect("report reuse");
                entered(&mut calls)
                    .await
                    .send(IdentifiedStop::Replaced)
                    .expect("report reuse of the later stop");
                engine
                    .timers
                    .observed
                    .wait_for_due("the next round settled the stop", |due| {
                        due.get(&Job::PerformIntents) == Some(&(T0 + 60_000))
                    })
                    .await;
                assert!(completion(&engine.storage, first).await.is_some());
                assert!(completion(&engine.storage, id).await.is_some());
                assert_eq!(completion(&engine.storage, poison).await, None);
                stop(runtime).await;
            });
        }

        #[test]
        fn unreadable_intent_appended_above_the_sample_does_not_block_the_later_sampled_stop() {
            with_stop_test_runtime(|| async {
                let root = fixture_root();
                let (send, mut calls) = mpsc::unbounded_channel();
                let runtime = scripted(root.path(), Arc::default(), send).await;
                let engine = &runtime.inner;
                let (_, first, last) = seed_stops(&engine.storage, 0, Some(14)).await;
                let last = last.expect("the stop on the next page");

                engine
                    .start_timers(Arc::new(Disk::default()))
                    .await
                    .expect("start timer");
                let first_answer = entered(&mut calls).await;
                let outside = add_pending(&engine.storage, workspace()).await;
                assert!(outside > last);
                write_workspace_payload(engine, outside, "{}");
                first_answer
                    .send(IdentifiedStop::Replaced)
                    .expect("report first reuse");
                entered(&mut calls)
                    .await
                    .send(IdentifiedStop::Replaced)
                    .expect("report later reuse");
                engine
                    .timers
                    .observed
                    .wait_for_due("the sample finished", |due| {
                        due.get(&Job::PerformIntents) == Some(&(T0 + 30_000))
                    })
                    .await;
                assert!(completion(&engine.storage, first).await.is_some());
                assert!(completion(&engine.storage, last).await.is_some());
                stop(runtime).await;
            });
        }

        #[test]
        fn attention_gets_a_turn_between_stalled_stops_on_the_same_page() {
            with_stop_test_runtime(|| async {
                let root = fixture_root();
                let time = Arc::new(Manual::default());
                let (send, mut calls) = mpsc::unbounded_channel();
                let runtime = scripted(root.path(), time.clone(), send).await;
                let engine = &runtime.inner;
                seed_stops(&engine.storage, 0, Some(0)).await;
                let due = engine.storage.due_times(caller()).expect("owner due times");
                only_due(&due, DueJob::PerformIntents).await;
                due.save(DueJob::EvaluateAttention, T0 + 1)
                    .await
                    .expect("attention becomes due during the first stop");
                engine
                    .start_timers(Arc::new(Disk::default()))
                    .await
                    .expect("start timer");
                let first = entered(&mut calls).await;
                time.advance_to(1);
                assert!(calls.try_recv().is_err());
                assert_eq!(due_of(&due, DueJob::EvaluateAttention).await, T0 + 1);
                drop(first); // leave the first stop unresolved
                let second = entered(&mut calls).await;
                assert_eq!(due_of(&due, DueJob::EvaluateAttention).await, T0 + 30_001);
                drop(second);
                drop(due);
                stop(runtime).await;
            });
        }

        struct TimedSaves {
            real: Arc<dyn DueTimes>,
            finished: mpsc::UnboundedSender<(i64, tokio::time::Instant)>,
        }

        #[async_trait]
        impl DueTimes for TimedSaves {
            async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
                self.real.save(job, due_at).await?;
                if job == Job::PerformIntents {
                    self.finished
                        .send((due_at, tokio::time::Instant::now()))
                        .expect("observe each committed retention deadline");
                }
                Ok(())
            }
        }

        #[test]
        fn capped_full_retention_batch_persists_across_restart_and_paces_the_next_batch() {
            with_stop_test_runtime(|| async {
                let root = fixture_root();
                let time = Arc::new(Manual::default());
                let (send, mut calls) = mpsc::unbounded_channel();
                let runtime = scripted(root.path(), time.clone(), send.clone()).await;
                let engine = &runtime.inner;
                let last = seed_finished(&engine.storage, 2_001).await;
                let cap = T0 + 30_000;
                let (_, due, _) = real_ports(engine).await;
                only_due(&due, DueJob::PerformIntents).await;
                due.save(DueJob::PerformIntents, cap + 60_000)
                    .await
                    .expect("save a deadline beyond the rollback cap");
                due.save(DueJob::EvaluateAttention, T0)
                    .await
                    .expect("a due job to observe driver startup");
                let (saved, _, mut ports) = real_ports(engine).await;
                let gate = Arc::new(Gate::default());
                ports.due = Arc::new(HeldAnswer {
                    real: ports.due,
                    held: (Job::PerformIntents, cap),
                    gate: gate.clone(),
                });
                engine
                    .start_timers_over(saved, ports, senses(Arc::default(), time.clone()))
                    .await
                    .expect("start before the capped deadline");
                engine
                    .timers
                    .observed
                    .wait_for_due("the driver started before the cap", |due| {
                        due.get(&Job::EvaluateAttention) == Some(&cap)
                    })
                    .await;
                time.advance_to(30_000);
                gate.entered.notified().await;
                assert_eq!(due_of(&due, DueJob::PerformIntents).await, cap);
                assert!(!exists(&engine.storage, last - 1_001).await);
                assert!(exists(&engine.storage, last - 1_000).await);

                engine.timers.close();
                gate.open();
                drop(due);
                stop(runtime).await;

                time.advance_to(30_001);
                let runtime = scripted(root.path(), time.clone(), send).await;
                let engine = &runtime.inner;
                let (saved, due, mut ports) = real_ports(engine).await;
                assert_eq!(saved[&DueJob::PerformIntents], cap);
                let (finished, mut deadlines) = mpsc::unbounded_channel();
                ports.due = Arc::new(TimedSaves {
                    real: ports.due,
                    finished,
                });
                engine
                    .start_timers_over(saved, ports, senses(Arc::default(), time.clone()))
                    .await
                    .expect("restart after the persisted deadline");
                let (full, at_full) = deadlines.recv().await.expect("the next full batch saved");
                let (short, at_short) = deadlines.recv().await.expect("the short batch saved");
                assert_eq!(full, cap + 1);
                assert!(at_short.duration_since(at_full) >= Duration::from_secs(1));
                assert_eq!(short, cap + 30_001);
                assert_eq!(due_of(&due, DueJob::PerformIntents).await, short);
                assert!(!exists(&engine.storage, last).await);
                assert!(calls.try_recv().is_err());
                drop(due);
                stop(runtime).await;
            });
        }

        #[test]
        fn due_pass_retries_the_recorded_stop_and_shares_it_with_live_cancel() {
            with_stop_test_runtime(|| async {
                let root = fixture_root();
                let time = Arc::new(Manual::default());
                let (send, mut calls) = mpsc::unbounded_channel();
                let runtime = scripted(root.path(), time.clone(), send).await;
                let engine = &runtime.inner;
                let (launch, id) = seed(&engine.storage, 0).await;
                engine
                    .start_timers(Arc::new(Disk::default()))
                    .await
                    .expect("start the timer");
                drop(entered(&mut calls).await);
                engine
                    .timers
                    .observed
                    .wait_for_due("first stop was retained", |due| {
                        due.get(&Job::PerformIntents) == Some(&(T0 + 30_000))
                    })
                    .await;
                assert_eq!(completion(&engine.storage, id).await, None);
                time.advance_to(29_999);
                two_ticks().await;
                assert!(matches!(
                    calls.try_recv(),
                    Err(mpsc::error::TryRecvError::Empty)
                ));

                time.advance_to(30_000);
                let answer = entered(&mut calls).await;
                {
                    let key = (id, RUN.to_owned());
                    let mut live = pin!(engine.lifecycle.stop_cancelled(&key));
                    assert!(futures::poll!(&mut live).is_pending());
                    // The process port reports a reused PID before sending any signal.
                    answer
                        .send(IdentifiedStop::Replaced)
                        .expect("report reused PID");
                    assert!(
                        tokio::time::timeout(Duration::from_secs(10), live)
                            .await
                            .expect("live cancel shares the result")
                    );
                }
                engine
                    .timers
                    .observed
                    .wait_for_due("second stop was settled", |due| {
                        due.get(&Job::PerformIntents) == Some(&(T0 + 60_000))
                    })
                    .await;
                assert!(completion(&engine.storage, id).await.is_some());
                assert_eq!(completion(&engine.storage, launch).await, None);
                assert!(matches!(
                    calls.try_recv(),
                    Err(mpsc::error::TryRecvError::Empty)
                ));
                stop(runtime).await;
            });
        }

        #[test]
        fn a_bounded_stop_page_leaves_the_next_page_behind_the_shutdown_fence() {
            with_stop_test_runtime(|| async {
                let root = fixture_root();
                let (send, mut calls) = mpsc::unbounded_channel();
                let runtime = scripted(root.path(), Arc::default(), send).await;
                let engine = &runtime.inner;
                let (launch, id) = seed(&engine.storage, 15).await;
                let handover = &engine.timers.handover;
                let pages = StopPages {
                    sample: Fenced::new(engine.storage.clone(), handover),
                    caller: caller(),
                    lifecycle: engine.lifecycle.clone(),
                };
                assert_eq!(
                    pages.highest_pending().await.expect("sample the round"),
                    Some(id)
                );
                let next = tokio::select! {
                    next = pages.read_page(0, id) => next.expect("a bounded page"),
                    call = calls.recv() => panic!("the first page reached the later stop: {call:?}"),
                };
                assert_eq!(next.next, Some(launch));
                assert!(next.stops.is_empty());
                assert_eq!(completion(&engine.storage, id).await, None);
                engine.timers.close();
                assert!(pages.read_page(launch, id).await.is_err());
                assert_eq!(completion(&engine.storage, id).await, None);
                assert!(matches!(
                    calls.try_recv(),
                    Err(mpsc::error::TryRecvError::Empty)
                ));
                drop(pages);
                stop(runtime).await;
            });
        }
    }

    /// One finished run of an invented task, written through storage.
    async fn seed_run(storage: &SqliteStorage) {
        seed_run_with_event(storage, "seeded", None).await;
    }

    fn prune_event() -> store::events::SequencedEvent {
        store::events::SequencedEvent {
            seq: 1,
            event: orch_domain::RunEvent {
                timestamp: "2026-01-01T00:00:00Z".into(),
                event_type: orch_domain::RunEventType::AgentOutput,
                data: serde_json::json!({"text": "synthetic output"}),
            },
        }
    }

    async fn seed_run_with_event(
        storage: &SqliteStorage,
        name: &str,
        event: Option<store::events::SequencedEvent>,
    ) {
        let mut run = orch_core::test_support::make_run();
        run.id = format!("run_{name}");
        run.task_id = format!("tsk_{name}");
        run.agent_id = "agt_seeded".into();
        run.status = orch_domain::RunStatus::Succeeded;
        run.finished_at = Some("2026-01-01T00:00:00Z".into());
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let ClaimedRunOutcome::Granted { lease, .. } = unit.allocate_claimed_run(run, 0)?
                else {
                    panic!("fresh seeded claim is blocked");
                };
                if let Some(event) = event {
                    let appended =
                        unit.append_events(&lease.run, &lease.lineage, lease.epoch, &[event])?;
                    assert_eq!(appended.stored, 1);
                }
                unit.release_lease(&lease.task, &lease.lineage, lease.epoch)
            })
            .await
            .expect("store the invented finished run");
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

    /// Counts the reads that are asked of storage.
    struct Counted {
        real: Arc<dyn Storage>,
        reads: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl Storage for Counted {
        async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
            self.reads.fetch_add(1, Ordering::SeqCst);
            self.real.read(caller).await
        }

        async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> store::Result<()> {
            self.real.write(caller, lane, work).await
        }

        async fn write_daemon_owned(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> store::Result<()> {
            self.real
                .write_daemon_owned(caller, lane, work, evidence)
                .await
        }
    }

    /// Counts the loads of the saved switch.
    struct CountedSwitch {
        real: Arc<dyn SavedDispatch>,
        loads: Arc<AtomicUsize>,
    }

    #[async_trait]
    impl SavedDispatch for CountedSwitch {
        async fn load(&self) -> store::Result<Option<bool>> {
            self.loads.fetch_add(1, Ordering::SeqCst);
            self.real.load().await
        }

        async fn save(&self, enabled: bool) -> store::Result<()> {
            self.real.save(enabled).await
        }
    }

    /// Monotonic time whose first reading holds the thread that asks for it. The
    /// waiting sample takes that reading just before it loads the saved switch.
    struct HeldReading {
        entered: AtomicBool,
        release: Mutex<Option<mpsc::Receiver<()>>>,
    }

    impl MonotonicClock for HeldReading {
        fn now(&self) -> Duration {
            let held = self
                .release
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            if let Some(release) = held {
                self.entered.store(true, Ordering::SeqCst);
                // A dropped sender releases it too, and so a failed test ends.
                let _ = release.recv_timeout(Duration::from_secs(10));
            }
            Duration::ZERO
        }
    }

    #[test]
    fn a_read_first_polled_after_the_fence_is_not_asked_of_storage() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let runtime = open(root.path()).await;
            let engine = runtime.inner.clone();
            let reads = Arc::new(AtomicUsize::new(0));
            let loads = Arc::new(AtomicUsize::new(0));
            let (_, _, ports) = real_ports(&engine).await;
            let handover = Handover::default();
            let storage: Fenced<dyn Storage> = Fenced::new(
                Arc::new(Counted {
                    real: ports.storage,
                    reads: reads.clone(),
                }),
                &handover,
            );
            let switch: Fenced<dyn SavedDispatch> = Fenced::new(
                Arc::new(CountedSwitch {
                    real: ports.saved,
                    loads: loads.clone(),
                }),
                &handover,
            );
            drop(
                storage
                    .read(caller())
                    .await
                    .expect("a read before the fence"),
            );
            assert_eq!(switch.load().await.expect("a load before the fence"), None);

            // Made before the fence and first polled after it, as by a caller
            // that was held up.
            let late_read = storage.read(caller());
            let late_load = switch.load();
            let late_save = switch.save(true);
            handover.close(|| {});
            assert!(late_read.await.is_err());
            assert!(late_load.await.is_err());
            assert!(late_save.await.is_err());
            handover.settled().await;
            assert_eq!(reads.load(Ordering::SeqCst), 1);
            assert_eq!(loads.load(Ordering::SeqCst), 1);

            // Storage is still open: only the fence kept them out.
            let real = engine
                .storage
                .saved_dispatch(caller())
                .expect("the switch of an owner");
            assert_eq!(real.load().await.expect("the saved switch"), None);
            Box::pin(runtime.shutdown()).await;
        });
    }

    #[test]
    fn attention_snapshot_reads_cross_the_fence_again() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let runtime = open(root.path()).await;
            let engine = runtime.inner.clone();
            let handover = Handover::default();
            let attention = handover.attention();
            let storage = AttentionReads::new(engine.storage.clone(), &attention);
            let snapshot = storage.read(caller()).await.expect("an admitted snapshot");
            let filter = Filter::Tasks {
                status: None,
                goal: None,
            };
            let page = PageRequest::default();
            snapshot
                .list(&filter, &page)
                .await
                .expect("an admitted task page");
            snapshot
                .read_attention_page(AttentionFilter::All, None, 1)
                .await
                .expect("an admitted attention page");

            let tasks = snapshot.list(&filter, &page);
            let items = snapshot.read_attention_page(AttentionFilter::All, None, 1);
            let retry = snapshot.read_retry("tsk_waiting");
            let lease = snapshot.read_lease("tsk_waiting");
            handover.close(|| {});
            for result in [
                tasks.await.err(),
                items.await.err(),
                retry.await.err(),
                lease.await.err(),
            ] {
                assert_eq!(
                    result.expect("a late read is refused").to_string(),
                    stopping().to_string(),
                );
            }
            drop(snapshot);
            attention.settled().await;
            drop(engine);
            stop(runtime).await;
        });
    }

    #[test]
    fn an_evaluation_held_before_the_switch_read_asks_nothing_of_storage_after_the_fence() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let runtime = open(root.path()).await;
            let engine = runtime.inner.clone();
            seed_run(&engine.storage).await;
            let before = runs(&engine.storage).await;
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            let reads = Arc::new(AtomicUsize::new(0));
            let loads = Arc::new(AtomicUsize::new(0));
            let (release, held) = mpsc::channel();
            let monotonic = Arc::new(HeldReading {
                entered: AtomicBool::new(false),
                release: Mutex::new(Some(held)),
            });
            let (saved, _, mut ports) = real_ports(&engine).await;
            ports.storage = Arc::new(Counted {
                real: ports.storage,
                reads: reads.clone(),
            });
            ports.saved = Arc::new(CountedSwitch {
                real: ports.saved,
                loads: loads.clone(),
            });
            let senses = Senses {
                disk: Arc::new(Disk::default()),
                monotonic: monotonic.clone(),
            };
            engine
                .start_timers_over(saved, ports, senses)
                .await
                .expect("a started timer");
            until("the waiting sample", async || {
                monotonic.entered.load(Ordering::SeqCst)
            })
            .await;

            engine.timers.close();
            let asked = reads.load(Ordering::SeqCst);
            assert!(asked > 0, "the subjects were sighted before the fence");
            {
                let mut settled = pin!(engine.timers.settled());
                assert!(
                    futures::poll!(&mut settled).is_pending(),
                    "settled while the evaluation is held"
                );
                release.send(()).expect("a held evaluation");
                settled.await;
            }

            assert_eq!(loads.load(Ordering::SeqCst), 0, "the switch was loaded");
            assert_eq!(reads.load(Ordering::SeqCst), asked);
            assert_eq!(additional(&due).await[2], None, "the evaluation was saved");
            assert_eq!(runs(&engine.storage).await, before);
            drop((engine, due));
            Box::pin(runtime.shutdown()).await;
        });
    }

    /// The real save, whose answer is held once `held` is stored.
    struct HeldAnswer {
        real: Arc<dyn DueTimes>,
        held: (Job, i64),
        gate: Arc<Gate>,
    }

    #[async_trait]
    impl DueTimes for HeldAnswer {
        async fn save(&self, job: Job, due_at: i64) -> store::Result<()> {
            self.real.save(job, due_at).await?;
            if (job, due_at) == self.held {
                self.gate.pass().await;
            }
            Ok(())
        }
    }

    async fn real_ports(engine: &Inactive) -> (BTreeMap<DueJob, i64>, DueTimeStore, Ports) {
        let due = engine.storage.due_times(caller()).unwrap();
        let saved = due.load().await.unwrap();
        let switch = super::super::saved_dispatch::bind(&engine.storage, caller())
            .expect("the switch of an owner");
        let ports = Ports::of(engine.storage.clone(), due.clone(), Arc::new(switch));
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
            start_over(&engine, saved, ports).await;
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
            start_over(&engine, saved, ports).await;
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
            engine
                .start_timers(Arc::new(Disk::default()))
                .await
                .expect("a started timer");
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
            let storage: Arc<dyn Storage> = Arc::new(Fenced::new(ports.storage.clone(), &handover));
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
    fn every_stored_job_and_expiry_run_once_started_and_no_run_appears() {
        with_stop_test_runtime(|| async {
            let root = fixture_root();
            let runtime = open(root.path()).await;
            let engine = runtime.inner.clone();
            seed_run(&engine.storage).await;
            let before = runs(&engine.storage).await;
            let due = engine.storage.due_times(caller()).unwrap();
            assert!(due.load().await.unwrap().is_empty());

            let disk: Arc<Disk> = Arc::default();
            runtime
                .start_maintenance(disk.clone())
                .await
                .expect("a first start");
            assert!(runtime.start_maintenance(disk.clone()).await.is_err());
            until("every maintenance job saves a due time", async || {
                let stored = due.load().await.expect("read the stored job times");
                let view = engine.storage.read(caller()).await.expect("read expiry");
                let expiry = view.read_expiry_job().await.expect("read the expiry job");
                stored.len() == STORED.len() && expiry.is_some_and(|job| job.due_at.is_some())
            })
            .await;

            engine.timers.close();
            engine.timers.settled().await;
            assert!(runtime.start_maintenance(disk).await.is_err());
            assert_eq!(runs(&engine.storage).await, before);
            Box::pin(runtime.shutdown()).await;
        });
    }

    #[test]
    fn blob_timer_replays_on_restart_and_after_the_saved_daily_sweep() {
        use crate::maintenance::handlers::LeaseExpiry;
        use orch_core::store::intents::IntentPayload;
        use orch_infra::{
            blob::{BlobError, DiskBlobStore},
            data_dir::confined::ConfinedDir,
            sqlite::{ConnectionRole, Synchronous, open_connection, test_support::BlobReplayPoint},
        };

        // On Linux File::lock is an exclusive flock on its own open file
        // description, on the same directory inode as SQLite's ObjectLock.
        // Call only after all competing reads have been submitted and replied.
        fn retire_blob_readers(data: &Path) {
            let directory = std::fs::File::open(data).expect("open the invented data directory");
            directory
                .lock()
                .expect("wait for shared blob custody to retire");
        }

        with_stop_test_runtime(|| async {
            const DAY: i64 = 86_400_000;
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let data = ConfinedDir::open(&root.path().join("data")).expect("open invented data");
            let disk = DiskBlobStore::open(&data).expect("open invented blobs");
            let pending = disk.put(b"pending before restart").expect("publish a blob");
            let retired = disk
                .put(b"aged registration")
                .expect("publish an aged blob");
            let due = engine.storage.due_times(caller()).expect("open due times");
            let saved = T0 + DAY / 2;
            due.save(DueJob::SweepBlobs, saved)
                .await
                .expect("save an ordinary deadline");
            // Keep the independent WAL slot's due save out of startup. A
            // save with an uncertain COMMIT can open a read for reconciliation.
            due.save(DueJob::CheckpointWal, T0 + 1)
                .await
                .expect("schedule the checkpoint after startup");
            // Persist a future lease-expiry deadline before restart so the
            // parallel expiry slot does not take a pooled read snapshot (and
            // ObjectLock) concurrently with startup blob replay at T0.
            {
                let expiry_stop = CancellationToken::new();
                let expiry = engine
                    .lifecycle
                    .timer_expiry(engine.storage.clone(), expiry_stop)
                    .await
                    .expect("open lease expiry before restart");
                let lease_due = expiry
                    .pass()
                    .await
                    .expect("record an ordinary lease expiry deadline");
                assert!(lease_due > T0);
                expiry.close();
                expiry.settled().await;
            }
            let pending_hash = pending.to_string();
            engine
                .storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    unit.add_intent(&IntentPayload::BlobDelete { hash: pending_hash }, T0)?;
                    unit.add_intent(
                        &IntentPayload::WorkspaceRemove {
                            task: "synthetic-task".into(),
                        },
                        T0,
                    )?;
                    Ok(())
                })
                .await
                .expect("seed pending intents");
            {
                let data = engine
                    .directory
                    .upgrade()
                    .expect("the invented data directory");
                let conn = open_connection(&data, ConnectionRole::Writer, Synchronous::Normal)
                    .expect("open a fixture connection");
                conn.execute(
                    "INSERT INTO blobs VALUES (?1, ?2, ?3, 'disk', 0, ?4)",
                    (
                        caller().project,
                        retired.to_string(),
                        b"aged registration".len() as i64,
                        T0 - 8 * DAY,
                    ),
                )
                .expect("seed the old registration");
            }
            drop((engine, due));
            stop(runtime).await;
            assert_eq!(
                disk.get(&pending).expect("pending bytes at stop"),
                b"pending before restart"
            );

            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let due = engine
                .storage
                .due_times(caller())
                .expect("reopen due times");
            let before = runs(&engine.storage).await;
            let data_path = root.path().join("data");
            let startup_path = data_path.clone();
            let first_walk = std::sync::Once::new();
            engine.storage.observe_blob_replay(move |point| {
                if point == BlobReplayPoint::BeforeFirstRead {
                    first_walk.call_once(|| {
                        // The blob pass owns the ordinary slot. Its predecessors,
                        // including attention's admitted reads, have returned.
                        // Initialization has answered, lease expiry is asleep,
                        // and the blob walk's high-water read has retired.
                        retire_blob_readers(&startup_path);
                    });
                }
            });
            engine
                .start_timers(Arc::new(Disk::default()))
                .await
                .expect("start the single timer");
            let startup = &engine.timers.observed.startup_blob_walk;
            until(
                "the startup replay settles the pending object",
                async || {
                    startup
                        .lock()
                        .expect("read the startup blob walk")
                        .is_some()
                },
            )
            .await;
            let walk = startup
                .lock()
                .expect("read the startup blob walk")
                .expect("startup blob walk recorded");
            assert_eq!(
                walk.retry_at, None,
                "startup blob replay deferred unexpectedly: {:?}",
                walk.report
            );
            assert!(matches!(disk.get(&pending), Err(BlobError::NotFound(_))));
            assert_eq!(
                due.load().await.expect("load the deadline")[&DueJob::SweepBlobs],
                saved
            );
            assert_eq!(
                disk.get(&retired).expect("registration before its sweep"),
                b"aged registration"
            );

            // Move every other job's deadline past the sweep while it is
            // still asleep. The WAL backlog is below the size trigger in
            // this small fixture, so only its timer can start a checkpoint.
            time.advance_to((DAY / 2 - 1) as u64);
            engine
                .timers
                .observed
                .wait_for_due("stored jobs settle before the saved sweep", |saved_due| {
                    [
                        Job::CheckpointWal,
                        Job::PerformIntents,
                        Job::EvaluateAttention,
                        Job::ExpireRequestKeys,
                        Job::ExpireContext,
                        Job::ExpireMessages,
                        Job::PruneEvents,
                        Job::ExpireAttention,
                        Job::OptimizeDb,
                    ]
                    .into_iter()
                    .all(|job| saved_due.get(&job).is_some_and(|&at| at > saved))
                })
                .await;
            until("lease expiry settles before the saved sweep", async || {
                let view = engine
                    .storage
                    .read(caller())
                    .await
                    .expect("read lease expiry deadline");
                view.read_expiry_job()
                    .await
                    .expect("read expiry job")
                    .and_then(|job| job.due_at)
                    .is_some_and(|at| at > saved)
            })
            .await;
            assert_eq!(
                due.load().await.expect("load the deadline before sweep")[&DueJob::SweepBlobs],
                saved
            );
            assert_eq!(
                disk.get(&retired).expect("registration before its sweep"),
                b"aged registration"
            );

            // The committed expiry deadline is in the future. Join the admitted
            // pass before draining its roster snapshot, in case the row became
            // visible before the pass returned. The ordinary due saves above
            // follow completed passes, including attention's admitted work.
            engine
                .timers
                .expiry
                .get()
                .expect("the timer owns lease expiry")
                .settled()
                .await;
            // No competing job is eligible at the sweep time. Drain any
            // remaining custody while the clock still keeps the sweep asleep.
            // The watch below observes the save without opening a new reader.
            tokio::task::spawn_blocking(move || retire_blob_readers(&data_path))
                .await
                .expect("the pre-sweep retirement barrier returned");
            time.advance_to((DAY / 2) as u64);
            engine
                .timers
                .observed
                .wait_for_due(
                    "the completed sweep and replay save the next deadline",
                    |saved_due| saved_due.get(&Job::SweepBlobs) == Some(&(saved + DAY)),
                )
                .await;
            assert_eq!(
                due.load()
                    .await
                    .expect("load the deadline")
                    .get(&DueJob::SweepBlobs),
                Some(&(saved + DAY))
            );
            assert!(matches!(disk.get(&retired), Err(BlobError::NotFound(_))));
            let view = engine
                .storage
                .read(caller())
                .await
                .expect("open a snapshot");
            let left = view
                .read_pending_intents(0, 16)
                .await
                .expect("read pending intents");
            assert_eq!(left.len(), 1);
            assert!(matches!(
                left[0].payload,
                IntentPayload::WorkspaceRemove { .. }
            ));
            drop(view);
            assert_eq!(runs(&engine.storage).await, before);
            drop((engine, due));
            stop(runtime).await;
        });
    }

    #[test]
    fn stop_before_first_blob_page_read_submits_nothing() {
        assert_blob_replay_stops_at(BlobReplayPause::BeforeFirstRead);
    }

    #[test]
    fn stop_during_blob_page_read_submits_no_deletions() {
        assert_blob_replay_stops_at(BlobReplayPause::Reading);
    }

    #[test]
    fn stop_during_first_blob_receipt_submits_no_later_deletions() {
        assert_blob_replay_stops_at(BlobReplayPause::Settling);
    }

    enum BlobReplayPause {
        BeforeFirstRead,
        Reading,
        Settling,
    }

    fn assert_blob_replay_stops_at(at: BlobReplayPause) {
        use orch_core::store::intents::IntentPayload;
        use orch_infra::{
            blob::{BlobError, DiskBlobStore},
            data_dir::confined::ConfinedDir,
            sqlite::test_support::BlobReplayPoint,
        };

        with_stop_test_runtime(move || async move {
            let root = fixture_root();
            let time = Arc::new(Manual::default());
            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let data = ConfinedDir::open(&root.path().join("data")).expect("open invented data");
            let disk = DiskBlobStore::open(&data).expect("open invented blobs");
            let first = disk
                .put(b"first pending object")
                .expect("publish first blob");
            let second = disk
                .put(b"second pending object")
                .expect("publish second blob");
            let due = engine.storage.due_times(caller()).expect("open due times");
            let saved = T0 + 43_200_000;
            due.save(DueJob::SweepBlobs, saved)
                .await
                .expect("seed the stored daily deadline");
            let hashes = [first.to_string(), second.to_string()];
            let [first_id, second_id] = engine
                .storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    let [first, second] = hashes;
                    Ok([
                        unit.add_intent(&IntentPayload::BlobDelete { hash: first }, T0)?
                            .id,
                        unit.add_intent(&IntentPayload::BlobDelete { hash: second }, T0)?
                            .id,
                    ])
                })
                .await
                .expect("seed two deletion intents on the same page");

            let held_at = match at {
                BlobReplayPause::BeforeFirstRead => BlobReplayPoint::BeforeFirstRead,
                BlobReplayPause::Reading => BlobReplayPoint::Reading,
                BlobReplayPause::Settling => BlobReplayPoint::Settling(first_id),
            };
            let hold_receipt = matches!(at, BlobReplayPause::Settling);
            let (entered, waiting) = tokio::sync::oneshot::channel();
            let (release, held) = mpsc::channel();
            let pause = Mutex::new(Some((entered, held)));
            let submissions = Arc::new(Mutex::new(Vec::new()));
            let counted = submissions.clone();
            let reads = Arc::new(std::sync::atomic::AtomicUsize::new(0));
            let counted_reads = reads.clone();
            engine.storage.observe_blob_replay(move |point| {
                if point == BlobReplayPoint::ReadSubmitted {
                    counted_reads.fetch_add(1, std::sync::atomic::Ordering::Relaxed);
                }
                if let BlobReplayPoint::Submitted(id) = point {
                    counted.lock().expect("record accepted submission").push(id);
                }
                if point == held_at {
                    let pause = pause.lock().expect("take the replay pause").take();
                    if let Some((entered, held)) = pause {
                        entered.send(()).expect("the Stop test is waiting");
                        held.recv_timeout(Duration::from_secs(8))
                            .expect("release the storage worker after Stop seals");
                    }
                }
            });

            engine
                .start_timers(Arc::new(Disk::default()))
                .await
                .expect("start the single timer");
            tokio::time::timeout(Duration::from_secs(8), waiting)
                .await
                .expect("reach the native storage observation")
                .expect("worker signals the held point");
            assert_eq!(
                disk.get(&first).expect("first object before settlement"),
                b"first pending object"
            );

            drop((engine, due));
            let mut stopping = runtime.stop();
            assert!(futures::poll!(pin!(stopping.wait())).is_pending());
            release.send(()).expect("the storage worker is still held");
            tokio::time::timeout(Duration::from_secs(10), stopping.wait())
                .await
                .expect("Stop waits for admitted work")
                .as_ref()
                .expect("Stop joined the storage workers");
            let submitted_reads = reads.load(std::sync::atomic::Ordering::Relaxed);
            if matches!(at, BlobReplayPause::BeforeFirstRead) {
                assert_eq!(
                    submitted_reads, 0,
                    "Stop sealed before the page could submit a read"
                );
            } else {
                assert!(submitted_reads > 0, "the observer counts accepted reads");
            }
            let expected = if hold_receipt { &[first_id][..] } else { &[] };
            assert_eq!(
                *submissions.lock().expect("read submission count"),
                expected
            );
            if hold_receipt {
                assert!(matches!(disk.get(&first), Err(BlobError::NotFound(_))));
            } else {
                assert_eq!(
                    disk.get(&first).expect("first object retained"),
                    b"first pending object"
                );
            }
            assert_eq!(
                disk.get(&second).expect("second object retained"),
                b"second pending object"
            );

            let runtime = open_at(root.path(), time.clone()).await;
            let engine = runtime.inner.clone();
            let due = engine
                .storage
                .due_times(caller())
                .expect("reopen due times");
            assert_eq!(
                due.load().await.expect("read the stored deadline")[&DueJob::SweepBlobs],
                saved
            );
            let snapshot = engine
                .storage
                .read(caller())
                .await
                .expect("read reopened project");
            let ids: Vec<_> = snapshot
                .read_pending_intents(0, 16)
                .await
                .expect("read retained deletion intents")
                .into_iter()
                .map(|intent| intent.id)
                .collect();
            assert_eq!(
                ids,
                if hold_receipt {
                    vec![second_id]
                } else {
                    vec![first_id, second_id]
                }
            );
            drop(snapshot);

            // Force one real deferral in the receipt case. Keep custody of
            // the already published second object until a walk reports it.
            let mut held_blob = hold_receipt.then(|| {
                engine
                    .storage
                    .publish_attachments(
                        caller(),
                        vec![("held.txt".into(), b"second pending object".to_vec())],
                        &orch_infra::sqlite::DeletionExclusion::default(),
                    )
                    .expect("hold deletion custody across the first walk")
            });
            engine
                .start_timers(Arc::new(Disk::default()))
                .await
                .expect("restart the timer");
            let startup = &engine.timers.observed.startup_blob_walk;
            let last_walk = || *startup.lock().expect("read the startup blob walk");
            let settled = async {
                loop {
                    if let Some(walk) = last_walk()
                        && let Some(retry_at) = walk.retry_at
                        && retry_at > time.now_ms()
                        && retry_at + 1 < saved
                    {
                        if walk.report.deferred > 0 && held_blob.take().is_some() {
                            assert_eq!(retry_at - time.now_ms(), 300_000);
                        }
                        // The retry was computed before the report was
                        // published. Let the driver take its ordinary turn.
                        time.advance_to(
                            u64::try_from(retry_at + 1 - T0).expect("retry after the test start"),
                        );
                    }
                    if engine
                        .storage
                        .highest_pending_intent(caller())
                        .await
                        .expect("sample the reopened project")
                        .is_none()
                    {
                        break;
                    }
                    tokio::time::sleep(Duration::from_millis(20)).await;
                }
            };
            tokio::time::timeout(Duration::from_secs(10), settled)
                .await
                .unwrap_or_else(|_| match last_walk() {
                    Some(walk) => panic!(
                        "startup did not settle the retained intents: {:?}, retry_at={:?}, now={}, sweep_due={saved}",
                        walk.report,
                        walk.retry_at,
                        time.now_ms(),
                    ),
                    None => panic!("startup did not settle the retained intents: no walk report"),
                });
            assert!(held_blob.is_none(), "startup reported the forced deferral");
            assert!(matches!(disk.get(&first), Err(BlobError::NotFound(_))));
            assert!(matches!(disk.get(&second), Err(BlobError::NotFound(_))));
            assert_eq!(
                due.load()
                    .await
                    .expect("read the stored deadline after replay")[&DueJob::SweepBlobs],
                saved
            );
            drop((engine, due));
            stop(runtime).await;
        });
    }

    /// Attention snapshot reads that are still running when the time limit of
    /// their sample has dropped the waiter (R83, R139).
    mod timed_out_sample {
        use super::*;
        use crate::attention::waiting::SAMPLE_LIMIT;
        use orch_core::{
            RunUsage,
            store::{
                Page, Record,
                attention::{AttentionCursor, AttentionPage, AttentionRead},
                events::{EventGap, EventRead, SequencedEvent},
                expiry::{ExpiryJob, ExpiryRead},
                finish::{FinishRead, ProjectTotals, RunResult},
                intents::{Intent, IntentRead},
                leases::{
                    Lease, LeaseRead,
                    restart::{PeerDiscovery, PeerReservationRecord},
                },
                outbound::OutboundIdentityMatch,
                retries::{
                    Retry, RetryCursor, RetryPage, RetryRead,
                    stream::{self, RetryTextPage, RetryTextRead, RetryTextSink},
                },
            },
        };

        /// Older than the attention retention at `T0`, so expiry deletes it.
        const LONG_RESOLVED: i64 = T0 - 100 * 24 * 60 * 60 * 1_000;
        const EVALUATION_DUE: i64 = T0 - 100;
        const EXPIRY_DUE: i64 = T0 - 50;

        /// The real storage, whose snapshots wait at `gate` before they list
        /// the agents. Only the dispatch sample lists them, inside its time
        /// limit.
        struct HeldRoster {
            real: Arc<dyn Storage>,
            gate: Arc<Gate>,
            /// Whether each listing that passed the gate then succeeded.
            answered: Arc<Mutex<Vec<bool>>>,
        }

        #[async_trait]
        impl Storage for HeldRoster {
            async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
                Ok(Box::new(HeldRosterSnapshot {
                    real: self.real.read(caller).await?,
                    gate: self.gate.clone(),
                    answered: self.answered.clone(),
                }))
            }

            async fn write(
                &self,
                caller: Caller,
                lane: Lane,
                work: WriteWork,
            ) -> store::Result<()> {
                self.real.write(caller, lane, work).await
            }

            async fn write_daemon_owned(
                &self,
                caller: Caller,
                lane: Lane,
                work: WriteWork,
                evidence: Arc<dyn CommitEvidence>,
            ) -> store::Result<()> {
                self.real
                    .write_daemon_owned(caller, lane, work, evidence)
                    .await
            }
        }

        struct HeldRosterSnapshot {
            real: Box<dyn ReadSnapshot>,
            gate: Arc<Gate>,
            answered: Arc<Mutex<Vec<bool>>>,
        }

        #[async_trait]
        impl ReadSnapshot for HeldRosterSnapshot {
            fn caller(&self) -> &Caller {
                self.real.caller()
            }

            async fn get(&self, kind: EntityKind, id: &str) -> store::Result<Option<Record>> {
                self.real.get(kind, id).await
            }

            async fn list(
                &self,
                filter: &Filter,
                page: &PageRequest,
            ) -> store::Result<Page<Record>> {
                if !matches!(filter, Filter::Agents) {
                    return self.real.list(filter, page).await;
                }
                self.gate.pass().await;
                let answer = self.real.list(filter, page).await;
                self.answered
                    .lock()
                    .expect("the answers are not poisoned")
                    .push(answer.is_ok());
                answer
            }

            async fn outbound_identity(
                &self,
                message: &Message,
            ) -> store::Result<OutboundIdentityMatch> {
                self.real.outbound_identity(message).await
            }
        }

        #[async_trait]
        impl AttentionRead for HeldRosterSnapshot {
            async fn read_attention(&self, id: u64) -> store::Result<Option<Attention>> {
                self.real.read_attention(id).await
            }

            async fn read_attention_page(
                &self,
                filter: AttentionFilter,
                after: Option<&AttentionCursor>,
                limit: usize,
            ) -> store::Result<AttentionPage> {
                self.real.read_attention_page(filter, after, limit).await
            }
        }

        #[async_trait]
        impl LeaseRead for HeldRosterSnapshot {
            async fn read_lease(&self, task: &str) -> store::Result<Option<Lease>> {
                self.real.read_lease(task).await
            }

            async fn read_agent_lease(&self, agent: &str) -> store::Result<Option<Lease>> {
                self.real.read_agent_lease(agent).await
            }

            async fn read_leases(&self) -> store::Result<Vec<Lease>> {
                self.real.read_leases().await
            }

            async fn read_lease_page(
                &self,
                after: Option<&str>,
                limit: usize,
            ) -> store::Result<Vec<Lease>> {
                self.real.read_lease_page(after, limit).await
            }

            async fn read_peer_reservation(
                &self,
                alias: &str,
                execution_key: &str,
            ) -> store::Result<Option<PeerReservationRecord>> {
                self.real.read_peer_reservation(alias, execution_key).await
            }

            async fn read_peer_discovery(&self) -> store::Result<Vec<PeerDiscovery>> {
                self.real.read_peer_discovery().await
            }
        }

        #[async_trait]
        impl RetryRead for HeldRosterSnapshot {
            async fn read_retry(&self, task: &str) -> store::Result<Option<Retry>> {
                self.real.read_retry(task).await
            }

            async fn read_due_retries(
                &self,
                now_ms: i64,
                limit: usize,
            ) -> store::Result<Vec<Retry>> {
                self.real.read_due_retries(now_ms, limit).await
            }

            async fn read_retries(
                &self,
                after: Option<&RetryCursor>,
                limit: usize,
            ) -> store::Result<RetryPage> {
                self.real.read_retries(after, limit).await
            }
        }

        #[async_trait]
        impl RetryTextRead for HeldRosterSnapshot {
            async fn read_retry_text(
                &self,
                after: Option<&RetryCursor>,
                limit: usize,
                sink: Box<dyn RetryTextSink>,
                cancellation: CancellationToken,
            ) -> stream::Result<RetryTextPage> {
                self.real
                    .read_retry_text(after, limit, sink, cancellation)
                    .await
            }
        }

        #[async_trait]
        impl FinishRead for HeldRosterSnapshot {
            async fn read_run_usage(&self, run: &str) -> store::Result<Option<RunUsage>> {
                self.real.read_run_usage(run).await
            }

            async fn read_run_result(&self, run: &str) -> store::Result<Option<RunResult>> {
                self.real.read_run_result(run).await
            }

            async fn read_totals(&self) -> store::Result<ProjectTotals> {
                self.real.read_totals().await
            }
        }

        #[async_trait]
        impl EventRead for HeldRosterSnapshot {
            async fn read_events(
                &self,
                run: &str,
                after_seq: u64,
                limit: usize,
            ) -> store::Result<Vec<SequencedEvent>> {
                self.real.read_events(run, after_seq, limit).await
            }

            async fn read_events_tail(
                &self,
                run: &str,
                count: usize,
            ) -> store::Result<Vec<SequencedEvent>> {
                self.real.read_events_tail(run, count).await
            }

            async fn read_event_gaps(&self, run: &str) -> store::Result<Vec<EventGap>> {
                self.real.read_event_gaps(run).await
            }
        }

        #[async_trait]
        impl ExpiryRead for HeldRosterSnapshot {
            async fn read_expiry_job(&self) -> store::Result<Option<ExpiryJob>> {
                self.real.read_expiry_job().await
            }
        }

        #[async_trait]
        impl IntentRead for HeldRosterSnapshot {
            async fn read_intent(&self, id: u64) -> store::Result<Option<Intent>> {
                self.real.read_intent(id).await
            }

            async fn read_pending_intents(
                &self,
                after: u64,
                limit: usize,
            ) -> store::Result<Vec<Intent>> {
                self.real.read_pending_intents(after, limit).await
            }
        }

        /// Bounds a wait for something a fixture must see, so that a missing one
        /// is named here. [`Held::outlive_the_sample`] has used part of the
        /// runtime's own limit by then.
        const UNSEEN: Duration = Duration::from_secs(5);

        async fn seen<T>(what: &str, event: impl Future<Output = T>) -> T {
            tokio::time::timeout(UNSEEN, event)
                .await
                .unwrap_or_else(|_| panic!("never: {what}"))
        }

        /// A started timer whose first dispatch sample is held in a read of its
        /// snapshot.
        struct Held {
            gate: Arc<Gate>,
            answered: Arc<Mutex<Vec<bool>>>,
            disk: Arc<Disk>,
            observed: Arc<Observed>,
        }

        impl Held {
            fn answered(&self) -> Vec<bool> {
                self.answered
                    .lock()
                    .expect("the answers are not poisoned")
                    .clone()
            }

            /// Wait for the held read, then move Tokio's time, which times the
            /// sample, past the sample's limit, and wait until the sample's
            /// waiter has returned at it. The manual clocks stay.
            async fn outlive_the_sample(&self) {
                self.gate.entered.notified().await;
                tokio::time::pause();
                tokio::time::advance(SAMPLE_LIMIT + Duration::from_millis(1)).await;
                tokio::time::resume();
                seen("the sample's timeout", self.observed.timed_out.notified()).await;
            }
        }

        /// Make the evaluation the first ordinary job due and attention expiry,
        /// with one item to delete, the next one. Then start the timer. None of
        /// it has run when this returns.
        async fn start_held(engine: &Inactive, time: &Arc<Manual>) -> Held {
            engine
                .storage
                .transaction(caller(), Lane::Maintenance, |unit| {
                    let item = unit.open_attention(
                        &AttentionFacts::DispatchOffWithWork {
                            waiting_tasks: 1,
                            oldest_waiting_at: 0,
                        },
                        LONG_RESOLVED,
                    )?;
                    unit.resolve_attention(
                        item.id,
                        item.revision,
                        ResolutionReason::DispatchEnabled,
                        LONG_RESOLVED,
                    )?;
                    Ok(())
                })
                .await
                .expect("an old resolved item");
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            due.save(DueJob::EvaluateAttention, EVALUATION_DUE)
                .await
                .expect("a saved evaluation time");
            due.save(DueJob::ExpireAttention, EXPIRY_DUE)
                .await
                .expect("a saved expiry time");

            let gate = Arc::new(Gate::default());
            let answered = Arc::new(Mutex::new(Vec::new()));
            let disk: Arc<Disk> = Arc::default();
            let (saved, _, mut ports) = real_ports(engine).await;
            ports.storage = Arc::new(HeldRoster {
                real: ports.storage,
                gate: gate.clone(),
                answered: answered.clone(),
            });
            engine
                .start_timers_over(saved, ports, senses(disk.clone(), time.clone()))
                .await
                .expect("a started timer");
            Held {
                gate,
                answered,
                disk,
                observed: engine.timers.observed.clone(),
            }
        }

        /// The stored due times of the jobs that share one slot: every job but
        /// the checkpoint.
        async fn ordinary_dues(engine: &Inactive) -> BTreeMap<DueJob, i64> {
            let due = engine
                .storage
                .due_times(caller())
                .expect("the due times of an owner");
            let mut saved = due.load().await.expect("the saved due times");
            saved.remove(&DueJob::CheckpointWal);
            saved
        }

        /// What a pass that did not wait for the held read would change.
        #[derive(Debug, PartialEq)]
        struct Progress {
            /// Dispatch samples that reached the agent listing.
            samples: usize,
            /// Two for each evaluation.
            measurements: usize,
            dues: BTreeMap<DueJob, i64>,
            resolved_items: usize,
        }

        async fn progress(engine: &Inactive, held: &Held) -> Progress {
            Progress {
                samples: held.gate.entries(),
                measurements: held.disk.asked().len(),
                dues: ordinary_dues(engine).await,
                resolved_items: attention(&engine.storage, &caller().project).await.len(),
            }
        }

        fn nothing_past_the_first_sample() -> Progress {
            Progress {
                samples: 1,
                measurements: 2,
                dues: BTreeMap::from([
                    (DueJob::EvaluateAttention, EVALUATION_DUE),
                    (DueJob::ExpireAttention, EXPIRY_DUE),
                ]),
                resolved_items: 1,
            }
        }

        #[test]
        fn a_timed_out_attention_read_holds_back_the_next_evaluation_expiry_and_due_times() {
            with_stop_test_runtime(|| async {
                let root = fixture_root();
                let time = Arc::new(Manual::default());
                let runtime = open_at(root.path(), time.clone()).await;
                let engine = runtime.inner.clone();
                let held = start_held(&engine, &time).await;

                held.outlive_the_sample().await;
                // The failed evaluation has returned and its pass has not.
                seen(
                    "the ordinary pass's wait for the held read",
                    held.observed.ordinary_pending.notified(),
                )
                .await;
                // A failed pass is tried again after one tick of the driver.
                two_ticks().await;
                assert_eq!(
                    progress(&engine, &held).await,
                    nothing_past_the_first_sample()
                );

                held.gate.open();
                until("the next evaluation", async || {
                    ordinary_dues(&engine).await.get(&DueJob::EvaluateAttention)
                        == Some(&(T0 + 30_000))
                })
                .await;
                // The clocks did not move, so the second evaluation shows that
                // the first one failed on its sample's limit.
                let after = progress(&engine, &held).await;
                assert_eq!(
                    (after.samples, after.measurements, after.resolved_items),
                    (2, 4, 0)
                );
                assert_eq!(
                    after.dues.get(&DueJob::ExpireAttention),
                    Some(&(T0 + 24 * 60 * 60 * 1_000))
                );
                assert_eq!(held.answered(), [true, true]);
                drop(engine);
                stop(runtime).await;
            });
        }

        #[test]
        fn a_timed_out_attention_read_leaves_the_checkpoint_and_lease_expiry_running() {
            with_stop_test_runtime(|| async {
                let root = fixture_root();
                let time = Arc::new(Manual::default());
                let runtime = open_at(root.path(), time.clone()).await;
                let engine = runtime.inner.clone();
                let held = start_held(&engine, &time).await;
                held.outlive_the_sample().await;

                let due = engine
                    .storage
                    .due_times(caller())
                    .expect("the due times of an owner");
                let wal_due = async || {
                    due.load()
                        .await
                        .expect("the saved due times")
                        .get(&DueJob::CheckpointWal)
                        .copied()
                };
                let lease_due = async || {
                    let view = engine
                        .storage
                        .read(caller())
                        .await
                        .expect("a read snapshot");
                    let job = view.read_expiry_job().await.expect("the expiry job");
                    job.and_then(|job| job.due_at)
                };
                seen(
                    "the first checkpoint",
                    until("the first checkpoint", async || {
                        wal_due().await == at(300_000)
                    }),
                )
                .await;
                seen(
                    "the first lease pass",
                    until("the first lease pass", async || lease_due().await.is_some()),
                )
                .await;
                let first_lease = lease_due().await;

                // Both come due again while the read is still held.
                time.advance_to(300_000);
                seen(
                    "the next checkpoint",
                    until("the next checkpoint", async || {
                        wal_due().await == at(600_000)
                    }),
                )
                .await;
                seen(
                    "the next lease pass",
                    until("the next lease pass", async || {
                        lease_due().await > first_lease
                    }),
                )
                .await;
                assert_eq!(held.answered(), Vec::<bool>::new(), "the read was held");

                held.gate.open();
                drop((engine, due));
                stop(runtime).await;
            });
        }

        #[test]
        fn a_stop_waits_for_an_attention_read_that_outlived_its_sample() {
            with_stop_test_runtime(|| async {
                let root = fixture_root();
                let time = Arc::new(Manual::default());
                let runtime = open_at(root.path(), time.clone()).await;
                let engine = runtime.inner.clone();
                let held = start_held(&engine, &time).await;
                held.outlive_the_sample().await;

                // The dispatch timeout can arrive before the parallel disk probes
                // record their measurements, and Stop retires those probes.
                until("both disk measurements before Stop", async || {
                    held.disk.asked().len() >= 2
                })
                .await;

                engine.timers.close();
                {
                    let mut settled = pin!(engine.timers.settled());
                    // The driver's last wait must be seen pending, and first: a
                    // settlement that ends before it loses.
                    tokio::select! {
                        biased;
                        () = &mut settled => panic!("settled while the timed-out read is held"),
                        () = seen(
                            "the Stop wait for the held read",
                            held.observed.stop_pending.notified(),
                        ) => {}
                    }
                    assert_eq!(held.answered(), Vec::<bool>::new());
                    held.gate.open();
                    settled.await;
                }
                // The read ran to its end against storage that was still open.
                assert_eq!(held.answered(), [true]);
                assert_eq!(
                    progress(&engine, &held).await,
                    nothing_past_the_first_sample()
                );
                drop(engine);
                Box::pin(runtime.shutdown()).await;
            });
        }
    }
}

/// Passes of the scanning row expiry jobs over a real database. They are here
/// because only assembly may name the concrete storage.
#[cfg(test)]
mod row_expiry_passes {
    use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

    use orch_core::{
        clock::epoch_ms_from_iso,
        storage::ContextEntry,
        store::{Entity, Filter, PageRequest, Principal, Sort, StorageExt},
    };
    use orch_domain::{Message, MessageChannel, MessageStatus};
    use orch_infra::{data_dir::DataDir, sqlite::StorageOptions};
    use sha2::{Digest, Sha256};
    use tempfile::TempDir;

    use super::*;
    use crate::container::assembly::tests::{fixture_root, holder};
    use crate::maintenance::driver::{JobError, Jobs, Ran};
    use crate::maintenance::handlers::{Handlers, LeaseExpiry};

    const NOW: &str = "2026-01-02T01:00:00.000Z";
    const PERIOD: NonZeroU64 = NonZeroU64::new(10_000).expect("ten seconds is not zero");
    const JOBS: [Job; 2] = [Job::ExpireContext, Job::ExpireMessages];
    /// Expiry text that is earlier than `NOW` as text, and is no date.
    const EXPIRED: &str = "2000-not-a-date";
    const TARGET: &str = "invented-target";
    const OTHER: &str = "invented-other";

    /// Row expiry runs no lease pass.
    struct NoLeasePass;

    #[async_trait]
    impl LeaseExpiry for NoLeasePass {
        async fn pass(&self) -> std::result::Result<i64, JobError> {
            panic!("row expiry runs no lease pass");
        }
    }

    /// The one time that these passes see.
    struct Fixed;

    impl Clock for Fixed {
        fn now_ms(&self) -> i64 {
            epoch_ms_from_iso(NOW).expect("the fixed time is a date")
        }

        fn now_iso(&self) -> String {
            NOW.into()
        }
    }

    /// Forwards pages only, as a storage without the anchor read would.
    struct NoAnchor(Arc<SqliteStorage>);

    #[async_trait]
    impl RowExpiryStore for NoAnchor {
        async fn read_expiry_page(
            &self,
            caller: store::Caller,
            family: RowExpiryFamily,
            after: Option<&RowExpiryCursor>,
            limit: usize,
        ) -> store::Result<RowExpiryPage> {
            self.0.read_expiry_page(caller, family, after, limit).await
        }
    }

    fn period_later() -> Ran {
        Ran::Completed {
            next_due_at: Fixed.now_ms() + 10_000,
        }
    }

    /// What goes wrong with, or gets ahead of, the next write of a pass.
    enum Fault {
        /// The work runs and is rolled back.
        RollBack,
        /// The work commits and the caller is told that it failed.
        LoseReply,
        /// Another change commits first.
        Before(WriteWork),
    }

    struct Scripted {
        real: Arc<SqliteStorage>,
        read_fails: AtomicBool,
        anchor_fails: AtomicBool,
        anchors: AtomicUsize,
        write: Mutex<Option<Fault>>,
    }

    impl Scripted {
        fn fail_the_next_read(&self) {
            self.read_fails.store(true, Ordering::SeqCst);
        }

        fn on_the_next_write(&self, fault: Fault) {
            *self.write.lock().unwrap_or_else(PoisonError::into_inner) = Some(fault);
        }
    }

    #[async_trait]
    impl Storage for Scripted {
        async fn read(&self, caller: store::Caller) -> store::Result<Box<dyn ReadSnapshot>> {
            self.real.read(caller).await
        }

        async fn write(
            &self,
            caller: store::Caller,
            lane: Lane,
            work: WriteWork,
        ) -> store::Result<()> {
            let fault = self
                .write
                .lock()
                .unwrap_or_else(PoisonError::into_inner)
                .take();
            match fault {
                None => self.real.write(caller, lane, work).await,
                Some(Fault::RollBack) => {
                    let rolled_back: WriteWork = Box::new(move |unit| {
                        work(unit)?;
                        Err(orch_core::Error::other("injected after the deletes").into())
                    });
                    self.real.write(caller, lane, rolled_back).await
                }
                Some(Fault::LoseReply) => {
                    self.real.write(caller, lane, work).await?;
                    Err(orch_core::Error::other("injected lost reply").into())
                }
                Some(Fault::Before(change)) => {
                    self.real
                        .write(caller.clone(), Lane::Entities, change)
                        .await?;
                    self.real.write(caller, lane, work).await
                }
            }
        }

        async fn write_daemon_owned(
            &self,
            _: store::Caller,
            _: Lane,
            _: WriteWork,
            _: Arc<dyn CommitEvidence>,
        ) -> store::Result<()> {
            panic!("row expiry uses a single maintenance transaction");
        }
    }

    #[async_trait]
    impl RowExpiryStore for Scripted {
        async fn read_expiry_page(
            &self,
            caller: store::Caller,
            family: RowExpiryFamily,
            after: Option<&RowExpiryCursor>,
            limit: usize,
        ) -> store::Result<RowExpiryPage> {
            if self.read_fails.swap(false, Ordering::SeqCst) {
                return Err(orch_core::Error::other("injected read failure").into());
            }
            self.real
                .read_expiry_page(caller, family, after, limit)
                .await
        }

        async fn read_expiry_anchor(
            &self,
            caller: store::Caller,
            family: RowExpiryFamily,
        ) -> store::Result<Option<RowExpiryCursor>> {
            if self.anchor_fails.swap(false, Ordering::SeqCst) {
                return Err(orch_core::Error::other("injected anchor failure").into());
            }
            self.anchors.fetch_add(1, Ordering::SeqCst);
            self.real.read_expiry_anchor(caller, family).await
        }
    }

    fn caller(project: &str) -> store::Caller {
        store::Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        }
    }

    /// Two invented projects in a data directory made for one test.
    struct Store {
        sql: Arc<SqliteStorage>,
        scripted: Arc<Scripted>,
        handlers: Handlers,
        // Dropped last, after what holds its files open.
        _root: TempDir,
    }

    impl Store {
        fn new() -> Self {
            let root = fixture_root();
            let data = DataDir::acquire(&root.path().join("data"), &holder())
                .expect("a new data directory");
            let sql = Arc::new(
                SqliteStorage::open(Arc::new(data), StorageOptions::default())
                    .expect("new storage"),
            );
            let scripted = Arc::new(Scripted {
                real: sql.clone(),
                read_fails: AtomicBool::new(false),
                anchor_fails: AtomicBool::new(false),
                anchors: AtomicUsize::new(0),
                write: Mutex::default(),
            });
            let clock: Arc<dyn Clock> = Arc::new(Fixed);
            let wal = WalCheckpoint::new(
                sql.clone(),
                caller(TARGET),
                clock.clone(),
                CancellationToken::new(),
                0,
            );
            let due = sql
                .due_times(caller(TARGET))
                .expect("the due times of an owner");
            let timers = Timers::new(clock.clone());
            let mut handlers = super::super::retention::handlers(
                sql.clone(),
                caller(TARGET),
                clock,
                timers.event_pruner(sql.clone()),
                Arc::new(NoLeasePass),
                wal,
                Arc::new(SqliteDueTimes(due)),
            );
            handlers.storage = scripted.clone();
            Self {
                sql,
                scripted,
                handlers,
                _root: root,
            }
        }

        /// The jobs as a timer holds them: built once and kept.
        fn jobs(&self) -> impl Jobs + '_ {
            WithRowExpiry {
                jobs: &self.handlers,
                handlers: &self.handlers,
                context_period: PERIOD,
                message_period: PERIOD,
            }
            .scanning(&*self.scripted)
        }

        async fn create(&self, project: &str, rows: Vec<Entity>) {
            self.sql
                .transaction(caller(project), Lane::Entities, move |unit| {
                    for row in rows {
                        unit.create(row)?;
                    }
                    Ok(())
                })
                .await
                .expect("the invented rows are stored");
        }

        async fn delete(&self, job: Job, id: &str) {
            let kind = filter(job).kind();
            let id = id.to_owned();
            self.sql
                .transaction(caller(TARGET), Lane::Entities, move |unit| {
                    let row = unit.get(kind, &id)?.expect("the row to delete");
                    unit.delete(kind, &id, row.revision)
                })
                .await
                .expect("the invented row is deleted");
        }

        /// Replace a row of the target project with one that is due.
        async fn make_due(&self, job: Job, id: &str) {
            self.delete(job, id).await;
            self.create(TARGET, vec![row(job, id, Some(EXPIRED), None)])
                .await;
        }

        async fn ids(&self, project: &str, job: Job) -> Vec<String> {
            let view = self.sql.read(caller(project)).await.expect("a snapshot");
            let request = PageRequest {
                limit: 1_000,
                sort: Sort::Id,
                ..PageRequest::default()
            };
            let page = view
                .list(&filter(job), &request)
                .await
                .expect("a page of rows");
            page.items
                .into_iter()
                .map(|row| row.entity.id().to_owned())
                .collect()
        }

        /// Which of `ids` the target project still holds.
        async fn kept<'i>(&self, job: Job, ids: &[&'i str]) -> Vec<&'i str> {
            let stored = self.ids(TARGET, job).await;
            ids.iter()
                .copied()
                .filter(|id| stored.iter().any(|kept| kept == id))
                .collect()
        }
    }

    fn filter(job: Job) -> Filter {
        match job {
            Job::ExpireContext => Filter::Context { live_at: None },
            _ => Filter::Messages {
                recipient: None,
                participant: None,
            },
        }
    }

    fn row(job: Job, id: &str, expiry: Option<&str>, delivered: Option<&str>) -> Entity {
        match job {
            Job::ExpireContext => Entity::Context(ContextEntry {
                key: id.into(),
                value: "synthetic".into(),
                created_at: NOW.into(),
                updated_at: NOW.into(),
                ttl_ms: None,
                expires_at: expiry.map(Into::into),
            }),
            _ => Entity::Message(Box::new(Message {
                id: id.into(),
                channel: MessageChannel::Direct,
                from_agent_id: "sender".into(),
                to_agent_id: Some("receiver".into()),
                subject: "synthetic".into(),
                body: "synthetic".into(),
                created_at: NOW.into(),
                expires_at: expiry.map(Into::into),
                status: MessageStatus::Pending,
                delivered_at: delivered.map(Into::into),
                team_id: None,
                reply_to: None,
            })),
        }
    }

    /// Rows `r000` onwards, in the order that the scan reads them, of which
    /// those numbered in `expired` are due for removal.
    fn numbered(job: Job, count: usize, expired: &[usize]) -> Vec<Entity> {
        (0..count)
            .map(|n| {
                let expiry = expired.contains(&n).then_some(EXPIRED);
                row(job, &format!("r{n:03}"), expiry, None)
            })
            .collect()
    }

    async fn pass(jobs: &impl Jobs, job: Job) -> Ran {
        jobs.run(job).await.expect("a completed pass")
    }

    #[tokio::test]
    async fn a_round_reads_a_page_a_pass_and_reads_its_end_once() {
        for job in JOBS {
            let store = Store::new();
            store.create(TARGET, numbered(job, 250, &[150, 249])).await;
            let foreign = ["r000", "r150", "z999"].map(|id| row(job, id, Some(EXPIRED), None));
            store.create(OTHER, foreign.to_vec()).await;
            let jobs = store.jobs();
            let watched = ["a000", "r150", "r249"];

            // A page with nothing to remove still moves the round on.
            assert_eq!(pass(&jobs, job).await, Ran::Continue, "{job:?}");
            assert_eq!(store.kept(job, &watched).await, ["r150", "r249"], "{job:?}");

            // The last row read goes away, and a due one appears before it.
            store.delete(job, "r099").await;
            store
                .create(TARGET, vec![row(job, "a000", Some(EXPIRED), None)])
                .await;
            assert_eq!(pass(&jobs, job).await, Ran::Continue);
            assert_eq!(store.kept(job, &watched).await, ["a000", "r249"], "{job:?}");

            // A short page ends the round.
            store.delete(job, "r199").await;
            assert_eq!(pass(&jobs, job).await, period_later());
            assert_eq!(store.kept(job, &watched).await, ["a000"], "{job:?}");
            assert_eq!(store.scripted.anchors.load(Ordering::SeqCst), 1);

            // The next one starts from the first row again.
            assert_eq!(pass(&jobs, job).await, Ran::Continue);
            assert!(store.kept(job, &watched).await.is_empty(), "{job:?}");
            assert_eq!(store.scripted.anchors.load(Ordering::SeqCst), 2);
            assert_eq!(store.ids(TARGET, job).await.len(), 246, "{job:?}");
            assert_eq!(store.ids(OTHER, job).await, ["r000", "r150", "z999"]);
        }
    }

    #[tokio::test]
    async fn rows_added_behind_a_round_in_every_step_do_not_keep_it_open() {
        for job in JOBS {
            let store = Store::new();
            store.create(TARGET, numbered(job, 250, &[])).await;
            let jobs = store.jobs();
            // A full page and more of due rows behind the last one, each step.
            let grow = async |step: usize| {
                let rows = (0..100)
                    .map(|n| row(job, &format!("s{step}{n:03}"), Some(EXPIRED), None))
                    .collect();
                store.create(TARGET, rows).await;
            };

            assert_eq!(pass(&jobs, job).await, Ran::Continue, "{job:?}");
            // An early row expires once the walk is past it.
            store.make_due(job, "r000").await;
            grow(1).await;
            assert_eq!(pass(&jobs, job).await, Ran::Continue, "{job:?}");
            grow(2).await;
            // This page is full, and half of it is behind the end.
            assert_eq!(pass(&jobs, job).await, period_later(), "{job:?}");
            assert_eq!(store.ids(TARGET, job).await.len(), 450, "{job:?}");

            assert_eq!(pass(&jobs, job).await, Ran::Continue);
            assert!(store.kept(job, &["r000"]).await.is_empty(), "{job:?}");
        }
    }

    #[tokio::test]
    async fn a_round_ends_at_its_place_when_the_row_there_is_gone() {
        for job in JOBS {
            let store = Store::new();
            store.create(TARGET, numbered(job, 150, &[])).await;
            let jobs = store.jobs();
            assert_eq!(pass(&jobs, job).await, Ran::Continue, "{job:?}");

            store.delete(job, "r149").await;
            store
                .create(TARGET, vec![row(job, "r150", Some(EXPIRED), None)])
                .await;
            // A short page that reaches past the end.
            assert_eq!(pass(&jobs, job).await, period_later(), "{job:?}");
            assert_eq!(store.kept(job, &["r150"]).await, ["r150"], "{job:?}");
        }
    }

    /// Ids over 64 KiB are walked behind all others, in the order of their
    /// digests, which is not the order of the ids.
    #[tokio::test]
    async fn a_round_ends_in_the_order_of_the_walk_for_long_ids_too() {
        let long = |n: usize| format!("a{n}{}", "x".repeat(65_536));
        let digest = |id: &str| format!("{:x}", Sha256::digest(id.as_bytes()));
        let mut ids: Vec<String> = (0..8).map(long).collect();
        ids.sort_by_key(|id| digest(id));
        for job in JOBS {
            // The end is a long id: the one added behind it has a later digest.
            let store = Store::new();
            store.create(TARGET, numbered(job, 99, &[])).await;
            let rows = [&ids[1], &ids[2]].map(|id| row(job, id, Some(EXPIRED), None));
            store.create(TARGET, rows.to_vec()).await;
            let jobs = store.jobs();
            assert_eq!(pass(&jobs, job).await, Ran::Continue, "{job:?}");
            let added = [&ids[0], &ids[3]].map(|id| row(job, id, Some(EXPIRED), None));
            store.create(TARGET, added.to_vec()).await;
            assert_eq!(pass(&jobs, job).await, period_later(), "{job:?}");
            let left = store.ids(TARGET, job).await;
            assert_eq!(left.len(), 101, "{job:?}");
            assert!(left.contains(&ids[0]) && left.contains(&ids[3]), "{job:?}");
            assert!(!left.contains(&ids[1]) && !left.contains(&ids[2]));

            // The end is a short id: every long one is behind it.
            let store = Store::new();
            store.create(TARGET, numbered(job, 150, &[])).await;
            let jobs = store.jobs();
            assert_eq!(pass(&jobs, job).await, Ran::Continue, "{job:?}");
            store
                .create(TARGET, vec![row(job, &ids[0], Some(EXPIRED), None)])
                .await;
            assert_eq!(pass(&jobs, job).await, period_later(), "{job:?}");
            assert_eq!(store.ids(TARGET, job).await.len(), 151, "{job:?}");
        }
    }

    #[tokio::test]
    async fn an_empty_family_ends_its_round_and_an_unread_end_is_an_error() {
        for job in JOBS {
            let store = Store::new();
            store
                .create(OTHER, vec![row(job, "r000", Some(EXPIRED), None)])
                .await;
            let scans = Arc::new(AtomicUsize::new(0));
            let seen = scans.clone();
            store.sql.observe_expiry_pages(move |_| {
                seen.fetch_add(1, Ordering::SeqCst);
            });
            assert_eq!(pass(&store.jobs(), job).await, period_later(), "{job:?}");
            assert_eq!(scans.load(Ordering::SeqCst), 0, "{job:?}");
            assert_eq!(store.ids(OTHER, job).await, ["r000"]);

            store
                .create(TARGET, vec![row(job, "r000", Some(EXPIRED), None)])
                .await;
            let pages = NoAnchor(store.sql.clone());
            let jobs = WithRowExpiry {
                jobs: &store.handlers,
                handlers: &store.handlers,
                context_period: PERIOD,
                message_period: PERIOD,
            }
            .scanning(&pages);
            jobs.run(job).await.expect_err("no anchor read");
            assert_eq!(scans.load(Ordering::SeqCst), 0, "{job:?}");
            assert_eq!(store.ids(TARGET, job).await, ["r000"]);
        }
    }

    #[tokio::test]
    async fn a_failed_read_or_write_is_tried_again_from_the_same_page() {
        for job in JOBS {
            let store = Store::new();
            store.create(TARGET, numbered(job, 150, &[10, 110])).await;
            let jobs = store.jobs();
            let watched = ["r010", "r110"];

            // An end that was not read is not an empty family.
            store.scripted.anchor_fails.store(true, Ordering::SeqCst);
            jobs.run(job).await.expect_err("a failed anchor read");
            assert_eq!(store.ids(TARGET, job).await.len(), 150, "{job:?}");

            store.scripted.on_the_next_write(Fault::RollBack);
            jobs.run(job).await.expect_err("a rolled back write");
            assert_eq!(store.ids(TARGET, job).await.len(), 150, "{job:?}");
            assert_eq!(pass(&jobs, job).await, Ran::Continue);
            assert_eq!(store.kept(job, &watched).await, ["r110"], "{job:?}");

            // Now on the second page. The round keeps the end it has read.
            store.scripted.fail_the_next_read();
            jobs.run(job).await.expect_err("a failed read");
            store
                .create(TARGET, vec![row(job, "r900", Some(EXPIRED), None)])
                .await;
            assert_eq!(pass(&jobs, job).await, period_later());
            assert!(store.kept(job, &watched).await.is_empty(), "{job:?}");
            assert_eq!(store.kept(job, &["r900"]).await, ["r900"], "{job:?}");
            assert_eq!(store.scripted.anchors.load(Ordering::SeqCst), 1);

            // A new round. The write commits, its reply is lost, and the same
            // page is read once more.
            store.make_due(job, "r020").await;
            store.scripted.on_the_next_write(Fault::LoseReply);
            jobs.run(job).await.expect_err("an unconfirmed write");
            assert!(store.kept(job, &["r020"]).await.is_empty(), "{job:?}");
            store.make_due(job, "r005").await;
            assert_eq!(pass(&jobs, job).await, Ran::Continue);
            assert!(store.kept(job, &["r005"]).await.is_empty(), "{job:?}");
        }
    }

    #[tokio::test]
    async fn a_renewed_or_recreated_row_is_kept_and_met_again_in_the_next_round() {
        for job in JOBS {
            let store = Store::new();
            store
                .create(TARGET, numbered(job, 150, &[1, 2, 3, 110]))
                .await;
            let jobs = store.jobs();
            let watched = ["r001", "r002", "r003", "r110"];
            let kind = filter(job).kind();
            store
                .scripted
                .on_the_next_write(Fault::Before(Box::new(move |unit| {
                    let renewed = unit.get(kind, "r001")?.expect("the row to renew");
                    unit.update(row(job, "r001", None, None), renewed.revision)?;
                    let old = unit.get(kind, "r002")?.expect("the row to recreate");
                    unit.delete(kind, "r002", old.revision)?;
                    let new = unit.create(row(job, "r002", Some(EXPIRED), None))?;
                    assert_eq!(new.revision, old.revision);
                    assert_ne!(new.position, old.position);
                    Ok(())
                })));

            assert_eq!(pass(&jobs, job).await, Ran::Continue, "{job:?}");
            assert_eq!(store.kept(job, &watched).await, ["r001", "r002", "r110"]);
            assert_eq!(pass(&jobs, job).await, period_later());
            assert_eq!(store.kept(job, &watched).await, ["r001", "r002"]);
            assert_eq!(pass(&jobs, job).await, Ran::Continue);
            assert_eq!(store.kept(job, &watched).await, ["r001"], "{job:?}");
        }
    }

    #[tokio::test]
    async fn a_round_is_due_again_only_when_it_ends() {
        for job in JOBS {
            let store = Store::new();
            let all: Vec<usize> = (0..101).collect();
            store.create(TARGET, numbered(job, 101, &all)).await;
            let jobs = store.jobs();
            assert_eq!(pass(&jobs, job).await, Ran::Continue, "{job:?}");
            assert_eq!(store.ids(TARGET, job).await, ["r100"]);
            assert_eq!(pass(&jobs, job).await, period_later());
            assert!(store.ids(TARGET, job).await.is_empty(), "{job:?}");

            // Exactly two pages: the second ends at the end of the round.
            let store = Store::new();
            store.create(TARGET, numbered(job, 200, &[])).await;
            let jobs = store.jobs();
            assert_eq!(pass(&jobs, job).await, Ran::Continue, "{job:?}");
            assert_eq!(pass(&jobs, job).await, period_later(), "{job:?}");
        }
    }

    /// Text is compared as text, and a delivery time is read by 1.0's
    /// fixed-position parser, which ignores an offset.
    #[tokio::test]
    async fn a_scanned_pass_keeps_the_stored_text_comparisons() {
        for job in JOBS {
            let store = Store::new();
            let mut rows = vec![
                row(job, "expired", Some(EXPIRED), None),
                row(job, "equal", Some(NOW), None),
                row(job, "future", Some("2026-01-02T01:00:00.001Z"), None),
                row(job, "no-expiry", None, None),
            ];
            let mut kept = vec!["equal", "future", "no-expiry"];
            if job == Job::ExpireMessages {
                rows.extend([
                    row(job, "old", None, Some("2026-01-01T23:59:59.999Z")),
                    row(job, "at-cutoff", None, Some("2026-01-02T00:00:00.000Z")),
                    row(job, "offset", None, Some("2026-01-02T00:00:00+01:00")),
                    row(job, "bare-date", None, Some("2020-01-01")),
                ]);
                kept.extend(["at-cutoff", "bare-date", "offset"]);
                kept.sort();
            }
            store.create(TARGET, rows).await;
            assert_eq!(pass(&store.jobs(), job).await, period_later());
            assert_eq!(store.ids(TARGET, job).await, kept, "{job:?}");
        }
    }
}
