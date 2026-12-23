//! The four writes of a bound start that wait for a busy writer (#935): the
//! Running publication, the readback before the release, the pending mail
//! acknowledgment and the confirmation of a failed start. For each one the
//! writer is held past the admission deadline of its lane.

use super::*;
use crate::container::assembly::{CommitControl, CommitFault};
use crate::orchestrator::lifecycle_v2::assembly;
use std::sync::atomic::AtomicUsize;
use tokio::sync::Notify;

/// Longer than the admission deadline of either lane.
const HELD: std::time::Duration = std::time::Duration::from_millis(400);

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Site {
    Publication,
    Readback,
    Mail,
    Confirmation,
}
impl Site {
    /// The lane of the write, and which write on it: within one operation the
    /// publication is the first Claims write and the others are the first
    /// Entities write.
    fn lane(self) -> Lane {
        match self {
            Self::Publication => Lane::Claims,
            _ => Lane::Entities,
        }
    }
}

/// Holds the one writer just before the chosen write is submitted, so that
/// write has to wait in the queue.
struct Held {
    inner: Arc<dyn Storage>,
    lane: Lane,
    armed: AtomicBool,
    /// The chosen write is in the queue behind the held one.
    queued: Notify,
    release: std::sync::Mutex<Option<std::sync::mpsc::Sender<()>>>,
    /// Released by the held writer job itself, ahead of the waiting write.
    revoke: std::sync::Mutex<Option<orch_core::store::leases::Lease>>,
}
impl Held {
    fn new(inner: Arc<dyn Storage>, site: Site) -> Arc<Self> {
        Arc::new(Self {
            inner,
            lane: site.lane(),
            armed: AtomicBool::new(true),
            queued: Notify::new(),
            release: Default::default(),
            revoke: Default::default(),
        })
    }
    async fn hold(&self, lane: Lane) -> bool {
        if lane != self.lane || !self.armed.swap(false, Ordering::SeqCst) {
            return false;
        }
        let (entered, parked) = oneshot::channel();
        let (release, wait) = std::sync::mpsc::channel::<()>();
        let writer = self.inner.clone();
        let revoke = self.revoke.lock().unwrap().take();
        tokio::spawn(async move {
            writer
                .transaction(caller(), Lane::Claims, move |unit| {
                    let _ = entered.send(());
                    let _ = wait.recv();
                    if let Some(lease) = revoke {
                        unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                    }
                    Ok(())
                })
                .await
                .unwrap();
        });
        parked.await.unwrap();
        *self.release.lock().unwrap() = Some(release);
        true
    }
    /// Submit `write` behind the held writer, then announce it.
    async fn behind<T>(&self, held: bool, write: impl std::future::Future<Output = T> + Send) -> T {
        let mut write = std::pin::pin!(write);
        if held {
            assert!(futures::poll!(write.as_mut()).is_pending());
            self.queued.notify_one();
        }
        write.await
    }
    /// Keep the writer held past the deadline, run `during`, and let it go. An
    /// ordinary write submitted meanwhile is refused: this wait is one that a
    /// deadline would have ended.
    async fn pass_the_deadline(&self, during: impl FnOnce()) {
        self.queued.notified().await;
        let ordinary = self.inner.clone();
        let lane = self.lane;
        let ordinary =
            tokio::spawn(async move { ordinary.transaction(caller(), lane, |_| Ok(())).await });
        tokio::time::sleep(HELD).await;
        during();
        self.release
            .lock()
            .unwrap()
            .take()
            .unwrap()
            .send(())
            .unwrap();
        let refused = ordinary.await.unwrap();
        assert!(
            matches!(&refused, Err(StoreError::Backend(error)) if error.to_string() == "overloaded"),
            "{refused:?}"
        );
    }
}
#[async_trait::async_trait]
impl Storage for Held {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        let held = self.hold(lane).await;
        self.behind(held, self.inner.write(caller, lane, work))
            .await
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let held = self.hold(lane).await;
        self.behind(
            held,
            self.inner.write_daemon_owned(caller, lane, work, evidence),
        )
        .await
    }
}

struct Bound {
    f: Fixture,
    script: Script,
    authority: Arc<Authority>,
    prepared: start::PreparedStart,
    released: Arc<AtomicUsize>,
    aborted: Arc<AtomicUsize>,
    child: HeldChild,
}
async fn bound() -> Bound {
    // The held writer must refuse an ordinary write at its production deadline.
    bound_on(Fixture::with_production_admission("sqlite").await).await
}
async fn bound_on(f: Fixture) -> Bound {
    seed(&f).await;
    let script = Script::new(1_000);
    let authority = Arc::new(self::authority(&f, &script).await);
    let prepared = claimed(&f, &authority).await;
    let (released, aborted) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let child = HeldChild::new(Box::new(Probe {
        identity: own_identity(),
        released: released.clone(),
        aborted: aborted.clone(),
        gate: None,
        control: None,
        abort_gate: None,
    }));
    Bound {
        f,
        script,
        authority,
        prepared,
        released,
        aborted,
        child,
    }
}

async fn run_row(f: &Fixture) -> (Record, orch_domain::Run) {
    let row = f
        .storage
        .read(caller())
        .await
        .unwrap()
        .get(EntityKind::Run, "run_0000001")
        .await
        .unwrap()
        .unwrap();
    let Entity::Run(run) = row.entity.clone() else {
        panic!("run")
    };
    (row, *run)
}

/// What reaches the start while its write waits.
#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Meanwhile {
    Nothing,
    /// The elapsed guard latches.
    Stop,
    /// The run is cancelled, as a shutdown cancels it.
    Cancel,
    /// The claim is released by the writer just ahead of the waiting write.
    Revoke,
}

/// The publication and the readback of an owned start, with the writer held at
/// `site`.
async fn start_with_a_busy_writer(site: Site, meanwhile: Meanwhile) {
    let Bound {
        f,
        script,
        authority,
        prepared,
        released,
        aborted,
        child,
    } = bound().await;
    let before = prepared.run.revision;
    let storage = Held::new(f.storage.clone(), site);
    if meanwhile == Meanwhile::Revoke {
        *storage.revoke.lock().unwrap() = Some(prepared.lease.clone());
    }
    let fence = authority.fence(storage.clone());
    let cancellation = CancellationToken::new();
    let started = start::commit_held_start_mode(
        fence.as_ref(),
        caller(),
        prepared,
        child,
        Arc::new(Observing(own_identity())),
        publication(),
        cancellation.clone(),
        true,
    );
    let during = storage.pass_the_deadline(|| match meanwhile {
        Meanwhile::Stop => {
            script.set(Reading::at(900));
            assert!(authority.sample().is_err());
        }
        Meanwhile::Cancel => cancellation.cancel(),
        Meanwhile::Nothing | Meanwhile::Revoke => {}
    });
    let (started, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(started, during)
    })
    .await
    .expect("the owned start did not settle");
    let (row, run) = run_row(&f).await;
    let published = (
        orch_domain::RunStatus::Running,
        before.next().unwrap(),
        StartPhase::RunningConfirmed,
    );
    let unpublished = (
        orch_domain::RunStatus::Preparing,
        before,
        StartPhase::Preparing,
    );
    if meanwhile == Meanwhile::Nothing {
        let started = started.unwrap();
        assert_eq!(started.run, row);
        assert_eq!((run.status, row.revision), (published.0, published.1));
        assert_eq!(released.load(Ordering::SeqCst), 1);
        assert_eq!(aborted.load(Ordering::SeqCst), 0);
    } else {
        let Err(StartError::AfterClaim(failure)) = started else {
            panic!("the start was released despite {meanwhile:?}")
        };
        assert!(failure.cleanup.is_none());
        assert_eq!(released.load(Ordering::SeqCst), 0);
        assert_eq!(aborted.load(Ordering::SeqCst), 1);
        // A stop or a revocation refuses the waiting write and nothing before
        // it. A cancellation does not withdraw an admitted write: it lands,
        // and only the release is refused.
        let (status, revision, phase) = match (site, meanwhile) {
            (Site::Publication, Meanwhile::Stop | Meanwhile::Revoke) => unpublished,
            _ => published,
        };
        assert_eq!(failure.phase, phase);
        assert_eq!((run.status, row.revision), (status, revision));
        let cause = failure.cause.as_ref();
        if meanwhile == Meanwhile::Cancel {
            assert!(matches!(cause, StartError::Cancelled), "{cause:?}");
        } else {
            assert!(
                matches!(cause, StartError::Store(StoreError::StaleEpoch)),
                "{cause:?}"
            );
        }
    }
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_busy_writer_delays_the_running_publication_and_it_lands_once() {
    start_with_a_busy_writer(Site::Publication, Meanwhile::Nothing).await;
}

#[tokio::test]
async fn a_stop_refuses_a_running_publication_that_is_waiting_for_the_writer() {
    start_with_a_busy_writer(Site::Publication, Meanwhile::Stop).await;
}

#[tokio::test]
async fn a_busy_writer_delays_the_release_readback_and_the_child_is_released_once() {
    start_with_a_busy_writer(Site::Readback, Meanwhile::Nothing).await;
}

#[tokio::test]
async fn a_stop_refuses_a_release_readback_that_is_waiting_for_the_writer() {
    start_with_a_busy_writer(Site::Readback, Meanwhile::Stop).await;
}

/// A released unbound start and one message pending for its agent.
async fn started_with_mail(
    f: &Fixture,
    prepared: start::PreparedStart,
    child: HeldChild,
) -> (start::ReleasedStart, Record) {
    let started = start::commit_held_start(
        f.storage.as_ref(),
        caller(),
        prepared,
        child,
        Arc::new(Observing(own_identity())),
        publication(),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let agent = started.lease.agent.clone();
    f.storage
        .transaction(caller(), Lane::Entities, move |u| {
            u.create(Entity::Message(Box::new(orch_domain::Message {
                id: "msg_pending01".into(),
                channel: orch_domain::MessageChannel::Direct,
                from_agent_id: "lead".into(),
                to_agent_id: Some(agent),
                subject: "s".into(),
                body: "b".into(),
                created_at: "2026-01-01T00:00:00.000Z".into(),
                expires_at: None,
                status: orch_domain::MessageStatus::Pending,
                delivered_at: None,
                team_id: None,
                reply_to: None,
            })))?;
            Ok(())
        })
        .await
        .unwrap();
    let pending = message(f).await;
    (started, pending)
}

async fn message(f: &Fixture) -> Record {
    f.storage
        .read(caller())
        .await
        .unwrap()
        .get(EntityKind::Message, "msg_pending01")
        .await
        .unwrap()
        .unwrap()
}

async fn acknowledge_with_a_busy_writer(stop: bool) {
    let Bound {
        f,
        script,
        authority,
        prepared,
        child,
        ..
    } = bound().await;
    let (started, pending) = started_with_mail(&f, prepared, child).await;
    let storage = Held::new(f.storage.clone(), Site::Mail);
    let deps = dependencies_for(&f, f.root.path())
        .await
        .rebound(storage.clone());
    let delivered = Arc::new(AtomicUsize::new(0));
    let count = delivered.clone();
    let listener = deps.events.on(
        orch_domain::OrchestratorEventType::MessageDelivered,
        move |_| {
            count.fetch_add(1, Ordering::SeqCst);
        },
    );
    let acknowledged = assembly::acknowledge(
        &deps,
        &started.run,
        &started.lease,
        vec![pending.clone()],
        Some(&authority),
    );
    let during = storage.pass_the_deadline(|| {
        if stop {
            script.set(Reading::at(900));
            assert!(authority.sample().is_err());
        }
    });
    let (acknowledged, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(acknowledged, during)
    })
    .await
    .expect("the acknowledgment did not settle");
    let row = message(&f).await;
    if stop {
        assert!(matches!(acknowledged, Err(RenewError::Stopped)));
        assert_eq!(row, pending, "the message stays pending for the resend");
        assert_eq!(delivered.load(Ordering::SeqCst), 0);
    } else {
        assert!(acknowledged.is_ok());
        assert_eq!(row.revision, pending.revision.next().unwrap());
        assert!(
            matches!(&row.entity, Entity::Message(m) if m.status == orch_domain::MessageStatus::Delivered)
        );
        assert_eq!(delivered.load(Ordering::SeqCst), 1);
    }
    listener.unsubscribe();
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_busy_writer_delays_the_mail_acknowledgment_and_it_lands_once() {
    acknowledge_with_a_busy_writer(false).await;
}

#[tokio::test]
async fn a_stop_refuses_a_mail_acknowledgment_that_is_waiting_for_the_writer() {
    acknowledge_with_a_busy_writer(true).await;
}

async fn confirm_with_a_busy_writer(stop: bool) {
    let Bound {
        f,
        script,
        authority,
        prepared,
        ..
    } = bound().await;
    let storage = Held::new(f.storage.clone(), Site::Confirmation);
    let deps = dependencies_for(&f, f.root.path())
        .await
        .rebound(storage.clone());
    let confirmed = confirm_claim(&deps, &authority, &prepared.lease);
    let during = storage.pass_the_deadline(|| {
        if stop {
            script.set(Reading::at(900));
            assert!(authority.sample().is_err());
        }
    });
    let (confirmed, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(confirmed, during)
    })
    .await
    .expect("the confirmation did not settle");
    if stop {
        assert!(matches!(confirmed, Err(RenewError::Stopped)));
    } else {
        assert!(confirmed.is_ok());
    }
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_busy_writer_delays_the_failed_start_confirmation_and_it_answers_once() {
    confirm_with_a_busy_writer(false).await;
}

#[tokio::test]
async fn a_stop_refuses_a_failed_start_confirmation_that_is_waiting_for_the_writer() {
    confirm_with_a_busy_writer(true).await;
}

/// A full queue is not a busy one: the publication is refused at once, the held
/// child is reaped without a release and everything closes.
#[tokio::test]
async fn a_full_writer_queue_ends_an_owned_start_cleanly() {
    let Bound {
        f,
        authority,
        prepared,
        released,
        aborted,
        child,
        ..
    } = bound().await;
    let before = prepared.run.revision;
    let sqlite = f.sqlite.as_ref().unwrap().clone();
    let (release, writer, queued) =
        super::super::supervision_grace::park_writer(Arc::new(sqlite.clone()), None).await;
    let fence = authority.fence(f.storage.clone());
    let started = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        start::commit_held_start_mode(
            fence.as_ref(),
            caller(),
            prepared,
            child,
            Arc::new(Observing(own_identity())),
            publication(),
            CancellationToken::new(),
            true,
        ),
    )
    .await
    .expect("a full queue must answer while the writer is still held");
    let Err(StartError::AfterClaim(failure)) = started else {
        panic!("released through a full queue")
    };
    assert_eq!(failure.phase, StartPhase::CommitUnknown);
    assert!(
        matches!(failure.cause.as_ref(), StartError::Store(StoreError::Backend(error)) if error.to_string() == "overloaded"),
        "{:?}",
        failure.cause
    );
    assert!(failure.cleanup.is_none() && failure.delivery_cleanup.is_none());
    assert_eq!(released.load(Ordering::SeqCst), 0);
    assert_eq!(aborted.load(Ordering::SeqCst), 1);
    release.send(()).unwrap();
    writer.await.unwrap();
    for write in queued {
        write.await;
    }
    let (row, run) = run_row(&f).await;
    assert_eq!(
        (run.status, row.revision),
        (orch_domain::RunStatus::Preparing, before),
        "the refused publication never lands later"
    );
    tokio::time::timeout(std::time::Duration::from_secs(10), sqlite.close())
        .await
        .expect("storage did not close")
        .unwrap();
}

/// A SQLite fixture whose next COMMIT can report an unknown outcome.
async fn faulted() -> (Bound, CommitControl, impl Sized) {
    let mut f = Fixture::new("memory").await;
    let (root, data, sql, fault) = crate::orchestrator::lifecycle_v2::finish::synthetic_sqlite();
    f.storage = Arc::new(sql.clone());
    f.sqlite = Some(sql);
    (bound_on(f).await, fault, (root, data))
}

/// An unknown publication commit is settled by the rows it would have written.
async fn publication_of_unknown_outcome(outcome: CommitFault) {
    let (
        Bound {
            f,
            authority,
            prepared,
            released,
            aborted,
            child,
            ..
        },
        fault,
        _keep,
    ) = faulted().await;
    let before = prepared.run.revision;
    let fence = authority.fence(f.storage.clone());
    fault.arm(outcome).unwrap();
    let started = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        start::commit_held_start_mode(
            fence.as_ref(),
            caller(),
            prepared,
            child,
            Arc::new(Observing(own_identity())),
            publication(),
            CancellationToken::new(),
            true,
        ),
    )
    .await
    .expect("the unknown commit was not settled");
    let (row, run) = run_row(&f).await;
    if outcome == CommitFault::CommittedUnknown {
        assert_eq!(started.unwrap().run, row);
        assert_eq!(row.revision, before.next().unwrap());
        assert_eq!(released.load(Ordering::SeqCst), 1);
    } else {
        let Err(StartError::AfterClaim(failure)) = started else {
            panic!("released without a publication")
        };
        assert_eq!(failure.phase, StartPhase::CommitUnknown);
        assert_eq!(
            (run.status, row.revision),
            (orch_domain::RunStatus::Preparing, before)
        );
        assert_eq!(released.load(Ordering::SeqCst), 0);
        assert_eq!(aborted.load(Ordering::SeqCst), 1);
    }
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn an_unknown_publication_that_committed_releases_the_child_once() {
    publication_of_unknown_outcome(CommitFault::CommittedUnknown).await;
}

#[tokio::test]
async fn an_unknown_publication_that_rolled_back_releases_nothing() {
    publication_of_unknown_outcome(CommitFault::RolledBackUnknown).await;
}

/// An unknown acknowledgment commit is settled by the exact message rows.
async fn acknowledgment_of_unknown_outcome(outcome: CommitFault) {
    let (
        Bound {
            f,
            authority,
            prepared,
            child,
            ..
        },
        fault,
        _keep,
    ) = faulted().await;
    let (started, pending) = started_with_mail(&f, prepared, child).await;
    let deps = dependencies_for(&f, f.root.path()).await;
    let delivered = Arc::new(AtomicUsize::new(0));
    let count = delivered.clone();
    let listener = deps.events.on(
        orch_domain::OrchestratorEventType::MessageDelivered,
        move |_| {
            count.fetch_add(1, Ordering::SeqCst);
        },
    );
    fault.arm(outcome).unwrap();
    let acknowledged = tokio::time::timeout(
        std::time::Duration::from_secs(10),
        assembly::acknowledge(
            &deps,
            &started.run,
            &started.lease,
            vec![pending.clone()],
            Some(&authority),
        ),
    )
    .await
    .expect("the unknown commit was not settled");
    let row = message(&f).await;
    if outcome == CommitFault::CommittedUnknown {
        assert!(acknowledged.is_ok());
        assert_eq!(row.revision, pending.revision.next().unwrap());
        assert_eq!(delivered.load(Ordering::SeqCst), 1);
    } else {
        assert!(matches!(
            acknowledged,
            Err(RenewError::Store(StoreError::Backend(_)))
        ));
        assert_eq!(row, pending);
        assert_eq!(delivered.load(Ordering::SeqCst), 0);
    }
    listener.unsubscribe();
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn an_unknown_acknowledgment_that_committed_reports_the_delivery_once() {
    acknowledgment_of_unknown_outcome(CommitFault::CommittedUnknown).await;
}

#[tokio::test]
async fn an_unknown_acknowledgment_that_rolled_back_delivers_nothing() {
    acknowledgment_of_unknown_outcome(CommitFault::RolledBackUnknown).await;
}

#[tokio::test]
async fn a_cancel_during_the_publication_wait_keeps_the_commit_and_releases_nothing() {
    start_with_a_busy_writer(Site::Publication, Meanwhile::Cancel).await;
}

#[tokio::test]
async fn a_cancel_during_the_readback_wait_releases_nothing() {
    start_with_a_busy_writer(Site::Readback, Meanwhile::Cancel).await;
}

#[tokio::test]
async fn a_revocation_that_wins_before_the_publication_refuses_it() {
    start_with_a_busy_writer(Site::Publication, Meanwhile::Revoke).await;
}

#[tokio::test]
async fn a_revocation_that_wins_before_the_readback_refuses_the_release() {
    start_with_a_busy_writer(Site::Readback, Meanwhile::Revoke).await;
}

const SHORT_WINDOW: std::time::Duration = std::time::Duration::from_secs(2);

/// Answers the publication only after its window has ended, with its receipt or
/// with the receipt lost.
struct Late {
    inner: Arc<dyn Storage>,
    lose: bool,
}
#[async_trait::async_trait]
impl Storage for Late {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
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
        let answer = self
            .inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await;
        if lane != Lane::Claims {
            return answer;
        }
        tokio::time::sleep(SHORT_WINDOW).await;
        answer?;
        if self.lose {
            return Err(StoreError::Backend(orch_core::Error::other("lost receipt")));
        }
        Ok(())
    }
}

async fn publication_settled_late(lose: bool) {
    let Bound {
        f,
        authority,
        prepared,
        released,
        aborted,
        child,
        ..
    } = bound().await;
    let before = prepared.run.revision;
    let fence = authority.fence(Arc::new(Late {
        inner: f.storage.clone(),
        lose,
    }));
    let started = start::PUBLICATION_WINDOW
        .scope(
            SHORT_WINDOW,
            start::commit_held_start_mode(
                fence.as_ref(),
                caller(),
                prepared,
                child,
                Arc::new(Observing(own_identity())),
                publication(),
                CancellationToken::new(),
                true,
            ),
        )
        .await;
    let Err(StartError::AfterClaim(failure)) = started else {
        panic!("released after the window")
    };
    assert_eq!(failure.phase, StartPhase::RunningConfirmed);
    assert!(
        matches!(failure.cause.as_ref(), StartError::Store(StoreError::Backend(error))
            if error.to_string() == "running publication settled after its window"),
        "{:?}",
        failure.cause
    );
    assert_eq!(released.load(Ordering::SeqCst), 0);
    assert_eq!(aborted.load(Ordering::SeqCst), 1);
    let (row, run) = run_row(&f).await;
    assert_eq!(
        (run.status, row.revision),
        (orch_domain::RunStatus::Running, before.next().unwrap()),
        "the admitted write stands, once"
    );
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_publication_that_settles_after_its_window_releases_nothing() {
    publication_settled_late(false).await;
}

#[tokio::test]
async fn a_late_publication_with_a_lost_receipt_releases_nothing() {
    publication_settled_late(true).await;
}

/// What the second open of a refused snapshot finds has ended the wait.
struct Reopened {
    inner: Arc<dyn Storage>,
    opens: AtomicUsize,
    ends: Box<dyn Fn() + Send + Sync>,
}
#[async_trait::async_trait]
impl Storage for Reopened {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        if self.opens.fetch_add(1, Ordering::SeqCst) == 0 {
            return Err(StoreError::Backend(orch_core::Error::other("overloaded")));
        }
        let view = self.inner.read(caller).await;
        (self.ends)();
        view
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

/// A snapshot that arrives together with a cancellation or a stop is not used.
#[tokio::test]
async fn a_reopened_snapshot_is_not_used_after_a_cancel_or_a_stop() {
    use crate::orchestrator::lifecycle_v2::read_open::{self, OpenError, Window};
    for stop in [false, true] {
        let f = Fixture::new("sqlite").await;
        let script = Script::new(1_000);
        let authority = Arc::new(self::authority(&f, &script).await);
        let cancellation = CancellationToken::new();
        let (cancel, latch) = (cancellation.clone(), script.clone());
        let storage = Reopened {
            inner: f.storage.clone(),
            opens: Default::default(),
            ends: Box::new(move || {
                if stop {
                    latch.set(Reading::at(900));
                } else {
                    cancel.cancel();
                }
            }),
        };
        let answer = read_open::open(
            &storage,
            &caller(),
            "events",
            &mut Window::default(),
            &cancellation,
            Some(&authority),
        )
        .await;
        match answer {
            Err(OpenError::Stopped(_)) => assert!(stop),
            Err(OpenError::Cancelled(_)) => assert!(!stop),
            other => panic!("stop={stop}: {:?}", other.map(|_| "a view")),
        }
        assert_eq!(storage.opens.load(Ordering::SeqCst), 2);
        f.sqlite.as_ref().unwrap().close().await.unwrap();
    }
}
