//! #935: what a supervision grace does not pay for. A reaped run waiting for
//! the serial gate spends none of it, and a mail write that outlasts it still
//! publishes its own event once.
use super::supervision_grace::park_writer;
use super::*;
use crate::container::assembly::{CommitControl, CommitFault, Inactive};
use crate::container::held_launch::HoldGate;
use crate::orchestrator::lifecycle_v2::assembly::typed::{Core, Failure, Settled, Store};
use crate::orchestrator::lifecycle_v2::read_open;
use futures::FutureExt;
use std::panic::AssertUnwindSafe;
use std::sync::OnceLock;
use std::time::Duration;
use tokio::sync::{Notify, mpsc};

const MAIL: &str = "msg_pending01";

/// What the wrapped storage holds, once.
#[derive(Clone, Copy, PartialEq, Eq)]
enum Hold {
    /// The open that captures the finished run's criteria, before it opens.
    Capture,
    /// The receipt of the next Running publication, after it committed.
    Publication,
    /// The next daemon-owned entity write, queued behind a held writer.
    Mail,
}

#[derive(Default)]
struct Holding {
    armed: std::sync::Mutex<Option<Hold>>,
    entered: Notify,
    release: Notify,
    /// Armed by the held write's own callback, so it faults that COMMIT.
    fault: std::sync::Mutex<Option<(CommitControl, CommitFault)>>,
    callbacks: Arc<AtomicUsize>,
}

impl Holding {
    fn arm(&self, hold: Hold) {
        *self.armed.lock().unwrap() = Some(hold);
    }
    fn take(&self, hold: Hold) -> bool {
        let mut armed = self.armed.lock().unwrap();
        let taken = *armed == Some(hold);
        if taken {
            *armed = None;
        }
        taken
    }
}

struct Wrapped {
    inner: Arc<dyn Storage>,
    holding: Arc<Holding>,
}

#[async_trait::async_trait]
impl Storage for Wrapped {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        if read_open::SITE.try_with(|site| *site) == Ok("capture")
            && self.holding.take(Hold::Capture)
        {
            self.holding.entered.notify_one();
            self.holding.release.notified().await;
        }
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
        if lane == Lane::Claims && self.holding.take(Hold::Publication) {
            let answer = self
                .inner
                .write_daemon_owned(caller, lane, work, evidence)
                .await;
            self.holding.entered.notify_one();
            self.holding.release.notified().await;
            return answer;
        }
        if lane == Lane::Entities && self.holding.take(Hold::Mail) {
            let fault = self.holding.fault.lock().unwrap().take();
            let callbacks = self.holding.callbacks.clone();
            let work: WriteWork = Box::new(move |unit| {
                callbacks.fetch_add(1, Ordering::SeqCst);
                work(unit)?;
                if let Some((control, fault)) = fault {
                    control.arm(fault).unwrap();
                }
                Ok(())
            });
            let mut write =
                std::pin::pin!(self.inner.write_daemon_owned(caller, lane, work, evidence));
            assert!(futures::poll!(write.as_mut()).is_pending());
            self.holding.entered.notify_one();
            return write.await;
        }
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

struct Rig {
    fixture: BoundFixture,
    owner: Inactive,
    faults: CommitControl,
    held: mpsc::UnboundedReceiver<crate::container::held_launch::HoldAck>,
    holding: Arc<Holding>,
    delivered: Arc<AtomicUsize>,
    /// The message, agent and task each delivery event named.
    named: Arc<std::sync::Mutex<Vec<(String, String, String)>>>,
}

async fn rig() -> Rig {
    let fixture = BoundFixture::new();
    let holding = Arc::new(Holding::default());
    let delivered = Arc::new(AtomicUsize::new(0));
    let named = Arc::new(std::sync::Mutex::new(Vec::new()));
    let listening = Arc::new(OnceLock::new());
    let (slot, count, keep) = (holding.clone(), delivered.clone(), listening.clone());
    let names = named.clone();
    *fixture.probe.install.lock().unwrap() = Some(Box::new(move |deps, spool| {
        deps.storage = Arc::new(Wrapped {
            inner: deps.storage.clone(),
            holding: slot,
        });
        let listener = deps.events.on(
            orch_domain::OrchestratorEventType::MessageDelivered,
            move |event| {
                count.fetch_add(1, Ordering::SeqCst);
                if let orch_domain::OrchestratorEvent::MessageDelivered {
                    message_id,
                    to_agent_id,
                    task_id,
                } = event
                {
                    names.lock().unwrap().push((
                        message_id.clone(),
                        to_agent_id.clone(),
                        task_id.clone(),
                    ));
                }
            },
        );
        assert!(keep.set(listener).is_ok());
        spool
    }));
    let (gate, held) = HoldGate::new();
    let (owner, faults) = fixture.build(Some(gate)).await;
    seed_bound_children(owner.storage.as_ref()).await;
    Rig {
        fixture,
        owner,
        faults,
        held,
        holding,
        delivered,
        named,
    }
}

struct Run {
    job: Option<futures::future::BoxFuture<'static, Settled>>,
    control: Arc<Control>,
    events: mpsc::UnboundedReceiver<SupervisionEvent>,
}

impl Rig {
    fn root(&self) -> std::path::PathBuf {
        self.fixture.root.path().to_path_buf()
    }

    /// Dispatch `task` and hand back its worker while its child is still held.
    async fn dispatch(&mut self, task: &str) -> (Run, crate::container::held_launch::HoldAck) {
        let child = observe_child(&self.fixture.probe, task);
        let job = self
            .owner
            .lifecycle
            .dispatch(child_request(task))
            .await
            .unwrap();
        let control = child.control.await.unwrap();
        let (notify, events) = mpsc::unbounded_channel();
        *control.seams.supervision_events.lock().unwrap() = Some(notify);
        let launch = self.held.recv().await.unwrap();
        let job = Some(async move { job.wait().await.unwrap().typed() }.boxed());
        (
            Run {
                job,
                control,
                events,
            },
            launch,
        )
    }

    async fn running(&mut self, task: &str, child: &str) -> Run {
        let (run, launch) = self.dispatch(task).await;
        launch.proceed();
        marker(&self.root(), &format!("{child}.ready"), b"ready").await;
        run
    }

    fn exit(&self, child: &str) {
        std::fs::write(self.root().join(format!("{child}.exit")), []).unwrap();
    }

    async fn lease(&self, task: &str) -> Option<Lease> {
        self.owner
            .storage
            .read(caller())
            .await
            .unwrap()
            .read_lease(task)
            .await
            .unwrap()
    }

    async fn close(self) {
        for child in ["original", "competitor"] {
            self.exit(child);
        }
        self.holding.release.notify_one();
        tokio::time::timeout(HANG_GUARD, self.owner.lifecycle.shutdown())
            .await
            .unwrap();
        self.fixture.close(self.owner).await;
    }
}

/// Run a scenario on a fresh rig and release its children whatever happens.
async fn scenario(run: impl AsyncFnOnce(&mut Rig)) {
    let mut rig = rig().await;
    let outcome =
        tokio::time::timeout(HANG_GUARD, AssertUnwindSafe(run(&mut rig)).catch_unwind()).await;
    rig.close().await;
    outcome
        .expect("grace scenario timed out")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

async fn advance(by: Duration) {
    tokio::time::pause();
    tokio::time::advance(by).await;
    tokio::time::resume();
}

async fn still_pending(run: &mut Run) {
    let job = run.job.as_mut().expect("job");
    if let Ok(settled) = tokio::time::timeout(Duration::from_millis(200), job).await {
        panic!("settled while the gate was held: {settled:?}");
    }
}

/// Reap `competitor` with only `left` of its grace and return once it is
/// asking for the gate. A full writer queue refuses its renewals meanwhile, so
/// none of them can confirm the exit instead of the gate's confirmation.
async fn reap_at_the_gate(rig: &Rig, competitor: &mut Run, left: Duration) {
    let (release, writer, queued) = park_writer(rig.owner.storage.clone(), None).await;
    loop {
        if let SupervisionEvent::LiveRefused(..) =
            competitor.events.recv().await.expect("supervision")
        {
            break;
        }
    }
    *competitor.control.seams.grace_left.lock().unwrap() = Some(left);
    let (waiting, waited) = oneshot::channel();
    *competitor.control.seams.completion_waiting.lock().unwrap() = Some(waiting);
    rig.exit("competitor");
    waited.await.unwrap();
    drop(release);
    writer.await.unwrap();
    futures::future::join_all(queued).await;
}

/// What is left of the competing run's grace when it reaches the gate.
const LEFT: Duration = Duration::from_secs(2);

/// Hold the gate past the competing run's grace and see that run still waiting
/// on its exact lease.
async fn hold_past_the_grace(rig: &Rig, competitor: &mut Run) {
    let lease = rig.lease(COMPETING_TASK).await.expect("competing lease");
    reap_at_the_gate(rig, competitor, LEFT).await;
    tokio::time::sleep(LEFT).await;
    still_pending(competitor).await;
    assert_eq!(rig.lease(COMPETING_TASK).await, Some(lease));
}

async fn assert_finished_once(rig: &Rig, run: &mut Run, task: &str) {
    let settled = run.job.take().unwrap().await;
    assert!(matches!(settled, Settled::Finished(_)), "{settled:?}");
    assert_eq!(
        run.control.seams.finish_submissions.load(Ordering::SeqCst),
        1
    );
    assert_eq!(rig.lease(task).await, None);
}

fn expired() -> Settled {
    Settled::Failed(Failure::Store(Store::Backend(Core::DomainOther(
        "supervised lease renewal deadline elapsed".into(),
    ))))
}

#[tokio::test]
async fn a_finished_run_outlives_its_grace_behind_a_held_capture() {
    scenario(async |rig| {
        let mut holder = rig.running(ORIGINAL_TASK, "original").await;
        let mut competitor = rig.running(COMPETING_TASK, "competitor").await;
        rig.holding.arm(Hold::Capture);
        rig.exit("original");
        rig.holding.entered.notified().await;

        hold_past_the_grace(rig, &mut competitor).await;

        rig.holding.release.notify_one();
        assert_finished_once(rig, &mut holder, ORIGINAL_TASK).await;
        assert_finished_once(rig, &mut competitor, COMPETING_TASK).await;
        assert_eq!(rig.owner.lifecycle.shutdown().await.failed(), 0);
    })
    .await;
}

#[tokio::test]
async fn a_finished_run_outlives_its_grace_behind_a_withheld_publication_receipt() {
    scenario(async |rig| {
        let mut competitor = rig.running(COMPETING_TASK, "competitor").await;
        rig.holding.arm(Hold::Publication);
        let (mut holder, launch) = rig.dispatch(ORIGINAL_TASK).await;
        launch.proceed();
        rig.holding.entered.notified().await;

        hold_past_the_grace(rig, &mut competitor).await;

        rig.holding.release.notify_one();
        assert_finished_once(rig, &mut competitor, COMPETING_TASK).await;
        marker(&rig.root(), "original.ready", b"ready").await;
        rig.exit("original");
        assert_finished_once(rig, &mut holder, ORIGINAL_TASK).await;
        assert_eq!(rig.owner.lifecycle.shutdown().await.failed(), 0);
    })
    .await;
}

#[tokio::test]
async fn waiting_for_the_gate_ends_as_an_expired_grace_after_sixty_seconds() {
    scenario(async |rig| {
        let _holder = rig.running(ORIGINAL_TASK, "original").await;
        let mut competitor = rig.running(COMPETING_TASK, "competitor").await;
        rig.holding.arm(Hold::Capture);
        rig.exit("original");
        rig.holding.entered.notified().await;

        let lease = rig.lease(COMPETING_TASK).await.expect("competing lease");
        reap_at_the_gate(rig, &mut competitor, LEFT).await;
        advance(Duration::from_secs(59)).await;
        still_pending(&mut competitor).await;
        advance(Duration::from_secs(1)).await;
        assert_eq!(competitor.job.take().unwrap().await, expired());
        assert_eq!(
            competitor
                .control
                .seams
                .finish_submissions
                .load(Ordering::SeqCst),
            0
        );
        assert!(
            !std::iter::from_fn(|| competitor.events.try_recv().ok())
                .any(|event| matches!(event, SupervisionEvent::CompletionSubmitted(_)))
        );
        // Advancing Tokio's clock leaves snapshot opens behind: ask the writer.
        let held = rig
            .owner
            .storage
            .transaction(caller(), Lane::Claims, |unit| {
                unit.get_lease(COMPETING_TASK)
            })
            .await
            .unwrap();
        assert_eq!(held, Some(lease));
    })
    .await;
}

async fn mail(rig: &Rig) -> Record {
    rig.owner
        .storage
        .read(caller())
        .await
        .unwrap()
        .get(EntityKind::Message, MAIL)
        .await
        .unwrap()
        .unwrap()
}

async fn send_mail(rig: &Rig, task: &str) -> Record {
    let agent = child_request(task).agent;
    rig.owner
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.create(Entity::Message(Box::new(orch_domain::Message {
                id: MAIL.into(),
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
    mail(rig).await
}

/// The run's grace ends while its mail write waits for the writer. The child is
/// reaped at once; the write settles afterwards, and `shutdown` waits for it
/// and for the event of what it committed.
async fn mail_outlives_the_grace(fault: Option<CommitFault>, commits: bool) {
    scenario(async |rig| {
        let pending = send_mail(rig, ORIGINAL_TASK).await;
        let (mut run, launch) = rig.dispatch(ORIGINAL_TASK).await;
        let (entered, delivered_prompt) = oneshot::channel();
        let (proceed, resumed) = oneshot::channel();
        *run.control.seams.after_delivery.lock().unwrap() = Some((entered, resumed));
        let signals = launch.reap_faults();
        launch.proceed();
        delivered_prompt.await.unwrap();
        *run.control.seams.grace_left.lock().unwrap() = Some(LEFT);
        let lease = rig.lease(ORIGINAL_TASK).await.expect("lease");
        *rig.holding.fault.lock().unwrap() = fault.map(|fault| (rig.faults.clone(), fault));
        rig.holding.arm(Hold::Mail);
        let (release, writer) = hold_writer(rig.owner.storage.clone()).await;
        proceed.send(()).unwrap();
        rig.holding.entered.notified().await;

        assert_eq!(run.job.take().unwrap().await, expired());
        assert_eq!(signals.signals_sent(), 1);
        assert_eq!(rig.delivered.load(Ordering::SeqCst), 0);

        let lifecycle = &rig.owner.lifecycle;
        let mut shutdown = std::pin::pin!(lifecycle.shutdown());
        assert!(
            tokio::time::timeout(Duration::from_millis(200), shutdown.as_mut())
                .await
                .is_err(),
            "shutdown left the mail write behind"
        );
        drop(release);
        writer.await.unwrap();
        shutdown.await;

        assert_eq!(rig.delivered.load(Ordering::SeqCst), usize::from(commits));
        assert_eq!(rig.holding.callbacks.load(Ordering::SeqCst), 1);
        let row = mail(rig).await;
        let named = rig.named.lock().unwrap().clone();
        if commits {
            let request = child_request(ORIGINAL_TASK);
            assert_eq!(named, [(MAIL.into(), request.agent, request.task)]);
            assert_eq!(row.revision, pending.revision.next().unwrap());
            assert!(
                matches!(&row.entity, Entity::Message(m) if m.status == orch_domain::MessageStatus::Delivered)
            );
        } else {
            assert_eq!(row, pending);
        }
        assert_eq!(rig.lease(ORIGINAL_TASK).await, Some(lease));
    })
    .await;
}

/// Hold the one writer, with room left in its queue.
async fn hold_writer(
    storage: Arc<SqliteStorage>,
) -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
    let (entered, parked) = oneshot::channel();
    let (release, wait) = std::sync::mpsc::channel::<()>();
    let writer = tokio::spawn(async move {
        storage
            .transaction(caller(), Lane::Claims, move |_| {
                let _ = entered.send(());
                let _ = wait.recv();
                Ok(())
            })
            .await
            .unwrap();
    });
    parked.await.unwrap();
    (release, writer)
}

#[tokio::test]
async fn a_grace_already_over_sends_no_mail_write() {
    scenario(async |rig| {
        let pending = send_mail(rig, ORIGINAL_TASK).await;
        let (mut run, launch) = rig.dispatch(ORIGINAL_TASK).await;
        let (entered, delivered_prompt) = oneshot::channel();
        let (proceed, resumed) = oneshot::channel();
        *run.control.seams.after_delivery.lock().unwrap() = Some((entered, resumed));
        launch.proceed();
        delivered_prompt.await.unwrap();
        *run.control.seams.grace_left.lock().unwrap() = Some(Duration::ZERO);
        rig.holding.arm(Hold::Mail);
        proceed.send(()).unwrap();

        assert_eq!(run.job.take().unwrap().await, expired());
        rig.owner.lifecycle.shutdown().await;
        assert_eq!(rig.holding.callbacks.load(Ordering::SeqCst), 0);
        assert_eq!(rig.delivered.load(Ordering::SeqCst), 0);
        assert_eq!(mail(rig).await, pending);
    })
    .await;
}

#[tokio::test]
async fn a_mail_write_that_commits_after_the_grace_publishes_its_event_once() {
    mail_outlives_the_grace(None, true).await;
}

#[tokio::test]
async fn a_late_mail_write_with_a_lost_receipt_publishes_its_event_once() {
    mail_outlives_the_grace(Some(CommitFault::CommittedUnknown), true).await;
}

#[tokio::test]
async fn a_late_mail_write_that_rolls_back_publishes_nothing() {
    mail_outlives_the_grace(Some(CommitFault::RolledBackUnknown), false).await;
}
