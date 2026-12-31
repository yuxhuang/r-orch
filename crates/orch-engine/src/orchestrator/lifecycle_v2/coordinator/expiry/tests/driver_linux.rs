//! Native supervised children, the checked expiry port, and bulk maintenance
//! sharing one SQLite writer. No daemon is started.

use super::*;
use crate::container::held_launch::tests::{Seal, factory_for, real};
use crate::orchestrator::lifecycle_v2::coordinator::{
    Dependencies,
    tests::{HeldFixtureProcess, entered_writer, hold_writer, retry_barrier_scene},
};
use orch_core::{
    clock::iso_from_epoch_ms,
    process::NoopSpawnAdmission,
    store::{
        intents::MAX_ROWS,
        leases::{LEASE_MS, Lease},
    },
    test_support::{FakeSkillLoader, SeqIdGenerator, make_agent, make_task},
};
use orch_domain::{AgentStatus, TaskStatus, WorkspaceMode};
use std::{
    sync::atomic::AtomicUsize,
    thread::{self, ThreadId},
    time::Duration,
};

const START: i64 = 1_000;
const WAKE: i64 = START + 3 * LEASE_MS;
const WRITER_OFFSET: i64 = 7_000;

/// Driver and storage use separate clock ports. Only the writer's renewal
/// callback can take the hold; a Driver timer sample cannot consume it.
struct RenewalClock {
    time: Arc<FixedClock>,
    runtime_thread: ThreadId,
    hold: StdMutex<Option<(oneshot::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
}

impl Clock for RenewalClock {
    fn now_ms(&self) -> i64 {
        if thread::current().id() != self.runtime_thread {
            let hold = self.hold.lock().expect("renewal clock hold").take();
            if let Some((entered, release)) = hold {
                let _ = entered.send(());
                release
                    .recv_timeout(GRACE)
                    .expect("release the renewal unit");
            }
        }
        self.time.now_ms()
    }

    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now_ms())
    }
}

/// The runtime's storage port, counting what is handed over in the Claims lane.
/// Once a fixture is started, a supervised renewal is its only writer there.
struct Handed {
    inner: Arc<dyn Storage>,
    claims: AtomicUsize,
    another: Notify,
}

impl Handed {
    fn claims(&self) -> usize {
        self.claims.load(Ordering::Acquire)
    }

    /// Wait until more than `claims` units have been handed over.
    async fn past(&self, claims: usize) {
        while self.claims() == claims {
            self.another.notified().await;
        }
    }
}

#[async_trait::async_trait]
impl Storage for Handed {
    async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> store::Result<()> {
        if lane == Lane::Claims {
            self.claims.fetch_add(1, Ordering::AcqRel);
            self.another.notify_one();
        }
        self.inner.write(caller, lane, work).await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> store::Result<()> {
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

struct Native {
    _seal: Seal,
    held: Arc<HeldFixtureProcess>,
    handed: Arc<Handed>,
    fixture: diagnostic_fixture::Fixture,
    runtime: Arc<Runtime>,
    store: Arc<FixtureStore>,
    writer: Arc<Mutex<ExpiryWriter>>,
    clock: Arc<RenewalClock>,
    caller: Caller,
}

impl Native {
    async fn new() -> Self {
        let fixture = diagnostic_fixture::Fixture::new("memory").await;
        let root = fixture.root.path();
        tokio::fs::create_dir(root.join(".orchestry"))
            .await
            .expect("create private project directory");
        let caller = caller();
        let time = Arc::new(FixedClock::at(START));
        let storage_clock = Arc::new(GateClock {
            time: time.clone(),
            ahead_ms: AtomicI64::new(WRITER_OFFSET),
            stop: Default::default(),
        });
        let (_, store) = open(root, storage_clock);
        let clock = Arc::new(RenewalClock {
            time,
            runtime_thread: thread::current().id(),
            hold: Default::default(),
        });
        let authority = Arc::new(
            Authority::begin(store.clone(), caller.clone())
                .await
                .expect("begin native restart authority"),
        );
        let writer = Arc::new(Mutex::new(
            authority
                .open_expiry(store.clone())
                .await
                .expect("open the native expiry writer"),
        ));
        let (manager, _, seal) = real(root);
        let ports = diagnostic_fixture::native_runtime_ports(root).await;
        let factory = Arc::new(factory_for(ports.process, manager.clone(), 2));
        let deps = Dependencies {
            storage: store.clone(),
            caller: caller.clone(),
            scratch: fixture.scratch.clone(),
            process: manager.clone(),
            factory,
            admission: Arc::new(NoopSpawnAdmission),
            workspace: ports.workspace,
            config: orch_domain::default_config(),
            normal: None,
            inbound: None,
            templates: ports.templates,
            skills: Arc::new(FakeSkillLoader::new()),
            clock: clock.clone(),
            ids: Arc::new(SeqIdGenerator::new()),
            events: Arc::new(crate::events::EventBus::new()),
            drop_completion_workspace: false,
        };
        let mut runtime = Runtime::new_bound_r41(deps, ports.spool, authority)
            .await
            .expect("start checked recovery for the test runtime");
        // Assembly installs the authority's own port, so count over that one.
        let handed = Arc::new(Handed {
            inner: runtime.deps.storage.clone(),
            claims: Default::default(),
            another: Notify::new(),
        });
        Arc::get_mut(&mut runtime.deps)
            .expect("no task holds the dependencies yet")
            .storage = handed.clone();
        let runtime = Arc::new(runtime);
        Self {
            _seal: seal,
            held: manager,
            handed,
            fixture,
            runtime,
            store,
            writer,
            clock,
            caller,
        }
    }

    async fn start(&self, task: &'static str) -> Lease {
        self.start_command(
            task,
            format!("printf ready > {task}.ready; exec /bin/sleep 120"),
        )
        .await
    }

    async fn start_command(&self, task: &'static str, command: String) -> Lease {
        let agent = format!("{task}-agent");
        let agent_id = agent.clone();
        self.store
            .transaction(self.caller.clone(), Lane::Entities, move |unit| {
                let mut row = make_task();
                row.id = task.into();
                row.status = TaskStatus::Todo;
                row.assignee = None;
                row.attempts = 0;
                row.workspace_mode = Some(WorkspaceMode::Shared);
                unit.create(Entity::Task(Box::new(row)))?;
                let mut row = make_agent();
                row.id = agent_id;
                row.adapter = "shell".into();
                row.status = AgentStatus::Idle;
                row.current_task = None;
                row.config.command = Some(command);
                unit.create(Entity::Agent(Box::new(row)))?;
                Ok(())
            })
            .await
            .expect("seed the task and agent");
        self.runtime
            .dispatch(Dispatch {
                task: task.into(),
                agent,
                key: format!("synthetic-{task}-start"),
                explicit: false,
            })
            .await
            .expect("dispatch the native shell fixture");
        tokio::time::timeout(Duration::from_secs(20), async {
            loop {
                if let Some(supervised) = self.runtime.supervision(task)
                    && self
                        .fixture
                        .root
                        .path()
                        .join(format!("{task}.ready"))
                        .exists()
                {
                    break supervised.lease;
                }
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await
        .expect("the native child becomes supervised and signals readiness")
    }

    async fn lease(&self, task: &str) -> Lease {
        self.store
            .read(self.caller.clone())
            .await
            .expect("open a lease snapshot")
            .read_lease(task)
            .await
            .expect("read the current lease")
            .expect("the fixture lease exists")
    }

    fn binding(&self, stop: &CancellationToken) -> Arc<Binding> {
        Arc::new(Binding::new(
            self.runtime.clone(),
            self.writer.clone(),
            stop.clone(),
        ))
    }

    async fn close(self) {
        self.runtime.shutdown().await;
        self.store
            .close()
            .await
            .expect("close the native test SQLite writer");
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn ordered_stop_retries_the_zero_exit_and_spools_the_resistant_worker() {
    let native = Native::new().await;
    let early = native
        .start_command(
            "early",
            concat!(
                "(trap '' TERM; : > early-member.ready; i=0; ",
                "while [ ! -f early-member.release ] && [ $i -lt 600 ]; do ",
                "/bin/sleep 0.05; i=$((i+1)); done; : > early-member.done) & ",
                "trap 'printf term > early.term; exit 0' TERM; ",
                "while [ ! -f early-member.ready ]; do /bin/sleep 0.05; done; ",
                ": > early.ready; while :; do /bin/sleep 0.05; done",
            )
            .into(),
        )
        .await;
    let late = native.start_command(
        "late",
        "trap 'printf term > late.term' TERM; : > late.ready; while :; do /bin/sleep 0.05; done".into(),
    ).await;
    let at = tokio::time::Instant::now();
    let cutoff = at + Duration::from_secs(10);
    native.store.set_write_drain_deadline(cutoff.into_std());
    native.runtime.arm_worker_shutdown(cutoff, || {
        native.held.begin_shutdown_grace_at(at.into_std());
    });
    let stop = native.runtime.shutdown();
    tokio::pin!(stop);
    let early_settlement = async {
        loop {
            let view = native
                .store
                .read(native.caller.clone())
                .await
                .expect("read SQLite");
            if view
                .read_retry(&early.task)
                .await
                .expect("read early retry")
                .is_some()
            {
                assert!(
                    !native
                        .fixture
                        .root
                        .path()
                        .join("early-member.done")
                        .exists()
                );
                std::fs::write(native.fixture.root.path().join("early-member.release"), b"")
                    .expect("release the test's descendant");
                assert!(
                    view.read_lease(&late.task)
                        .await
                        .expect("read late lease")
                        .is_some()
                );
                assert!(
                    view.read_retry(&late.task)
                        .await
                        .expect("read late retry")
                        .is_none()
                );
                return;
            }
            drop(view);
            tokio::time::sleep(Duration::from_millis(10)).await;
        }
    };
    tokio::select! {
        result = &mut stop => panic!("stop returned before the resistant worker: {result:?}"),
        result = tokio::time::timeout(Duration::from_secs(5), early_settlement) => {
            result.expect("zero exit settled as retry before cutoff");
        }
    }
    let report = tokio::time::timeout_at(at + Duration::from_secs(19), stop)
        .await
        .expect("both original reaps and the finish owner joined");
    assert!(tokio::time::Instant::now() >= cutoff);
    assert_eq!(report.failed, 0);
    assert_eq!(report.finish.pending, 1);
    assert_eq!(report.finish.unspooled, 0);
    let root = native.fixture.root.path();
    for name in ["early.term", "late.term"] {
        assert_eq!(
            std::fs::read(root.join(name)).expect("TERM acknowledged"),
            b"term"
        );
    }
    let view = native
        .store
        .read(native.caller.clone())
        .await
        .expect("read after cutoff");
    let row = view
        .get(EntityKind::Run, &early.run)
        .await
        .expect("run lookup")
        .expect("early run");
    assert!(matches!(row.entity, Entity::Run(run) if run.status == RunStatus::Cancelled));
    assert_eq!(
        view.read_lease(&late.task).await.expect("late lease"),
        Some(late)
    );
    assert!(
        view.read_retry("late")
            .await
            .expect("read late retry")
            .is_none()
    );
    drop(view);
    native
        .store
        .close()
        .await
        .expect("close the fixture writer");
}

/// Executes the actual retention callback inside SQLite. Hold it before
/// COMMIT, then hold delivery of the successful reply outside SQLite.
struct Bulk {
    store: Arc<FixtureStore>,
    transaction: StdMutex<Option<(oneshot::Sender<()>, std::sync::mpsc::Receiver<()>)>>,
    reply: HoldSlot,
}

#[async_trait::async_trait]
impl Storage for Bulk {
    async fn read(&self, caller: Caller) -> store::Result<Box<dyn ReadSnapshot>> {
        self.store.read(caller).await
    }

    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> store::Result<()> {
        panic!("only the bulk pass uses the transaction decorator")
    }

    async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> store::Result<()> {
        assert_eq!(lane, Lane::Maintenance);
        let hold = self
            .transaction
            .lock()
            .expect("bulk transaction hold")
            .take()
            .expect("one bulk unit");
        self.store
            .write(
                caller,
                lane,
                Box::new(move |unit| {
                    work(unit)?;
                    let _ = hold.0.send(());
                    hold.1
                        .recv_timeout(GRACE)
                        .expect("release bulk transaction");
                    Ok(())
                }),
            )
            .await?;
        stop_at(&self.reply, "bulk reply").await;
        Ok(())
    }
}

#[derive(Default)]
struct Pruner;

#[async_trait::async_trait]
impl EventPruner for Pruner {
    async fn prune(&self, _: Caller, _: Retention) -> store::Result<Pruned> {
        panic!("no prune is scheduled in these scenarios")
    }
}

fn handlers(
    native: &Native,
    storage: Arc<dyn Storage>,
    expiry: Arc<dyn LeaseExpiry>,
    stop: &CancellationToken,
    saves: Arc<Saves>,
) -> Handlers {
    Handlers {
        storage,
        caller: native.caller.clone(),
        clock: native.clock.clone(),
        pruner: Arc::new(Pruner),
        retention: Retention::default(),
        expiry,
        wal: WalCheckpoint::new(
            native.store.clone(),
            native.caller.clone(),
            native.clock.clone(),
            stop.clone(),
            i64::MAX,
        ),
        due: saves,
    }
}

#[tokio::test]
async fn checked_expiry_commits_writer_due_while_the_bulk_reply_is_held() {
    let native = Native::new().await;
    let first = native.start("tsk_a").await;
    let second = native.start("tsk_b").await;
    let last_intent = native
        .store
        .transaction(native.caller.clone(), Lane::Maintenance, |unit| {
            let payload = IntentPayload::WorkspaceRemove {
                task: "expired".into(),
            };
            let at = -8 * 86_400_000;
            let mut last = 0;
            for _ in 0..MAX_ROWS {
                let intent = unit.add_intent(&payload, at)?;
                unit.finish_intent(intent.id, at)?;
                last = intent.id;
            }
            Ok(last)
        })
        .await
        .unwrap();

    let (entered, in_transaction) = oneshot::channel();
    let (release, hold) = std::sync::mpsc::channel();
    let bulk = Arc::new(Bulk {
        store: native.store.clone(),
        transaction: StdMutex::new(Some((entered, hold))),
        reply: Default::default(),
    });
    let (at_reply, _keep_reply_held) = arm(&bulk.reply, "bulk reply");
    let stop = CancellationToken::new();
    let binding = native.binding(&stop);
    let (answers, mut answered) = mpsc::unbounded_channel();
    let saves = Arc::new(Saves::default());
    let handlers = handlers(
        &native,
        bulk,
        Arc::new(Reported {
            binding: binding.clone(),
            answers,
        }),
        &stop,
        saves.clone(),
    );
    let driver = Driver::new(
        [(Job::PerformIntents, START), (Job::LeaseExpiry, WAKE)]
            .into_iter()
            .collect(),
    );
    let (stopped, expected) = tokio::join!(
        driver.run(&handlers, native.clock.as_ref(), stop.clone(), GRACE),
        async {
            within("the uncommitted SQLite batch", in_transaction)
                .await
                .unwrap();
            let snapshot = native.store.read(native.caller.clone()).await.unwrap();
            assert_eq!(
                snapshot.read_lease(&first.task).await.unwrap(),
                Some(first.clone())
            );
            assert!(snapshot.read_expiry_job().await.unwrap().is_none());
            assert!(snapshot.read_intent(last_intent).await.unwrap().is_some());
            drop(snapshot);
            // Release the single writer before making renewal eligible. The
            // Driver still has a pending bulk pass after the actual commit.
            release.send(()).unwrap();
            within("the committed bulk reply", at_reply).await.unwrap();
            native.clock.time.set_ms(WAKE);
            let expected = WAKE + WRITER_OFFSET + PERIOD_MS;
            assert_eq!(
                within("expiry beside held reply", answered.recv()).await,
                Some(Ok(expected))
            );
            let snapshot = native.store.read(native.caller.clone()).await.unwrap();
            for original in [first, second] {
                let renewed = snapshot.read_lease(&original.task).await.unwrap().unwrap();
                assert_eq!(renewed.epoch, original.epoch);
                assert_eq!(renewed.expires_at, WAKE + LEASE_MS);
            }
            assert!(snapshot.read_intent(last_intent).await.unwrap().is_none());
            let job = snapshot.read_expiry_job().await.unwrap().unwrap();
            assert_eq!(job.step, ExpiryStepKind::Complete);
            assert_eq!(job.due_at, Some(expected));
            binding.close();
            expected
        },
    );
    assert_eq!(stopped.due[&Job::LeaseExpiry], expected);
    assert_eq!(stopped.due[&Job::PerformIntents], START);
    assert_eq!(stopped.interrupted, BTreeSet::from([Job::PerformIntents]));
    assert!(saves.0.lock().unwrap().is_empty());
    native.close().await;
}

/// What the two fixtures hold before a renewal, and what one renewal at
/// `WAKE` leaves.
const UNRENEWED: i64 = START + LEASE_MS;
const RENEWED: i64 = WAKE + LEASE_MS;

/// Where the first renewal stands when the stop is raised.
#[derive(Clone, Copy, Debug, PartialEq)]
enum At {
    /// Running inside SQLite, so it commits.
    Running,
    /// Queued behind another unit, with the runtime shutting down too, so the
    /// writer's custody check rolls it back.
    Queued,
}

/// Two supervised members and a Driver pass whose first renewal is held in
/// SQLite while `how` stops it.
async fn stop_during_the_first_renewal(how: Stop, at: At) {
    retry_barrier_scene(async || {
        let native = Native::new().await;
        let seen = observe_stop_during_the_first_renewal(&native, how, at).await;
        native.close().await;
        seen
    })
    .await;
}

async fn observe_stop_during_the_first_renewal(native: &Native, how: Stop, at: At) -> Option<()> {
    let case = format!("{how:?} with the first renewal {at:?}");
    let first = native.start("tsk_a").await;
    let second = native.start("tsk_b").await;
    let stop = CancellationToken::new();
    let binding = native.binding(&stop);
    let saves = Arc::new(Saves::default());
    let handlers = handlers(
        native,
        native.store.clone(),
        binding.clone(),
        &stop,
        saves.clone(),
    );

    // Hold the writer: inside the first renewal, or in a unit ahead of it.
    let (release, running, ahead) = match at {
        At::Running => {
            let (entered, held) = oneshot::channel();
            let (release, hold) = std::sync::mpsc::channel();
            *native.clock.hold.lock().expect("renewal clock hold") = Some((entered, hold));
            (release, Some(held), None)
        }
        At::Queued => {
            let (release, ahead) = hold_writer(native.store.clone(), native.caller.clone()).await;
            (release, None, Some(ahead))
        }
    };
    let claims = native.handed.claims();
    native.clock.time.set_ms(WAKE);

    let driver = Driver::new([(Job::LeaseExpiry, WAKE)].into_iter().collect());
    let runtime = native.runtime.clone();
    let mut shutdown = std::pin::pin!(runtime.shutdown());
    let (stopped, ()) = tokio::join!(
        driver.run(&handlers, native.clock.as_ref(), stop.clone(), GRACE),
        async {
            match running {
                Some(running) => within("the first renewal in SQLite", running)
                    .await
                    .expect("the renewal entered the writer"),
                None => within("the first handoff", native.handed.past(claims)).await,
            }
            raise(how, &binding, &stop);
            if at == At::Queued {
                assert!(futures::poll!(&mut shutdown).is_pending());
            }
        },
    );
    assert_eq!(
        stopped.interrupted,
        BTreeSet::from([Job::LeaseExpiry]),
        "{case}"
    );
    assert_eq!(stopped.due[&Job::LeaseExpiry], WAKE, "{case}");

    // The admitted settlement is still awaited after the Driver has gone.
    let mut settled = std::pin::pin!(binding.settled());
    assert!(futures::poll!(&mut settled).is_pending(), "{case}");
    let expected = match at {
        At::Running => RENEWED,
        At::Queued => UNRENEWED,
    };
    // Shutdown goes on to end the runs and release their leases, so a queued
    // renewal is read while a unit behind it in its lane holds the writer.
    let (taken, behind) = std::sync::mpsc::channel();
    let (reopen, held_behind) = std::sync::mpsc::channel::<()>();
    let lane = native.store.clone();
    let mut barrier =
        std::pin::pin!(
            lane.transaction(native.caller.clone(), Lane::Claims, move |_| {
                let _ = taken.send(());
                let _ = held_behind.recv_timeout(GRACE);
                Ok(())
            },)
        );
    let initial = if at == At::Queued {
        Some(futures::poll!(&mut barrier))
    } else {
        None
    };
    release.send(()).expect("release the writer");
    if let Some(initial) = initial {
        if !entered_writer(behind, initial, &mut barrier, GRACE).await {
            let (joined, ()) = tokio::join!(ahead.expect("unit ahead"), async {
                shutdown.await;
                settled.await;
            });
            joined
                .expect("join the unit ahead")
                .expect("the unit ahead commits");
            return None;
        }
    } else {
        within("the admitted renewal settles", &mut settled).await;
    }
    assert_eq!(
        native.handed.claims() - claims,
        1,
        "{case}: one renewal was handed over"
    );
    assert_eq!(
        native.lease(&first.task).await.expires_at,
        expected,
        "{case}"
    );
    assert_eq!(
        native.lease(&second.task).await.expires_at,
        UNRENEWED,
        "{case}"
    );
    if at == At::Queued {
        reopen.send(()).expect("release the unit behind");
        within("the unit behind", barrier)
            .await
            .expect("the unit behind commits");
        // A polled shutdown is ahead in the pass lock's queue, so it has to be
        // driven before the settlement can be seen.
        within("the shutdown and settlement", async {
            shutdown.await;
            settled.await;
        })
        .await;
    }
    if let Some(ahead) = ahead {
        within("the unit ahead", ahead)
            .await
            .expect("join the unit ahead")
            .expect("the unit ahead commits");
    }

    // The same after every waiter is gone: nothing was handed over later.
    assert_eq!(native.handed.claims() - claims, 1, "{case}");
    let snapshot = native
        .store
        .read(native.caller.clone())
        .await
        .expect("open a snapshot");
    assert!(
        snapshot
            .read_expiry_job()
            .await
            .expect("read the expiry job")
            .is_none(),
        "{case}"
    );
    drop(snapshot);
    assert!(saves.0.lock().expect("saves").is_empty(), "{case}");
    Some(())
}

#[tokio::test]
async fn a_closed_binding_settles_the_first_renewal_and_hands_over_no_second() {
    stop_during_the_first_renewal(Stop::Close, At::Running).await;
}

#[tokio::test]
async fn a_cancelled_driver_token_settles_the_first_renewal_and_hands_over_no_second() {
    stop_during_the_first_renewal(Stop::Token, At::Running).await;
}

#[tokio::test]
async fn a_shutdown_after_a_stop_rolls_the_queued_renewal_back_and_hands_over_no_second() {
    for how in STOPS {
        stop_during_the_first_renewal(how, At::Queued).await;
    }
}

#[tokio::test]
async fn with_no_stop_the_driver_pass_renews_both_members_and_completes() {
    let native = Native::new().await;
    let first = native.start("tsk_a").await;
    let second = native.start("tsk_b").await;
    let stop = CancellationToken::new();
    let binding = native.binding(&stop);
    let (answers, mut answered) = mpsc::unbounded_channel();
    let saves = Arc::new(Saves::default());
    let handlers = handlers(
        &native,
        native.store.clone(),
        Arc::new(Reported {
            binding: binding.clone(),
            answers,
        }),
        &stop,
        saves.clone(),
    );
    let claims = native.handed.claims();
    native.clock.time.set_ms(WAKE);
    let expected = WAKE + WRITER_OFFSET + PERIOD_MS;
    let driver = Driver::new([(Job::LeaseExpiry, WAKE)].into_iter().collect());

    let (stopped, ()) = tokio::join!(
        driver.run(&handlers, native.clock.as_ref(), stop.clone(), GRACE),
        async {
            assert_eq!(
                within("the pass", answered.recv()).await,
                Some(Ok(expected))
            );
            binding.close();
        },
    );

    assert_eq!(stopped.due[&Job::LeaseExpiry], expected);
    assert_eq!(native.handed.claims() - claims, 2);
    for lease in [first, second] {
        assert_eq!(native.lease(&lease.task).await.expires_at, RENEWED);
    }
    let snapshot = native.store.read(native.caller.clone()).await.unwrap();
    let job = snapshot.read_expiry_job().await.unwrap().unwrap();
    assert_eq!(job.step, ExpiryStepKind::Complete);
    drop(snapshot);
    assert!(saves.0.lock().unwrap().is_empty());
    native.close().await;
}
