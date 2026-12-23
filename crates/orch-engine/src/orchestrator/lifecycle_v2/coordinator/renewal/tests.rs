use super::super::recovery::tests::expiry_storage::{FixtureStore, open};
use super::*;
use crate::container::{
    diagnostic_fixture::{Fixture, native_runtime_ports},
    held_launch::tests::{Seal, factory_for, real},
};
use crate::orchestrator::lifecycle_v2::coordinator::{Dependencies, Dispatch};
use orch_core::{
    clock::{Clock, iso_from_epoch_ms},
    process::NoopSpawnAdmission,
    store::{
        Caller, Lane, Principal, Storage, StorageExt,
        leases::{ClaimOutcome, LEASE_MS, Lease, NewLease},
    },
    test_support::{FakeSkillLoader, SeqIdGenerator, make_agent, make_task},
};
use orch_domain::{AgentStatus, TaskStatus, WorkspaceMode};
use std::sync::{
    Mutex,
    atomic::{AtomicI64, Ordering},
};
use std::time::Duration;

const START: i64 = 1_000;
const WAKE: i64 = START + 3 * LEASE_MS;

#[derive(Default)]
struct TestClock {
    now: AtomicI64,
    on_sample: Mutex<Option<Box<dyn FnOnce() + Send>>>,
}

impl Clock for TestClock {
    fn now_ms(&self) -> i64 {
        let now = self.now.load(Ordering::SeqCst);
        let hook = self.on_sample.lock().expect("clock sample hook").take();
        if let Some(hook) = hook {
            hook();
        }
        now
    }

    fn now_iso(&self) -> String {
        iso_from_epoch_ms(self.now_ms())
    }
}

struct Rig {
    _seal: Seal,
    fixture: Fixture,
    runtime: Arc<Runtime>,
    store: Arc<FixtureStore>,
    clock: Arc<TestClock>,
    caller: Caller,
}

impl Rig {
    async fn new() -> Self {
        Self::open(false).await
    }

    async fn open(expiry: bool) -> Self {
        let fixture = Fixture::new(if expiry { "memory" } else { "sqlite" }).await;
        let root = fixture.root.path();
        std::fs::create_dir(root.join(".orchestry")).expect("create the project fixture");
        let caller = Caller {
            project: "synthetic".into(),
            principal: Principal::Owner {
                identity: "daemon".into(),
            },
        };
        let clock = Arc::new(TestClock::default());
        clock.now.store(START, Ordering::SeqCst);
        let store = if expiry {
            open(root, clock.clone()).1
        } else {
            Arc::new(fixture.sqlite.clone().expect("SQLite fixture"))
        };
        let authority = Arc::new(
            Authority::begin(store.clone(), caller.clone())
                .await
                .expect("begin the fixture authority"),
        );
        let (manager, _, seal) = real(root);
        let ports = native_runtime_ports(root).await;
        let factory = Arc::new(factory_for(ports.process, manager.clone(), 2));
        let deps = Dependencies {
            storage: store.clone(),
            caller: caller.clone(),
            scratch: fixture.scratch.clone(),
            process: manager,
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
        let runtime = Arc::new(
            if expiry {
                Runtime::new_bound_r41(deps, ports.spool, authority).await
            } else {
                Runtime::new_bound(deps, ports.spool, authority).await
            }
            .expect("open the fixture lifecycle"),
        );
        Self {
            fixture,
            runtime,
            store,
            clock,
            caller,
            _seal: seal,
        }
    }

    async fn start(&self, task: &'static str) -> Lease {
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
                row.config.command =
                    Some(format!("printf ready > {task}.ready; exec /bin/sleep 120"));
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
        tokio::time::timeout(Duration::from_secs(60), async {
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

    async fn binding(&self, task: &str) -> orch_core::store::leases::restart::RestartBinding {
        let task = task.to_owned();
        self.store
            .transaction(self.caller.clone(), Lane::Claims, move |unit| {
                unit.get_restart_binding(&task)
            })
            .await
            .expect("read the current binding")
            .expect("the fixture binding exists")
    }

    // Keep the existing periodic renewal timer from servicing this jump.
    // A runnable task prevents time auto-advance while SQLite is on its writer.
    fn jump(&self) -> tokio::task::JoinSet<()> {
        tokio::time::pause();
        let mut keep_awake = tokio::task::JoinSet::new();
        keep_awake.spawn(async {
            loop {
                tokio::task::yield_now().await;
            }
        });
        self.clock.now.store(WAKE, Ordering::SeqCst);
        keep_awake
    }

    async fn close(self, keep_awake: tokio::task::JoinSet<()>) {
        drop(keep_awake);
        tokio::time::resume();
        self.runtime.shutdown().await;
        self.store.close().await.expect("close the fixture writer");
    }
}

#[tokio::test]
async fn expiry_captures_only_after_real_supervised_renewal_commits() {
    use super::super::expiry;
    use orch_core::store::expiry::ExpiryStepKind;
    use tokio::sync::{Mutex as AsyncMutex, oneshot};

    let rig = Rig::open(true).await;
    let before = rig.start("tsk_original").await;
    let binding_before = rig.binding(&before.task).await;
    let keep_awake = rig.jump();
    let authority = rig.runtime.authority.as_ref().unwrap();
    let writer = Arc::new(AsyncMutex::new(
        authority.open_expiry(rig.store.clone()).await.unwrap(),
    ));
    let (reached, ready) = oneshot::channel();
    let (release, resume) = oneshot::channel();
    *rig.runtime
        .before_expiry_capture
        .lock()
        .expect("expiry capture barrier") = Some((reached, resume));

    // Overflow in a real renewal transaction must leave the lease and D intact.
    rig.clock.now.store(i64::MAX, Ordering::SeqCst);
    let blocked = rig.runtime.expire(writer.clone()).await;
    assert!(matches!(
        blocked,
        Err(expiry::Error::Renewal(RenewalBlocked::Member {
            cause: RenewError::Store(StoreError::CounterExhausted),
            ..
        }))
    ));
    let view = rig.store.read(rig.caller.clone()).await.unwrap();
    assert_eq!(
        view.read_lease(&before.task).await.unwrap(),
        Some(before.clone())
    );
    assert!(view.read_expiry_job().await.unwrap().is_none());
    drop(view);
    assert_eq!(rig.binding(&before.task).await, binding_before);

    rig.clock.now.store(WAKE, Ordering::SeqCst);
    let runtime = rig.runtime.clone();
    let pass = runtime.expire(writer);
    tokio::pin!(pass);
    tokio::select! {
        result = &mut pass => panic!("expiry returned before capture: {result:?}"),
        reached = ready => reached.expect("expiry reached capture"),
    }
    let current = rig.lease(&before.task).await;
    assert!(same_lease(&current, &before));
    assert_eq!(current.expires_at, WAKE + LEASE_MS);
    let binding = rig.binding(&before.task).await;
    assert_eq!(binding.lease, current);
    assert_eq!(binding.session, authority.session.sequence);
    assert_eq!(binding.evidence, binding_before.evidence);
    assert!(rig.runtime.supervision(&before.task).is_some());
    release.send(()).unwrap();
    assert!(pass.await.unwrap());
    let view = rig.store.read(rig.caller.clone()).await.unwrap();
    assert_eq!(view.read_lease(&before.task).await.unwrap(), Some(current));
    let job = view.read_expiry_job().await.unwrap().unwrap();
    assert_eq!(job.step, ExpiryStepKind::Complete);
    assert_eq!(job.submission, 1);
    drop(view);
    rig.close(keep_awake).await;
}

#[tokio::test]
async fn a_clock_jump_does_not_expire_a_supervised_run() {
    let rig = Rig::new().await;
    let before = rig.start("tsk_original").await;
    let keep_awake = rig.jump();
    assert!(before.expires_at < rig.clock.now_ms());
    // The inactive consumer observes a fresh roster candidate at handoff.
    // E449 owns the real expiry job and its writer-side decision.
    let (current, eligible) = rig
        .runtime
        .after_supervised_renewal(
            || false,
            async || {
                let current = rig.lease(&before.task).await;
                let eligible = current.expires_at < rig.clock.now_ms();
                (current, eligible)
            },
        )
        .await
        .unwrap();
    rig.close(keep_awake).await;
    assert!(same_lease(&current, &before));
    assert!(
        !eligible,
        "expiry observed the old deadline after the UTC jump"
    );
    assert_eq!(current.expires_at, WAKE + LEASE_MS);
}

#[tokio::test]
async fn a_stale_owner_cannot_renew_the_replacement_or_open_expiry() {
    let rig = Rig::new().await;
    let before = rig.start("tsk_original").await;
    let keep_awake = rig.jump();
    let replacement = rig
        .fixture
        .storage
        .transaction(rig.caller.clone(), Lane::Entities, move |unit| {
            unit.release_lease(&before.task, &before.lineage, before.epoch)?;
            let ClaimOutcome::Granted(replacement) = unit.claim_lease(
                &NewLease {
                    task: before.task,
                    agent: before.agent,
                    run: "replacement".into(),
                },
                START,
            )?
            else {
                panic!("replacement must be granted")
            };
            Ok(replacement)
        })
        .await
        .unwrap();
    let result = rig
        .runtime
        .after_supervised_renewal(|| false, async || panic!("stale owner opened expiry"))
        .await;
    assert!(
        matches!(&result, Err(RenewalBlocked::Member { task, cause: RenewError::Store(StoreError::StaleEpoch) })
        if task == &replacement.task)
    );
    assert_eq!(rig.lease(&replacement.task).await, replacement);
    rig.close(keep_awake).await;
}

#[tokio::test]
async fn a_later_renewal_failure_keeps_prior_commit_and_blocks_expiry() {
    let rig = Rig::new().await;
    let first = rig.start("tsk_first").await;
    let second = rig.start("tsk_second").await;
    let keep_awake = rig.jump();
    let clock = rig.clock.clone();
    *rig.clock.on_sample.lock().unwrap() = Some(Box::new(move || {
        clock.now.store(i64::MAX, Ordering::SeqCst)
    }));

    let result = rig
        .runtime
        .after_supervised_renewal(|| false, async || panic!("partial renewal opened expiry"))
        .await;
    assert!(
        matches!(&result, Err(RenewalBlocked::Member { task, cause: RenewError::Store(StoreError::CounterExhausted) })
        if task == &second.task),
        "{result:?}"
    );
    assert_eq!(rig.lease(&first.task).await.expires_at, WAKE + LEASE_MS);
    assert_eq!(rig.lease(&second.task).await, second);
    rig.clock.now.store(WAKE, Ordering::SeqCst);
    rig.runtime
        .after_supervised_renewal(|| false, async || {})
        .await
        .unwrap();
    assert_eq!(rig.lease(&second.task).await.expires_at, WAKE + LEASE_MS);
    rig.close(keep_awake).await;
}

#[tokio::test]
async fn a_custody_change_during_traversal_blocks_expiry() {
    let rig = Rig::new().await;
    let before = rig.start("tsk_original").await;
    let keep_awake = rig.jump();
    let control = rig.runtime.cancels.lock().unwrap()[&before.task].clone();
    let seen = control.supervision().unwrap();
    let withdraw = control.clone();
    *rig.clock.on_sample.lock().unwrap() = Some(Box::new(move || {
        withdraw.supervision.lock().unwrap().take();
    }));

    let result = rig
        .runtime
        .after_supervised_renewal(
            || false,
            async || panic!("incomplete traversal opened expiry"),
        )
        .await;
    assert!(matches!(result, Err(RenewalBlocked::CustodyChanged)));
    assert_eq!(rig.lease(&before.task).await.expires_at, WAKE + LEASE_MS);
    *control.supervision.lock().unwrap() = Some(seen);
    rig.close(keep_awake).await;
}

#[tokio::test]
async fn a_second_clock_jump_invalidates_the_completed_renewals() {
    let rig = Rig::new().await;
    let before = rig.start("tsk_original").await;
    let keep_awake = rig.jump();
    let clock = rig.clock.clone();
    *rig.clock.on_sample.lock().unwrap() = Some(Box::new(move || {
        clock.now.store(WAKE + LEASE_MS + 1, Ordering::SeqCst);
    }));

    let result = rig
        .runtime
        .after_supervised_renewal(
            || false,
            async || panic!("an elapsed renewal opened expiry"),
        )
        .await;
    assert!(matches!(result, Err(RenewalBlocked::DeadlineElapsed)));
    assert_eq!(rig.lease(&before.task).await.expires_at, WAKE + LEASE_MS);
    rig.close(keep_awake).await;
}

type Visit = Box<dyn FnMut(&str)>;

tokio::task_local! {
    static FINAL_VISIT: std::cell::RefCell<Visit>;
}

pub(super) fn visited(task: &str) {
    let _ = FINAL_VISIT.try_with(|visit| (visit.borrow_mut())(task));
}

#[tokio::test]
async fn a_publication_after_its_roster_entry_was_read_blocks_handoff() {
    let rig = Rig::new().await;
    let original = rig.start("tsk_original").await;
    let keep_awake = rig.jump();
    let mut seen = rig
        .runtime
        .supervision(&original.task)
        .expect("original custody");
    let task = "tsk_pending";
    seen.lease.task = task.into();
    let pending = Arc::new(Control::new());
    rig.runtime
        .cancels
        .lock()
        .expect("roster")
        .insert(task.into(), pending.clone());
    let publications = rig.runtime.continuations.clone();
    let mut seen = Some(seen);
    let mut published = Vec::new();
    let result = FINAL_VISIT
        .scope(
            std::cell::RefCell::new(Box::new(move |visited| {
                if visited == task {
                    assert!(pending.supervision().is_none());
                    // The final scan already read this control as unpublished.
                    published.push(
                        publications
                            .publish_supervision(&pending, seen.take().expect("one final visit")),
                    );
                    assert!(pending.supervision().is_some());
                }
            })),
            rig.runtime.after_supervised_renewal(|| false, async || ()),
        )
        .await;
    assert!(
        matches!(result, Err(RenewalBlocked::CustodyChanged)),
        "{result:?}"
    );
    rig.runtime.cancels.lock().expect("roster").remove(task);
    rig.close(keep_awake).await;
}

/// Hold the real writer while the test polls the competing submissions.
async fn hold_writer(rig: &Rig) -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
    let (entered, waiting) = tokio::sync::oneshot::channel();
    let (open, release) = std::sync::mpsc::channel();
    let storage = rig.fixture.storage.clone();
    let caller = rig.caller.clone();
    let holder = tokio::spawn(async move {
        storage
            .transaction(caller, Lane::Entities, move |_| {
                entered.send(()).expect("test waits for writer");
                let _ = release.recv_timeout(Duration::from_secs(10));
                Ok(())
            })
            .await
            .expect("writer barrier transaction");
    });
    waiting.await.expect("writer entered the barrier");
    (open, holder)
}

#[derive(Clone, Copy, PartialEq)]
enum Stop {
    None,
    /// The real `shutdown`, polled up to its first wait.
    Shutdown,
    /// Only the closed flag, with every run token left alone.
    ClosedFlag,
    /// The second run's own token, cancelled without closing the runtime.
    SecondToken,
}

/// Where the first renewal stands when the stop is raised. The gate has not
/// seen its result in either case.
#[derive(Clone, Copy, PartialEq)]
enum At {
    Queued,
    Committed,
}

#[derive(Debug)]
struct TwoMembers {
    /// The gate's result, if it finished while the writer was held again.
    early: Option<Result<(), RenewalBlocked>>,
    later: Option<Result<(), RenewalBlocked>>,
    /// Deadlines while the writer is held again.
    first: i64,
    second: i64,
    /// The second deadline once nothing is held, where no run is being stopped.
    second_after: Option<i64>,
}

async fn raise(rig: &Rig, stop: Stop, shutdown: std::pin::Pin<&mut impl Future>) {
    match stop {
        Stop::None => {}
        Stop::Shutdown => assert!(futures::poll!(shutdown).is_pending()),
        Stop::ClosedFlag => rig.runtime.closed.store(true, Ordering::SeqCst),
        Stop::SecondToken => rig.runtime.cancels.lock().expect("roster")["tsk_second"]
            .cancellation()
            .cancel(),
    }
}

/// Two supervised members and one gate. A second barrier queued behind the first
/// renewal in its lane takes the writer as soon as that renewal settles, so a
/// gate still pending then has handed over another.
async fn renew_two_members(stop: Stop, at: At) -> TwoMembers {
    let rig = Rig::new().await;
    rig.start("tsk_first").await;
    rig.start("tsk_second").await;
    let keep_awake = rig.jump();
    let seen = {
        let (open, holder) = hold_writer(&rig).await;
        let mut gate = std::pin::pin!(rig.runtime.after_supervised_renewal(|| false, async || ()));
        assert!(futures::poll!(&mut gate).is_pending());
        let (entered, taken) = std::sync::mpsc::channel();
        let (reopen, release) = std::sync::mpsc::channel::<()>();
        let mut barrier = std::pin::pin!(rig.fixture.storage.transaction(
            rig.caller.clone(),
            Lane::Claims,
            move |_| {
                entered.send(()).expect("test waits for writer");
                let _ = release.recv_timeout(Duration::from_secs(10));
                Ok(())
            },
        ));
        assert!(futures::poll!(&mut barrier).is_pending());
        let mut shutdown = std::pin::pin!(rig.runtime.shutdown());
        if at == At::Queued {
            raise(&rig, stop, shutdown.as_mut()).await;
        }
        open.send(()).expect("release held writer");
        // Block the thread: nothing else runs before the renewal settles.
        taken
            .recv_timeout(Duration::from_secs(10))
            .expect("the writer is held again");
        if at == At::Committed {
            raise(&rig, stop, shutdown.as_mut()).await;
        }
        let early = match futures::poll!(&mut gate) {
            std::task::Poll::Ready(result) => Some(result),
            std::task::Poll::Pending => None,
        };
        let first = rig.lease("tsk_first").await.expires_at;
        let second = rig.lease("tsk_second").await.expires_at;
        reopen.send(()).expect("release second barrier");
        barrier.await.expect("second barrier commits");
        holder.await.expect("writer barrier joined");
        let later = match early {
            Some(_) => None,
            None => Some(gate.await),
        };
        let second_after = match stop {
            Stop::None | Stop::ClosedFlag => Some(rig.lease("tsk_second").await.expires_at),
            Stop::Shutdown | Stop::SecondToken => None,
        };
        if stop == Stop::Shutdown {
            tokio::time::resume();
            shutdown.await;
            tokio::time::pause();
        }
        TwoMembers {
            early,
            later,
            first,
            second,
            second_after,
        }
    };
    rig.close(keep_awake).await;
    seen
}

/// What an unrenewed two-member fixture still holds.
const UNRENEWED: i64 = START + LEASE_MS;
const RENEWED: i64 = WAKE + LEASE_MS;

#[tokio::test]
async fn with_no_stop_the_second_renewal_follows_the_first() {
    let seen = renew_two_members(Stop::None, At::Committed).await;
    assert!(seen.early.is_none(), "{seen:?}");
    assert!(matches!(seen.later, Some(Ok(()))), "{seen:?}");
    assert_eq!((seen.first, seen.second), (RENEWED, UNRENEWED));
    assert_eq!(seen.second_after, Some(RENEWED));
}

#[tokio::test]
async fn a_shutdown_after_the_first_commit_hands_over_no_second() {
    let seen = renew_two_members(Stop::Shutdown, At::Committed).await;
    assert!(
        matches!(seen.early, Some(Err(RenewalBlocked::Unavailable))),
        "{seen:?}"
    );
    assert_eq!((seen.first, seen.second), (RENEWED, UNRENEWED));
}

// The writer's own custody check refuses a cancelled run, so the renewal that
// was still queued rolls back.
#[tokio::test]
async fn a_shutdown_while_the_first_renewal_is_queued_renews_nothing() {
    let seen = renew_two_members(Stop::Shutdown, At::Queued).await;
    assert!(
        matches!(&seen.early, Some(Err(RenewalBlocked::Member {
            task,
            cause: RenewError::Store(StoreError::StaleEpoch),
        })) if task == "tsk_first"),
        "{seen:?}"
    );
    assert_eq!((seen.first, seen.second), (UNRENEWED, UNRENEWED));
}

#[tokio::test]
async fn a_closed_runtime_settles_the_queued_renewal_and_hands_over_no_more() {
    let seen = renew_two_members(Stop::ClosedFlag, At::Queued).await;
    assert!(
        matches!(seen.early, Some(Err(RenewalBlocked::Unavailable))),
        "{seen:?}"
    );
    assert_eq!((seen.first, seen.second), (RENEWED, UNRENEWED));
    assert_eq!(seen.second_after, Some(UNRENEWED));
}

#[tokio::test]
async fn a_cancelled_member_token_is_not_handed_to_the_writer() {
    let seen = renew_two_members(Stop::SecondToken, At::Committed).await;
    assert!(
        matches!(seen.early, Some(Err(RenewalBlocked::CustodyChanged))),
        "{seen:?}"
    );
    assert_eq!((seen.first, seen.second), (RENEWED, UNRENEWED));
}

#[tokio::test]
async fn supervised_renewal_precedes_an_already_queued_entity_write() {
    let rig = Rig::new().await;
    let before = rig.start("tsk_original").await;
    let keep_awake = rig.jump();
    {
        let (open, holder) = hold_writer(&rig).await;
        let task = before.task.clone();
        let mut entity = std::pin::pin!(rig.fixture.storage.transaction(
            rig.caller.clone(),
            Lane::Entities,
            move |unit| {
                let expiry = unit.get_lease(&task)?.expect("lease exists").expires_at;
                let mut row = make_task();
                row.id = "tsk_queued_entity".into();
                unit.create(Entity::Task(Box::new(row)))?;
                Ok(expiry)
            },
        ));
        let mut gate = std::pin::pin!(rig.runtime.after_supervised_renewal(|| false, async || ()));
        // Both submissions reach SQLite's receipt await on the first poll.
        assert!(futures::poll!(&mut entity).is_pending());
        assert!(futures::poll!(&mut gate).is_pending());
        open.send(()).expect("release held writer");
        let observed = entity.await.expect("entity write commits");
        gate.await.expect("handoff");
        holder.await.expect("writer barrier joined");
        assert_eq!(
            observed,
            WAKE + LEASE_MS,
            "renewal precedes the queued entity write"
        );
    }
    rig.close(keep_awake).await;
}

#[tokio::test]
async fn queued_periodic_renewal_uses_writer_time_after_the_gate_renewal() {
    let rig = Rig::new().await;
    let before = rig.start("tsk_original").await;
    let keep_awake = rig.jump();
    rig.clock.now.store(START, Ordering::SeqCst);
    let task = before.task.clone();
    let evidence = rig
        .fixture
        .storage
        .transaction(rig.caller.clone(), Lane::Entities, move |unit| {
            Ok(unit
                .get_restart_binding(&task)?
                .expect("restart binding")
                .evidence)
        })
        .await
        .expect("read the periodic renewal identity");
    {
        let (open, holder) = hold_writer(&rig).await;
        let authority = rig.runtime.renewal_authority().expect("live authority");
        let clock = rig.clock.clone();
        let mut gate = std::pin::pin!(rig.runtime.after_supervised_renewal(|| false, async || ()));
        let mut periodic =
            std::pin::pin!(
                authority.renew_with_time(before.clone(), evidence, move || clock.now_ms(),)
            );
        assert!(futures::poll!(&mut gate).is_pending());
        assert!(futures::poll!(&mut periodic).is_pending());
        rig.clock.now.store(WAKE, Ordering::SeqCst);
        let clock = rig.clock.clone();
        *rig.clock.on_sample.lock().expect("install clock hook") = Some(Box::new(move || {
            // The first writer sample belongs to the gate. The periodic
            // renewal must observe the next value, after the gate's sample.
            clock.now.store(WAKE + 1, Ordering::SeqCst);
        }));
        open.send(()).expect("release held writer");
        let periodic_result = periodic.await.expect("periodic renewal commits");
        gate.await.expect("handoff");
        holder.await.expect("writer barrier joined");
        assert_eq!(
            periodic_result.expires_at,
            WAKE + 1 + LEASE_MS,
            "queued periodic renewal used stale UTC or ran before the gate"
        );
        assert_eq!(rig.lease(&before.task).await, periodic_result);
    }
    rig.close(keep_awake).await;
}

#[tokio::test]
async fn equality_preserves_the_lease_and_defers_the_handoff() {
    let rig = Rig::new().await;
    let before = rig.start("tsk_original").await;
    let keep_awake = rig.jump();
    let clock = rig.clock.clone();
    *rig.clock.on_sample.lock().expect("install clock hook") = Some(Box::new(move || {
        clock.now.store(WAKE + LEASE_MS, Ordering::SeqCst);
    }));
    let result = rig
        .runtime
        .after_supervised_renewal(|| false, async || ())
        .await;
    let deadline = rig.lease(&before.task).await.expires_at;
    let now = rig.clock.now_ms();
    assert_eq!(deadline, now);
    assert!(deadline >= now, "strict expiry preserves equality");
    assert!(
        matches!(result, Err(RenewalBlocked::DeadlineElapsed)),
        "{result:?}"
    );
    rig.close(keep_awake).await;
}
