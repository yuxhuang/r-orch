//! #935: each snapshot open after the claim goes again when the port refuses it
//! once, repeating nothing else, and cancellation or shutdown ends the wait.
use super::*;
use crate::container::held_launch::HoldGate;
use crate::orchestrator::lifecycle_v2::assembly::typed::Settled;
use crate::orchestrator::lifecycle_v2::read_open;
use futures::FutureExt;
use std::panic::AssertUnwindSafe;
use std::sync::OnceLock;

/// What happens to the run while the refused open waits.
#[derive(Clone, Copy, PartialEq)]
enum During {
    Nothing,
    Cancel,
    /// The test shuts the lifecycle down, which stops a pending disposal.
    Shutdown,
}

/// The bound runtime's storage, counting each place's opens and refusing the
/// first open of one of them.
struct Sites {
    inner: Arc<dyn Storage>,
    refused: Option<&'static str>,
    during: During,
    /// Answer the `Running` publication with a lost receipt after it committed.
    lose_publication: bool,
    claims: AtomicUsize,
    opens: std::sync::Mutex<BTreeMap<&'static str, usize>>,
    control: Arc<OnceLock<Arc<Control>>>,
    refusal: Arc<tokio::sync::Notify>,
}

impl Sites {
    /// The publication is the second Claims write; the first is the claim.
    fn lost(&self, lane: Lane) -> bool {
        lane == Lane::Claims
            && self.claims.fetch_add(1, Ordering::SeqCst) == 1
            && self.lose_publication
    }
}

fn lost_receipt() -> StoreError {
    StoreError::Backend(orch_core::Error::other("lost receipt"))
}

#[async_trait::async_trait]
impl Storage for Sites {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        if let Ok(site) = read_open::SITE.try_with(|site| *site) {
            let open = {
                let mut opens = self.opens.lock().unwrap();
                let count = opens.entry(site).or_default();
                *count += 1;
                *count
            };
            if self.refused == Some(site) && open == 1 {
                if self.during == During::Cancel {
                    assert!(self.control.get().expect("dispatch control").cancel());
                }
                self.refusal.notify_one();
                return Err(StoreError::Backend(orch_core::Error::other("overloaded")));
            }
        }
        self.inner.read(caller).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        let lost = self.lost(lane);
        self.inner.write(caller, lane, work).await?;
        if lost { Err(lost_receipt()) } else { Ok(()) }
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let lost = self.lost(lane);
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await?;
        if lost { Err(lost_receipt()) } else { Ok(()) }
    }
}

struct Ran {
    settled: Settled,
    opens: BTreeMap<&'static str, usize>,
    task: TaskStatus,
    runs: Vec<orch_domain::RunStatus>,
    /// The child's commit reached the project's checkout.
    merged: bool,
    worktree_kept: bool,
    criteria_commands: usize,
}

#[derive(Clone, Copy)]
struct Scenario {
    /// One lint criterion; without it the merge rests on preapproval.
    criteria: bool,
    lose_publication: bool,
    refused: Option<&'static str>,
    during: During,
}

const CLEAN: Scenario = Scenario {
    criteria: true,
    lose_publication: false,
    refused: None,
    during: During::Nothing,
};

/// One approved run in a task worktree, through criteria, merge and removal.
async fn complete(scenario: Scenario) -> Ran {
    use std::os::unix::fs::PermissionsExt;

    let fixture = BoundFixture::new();
    fixture.init_git();
    let root = fixture.root.path().to_path_buf();
    let npm = root.join("npm");
    std::fs::write(&npm, "#!/bin/sh\nprintf 'x' >> \"$HOME/criteria.runs\"\n").unwrap();
    std::fs::set_permissions(&npm, std::fs::Permissions::from_mode(0o700)).unwrap();
    let (gate, mut held) = HoldGate::new();
    let control = Arc::new(OnceLock::new());
    let refusal = Arc::new(tokio::sync::Notify::new());
    let installed = Arc::new(OnceLock::new());
    let slot = installed.clone();
    let (dispatched, wait) = (control.clone(), refusal.clone());
    *fixture.probe.install.lock().unwrap() = Some(Box::new(move |deps, spool| {
        let storage = Arc::new(Sites {
            inner: deps.storage.clone(),
            refused: scenario.refused,
            during: scenario.during,
            lose_publication: scenario.lose_publication,
            claims: AtomicUsize::new(0),
            opens: Default::default(),
            control: dispatched,
            refusal: wait,
        });
        deps.storage = storage.clone();
        assert!(slot.set(storage).is_ok());
        spool
    }));
    let observed = control.clone();
    fixture.probe.controls.lock().unwrap().insert(
        ORIGINAL_TASK.into(),
        Box::new(move |dispatch| assert!(observed.set(dispatch.clone()).is_ok())),
    );
    let (owner, _) = fixture.build(Some(gate)).await;
    let criteria = scenario.criteria;
    owner
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let request = child_request(ORIGINAL_TASK);
            let mut task = orch_core::test_support::make_task();
            task.id = request.task;
            task.status = TaskStatus::Todo;
            task.assignee = None;
            task.attempts = 0;
            task.review_criteria = criteria.then(|| vec![orch_domain::ReviewCriterion::Lint]);
            task.workspace_mode = Some(orch_domain::WorkspaceMode::Worktree);
            unit.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = request.agent;
            agent.adapter = "shell".into();
            agent.status = orch_domain::AgentStatus::Idle;
            agent.current_task = None;
            agent.config.approval_policy = Some(ApprovalPolicy::Auto);
            agent.config.command = Some(
                "printf body > child-output; /usr/bin/git add child-output; \
                 /usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid \
                 commit -m child >/dev/null"
                    .into(),
            );
            unit.create(Entity::Agent(Box::new(agent)))?;
            unit.create(Entity::Config(orch_core::store::ConfigEntry {
                key: "preapproval".into(),
                value: "true".into(),
            }))?;
            Ok(())
        })
        .await
        .unwrap();
    let run = AssertUnwindSafe(async {
        let job = owner
            .lifecycle
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .unwrap();
        let result = job.wait();
        tokio::pin!(result);
        let mut shut_down = false;
        let settled = loop {
            tokio::select! {
                Some(launch) = held.recv() => launch.proceed(),
                _ = refusal.notified(), if scenario.during == During::Shutdown && !shut_down => {
                    shut_down = true;
                    owner.lifecycle.shutdown().await;
                }
                result = &mut result => break result.unwrap(),
            }
        };
        let storage = installed.get().expect("the bound storage");
        let opens = storage.opens.lock().unwrap().clone();
        let view = owner.storage.read(caller()).await.unwrap();
        let task = match view.get(EntityKind::Task, ORIGINAL_TASK).await.unwrap() {
            Some(Record {
                entity: Entity::Task(task),
                ..
            }) => task.status,
            other => panic!("{other:?}"),
        };
        let runs = view
            .list(
                &Filter::Runs {
                    task: Some(ORIGINAL_TASK.into()),
                    agent: None,
                    finished_since: None,
                },
                &PageRequest::default(),
            )
            .await
            .unwrap()
            .items
            .into_iter()
            .map(|row| match row.entity {
                Entity::Run(run) => run.status,
                other => panic!("{other:?}"),
            })
            .collect();
        Ran {
            settled: settled.typed(),
            opens,
            task,
            runs,
            merged: root.join("child-output").exists(),
            worktree_kept: root
                .join(".orchestry/workspaces")
                .join(ORIGINAL_TASK)
                .exists(),
            criteria_commands: std::fs::read(root.join("criteria.runs"))
                .map(|runs| runs.len())
                .unwrap_or(0),
        }
    })
    .catch_unwind();
    let outcome = tokio::time::timeout(HANG_GUARD, run).await;
    tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .unwrap();
    fixture.close(owner).await;
    outcome
        .expect("completion scenario timed out")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic))
}

/// Refuse the first open at `site` and require the clean run's effects, each
/// once, with exactly one more open there and no other change.
async fn refused_once(site: &'static str, scenario: Scenario) {
    let clean = complete(scenario).await;
    assert!(
        matches!(clean.settled, Settled::Finished(_)),
        "{:?}",
        clean.settled
    );
    assert_eq!(
        (clean.task, clean.worktree_kept, clean.merged),
        (TaskStatus::Done, false, true)
    );
    let ran = complete(Scenario {
        refused: Some(site),
        ..scenario
    })
    .await;
    assert!(
        matches!(ran.settled, Settled::Finished(_)),
        "{site}: {:?}",
        ran.settled
    );
    let mut expected = clean.opens.clone();
    *expected
        .get_mut(site)
        .unwrap_or_else(|| panic!("{site} never opened: {:?}", clean.opens)) += 1;
    assert_eq!(ran.opens, expected, "{site}");
    assert_eq!(
        (ran.task, ran.worktree_kept, ran.merged, &ran.runs),
        (clean.task, clean.worktree_kept, clean.merged, &clean.runs),
        "{site}"
    );
    assert_eq!(ran.criteria_commands, clean.criteria_commands, "{site}");
}

/// Refuse the first open at `site` and end the wait before its second attempt.
async fn ended_while_waiting(site: &'static str, during: During, scenario: Scenario) -> Ran {
    let ran = complete(Scenario {
        refused: Some(site),
        during,
        ..scenario
    })
    .await;
    assert_eq!(ran.opens.get(site), Some(&1), "{site}: {:?}", ran.opens);
    ran
}

const PREAPPROVED: Scenario = Scenario {
    criteria: false,
    ..CLEAN
};

#[tokio::test]
async fn a_refused_capture_open_goes_again() {
    refused_once("capture", CLEAN).await;
}
#[tokio::test]
async fn a_refused_criteria_open_goes_again() {
    refused_once("criteria", CLEAN).await;
}
#[tokio::test]
async fn a_refused_criterion_open_goes_again() {
    refused_once("criterion", CLEAN).await;
}
#[tokio::test]
async fn a_refused_open_with_a_held_criterion_goes_again() {
    refused_once("criterion-release", CLEAN).await;
}
#[tokio::test]
async fn a_refused_criteria_persist_open_goes_again() {
    refused_once("criteria-persist", CLEAN).await;
}
#[tokio::test]
async fn a_refused_workspace_open_goes_again() {
    refused_once("workspace", CLEAN).await;
}
#[tokio::test]
async fn a_refused_merge_authorization_open_goes_again() {
    refused_once("merge", CLEAN).await;
}
#[tokio::test]
async fn a_refused_preapproval_open_goes_again() {
    refused_once("preapproval", PREAPPROVED).await;
}
#[tokio::test]
async fn a_refused_disposal_intent_open_goes_again() {
    refused_once("intent", CLEAN).await;
}
#[tokio::test]
async fn a_refused_cleanup_open_goes_again() {
    refused_once("cleanup", CLEAN).await;
}
#[tokio::test]
async fn a_refused_reconciliation_open_goes_again() {
    refused_once(
        "reconcile",
        Scenario {
            lose_publication: true,
            ..CLEAN
        },
    )
    .await;
}

#[tokio::test]
async fn a_cancel_ends_each_completion_wait_before_the_merge() {
    for (site, scenario) in [
        ("capture", CLEAN),
        ("criteria", CLEAN),
        ("criterion", CLEAN),
        ("criterion-release", CLEAN),
        ("criteria-persist", CLEAN),
        ("workspace", CLEAN),
        ("merge", CLEAN),
        ("preapproval", PREAPPROVED),
    ] {
        let ran = ended_while_waiting(site, During::Cancel, scenario).await;
        assert_eq!(
            (ran.task, ran.worktree_kept, ran.merged),
            (TaskStatus::Cancelled, true, false),
            "{site}: {:?}",
            ran.settled
        );
    }
}

#[tokio::test]
async fn a_cancel_ends_the_reconciliation_wait_without_a_release() {
    let ran = ended_while_waiting(
        "reconcile",
        During::Cancel,
        Scenario {
            lose_publication: true,
            ..CLEAN
        },
    )
    .await;
    assert_eq!(ran.runs, [RunStatus::Cancelled]);
    assert_eq!((ran.merged, ran.criteria_commands), (false, 0));
}

#[tokio::test]
async fn a_shutdown_ends_each_disposal_wait() {
    for site in ["intent", "cleanup"] {
        let ran = ended_while_waiting(site, During::Shutdown, CLEAN).await;
        // The finish and the merge are committed; the removal is left pending.
        assert_eq!(
            (ran.task, ran.worktree_kept, ran.merged),
            (TaskStatus::Done, true, true),
            "{site}: {:?}",
            ran.settled
        );
    }
}

/// An unbound runtime confirms its own publication with a plain readback.
async fn unbound(
    refused: Option<&'static str>,
    cancel: bool,
) -> (Arc<std::result::Result<Outcome, Error>>, usize, bool) {
    let f = Fixture::new("sqlite").await;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let lineage = f
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            let mut task = orch_core::test_support::make_task();
            task.id = "tsk_rt00001".into();
            task.status = TaskStatus::Todo;
            task.assignee = None;
            task.attempts = 0;
            task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
            unit.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = "agent".into();
            agent.adapter = "shell".into();
            agent.status = orch_domain::AgentStatus::Idle;
            agent.current_task = None;
            agent.config.command = Some("printf x >> marker".into());
            unit.create(Entity::Agent(Box::new(agent)))?;
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: "probe".into(),
                    agent: "probe".into(),
                    run: "probe".into(),
                },
                0,
            )?
            else {
                panic!("lineage probe refused")
            };
            unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            Ok(lease.lineage)
        })
        .await
        .unwrap();
    let storage = Arc::new(Sites {
        inner: f.storage.clone(),
        refused,
        during: During::Nothing,
        lose_publication: false,
        claims: AtomicUsize::new(0),
        opens: Default::default(),
        control: Default::default(),
        refusal: Default::default(),
    });
    let (manager, work, _seal) = real(root.path());
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
    let factory = Arc::new(factory_for(ports.process, manager.clone(), 2));
    let runtime = Arc::new(
        Runtime::new(
            Dependencies {
                normal: None,
                inbound: None,
                storage: storage.clone(),
                caller: caller(),
                scratch: f.scratch.clone(),
                process: manager.clone(),
                factory,
                workspace: ports.workspace,
                admission: Arc::new(orch_core::process::NoopSpawnAdmission),
                config: orch_domain::default_config(),
                templates: ports.templates,
                skills: Arc::new(FakeSkillLoader::new()),
                clock: Arc::new(FixedClock::new()),
                ids: Arc::new(SeqIdGenerator::new()),
                events: Arc::new(crate::events::EventBus::new()),
                drop_completion_workspace: false,
            },
            ports.spool,
            lineage,
        )
        .unwrap(),
    );
    let dispatch = Dispatch {
        task: "tsk_rt00001".into(),
        agent: "agent".into(),
        key: "synthetic-unbound-read".into(),
        explicit: false,
    };
    let job = runtime.dispatch(dispatch).await.unwrap();
    let settled = tokio::time::timeout(HANG_GUARD, async {
        let result = job.wait();
        tokio::pin!(result);
        loop {
            tokio::select! {
                _ = storage.refusal.notified(), if cancel => {
                    assert!(runtime.cancel("tsk_rt00001").await);
                }
                result = &mut result => break result.unwrap(),
            }
        }
    })
    .await
    .expect("unbound scenario timed out");
    assert_eq!(runtime.shutdown().await.active, 0);
    drop(work);
    let opens = storage
        .opens
        .lock()
        .unwrap()
        .get("unbound")
        .copied()
        .unwrap_or(0);
    let released = root.path().join("marker").exists();
    (settled, opens, released)
}

#[tokio::test]
async fn a_refused_unbound_verification_open_goes_again() {
    let (settled, opens, released) = unbound(None, false).await;
    assert!(
        matches!(settled.as_ref(), Ok(Outcome::Finished(_))),
        "{settled:?}"
    );
    assert_eq!((opens, released), (1, true));
    let (settled, opens, released) = unbound(Some("unbound"), false).await;
    assert!(
        matches!(settled.as_ref(), Ok(Outcome::Finished(_))),
        "{settled:?}"
    );
    assert_eq!((opens, released), (2, true));
}

#[tokio::test]
async fn a_cancel_ends_the_unbound_verification_wait_without_a_release() {
    let (settled, opens, released) = unbound(Some("unbound"), true).await;
    assert_eq!((opens, released), (1, false), "{settled:?}");
}

/// Refuses every open.
struct Closed(AtomicUsize);

#[async_trait::async_trait]
impl Storage for Closed {
    async fn read(&self, _: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.0.fetch_add(1, Ordering::SeqCst);
        Err(StoreError::Backend(orch_core::Error::other("overloaded")))
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> orch_core::store::Result<()> {
        unreachable!("an open writes nothing")
    }
    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        unreachable!("an open writes nothing")
    }
}

#[tokio::test(start_paused = true)]
async fn the_opens_of_one_operation_share_its_window() {
    let storage = Closed(AtomicUsize::new(0));
    let cancellation = CancellationToken::new();
    let mut window = read_open::Window::default();
    let began = tokio::time::Instant::now();
    // The second open is made once, and not waited out: the window is spent.
    for opens in [60, 61] {
        let answer = read_open::open(
            &storage,
            &caller(),
            "shared",
            &mut window,
            &cancellation,
            None,
        )
        .await;
        assert!(matches!(answer, Err(read_open::OpenError::Failed(_))));
        assert_eq!(storage.0.load(Ordering::SeqCst), opens);
    }
    assert_eq!(began.elapsed(), Duration::from_secs(59));
}

#[tokio::test(start_paused = true)]
async fn a_check_of_a_waited_for_view_is_cut_at_the_window_end() {
    let began = tokio::time::Instant::now();
    let until = began + Duration::from_secs(5);
    let overloaded = |answer: std::result::Result<(), start::StartError>| matches!(answer, Err(start::StartError::Store(StoreError::Backend(cause))) if cause.to_string() == "overloaded");
    assert!(preparing::within(until, async { Ok(()) }).await.is_ok());
    assert!(overloaded(
        preparing::within(until, std::future::pending()).await
    ));
    assert_eq!(began.elapsed(), Duration::from_secs(5));
    // An answer that is ready, but only now that the window has ended.
    assert!(overloaded(preparing::within(until, async { Ok(()) }).await));
}

/// One place's open, refused while armed; `hook` runs at each refusal.
struct Stuck {
    inner: Arc<dyn Storage>,
    site: &'static str,
    armed: std::sync::atomic::AtomicBool,
    /// Refusals before the open is let through again.
    refusals: AtomicUsize,
    refused: tokio::sync::Notify,
    opens: AtomicUsize,
    hook: Box<dyn Fn() + Send + Sync>,
}

#[async_trait::async_trait]
impl Storage for Stuck {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        if read_open::SITE.try_with(|site| *site) == Ok(self.site)
            && self.armed.load(Ordering::SeqCst)
        {
            let open = self.opens.fetch_add(1, Ordering::SeqCst);
            if open < self.refusals.load(Ordering::SeqCst) {
                (self.hook)();
                self.refused.notify_one();
                return Err(StoreError::Backend(orch_core::Error::other("overloaded")));
            }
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
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

/// The bound fixture over a `Stuck` store, with a clock the test can move.
fn stuck(
    fixture: &BoundFixture,
    site: &'static str,
    refusals: usize,
    hook: impl Fn(&FixedClock) + Send + Sync + 'static,
) -> (Arc<OnceLock<Arc<Stuck>>>, Arc<FixedClock>) {
    let installed = Arc::new(OnceLock::new());
    let slot = installed.clone();
    let clock = Arc::new(FixedClock::new());
    let (engine_clock, moved) = (clock.clone(), clock.clone());
    *fixture.probe.install.lock().unwrap() = Some(Box::new(move |deps, spool| {
        let storage = Arc::new(Stuck {
            inner: deps.storage.clone(),
            site,
            armed: Default::default(),
            refusals: AtomicUsize::new(refusals),
            refused: Default::default(),
            opens: Default::default(),
            hook: Box::new(move || hook(&moved)),
        });
        deps.storage = storage.clone();
        deps.clock = engine_clock;
        assert!(slot.set(storage).is_ok());
        spool
    }));
    (installed, clock)
}

/// A finished run's wait for the gate is capped, and a start's retries could
/// spend all of it: the start gives up its wait, and the gate, as soon as that
/// run asks for it.
#[tokio::test]
async fn a_backoff_that_holds_the_gate_gives_way_to_a_finished_run() {
    let fixture = BoundFixture::new();
    let root = fixture.root.path().to_path_buf();
    let (installed, _) = stuck(&fixture, "events", usize::MAX, |_| {});
    let (gate, mut held) = HoldGate::new();
    let (owner, _) = fixture.build(Some(gate)).await;
    seed_bound_children(owner.storage.as_ref()).await;
    let scenario = AssertUnwindSafe(async {
        let first = owner
            .lifecycle
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .unwrap();
        held.recv().await.unwrap().proceed();
        marker(&root, "original.ready", b"ready").await;

        let storage = installed.get().expect("the bound storage");
        storage.armed.store(true, Ordering::SeqCst);
        let second = owner
            .lifecycle
            .dispatch(child_request(COMPETING_TASK))
            .await
            .unwrap();
        storage.refused.notified().await;
        std::fs::write(root.join("original.exit"), []).unwrap();
        // Both answer long before the second start's window would end.
        let (first, second) = tokio::time::timeout(Duration::from_secs(30), async {
            tokio::join!(first.wait(), second.wait())
        })
        .await
        .expect("a run waited behind another start's retries");
        let first = first.unwrap();
        assert!(
            matches!(first.typed(), Settled::Finished(_)) && !first.failed(),
            "{:?}",
            first.typed()
        );
        // The start that gave up is settled by its own finish: a failed run,
        // not a failed worker.
        let second = second.unwrap();
        assert!(
            matches!(second.typed(), Settled::Finished(_)) && !second.failed(),
            "{:?}",
            second.typed()
        );
        assert!(storage.opens.load(Ordering::SeqCst) < 30);
        let view = owner.storage.read(caller()).await.unwrap();
        // The second run kept its claim until its own settlement released it.
        assert!(view.read_lease(COMPETING_TASK).await.unwrap().is_none());
    })
    .catch_unwind();
    let outcome = tokio::time::timeout(HANG_GUARD, scenario).await;
    std::fs::write(root.join("original.exit"), []).unwrap();
    tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .unwrap();
    fixture.close(owner).await;
    outcome
        .expect("two-run scenario timed out")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
}

/// The prompt a run gets when the open before it was refused `refusals` times,
/// each refusal moving the clock past the expiry of one context entry and one
/// message.
async fn prompt_after(refusals: usize) -> String {
    let fixture = BoundFixture::new();
    let (installed, clock) = stuck(&fixture, "prompt", refusals, |clock| {
        clock.advance_ms(60_000);
    });
    let (gate, mut held) = HoldGate::new();
    let (owner, _) = fixture.build(Some(gate)).await;
    seed_bound_children(owner.storage.as_ref()).await;
    let expires = orch_core::clock::iso_from_epoch_ms(clock.now_ms() + 30_000);
    let request = child_request(ORIGINAL_TASK);
    owner
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.create(Entity::Context(orch_core::storage::ContextEntry {
                key: "short-lived".into(),
                value: "synthetic-expiring-context".into(),
                created_at: "2026-01-01T00:00:00.000Z".into(),
                updated_at: "2026-01-01T00:00:00.000Z".into(),
                ttl_ms: None,
                expires_at: Some(expires.clone()),
            }))?;
            unit.create(Entity::Message(Box::new(orch_domain::Message {
                id: "msg_expiring01".into(),
                channel: orch_domain::MessageChannel::Direct,
                from_agent_id: "lead".into(),
                to_agent_id: Some(request.agent),
                subject: "s".into(),
                body: "synthetic-expiring-mail".into(),
                created_at: "2026-01-01T00:00:00.000Z".into(),
                expires_at: Some(expires),
                status: orch_domain::MessageStatus::Pending,
                delivered_at: None,
                team_id: None,
                reply_to: None,
            })))?;
            Ok(())
        })
        .await
        .unwrap();
    installed
        .get()
        .expect("the bound storage")
        .armed
        .store(true, Ordering::SeqCst);
    let job = owner
        .lifecycle
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .unwrap();
    std::fs::write(fixture.root.path().join("original.exit"), []).unwrap();
    held.recv().await.unwrap().proceed();
    job.wait().await.unwrap();
    let view = owner.storage.read(caller()).await.unwrap();
    let runs = view
        .list(
            &Filter::Runs {
                task: Some(ORIGINAL_TASK.into()),
                agent: None,
                finished_since: None,
            },
            &PageRequest::default(),
        )
        .await
        .unwrap()
        .items;
    let [
        Record {
            entity: Entity::Run(run),
            ..
        },
    ] = runs.as_slice()
    else {
        panic!("{runs:?}")
    };
    let prompt = run.prompt.clone();
    drop(view);
    tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .unwrap();
    fixture.close(owner).await;
    prompt
}

#[tokio::test]
async fn nothing_that_expired_while_the_prompt_open_waited_is_delivered() {
    let immediate = prompt_after(0).await;
    assert!(
        immediate.contains("synthetic-expiring-context")
            && immediate.contains("synthetic-expiring-mail"),
        "{immediate}"
    );
    let waited = prompt_after(1).await;
    assert!(
        !waited.contains("synthetic-expiring-context")
            && !waited.contains("synthetic-expiring-mail"),
        "{waited}"
    );
}
