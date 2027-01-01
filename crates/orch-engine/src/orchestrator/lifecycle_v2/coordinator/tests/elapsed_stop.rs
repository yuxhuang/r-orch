//! The elapsed-stop contract (E148) over a scripted byte source below the real
//! guard. Only the cases that need no child and no all-table snapshot live
//! here: the permanent stop, the typed refusal before any claim, the latch,
//! startup recovery, and a second capability that the runtime never adopts.
//! The reap, retention and finish cases need a real child and the canonical
//! snapshot helper, and stay held until the executable is admitted. What the
//! worker owes after the reap is a pure decision, and a renewal, a confirmation
//! and every write the start and the mail acknowledgement make are one writer
//! step ordered with the stop; all are covered here without a child. The two
//! orders of the physical release against the latch (E160) run a real held
//! child of the local bootstrap, and C-1's terminal choice is ordered with the
//! latch by explicit lock rendezvous.
use super::*;
use crate::container::restart_authority::{Authority, RenewError};
use orch_core::clock::{ElapsedOrigin, ElapsedSample};
use orch_infra::clock::ElapsedSource;

mod owned_writes;

const BOOT: &str = "00000000-0000-4000-8000-000000000001";

#[derive(Debug, Clone)]
enum Reading {
    Ok {
        boot: String,
        session: Option<String>,
        millis: u64,
    },
    Fail,
}
impl Reading {
    fn at(millis: u64) -> Self {
        Self::Ok {
            boot: BOOT.into(),
            session: None,
            millis,
        }
    }
}

#[derive(Debug)]
struct State {
    reading: Reading,
    reads: usize,
}
/// A shared handle: the test sets the next reading and counts the reads the
/// real guard asked for. It never blocks.
#[derive(Debug, Clone)]
struct Script(Arc<std::sync::Mutex<State>>);
impl Script {
    fn new(millis: u64) -> Self {
        Self(Arc::new(std::sync::Mutex::new(State {
            reading: Reading::at(millis),
            reads: 0,
        })))
    }
    fn set(&self, reading: Reading) {
        self.0.lock().unwrap().reading = reading;
    }
    fn reads(&self) -> usize {
        self.0.lock().unwrap().reads
    }
}
impl ElapsedSource for Script {
    fn read(&mut self, session: &str) -> std::io::Result<ElapsedSample> {
        let mut state = self.0.lock().unwrap();
        state.reads += 1;
        match state.reading.clone() {
            Reading::Fail => Err(std::io::Error::other("scripted read failure")),
            Reading::Ok {
                boot,
                session: other,
                millis,
            } => Ok(ElapsedSample {
                origin: ElapsedOrigin {
                    boot_id: boot,
                    session: other.unwrap_or_else(|| session.to_owned()),
                },
                millis,
            }),
        }
    }
}

async fn authority(f: &Fixture, script: &Script) -> Authority {
    Authority::begin_with_source(
        Arc::new(f.sqlite.as_ref().unwrap().clone()),
        caller(),
        Box::new(script.clone()),
    )
    .await
    .unwrap()
}

/// Wait until the real guard has asked the source for another reading than
/// `reads`: a sampler that did is at, or past, the publication lock, and
/// cannot publish while a sibling holds it.
fn wait_for_read(script: &Script, reads: usize) {
    let deadline = std::time::Instant::now() + std::time::Duration::from_secs(10);
    while script.reads() == reads {
        assert!(std::time::Instant::now() < deadline, "no sampler arrived");
        std::thread::yield_now();
    }
}

#[tokio::test]
async fn scripted_source_drives_the_real_guard_and_a_stop_is_permanent() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = authority(&f, &script).await;
    // The baseline read came through the seam, not through /proc.
    assert_eq!(script.reads(), 1);
    // An equal and a forward sample are valid and do not stop the lifetime.
    authority.sample().unwrap();
    script.set(Reading::at(1_010));
    authority.sample().unwrap();
    assert_eq!(script.reads(), 3);
    assert!(!authority.stopped());

    // One centisecond backwards stops it, and the stop is the engine's own
    // flag, not a changed StoreError.
    script.set(Reading::at(1_000));
    assert!(matches!(authority.sample(), Err(StoreError::StaleEpoch)));
    assert!(authority.stopped());
    // No later reading revives it: equal to the baseline, the last valid
    // value, a far-forward one and the very reading that was valid before.
    for millis in [1_000, 1_010, 1_020, 9_999_999] {
        script.set(Reading::at(millis));
        assert!(authority.sample().is_err(), "{millis} revived a stop");
        assert!(authority.stopped());
    }
}

#[tokio::test]
async fn an_origin_change_or_a_read_failure_stops_the_lifetime() {
    for case in ["boot", "session", "read"] {
        let f = Fixture::new("sqlite").await;
        let script = Script::new(1_000);
        let authority = authority(&f, &script).await;
        script.set(match case {
            "boot" => Reading::Ok {
                boot: "00000000-0000-4000-8000-000000000002".into(),
                session: None,
                millis: 2_000,
            },
            "session" => Reading::Ok {
                boot: BOOT.into(),
                session: Some("another-session".into()),
                millis: 2_000,
            },
            _ => Reading::Fail,
        });
        assert!(authority.sample().is_err(), "{case}");
        assert!(authority.stopped(), "{case}");
        // A valid forward reading in the original origin does not revive it.
        script.set(Reading::at(3_000));
        assert!(authority.sample().is_err(), "{case} revived");
    }
}

async fn runtime(
    f: &Fixture,
    root: &std::path::Path,
    script: &Script,
) -> (Runtime, Arc<Authority>) {
    let (manager, _work, _seal) = real(root);
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root).await;
    let deps = Dependencies {
        normal: None,
        inbound: None,
        storage: f.storage.clone(),
        caller: caller(),
        scratch: f.scratch.clone(),
        process: manager.clone(),
        factory: Arc::new(factory_for(ports.process, manager, 2)),
        admission: Arc::new(orch_core::process::NoopSpawnAdmission),
        workspace: ports.workspace,
        config: orch_domain::default_config(),
        templates: ports.templates,
        skills: Arc::new(FakeSkillLoader::new()),
        clock: Arc::new(FixedClock::new()),
        ids: Arc::new(SeqIdGenerator::new()),
        events: Arc::new(crate::events::EventBus::new()),
        drop_completion_workspace: false,
    };
    let authority = Arc::new(authority(f, script).await);
    let runtime = Runtime::new_bound(deps, ports.spool, authority.clone())
        .await
        .unwrap();
    (runtime, authority)
}

async fn seed(f: &Fixture) {
    seed_requesting(f, None).await;
}

/// `seed`, the agent requesting `model`.
pub(super) async fn seed_requesting(f: &Fixture, model: Option<&'static str>) {
    f.storage
        .transaction(caller(), Lane::Entities, move |u| {
            let mut task = orch_core::test_support::make_task();
            task.id = "tsk_stop0001".into();
            task.status = TaskStatus::Todo;
            task.assignee = None;
            task.attempts = 0;
            u.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = "agent".into();
            agent.adapter = "shell".into();
            agent.config.model = model.map(str::to_owned);
            agent.status = orch_domain::AgentStatus::Idle;
            agent.current_task = None;
            u.create(Entity::Agent(Box::new(agent)))?;
            Ok(())
        })
        .await
        .unwrap();
}

/// What a refused admission must leave alone, read through the port: the task
/// row (with its revision), the agent row, every lease and any run.
async fn observed(f: &Fixture) -> (Option<Record>, Option<Record>, usize, bool) {
    let view = f.storage.read(caller()).await.unwrap();
    (
        view.get(EntityKind::Task, "tsk_stop0001").await.unwrap(),
        view.get(EntityKind::Agent, "agent").await.unwrap(),
        view.read_leases().await.unwrap().len(),
        view.get(EntityKind::Run, "run_0000001")
            .await
            .unwrap()
            .is_some(),
    )
}

fn dispatch(key: &str) -> Dispatch {
    Dispatch {
        task: "tsk_stop0001".into(),
        agent: "agent".into(),
        key: key.into(),
        explicit: false,
    }
}

#[tokio::test]
async fn a_stopped_lifetime_refuses_admission_before_any_claim_and_latches() {
    let f = Fixture::new("sqlite").await;
    seed(&f).await;
    let root = tempfile::tempdir().unwrap();
    let script = Script::new(5_000);
    let (runtime, authority) = runtime(&f, root.path(), &script).await;
    let before = observed(&f).await;
    assert!(before.0.is_some() && before.1.is_some());

    // Setup only: the stop is forced by a direct sample with a regressed reading.
    script.set(Reading::at(4_990));
    assert!(authority.sample().is_err());
    let reads = script.reads();

    // The first dispatch passes the latch (no run has failed yet) and is
    // refused by the admission sample, with the engine's own typed cause and
    // before any claim.
    let job = runtime
        .dispatch(dispatch("synthetic-stop-request-1"))
        .await
        .unwrap();
    let outcome = tokio::time::timeout(std::time::Duration::from_secs(10), job.wait())
        .await
        .unwrap()
        .unwrap();
    assert!(
        matches!(outcome.as_ref(), Err(Error::ElapsedStopped(_))),
        "{outcome:?}"
    );
    assert_eq!(script.reads(), reads + 1, "admission must take its sample");
    assert_eq!(observed(&f).await, before);

    // The worker's failure latched the runtime: a fresh key is refused at once.
    assert!(matches!(
        runtime.dispatch(dispatch("synthetic-stop-request-2")).await,
        Err(Error::Stopped)
    ));
    assert_eq!(observed(&f).await, before);
    let report = runtime.drain().await;
    assert_eq!(report.failed, 1);
    let retained = runtime.take_results().await;
    assert!(matches!(
        retained.first().map(|r| r.as_ref()),
        Some(Err(Error::ElapsedStopped(_)))
    ));
    assert_eq!(retained.len(), 1);
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn startup_recovery_refuses_a_stopped_lifetime() {
    let f = Fixture::new("sqlite").await;
    let root = tempfile::tempdir().unwrap();
    let script = Script::new(5_000);
    let (runtime, authority) = runtime(&f, root.path(), &script).await;
    script.set(Reading::at(4_000));
    assert!(matches!(
        runtime.recover_startup().await,
        Err(Error::ElapsedStopped(_))
    ));
    assert!(authority.stopped());
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_second_capability_is_valid_but_the_runtime_never_adopts_it() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(5_000);
    let authority = authority(&f, &script).await;
    script.set(Reading::at(4_000));
    assert!(authority.sample().is_err());
    // Storage will issue another observation for the same known-active
    // session: that is a documented property, so revival-resistance is the
    // runtime's own discipline. Nothing on the authority accepts a new one.
    let mut second = f
        .sqlite
        .as_ref()
        .unwrap()
        .restart_elapsed(caller(), &authority.session)
        .await
        .expect("storage issues a second capability");
    second.sample().expect("the fresh capability is valid");
    assert!(authority.stopped());
    assert!(authority.sample().is_err());
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[test]
fn the_stop_keeps_a_failed_reap_typed_beside_it() {
    let error = Error::elapsed_stopped(
        Some("adapter ended".into()),
        Some(orch_core::Error::other("reap failed")),
    );
    let Error::ElapsedStopped(stop) = &error else {
        panic!("{error:?}")
    };
    assert_eq!(stop.adapter.as_deref(), Some("adapter ended"));
    assert!(
        stop.cleanup
            .as_ref()
            .is_some_and(|c| c.to_string().contains("reap failed"))
    );
    // It is not the replaced-lease or missing-custody cause.
    assert!(!matches!(error, Error::Store(StoreError::StaleEpoch)));
    assert!(error.to_string().contains("elapsed observation stopped"));
}

fn reap_err() -> std::result::Result<(), orch_core::Error> {
    Err(orch_core::Error::other("reap failed"))
}
fn adapter() -> Option<String> {
    Some("adapter ended".into())
}

/// `ElapsedStopped` with the adapter string and, when set, the typed cleanup.
fn assert_stop(error: Option<Error>, adapter: Option<&str>, cleanup: bool, row: &str) {
    let Some(Error::ElapsedStopped(stop)) = error else {
        panic!("{row}: not the stop: {error:?}")
    };
    assert_eq!(stop.adapter.as_deref(), adapter, "{row}: adapter");
    assert_eq!(stop.cleanup.is_some(), cleanup, "{row}: cleanup");
}

#[test]
fn after_a_reap_a_stop_wins_for_an_unconfirmed_exit_and_never_for_a_confirmed_one() {
    // H1/H2: the stop that failed this run's own renewal keeps the adapter
    // string and a failed reap typed beside it.
    assert_stop(
        after_reap(Ok(()), Some(RenewError::Stopped), &adapter(), false),
        Some("adapter ended"),
        false,
        "H1",
    );
    assert_stop(
        after_reap(reap_err(), Some(RenewError::Stopped), &adapter(), false),
        Some("adapter ended"),
        true,
        "H2",
    );
    // H3/H4: an independent failure keeps its own type even when a sibling
    // latched the stop meanwhile (the caller passes the latch as stopped_now).
    let kept = after_reap(
        Ok(()),
        Some(RenewError::Store(StoreError::StaleEpoch)),
        &None,
        true,
    );
    assert!(
        matches!(kept, Some(Error::Store(StoreError::StaleEpoch))),
        "H3: {kept:?}"
    );
    let kept = after_reap(
        reap_err(),
        Some(RenewError::Store(StoreError::StaleEpoch)),
        &adapter(),
        true,
    );
    assert!(
        matches!(
            &kept,
            Some(Error::RenewalReap { primary, adapter: Some(_), .. })
                if matches!(**primary, StoreError::StaleEpoch)
        ),
        "H4: {kept:?}"
    );
    // H5/H6 (F-B): no renewal failed, the exit was unconfirmed and the
    // admission sample found the stop.
    assert_stop(
        after_reap(Ok(()), None, &adapter(), true),
        Some("adapter ended"),
        false,
        "H5",
    );
    assert_stop(after_reap(reap_err(), None, &None, true), None, true, "H6");
    // H7/H8: no stop, or a confirmed completion (the caller never samples for
    // it, so stopped_now is false whatever the latch says): the run completes.
    assert!(
        after_reap(Ok(()), None, &adapter(), false).is_none(),
        "H7/H8"
    );
    // H9/H10: a failed reap without any stop keeps its own type.
    let plain = after_reap(reap_err(), None, &adapter(), false);
    assert!(
        matches!(
            &plain,
            Some(Error::Reap {
                primary: Some(_),
                ..
            })
        ),
        "H9/H10: {plain:?}"
    );
}

#[tokio::test]
async fn only_an_unconfirmed_exit_takes_the_completion_admission_sample() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = authority(&f, &script).await;
    let baseline = script.reads();
    // Not sampled: a failed renewal has its own cause, a confirmed completion
    // finishes, and a run without the authority has nothing to stop.
    assert!(!completion_stopped(true, true, Some(&authority)));
    assert!(!completion_stopped(false, false, Some(&authority)));
    assert!(!completion_stopped(false, true, None));
    assert_eq!(script.reads(), baseline);
    // An unconfirmed exit takes exactly one fresh sample.
    assert!(!completion_stopped(false, true, Some(&authority)));
    assert_eq!(script.reads(), baseline + 1);
    // A regression nobody has sampled yet is found here and latches the stop.
    script.set(Reading::at(900));
    assert!(completion_stopped(false, true, Some(&authority)));
    assert!(authority.stopped());
    // A sibling's earlier latch stops it too, but never a confirmed one.
    assert!(completion_stopped(false, true, Some(&authority)));
    assert!(!completion_stopped(false, false, Some(&authority)));
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

fn task_row(id: &str) -> Entity {
    let mut task = orch_core::test_support::make_task();
    task.id = id.into();
    task.status = TaskStatus::Todo;
    task.assignee = None;
    task.attempts = 0;
    Entity::Task(Box::new(task))
}

async fn written(f: &Fixture, id: &str) -> bool {
    f.storage
        .read(caller())
        .await
        .unwrap()
        .get(EntityKind::Task, id)
        .await
        .unwrap()
        .is_some()
}

/// Park the single writer inside a closure until the returned sender fires.
async fn park(
    storage: Arc<dyn Storage>,
) -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
    let (entered, wait_entered) = std::sync::mpsc::channel();
    let (release, wait_release) = std::sync::mpsc::channel::<()>();
    let parked = tokio::spawn(async move {
        storage
            .transaction(caller(), Lane::Entities, move |_| {
                entered.send(()).unwrap();
                wait_release.recv().unwrap();
                Ok(())
            })
            .await
            .unwrap();
    });
    tokio::task::spawn_blocking(move || {
        wait_entered
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap()
    })
    .await
    .unwrap();
    (release, parked)
}

#[tokio::test]
async fn a_fenced_step_settles_with_no_stop_and_is_refused_before_queueing_after_one() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = authority(&f, &script).await;
    // Control: a passing sample settles and commits.
    authority
        .fenced(f.storage.as_ref(), caller(), |u| {
            u.create(task_row("tsk_fence0001"))?;
            Ok(())
        })
        .await
        .unwrap();
    assert!(written(&f, "tsk_fence0001").await);
    assert_eq!(script.reads(), 2, "baseline plus the step's own sample");

    script.set(Reading::at(900));
    assert!(authority.sample().is_err());
    let reads = script.reads();
    let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = ran.clone();
    let refused = authority
        .fenced(f.storage.as_ref(), caller(), move |_| {
            seen.store(true, Ordering::SeqCst);
            Ok(())
        })
        .await;
    assert!(matches!(refused, Err(RenewError::Stopped)), "{refused:?}");
    assert!(!ran.load(Ordering::SeqCst), "work ran after a latch");
    assert_eq!(script.reads(), reads, "a latched step queues nothing");
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_queued_step_samples_on_the_writer_and_cannot_settle_behind_a_latch() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = Arc::new(authority(&f, &script).await);
    let (release, parked) = park(f.storage.clone()).await;
    let queued = {
        let authority = authority.clone();
        let storage = f.storage.clone();
        tokio::spawn(async move {
            authority
                .fenced(storage.as_ref(), caller(), |u| {
                    u.create(task_row("tsk_fence0002"))?;
                    Ok(())
                })
                .await
        })
    };
    // The step passed the latch check and waits behind the parked writer.
    for _ in 0..8 {
        tokio::task::yield_now().await;
    }
    assert!(!queued.is_finished());
    let reads = script.reads();
    // A sibling latches while it waits.
    script.set(Reading::at(900));
    assert!(authority.sample().is_err());
    release.send(()).unwrap();
    parked.await.unwrap();
    let settled = queued.await.unwrap();
    assert!(matches!(settled, Err(RenewError::Stopped)), "{settled:?}");
    assert_eq!(
        script.reads(),
        reads + 2,
        "the sibling's sample and the step's own sample on the writer"
    );
    assert!(
        !written(&f, "tsk_fence0002").await,
        "write landed behind a latch"
    );
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_latch_after_the_sample_and_inside_the_closure_rolls_the_step_back() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = Arc::new(authority(&f, &script).await);
    let sibling = authority.clone();
    let source = script.clone();
    let settled = authority
        .fenced(f.storage.as_ref(), caller(), move |u| {
            u.create(task_row("tsk_fence0003"))?;
            // The step's own sample has passed. Another thread's regressed
            // sample now latches the stop, before this closure returns.
            source.set(Reading::at(900));
            assert!(sibling.sample().is_err());
            Ok(())
        })
        .await;
    assert!(matches!(settled, Err(RenewError::Stopped)), "{settled:?}");
    assert!(authority.stopped());
    assert!(
        !written(&f, "tsk_fence0003").await,
        "write settled past the latch"
    );
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn an_independent_failure_keeps_its_type_when_a_sibling_latches_meanwhile() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = Arc::new(authority(&f, &script).await);
    let sibling = authority.clone();
    let source = script.clone();
    let settled = authority
        .fenced(f.storage.as_ref(), caller(), move |_| {
            source.set(Reading::at(900));
            assert!(sibling.sample().is_err());
            Err::<(), _>(StoreError::StaleEpoch)
        })
        .await;
    // The latch is set, but this failure did not come from it: it keeps its
    // type, so the caller still gives a replaced lease its grace.
    assert!(authority.stopped());
    assert!(
        matches!(settled, Err(RenewError::Store(StoreError::StaleEpoch))),
        "{settled:?}"
    );
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_renewal_without_a_lease_is_an_independent_failure_until_the_stop_wins() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = authority(&f, &script).await;
    let lease = Lease {
        task: "tsk_nolease001".into(),
        agent: "agent".into(),
        run: "run_0000001".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: 0,
    };
    let evidence = orch_infra::clock::observe_local_process(std::process::id()).unwrap();
    let missing = authority
        .renew_checked(lease.clone(), evidence.clone(), 1)
        .await;
    assert!(
        matches!(missing, Err(RenewError::Store(StoreError::StaleEpoch))),
        "{missing:?}"
    );
    assert!(!authority.stopped());
    script.set(Reading::at(900));
    assert!(authority.sample().is_err());
    let stopped = authority
        .renew_checked(lease.clone(), evidence.clone(), 1)
        .await;
    assert!(matches!(stopped, Err(RenewError::Stopped)), "{stopped:?}");
    // The folded form the existing tests use keeps one StaleEpoch for both.
    assert!(matches!(
        authority.renew(lease, evidence, 1).await,
        Err(StoreError::StaleEpoch)
    ));
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

fn lease_literal() -> Lease {
    Lease {
        task: "tsk_nolease001".into(),
        agent: "agent".into(),
        run: "run_0000001".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: 0,
    }
}

#[tokio::test]
async fn every_write_of_a_fenced_start_is_refused_after_a_stop_and_changes_no_row() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = authority(&f, &script).await;
    // Control: before the stop the Running publication lane and the readback
    // lane both settle, and the operation is not marked refused.
    let fence = authority.fence(f.storage.clone());
    fence
        .transaction(caller(), Lane::Claims, |u| {
            u.create(task_row("tsk_pub000001"))?;
            Ok(())
        })
        .await
        .unwrap();
    fence
        .transaction(caller(), Lane::Entities, |u| {
            u.create(task_row("tsk_pub000002"))?;
            Ok(())
        })
        .await
        .unwrap();
    assert!(!fence.refused());
    assert!(written(&f, "tsk_pub000001").await && written(&f, "tsk_pub000002").await);

    script.set(Reading::at(900));
    assert!(authority.sample().is_err());
    // Running publication (claims lane) and the held-release readback
    // (entities lane): each is refused, each leaves the rows as they were, and
    // each operation's own marker names the stop.
    for (lane, id) in [
        (Lane::Claims, "tsk_pub000003"),
        (Lane::Entities, "tsk_pub000004"),
    ] {
        let fence = authority.fence(f.storage.clone());
        assert!(!fence.refused(), "a fresh operation starts unmarked");
        let refused = fence
            .transaction(caller(), lane, move |u| {
                u.create(task_row(id))?;
                Ok(())
            })
            .await;
        assert!(
            matches!(refused, Err(StoreError::StaleEpoch)),
            "{lane:?}: {refused:?}"
        );
        assert!(fence.refused(), "{lane:?}");
        assert!(
            !written(&f, id).await,
            "{lane:?}: write landed after a stop"
        );
        // Reads stay open, and the ordinary finish path (unfenced) still writes:
        // C-1's Failed finish is the one durable write of a stopped start.
        fence.read(caller()).await.unwrap();
    }
    f.storage
        .transaction(caller(), Lane::Entities, |u| {
            u.create(task_row("tsk_pub000005"))?;
            Ok(())
        })
        .await
        .unwrap();
    assert!(written(&f, "tsk_pub000005").await);
    // What committed before the stop stands.
    assert!(written(&f, "tsk_pub000001").await);
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_fenced_failure_that_is_not_the_stop_is_not_marked_as_one() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = authority(&f, &script).await;
    let fence = authority.fence(f.storage.clone());
    let failed = fence
        .transaction(caller(), Lane::Entities, |_| {
            Err::<(), _>(StoreError::StaleEpoch)
        })
        .await;
    assert!(matches!(failed, Err(StoreError::StaleEpoch)));
    assert!(!fence.refused(), "an independent failure is not the stop");
    // A sibling latching meanwhile does not relabel it afterwards either.
    script.set(Reading::at(900));
    assert!(authority.sample().is_err());
    assert!(!fence.refused());
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_latch_inside_a_fenced_write_rolls_it_back_and_marks_the_operation() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = Arc::new(authority(&f, &script).await);
    let fence = authority.fence(f.storage.clone());
    let sibling = authority.clone();
    let source = script.clone();
    let settled = fence
        .transaction(caller(), Lane::Claims, move |u| {
            u.create(task_row("tsk_pub000006"))?;
            // The write's own sample has passed; a sibling latches now.
            source.set(Reading::at(900));
            assert!(sibling.sample().is_err());
            Ok(())
        })
        .await;
    assert!(
        matches!(settled, Err(StoreError::StaleEpoch)),
        "{settled:?}"
    );
    assert!(fence.refused());
    assert!(!written(&f, "tsk_pub000006").await);
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

pub(super) async fn dependencies_for(f: &Fixture, root: &std::path::Path) -> Dependencies {
    let (manager, _work, _seal) = real(root);
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root).await;
    Dependencies {
        normal: None,
        inbound: None,
        storage: f.storage.clone(),
        caller: caller(),
        scratch: f.scratch.clone(),
        process: manager.clone(),
        factory: Arc::new(factory_for(ports.process, manager, 2)),
        admission: Arc::new(orch_core::process::NoopSpawnAdmission),
        workspace: ports.workspace,
        config: orch_domain::default_config(),
        templates: ports.templates,
        skills: Arc::new(FakeSkillLoader::new()),
        clock: Arc::new(FixedClock::new()),
        ids: Arc::new(SeqIdGenerator::new()),
        events: Arc::new(crate::events::EventBus::new()),
        drop_completion_workspace: false,
    }
}

#[tokio::test]
async fn a_nonempty_mail_acknowledgement_after_a_stop_is_not_sent() {
    let f = Fixture::new("sqlite").await;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let deps = dependencies_for(&f, root.path()).await;
    let script = Script::new(1_000);
    let authority = authority(&f, &script).await;
    f.storage
        .transaction(caller(), Lane::Entities, |u| {
            u.create(Entity::Message(Box::new(orch_domain::Message {
                id: "msg_pending01".into(),
                channel: orch_domain::MessageChannel::Direct,
                from_agent_id: "lead".into(),
                to_agent_id: Some("agent".into()),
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
    let pending = f
        .storage
        .read(caller())
        .await
        .unwrap()
        .get(EntityKind::Message, "msg_pending01")
        .await
        .unwrap()
        .unwrap();
    let lease = lease_literal();
    // No mail, no write: nothing for a stop to suppress.
    let none = crate::orchestrator::lifecycle_v2::assembly::acknowledge(
        &deps,
        &pending,
        &lease,
        vec![],
        Some(&authority),
    )
    .await;
    assert!(none.is_ok());
    // Control: before the stop the acknowledgement runs its own checks (the
    // synthetic run and lease are not real, so they refuse it itself) and the
    // refusal is not the stop's.
    let own = crate::orchestrator::lifecycle_v2::assembly::acknowledge(
        &deps,
        &pending,
        &lease,
        vec![pending.clone()],
        Some(&authority),
    )
    .await;
    assert!(
        matches!(own, Err(RenewError::Store(StoreError::StaleEpoch))),
        "{:?}",
        own.map_err(RenewError::into_store)
    );

    script.set(Reading::at(900));
    assert!(authority.sample().is_err());
    let suppressed = crate::orchestrator::lifecycle_v2::assembly::acknowledge(
        &deps,
        &pending,
        &lease,
        vec![pending.clone()],
        Some(&authority),
    )
    .await;
    assert!(
        matches!(suppressed, Err(RenewError::Stopped)),
        "the refusal is the stop's"
    );
    let row = f
        .storage
        .read(caller())
        .await
        .unwrap()
        .get(EntityKind::Message, "msg_pending01")
        .await
        .unwrap()
        .unwrap();
    assert_eq!(row, pending, "the message stays pending for the resend");
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[test]
fn a_start_that_failed_after_its_claim_is_outranked_by_a_stop_only_once_running_may_exist() {
    use ClaimStop::{Confirm, Retain, Settle, Stopped};
    use StartPhase::{CommitUnknown, Preparing, RunningConfirmed};
    // Arguments: bound, phase, latched, unresolved cleanup.
    // C-1: before Running was published the start settles, with or without a
    // latch. Its terminal is chosen with its completion admission, ordered with
    // the latch under the publication lock, not by this early read.
    assert_eq!(claim_stop(true, Preparing, false, false), Settle);
    assert_eq!(claim_stop(true, Preparing, true, false), Settle);
    // Unresolved cleanup is never authority to settle: the stop is primary once
    // it has won, otherwise the claim is retained as it was.
    assert_eq!(claim_stop(true, Preparing, true, true), Stopped);
    assert_eq!(claim_stop(true, Preparing, false, true), Retain);
    for phase in [CommitUnknown, RunningConfirmed] {
        // Running may exist. The stop already won (the release readback or the
        // release itself was refused, or a sibling latched): held release is
        // refused, the child reaped, the claim left for restart recovery,
        // whatever cleanup did.
        for unresolved in [false, true] {
            assert_eq!(claim_stop(true, phase, true, unresolved), Stopped);
        }
        // No stop: settle only once the same session confirms it. Unresolved
        // cleanup keeps the claim unsettled.
        assert_eq!(claim_stop(true, phase, false, false), Confirm);
        assert_eq!(claim_stop(true, phase, false, true), Retain);
    }
    // No authority, no stop to order against.
    for phase in [Preparing, CommitUnknown, RunningConfirmed] {
        assert_eq!(claim_stop(false, phase, true, false), Settle);
        assert_eq!(claim_stop(false, phase, false, true), Retain);
    }
}

#[tokio::test]
async fn a_claim_confirmed_before_a_stop_settles_and_one_after_it_does_not() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = authority(&f, &script).await;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let deps = dependencies_for(&f, root.path()).await;
    // Claim a real lease so the confirmation has something to confirm.
    let lease = f
        .storage
        .transaction(caller(), Lane::Entities, |u| {
            let ClaimOutcome::Granted(lease) = u.claim_lease(
                &NewLease {
                    task: "tsk_claim00001".into(),
                    agent: "agent".into(),
                    run: "run_0000001".into(),
                },
                0,
            )?
            else {
                panic!("claim")
            };
            Ok(lease)
        })
        .await
        .unwrap();
    // Same session, exact lease: confirmed, and a later stop does not undo it.
    confirm_claim(&deps, &authority, &lease).await.unwrap();
    script.set(Reading::at(900));
    assert!(authority.sample().is_err());
    // After the stop the same confirmation is the stop's.
    let after = confirm_claim(&deps, &authority, &lease).await;
    assert!(matches!(after, Err(RenewError::Stopped)), "{after:?}");
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_replaced_lease_is_an_independent_failure_of_the_claim_confirmation() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = authority(&f, &script).await;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let deps = dependencies_for(&f, root.path()).await;
    // No such lease: not the stop, and not relabelled by a later latch.
    let missing = confirm_claim(&deps, &authority, &lease_literal()).await;
    assert!(
        matches!(missing, Err(RenewError::Store(StoreError::StaleEpoch))),
        "{missing:?}"
    );
    assert!(!authority.stopped());
    // A lease held by another run of the same task is not this claim's.
    let held = f
        .storage
        .transaction(caller(), Lane::Entities, |u| {
            let ClaimOutcome::Granted(lease) = u.claim_lease(
                &NewLease {
                    task: "tsk_claim00002".into(),
                    agent: "agent".into(),
                    run: "run_0000002".into(),
                },
                0,
            )?
            else {
                panic!("claim")
            };
            Ok(lease)
        })
        .await
        .unwrap();
    confirm_claim(&deps, &authority, &held).await.unwrap();
    let replaced = Lease {
        run: "run_0000003".into(),
        ..held
    };
    let other = confirm_claim(&deps, &authority, &replaced).await;
    assert!(
        matches!(other, Err(RenewError::Store(StoreError::StaleEpoch))),
        "{other:?}"
    );
    assert!(!authority.stopped());
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

struct Never;
#[async_trait::async_trait]
impl orch_core::store::CommitEvidence for Never {
    async fn committed(&self, _: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        Ok(false)
    }
}

#[tokio::test]
async fn the_daemon_owned_boundary_write_of_a_start_is_not_ordered_with_the_stop() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = authority(&f, &script).await;
    script.set(Reading::at(900));
    assert!(authority.sample().is_err());
    let fence = authority.fence(f.storage.clone());
    // The settlement barrier of an unknown preparing commit changes no row. A
    // stop must not leave that unknown commit unsettled.
    let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
    let seen = ran.clone();
    fence
        .write_daemon_owned(
            caller(),
            Lane::Entities,
            Box::new(move |_| {
                seen.store(true, Ordering::SeqCst);
                Ok(())
            }),
            Arc::new(Never),
        )
        .await
        .unwrap();
    assert!(ran.load(Ordering::SeqCst));
    assert!(!fence.refused());
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

fn some_run() -> Record {
    Record {
        entity: task_row("tsk_confirm0001"),
        revision: orch_core::store::Revision::ONE,
        position: 0,
    }
}

#[tokio::test]
async fn a_completion_confirmed_before_the_stop_finishes_and_an_unconfirmed_one_needs_the_session()
{
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = authority(&f, &script).await;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let deps = dependencies_for(&f, root.path()).await;
    let evidence = orch_infra::clock::observe_local_process(std::process::id()).unwrap();
    let (run, lease) = (some_run(), lease_literal());
    let adapter = Some("adapter ended".to_owned());
    let baseline = script.reads();

    // Confirmed by a renewal (renewing == false) or never bound: nothing is
    // asked, no sample is taken, and no latch can refuse it.
    confirm_completion(
        &deps,
        Some(&authority),
        false,
        &run,
        &lease,
        Some(&evidence),
        &adapter,
    )
    .await
    .unwrap();
    confirm_completion(&deps, None, true, &run, &lease, Some(&evidence), &adapter)
        .await
        .unwrap();
    assert_eq!(script.reads(), baseline);

    // Unconfirmed, no stop: the confirmation runs, and a session that cannot
    // confirm it is an independent failure, with or without evidence.
    for evidence in [Some(&evidence), None] {
        let own = confirm_completion(
            &deps,
            Some(&authority),
            true,
            &run,
            &lease,
            evidence,
            &adapter,
        )
        .await;
        assert!(
            matches!(own, Err(Error::Store(StoreError::StaleEpoch))),
            "{own:?}"
        );
    }
    assert!(!authority.stopped());

    // The stop arrives: a confirmed completion still finishes, an unconfirmed
    // one is the stop's and keeps the adapter string.
    script.set(Reading::at(900));
    assert!(authority.sample().is_err());
    confirm_completion(
        &deps,
        Some(&authority),
        false,
        &run,
        &lease,
        Some(&evidence),
        &adapter,
    )
    .await
    .unwrap();
    let stopped = confirm_completion(
        &deps,
        Some(&authority),
        true,
        &run,
        &lease,
        Some(&evidence),
        &adapter,
    )
    .await;
    assert_stop(stopped.err(), Some("adapter ended"), false, "unconfirmed");
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[test]
fn a_start_failure_outranked_by_a_stop_is_a_typed_secondary_and_settles_nothing() {
    use orch_core::store::intents::{Intent, IntentPayload};
    let claim = start::ClaimedStart {
        caller: caller(),
        task: some_run(),
        agent_revision: orch_core::store::Revision::ONE,
        run: some_run(),
        lease: lease_literal(),
        intent: Intent {
            id: 1,
            payload: IntentPayload::ProcessStart {
                run: "run_0000001".into(),
            },
            created_at: 0,
            done_at: None,
        },
        process: None,
    };
    let failure = start::ClaimFailure {
        claim,
        phase: StartPhase::RunningConfirmed,
        cause: Box::new(StartError::Process(orch_core::Error::other(
            "delivery failed",
        ))),
        cleanup: None,
        delivery_cleanup: None,
        cleanup_outcome: None,
    };
    let Error::ElapsedStopped(stop) = Error::elapsed_stopped_start(Box::new(failure)) else {
        panic!("not the stop")
    };
    // The stop is the primary: no adapter string, no cleanup, and the delivery
    // failure rides along as a diagnostic that was never settled.
    assert!(stop.adapter.is_none() && stop.cleanup.is_none());
    let Some(secondary) = stop.start.as_deref() else {
        panic!("secondary lost")
    };
    assert!(
        matches!(
            secondary,
            StartError::AfterClaim(failure)
                if failure.phase == StartPhase::RunningConfirmed
                    && matches!(failure.cause.as_ref(), StartError::Process(_))
        ),
        "{secondary:?}"
    );
    assert!(stop.to_string().contains("delivery failed"));
}

/// Runs `after` on the writer thread right after the request's closure, its
/// last act before the writer attempts COMMIT: where a sibling's latch arrives
/// in the window E155 closes.
struct AfterWork {
    inner: Arc<dyn Storage>,
    after: Arc<dyn Fn() + Send + Sync>,
}
#[async_trait::async_trait]
impl Storage for AfterWork {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        let after = self.after.clone();
        self.inner
            .write(
                caller,
                lane,
                Box::new(move |unit| {
                    let outcome = work(unit);
                    after();
                    outcome
                }),
            )
            .await
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn orch_core::store::CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

/// A latch published by a sibling after the writer step's last check and
/// before COMMIT: the COMMIT is refused, the request rolls back and no row
/// changes. Only the fence at COMMIT can do this.
fn latching_after(
    authority: &Arc<Authority>,
    script: &Script,
    inner: Arc<dyn Storage>,
) -> Arc<AfterWork> {
    let (sibling, source) = (authority.clone(), script.clone());
    Arc::new(AfterWork {
        inner,
        after: Arc::new(move || {
            source.set(Reading::at(900));
            assert!(sibling.sample().is_err());
        }),
    })
}

#[tokio::test]
async fn a_latch_between_the_last_check_and_commit_refuses_a_fenced_write() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = Arc::new(authority(&f, &script).await);
    // The Running publication lane.
    let fence = authority.fence(latching_after(&authority, &script, f.storage.clone()));
    let refused = fence
        .transaction(caller(), Lane::Claims, |u| {
            u.create(task_row("tsk_commit0001"))?;
            Ok(())
        })
        .await;
    assert!(
        matches!(refused, Err(StoreError::StaleEpoch)),
        "{refused:?}"
    );
    assert!(fence.refused(), "the operation's marker names the stop");
    assert!(authority.stopped());
    assert!(
        !written(&f, "tsk_commit0001").await,
        "row landed past the latch"
    );
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_latch_between_the_last_check_and_commit_refuses_a_renewal_or_confirmation_step() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = Arc::new(authority(&f, &script).await);
    let late = latching_after(&authority, &script, f.storage.clone());
    let settled = authority
        .fenced(late.as_ref(), caller(), |u| {
            u.create(task_row("tsk_commit0002"))?;
            Ok(())
        })
        .await;
    assert!(matches!(settled, Err(RenewError::Stopped)), "{settled:?}");
    assert!(
        !written(&f, "tsk_commit0002").await,
        "row landed past the latch"
    );
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_step_committed_before_the_latch_stands_and_the_latch_that_follows_stops_the_next() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = Arc::new(authority(&f, &script).await);
    // The latch arrives only after the writer has returned from COMMIT.
    let quiet = Arc::new(AfterWork {
        inner: f.storage.clone(),
        after: Arc::new(|| {}),
    });
    authority
        .fenced(quiet.as_ref(), caller(), |u| {
            u.create(task_row("tsk_commit0003"))?;
            Ok(())
        })
        .await
        .unwrap();
    script.set(Reading::at(900));
    assert!(authority.sample().is_err());
    assert!(
        written(&f, "tsk_commit0003").await,
        "a committed step is not undone"
    );
    let next = authority
        .fenced(quiet.as_ref(), caller(), |u| {
            u.create(task_row("tsk_commit0004"))?;
            Ok(())
        })
        .await;
    assert!(matches!(next, Err(RenewError::Stopped)));
    assert!(!written(&f, "tsk_commit0004").await);
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn a_stop_is_published_only_after_a_commit_in_flight_returns() {
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = Arc::new(authority(&f, &script).await);
    // The writer holds the publication lock for the length of a COMMIT attempt.
    let commit = authority.publication();
    let (locked, in_flight) = std::sync::mpsc::channel();
    let (finish, finished) = std::sync::mpsc::channel::<()>();
    let attempt = std::thread::spawn(move || {
        let _held = commit.lock().unwrap();
        locked.send(()).unwrap();
        finished
            .recv_timeout(std::time::Duration::from_secs(10))
            .unwrap();
    });
    in_flight
        .recv_timeout(std::time::Duration::from_secs(10))
        .unwrap();
    script.set(Reading::at(900));
    let sibling = authority.clone();
    let publisher = tokio::task::spawn_blocking(move || sibling.sample().is_err());
    // The regression is already visible to the sampler, but the latch waits
    // for the attempt: nothing may read it as set while the attempt runs.
    let mut early = false;
    for _ in 0..100 {
        tokio::time::sleep(std::time::Duration::from_millis(2)).await;
        early |= authority.stopped();
    }
    finish.send(()).unwrap();
    attempt.join().unwrap();
    assert!(publisher.await.unwrap(), "the sample is the stop's");
    assert!(!early, "published inside a COMMIT attempt");
    assert!(authority.stopped());
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

// ---- E156: the physical release, and the settlement after a failed start ----

use orch_core::process::{
    ExitOutcome, ExitSignal, HeldChild, HeldOwner, ProcessIdentity, ProcessStart,
};

/// A held child that stands for the test process. A release or an abort only
/// counts, so no program can run: that is what the witnesses read. The optional
/// gate parks the release transition so a sibling can be seen to wait for it.
struct Probe {
    identity: ProcessIdentity,
    released: Arc<AtomicUsize>,
    aborted: Arc<AtomicUsize>,
    gate: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
    control: Option<Arc<Control>>,
    abort_gate: Option<(oneshot::Sender<()>, oneshot::Receiver<()>)>,
}
#[async_trait::async_trait]
impl HeldOwner for Probe {
    fn identity(&self) -> &ProcessIdentity {
        &self.identity
    }
    fn try_exit(&self) -> Option<ExitOutcome> {
        None
    }
    fn release(self: Box<Self>) -> orch_core::Result<orch_core::process::SpawnedChild> {
        if let Some(control) = &self.control {
            assert!(
                control.phase.try_lock().is_err(),
                "release owns cancel ordering"
            );
        }
        if let Some((entered, go)) = &self.gate {
            entered.send(()).unwrap();
            go.recv().unwrap();
        }
        self.released.fetch_add(1, Ordering::SeqCst);
        Ok(orch_core::process::SpawnedChild {
            pid: self.identity.pid,
            stdout: None,
            stderr: None,
            stdin: None,
            exit: ExitSignal::resolved(ExitOutcome {
                code: Some(0),
                signal: None,
            }),
        })
    }
    async fn abort(self: Box<Self>) -> orch_core::Result<()> {
        self.aborted.fetch_add(1, Ordering::SeqCst);
        if let Some((entered, proceed)) = self.abort_gate {
            entered.send(()).unwrap();
            proceed.await.unwrap();
        }
        Ok(())
    }
}

/// The test process's own kernel identity, in the form the authority checks.
fn own_identity() -> ProcessIdentity {
    let ExecutionIdentity::Local {
        boot_id,
        start_ticks,
        ..
    } = orch_infra::clock::observe_local_process(std::process::id()).unwrap()
    else {
        panic!("not a local identity")
    };
    ProcessIdentity {
        pid: std::process::id(),
        start: ProcessStart::from_recorded(&format!("linux:{boot_id}:{start_ticks}")).unwrap(),
    }
}

struct Observing(ProcessIdentity);
#[async_trait::async_trait]
impl HeldProcessManager for Observing {
    async fn spawn_held(
        &self,
        _: Box<dyn orch_core::process::SpawnReservation>,
        _: orch_core::process::HeldSpawn<'_>,
    ) -> orch_core::Result<HeldChild> {
        panic!("no launch")
    }
    fn observe(&self, pid: u32) -> orch_core::Result<Option<ProcessStart>> {
        Ok((pid == self.0.pid).then(|| self.0.start.clone()))
    }
    async fn stop_identified(
        &self,
        _: &ProcessIdentity,
        _: std::time::Duration,
    ) -> orch_core::Result<orch_core::process::IdentifiedStop> {
        panic!("a PID is never the cleanup path")
    }
}

fn probe(
    gate: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
) -> (HeldChild, Arc<AtomicUsize>, Arc<AtomicUsize>) {
    let (released, aborted) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let child = HeldChild::new(Box::new(Probe {
        identity: own_identity(),
        released: released.clone(),
        aborted: aborted.clone(),
        gate,
        control: None,
        abort_gate: None,
    }));
    (child, released, aborted)
}

#[tokio::test]
async fn a_release_after_the_latch_is_refused_and_one_before_it_stands() {
    use crate::container::restart_authority::Release;
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = authority(&f, &script).await;

    // Release first: the transition runs, the latch that follows changes
    // nothing it did, and the ordinary later path (the next tick) applies.
    let (child, released, aborted) = probe(None);
    let Release::Done(done) = authority.release(child) else {
        panic!("refused with no stop")
    };
    assert!(done.is_ok());
    assert_eq!(released.load(Ordering::SeqCst), 1);
    script.set(Reading::at(900));
    assert!(authority.sample().is_err());
    assert_eq!(released.load(Ordering::SeqCst), 1);
    assert_eq!(aborted.load(Ordering::SeqCst), 0);

    // Latch first: no release transition runs. The original child comes back
    // still held, and its own owner reaps it.
    let (child, released, aborted) = probe(None);
    let Release::Refused(child) = authority.release(child) else {
        panic!("released after the latch")
    };
    assert_eq!(released.load(Ordering::SeqCst), 0, "no release frame");
    child.abort().await.unwrap();
    assert_eq!(aborted.load(Ordering::SeqCst), 1);
    assert_eq!(released.load(Ordering::SeqCst), 0);
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_latch_is_published_only_after_a_release_in_flight_returns() {
    use crate::container::restart_authority::Release;
    let f = Fixture::new("sqlite").await;
    let script = Script::new(1_000);
    let authority = Arc::new(authority(&f, &script).await);
    let (entered_tx, entered) = std::sync::mpsc::channel();
    let (go, go_rx) = std::sync::mpsc::channel();
    let (child, released, _) = probe(Some((entered_tx, go_rx)));
    let releasing = {
        let authority = authority.clone();
        std::thread::spawn(move || matches!(authority.release(child), Release::Done(Ok(_))))
    };
    entered.recv().unwrap();
    // The transition is in flight, and the operation itself holds the lock: no
    // publisher exists yet, so nothing else can be what makes this block.
    assert!(
        matches!(
            authority.publication().try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ),
        "the release in flight does not own the publication lock"
    );
    assert!(!authority.stopped());
    // A sibling's stop must wait for it.
    script.set(Reading::at(900));
    let reads = script.reads();
    let stopping = {
        let authority = authority.clone();
        std::thread::spawn(move || authority.sample().is_err())
    };
    // The sibling's own source read is the rendezvous: from there it can only
    // wait for the publication lock the release in flight holds.
    wait_for_read(&script, reads);
    assert!(
        matches!(
            authority.publication().try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ),
        "the release in flight does not hold the publication lock"
    );
    assert!(!authority.stopped(), "latched during a release in flight");
    assert_eq!(released.load(Ordering::SeqCst), 0);
    go.send(()).unwrap();
    assert!(releasing.join().unwrap(), "the release in flight stands");
    assert!(stopping.join().unwrap());
    assert!(authority.stopped());
    assert_eq!(released.load(Ordering::SeqCst), 1);
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

/// Latches the stop right after the held-release readback returned: after its
/// COMMIT, before the release. Every other write passes through.
struct LatchAfterReadback {
    inner: Arc<dyn Storage>,
    authority: Arc<Authority>,
    script: Script,
    /// The whole Running state, read in the instant the readback returned and
    /// before the stop is published.
    at_latch: Option<Arc<std::sync::Mutex<Option<String>>>>,
}
#[async_trait::async_trait]
impl Storage for LatchAfterReadback {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        let written = self.inner.write(caller, lane, work).await;
        self.latch_after(lane, written).await
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        // The readback is a daemon-owned barrier.
        let written = self
            .inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await;
        self.latch_after(lane, written).await
    }
}
impl LatchAfterReadback {
    async fn latch_after(
        &self,
        lane: Lane,
        written: orch_core::store::Result<()>,
    ) -> orch_core::store::Result<()> {
        if lane == Lane::Entities && written.is_ok() {
            if let Some(slot) = &self.at_latch {
                *slot.lock().unwrap() = Some(running_state(self.inner.as_ref()).await);
            }
            self.script.set(Reading::at(900));
            assert!(self.authority.sample().is_err());
        }
        written
    }
}

/// A claimed, Preparing start bound to `authority`, as the worker builds it.
async fn claimed(f: &Fixture, authority: &Arc<Authority>) -> start::PreparedStart {
    let mut prepared = unbound_claim(f).await;
    prepared.restart = Some(authority.clone());
    prepared
}

/// The same claim before any restart authority is bound to it.
pub(super) async fn unbound_claim(f: &Fixture) -> start::PreparedStart {
    let task = f
        .storage
        .read(caller())
        .await
        .unwrap()
        .get(EntityKind::Task, "tsk_stop0001")
        .await
        .unwrap()
        .unwrap();
    let agent = f
        .storage
        .read(caller())
        .await
        .unwrap()
        .get(EntityKind::Agent, "agent")
        .await
        .unwrap()
        .unwrap();
    let outcome = start::prepare_start(
        f.storage.as_ref(),
        caller(),
        start::StartRequest {
            selection: crate::orchestrator::claim_v2::ClaimRequest {
                task_id: "tsk_stop0001".into(),
                task_revision: task.revision,
                agent_id: "agent".into(),
                agent_revision: agent.revision,
                run_id: "run_0000001".into(),
                now_ms: 1_000,
            },
            explicit: false,
            key: "synthetic-release-request-1".into(),
            request_sha256: "a".repeat(64),
        },
        orch_core::process::NoopSpawnAdmission.reserve().await,
        CancellationToken::new(),
    )
    .await
    .unwrap();
    let PrepareOutcome::Prepared(mut prepared) = outcome else {
        panic!("not prepared")
    };
    prepared.admission = None;
    *prepared
}

fn publication() -> start::HeldPublication {
    start::HeldPublication {
        branch: None,
        prompt: "synthetic prompt".into(),
        workspace_display: "display-only".into(),
        events: vec![],
    }
}

#[tokio::test]
async fn a_latch_right_after_the_readback_refuses_the_physical_release_and_keeps_the_claim() {
    let f = Fixture::new("sqlite").await;
    seed(&f).await;
    let script = Script::new(1_000);
    let authority = Arc::new(self::authority(&f, &script).await);
    let manager = Arc::new(Observing(own_identity()));

    // Control: no stop, the same start releases once and returns the child.
    let prepared = claimed(&f, &authority).await;
    let (child, released, aborted) = probe(None);
    let fence = authority.fence(f.storage.clone());
    let started = start::commit_held_start(
        fence.as_ref(),
        caller(),
        prepared,
        child,
        manager.clone(),
        publication(),
        CancellationToken::new(),
    )
    .await
    .unwrap();
    assert_eq!(released.load(Ordering::SeqCst), 1);
    assert_eq!(aborted.load(Ordering::SeqCst), 0);
    assert!(!fence.refused());
    let Entity::Run(run) = &started.run.entity else {
        panic!("not a run")
    };
    assert_eq!(run.status, orch_domain::RunStatus::Running);
    f.sqlite.as_ref().unwrap().close().await.unwrap();

    // Latch first, immediately after the readback's COMMIT.
    let f = Fixture::new("sqlite").await;
    seed(&f).await;
    let script = Script::new(1_000);
    let authority = Arc::new(self::authority(&f, &script).await);
    let prepared = claimed(&f, &authority).await;
    let lease = prepared.lease.clone();
    let (child, released, aborted) = probe(None);
    let latching: Arc<dyn Storage> = Arc::new(LatchAfterReadback {
        inner: f.storage.clone(),
        authority: authority.clone(),
        script: script.clone(),
        at_latch: None,
    });
    let fence = authority.fence(latching);
    let refused = start::commit_held_start(
        fence.as_ref(),
        caller(),
        prepared,
        child,
        manager,
        publication(),
        CancellationToken::new(),
    )
    .await;
    let Err(StartError::AfterClaim(failure)) = refused else {
        panic!("the release followed the latch")
    };
    assert_eq!(failure.phase, StartPhase::RunningConfirmed);
    assert!(matches!(failure.cause.as_ref(), StartError::ReleaseRefused));
    assert!(failure.cleanup.is_none() && failure.delivery_cleanup.is_none());
    assert_eq!(released.load(Ordering::SeqCst), 0, "no release frame");
    assert_eq!(
        aborted.load(Ordering::SeqCst),
        1,
        "the original owner reaps"
    );
    // The refusal is the stop's, and what committed before it stands: the
    // Running row, its binding and the exact lease.
    assert_eq!(
        claim_stop(true, failure.phase, authority.stopped(), false),
        ClaimStop::Stopped
    );
    let view = f.storage.read(caller()).await.unwrap();
    let Some(Record {
        entity: Entity::Run(run),
        ..
    }) = view.get(EntityKind::Run, "run_0000001").await.unwrap()
    else {
        panic!("run lost")
    };
    assert_eq!(run.status, orch_domain::RunStatus::Running);
    let leases = view.read_leases().await.unwrap();
    assert!(leases.len() == 1 && start::same_lease(&leases[0], &lease));
    let task = lease.task.clone();
    let binding = f
        .storage
        .transaction(caller(), Lane::Entities, move |u| {
            u.get_restart_binding(&task)
        })
        .await
        .unwrap();
    assert!(binding.is_some_and(|b| start::same_lease(&b.lease, &lease)));
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn accepted_cancel_after_final_observation_aborts_the_held_child_once() {
    accepted_revocation_after_final_observation(Revocation::Cancel).await;
}

#[tokio::test]
async fn runtime_shutdown_after_final_observation_aborts_the_held_child_once() {
    accepted_revocation_after_final_observation(Revocation::Shutdown).await;
}

#[tokio::test]
async fn elapsed_revocation_after_final_observation_aborts_the_held_child_once() {
    accepted_revocation_after_final_observation(Revocation::Elapsed).await;
}

#[tokio::test]
async fn cancelled_start_settles_once_after_committed_unknown() {
    accepted_revocation_after_final_observation(Revocation::CancelWithUnknownFinish).await;
}

#[derive(Clone, Copy)]
enum Revocation {
    Cancel,
    CancelWithUnknownFinish,
    Shutdown,
    Elapsed,
}

async fn accepted_revocation_after_final_observation(revocation: Revocation) {
    let mut f = Fixture::new("memory").await;
    let (_root, _data, sql, fault) = crate::orchestrator::lifecycle_v2::finish::synthetic_sqlite();
    f.storage = Arc::new(sql.clone());
    f.sqlite = Some(sql);
    seed(&f).await;
    let script = Script::new(1_000);
    let authority = Arc::new(self::authority(&f, &script).await);
    let mut prepared = claimed(&f, &authority).await;
    let control = Arc::new(Control::new());
    prepared.control = Some(control.clone());
    let lease = prepared.lease.clone();
    let ambiguous_finish = matches!(revocation, Revocation::CancelWithUnknownFinish);
    let (writes, cut) =
        super::disposal::CountWrites::hold_cancelled_finish(f.storage.clone(), fault, &lease);
    let mut deps = dependencies_for(&f, f.root.path()).await;
    if ambiguous_finish {
        deps.storage = writes.clone();
    }
    let spool = crate::orchestrator::lifecycle_v2::finish::disposal_test_spool(&f).await;
    let runtime = Runtime::new(deps, spool.clone(), lease.lineage.clone()).unwrap();
    runtime
        .cancels
        .lock()
        .unwrap()
        .insert(lease.task.clone(), control.clone());
    let (reached, boundary) = oneshot::channel();
    let (proceed, wait) = oneshot::channel();
    *control.seams.before_release.lock().unwrap() = Some((reached, wait));
    let (aborting, abort_entered) = oneshot::channel();
    let (release_abort, hold_abort) = oneshot::channel();
    let (released, aborted) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let child = HeldChild::new(Box::new(Probe {
        identity: own_identity(),
        released: released.clone(),
        aborted: aborted.clone(),
        gate: None,
        control: None,
        abort_gate: Some((aborting, hold_abort)),
    }));
    let fence = authority.fence(f.storage.clone());
    let start = start::commit_held_start(
        fence.as_ref(),
        caller(),
        prepared,
        child,
        Arc::new(Observing(own_identity())),
        publication(),
        control.token.clone(),
    );
    let released_abort = AtomicBool::new(false);
    let controller = async {
        boundary.await.unwrap();
        match revocation {
            Revocation::Cancel | Revocation::CancelWithUnknownFinish => {
                assert!(runtime.cancel(&lease.task).await)
            }
            Revocation::Shutdown => {
                assert!(runtime.shutdown().await.stopping);
                assert!(control.token.is_cancelled());
            }
            Revocation::Elapsed => {
                script.set(Reading::at(900));
                assert!(authority.sample().is_err());
            }
        }
        assert_eq!(released.load(Ordering::SeqCst), 0);
        assert_eq!(aborted.load(Ordering::SeqCst), 0);
        proceed.send(()).unwrap();
        abort_entered.await.unwrap();
        assert!(
            control.phase.try_lock().is_ok(),
            "cancel lock held across abort"
        );
        assert!(
            authority.publication().try_lock().is_ok(),
            "publication lock held across abort"
        );
        let view = f.storage.read(caller()).await.unwrap();
        assert!(
            view.read_lease(&lease.task)
                .await
                .unwrap()
                .is_some_and(|actual| start::same_lease(&actual, &lease))
        );
        assert_eq!(released.load(Ordering::SeqCst), 0);
        assert_eq!(aborted.load(Ordering::SeqCst), 1);
        eprintln!("B2 revocation won, original abort held, release=0 abort=1");
        drop(view);
        released_abort.store(true, Ordering::SeqCst);
        release_abort.send(()).unwrap();
    };
    let start = async {
        let result = start.await;
        assert!(
            released_abort.load(Ordering::SeqCst),
            "start returned before abort completed"
        );
        result
    };
    let (refused, ()) = tokio::time::timeout(std::time::Duration::from_secs(10), async {
        tokio::join!(start, controller)
    })
    .await
    .expect("post-observation barrier or held abort did not complete");
    let Err(StartError::AfterClaim(failure)) = refused else {
        panic!("cancel-first start did not abort");
    };
    assert_eq!(failure.phase, StartPhase::RunningConfirmed);
    assert!(match revocation {
        Revocation::Elapsed => matches!(failure.cause.as_ref(), StartError::ReleaseRefused),
        Revocation::Cancel | Revocation::CancelWithUnknownFinish | Revocation::Shutdown =>
            matches!(failure.cause.as_ref(), StartError::Cancelled),
    });
    assert!(failure.cleanup.is_none());
    assert_eq!(released.load(Ordering::SeqCst), 0);
    assert_eq!(aborted.load(Ordering::SeqCst), 1);
    eprintln!("revocation first: awaited typed abort; release=0 abort=1");
    if ambiguous_finish {
        let view = f.storage.read(caller()).await.unwrap();
        let before = view
            .get(EntityKind::Run, &lease.run)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(&before.entity, Entity::Run(run) if run.status == RunStatus::Running));
        let Entity::Task(task) = view
            .get(EntityKind::Task, &lease.task)
            .await
            .unwrap()
            .unwrap()
            .entity
        else {
            panic!("task row missing")
        };
        let Entity::Agent(agent) = view
            .get(EntityKind::Agent, &lease.agent)
            .await
            .unwrap()
            .unwrap()
            .entity
        else {
            panic!("agent row missing")
        };
        assert!(spool.select().await.unwrap().selected.is_none());
        assert_eq!(writes.executes.load(Ordering::SeqCst), 0);
        drop(view);
        let settlement = settle_failed_start(
            &runtime.deps,
            &runtime.finish,
            &runtime.serial,
            &control,
            Some(&authority),
            &task,
            &agent,
            Instant::now(),
            failure,
        );
        tokio::pin!(settlement);
        let observed = async {
            cut.entered.notified().await;
            let view = f.storage.read(caller()).await.unwrap();
            let after = view
                .get(EntityKind::Run, &lease.run)
                .await
                .unwrap()
                .unwrap();
            assert_eq!(after.revision, before.revision.next().unwrap());
            assert!(matches!(after.entity, Entity::Run(run) if run.status == RunStatus::Cancelled));
            assert!(view.read_lease(&lease.task).await.unwrap().is_none());
            let selected = spool.select().await.unwrap().selected.unwrap();
            let crate::container::finish_spool::port::StoredFinish::V2(record) = selected.record()
            else {
                panic!("expected exact cancelled finish")
            };
            assert_eq!((&record.run, record.epoch), (&lease.run, lease.epoch));
            assert!(runtime.finish.holds_unconfirmed_finish(record).await);
            // The confirmation barrier, then the one finish.
            assert_eq!(writes.submits.load(Ordering::SeqCst), 2);
            assert_eq!(writes.executes.load(Ordering::SeqCst), 2);
        };
        tokio::select! {
            result = &mut settlement => panic!("X4a: cancelled finish returned before readback: {result:?}"),
            result = tokio::time::timeout(std::time::Duration::from_secs(10), observed) => {
                result.expect("X4a: readback barrier not reached");
            }
        }
        cut.release.notify_one();
        assert!(matches!(settlement.await.unwrap(), Outcome::Cancelled));
        assert_eq!(writes.executes.load(Ordering::SeqCst), 2);
        assert!(spool.select().await.unwrap().selected.is_none());
        assert_eq!(runtime.finish.report().await.removed, 1);
        assert_eq!(released.load(Ordering::SeqCst), 0);
        assert_eq!(aborted.load(Ordering::SeqCst), 1);
        eprintln!(
            "X4a: one cancelled terminal transition, physical callback and settlement after readback"
        );
    }

    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test]
async fn physical_release_holds_cancel_order_and_later_cancel_keeps_the_original_child() {
    release_before_runtime_revocation(false).await;
}

#[tokio::test]
async fn physical_release_first_keeps_the_original_child_through_runtime_shutdown() {
    release_before_runtime_revocation(true).await;
}

async fn release_before_runtime_revocation(shutdown: bool) {
    let f = Fixture::new("sqlite").await;
    seed(&f).await;
    let script = Script::new(1_000);
    let authority = Arc::new(self::authority(&f, &script).await);
    let mut prepared = claimed(&f, &authority).await;
    let control = Arc::new(Control::new());
    prepared.control = Some(control.clone());
    let lease = prepared.lease.clone();
    let deps = dependencies_for(&f, f.root.path()).await;
    let spool = crate::orchestrator::lifecycle_v2::finish::disposal_test_spool(&f).await;
    let runtime = Runtime::new(deps, spool, lease.lineage.clone()).unwrap();
    runtime
        .cancels
        .lock()
        .unwrap()
        .insert(lease.task.clone(), control.clone());
    let (released, aborted) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
    let identity = own_identity();
    let child = HeldChild::new(Box::new(Probe {
        identity: identity.clone(),
        released: released.clone(),
        aborted: aborted.clone(),
        gate: None,
        control: Some(control.clone()),
        abort_gate: None,
    }));
    let fence = authority.fence(f.storage.clone());
    let started = start::commit_held_start(
        fence.as_ref(),
        caller(),
        prepared,
        child,
        Arc::new(Observing(identity.clone())),
        publication(),
        control.token.clone(),
    )
    .await
    .unwrap();
    assert_eq!(released.load(Ordering::SeqCst), 1);
    if shutdown {
        assert!(runtime.shutdown().await.stopping);
        assert!(control.token.is_cancelled());
    } else {
        assert!(runtime.cancel(&lease.task).await);
    }
    assert_eq!(started.child.pid, identity.pid);
    assert_eq!(started.child.exit.wait().await.code, Some(0));
    assert_eq!(aborted.load(Ordering::SeqCst), 0);
    eprintln!("release first: release=1 abort=0 original exit retained");
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

/// Counts the finishes the owner persists, and passes everything on.
struct SpySpool {
    inner: Arc<dyn FinishSpool>,
    persisted: Arc<AtomicUsize>,
}
type SpoolResult<T> = crate::container::finish_spool::port::Result<T>;
#[async_trait::async_trait]
impl FinishSpool for SpySpool {
    async fn persist(&self, finish: FinishRecord) -> SpoolResult<()> {
        self.persisted.fetch_add(1, Ordering::SeqCst);
        self.inner.persist(finish).await
    }
    async fn select(&self) -> SpoolResult<crate::container::finish_spool::port::Selection> {
        self.inner.select().await
    }
    async fn traverse(
        &self,
        cursor: &crate::container::finish_spool::port::FinishTraversal,
    ) -> SpoolResult<crate::container::finish_spool::port::TraversalStep> {
        self.inner.traverse(cursor).await
    }
    async fn select_exact(
        &self,
        finish: FinishRecord,
    ) -> SpoolResult<Option<Arc<dyn crate::container::finish_spool::port::SelectedFinish>>> {
        self.inner.select_exact(finish).await
    }
}

/// Refuses every write the confirmation makes, as a full writer queue would,
/// and passes reads on.
struct Overloaded(Arc<dyn Storage>);
#[async_trait::async_trait]
impl Storage for Overloaded {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.0.read(caller).await
    }
    async fn write(&self, _: Caller, _: Lane, _: WriteWork) -> orch_core::store::Result<()> {
        Err(StoreError::Backend(orch_core::Error::other(
            "synthetic writer overload",
        )))
    }
    async fn write_daemon_owned(
        &self,
        _: Caller,
        _: Lane,
        _: WriteWork,
        _: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        Err(StoreError::Backend(orch_core::Error::other(
            "synthetic writer overload",
        )))
    }
}

/// One start that failed after its claim, settled by the worker's own function
/// over real SQLite and the real finish owner.
struct Settled {
    result: Result<Outcome>,
    persisted: usize,
    admitted: bool,
    run: Option<orch_domain::RunStatus>,
    leases: usize,
}
struct Case {
    phase: StartPhase,
    cause: fn() -> StartError,
    cleanup: Option<orch_core::Error>,
    delivery_cleanup: Option<orch_core::Error>,
    latched: bool,
    cancel: bool,
    /// The confirmation's write fails for a reason of its own (overload), with
    /// the exact lease still current.
    failing_confirmation: bool,
}
impl Case {
    fn new(phase: StartPhase) -> Self {
        Self {
            phase,
            cause: || StartError::Process(orch_core::Error::other("delivery failed")),
            cleanup: None,
            delivery_cleanup: None,
            latched: false,
            cancel: false,
            failing_confirmation: false,
        }
    }
}
async fn settle(case: Case) -> Settled {
    settle_with(case, |_, _, _| {}).await
}
/// As `settle`, with `arrange` run last, after the authority, the script and the
/// control exist and before the worker's function is called: it pins the
/// worker's seams.
async fn settle_with(
    case: Case,
    arrange: impl FnOnce(&Arc<Authority>, &Script, &Arc<Control>),
) -> Settled {
    let f = Fixture::new("sqlite").await;
    seed(&f).await;
    let root = tempfile::tempdir().unwrap();
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let script = Script::new(1_000);
    let authority = Arc::new(authority(&f, &script).await);
    let mut deps = dependencies_for(&f, root.path()).await;
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
    let persisted = Arc::new(AtomicUsize::new(0));
    deps.workspace = ports.workspace;
    let spool = Arc::new(SpySpool {
        inner: ports.spool,
        persisted: persisted.clone(),
    });
    let runtime = Runtime::new_bound(deps, spool, authority.clone())
        .await
        .unwrap();
    let prepared = claimed(&f, &authority).await;
    if case.latched {
        script.set(Reading::at(900));
        assert!(authority.sample().is_err());
    }
    let control = Arc::new(Control::new());
    if case.cancel {
        assert!(control.cancel());
    }
    let Entity::Task(task) = &prepared.task.entity else {
        panic!("not a task")
    };
    let Entity::Agent(agent) = &prepared.agent.entity else {
        panic!("not an agent")
    };
    let failure = Box::new(start::ClaimFailure {
        claim: start::ClaimedStart {
            caller: caller(),
            task: prepared.task.clone(),
            agent_revision: prepared.agent.revision,
            run: prepared.run.clone(),
            lease: prepared.lease.clone(),
            intent: prepared.intent.clone(),
            process: None,
        },
        phase: case.phase,
        cause: Box::new((case.cause)()),
        cleanup: case.cleanup,
        delivery_cleanup: case.delivery_cleanup,
        cleanup_outcome: None,
    });
    arrange(&authority, &script, &control);
    let deps = if case.failing_confirmation {
        Arc::new(
            runtime
                .deps
                .rebound(Arc::new(Overloaded(runtime.deps.storage.clone()))),
        )
    } else {
        runtime.deps.clone()
    };
    let result = settle_failed_start(
        &deps,
        &runtime.finish,
        &runtime.serial,
        &control,
        runtime.authority.as_deref(),
        task,
        agent,
        Instant::now(),
        failure,
    )
    .await;
    let view = f.storage.read(caller()).await.unwrap();
    let run = match view.get(EntityKind::Run, "run_0000001").await.unwrap() {
        Some(Record {
            entity: Entity::Run(run),
            ..
        }) => Some(run.status),
        _ => None,
    };
    let leases = view.read_leases().await.unwrap().len();
    drop(view);
    let admitted = matches!(*control.phase.lock().unwrap(), ControlPhase::Completing);
    let settled = Settled {
        result,
        persisted: persisted.load(Ordering::SeqCst),
        admitted,
        run,
        leases,
    };
    f.sqlite.as_ref().unwrap().close().await.unwrap();
    settled
}

#[tokio::test]
async fn an_independent_confirmation_failure_with_a_current_lease_settles_nothing() {
    let settled = settle(Case {
        failing_confirmation: true,
        ..Case::new(StartPhase::RunningConfirmed)
    })
    .await;
    // Both causes stay typed, neither relabelled as the stop.
    let Err(Error::UnconfirmedStart {
        start,
        confirmation,
    }) = &settled.result
    else {
        panic!("{:?}", settled.result)
    };
    assert!(matches!(confirmation.as_ref(), StoreError::Backend(_)));
    assert!(
        matches!(
            start.as_ref(),
            StartError::AfterClaim(failure)
                if failure.phase == StartPhase::RunningConfirmed
                    && matches!(failure.cause.as_ref(), StartError::Process(_))
        ),
        "{start:?}"
    );
    // No admission, no spool, no finish, no lease release: the exact lease and
    // the run row stay for R41.
    assert!(!settled.admitted, "completion admitted");
    assert_eq!(settled.persisted, 0, "a finish was spooled");
    assert_eq!(settled.leases, 1, "the lease was released");
    assert_eq!(settled.run, Some(orch_domain::RunStatus::Preparing));
    let shown = settled.result.unwrap_err().to_string();
    assert!(shown.contains("delivery failed") && shown.contains("claim confirmation"));
}

#[tokio::test]
async fn a_confirmed_start_failure_finishes_normally() {
    let settled = settle(Case::new(StartPhase::RunningConfirmed)).await;
    // The failed run is settled: the start is the worker's outcome.
    assert!(
        matches!(
            &settled.result,
            Ok(Outcome::Finished(Disposition::Committed))
        ),
        "{:?}",
        settled.result
    );
    assert!(settled.admitted);
    assert_eq!(settled.persisted, 1);
    assert_eq!(settled.leases, 0, "the confirmed claim's lease is released");
    assert_eq!(settled.run, Some(orch_domain::RunStatus::Failed));
}

#[tokio::test]
async fn a_stop_refusing_the_confirmation_is_primary_and_settles_nothing() {
    // The latch arrives before the confirmation: the stop is the typed primary
    // and the start failure rides along, whatever cleanup did.
    for cleanup in [None, Some(orch_core::Error::other("original not reaped"))] {
        let settled = settle(Case {
            latched: true,
            cleanup,
            ..Case::new(StartPhase::RunningConfirmed)
        })
        .await;
        let Err(Error::ElapsedStopped(stop)) = &settled.result else {
            panic!("{:?}", settled.result)
        };
        assert!(
            matches!(stop.start.as_deref(), Some(StartError::AfterClaim(_))),
            "{stop:?}"
        );
        assert!(!settled.admitted);
        assert_eq!(settled.persisted, 0);
        assert_eq!(settled.leases, 1);
        assert_eq!(settled.run, Some(orch_domain::RunStatus::Preparing));
    }
}

#[tokio::test]
async fn a_release_the_stop_refused_is_primary_with_both_cleanup_errors_typed_beside_it() {
    let settled = settle(Case {
        cause: || StartError::ReleaseRefused,
        cleanup: Some(orch_core::Error::other("original not reaped")),
        delivery_cleanup: Some(orch_core::Error::other("delivery not reaped")),
        latched: true,
        ..Case::new(StartPhase::RunningConfirmed)
    })
    .await;
    let Err(Error::ElapsedStopped(stop)) = &settled.result else {
        panic!("{:?}", settled.result)
    };
    let Some(StartError::AfterClaim(failure)) = stop.start.as_deref() else {
        panic!("{stop:?}")
    };
    assert!(failure.cleanup.is_some() && failure.delivery_cleanup.is_some());
    assert!(matches!(failure.cause.as_ref(), StartError::ReleaseRefused));
    assert!(stop.adapter.is_none() && stop.cleanup.is_none());
    assert_eq!((settled.persisted, settled.leases), (0, 1));
    assert!(!settled.admitted);
}

#[tokio::test]
async fn unresolved_cleanup_without_a_stop_keeps_its_own_outcome_and_settles_nothing() {
    for phase in [StartPhase::Preparing, StartPhase::RunningConfirmed] {
        let settled = settle(Case {
            cleanup: Some(orch_core::Error::other("original not reaped")),
            ..Case::new(phase)
        })
        .await;
        assert!(
            matches!(&settled.result, Err(Error::Start(error)) if matches!(error.as_ref(), StartError::AfterClaim(_))),
            "{phase:?}: {:?}",
            settled.result
        );
        assert_eq!((settled.persisted, settled.leases), (0, 1), "{phase:?}");
        assert!(!settled.admitted);
    }
}

#[tokio::test]
async fn a_known_preparing_start_is_failed_after_a_latch_despite_an_accepted_cancellation() {
    // Latched: C-1's ordinary Failed finish, the accepted cancellation having
    // no say. The Running publication was refused by the stop itself here.
    {
        let settled = settle(Case {
            cause: || StartError::Store(StoreError::StaleEpoch),
            latched: true,
            cancel: true,
            ..Case::new(StartPhase::Preparing)
        })
        .await;
        // Latched or not, a Failed finish that settled is the worker's outcome.
        assert!(
            matches!(
                &settled.result,
                Ok(Outcome::Finished(Disposition::Committed))
            ),
            "{:?}",
            settled.result
        );
        assert_eq!(settled.run, Some(orch_domain::RunStatus::Failed));
        assert_eq!((settled.persisted, settled.leases), (1, 0));
    }
    // Unlatched, the same accepted cancellation keeps its existing outcome.
    let settled = settle(Case {
        cause: || StartError::Cancelled,
        cancel: true,
        ..Case::new(StartPhase::Preparing)
    })
    .await;
    assert!(
        matches!(&settled.result, Ok(Outcome::Cancelled)),
        "{:?}",
        settled.result
    );
    assert_eq!(settled.run, Some(orch_domain::RunStatus::Cancelled));
    assert_eq!((settled.persisted, settled.leases), (1, 0));
    // And an ordinary unlatched failure is Failed, as before.
    let settled = settle(Case::new(StartPhase::Preparing)).await;
    assert!(matches!(
        &settled.result,
        Ok(Outcome::Finished(Disposition::Committed))
    ));
    assert_eq!(settled.run, Some(orch_domain::RunStatus::Failed));
}

/// A Preparing start with definite cleanup (C-1), settled over real SQLite and
/// the real finish owner, whose latch is published at a pinned moment.
fn preparing(cause: fn() -> StartError, cancel: bool) -> Case {
    Case {
        cause,
        cancel,
        ..Case::new(StartPhase::Preparing)
    }
}

#[tokio::test]
async fn a_stop_that_wins_between_classification_and_admission_fails_the_start_even_when_cancelled()
{
    // The latch is clear when the start is classified, and published by a
    // sibling before the terminal is chosen and the completion admitted: the
    // stop is first, so C-1's ordinary Failed finish, whatever was accepted.
    for (cause, cancel, row) in [
        (
            (|| StartError::Store(StoreError::StaleEpoch)) as fn() -> StartError,
            true,
            "a refused publication, cancel accepted",
        ),
        (
            (|| StartError::Cancelled) as fn() -> StartError,
            true,
            "a cancelled start, cancel accepted",
        ),
        (
            (|| StartError::Store(StoreError::StaleEpoch)) as fn() -> StartError,
            false,
            "a refused publication, no cancel",
        ),
    ] {
        let fired = Arc::new(AtomicUsize::new(0));
        let pinned = fired.clone();
        // What another cancel answers once the terminal is chosen and before
        // the finish is submitted (None: that point was not reached).
        let again = Arc::new(std::sync::Mutex::new(None));
        let asked = again.clone();
        let settled = settle_with(
            preparing(cause, cancel),
            move |authority, script, control| {
                let (authority, script) = (authority.clone(), script.clone());
                assert!(!authority.stopped());
                *control.seams.classified.lock().unwrap() = Some(Box::new(move || {
                    // Nothing is held here: a sibling's stop publishes in full.
                    script.set(Reading::at(900));
                    assert!(authority.sample().is_err());
                    assert!(authority.stopped());
                    pinned.fetch_add(1, Ordering::SeqCst);
                }));
                let cancelling = control.clone();
                *control.seams.ordered.lock().unwrap() = Some(Box::new(move || {
                    *asked.lock().unwrap() = Some(cancelling.cancel());
                }));
            },
        )
        .await;
        assert_eq!(
            fired.load(Ordering::SeqCst),
            1,
            "{row}: the seam did not run"
        );
        assert_eq!(
            *again.lock().unwrap(),
            Some(false),
            "{row}: a cancel was accepted after Failed was chosen"
        );
        assert!(
            matches!(
                &settled.result,
                Ok(Outcome::Finished(Disposition::Committed))
            ),
            "{row}: {:?}",
            settled.result
        );
        assert_eq!(settled.run, Some(orch_domain::RunStatus::Failed), "{row}");
        assert_eq!((settled.persisted, settled.leases), (1, 0), "{row}");
    }
}

#[tokio::test]
async fn an_admission_that_wins_the_latch_keeps_its_outcome_and_the_stop_waits_for_it() {
    // The latch was clear when the terminal was chosen and the completion
    // admitted. A sibling's stop reaches its own source read while that step
    // runs, and can only publish once the step returns: the ordinary outcome
    // stands, accepted cancellation or not, and the stop follows it. A start
    // that itself ended as cancelled finishes Cancelled with none accepted.
    for (cancel, cause) in [
        (
            true,
            (|| StartError::Store(StoreError::StaleEpoch)) as fn() -> StartError,
        ),
        (false, || StartError::Store(StoreError::StaleEpoch)),
        (false, || StartError::Cancelled),
    ] {
        let publisher = Arc::new(std::sync::Mutex::new(None));
        let published = publisher.clone();
        let authority_seen = Arc::new(std::sync::Mutex::new(None));
        let seen = authority_seen.clone();
        let settled = settle_with(
            preparing(cause, cancel),
            move |authority, script, control| {
                let (authority, script) = (authority.clone(), script.clone());
                *seen.lock().unwrap() = Some(authority.clone());
                *control.seams.ordered.lock().unwrap() = Some(Box::new(move || {
                    // The operation owns the lock before any publisher exists,
                    // so nothing else can be what makes the probe block.
                    assert!(
                        matches!(
                            authority.publication().try_lock(),
                            Err(std::sync::TryLockError::WouldBlock)
                        ),
                        "the terminal choice does not own the publication lock"
                    );
                    assert!(!authority.stopped(), "latched before any publisher");
                    script.set(Reading::at(900));
                    let reads = script.reads();
                    let sibling = authority.clone();
                    *published.lock().unwrap() =
                        Some(std::thread::spawn(move || sibling.sample().is_err()));
                    wait_for_read(&script, reads);
                    // Inside the step: the lock is held and the latch clear.
                    assert!(
                        matches!(
                            authority.publication().try_lock(),
                            Err(std::sync::TryLockError::WouldBlock)
                        ),
                        "the terminal choice is not under the publication lock"
                    );
                    assert!(!authority.stopped(), "latched inside the admission");
                }));
            },
        )
        .await;
        let sibling = publisher
            .lock()
            .unwrap()
            .take()
            .expect("the seam did not run");
        assert!(
            sibling.join().unwrap(),
            "the sibling's sample is the stop's"
        );
        assert!(authority_seen.lock().unwrap().as_ref().unwrap().stopped());
        if cancel || matches!(cause(), StartError::Cancelled) {
            assert!(
                matches!(&settled.result, Ok(Outcome::Cancelled)),
                "{:?}",
                settled.result
            );
            assert_eq!(settled.run, Some(orch_domain::RunStatus::Cancelled));
        } else {
            assert!(
                matches!(
                    &settled.result,
                    Ok(Outcome::Finished(Disposition::Committed))
                ),
                "{:?}",
                settled.result
            );
            assert_eq!(settled.run, Some(orch_domain::RunStatus::Failed));
        }
        assert_eq!(
            (settled.persisted, settled.leases),
            (1, 0),
            "cancel={cancel}"
        );
    }
}

#[test]
fn a_displayed_compound_diagnostic_is_bounded_and_never_prints_the_claim() {
    use orch_core::store::intents::{Intent, IntentPayload};
    let failure = || start::ClaimFailure {
        claim: start::ClaimedStart {
            caller: caller(),
            task: some_run(),
            agent_revision: orch_core::store::Revision::ONE,
            run: some_run(),
            lease: lease_literal(),
            intent: Intent {
                id: 1,
                payload: IntentPayload::ProcessStart {
                    run: "run_0000001".into(),
                },
                created_at: 0,
                done_at: None,
            },
            process: None,
        },
        phase: StartPhase::RunningConfirmed,
        cause: Box::new(StartError::Process(orch_core::Error::other(
            "c".repeat(100_000),
        ))),
        cleanup: Some(orch_core::Error::other("u".repeat(100_000))),
        delivery_cleanup: Some(orch_core::Error::other("d".repeat(100_000))),
        cleanup_outcome: None,
    };
    let stop = Error::elapsed_stopped_start(Box::new(failure()));
    let unconfirmed = Error::UnconfirmedStart {
        start: Box::new(StartError::AfterClaim(Box::new(failure()))),
        confirmation: Box::new(StoreError::Backend(orch_core::Error::other(
            "k".repeat(100_000),
        ))),
    };
    for error in [&stop, &unconfirmed] {
        let shown = error.to_string();
        assert!(shown.len() < 2_000, "{} bytes", shown.len());
        assert!(shown.contains("truncated"), "{shown}");
        // The claim's records and lease never reach a displayed error.
        for private in ["lineage", "tsk_confirm0001", "Revision(", "daemon"] {
            assert!(!shown.contains(private), "{private} in {shown}");
        }
    }
    // Only the rendering is cut: the typed values stay whole in memory.
    let Error::ElapsedStopped(stop) = stop else {
        panic!("not the stop")
    };
    let Some(StartError::AfterClaim(kept)) = stop.start.as_deref() else {
        panic!("secondary lost")
    };
    assert_eq!(kept.cleanup.as_ref().unwrap().to_string().len(), 100_000);
    assert_eq!(
        kept.delivery_cleanup.as_ref().unwrap().to_string().len(),
        100_000
    );
}

// ---- E160: both release orders over a real held child ----

/// The Running state of the one start, whole: the run, its task and agent
/// rows, every lease and the restart binding, rendered in full so that any
/// difference between two readings shows.
async fn running_state(storage: &dyn Storage) -> String {
    let view = storage.read(caller()).await.unwrap();
    let run = view.get(EntityKind::Run, "run_0000001").await.unwrap();
    let task = view.get(EntityKind::Task, "tsk_stop0001").await.unwrap();
    let agent = view.get(EntityKind::Agent, "agent").await.unwrap();
    let leases = view.read_leases().await.unwrap();
    drop(view);
    let binding = storage
        .transaction(caller(), Lane::Entities, |u| {
            u.get_restart_binding("tsk_stop0001")
        })
        .await
        .unwrap();
    format!("{run:#?}\n{task:#?}\n{agent:#?}\n{leases:#?}\n{binding:#?}")
}

/// The real held child behind two counters. `release` is the one call that
/// writes the release frame, so a count of zero is zero frames. The gate parks
/// the release, which runs under the publication lock, so that a sibling's stop
/// can be seen to wait for it.
struct Watched {
    inner: HeldChild,
    released: Arc<AtomicUsize>,
    aborted: Arc<AtomicUsize>,
    gate: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
}
#[async_trait::async_trait]
impl HeldOwner for Watched {
    fn identity(&self) -> &ProcessIdentity {
        self.inner.identity()
    }
    fn try_exit(&self) -> Option<ExitOutcome> {
        self.inner.try_exit()
    }
    fn release(self: Box<Self>) -> orch_core::Result<orch_core::process::SpawnedChild> {
        if let Some((entered, go)) = &self.gate {
            entered.send(()).unwrap();
            go.recv().unwrap();
        }
        self.released.fetch_add(1, Ordering::SeqCst);
        self.inner.release()
    }
    async fn abort(self: Box<Self>) -> orch_core::Result<()> {
        self.aborted.fetch_add(1, Ordering::SeqCst);
        self.inner.abort().await
    }
}

/// The existing native held fixture: the local bootstrap binary, a private
/// root, and an adapter command whose first act is the execution sentinel.
struct Native {
    root: tempfile::TempDir,
    manager: Arc<orch_infra::process::held::LinuxHeldProcessManager>,
    work: Arc<orch_infra::process::gate::SpawnWork>,
    _seal: crate::container::held_launch::tests::Seal,
    factory: Arc<crate::container::held_launch::Factory>,
    released: Arc<AtomicUsize>,
    aborted: Arc<AtomicUsize>,
}
impl Native {
    fn new() -> Self {
        let root = tempfile::tempdir().unwrap();
        let (manager, work, seal) = real(root.path());
        let factory = Arc::new(factory_for(
            Arc::new(orch_infra::process::SystemProcessManager),
            manager.clone(),
            1,
        ));
        Self {
            root,
            manager,
            work,
            _seal: seal,
            factory,
            released: Arc::new(AtomicUsize::new(0)),
            aborted: Arc::new(AtomicUsize::new(0)),
        }
    }
    fn sentinel(&self) -> std::path::PathBuf {
        self.root.path().join("marker")
    }
}

/// What one native start left: its outcome, and the continuation that owns the
/// delivery and the native cleanup, handed back as the worker's lifecycle
/// entry holds it.
struct NativeStart {
    outcome: std::result::Result<start::LifecycleOutcome, StartError>,
    continuation: Option<crate::container::held_launch::Continuation>,
    identity: ProcessIdentity,
}

/// The worker's own start, over real SQLite and a real held child, through the
/// same lifecycle entry the adapter start uses. `storage` is where every write
/// goes (fenced, as in production); the child is held behind `Watched`.
async fn native_start(
    scratch: Arc<crate::container::RetryDiagnosticScratch>,
    authority: Arc<Authority>,
    storage: Arc<dyn Storage>,
    native: (
        Arc<crate::container::held_launch::Factory>,
        Arc<orch_infra::process::held::LinuxHeldProcessManager>,
        std::path::PathBuf,
        Arc<AtomicUsize>,
        Arc<AtomicUsize>,
    ),
    gate: Option<(std::sync::mpsc::Sender<()>, std::sync::mpsc::Receiver<()>)>,
    task_revision: orch_core::store::Revision,
    agent_revision: orch_core::store::Revision,
) -> NativeStart {
    let (factory, manager, root, released, aborted) = native;
    let slot = Arc::new(std::sync::Mutex::new(None));
    let continuation = slot.clone();
    let identity = Arc::new(std::sync::Mutex::new(None));
    let held_identity = identity.clone();
    let outcome = start::start_lifecycle(
        start::StartContext {
            owned: true,
            storage: storage.as_ref(),
            caller: caller(),
            scratch,
            diagnostic_limit: 2,
            cancellation: CancellationToken::new(),
        },
        start::StartRequest {
            selection: crate::orchestrator::claim_v2::ClaimRequest {
                task_id: "tsk_stop0001".into(),
                task_revision,
                agent_id: "agent".into(),
                agent_revision,
                run_id: "run_0000001".into(),
                now_ms: 1_000,
            },
            explicit: false,
            key: "synthetic-native-release-1".into(),
            request_sha256: "a".repeat(64),
        },
        orch_core::process::NoopSpawnAdmission.reserve().await,
        |_| Ok(()),
        |mut prepared| async move {
            let mut input = crate::container::held_launch::tests::params(&root);
            input.config.command = Some("printf x >> marker; printf real-output".into());
            let launch = factory
                .start("shell", input, prepared.admission.take().unwrap())?
                .hold(HeldEntry::SharedRoot(&root))
                .await?;
            let (child, continuation) = launch.into_parts()?;
            *held_identity.lock().unwrap() = Some(child.identity().clone());
            *slot.lock().unwrap() = Some(continuation);
            prepared.restart = Some(authority);
            Ok(start::PreparedLaunch {
                prepared,
                child: HeldChild::new(Box::new(Watched {
                    inner: child,
                    released,
                    aborted,
                    gate,
                })),
                publication: start::HeldPublication {
                    branch: None,
                    prompt: "synthetic prompt".into(),
                    workspace_display: root.display().to_string(),
                    events: vec![],
                },
            })
        },
        manager,
    )
    .await;
    let identity = identity.lock().unwrap().clone().expect("a child was held");
    let continuation = continuation.lock().unwrap().take();
    NativeStart {
        outcome,
        continuation,
        identity,
    }
}

/// The task and agent revisions the start selects.
async fn revisions(f: &Fixture) -> (orch_core::store::Revision, orch_core::store::Revision) {
    let view = f.storage.read(caller()).await.unwrap();
    let task = view
        .get(EntityKind::Task, "tsk_stop0001")
        .await
        .unwrap()
        .unwrap();
    let agent = view.get(EntityKind::Agent, "agent").await.unwrap().unwrap();
    (task.revision, agent.revision)
}

#[tokio::test]
async fn a_latch_right_after_the_readback_keeps_a_real_held_child_from_executing() {
    let f = Fixture::new("sqlite").await;
    seed(&f).await;
    let script = Script::new(1_000);
    let authority = Arc::new(self::authority(&f, &script).await);
    let native = Native::new();
    let at_latch = Arc::new(std::sync::Mutex::new(None));
    let latching: Arc<dyn Storage> = Arc::new(LatchAfterReadback {
        inner: f.storage.clone(),
        authority: authority.clone(),
        script: script.clone(),
        at_latch: Some(at_latch.clone()),
    });
    let (task_revision, agent_revision) = revisions(&f).await;
    let started = native_start(
        f.scratch.clone(),
        authority.clone(),
        authority.fence(latching),
        (
            native.factory.clone(),
            native.manager.clone(),
            native.root.path().into(),
            native.released.clone(),
            native.aborted.clone(),
        ),
        None,
        task_revision,
        agent_revision,
    )
    .await;

    // The stop won the release: typed, with Running committed and the child
    // still held, so the original owner reaps and the claim stays for R41.
    let Err(StartError::AfterClaim(failure)) = started.outcome else {
        panic!("the release followed the latch")
    };
    assert_eq!(failure.phase, StartPhase::RunningConfirmed);
    assert!(matches!(failure.cause.as_ref(), StartError::ReleaseRefused));
    assert!(failure.cleanup.is_none() && failure.delivery_cleanup.is_none());
    assert_eq!(
        claim_stop(true, failure.phase, authority.stopped(), false),
        ClaimStop::Stopped
    );
    // The worker's delivery cleanup, as the lifecycle entry runs it.
    started
        .continuation
        .expect("the delivery is owned until cleanup")
        .abort()
        .await
        .unwrap();

    // No release frame was written: the one call that writes it never ran. The
    // original owner aborted, and the original child's exit is observed twice,
    // through its own owner's confirmed reap and from the kernel.
    assert_eq!(native.released.load(Ordering::SeqCst), 0, "a release frame");
    assert_eq!(
        native.aborted.load(Ordering::SeqCst),
        1,
        "the original reaps"
    );
    assert!(
        native
            .manager
            .observe(started.identity.pid)
            .unwrap()
            .is_none(),
        "the original child is still alive"
    );
    tokio::time::timeout(std::time::Duration::from_secs(5), native.work.wait_idle())
        .await
        .unwrap();
    // And the agent never executed: its first act is the sentinel.
    assert!(!native.sentinel().exists(), "the execution sentinel exists");

    // Everything committed before the latch stands, byte for byte.
    let before = at_latch.lock().unwrap().take().expect("no snapshot taken");
    let after = running_state(f.storage.as_ref()).await;
    assert_eq!(before, after, "the refusal changed a row");
    assert!(before.contains("status: Running"), "{before}");
    // Running names the original child, and its binding and lease are there.
    assert!(
        before.contains(started.identity.start.as_str()) && before.contains("RestartBinding"),
        "{before}"
    );
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_release_that_wins_the_latch_runs_a_real_held_child_and_the_stop_follows_it() {
    let f = Fixture::new("sqlite").await;
    seed(&f).await;
    let script = Script::new(1_000);
    let authority = Arc::new(self::authority(&f, &script).await);
    let native = Native::new();
    let (entered_tx, entered) = std::sync::mpsc::channel();
    let (go, go_rx) = std::sync::mpsc::channel();
    let (task_revision, agent_revision) = revisions(&f).await;
    let starting = tokio::spawn(native_start(
        f.scratch.clone(),
        authority.clone(),
        authority.fence(f.storage.clone()),
        (
            native.factory.clone(),
            native.manager.clone(),
            native.root.path().into(),
            native.released.clone(),
            native.aborted.clone(),
        ),
        Some((entered_tx, go_rx)),
        task_revision,
        agent_revision,
    ));

    // The readback committed and the release is in flight, parked inside the
    // physical transition with its frame unwritten.
    entered
        .recv_timeout(std::time::Duration::from_secs(30))
        .unwrap();
    // The release owns the publication lock itself: no publisher exists yet,
    // so nothing else can be what makes this block, and the latch is clear.
    assert!(
        matches!(
            authority.publication().try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ),
        "the release in flight does not own the publication lock"
    );
    assert!(!authority.stopped());
    let before = running_state(f.storage.as_ref()).await;
    assert!(before.contains("status: Running"), "{before}");
    assert_eq!(native.released.load(Ordering::SeqCst), 0);
    // A sibling's stop reaches its source read, and can only wait for the lock
    // the release holds: the latch is not published, so the release is first.
    script.set(Reading::at(900));
    let reads = script.reads();
    let sibling = authority.clone();
    let stopping = std::thread::spawn(move || sibling.sample().is_err());
    wait_for_read(&script, reads);
    assert!(
        matches!(
            authority.publication().try_lock(),
            Err(std::sync::TryLockError::WouldBlock)
        ),
        "the release in flight does not hold the publication lock"
    );
    assert!(!authority.stopped(), "latched inside the release");
    go.send(()).unwrap();
    let started = starting.await.unwrap();
    assert!(
        stopping.join().unwrap(),
        "the sibling's sample is the stop's"
    );
    assert!(authority.stopped());

    // The release stands: one frame, no abort, and the child that ran is the
    // one that was held.
    let Ok(start::LifecycleOutcome::Released(released)) = started.outcome else {
        panic!("a release that came first was refused")
    };
    assert_eq!(native.released.load(Ordering::SeqCst), 1);
    assert_eq!(native.aborted.load(Ordering::SeqCst), 0);
    assert_eq!(released.child.pid, started.identity.pid);
    let restart = released.restart.clone().expect("a bound start");
    let lease = released.lease.clone();
    let mut supervised = started
        .continuation
        .expect("the delivery is owned until accepted")
        .deliver(released.child)
        .await
        .unwrap()
        .supervise();
    let mut output = String::new();
    while let Some(event) = supervised.handle.events.next().await {
        output.push_str(&event.unwrap().data.to_string());
    }
    supervised.reap().await.unwrap();
    assert!(output.contains("real-output"), "{output}");
    assert_eq!(std::fs::read(native.sentinel()).unwrap(), b"x");
    assert!(
        native
            .manager
            .observe(started.identity.pid)
            .unwrap()
            .is_none()
    );
    // The later latch changed nothing the start committed, and the ordinary
    // path that follows sees it: the next renewal is refused as the stop's.
    assert_eq!(before, running_state(f.storage.as_ref()).await);
    assert!(matches!(
        authority
            .renew_checked(lease, restart.evidence, 2_000)
            .await,
        Err(RenewError::Stopped)
    ));
    f.sqlite.as_ref().unwrap().close().await.unwrap();
}

/// S3 at the step: what the real guard samples inside append, the writer
/// fences, the release and the finish, read directly and in order.
///
/// A trace is one ordered log. The scripted source below the real guard logs
/// every read it is asked for, with the session it was asked about and where
/// it ran: on the caller's thread, or on the writer thread inside the step a
/// recording storage opened around the closure. That storage logs the caller
/// the step was queued for and the persisted session and lease the writer
/// itself reads before the step's closure runs and after it returns. Nothing
/// here changes what the engine does: a missing, extra or reordered sample is
/// a different log, and `drift` and `tied` name the difference.
mod per_step {
    use super::*;
    use orch_core::process::{ExitOutcome, HeldChild, HeldOwner, ProcessIdentity, SpawnedChild};
    use orch_core::store::UnitOfWork;
    use orch_core::store::leases::restart::RestartSession;
    use std::cell::Cell;
    use std::sync::Mutex as StdMutex;
    use std::sync::atomic::AtomicU32;
    use std::thread::ThreadId;

    thread_local! {
        /// The recording step whose frame is on this thread's stack.
        static STEP: Cell<Option<u32>> = const { Cell::new(None) };
    }
    struct InStep;
    impl InStep {
        fn enter(step: u32) -> Self {
            STEP.with(|s| s.set(Some(step)));
            Self
        }
    }
    impl Drop for InStep {
        fn drop(&mut self) {
            STEP.with(|s| s.set(None));
        }
    }

    /// What the writer reads for the persisted session and the exact lease.
    #[derive(Debug, Clone, PartialEq)]
    struct Unit {
        session: Option<RestartSession>,
        lease: Option<Lease>,
        /// The run row's status as the writer sees it in its own transaction.
        run: Option<orch_domain::RunStatus>,
    }

    #[derive(Debug, Clone, PartialEq)]
    enum Ev {
        Mark(&'static str),
        Sample {
            source: u8,
            n: u32,
            session: String,
            thread: ThreadId,
            step: Option<u32>,
            read: bool,
        },
        Queue {
            step: u32,
            caller: Caller,
            lane: Lane,
            owned: bool,
        },
        Enter {
            step: u32,
            thread: ThreadId,
            unit: Unit,
        },
        Work {
            step: u32,
        },
        Leave {
            step: u32,
            ok: bool,
            latched: bool,
            unit: Unit,
        },
        Settled {
            step: u32,
            ok: bool,
        },
    }

    #[derive(Debug, Clone)]
    struct Trace {
        log: Arc<StdMutex<Vec<Ev>>>,
        test_thread: ThreadId,
    }
    impl Trace {
        fn new() -> Self {
            Self {
                log: Arc::default(),
                test_thread: std::thread::current().id(),
            }
        }
        fn push(&self, event: Ev) {
            self.log.lock().unwrap().push(event);
        }
        fn mark(&self, label: &'static str) {
            self.push(Ev::Mark(label));
        }
        fn events(&self) -> Vec<Ev> {
            self.log.lock().unwrap().clone()
        }
        fn shape(&self) -> Vec<String> {
            shape_of(&self.events(), self.test_thread)
        }
    }

    fn shape_of(events: &[Ev], test_thread: ThreadId) -> Vec<String> {
        events
            .iter()
            .map(|event| match event {
                Ev::Mark(label) => format!("mark:{label}"),
                Ev::Sample {
                    source,
                    n,
                    thread,
                    step,
                    read,
                    ..
                } => {
                    let site = match step {
                        Some(step) => format!("step{step}"),
                        None if *thread == test_thread => "caller".to_owned(),
                        None => "writer".to_owned(),
                    };
                    let read = if *read { "read" } else { "read-failed" };
                    format!("sample:s{source}#{n}:{site}:{read}")
                }
                Ev::Queue {
                    step, lane, owned, ..
                } => format!(
                    "queue:{step}:{lane:?}{}",
                    if *owned { ":owned" } else { "" }
                ),
                Ev::Enter { step, .. } => format!("enter:{step}"),
                Ev::Work { step } => format!("work:{step}"),
                Ev::Leave {
                    step, ok, latched, ..
                } => {
                    let ok = if *ok { "ok" } else { "err" };
                    let latched = if *latched { "latched" } else { "open" };
                    format!("leave:{step}:{ok}:{latched}")
                }
                Ev::Settled { step, ok } => {
                    format!("settled:{step}:{}", if *ok { "ok" } else { "err" })
                }
            })
            .collect()
    }

    /// The first difference between the samples a step owes and the ones it
    /// took. A sample that is not in the log, one that is in the log and not
    /// owed, and two that swapped are three different drifts.
    #[derive(Debug, PartialEq)]
    enum Drift {
        Missing(String),
        Unexpected(String),
        Reordered { expected: String, found: String },
    }
    fn drift(expected: &[&str], found: &[String]) -> Option<Drift> {
        let at = (0..expected.len().max(found.len()))
            .find(|&i| expected.get(i).copied() != found.get(i).map(String::as_str))?;
        let (Some(owed), Some(took)) = (expected.get(at), found.get(at)) else {
            return Some(match (expected.get(at), found.get(at)) {
                (Some(owed), None) => Drift::Missing((*owed).to_owned()),
                (None, Some(took)) => Drift::Unexpected(took.clone()),
                _ => unreachable!("one side differs, so one side exists"),
            });
        };
        Some(if !found[at..].iter().any(|line| line == owed) {
            Drift::Missing((*owed).to_owned())
        } else if !expected[at..].contains(&took.as_str()) {
            Drift::Unexpected(took.clone())
        } else {
            Drift::Reordered {
                expected: (*owed).to_owned(),
                found: took.clone(),
            }
        })
    }

    /// Every sample and step of the log belongs to one authority: its source,
    /// the session it persisted, the one caller it was queued for and the one
    /// lease. A step's samples ran on the thread that entered and left it, and
    /// that thread is not the caller's.
    fn tied(
        events: &[Ev],
        test_thread: ThreadId,
        source: u8,
        session: &RestartSession,
        caller: &Caller,
        lease: &Lease,
    ) -> std::result::Result<(), String> {
        let mut writer = std::collections::BTreeMap::new();
        for event in events {
            match event {
                Ev::Sample {
                    source: found,
                    session: asked,
                    n,
                    ..
                } if *found != source || asked != &session.identity => {
                    return Err(format!("sample #{n}: source {found}, session {asked}"));
                }
                Ev::Queue {
                    step, caller: got, ..
                } if got != caller => return Err(format!("step {step}: another caller")),
                Ev::Enter { step, thread, unit } => {
                    // The session is read on the writer: the persisted one.
                    if unit.session.as_ref() != Some(session) || unit.lease.as_ref() != Some(lease)
                    {
                        return Err(format!("step {step}: another session or lease at entry"));
                    }
                    if *thread == test_thread {
                        return Err(format!("step {step}: ran on the caller's thread"));
                    }
                    writer.insert(*step, *thread);
                }
                Ev::Leave { step, unit, .. } if unit.session.as_ref() != Some(session) => {
                    return Err(format!("step {step}: another session at exit"));
                }
                _ => {}
            }
        }
        for event in events {
            if let Ev::Sample {
                step: Some(step),
                thread,
                n,
                ..
            } = event
                && writer.get(step) != Some(thread)
            {
                return Err(format!("sample #{n}: not on step {step}'s writer thread"));
            }
        }
        Ok(())
    }

    /// The source below the real guard. A read is the sample: it is logged
    /// with the session the guard asked about and the step it ran inside.
    #[derive(Debug)]
    struct Traced {
        script: Script,
        trace: Trace,
        id: u8,
        n: u32,
    }
    impl ElapsedSource for Traced {
        fn read(&mut self, session: &str) -> std::io::Result<ElapsedSample> {
            self.n += 1;
            let read = self.script.clone().read(session);
            self.trace.push(Ev::Sample {
                source: self.id,
                n: self.n,
                session: session.to_owned(),
                thread: std::thread::current().id(),
                step: STEP.with(Cell::get),
                read: read.is_ok(),
            });
            read
        }
    }

    async fn traced(f: &Fixture, script: &Script, trace: &Trace, id: u8) -> Authority {
        Authority::begin_with_source(
            Arc::new(f.sqlite.as_ref().unwrap().clone()),
            caller(),
            Box::new(Traced {
                script: script.clone(),
                trace: trace.clone(),
                id,
                n: 0,
            }),
        )
        .await
        .unwrap()
    }

    type QueueHook = Box<dyn FnOnce(u32) + Send>;

    /// Opens a step around every closure queued through it.
    struct Recording {
        inner: Arc<dyn Storage>,
        trace: Trace,
        next: AtomicU32,
        task: String,
        latched: Arc<dyn Fn() -> bool + Send + Sync>,
        on_queue: StdMutex<Option<QueueHook>>,
    }
    impl Recording {
        fn new(
            inner: Arc<dyn Storage>,
            trace: &Trace,
            task: &str,
            authority: &Arc<Authority>,
        ) -> Arc<Self> {
            let authority = authority.clone();
            Arc::new(Self {
                inner,
                trace: trace.clone(),
                next: AtomicU32::new(0),
                task: task.to_owned(),
                latched: Arc::new(move || authority.stopped()),
                on_queue: StdMutex::new(None),
            })
        }
        /// Runs `hook` once, on the caller's thread, right after the next step
        /// is queued and before the writer takes it.
        fn after_queue(&self, hook: impl FnOnce(u32) + Send + 'static) {
            *self.on_queue.lock().unwrap() = Some(Box::new(hook));
        }
    }
    /// `run` names the row to read once the lease that named it is gone.
    fn unit_of(unit: &mut dyn UnitOfWork, task: &str, run: Option<&str>) -> Unit {
        let lease = unit.get_lease(task).ok().flatten();
        let id = lease.as_ref().map(|lease| lease.run.as_str()).or(run);
        let status = id.and_then(|id| match unit.get(EntityKind::Run, id) {
            Ok(Some(Record {
                entity: Entity::Run(run),
                ..
            })) => Some(run.status),
            _ => None,
        });
        Unit {
            session: unit.get_restart_session().ok().flatten(),
            lease,
            run: status,
        }
    }
    impl Recording {
        /// Logs the queue entry and returns the step's number.
        fn queued(&self, caller: &Caller, lane: Lane, owned: bool) -> u32 {
            let step = self.next.fetch_add(1, Ordering::SeqCst) + 1;
            self.trace.push(Ev::Queue {
                step,
                caller: caller.clone(),
                lane,
                owned,
            });
            if let Some(hook) = self.on_queue.lock().unwrap().take() {
                hook(step);
            }
            step
        }
        /// `work` as the writer runs it: inside the step's frame, with the
        /// persisted session and lease read before it and after it.
        fn opened(&self, step: u32, work: WriteWork) -> WriteWork {
            let (trace, task, latched) =
                (self.trace.clone(), self.task.clone(), self.latched.clone());
            Box::new(move |unit| {
                let _in = InStep::enter(step);
                let entered = unit_of(unit, &task, None);
                let run = entered.lease.as_ref().map(|lease| lease.run.clone());
                trace.push(Ev::Enter {
                    step,
                    thread: std::thread::current().id(),
                    unit: entered,
                });
                let result = work(unit);
                trace.push(Ev::Leave {
                    step,
                    ok: result.is_ok(),
                    latched: latched(),
                    unit: unit_of(unit, &task, run.as_deref()),
                });
                result
            })
        }
        fn settled(&self, step: u32, settled: &orch_core::store::Result<()>) {
            self.trace.push(Ev::Settled {
                step,
                ok: settled.is_ok(),
            });
        }
    }
    #[async_trait::async_trait]
    impl Storage for Recording {
        async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
            self.inner.read(caller).await
        }
        async fn write(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
        ) -> orch_core::store::Result<()> {
            let step = self.queued(&caller, lane, false);
            let settled = self
                .inner
                .write(caller, lane, self.opened(step, work))
                .await;
            self.settled(step, &settled);
            settled
        }
        /// The finish owner writes through here, and so does the start's
        /// boundary write: logged like any step, since a sample inside one
        /// would be in the log.
        async fn write_daemon_owned(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> orch_core::store::Result<()> {
            let step = self.queued(&caller, lane, true);
            let settled = self
                .inner
                .write_daemon_owned(caller, lane, self.opened(step, work), evidence)
                .await;
            self.settled(step, &settled);
            settled
        }
    }

    /// A held child that logs its release into the trace, in the instant it
    /// runs, with whether the publication lock is held by the releasing frame.
    struct Marked {
        identity: ProcessIdentity,
        trace: Trace,
        lock: Arc<std::sync::Mutex<()>>,
        released: Arc<AtomicUsize>,
        aborted: Arc<AtomicUsize>,
    }
    #[async_trait::async_trait]
    impl HeldOwner for Marked {
        fn identity(&self) -> &ProcessIdentity {
            &self.identity
        }
        fn try_exit(&self) -> Option<ExitOutcome> {
            None
        }
        fn release(self: Box<Self>) -> orch_core::Result<SpawnedChild> {
            self.trace.mark(if self.lock.try_lock().is_err() {
                "release:under-lock"
            } else {
                "release:unlocked"
            });
            self.released.fetch_add(1, Ordering::SeqCst);
            Ok(SpawnedChild {
                pid: self.identity.pid,
                stdout: None,
                stderr: None,
                stdin: None,
                exit: orch_core::process::ExitSignal::resolved(ExitOutcome {
                    code: Some(0),
                    signal: None,
                }),
            })
        }
        async fn abort(self: Box<Self>) -> orch_core::Result<()> {
            self.trace.mark("abort");
            self.aborted.fetch_add(1, Ordering::SeqCst);
            Ok(())
        }
    }
    fn marked(
        trace: &Trace,
        authority: &Authority,
    ) -> (HeldChild, Arc<AtomicUsize>, Arc<AtomicUsize>) {
        let (released, aborted) = (Arc::new(AtomicUsize::new(0)), Arc::new(AtomicUsize::new(0)));
        let child = HeldChild::new(Box::new(Marked {
            identity: own_identity(),
            trace: trace.clone(),
            lock: authority.publication(),
            released: released.clone(),
            aborted: aborted.clone(),
        }));
        (child, released, aborted)
    }

    /// The run's status as each step's writer saw it entering and leaving.
    fn runs(
        events: &[Ev],
    ) -> Vec<(
        u32,
        Option<orch_domain::RunStatus>,
        Option<orch_domain::RunStatus>,
    )> {
        let mut seen = Vec::new();
        for event in events {
            match event {
                Ev::Enter { step, unit, .. } => seen.push((*step, unit.run, None)),
                Ev::Leave { step, unit, .. } => {
                    let entry = seen.iter_mut().find(|(s, ..)| s == step).unwrap();
                    entry.2 = unit.run;
                }
                _ => {}
            }
        }
        seen
    }

    fn two_events() -> Vec<orch_core::store::events::SequencedEvent> {
        (1..=2)
            .map(|seq| orch_core::store::events::SequencedEvent {
                seq,
                event: orch_domain::RunEvent {
                    timestamp: format!("1970-01-01T00:00:0{seq}.000Z"),
                    event_type: orch_domain::RunEventType::CommandRun,
                    data: serde_json::json!(format!("synthetic append {seq}")),
                },
            })
            .collect()
    }
    fn appending() -> start::HeldPublication {
        start::HeldPublication {
            events: two_events(),
            ..publication()
        }
    }
    async fn appended(f: &Fixture, run: &str) -> Vec<orch_core::store::events::SequencedEvent> {
        f.storage
            .read(caller())
            .await
            .unwrap()
            .read_events(run, 0, 10)
            .await
            .unwrap()
    }
    async fn run_status(f: &Fixture) -> Option<orch_domain::RunStatus> {
        match f
            .storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Run, "run_0000001")
            .await
            .unwrap()
        {
            Some(Record {
                entity: Entity::Run(run),
                ..
            }) => Some(run.status),
            _ => None,
        }
    }
    fn latch(script: &Script, authority: &Authority) {
        script.set(Reading::at(900));
        assert!(authority.sample().is_err());
        assert!(authority.stopped());
    }

    #[tokio::test]
    async fn append_writer_fences_and_release_are_sampled_in_order_on_one_authority() {
        let f = Fixture::new("sqlite").await;
        seed(&f).await;
        let script = Script::new(1_000);
        let trace = Trace::new();
        let authority = Arc::new(traced(&f, &script, &trace, 1).await);
        let prepared = claimed(&f, &authority).await;
        let lease = prepared.lease.clone();
        let recording = Recording::new(f.storage.clone(), &trace, &lease.task, &authority);
        let fence = authority.fence(recording);
        let (child, released, aborted) = marked(&trace, &authority);

        trace.mark("begin");
        let started = start::commit_held_start(
            fence.as_ref(),
            caller(),
            prepared,
            child,
            Arc::new(Observing(own_identity())),
            appending(),
            CancellationToken::new(),
        )
        .await
        .unwrap();
        trace.mark("end");

        // Four samples in this order, and the release between the last of
        // them and the end takes none, under the publication lock.
        let owed = [
            "sample:s1#1:writer:read",
            "mark:begin",
            "sample:s1#2:caller:read",
            "queue:1:Claims",
            "enter:1",
            "sample:s1#3:step1:read",
            "leave:1:ok:open",
            "settled:1:ok",
            "queue:2:Entities",
            "enter:2",
            "sample:s1#4:step2:read",
            "leave:2:ok:open",
            "settled:2:ok",
            "mark:release:under-lock",
            "mark:end",
        ];
        assert_eq!(drift(&owed, &trace.shape()), None, "{:#?}", trace.shape());
        // One authority, one caller, one session, one lease, and each step's
        // samples on the writer thread that opened and closed it.
        tied(
            &trace.events(),
            trace.test_thread,
            1,
            &authority.session,
            &caller(),
            &lease,
        )
        .unwrap();
        assert!(!fence.refused() && !authority.stopped());
        assert_eq!(script.reads(), 4);
        // The Claims step published Running in its own transaction, after its
        // sample; the readback step found it there.
        {
            use orch_domain::RunStatus::{Preparing, Running};
            assert_eq!(
                runs(&trace.events()),
                [
                    (1, Some(Preparing), Some(Running)),
                    (2, Some(Running), Some(Running)),
                ]
            );
        }
        assert_eq!(released.load(Ordering::SeqCst), 1);
        assert_eq!(aborted.load(Ordering::SeqCst), 0);
        // Physical evidence, read independently of the log: the append is in
        // the Claims step that the second sample ordered, in sequence.
        assert_eq!(appended(&f, &lease.run).await, two_events());
        let Entity::Run(run) = &started.run.entity else {
            panic!("not a run")
        };
        assert_eq!(run.status, orch_domain::RunStatus::Running);
        assert_eq!(run_status(&f).await, Some(orch_domain::RunStatus::Running));
        f.sqlite.as_ref().unwrap().close().await.unwrap();
    }

    #[tokio::test]
    async fn a_latch_after_the_observation_is_refused_at_the_append_steps_own_sample() {
        let f = Fixture::new("sqlite").await;
        seed(&f).await;
        let script = Script::new(1_000);
        let trace = Trace::new();
        let authority = Arc::new(traced(&f, &script, &trace, 1).await);
        let prepared = claimed(&f, &authority).await;
        let lease = prepared.lease.clone();
        let recording = Recording::new(f.storage.clone(), &trace, &lease.task, &authority);
        // A sibling's regressed sample arrives after the Claims step is queued
        // and before the writer takes it.
        {
            let (script, sibling) = (script.clone(), authority.clone());
            recording.after_queue(move |_| latch(&script, &sibling));
        }
        let fence = authority.fence(recording);
        let (child, released, aborted) = marked(&trace, &authority);

        trace.mark("begin");
        let refused = start::commit_held_start(
            fence.as_ref(),
            caller(),
            prepared,
            child,
            Arc::new(Observing(own_identity())),
            appending(),
            CancellationToken::new(),
        )
        .await;
        trace.mark("end");

        // The step was queued, entered and sampled; the sample is what refused
        // it, so its closure, the append and the second step never ran.
        let owed = [
            "sample:s1#1:writer:read",
            "mark:begin",
            "sample:s1#2:caller:read",
            "queue:1:Claims",
            "sample:s1#3:caller:read",
            "enter:1",
            "sample:s1#4:step1:read",
            "leave:1:err:latched",
            "settled:1:err",
            "mark:abort",
            "mark:end",
        ];
        assert_eq!(drift(&owed, &trace.shape()), None, "{:#?}", trace.shape());
        tied(
            &trace.events(),
            trace.test_thread,
            1,
            &authority.session,
            &caller(),
            &lease,
        )
        .unwrap();
        // The sample refused the step before its closure: the writer never
        // saw the run leave Preparing, not even inside the rolled-back step.
        {
            use orch_domain::RunStatus::Preparing;
            assert_eq!(
                runs(&trace.events()),
                [(1, Some(Preparing), Some(Preparing))]
            );
        }
        assert!(fence.refused(), "the operation's own marker names the stop");
        assert!(matches!(refused, Err(StartError::AfterClaim(_))));
        assert_eq!(released.load(Ordering::SeqCst), 0, "no release frame");
        assert_eq!(aborted.load(Ordering::SeqCst), 1);
        assert_eq!(appended(&f, &lease.run).await, vec![]);
        assert_eq!(
            run_status(&f).await,
            Some(orch_domain::RunStatus::Preparing)
        );
        f.sqlite.as_ref().unwrap().close().await.unwrap();
    }

    #[tokio::test]
    async fn a_latched_fenced_step_is_refused_before_it_is_queued_and_takes_no_sample() {
        let f = Fixture::new("sqlite").await;
        let script = Script::new(1_000);
        let trace = Trace::new();
        let authority = Arc::new(traced(&f, &script, &trace, 1).await);
        let recording = Recording::new(f.storage.clone(), &trace, "tsk_fence0010", &authority);
        latch(&script, &authority);
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let seen = ran.clone();

        trace.mark("begin");
        let refused = authority
            .fenced(recording.as_ref(), caller(), move |_| {
                seen.store(true, Ordering::SeqCst);
                Ok(())
            })
            .await;
        trace.mark("end");

        assert!(matches!(refused, Err(RenewError::Stopped)), "{refused:?}");
        // Refusal before sampling: nothing between the marks, not a queue
        // entry, not a sample, not a step.
        let owed = [
            "sample:s1#1:writer:read",
            "sample:s1#2:caller:read",
            "mark:begin",
            "mark:end",
        ];
        assert_eq!(drift(&owed, &trace.shape()), None, "{:#?}", trace.shape());
        assert!(!ran.load(Ordering::SeqCst));
        assert_eq!(script.reads(), 2);
        f.sqlite.as_ref().unwrap().close().await.unwrap();
    }

    #[tokio::test]
    async fn a_fenced_write_after_a_latch_is_queued_and_refused_at_its_own_sample() {
        let f = Fixture::new("sqlite").await;
        let script = Script::new(1_000);
        let trace = Trace::new();
        let authority = Arc::new(traced(&f, &script, &trace, 1).await);
        let recording = Recording::new(f.storage.clone(), &trace, "tsk_fence0011", &authority);
        let fence = authority.fence(recording);
        latch(&script, &authority);

        trace.mark("begin");
        let refused = fence
            .transaction(caller(), Lane::Claims, |u| {
                u.create(task_row("tsk_fence0011"))?;
                Ok(())
            })
            .await;
        trace.mark("end");

        assert!(
            matches!(refused, Err(StoreError::StaleEpoch)),
            "{refused:?}"
        );
        // Refusal at the sample: the fence queued it and the writer sampled
        // before the closure. That is not the pre-queue refusal above.
        let owed = [
            "sample:s1#1:writer:read",
            "sample:s1#2:caller:read",
            "mark:begin",
            "queue:1:Claims",
            "enter:1",
            "sample:s1#3:step1:read",
            "leave:1:err:latched",
            "settled:1:err",
            "mark:end",
        ];
        assert_eq!(drift(&owed, &trace.shape()), None, "{:#?}", trace.shape());
        assert!(fence.refused());
        assert!(!written(&f, "tsk_fence0011").await);
        f.sqlite.as_ref().unwrap().close().await.unwrap();
    }

    #[tokio::test]
    async fn a_start_after_a_latch_is_refused_at_its_observation_sample_and_queues_nothing() {
        let f = Fixture::new("sqlite").await;
        seed(&f).await;
        let script = Script::new(1_000);
        let trace = Trace::new();
        let authority = Arc::new(traced(&f, &script, &trace, 1).await);
        let prepared = claimed(&f, &authority).await;
        let lease = prepared.lease.clone();
        let recording = Recording::new(f.storage.clone(), &trace, &lease.task, &authority);
        let fence = authority.fence(recording);
        let (child, released, aborted) = marked(&trace, &authority);
        latch(&script, &authority);

        trace.mark("begin");
        let refused = start::commit_held_start(
            fence.as_ref(),
            caller(),
            prepared,
            child,
            Arc::new(Observing(own_identity())),
            appending(),
            CancellationToken::new(),
        )
        .await;
        trace.mark("end");

        // Sampled once, on the caller's thread, and refused there: no step is
        // queued, so there is no append and no second sample.
        let owed = [
            "sample:s1#1:writer:read",
            "sample:s1#2:caller:read",
            "mark:begin",
            "sample:s1#3:caller:read",
            "mark:abort",
            "mark:end",
        ];
        assert_eq!(drift(&owed, &trace.shape()), None, "{:#?}", trace.shape());
        assert!(matches!(refused, Err(StartError::AfterClaim(_))));
        assert_eq!(
            (
                released.load(Ordering::SeqCst),
                aborted.load(Ordering::SeqCst)
            ),
            (0, 1)
        );
        assert_eq!(appended(&f, &lease.run).await, vec![]);
        f.sqlite.as_ref().unwrap().close().await.unwrap();
    }

    #[tokio::test]
    async fn a_latch_inside_the_step_after_its_sample_is_a_second_sample_and_rolls_it_back() {
        let f = Fixture::new("sqlite").await;
        let script = Script::new(1_000);
        let trace = Trace::new();
        let authority = Arc::new(traced(&f, &script, &trace, 1).await);
        let recording = Recording::new(f.storage.clone(), &trace, "tsk_fence0012", &authority);
        let (sibling, source, log) = (authority.clone(), script.clone(), trace.clone());

        trace.mark("begin");
        let settled = authority
            .fenced(recording.as_ref(), caller(), move |u| {
                log.push(Ev::Work {
                    step: STEP.with(Cell::get).unwrap(),
                });
                u.create(task_row("tsk_fence0012"))?;
                // The step's own sample has passed; this one is a sibling's.
                source.set(Reading::at(900));
                assert!(sibling.sample().is_err());
                Ok(())
            })
            .await;
        trace.mark("end");

        assert!(matches!(settled, Err(RenewError::Stopped)), "{settled:?}");
        let owed = [
            "sample:s1#1:writer:read",
            "mark:begin",
            "queue:1:Entities",
            "enter:1",
            "sample:s1#2:step1:read",
            "work:1",
            "sample:s1#3:step1:read",
            "leave:1:err:latched",
            "settled:1:err",
            "mark:end",
        ];
        assert_eq!(drift(&owed, &trace.shape()), None, "{:#?}", trace.shape());
        assert!(
            !written(&f, "tsk_fence0012").await,
            "write settled past the latch"
        );
        f.sqlite.as_ref().unwrap().close().await.unwrap();
    }

    #[tokio::test]
    async fn release_takes_no_sample_in_either_order_and_the_latch_is_read_under_the_lock() {
        use crate::container::restart_authority::Release;
        let f = Fixture::new("sqlite").await;
        let script = Script::new(1_000);
        let trace = Trace::new();
        let authority = traced(&f, &script, &trace, 1).await;

        // Release first.
        let (child, released, _) = marked(&trace, &authority);
        trace.mark("before-release");
        let Release::Done(done) = authority.release(child) else {
            panic!("refused with no stop")
        };
        trace.mark("after-release");
        assert!(done.is_ok());
        // Then the latch, and a release that finds it.
        latch(&script, &authority);
        let (child, released_after, aborted) = marked(&trace, &authority);
        trace.mark("before-refusal");
        let Release::Refused(child) = authority.release(child) else {
            panic!("released after the latch")
        };
        trace.mark("after-refusal");
        child.abort().await.unwrap();

        let owed = [
            "sample:s1#1:writer:read",
            "mark:before-release",
            "mark:release:under-lock",
            "mark:after-release",
            "sample:s1#2:caller:read",
            "mark:before-refusal",
            "mark:after-refusal",
            "mark:abort",
        ];
        assert_eq!(drift(&owed, &trace.shape()), None, "{:#?}", trace.shape());
        assert_eq!(released.load(Ordering::SeqCst), 1);
        assert_eq!(released_after.load(Ordering::SeqCst), 0, "no release frame");
        assert_eq!(aborted.load(Ordering::SeqCst), 1);
        assert_eq!(
            script.reads(),
            2,
            "only the baseline and the latching sample"
        );
        f.sqlite.as_ref().unwrap().close().await.unwrap();
    }

    /// One claimed start that failed after Running, settled by the worker's
    /// own function over real SQLite, with every write of the runtime, the
    /// confirmation and the real finish owner going through the recording
    /// storage.
    struct Finished {
        result: Result<Outcome>,
        trace: Trace,
        lease: Lease,
        session: RestartSession,
        persisted: usize,
        run: Option<orch_domain::RunStatus>,
        leases: usize,
    }
    async fn finish(latched: bool, phase: StartPhase) -> Finished {
        let f = Fixture::new("sqlite").await;
        seed(&f).await;
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let script = Script::new(1_000);
        let trace = Trace::new();
        let authority = Arc::new(traced(&f, &script, &trace, 1).await);
        let prepared = claimed(&f, &authority).await;
        let lease = prepared.lease.clone();
        let mut deps = dependencies_for(&f, root.path()).await;
        let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
        deps.workspace = ports.workspace;
        deps.storage = Recording::new(f.storage.clone(), &trace, &lease.task, &authority);
        let persisted = Arc::new(AtomicUsize::new(0));
        let spool = Arc::new(SpySpool {
            inner: ports.spool,
            persisted: persisted.clone(),
        });
        let mut runtime =
            Runtime::assemble(deps, spool, authority.session.lineage.clone()).unwrap();
        runtime.authority = Some(authority.clone());
        if latched {
            latch(&script, &authority);
        }
        let Entity::Task(task) = &prepared.task.entity else {
            panic!("not a task")
        };
        let Entity::Agent(agent) = &prepared.agent.entity else {
            panic!("not an agent")
        };
        let failure = Box::new(start::ClaimFailure {
            claim: start::ClaimedStart {
                caller: caller(),
                task: prepared.task.clone(),
                agent_revision: prepared.agent.revision,
                run: prepared.run.clone(),
                lease: prepared.lease.clone(),
                intent: prepared.intent.clone(),
                process: None,
            },
            phase,
            cause: Box::new(StartError::Process(orch_core::Error::other(
                "delivery failed",
            ))),
            cleanup: None,
            delivery_cleanup: None,
            cleanup_outcome: None,
        });
        let control = Arc::new(Control::new());

        trace.mark("begin");
        let result = settle_failed_start(
            &runtime.deps,
            &runtime.finish,
            &runtime.serial,
            &control,
            runtime.authority.as_deref(),
            task,
            agent,
            Instant::now(),
            failure,
        )
        .await;
        trace.mark("end");

        let view = f.storage.read(caller()).await.unwrap();
        let leases = view.read_leases().await.unwrap().len();
        drop(view);
        let finished = Finished {
            result,
            lease,
            session: authority.session.clone(),
            persisted: persisted.load(Ordering::SeqCst),
            run: run_status(&f).await,
            leases,
            trace,
        };
        f.sqlite.as_ref().unwrap().close().await.unwrap();
        finished
    }

    #[tokio::test]
    async fn a_confirmed_failed_start_takes_one_sample_before_its_finish_and_none_inside_it() {
        let done = finish(false, StartPhase::RunningConfirmed).await;
        assert!(
            matches!(&done.result, Ok(Outcome::Finished(Disposition::Committed))),
            "{:?}",
            done.result
        );
        // The confirmation is one writer step ordered with the stop, so it
        // takes the only sample. The finish owner's one write that follows is
        // daemon-owned, not ordered with the stop (C-1), and takes none.
        let owed = [
            "sample:s1#1:writer:read",
            "mark:begin",
            "queue:1:Entities:owned",
            "enter:1",
            "sample:s1#2:step1:read",
            "leave:1:ok:open",
            "settled:1:ok",
            "queue:2:Entities:owned",
            "enter:2",
            "leave:2:ok:open",
            "settled:2:ok",
            "mark:end",
        ];
        let shape = done.trace.shape();
        assert_eq!(drift(&owed, &shape), None, "{shape:#?}");
        // Both steps are this authority's: its caller, its persisted session,
        // the exact lease the run holds, and the one writer thread.
        let events = done.trace.events();
        tied(
            &events,
            done.trace.test_thread,
            1,
            &done.session,
            &caller(),
            &done.lease,
        )
        .unwrap();
        let writers: Vec<_> = events
            .iter()
            .filter_map(|event| match event {
                Ev::Enter { thread, .. } => Some(*thread),
                _ => None,
            })
            .collect();
        assert_eq!(writers.len(), 2);
        assert_eq!(writers[0], writers[1]);
        // The finish is what released that lease: held when its step entered,
        // gone when it left.
        let Some(Ev::Leave { unit, .. }) = events
            .iter()
            .find(|event| matches!(event, Ev::Leave { step: 2, .. }))
        else {
            panic!("no finish step")
        };
        assert_eq!(unit.lease, None);
        {
            use orch_domain::RunStatus::{Failed, Preparing};
            assert_eq!(
                runs(&events),
                [
                    (1, Some(Preparing), Some(Preparing)),
                    (2, Some(Preparing), Some(Failed)),
                ]
            );
        }
        // Physical evidence: the finish landed once.
        assert_eq!(done.persisted, 1);
        assert_eq!(done.leases, 0);
        assert_eq!(done.run, Some(orch_domain::RunStatus::Failed));
    }

    #[tokio::test]
    async fn a_failed_start_before_running_finishes_with_no_sample_at_all() {
        let done = finish(false, StartPhase::Preparing).await;
        assert!(
            matches!(&done.result, Ok(Outcome::Finished(Disposition::Committed))),
            "{:?}",
            done.result
        );
        // No confirmation is owed before Running, so the only step is the
        // finish and nothing sampled after the baseline.
        let owed = [
            "sample:s1#1:writer:read",
            "mark:begin",
            "queue:1:Entities:owned",
            "enter:1",
            "leave:1:ok:open",
            "settled:1:ok",
            "mark:end",
        ];
        let shape = done.trace.shape();
        assert_eq!(drift(&owed, &shape), None, "{shape:#?}");
        tied(
            &done.trace.events(),
            done.trace.test_thread,
            1,
            &done.session,
            &caller(),
            &done.lease,
        )
        .unwrap();
        assert_eq!((done.persisted, done.leases), (1, 0));
        assert_eq!(done.run, Some(orch_domain::RunStatus::Failed));
    }

    #[tokio::test]
    async fn a_latch_before_the_confirmation_refuses_it_before_any_step_and_no_finish_follows() {
        let done = finish(true, StartPhase::RunningConfirmed).await;
        assert!(
            matches!(&done.result, Err(Error::ElapsedStopped(_))),
            "{:?}",
            done.result
        );
        // The latch the classification reads is the one that already stood: no
        // new sample, no queued step, no finish.
        assert_eq!(
            done.trace.shape(),
            [
                "sample:s1#1:writer:read",
                "sample:s1#2:caller:read",
                "mark:begin",
                "mark:end",
            ]
        );
        assert_eq!((done.persisted, done.leases), (0, 1));
        assert_eq!(done.run, Some(orch_domain::RunStatus::Preparing));
    }

    #[tokio::test]
    async fn a_second_capability_on_the_same_session_is_never_this_authoritys_sample() {
        let f = Fixture::new("sqlite").await;
        let script = Script::new(1_000);
        let other = Script::new(1_000);
        let trace = Trace::new();
        let authority = Arc::new(traced(&f, &script, &trace, 1).await);
        let recording = Recording::new(f.storage.clone(), &trace, "tsk_fence0013", &authority);
        let mut second = f
            .sqlite
            .as_ref()
            .unwrap()
            .restart_elapsed_with_source(
                caller(),
                &authority.session,
                Box::new(Traced {
                    script: other.clone(),
                    trace: trace.clone(),
                    id: 2,
                    n: 0,
                }),
            )
            .await
            .unwrap();
        // The second capability regresses and stops itself, not the first.
        other.set(Reading::at(900));
        assert!(second.sample().is_err());
        assert!(!authority.stopped());
        authority
            .fenced(recording.as_ref(), caller(), |u| {
                u.create(task_row("tsk_fence0013"))?;
                Ok(())
            })
            .await
            .unwrap();
        assert!(written(&f, "tsk_fence0013").await);

        let shape = trace.shape();
        assert_eq!(
            shape,
            [
                "sample:s1#1:writer:read",
                "sample:s2#1:writer:read",
                "sample:s2#2:caller:read",
                "queue:1:Entities",
                "enter:1",
                "sample:s1#2:step1:read",
                "leave:1:ok:open",
                "settled:1:ok",
            ]
        );
        // Both samples of the second capability name this session, and the
        // check that every sample is the authority's refuses them.
        let lease = lease_literal();
        let events = trace.events();
        assert!(
            tied(
                &events,
                trace.test_thread,
                1,
                &authority.session,
                &caller(),
                &lease
            )
            .unwrap_err()
            .contains("source 2")
        );
        f.sqlite.as_ref().unwrap().close().await.unwrap();
    }

    /// The canonical log of one fenced step, built by hand for the controls.
    fn canonical() -> (Vec<Ev>, ThreadId, RestartSession, Lease) {
        let test = std::thread::current().id();
        let writer = std::thread::spawn(|| std::thread::current().id())
            .join()
            .unwrap();
        let session = RestartSession {
            sequence: 3,
            identity: "session-3".into(),
            lineage: "lineage".into(),
            previous: Some(2),
        };
        let lease = lease_literal();
        let unit = Unit {
            session: Some(session.clone()),
            lease: Some(lease.clone()),
            run: Some(orch_domain::RunStatus::Preparing),
        };
        let events = vec![
            Ev::Sample {
                source: 1,
                n: 1,
                session: "session-3".into(),
                thread: test,
                step: None,
                read: true,
            },
            Ev::Queue {
                step: 1,
                caller: caller(),
                lane: Lane::Claims,
                owned: false,
            },
            Ev::Enter {
                step: 1,
                thread: writer,
                unit: unit.clone(),
            },
            Ev::Sample {
                source: 1,
                n: 2,
                session: "session-3".into(),
                thread: writer,
                step: Some(1),
                read: true,
            },
            Ev::Leave {
                step: 1,
                ok: true,
                latched: false,
                unit,
            },
        ];
        (events, test, session, lease)
    }

    #[test]
    fn the_controls_accept_the_canonical_log() {
        let (events, test, session, lease) = canonical();
        tied(&events, test, 1, &session, &caller(), &lease).unwrap();
        let shape = shape_of(&events, test);
        let owed: Vec<&str> = shape.iter().map(String::as_str).collect();
        assert_eq!(drift(&owed, &shape), None);
        assert_eq!(
            owed,
            [
                "sample:s1#1:caller:read",
                "queue:1:Claims",
                "enter:1",
                "sample:s1#2:step1:read",
                "leave:1:ok:open",
            ]
        );
    }

    #[test]
    fn a_missing_sample_is_detected_whether_it_is_the_last_or_the_middle() {
        let (events, test, ..) = canonical();
        let owed_shape = shape_of(&events, test);
        let owed: Vec<&str> = owed_shape.iter().map(String::as_str).collect();
        for dropped in [0, 3] {
            let mut found = events.clone();
            found.remove(dropped);
            assert_eq!(
                drift(&owed, &shape_of(&found, test)),
                Some(Drift::Missing(owed[dropped].to_owned())),
                "dropped {dropped}"
            );
        }
        let mut found = shape_of(&events, test);
        found.truncate(3);
        assert_eq!(
            drift(&owed, &found),
            Some(Drift::Missing(owed[3].to_owned()))
        );
    }

    #[test]
    fn swapped_steps_and_an_extra_sample_are_detected() {
        let (events, test, ..) = canonical();
        let owed_shape = shape_of(&events, test);
        let owed: Vec<&str> = owed_shape.iter().map(String::as_str).collect();
        // The step's sample before its entry.
        let mut swapped = events.clone();
        swapped.swap(2, 3);
        assert_eq!(
            drift(&owed, &shape_of(&swapped, test)),
            Some(Drift::Reordered {
                expected: "enter:1".into(),
                found: "sample:s1#2:step1:read".into(),
            })
        );
        // The caller's sample after the queue entry.
        let mut swapped = events.clone();
        swapped.swap(0, 1);
        assert!(matches!(
            drift(&owed, &shape_of(&swapped, test)),
            Some(Drift::Reordered { .. })
        ));
        // A third sample the step does not owe.
        let mut extra = events.clone();
        extra.insert(4, events[3].clone());
        let mut again = shape_of(&extra, test);
        again[4] = "sample:s1#3:step1:read".into();
        assert_eq!(
            drift(&owed, &again),
            Some(Drift::Unexpected("sample:s1#3:step1:read".into()))
        );
        // A refused step that was never queued is not a step that sampled.
        let mut refused = shape_of(&events, test);
        refused.truncate(1);
        assert_eq!(
            drift(&owed, &refused),
            Some(Drift::Missing("queue:1:Claims".into()))
        );
    }

    #[test]
    fn a_sample_or_step_of_another_authority_is_refused_by_the_tie() {
        let (events, test, session, lease) = canonical();
        let refuse = |mutate: &dyn Fn(&mut Vec<Ev>)| {
            let mut log = events.clone();
            mutate(&mut log);
            tied(&log, test, 1, &session, &caller(), &lease).unwrap_err()
        };
        // Another source, another session, another caller, another lease at
        // entry, the step on the caller's own thread, and a sample whose
        // thread is not the one that entered the step.
        assert!(
            refuse(&|log| if let Ev::Sample { source, .. } = &mut log[3] {
                *source = 2
            })
            .contains("source 2")
        );
        assert!(
            refuse(&|log| if let Ev::Sample { session, .. } = &mut log[0] {
                *session = "session-2".into()
            })
            .contains("session-2")
        );
        assert!(
            refuse(&|log| if let Ev::Queue { caller, .. } = &mut log[1] {
                caller.project = "q".into()
            })
            .contains("another caller")
        );
        assert!(
            refuse(&|log| if let Ev::Enter { unit, .. } = &mut log[2] {
                unit.lease.as_mut().unwrap().epoch += 1
            })
            .contains("lease")
        );
        assert!(
            refuse(&|log| if let Ev::Enter { unit, .. } = &mut log[2] {
                unit.session.as_mut().unwrap().sequence += 1
            })
            .contains("session")
        );
        assert!(
            refuse(&|log| if let Ev::Leave { unit, .. } = &mut log[4] {
                unit.session = None
            })
            .contains("exit")
        );
        assert!(
            refuse(&|log| if let Ev::Enter { thread, .. } = &mut log[2] {
                *thread = test
            })
            .contains("caller's thread")
        );
        assert!(
            refuse(&|log| if let Ev::Sample { thread, .. } = &mut log[3] {
                *thread = test
            })
            .contains("writer thread")
        );
    }
}
