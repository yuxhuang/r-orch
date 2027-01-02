//! R37 cancels a task while this coordinator supervises its run. The worker
//! then finds its lease gone, which is the cancel it was asked for and no
//! failure: the run stays Cancelled, its usage is recorded (R86) and the same
//! coordinator keeps admitting work. Any other loss of the lease stays fatal.
//!
//! The coordinator, its authority and its child are real, on the file and the
//! SQLite stores. The first cases cancel by `cancel_unleased`'s own two steps,
//! the transition gate and the R37 transaction; the later ones call the entry.

use super::super::super::assembly::Lifecycle;
use super::super::super::{cancel, pause};
use super::*;
use crate::container::held_launch::tests::{Seal, real_returning};
use orch_core::store::Revision;
use std::time::Duration;

const TASK: &str = "tsk_cancel01";
const NEXT: &str = "tsk_cancel02";
const AGENT: &str = "agent";
const MAIL: &str = "msg_cancel01";
const MODEL: &str = "synthetic-requested-model";
const WAIT: Duration = Duration::from_secs(30);

/// Where the worker is when the cancel commits.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum At {
    /// Its child runs: the next renewal finds the lease gone.
    Renewal,
    /// Its child ended and no renewal confirmed the exit.
    Completion,
    /// A renewal confirmed the exit and the child's output is still open.
    ConfirmedExit,
    /// Released, with mail it has not acknowledged yet.
    MailAcknowledgement,
    /// Its start failed on a live cancel after Running was published.
    FailedStart,
}

/// What ends the run's claim from outside the worker.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Ending {
    Cancel,
    /// R41's closure of the run, as recovery and the expiry job write it.
    Closure,
    /// The lease alone is gone.
    Revocation,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
enum Fault {
    #[default]
    None,
    UnresolvedReap,
    ProofRefusedOnce,
    StopBeforeProof,
}

fn barrier(seam: &StartBarrier) -> (oneshot::Receiver<()>, oneshot::Sender<()>) {
    let (at, reached) = oneshot::channel();
    let (proceed, wait) = oneshot::channel();
    *seam.lock().unwrap() = Some((at, wait));
    (reached, proceed)
}

async fn park(
    storage: Arc<dyn Storage>,
) -> (std::sync::mpsc::Sender<()>, tokio::task::JoinHandle<()>) {
    let (entered, parked) = oneshot::channel();
    let (resume, wait) = std::sync::mpsc::channel::<()>();
    let writer = tokio::spawn(async move {
        storage
            .transaction(caller(), Lane::Claims, move |_| {
                let _ = entered.send(());
                let _ = wait.recv_timeout(WAIT);
                Ok(())
            })
            .await
            .unwrap();
    });
    within("writer parked", parked).await.unwrap();
    (resume, writer)
}

async fn within<T>(what: &str, future: impl std::future::Future<Output = T>) -> T {
    tokio::time::timeout(WAIT, future)
        .await
        .unwrap_or_else(|_| panic!("timed out: {what}"))
}

/// The child is released and its run is published as Running.
async fn started(context: &str, root: &std::path::Path) {
    within(context, async {
        while !root.join("up").exists() {
            tokio::time::sleep(Duration::from_millis(5)).await;
        }
    })
    .await;
}

async fn end(held: &SteadyAuthority, ending: Ending) -> Option<orch_core::RunUsage> {
    let view = held.storage.read(caller()).await.unwrap();
    let lease = view.read_lease(TASK).await.unwrap().expect("a claimed run");
    let usage = view.read_run_usage(&lease.run).await.unwrap();
    if ending == Ending::Cancel {
        let row = view.get(EntityKind::Task, TASK).await.unwrap().unwrap();
        let transaction = cancel::Transaction::new(
            held.authority.clone(),
            caller(),
            Arc::new(FixedClock::new()),
        );
        let answer = transaction
            .apply(cancel::Request {
                task: TASK.into(),
                revision: row.revision,
                key: "synthetic-withdrawn-cancel".into(),
            })
            .await
            .unwrap();
        assert_eq!(answer, cancel::Outcome::Cancelled);
        let session = held.authority.session.clone();
        held.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                assert!(task_cancel_proof(unit, &session, &lease)?);
                let other = orch_core::store::leases::restart::RestartSession {
                    sequence: session.sequence + 1,
                    ..session
                };
                assert!(!task_cancel_proof(unit, &other, &lease)?);
                Ok(())
            })
            .await
            .unwrap();
        return usage;
    }
    drop(view);
    held.storage
        .transaction(caller(), Lane::Entities, move |unit| {
            if ending == Ending::Closure {
                let row = unit.get(EntityKind::Run, &lease.run)?.unwrap();
                let Entity::Run(mut run) = row.entity else {
                    return Err(StoreError::Unrepresentable);
                };
                run.status = RunStatus::Cancelled;
                run.error = Some("supervised process ended; finish requires recovery".into());
                unit.update(Entity::Run(run), row.revision)?;
            }
            unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            Ok(())
        })
        .await
        .unwrap();
    usage
}

/// One run of a real shell child, ended at `at`. The worker's outcome, the
/// stored rows and the admission of the same coordinator are checked here.
async fn ended(kind: &str, at: At, ending: Ending, fault: Fault) {
    let context = format!("{kind} {at:?} {ending:?} {fault:?}");
    let root = tempfile::tempdir().unwrap();
    orch_core::test_support::assert_hermetic(root.path());
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let mark = root.path().display().to_string();
    // Stays until released, and never outlives its test directory.
    let wait =
        format!("while [ -d '{mark}' ] && [ ! -f '{mark}/release' ]; do /bin/sleep 0.02; done");
    let command = if at == At::ConfirmedExit {
        // The shell exits at once; its background half holds the output open.
        format!("( {wait} ) & : > '{mark}/up'")
    } else {
        format!(": > '{mark}/up'; {wait}")
    };
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
    let f = Fixture::new(kind).await;
    let stop = Arc::new(AtomicBool::new(false));
    let held = steady_authority_with_stop(&f, kind, stop.clone()).await;
    held.storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let mut task = orch_core::test_support::make_task();
            task.id = TASK.into();
            task.status = TaskStatus::Todo;
            task.assignee = None;
            task.attempts = 0;
            task.review_criteria = None;
            task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
            unit.create(Entity::Task(Box::new(task.clone())))?;
            task.id = NEXT.into();
            unit.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = AGENT.into();
            agent.adapter = "shell".into();
            agent.status = orch_domain::AgentStatus::Idle;
            agent.current_task = None;
            agent.config.command = Some(command);
            agent.config.model = Some(MODEL.into());
            agent.config.stall_timeout_ms = Some(25_000);
            agent.config.timeout_ms = Some(28_000);
            unit.create(Entity::Agent(Box::new(agent)))?;
            if at == At::MailAcknowledgement {
                unit.create(pending_mail())?;
            }
            Ok(())
        })
        .await
        .unwrap();

    let return_bound = (fault == Fault::UnresolvedReap).then_some(Duration::from_secs(2));
    let (manager, work, _seal) = real_returning(root.path(), return_bound);
    let reap_faults = manager.reap_faults();
    let (reached_tx, reached) = oneshot::channel();
    let (proceed, waiting) = oneshot::channel();
    let probe = Arc::new(BoundProbe::default());
    if matches!(at, At::MailAcknowledgement | At::FailedStart) {
        probe.controls.lock().unwrap().insert(
            TASK.into(),
            Box::new(move |control: &Arc<Control>| {
                let seam = if at == At::FailedStart {
                    &control.seams.before_release
                } else {
                    &control.seams.before_acknowledgement
                };
                *seam.lock().unwrap() = Some((reached_tx, waiting));
            }),
        );
    }
    let mut runtime = Runtime::new_bound(
        Dependencies {
            // Pending mail is collected only beside a normal config source.
            normal: (at == At::MailAcknowledgement).then(|| {
                Arc::new(super::super::super::assembly::TrustedNormalSource {
                    config: Arc::new(orch_core::test_support::FakeConfigStore::new()),
                })
            }),
            inbound: None,
            storage: held.storage.clone(),
            caller: caller(),
            scratch: f.scratch.clone(),
            process: manager.clone(),
            factory: Arc::new(factory_for(ports.process, manager.clone(), 2)),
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
        held.authority.clone(),
    )
    .await
    .unwrap();
    runtime.bound_test = Some(probe);

    let job = within(
        &context,
        runtime.dispatch(Dispatch {
            task: TASK.into(),
            agent: AGENT.into(),
            key: "synthetic-withdrawn".into(),
            explicit: false,
        }),
    )
    .await
    .unwrap();
    let released = root.path().join("release");
    let control = runtime.cancels.lock().unwrap().get(TASK).unwrap().clone();
    let (events_tx, mut supervision) = tokio::sync::mpsc::unbounded_channel();
    *control.seams.supervision_events.lock().unwrap() = Some(events_tx);
    let mail_refused = (at == At::MailAcknowledgement)
        .then(|| barrier(&control.seams.after_acknowledgement_failure));
    let before_proof = matches!(fault, Fault::ProofRefusedOnce | Fault::StopBeforeProof)
        .then(|| barrier(&control.seams.before_cancel_proof));
    let proof_refused = (fault == Fault::ProofRefusedOnce)
        .then(|| barrier(&control.seams.after_cancel_proof_refusal));
    let reap_latch = (fault == Fault::UnresolvedReap).then(|| reap_faults.arm_publication_latch());
    let _release_latch = reap_latch.as_ref().map(|latch| latch.release_on_drop());

    let usage_before = match at {
        At::Renewal => {
            let pending_renewal = (fault == Fault::UnresolvedReap)
                .then(|| barrier(&control.seams.before_live_renewal));
            started(&context, root.path()).await;
            let gate = within(&context, runtime.admit_transition())
                .await
                .unwrap()
                .unwrap();
            let usage = end(&held, ending).await;
            if ending == Ending::Closure {
                // Recovery writes its closure when the child is already gone.
                std::fs::write(&released, []).unwrap();
            }
            drop(gate);
            if let Some((reached, proceed)) = pending_renewal {
                within("worker has yet to observe cancellation", reached)
                    .await
                    .unwrap();
                assert!(
                    matches!(
                        within(
                            "admission before worker observes cancellation",
                            runtime.admit_claim()
                        )
                        .await,
                        Ok(Err(Blocked::Recovery))
                    ),
                    "{context}"
                );
                proceed.send(()).unwrap();
            }
            usage
        }
        At::Completion => {
            started(&context, root.path()).await;
            let gate = within(&context, runtime.admit_transition())
                .await
                .unwrap()
                .unwrap();
            // The worker reaps its child and waits for the gate held here.
            std::fs::write(&released, []).unwrap();
            within(&context, async {
                while runtime.supervision(TASK).is_some() {
                    tokio::time::sleep(Duration::from_millis(5)).await;
                }
            })
            .await;
            let usage = end(&held, ending).await;
            drop(gate);
            usage
        }
        At::ConfirmedExit => {
            started(&context, root.path()).await;
            within("renewal confirmed the original exit", async {
                while !matches!(
                    supervision.recv().await.unwrap(),
                    SupervisionEvent::OriginalExitConfirmed
                ) {}
            })
            .await;
            let gate = within(&context, runtime.admit_transition())
                .await
                .unwrap()
                .unwrap();
            assert!(runtime.supervision(TASK).is_some(), "{context}");
            let usage = end(&held, ending).await;
            std::fs::write(&released, []).unwrap();
            drop(gate);
            usage
        }
        At::MailAcknowledgement => {
            within(&context, reached).await.unwrap();
            let gate = within(&context, runtime.admit_transition())
                .await
                .unwrap()
                .unwrap();
            let usage = end(&held, ending).await;
            drop(gate);
            proceed.send(()).unwrap();
            usage
        }
        At::FailedStart => {
            within(&context, reached).await.unwrap();
            // Queued behind the start, so it takes the gate before the
            // worker's own confirmation does.
            let mut admission = std::pin::pin!(runtime.admit_transition());
            assert!(futures::poll!(admission.as_mut()).is_pending());
            assert!(runtime.cancel(TASK).await);
            proceed.send(()).unwrap();
            let gate = within(&context, admission).await.unwrap().unwrap();
            let usage = end(&held, ending).await;
            drop(gate);
            usage
        }
    };

    if let Some((ack_refused, ack_proceed)) = mail_refused {
        within("nonempty acknowledgement refused", ack_refused)
            .await
            .unwrap();
        let (resume, writer) = park(held.storage.clone()).await;
        ack_proceed.send(()).unwrap();
        within("original stop requested while writer parked", async {
            while reap_faults.signals_sent() == 0 {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
        assert!(!writer.is_finished(), "{context}");
        resume.send(()).unwrap();
        within("writer drained", writer).await.unwrap();
    }

    if let Some((at_proof, proceed_with_proof)) = before_proof {
        within("cancel proof about to submit", at_proof)
            .await
            .unwrap();
        if let Some((refused, retry)) = proof_refused {
            // Exercise SQLite's actual Entities deadline and NotStarted receipt.
            let sqlite = Arc::new(f.sqlite.as_ref().unwrap().clone());
            let (resume, writer, queued) = within(
                "SQLite writer parked",
                supervision_grace::park_writer(sqlite, None),
            )
            .await;
            proceed_with_proof.send(()).unwrap();
            within("typed pre-admission refusal", refused)
                .await
                .unwrap();
            resume.send(()).unwrap();
            within("SQLite writer drained", writer).await.unwrap();
            within(
                "queued writer work drained",
                futures::future::join_all(queued),
            )
            .await;
            retry.send(()).unwrap();
        } else {
            stop.store(true, Ordering::Release);
            assert!(held.authority.sample_stop().is_err());
            proceed_with_proof.send(()).unwrap();
        }
    }

    let next_request = || Dispatch {
        task: NEXT.into(),
        agent: AGENT.into(),
        key: "synthetic-withdrawn-next".into(),
        explicit: false,
    };
    if reap_latch.is_some() {
        within("reap started", async {
            while !matches!(
                supervision.recv().await.unwrap(),
                SupervisionEvent::Reaping(..)
            ) {}
        })
        .await;
        assert!(matches!(
            within(&context, runtime.admit_claim()).await,
            Err(Error::Stopped)
        ));
        assert!(matches!(
            within(&context, runtime.dispatch(next_request())).await,
            Err(Error::Stopped)
        ));
        assert_eq!(
            control.seams.finish_submissions.load(Ordering::SeqCst),
            0,
            "{context}"
        );
    }

    let completion = within(&context, job.wait()).await.unwrap();
    if let Some(latch) = reap_latch {
        let cleanup = match completion.as_ref() {
            Err(Error::RenewalReap {
                primary, cleanup, ..
            })
            | Err(Error::Mail {
                primary,
                cleanup: Some(cleanup),
            }) => {
                assert!(
                    matches!(primary.as_ref(), StoreError::StaleEpoch),
                    "{context}"
                );
                cleanup
            }
            outcome => panic!("{context}: original failure lost: {outcome:?}"),
        };
        let unresolved = ReapUnresolved::of(cleanup).expect("definitive reap is still pending");
        assert_eq!(unresolved.state, Proof::Pending, "{context}");
        latch.release();
        assert!(matches!(
            unresolved.completion().wait_within(WAIT).await,
            Proof::Reaped(_)
        ));
    }
    let admission = within(&context, runtime.admit_claim()).await;
    let admitted = matches!(admission, Ok(Ok(_)));
    drop(admission);
    let transitions = matches!(
        within(&context, runtime.admit_transition()).await,
        Ok(Ok(_))
    );
    let view = held.storage.read(caller()).await.unwrap();
    let Entity::Run(run) = view
        .get(EntityKind::Run, "run_0000001")
        .await
        .unwrap()
        .unwrap()
        .entity
    else {
        panic!("{context}: the run was not stored");
    };
    let usage = view.read_run_usage("run_0000001").await.unwrap();
    let mail = view.get(EntityKind::Message, MAIL).await.unwrap();
    let task = view.get(EntityKind::Task, TASK).await.unwrap().unwrap();
    drop(view);
    // The same coordinator, asked to run more work for the same agent.
    std::fs::write(&released, []).unwrap();
    let next = within(&context, runtime.dispatch(next_request())).await;
    let next = match next {
        Ok(job) => Some(within(&context, job.wait()).await.unwrap()),
        Err(Error::Stopped) => None,
        Err(error) => panic!("{context}: {error}"),
    };
    let view = held.storage.read(caller()).await.unwrap();
    let delivered = view.get(EntityKind::Message, MAIL).await.unwrap();
    drop(view);
    let report = within(&context, runtime.shutdown()).await;
    assert!(work.is_idle(), "{context}");

    if matches!(fault, Fault::UnresolvedReap | Fault::StopBeforeProof) {
        if fault == Fault::StopBeforeProof {
            assert!(
                matches!(completion.as_ref(), Err(Error::ElapsedStopped(_))),
                "{context}: {completion:?}"
            );
        }
        assert!(!admitted, "{context}: admission stayed open");
        assert!(!transitions, "{context}: a fatal failure admits no change");
        assert!(next.is_none(), "{context}: dispatch stayed open");
        assert_eq!(usage, usage_before, "{context}: usage changed before proof");
        assert_eq!(
            control.seams.finish_submissions.load(Ordering::SeqCst),
            0,
            "{context}"
        );
        assert_eq!(report.failed, 1, "{context}: {report:?}");
        return;
    }
    if ending != Ending::Cancel {
        assert!(
            matches!(
                completion.as_ref(),
                Err(Error::Store(StoreError::StaleEpoch))
            ),
            "{context}: {completion:?}"
        );
        assert!(!admitted, "{context}: admission stayed open");
        assert!(next.is_none(), "{context}: dispatch stayed open");
        assert_eq!(report.failed, 1, "{context}: {report:?}");
        return;
    }
    assert!(
        matches!(completion.as_ref(), Ok(Outcome::Cancelled)),
        "{context}: {completion:?}"
    );
    assert!(admitted, "{context}: admission closed");
    if at != At::FailedStart {
        assert_eq!(
            control.seams.finish_submissions.load(Ordering::SeqCst),
            1,
            "{context}"
        );
    }
    let next = next.unwrap_or_else(|| panic!("{context}: dispatch closed"));
    assert!(
        matches!(next.as_ref(), Ok(Outcome::Finished(Disposition::Committed))),
        "{context}: {next:?}"
    );
    assert_eq!((report.completed, report.failed), (2, 0), "{context}");
    assert_eq!(run.status, RunStatus::Cancelled, "{context}");
    assert_eq!(run.error, None, "{context}: the finish changed the outcome");
    let Entity::Task(task) = task.entity else {
        panic!("{context}: the task was not stored");
    };
    assert_eq!(task.status, TaskStatus::Cancelled, "{context}");
    assert_eq!(
        usage.and_then(|usage| usage.model).as_deref(),
        Some(MODEL),
        "{context}: the cancelled run's usage was not recorded"
    );
    if at == At::MailAcknowledgement {
        assert!(
            matches!(&mail, Some(Record { entity: Entity::Message(message), .. })
                if message.status == orch_domain::MessageStatus::Pending),
            "{context}: {mail:?}"
        );
        // The next run of the same agent takes it.
        assert!(
            matches!(&delivered, Some(Record { entity: Entity::Message(message), .. })
                if message.status == orch_domain::MessageStatus::Delivered),
            "{context}: {delivered:?}"
        );
    }
}

macro_rules! on_both_stores {
    ($($name:ident: $at:ident, $ending:ident $(, $fault:ident)?;)*) => {$(
        mod $name {
            use super::*;

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn file() {
                ended("file", At::$at, Ending::$ending, on_both_stores!(@fault $($fault)?)).await;
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn sqlite() {
                ended("sqlite", At::$at, Ending::$ending, on_both_stores!(@fault $($fault)?)).await;
            }
        }
    )*};
    (@fault $fault:ident) => { Fault::$fault };
    (@fault) => { Fault::None };
}

on_both_stores! {
    a_cancel_found_by_renewal_keeps_admission_open: Renewal, Cancel;
    a_cancel_found_at_completion_keeps_admission_open: Completion, Cancel;
    a_cancel_after_a_confirmed_exit_keeps_admission_open: ConfirmedExit, Cancel;
    a_cancel_before_the_mail_acknowledgement_keeps_admission_open: MailAcknowledgement, Cancel;
    a_cancel_beside_a_failed_start_keeps_admission_open: FailedStart, Cancel;
    a_recovery_closure_of_a_supervised_run_stays_fatal: Renewal, Closure;
    a_revoked_lease_of_a_supervised_run_stays_fatal: Completion, Revocation;
    a_cancel_with_unresolved_renewal_reap_closes_admission: Renewal, Cancel, UnresolvedReap;
    a_cancel_with_unresolved_mail_reap_closes_admission: MailAcknowledgement, Cancel, UnresolvedReap;
    a_stop_before_cancel_proof_wins: Renewal, Cancel, StopBeforeProof;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transient_sqlite_cancel_proof_refusal_keeps_admission_open() {
    ended(
        "sqlite",
        At::Renewal,
        Ending::Cancel,
        Fault::ProofRefusedOnce,
    )
    .await;
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_transient_sqlite_refusal_without_cancel_proof_stays_fatal() {
    ended(
        "sqlite",
        At::Completion,
        Ending::Revocation,
        Fault::ProofRefusedOnce,
    )
    .await;
}

const THIRD: &str = "tsk_cancel03";
const PAUSED: &str = "tsk_cancel04";
const OTHER: &str = "other";
const IDLE: &str = "idle";
const GOAL: &str = "gol_cancel01";
/// The run limit of a child that is to end by itself.
const SOON_MS: u64 = 1_500;

/// A real coordinator behind the actual lifecycle entries, with three agents:
/// AGENT and OTHER wait for the `release` file, IDLE ends at once.
struct Entries {
    lifecycle: Lifecycle,
    held: SteadyAuthority,
    manager: Arc<LinuxHeldProcessManager>,
    work: Arc<SpawnWork>,
    stop: Arc<AtomicBool>,
    root: tempfile::TempDir,
    _f: Fixture,
    _seal: Seal,
}

/// The run limit AGENT's child outlives.
#[derive(Clone, Copy, Debug)]
enum Limit {
    Timeout,
    Stall,
}

fn pending_mail() -> Entity {
    let mail: orch_domain::Message = serde_json::from_value(serde_json::json!({
        "id": MAIL, "channel": "direct", "from_agent_id": "sender",
        "to_agent_id": AGENT, "subject": "synthetic", "body": "synthetic",
        "created_at": "2026-01-01T00:00:00Z", "status": "pending"
    }))
    .unwrap();
    Entity::Message(Box::new(mail))
}

async fn entries(kind: &str, limit: Option<Limit>, return_bound: Duration) -> Entries {
    entries_with_mail(kind, limit, return_bound, false).await
}

async fn entries_with_mail(
    kind: &str,
    limit: Option<Limit>,
    return_bound: Duration,
    mail: bool,
) -> Entries {
    let root = tempfile::tempdir().unwrap();
    orch_core::test_support::assert_hermetic(root.path());
    std::fs::create_dir(root.path().join(".orchestry")).unwrap();
    let mark = root.path().display().to_string();
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
    let f = Fixture::new(kind).await;
    let stop = Arc::new(AtomicBool::new(false));
    let held = steady_authority_with_stop(&f, kind, stop.clone()).await;
    held.storage
        .transaction(caller(), Lane::Entities, move |unit| {
            for (id, goal) in [
                (TASK, None),
                (NEXT, None),
                (THIRD, None),
                (PAUSED, Some(GOAL)),
            ] {
                let mut task = orch_core::test_support::make_task();
                task.id = id.into();
                task.status = TaskStatus::Todo;
                task.assignee = goal.map(|_| IDLE.into());
                task.goal_id = goal.map(Into::into);
                task.labels = goal
                    .map(|_| vec![orch_domain::AUTONOMOUS_LABEL.into()])
                    .unwrap_or_default();
                task.attempts = 0;
                task.review_criteria = None;
                task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                unit.create(Entity::Task(Box::new(task)))?;
            }
            for id in [AGENT, OTHER, IDLE] {
                let mut agent = orch_core::test_support::make_agent();
                agent.id = id.into();
                agent.name = id.into();
                agent.adapter = "shell".into();
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                agent.config.command = Some(if id == IDLE {
                    ":".into()
                } else {
                    format!(
                        ": > '{mark}/up-{id}'; while [ -d '{mark}' ] && \
                         [ ! -f '{mark}/release' ]; do /bin/sleep 0.02; done"
                    )
                });
                agent.config.model = Some(MODEL.into());
                let limited = |kind: fn(&Limit) -> bool| {
                    if id == AGENT && limit.as_ref().is_some_and(kind) {
                        SOON_MS
                    } else {
                        28_000
                    }
                };
                agent.config.stall_timeout_ms =
                    Some(limited(|limit| matches!(limit, Limit::Stall)));
                agent.config.timeout_ms = Some(limited(|limit| matches!(limit, Limit::Timeout)));
                unit.create(Entity::Agent(Box::new(agent)))?;
            }
            if mail {
                unit.create(pending_mail())?;
            }
            let goal: orch_domain::Goal = serde_json::from_value(serde_json::json!({
                "id": GOAL, "title": "synthetic", "description": "", "status": "active",
                "assignee": IDLE, "created_at": "2026-01-01T00:00:00Z"
            }))
            .unwrap();
            unit.create(Entity::Goal(Box::new(goal)))?;
            Ok(())
        })
        .await
        .unwrap();

    let (manager, work, seal) = real_returning(root.path(), Some(return_bound));
    let mut runtime = Runtime::new_bound(
        Dependencies {
            normal: mail.then(|| {
                Arc::new(super::super::super::assembly::TrustedNormalSource {
                    config: Arc::new(orch_core::test_support::FakeConfigStore::new()),
                })
            }),
            inbound: None,
            storage: held.storage.clone(),
            caller: caller(),
            scratch: f.scratch.clone(),
            process: manager.clone(),
            factory: Arc::new(factory_for(ports.process, manager.clone(), 2)),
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
        held.authority.clone(),
    )
    .await
    .unwrap();
    runtime.bound_test = Some(Arc::new(BoundProbe::default()));
    let lifecycle = Lifecycle::over(
        runtime,
        held.authority.clone(),
        caller(),
        Arc::new(FixedClock::new()),
    );
    Entries {
        lifecycle,
        held,
        manager,
        work,
        stop,
        root,
        _f: f,
        _seal: seal,
    }
}

/// Request keys are 16 characters or more.
fn entry_key(name: &str) -> String {
    format!("synthetic-entry-{name}")
}

impl Entries {
    async fn dispatch(&self, task: &str, agent: &str, key: &str) -> Result<Job> {
        let request = Dispatch {
            task: task.into(),
            agent: agent.into(),
            key: entry_key(key),
            explicit: false,
        };
        within(key, self.lifecycle.runtime().dispatch(request)).await
    }

    /// The outcome of a claim that the coordinator accepted a worker for.
    async fn ran(&self, task: &str, agent: &str, key: &str) -> Arc<Result<Outcome>> {
        let job = self.dispatch(task, agent, key).await.unwrap();
        within(key, job.wait()).await.unwrap()
    }

    /// A run of `task` whose child is up, with the control of its worker.
    async fn running(&self, task: &str, agent: &str, key: &str) -> (Job, Arc<Control>) {
        let job = self.dispatch(task, agent, key).await.unwrap();
        let control = self.lifecycle.runtime().cancels.lock().unwrap()[task].clone();
        (job, control)
    }

    /// A dispatch whose worker is now waiting for the claim gate.
    async fn queued(&self, task: &str, agent: &str, key: &str) -> Job {
        let (pending, waiting) = oneshot::channel();
        let job = WORKER_GATE_PENDING
            .scope(
                std::cell::Cell::new(Some(pending)),
                self.dispatch(task, agent, key),
            )
            .await
            .unwrap();
        within(key, waiting).await.unwrap();
        job
    }

    async fn up(&self, agent: &str) {
        within(agent, async {
            while !self.root.path().join(format!("up-{agent}")).exists() {
                tokio::time::sleep(Duration::from_millis(5)).await;
            }
        })
        .await;
    }

    async fn revision(&self, kind: EntityKind, id: &str) -> Revision {
        let view = self.held.storage.read(caller()).await.unwrap();
        view.get(kind, id).await.unwrap().unwrap().revision
    }

    async fn cancel(
        &self,
        task: &str,
        key: &str,
    ) -> std::result::Result<cancel::Outcome, cancel::Error> {
        let request = cancel::Request {
            task: task.into(),
            revision: self.revision(EntityKind::Task, task).await,
            key: entry_key(key),
        };
        within(key, self.lifecycle.cancel_unleased(request)).await
    }

    async fn pause(&self) -> std::result::Result<pause::Outcome, cancel::Error> {
        let request = pause::Request {
            goal: GOAL.into(),
            revision: self.revision(EntityKind::Goal, GOAL).await,
            key: entry_key("pause"),
        };
        within("pause", self.lifecycle.pause_goal(request)).await
    }

    /// Neither the claim gate nor a dispatch of an idle agent admits a claim.
    async fn claims_closed(&self, key: &str) {
        let admission = within(key, self.lifecycle.admit_claim()).await;
        assert!(!matches!(admission, Ok(Ok(_))), "{key}: claim admitted");
        drop(admission);
        match self.dispatch(THIRD, IDLE, key).await {
            Err(Error::Stopped) => {}
            Ok(job) => {
                let outcome = within(key, job.wait()).await.unwrap();
                assert!(
                    matches!(outcome.as_ref(), Ok(Outcome::Blocked(Blocked::Recovery))),
                    "{key}: {outcome:?}"
                );
            }
            Err(error) => panic!("{key}: {error}"),
        }
    }

    async fn status(&self, task: &str) -> TaskStatus {
        let view = self.held.storage.read(caller()).await.unwrap();
        let row = view.get(EntityKind::Task, task).await.unwrap().unwrap();
        let Entity::Task(task) = row.entity else {
            panic!("not a task");
        };
        task.status
    }
}

async fn reaping(events: &mut tokio::sync::mpsc::UnboundedReceiver<SupervisionEvent>) {
    within("reap started", async {
        while !matches!(events.recv().await.unwrap(), SupervisionEvent::Reaping(..)) {}
    })
    .await;
}

fn supervision_events(control: &Control) -> tokio::sync::mpsc::UnboundedReceiver<SupervisionEvent> {
    let (send, receive) = tokio::sync::mpsc::unbounded_channel();
    *control.seams.supervision_events.lock().unwrap() = Some(send);
    receive
}

/// When R37 commits beside a reap that returns without proof.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Commit {
    DuringReap,
    AfterReturn,
}

/// AGENT's child outlives its run limit and the original reap stays pending
/// past the worker's return. Its agent and task stay held until the proof.
async fn ordinary_reap(kind: &str, limit: Limit, commit: Commit) {
    let context = format!("{kind} {limit:?} {commit:?}");
    let rig = entries(kind, Some(limit), Duration::from_secs(2)).await;
    let latch = rig.manager.reap_faults().arm_publication_latch();
    let _release = latch.release_on_drop();
    let (job, control) = rig.running(TASK, AGENT, "limited").await;
    let mut events = supervision_events(&control);
    reaping(&mut events).await;
    if commit == Commit::DuringReap {
        assert_eq!(
            rig.cancel(TASK, "during").await.unwrap(),
            cancel::Outcome::Cancelled,
            "{context}"
        );
    }
    let completion = within(&context, job.wait()).await.unwrap();
    let Err(Error::Reap { cleanup, .. }) = completion.as_ref() else {
        panic!("{context}: {completion:?}");
    };
    let unresolved = ReapUnresolved::of(cleanup).expect("definitive reap is still pending");
    assert_eq!(unresolved.state, Proof::Pending, "{context}");

    // Unrelated work is admitted, with the lease standing or gone.
    let other = rig.ran(THIRD, IDLE, "unrelated").await;
    assert!(
        matches!(
            other.as_ref(),
            Ok(Outcome::Finished(Disposition::Committed))
        ),
        "{context}: {other:?}"
    );
    if commit == Commit::AfterReturn {
        assert_eq!(
            rig.cancel(TASK, "after").await.unwrap(),
            cancel::Outcome::Cancelled,
            "{context}"
        );
    }
    std::fs::write(rig.root.path().join("release"), []).unwrap();
    let held = rig.ran(NEXT, AGENT, "held").await;
    assert!(
        matches!(held.as_ref(), Ok(Outcome::Blocked(Blocked::Recovery))),
        "{context}: {held:?}"
    );
    assert!(
        matches!(
            within(&context, rig.lifecycle.admit_task_claim(TASK)).await,
            Ok(Err(Blocked::Recovery))
        ),
        "{context}"
    );
    assert_eq!(
        control.seams.finish_submissions.load(Ordering::SeqCst),
        0,
        "{context}"
    );
    assert_eq!(rig.status(TASK).await, TaskStatus::Cancelled, "{context}");

    latch.release();
    assert!(matches!(
        unresolved.completion().wait_within(WAIT).await,
        Proof::Reaped(_)
    ));
    let next = rig.ran(NEXT, AGENT, "proven").await;
    assert!(
        matches!(next.as_ref(), Ok(Outcome::Finished(Disposition::Committed))),
        "{context}: {next:?}"
    );
    let report = within(&context, rig.lifecycle.runtime().shutdown()).await;
    assert_eq!(report.failed, 0, "{context}: {report:?}");
    assert!(rig.work.is_idle(), "{context}");
}

/// Where the first cancelled run's worker is when the owner's next change
/// arrives.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum First {
    Unobserved,
    ReapPending,
}

/// Two live runs, cancelled one after the other, and a goal paused beside
/// them. The holds for the first child refuse claims, never the owner.
async fn second_change(kind: &str, first: First, stopped: bool) {
    let context = format!("{kind} {first:?} stopped={stopped}");
    // Long enough that the test releases the latch before the reap returns.
    let rig = entries(kind, None, Duration::from_secs(20)).await;
    let latch =
        (first == First::ReapPending).then(|| rig.manager.reap_faults().arm_publication_latch());
    let _release = latch.as_ref().map(|latch| latch.release_on_drop());
    let (job, control) = rig.running(TASK, AGENT, "first").await;
    let mut events = supervision_events(&control);
    let unobserved =
        (first == First::Unobserved).then(|| barrier(&control.seams.before_live_renewal));
    rig.up(AGENT).await;
    let (second_job, _) = rig.running(NEXT, OTHER, "second").await;
    rig.up(OTHER).await;

    assert_eq!(
        rig.cancel(TASK, "cancel-first").await.unwrap(),
        cancel::Outcome::Cancelled,
        "{context}"
    );
    let proceed = match unobserved {
        Some((reached, proceed)) => {
            within("worker has yet to observe cancellation", reached)
                .await
                .unwrap();
            Some(proceed)
        }
        None => {
            reaping(&mut events).await;
            None
        }
    };
    rig.claims_closed("closed-before").await;

    if stopped {
        rig.stop.store(true, Ordering::Release);
        assert!(matches!(
            rig.cancel(NEXT, "cancel-second").await,
            Err(cancel::Error::Admission(_))
        ));
        assert!(matches!(
            rig.pause().await,
            Err(cancel::Error::Admission(_))
        ));
        assert_eq!(rig.status(NEXT).await, TaskStatus::InProgress, "{context}");
    } else {
        assert_eq!(
            rig.cancel(NEXT, "cancel-second").await.unwrap(),
            cancel::Outcome::Cancelled,
            "{context}"
        );
        assert_eq!(rig.status(NEXT).await, TaskStatus::Cancelled, "{context}");
        let view = rig.held.storage.read(caller()).await.unwrap();
        assert!(view.read_lease(NEXT).await.unwrap().is_none(), "{context}");
        let stops = view
            .read_pending_intents(0, 10)
            .await
            .unwrap()
            .into_iter()
            .filter(|intent| {
                matches!(
                    intent.payload,
                    orch_core::store::intents::IntentPayload::ProcessStop { .. }
                )
            })
            .count();
        assert_eq!(stops, 2, "{context}: a stop intent for each cancelled run");
        drop(view);
        assert_eq!(rig.pause().await.unwrap(), pause::Outcome::Paused);
        assert_eq!(rig.status(PAUSED).await, TaskStatus::Cancelled, "{context}");
        rig.claims_closed("closed-after").await;
    }

    if let Some(proceed) = proceed {
        proceed.send(()).unwrap();
    }
    if let Some(latch) = &latch {
        latch.release();
    }
    let first = within(&context, job.wait()).await.unwrap();
    let second = within(&context, second_job.wait()).await.unwrap();
    for outcome in [&first, &second] {
        if stopped {
            assert!(
                matches!(outcome.as_ref(), Err(Error::ElapsedStopped(_))),
                "{context}: {outcome:?}"
            );
        } else {
            assert!(
                matches!(outcome.as_ref(), Ok(Outcome::Cancelled)),
                "{context}: {outcome:?}"
            );
        }
    }
    if !stopped {
        let next = rig.ran(THIRD, IDLE, "recovered").await;
        assert!(
            matches!(next.as_ref(), Ok(Outcome::Finished(Disposition::Committed))),
            "{context}: {next:?}"
        );
    }
    let report = within(&context, rig.lifecycle.runtime().shutdown()).await;
    assert_eq!(
        report.failed,
        if stopped { 2 } else { 0 },
        "{context}: {report:?}"
    );
    assert!(rig.work.is_idle(), "{context}");
}

macro_rules! held_on_both_stores {
    ($($name:ident: $run:ident($($argument:expr),*);)*) => {$(
        mod $name {
            use super::*;

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn file() {
                $run("file", $($argument),*).await;
            }

            #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
            async fn sqlite() {
                $run("sqlite", $($argument),*).await;
            }
        }
    )*};
}

held_on_both_stores! {
    a_cancel_during_an_unresolved_timeout_reap_keeps_the_agent_held:
        ordinary_reap(Limit::Timeout, Commit::DuringReap);
    a_cancel_during_an_unresolved_stall_reap_keeps_the_agent_held:
        ordinary_reap(Limit::Stall, Commit::DuringReap);
    a_cancel_after_an_unresolved_reap_keeps_the_agent_held:
        ordinary_reap(Limit::Timeout, Commit::AfterReturn);
    a_second_change_is_admitted_before_the_first_cancel_is_observed:
        second_change(First::Unobserved, false);
    a_second_change_is_admitted_while_the_first_reap_is_pending:
        second_change(First::ReapPending, false);
    a_stop_refuses_a_second_change_while_the_first_reap_is_pending:
        second_change(First::ReapPending, true);
}

/// TASK's start now fails after its claim: the root is no Git repository to
/// fill a worktree from.
async fn unfillable(rig: &Entries) {
    rig.held
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            let row = unit.get(EntityKind::Task, TASK)?.unwrap();
            let Entity::Task(mut task) = row.entity else {
                return Err(StoreError::Unrepresentable);
            };
            task.workspace_mode = Some(orch_domain::WorkspaceMode::Worktree);
            unit.update(Entity::Task(task), row.revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

/// A claim already waiting for the gate still runs when another run fails with
/// no child left, as a start whose workspace cannot be filled does (and as a
/// shutdown's sealed custody makes one). That failure is settled by its
/// finish: one attempt and a back-off, nothing held and admission left open,
/// so the waiting claim runs and new work is admitted. A claim waiting
/// between the two is admitted as well.
async fn queued_behind_a_failed_start(kind: &str) {
    let rig = entries(kind, None, Duration::from_secs(20)).await;
    unfillable(&rig).await;
    std::fs::write(rig.root.path().join("release"), []).unwrap();
    let gate = within(kind, rig.lifecycle.admit_claim())
        .await
        .unwrap()
        .unwrap();
    let failing = rig.queued(TASK, AGENT, "failing").await;
    // Between the two workers, so the second cannot pass the gate before the
    // first has ended.
    let mut between = std::pin::pin!(rig.lifecycle.admit_claim());
    assert!(futures::poll!(between.as_mut()).is_pending());
    let waiting = rig.queued(NEXT, OTHER, "waiting").await;
    drop(gate);

    let failed = within(kind, failing.wait()).await.unwrap();
    assert!(
        matches!(
            failed.as_ref(),
            Ok(Outcome::Finished(Disposition::Committed))
        ),
        "{kind}: {failed:?}"
    );
    assert!(
        within(kind, &mut between).await.unwrap().is_ok(),
        "{kind}: nothing is latched and no finish is pending"
    );
    let ran = within(kind, waiting.wait()).await.unwrap();
    assert!(
        matches!(ran.as_ref(), Ok(Outcome::Finished(Disposition::Committed))),
        "{kind}: {ran:?}"
    );
    let third = rig
        .dispatch(THIRD, IDLE, "admitted")
        .await
        .expect("admission stayed open");
    let third = within("admitted", third.wait()).await.unwrap();
    assert!(
        matches!(
            third.as_ref(),
            Ok(Outcome::Finished(Disposition::Committed))
        ),
        "{kind}: {third:?}"
    );
    let view = rig.held.storage.read(caller()).await.unwrap();
    assert!(view.read_leases().await.unwrap().is_empty(), "{kind}");
    let row = view.get(EntityKind::Task, TASK).await.unwrap().unwrap();
    let Entity::Task(task) = row.entity else {
        panic!("{kind}: task row")
    };
    // One attempt, and the retry waits out its back-off before a second.
    assert_eq!(task.status, TaskStatus::Retrying, "{kind}");
    assert_eq!(task.attempts, 1, "{kind}");
    let runs = view
        .list(
            &Filter::Runs {
                task: Some(TASK.into()),
                agent: None,
                finished_since: None,
            },
            &PageRequest::default(),
        )
        .await
        .unwrap()
        .items;
    let [run] = runs.as_slice() else {
        panic!("{kind}: exactly one run of the failed task: {runs:?}")
    };
    let Entity::Run(run) = &run.entity else {
        panic!("{kind}: run row")
    };
    assert_eq!(run.status, RunStatus::Failed, "{kind}");
    assert_eq!(run.attempt, 1, "{kind}");
    let finished = orch_core::clock::epoch_ms_from_iso(
        run.finished_at
            .as_deref()
            .expect("a failed run is finished"),
    )
    .expect("the finish time");
    let retry = view
        .read_retry(TASK)
        .await
        .unwrap()
        .expect("a pending retry");
    assert_eq!(retry.task, TASK, "{kind}");
    assert_eq!(retry.attempt, 2, "{kind}: the next attempt is the second");
    assert_eq!(retry.due_at - finished, 10_000, "{kind}");
    assert_eq!(
        retry.due_at - finished,
        i64::try_from(orch_domain::calculate_retry_delay(
            0,
            orch_domain::default_config().scheduling.retry_base_delay_ms,
            orch_domain::default_config().scheduling.retry_max_delay_ms,
        ))
        .expect("a back-off in range"),
        "{kind}: the back-off of a first failure"
    );
    assert_eq!(
        retry.error,
        run.error
            .clone()
            .expect("a failed run records the start's error"),
        "{kind}: the retry carries the failure"
    );
    drop(view);
    let report = within(kind, rig.lifecycle.runtime().shutdown()).await;
    assert_eq!(
        (report.completed, report.failed),
        (3, 0),
        "{kind}: {report:?}"
    );
}

/// The other side: R37 withdrew a child whose reap then returns without proof.
/// The claim already waiting for the gate is refused though that worker has
/// ended, on a task and an agent the child never held.
async fn queued_behind_an_unproven_withdrawn_child(kind: &str) {
    let rig = entries(kind, None, Duration::from_secs(2)).await;
    let latch = rig.manager.reap_faults().arm_publication_latch();
    let _release = latch.release_on_drop();
    let (job, _control) = rig.running(TASK, AGENT, "withdrawn").await;
    rig.up(AGENT).await;
    let gate = within(kind, rig.lifecycle.runtime().admit_transition())
        .await
        .unwrap()
        .unwrap();
    end(&rig.held, Ending::Cancel).await;
    let waiting = rig.queued(NEXT, OTHER, "waiting").await;

    let completion = within(kind, job.wait()).await.unwrap();
    let Err(Error::RenewalReap { cleanup, .. }) = completion.as_ref() else {
        panic!("{kind}: {completion:?}");
    };
    let unresolved = ReapUnresolved::of(cleanup).expect("definitive reap is still pending");
    drop(gate);
    let refused = within(kind, waiting.wait()).await.unwrap();
    assert!(
        matches!(refused.as_ref(), Ok(Outcome::Blocked(Blocked::Recovery))),
        "{kind}: {refused:?}"
    );

    latch.release();
    assert!(matches!(
        unresolved.completion().wait_within(WAIT).await,
        Proof::Reaped(_)
    ));
    within(kind, rig.lifecycle.runtime().shutdown()).await;
    assert!(rig.work.is_idle(), "{kind}");
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queued_claim_runs_after_a_failed_start_that_left_no_child() {
    for kind in ["file", "sqlite"] {
        queued_behind_a_failed_start(kind).await;
    }
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn a_queued_claim_is_refused_beside_an_unproven_withdrawn_child() {
    for kind in ["file", "sqlite"] {
        queued_behind_an_unproven_withdrawn_child(kind).await;
    }
}

#[test]
fn only_a_child_that_may_still_run_keeps_waiting_claims_held() {
    let reap = || {
        Err(Error::Reap {
            primary: None,
            cleanup: orch_core::Error::other("synthetic unreaped criterion"),
        })
    };
    let store = || Err(Error::Store(StoreError::StaleEpoch));
    let fatal = Some(WorkerFailure::Fatal);
    assert!(keeps_claims_held(fatal, true, &store()));
    assert!(keeps_claims_held(fatal, false, &reap()));
    assert!(!keeps_claims_held(fatal, false, &store()));
    assert!(!keeps_claims_held(
        Some(WorkerFailure::CustodyOnly),
        true,
        &reap()
    ));
    assert!(!keeps_claims_held(None, true, &Ok(Outcome::Cancelled)));
}

/// A worker that unwinds proved nothing about its child: once it is joined, a
/// claim already waiting for the gate is refused too.
#[tokio::test]
async fn a_queued_claim_is_refused_after_a_lost_worker() {
    let rig = entries("sqlite", None, Duration::from_secs(20)).await;
    unfillable(&rig).await;
    std::fs::write(rig.root.path().join("release"), []).unwrap();
    let gate = within("gate", rig.lifecycle.admit_claim())
        .await
        .unwrap()
        .unwrap();
    let lost = rig.queued(TASK, AGENT, "lost").await;
    let control = rig.lifecycle.runtime().cancels.lock().unwrap()[TASK].clone();
    *control.seams.worker_outcome.lock().unwrap() =
        Some(Box::new(|_| panic!("synthetic worker loss")));
    let mut between = std::pin::pin!(rig.lifecycle.admit_claim());
    assert!(futures::poll!(between.as_mut()).is_pending());
    let waiting = rig.queued(NEXT, OTHER, "waiting").await;
    drop(gate);

    assert!(matches!(
        within("lost", lost.wait()).await,
        Err(Error::WorkerLost)
    ));
    // The next dispatch joins the lost worker.
    assert!(matches!(
        rig.dispatch(THIRD, IDLE, "joining").await,
        Err(Error::Stopped)
    ));
    assert!(matches!(
        within("between", between).await,
        Err(Error::Stopped)
    ));
    let refused = within("waiting", waiting.wait()).await.unwrap();
    assert!(
        matches!(refused.as_ref(), Ok(Outcome::Blocked(Blocked::Recovery))),
        "{refused:?}"
    );
    within("shutdown", rig.lifecycle.runtime().shutdown()).await;
}

#[derive(Clone, Copy, Debug)]
enum Handoff {
    Aborted,
    AckGraceExpired,
}

async fn claim_during_custody_handoff(kind: &str, handoff: Handoff) {
    let mut observations = Vec::new();
    for local in [true, false] {
        let context = format!("{kind} {handoff:?}, local={local}");
        let fatal = matches!(handoff, Handoff::AckGraceExpired);
        let rig = entries_with_mail(kind, None, Duration::from_secs(2), fatal).await;
        let runtime = rig.lifecycle.runtime();
        let latch = rig.manager.reap_faults().arm_publication_latch();
        let _release = latch.release_on_drop();

        let (proof_tx, proof_rx) = oneshot::channel();
        let (ack_tx, ack_rx) = oneshot::channel();
        let (resume_ack, ack_wait) = oneshot::channel();
        let probe = runtime.bound_test.as_ref().unwrap();
        probe.controls.lock().unwrap().insert(
            TASK.into(),
            Box::new(move |control| {
                *control.seams.original_proof.lock().unwrap() = Some(proof_tx);
                *control.seams.before_acknowledgement.lock().unwrap() = Some((ack_tx, ack_wait));
            }),
        );
        let (job, control) = rig.running(TASK, AGENT, "handoff").await;
        let (_, proof) = within(&context, proof_rx).await.unwrap();
        let proof = proof.unwrap();
        within(&context, ack_rx).await.unwrap();
        rig.up(AGENT).await;
        let gate = within(&context, runtime.admit_transition())
            .await
            .unwrap()
            .unwrap();
        end(&rig.held, Ending::Cancel).await;

        let (scanning, scan) = barrier(&runtime.continuations.before_claim_custody);
        let mut outbound = std::pin::pin!(rig.lifecycle.admit_task_claim(NEXT));
        let queued = if local {
            Some(rig.queued(NEXT, IDLE, "contending").await)
        } else {
            assert!(futures::poll!(outbound.as_mut()).is_pending());
            None
        };
        drop(gate);
        // Both paths pass their initial hold check before the handoff.
        let mut scanning = std::pin::pin!(scanning);
        if local {
            within(&context, scanning.as_mut()).await.unwrap();
        } else {
            within(&context, async {
                tokio::select! {
                    reached = scanning.as_mut() => reached.unwrap(),
                    result = outbound.as_mut() => panic!("{context}: early admission {result:?}"),
                }
            })
            .await;
        }
        assert!(!runtime.continuations.claims_held(), "{context}");
        assert!(control.supervision().is_some(), "{context}");

        let mut resume_outcome = None;
        if fatal {
            // Keep the worker after execute has returned, before the wrapper
            // can publish its fatal result. The ack has mail and no grace.
            let (returned, resume) = barrier(&control.seams.before_worker_outcome);
            resume_outcome = Some(resume);
            *control.seams.grace_left.lock().unwrap() = Some(Duration::ZERO);
            resume_ack.send(()).unwrap();
            within(&context, returned).await.unwrap();
        } else {
            let worker = job.worker.as_ref().unwrap();
            worker.abort();
            within(&context, async {
                while !worker.is_finished() {
                    tokio::task::yield_now().await;
                }
            })
            .await;
        }
        // No dispatch, join or drain has processed the worker's result.
        assert!(!runtime.admission_failed(), "{context}");
        assert!(control.supervision().is_none(), "{context}");
        assert_eq!(proof.state(), Proof::Pending, "{context}");
        scan.send(()).unwrap();

        let (refused, observed) = if let Some(queued) = queued {
            let result = within(&context, queued.wait()).await.unwrap();
            (
                matches!(result.as_ref(), Ok(Outcome::Blocked(Blocked::Recovery))),
                format!("{result:?}"),
            )
        } else {
            let result = within(&context, outbound).await;
            (
                matches!(result, Ok(Err(Blocked::Recovery))),
                format!("{result:?}"),
            )
        };

        if let Some(resume) = resume_outcome {
            resume.send(()).unwrap();
            let result = within(&context, job.wait()).await.unwrap();
            assert!(
                matches!(result.as_ref(), Err(Error::RenewalReap { cleanup, .. })
                    if ReapUnresolved::of(cleanup).is_some()),
                "{context}: {result:?}"
            );
        } else {
            assert!(matches!(
                within(&context, job.wait()).await,
                Err(Error::WorkerLost)
            ));
        }
        latch.release();
        assert!(
            matches!(proof.wait_within(WAIT).await, Proof::Reaped(_)),
            "{context}"
        );
        within(&context, runtime.shutdown()).await;
        assert!(rig.work.is_idle(), "{context}");
        observations.push((context, refused, observed, rig.status(NEXT).await));
    }
    assert!(
        observations
            .iter()
            .all(|(_, refused, _, status)| *refused && *status == TaskStatus::Todo),
        "{observations:?}"
    );
}

held_on_both_stores! {
    an_aborted_worker_keeps_withdrawn_custody_visible_before_join:
        claim_during_custody_handoff(Handoff::Aborted);
    an_expired_mail_ack_keeps_withdrawn_custody_visible_before_result:
        claim_during_custody_handoff(Handoff::AckGraceExpired);
}

mod before_publication;
