use super::*;
use crate::container::diagnostic_fixture::Fixture;
use crate::container::finish_spool::port as spool_port;
use crate::container::held_launch::tests::{factory_for, real};
use orch_core::store::events::SequencedEvent;
use orch_core::store::{
    CommitEvidence, Lane, ReadSnapshot, StorageExt, WriteWork,
    leases::{ClaimOutcome, NewLease},
};
use orch_core::test_support::{FakeSkillLoader, FixedClock, SeqIdGenerator};
use orch_infra::{
    process::{gate::SpawnWork, held::LinuxHeldProcessManager},
    sqlite::{SqliteStorage, StorageOptions, WriteOutcome, test_support::OfflineDatabase},
    storage::v2::FileStorage,
};
use std::sync::atomic::{AtomicUsize, Ordering};

pub(super) type HeldFixtureProcess = LinuxHeldProcessManager;

/// The gated process manager, for a fixture in a file that may not name the
/// concrete crate (ENGINE_INFRA_SITES).
pub(in crate::orchestrator::lifecycle_v2) fn gated_processes()
-> std::sync::Arc<dyn orch_core::process::ProcessManager> {
    std::sync::Arc::new(orch_infra::process::SystemProcessManager)
}

/// An opened but sealed launch factory for tests that only exercise claims
/// and finish replay. The current test binary is never executed as an image.
async fn cascade_dependencies(f: &Fixture, root: &std::path::Path) -> Dependencies {
    use orch_core::test_support::{FakeProcessManager, process::FakeHeldProcessManager};

    let work = Arc::new(SpawnWork::default());
    work.seal();
    let manager = Arc::new(
        LinuxHeldProcessManager::new(&std::env::current_exe().unwrap(), None, work, 1).unwrap(),
    );
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root).await;
    Dependencies {
        normal: None,
        inbound: None,
        storage: f.storage.clone(),
        caller: caller(),
        scratch: f.scratch.clone(),
        process: Arc::new(FakeHeldProcessManager::new()),
        factory: Arc::new(factory_for(Arc::new(FakeProcessManager::new()), manager, 1)),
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
async fn explicit_exhaustion_settles_once_without_reaching_launch() {
    use orch_core::store::{
        attention::{
            Attention, AttentionFacts, AttentionFilter, DeadlineGate, DiagnosticClass,
            RetryDeletionRoute, RetryOperation,
        },
        intents::Intent,
        retries::Retry,
    };
    use orch_core::test_support::process::FakeHeldProcessManager;
    use orch_domain::OrchestratorEvent;

    const TASK: &str = "tsk_ex00001";
    const AGENT: &str = "agt_ex00001";
    const RUN: &str = "run_0000001";
    const KEY: &str = "synthetic-exhaustion-v1";

    #[derive(Debug, PartialEq)]
    struct State {
        task: Record,
        agent: Record,
        retry: Option<Retry>,
        reports: Vec<Attention>,
        runs: Vec<Record>,
        leases: Vec<Lease>,
        intents: Vec<Intent>,
        events: Vec<SequencedEvent>,
    }

    async fn state(storage: &dyn Storage) -> State {
        let view = storage.read(caller()).await.expect("fresh snapshot");
        State {
            task: view
                .get(EntityKind::Task, TASK)
                .await
                .expect("read task")
                .expect("task"),
            agent: view
                .get(EntityKind::Agent, AGENT)
                .await
                .expect("read agent")
                .expect("agent"),
            retry: view.read_retry(TASK).await.expect("read retry"),
            reports: view
                .read_attention_page(AttentionFilter::All, None, 16)
                .await
                .expect("read exhaustion reports")
                .items,
            runs: rows(
                view.as_ref(),
                Filter::Runs {
                    task: None,
                    agent: None,
                    finished_since: None,
                },
            )
            .await
            .expect("read runs"),
            leases: view.read_leases().await.expect("read leases"),
            intents: view
                .read_pending_intents(0, 16)
                .await
                .expect("read intents"),
            events: view.read_events(RUN, 0, 16).await.expect("read run events"),
        }
    }

    for (kind, diagnostic) in [
        ("memory", DiagnosticClass::UnverifiedBudget),
        ("file", DiagnosticClass::UnverifiedExternal),
        ("sqlite", DiagnosticClass::UnverifiedExternal),
    ] {
        let fixture = Fixture::new(kind).await;
        fixture
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                let mut task = orch_core::test_support::make_task();
                task.id = TASK.into();
                task.status = TaskStatus::Retrying;
                task.assignee = None;
                task.attempts = 3;
                task.max_attempts = 3;
                unit.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = AGENT.into();
                unit.create(Entity::Agent(Box::new(agent)))?;
                unit.put_retry(&Retry {
                    task: TASK.into(),
                    attempt: 99,
                    due_at: 10_000,
                    error: "x".repeat(65_537),
                })
            })
            .await
            .expect("seed the exhausted task and future retry");
        let mut deps = cascade_dependencies(&fixture, fixture.root.path()).await;
        let process = Arc::new(FakeHeldProcessManager::new());
        deps.process = process.clone();
        deps.clock = Arc::new(FixedClock::at(1_000));
        let mut announced = deps.events.subscribe();
        let spool = crate::orchestrator::lifecycle_v2::finish::disposal_test_spool(&fixture).await;
        let runtime = Runtime::new(deps, spool, "synthetic-lineage".into()).expect("test runtime");
        let before = state(fixture.storage.as_ref()).await;
        assert!(
            matches!(&before.retry, Some(retry) if retry.attempt == 99 && retry.due_at == 10_000)
        );
        let request = Dispatch {
            task: TASK.into(),
            agent: AGENT.into(),
            key: KEY.into(),
            explicit: true,
        };
        let body = request_hash(&request).expect("hash the start body");
        let mut committed = None;

        for (cancelled, explicit) in [(true, true), (false, true), (false, false)] {
            let control = Arc::new(Control::new());
            if cancelled {
                control.cancellation().cancel();
            }
            // The coordinator consumes this override immediately before it
            // invokes Factory::start, even if the sealed factory refuses.
            *control.seams.ordinary_factory.lock().expect("factory seam") =
                Some(runtime.deps.factory.clone());
            let hold_calls = Arc::new(AtomicUsize::new(0));
            let observed_holds = hold_calls.clone();
            *control.seams.start_before_hold.lock().expect("hold seam") =
                Some(Box::new(move || {
                    observed_holds.fetch_add(1, Ordering::SeqCst);
                }));
            let outcome = tokio::time::timeout(
                HANG_GUARD,
                execute(
                    runtime.deps.clone(),
                    runtime.finish.clone(),
                    runtime.serial.clone(),
                    Dispatch {
                        explicit,
                        ..request.clone()
                    },
                    if explicit {
                        Origin::Owner
                    } else {
                        Origin::Automatic
                    },
                    control.clone(),
                    None,
                    runtime.continuations.clone(),
                    &mut None,
                ),
            )
            .await
            .expect("coordinator answered before the deadline");
            assert_eq!(
                usize::from(
                    control
                        .seams
                        .ordinary_factory
                        .lock()
                        .expect("factory seam")
                        .is_none()
                ),
                0,
                "{kind}: Factory::start calls"
            );
            assert_eq!(hold_calls.load(Ordering::SeqCst), 0, "{kind}: hold calls");
            assert_eq!(
                process.counts(),
                (0, 0, 0, 0),
                "{kind}: fake process activity"
            );
            let after = state(fixture.storage.as_ref()).await;
            let events = announced.try_drain();
            assert_eq!(
                start::replay_start(
                    fixture.storage.as_ref(),
                    caller(),
                    KEY.into(),
                    body.clone(),
                    1_000,
                )
                .await
                .expect("read the explicit request receipt"),
                None,
                "{kind}"
            );
            if cancelled {
                assert!(
                    matches!(outcome, Ok(Outcome::Cancelled)),
                    "{kind}: {outcome:?}"
                );
                assert_eq!(after, before, "{kind}: cancelled request made no writes");
                assert!(
                    events.is_empty(),
                    "{kind}: cancelled request published nothing"
                );
                continue;
            }
            assert_eq!(
                after.task.revision.get(),
                before.task.revision.get() + 1,
                "{kind}"
            );
            assert!(
                matches!(&after.task.entity, Entity::Task(task)
                if task.status == TaskStatus::Failed && task.attempts == 3),
                "{kind}"
            );
            assert_eq!(after.agent, before.agent, "{kind}");
            assert_eq!(after.retry, None, "{kind}");
            assert_eq!(after.runs, before.runs, "{kind}");
            assert_eq!(after.leases, before.leases, "{kind}");
            assert_eq!(after.intents, before.intents, "{kind}");
            assert_eq!(after.events, before.events, "{kind}");
            assert!(
                matches!(after.reports.as_slice(), [report]
                    if report.opened_at == 1_000 && matches!(&report.facts, AttentionFacts::RetryDiagnosticDeleted {
                        task, route: RetryDeletionRoute::ExhaustionRoot, due_at: 10_000,
                        gate: DeadlineGate::NotApplicable, class,
                        operation: RetryOperation::Exhaustion {
                            root, root_revision, position: 1, count: 1,
                        }, ..
                    } if task == TASK && root == TASK && *class == diagnostic
                        && *root_revision == before.task.revision.get())),
                "{kind}: exactly one durable exhaustion report"
            );
            if explicit {
                assert!(
                    matches!(outcome, Ok(Outcome::Exhausted(1))),
                    "{kind}: {outcome:?}"
                );
                assert!(
                    matches!(events.as_slice(), [event] if matches!(event.as_ref(),
                    OrchestratorEvent::TaskStatusChanged {
                        task_id, from: TaskStatus::Retrying, to: TaskStatus::Failed,
                    } if task_id == TASK)),
                    "{kind}: one terminal notification"
                );
                committed = Some(after);
            } else {
                // Automatic scheduling cannot restart a Failed task. A fresh
                // explicit rerun can and is covered by V1.3 at the start seam.
                assert!(
                    matches!(outcome, Ok(Outcome::Blocked(Blocked::Unavailable))),
                    "{kind}: {outcome:?}"
                );
                assert!(events.is_empty(), "{kind}: repeat published nothing");
                assert_eq!(Some(after), committed, "{kind}: repeat made no writes");
            }
        }
        runtime.shutdown().await;
        if let Some(sql) = fixture.sqlite {
            sql.close().await.expect("close the synthetic SQLite store");
        }
    }
}

#[cfg(target_os = "linux")]
struct ImportedR39 {
    source: std::path::PathBuf,
    destination: std::path::PathBuf,
    caller: Caller,
}

#[cfg(target_os = "linux")]
impl ImportedR39 {
    fn verified(root: &std::path::Path) -> (Self, SqliteStorage) {
        use orch_infra::{
            data_dir::paths,
            import::{completion::verify_completion, memory::Budget},
        };

        let source = root.join("source");
        let destination = root.join("database");
        let project = paths::default_name(&source).unwrap();
        assert_eq!(
            std::fs::read_to_string(source.join(".orch-project")).unwrap(),
            format!("{project}\n")
        );
        assert_eq!(
            paths::read_project_record(&root.join("catalogue"), &project).unwrap(),
            destination
        );
        let fixture = Self {
            source,
            destination,
            caller: Caller {
                project,
                principal: Principal::Owner {
                    identity: "synthetic-owner".into(),
                },
            },
        };
        let data = fixture.acquire();
        let verified = verify_completion(
            &fixture.destination,
            &fixture.caller.project,
            &Budget::new(Default::default()),
        )
        .unwrap();
        assert_eq!(
            verified.completion.unwrap().0.project_id,
            fixture.caller.project
        );
        let storage = SqliteStorage::open(data, StorageOptions::default()).unwrap();
        (fixture, storage)
    }

    fn acquire(&self) -> Arc<orch_infra::data_dir::DataDir> {
        use orch_infra::data_dir::{DataDir, Holder, LockKind};

        Arc::new(
            DataDir::acquire(
                &self.destination,
                &Holder {
                    kind: LockKind::Daemon,
                    pid: std::process::id(),
                    started_at: "synthetic".into(),
                    binary_version: "test".into(),
                    executable: "/synthetic/orch".into(),
                },
            )
            .expect("acquire the imported directory under a fresh lock"),
        )
    }

    async fn start(&self, probe: Arc<BoundProbe>) -> crate::container::assembly::Inactive {
        let root = self.source.parent().unwrap();
        let environment = orch_infra::process::EnvSnapshot {
            base: vec![
                ("HOME".into(), root.join("home").into()),
                (
                    "PATH".into(),
                    std::env::join_paths([root.to_owned(), "/usr/bin".into()]).unwrap(),
                ),
                ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
                ("R39_CTL".into(), root.join("control").into()),
            ],
            forced: Vec::new(),
        };
        BOUND_TEST
            .scope(
                probe,
                crate::container::assembly::build_with_seam(
                    self.source.clone(),
                    self.acquire(),
                    self.caller.clone(),
                    crate::container::held_image::shared(),
                    environment,
                    crate::container::EngineSeams {
                        global_config_path: Some(root.join("global.yml")),
                        claude_prompt_directory: Some(root.join("claude-prompts")),
                        ..Default::default()
                    },
                    Default::default(),
                    Default::default(),
                ),
            )
            .await
            .unwrap()
    }
}

mod cascade_events;
pub(super) mod disposal;
mod done_removal;
mod elapsed_stop;
mod event_numbering;
mod grace_waits;
mod interrupted_usage;
mod normal_finish_usage;
mod preparing_overload;
mod prespawn_usage;
mod publication_retry;
mod read_overload;
mod refusal_receipts;
mod regressions;
pub(crate) use regressions::held_durable_eof;
mod renewal_overload;
mod supervision_grace;
mod withdrawn;

pub(super) use regressions::OriginalProof;
use regressions::{BlobHash, BoundFixture, Proof, SettleStage, finish_file_name};

/// A fixture's files under a storage instance opened anew.
struct Reopened {
    storage: Arc<dyn Storage>,
    sqlite: Option<SqliteStorage>,
    /// Outlives storage readback and the SQLite worker join.
    _root: tempfile::TempDir,
}

/// Open the fixture's files again, after every handle it held is gone. The
/// SQLite data directory is locked again, so a handle that outlived shutdown
/// fails here.
fn reopen_fixture(kind: &str, f: Fixture) -> std::result::Result<Reopened, String> {
    let Fixture {
        root,
        scratch,
        storage,
        sqlite,
        ..
    } = f;
    drop((scratch, storage, sqlite));
    if kind == "file" {
        return Ok(Reopened {
            storage: Arc::new(FileStorage::new(root.path().join("file"))),
            sqlite: None,
            _root: root,
        });
    }
    let data = orch_infra::data_dir::DataDir::acquire(
        &root.path().join("data"),
        &orch_infra::data_dir::Holder {
            kind: orch_infra::data_dir::LockKind::Daemon,
            pid: std::process::id(),
            started_at: "synthetic".into(),
            binary_version: "test".into(),
            executable: "/synthetic".into(),
        },
    )
    .map_err(|_| "the data directory is still held".to_owned())?;
    let sql = SqliteStorage::open(Arc::new(data), StorageOptions::default())
        .map_err(|_| "reopen SQLite failed".to_owned())?;
    Ok(Reopened {
        storage: Arc::new(sql.clone()),
        sqlite: Some(sql),
        _root: root,
    })
}

const BARRIER_HANG_GUARD: Duration = Duration::from_secs(60);

/// Retry only scenes whose test barrier was refused before entering the writer.
pub(super) async fn retry_barrier_scene<T>(mut scene: impl AsyncFnMut() -> Option<T>) -> T {
    let deadline = Instant::now() + BARRIER_HANG_GUARD;
    tokio::time::timeout(BARRIER_HANG_GUARD, async {
        loop {
            if let Some(seen) = scene().await {
                return seen;
            }
            // The renewal scenes pause Tokio time while the writer is held.
            assert!(
                Instant::now() < deadline,
                "writer barriers kept being refused"
            );
            tokio::task::yield_now().await;
        }
    })
    .await
    .expect("writer barriers enter within the test hang guard")
}

/// Call only after the entry sender was dropped without signalling. A refusal
/// alone cannot establish that a callback never ran.
fn expect_barrier_refusal(receipt: orch_core::store::Result<()>) {
    assert!(
        matches!(
            &receipt,
            Err(StoreError::Backend(orch_core::Error::Domain(
                orch_domain::DomainError::Other(message)
            ))) if message == "overloaded"
        ),
        "writer barrier never entered: {receipt:?}"
    );
}

/// Wait without polling the competing test futures. A disconnected entry
/// channel is retryable only when the barrier confirms overload.
pub(super) async fn entered_writer(
    entered: std::sync::mpsc::Receiver<()>,
    initial: std::task::Poll<orch_core::store::Result<()>>,
    barrier: impl Future<Output = orch_core::store::Result<()>>,
    guard: Duration,
) -> bool {
    use std::{sync::mpsc, task::Poll};

    let receipt = match entered.recv_timeout(guard) {
        Ok(()) => {
            assert!(initial.is_pending(), "the queued barrier already completed");
            return true;
        }
        Err(mpsc::RecvTimeoutError::Disconnected) => match initial {
            Poll::Ready(receipt) => receipt,
            Poll::Pending => barrier.await,
        },
        Err(error) => panic!("the writer did not enter the queued barrier: {error}"),
    };
    expect_barrier_refusal(receipt);
    false
}

/// Hold the writer before any competing test submits work.
pub(super) async fn hold_writer(
    storage: Arc<dyn Storage>,
    caller: Caller,
) -> (
    std::sync::mpsc::Sender<()>,
    tokio::task::JoinHandle<orch_core::store::Result<()>>,
) {
    retry_barrier_scene(async || {
        let (entered, waiting) = tokio::sync::oneshot::channel();
        let (open, release) = std::sync::mpsc::channel();
        let storage = storage.clone();
        let caller = caller.clone();
        let holder = tokio::spawn(async move {
            storage
                .transaction(caller, Lane::Entities, move |_| {
                    entered.send(()).expect("test waits for writer");
                    release
                        .recv_timeout(BARRIER_HANG_GUARD)
                        .expect("release held writer");
                    Ok(())
                })
                .await
        });
        if waiting.await.is_err() {
            expect_barrier_refusal(holder.await.expect("join refused writer barrier"));
            return None;
        }
        Some((open, holder))
    })
    .await
}

struct ObservedFinishSpool {
    inner: Arc<dyn FinishSpool>,
    submissions: AtomicUsize,
}

#[async_trait::async_trait]
impl FinishSpool for ObservedFinishSpool {
    async fn persist(&self, finish: FinishRecord) -> spool_port::Result<()> {
        self.submissions.fetch_add(1, Ordering::SeqCst);
        self.inner.persist(finish).await
    }

    async fn select(&self) -> spool_port::Result<spool_port::Selection> {
        self.inner.select().await
    }

    async fn traverse(
        &self,
        cursor: &spool_port::FinishTraversal,
    ) -> spool_port::Result<spool_port::TraversalStep> {
        self.inner.traverse(cursor).await
    }

    async fn select_exact(
        &self,
        finish: FinishRecord,
    ) -> spool_port::Result<Option<Arc<dyn spool_port::SelectedFinish>>> {
        self.inner.select_exact(finish).await
    }
}

/// A restart authority over a store of the named kind with a steady elapsed
/// reading, for a bound startup that must not depend on the host clock. The
/// file kind gets its own native store under a held data directory, because the
/// authority needs the concrete store. The concrete store types are named here,
/// which `ENGINE_INFRA_SITES` allows, and nowhere in `disposal`.
pub(in crate::orchestrator::lifecycle_v2) struct SteadyAuthority {
    pub authority: Arc<crate::container::restart_authority::Authority>,
    pub storage: Arc<dyn Storage>,
    _hold: Option<(tempfile::TempDir, Arc<orch_infra::data_dir::DataDir>)>,
}

impl SteadyAuthority {
    /// The file kind's native store, opened anew once every other handle to it
    /// is gone. The data directory stays held for as long as the result is
    /// read.
    fn reopen_file(self) -> Reopened {
        let Self {
            authority,
            storage,
            _hold,
        } = self;
        drop((authority, storage));
        let (root, data) = _hold.expect("only the file kind holds its own directory");
        Reopened {
            storage: Arc::new(orch_infra::storage::v2::FileStorage::native(&data).unwrap()),
            sqlite: None,
            _root: root,
        }
    }
}

pub(in crate::orchestrator::lifecycle_v2) async fn steady_authority(
    f: &Fixture,
    kind: &str,
) -> SteadyAuthority {
    steady_authority_with_stop(f, kind, Arc::new(AtomicBool::new(false))).await
}

async fn steady_authority_with_stop(
    f: &Fixture,
    kind: &str,
    stop: Arc<AtomicBool>,
) -> SteadyAuthority {
    use crate::container::restart_authority::Authority;
    use orch_core::clock::{ElapsedOrigin, ElapsedSample};

    #[derive(Debug)]
    struct Steady(Arc<AtomicBool>);
    impl orch_infra::clock::ElapsedSource for Steady {
        fn read(&mut self, session: &str) -> std::io::Result<ElapsedSample> {
            if self.0.load(Ordering::Acquire) {
                return Err(std::io::Error::other("synthetic elapsed source stopped"));
            }
            Ok(ElapsedSample {
                origin: ElapsedOrigin {
                    boot_id: "00000000-0000-4000-8000-000000000001".into(),
                    session: session.to_owned(),
                },
                millis: 1_000,
            })
        }
    }

    if kind == "sqlite" {
        let sqlite = f.sqlite.as_ref().unwrap();
        let authority = Authority::begin_with_source(
            Arc::new(sqlite.clone()),
            caller(),
            Box::new(Steady(stop)),
        )
        .await
        .unwrap();
        return SteadyAuthority {
            authority: Arc::new(authority),
            storage: f.storage.clone(),
            _hold: None,
        };
    }
    let dir = tempfile::tempdir().unwrap();
    let data = Arc::new(
        orch_infra::data_dir::DataDir::acquire(
            &dir.path().join("data"),
            &orch_infra::data_dir::Holder {
                kind: orch_infra::data_dir::LockKind::Daemon,
                pid: std::process::id(),
                started_at: "synthetic".into(),
                binary_version: "test".into(),
                executable: "/synthetic".into(),
            },
        )
        .unwrap(),
    );
    let file = Arc::new(orch_infra::storage::v2::FileStorage::native(&data).unwrap());
    let authority = Authority::begin_file(file.clone(), caller(), Some(Box::new(Steady(stop))))
        .await
        .unwrap();
    SteadyAuthority {
        authority: Arc::new(authority),
        storage: file,
        _hold: Some((dir, data)),
    }
}

#[test]
fn criterion_launch_custody_preserves_failure_type_without_overriding_fatal_primaries() {
    let record = LaunchRecord::new();
    let cleanup = start::unconfirmed_launch_after(
        record.clone(),
        orch_core::Error::Domain(orch_domain::DomainError::Workspace {
            message: "synthetic workspace refusal".into(),
            hint: None,
        }),
    );
    assert_eq!(
        start::retained_launch(&cleanup).unwrap().state(),
        record.state()
    );
    assert!(matches!(
        start::retained_launch_cause(&cleanup),
        Some(orch_core::Error::Domain(orch_domain::DomainError::Workspace { message, hint: None }))
            if message == "synthetic workspace refusal"
    ));
    let unresolved = Error::Reap {
        primary: Some("criterion hold: synthetic workspace refusal".into()),
        cleanup,
    };
    assert!(matches!(
        classify_worker_failure(&unresolved, false),
        WorkerFailure::CustodyOnly
    ));
    let failure = Error::Completion {
        primary: Box::new(Error::Store(StoreError::StaleEpoch)),
        finish: Disposition::Committed,
        cleanup: Some(Box::new(unresolved)),
    };
    assert!(matches!(
        classify_worker_failure(&failure, false),
        WorkerFailure::Fatal
    ));
}

#[test]
fn live_collector_tail_preserves_sequences_and_bounds_event_count() {
    let mut live = LiveEvents::default();
    for seq in 1..=300 {
        live.push(
            seq,
            &orch_domain::RunEvent {
                timestamp: "2026-12-09T00:00:00Z".into(),
                event_type: orch_domain::RunEventType::AgentOutput,
                data: serde_json::json!({"text": format!("line {seq}")}),
            },
        );
    }
    let rows = live.snapshot();
    assert_eq!(rows.len(), 256);
    assert_eq!(
        rows.iter().map(|row| row.seq).collect::<Vec<_>>(),
        (45..=300).collect::<Vec<_>>()
    );
    assert_eq!(rows[0].event.data, serde_json::json!({"text": "line 45"}));
    assert!(live.bytes <= 1024 * 1024);
}

#[test]
fn live_collector_tail_bounds_bytes_and_marks_an_oversized_event_at_its_sequence() {
    let mut live = LiveEvents::default();
    let mut event = orch_domain::RunEvent {
        timestamp: "2026-12-09T00:00:00Z".into(),
        event_type: orch_domain::RunEventType::Done,
        data: serde_json::json!({"result": "x".repeat(400_000)}),
    };
    for seq in 1..=3 {
        live.push(seq, &event);
    }
    assert_eq!(
        live.snapshot()
            .iter()
            .map(|row| row.seq)
            .collect::<Vec<_>>(),
        vec![2, 3]
    );
    assert!(live.bytes <= 1024 * 1024);
    event.data = serde_json::json!({"result": "x".repeat(3 * 1024 * 1024)});
    live.push(4, &event);
    let rows = live.snapshot();
    let marker = rows.last().unwrap();
    assert_eq!(marker.seq, 4);
    assert_eq!(marker.event.event_type, orch_domain::RunEventType::Done);
    assert_eq!(marker.event.data["truncated"], true);
    assert!(serde_json::to_vec(&marker.event).unwrap().len() <= 256);
    assert!(live.bytes <= 1024 * 1024);
}

#[test]
fn a_spent_finish_budget_keeps_custody_without_failing_admission() {
    let finish = |failure, primary: Option<Error>| Error::Finish {
        failure,
        primary: primary.map(Box::new),
    };
    assert!(matches!(
        classify_worker_failure(&finish(FinishFailure::RetrySpent, None), false),
        WorkerFailure::CustodyOnly
    ));
    // What accompanies the parked finish is still judged on its own, and no
    // other finish failure is excused.
    for error in [
        finish(
            FinishFailure::RetrySpent,
            Some(Error::Store(StoreError::StaleEpoch)),
        ),
        finish(FinishFailure::Storage, None),
    ] {
        assert!(matches!(
            classify_worker_failure(&error, false),
            WorkerFailure::Fatal
        ));
    }
}

#[test]
fn reap_diagnostics_without_same_child_proof_are_fatal() {
    let error = Error::Reap {
        primary: None,
        cleanup: orch_core::Error::other("reap unavailable"),
    };
    assert!(matches!(
        classify_worker_failure(&error, false),
        WorkerFailure::Fatal
    ));
}

/// Feed the supervision mapper each independent cause alongside the real
/// Pending or Lost capability returned by the regular-agent fixture.
fn assert_supervision_reap_precedence(unresolved: &ReapUnresolved) {
    for (origin, stopped_now) in [
        (Some(RenewError::Store(StoreError::StaleEpoch)), true),
        (Some(RenewError::Stopped), false),
        (None, true),
    ] {
        let result = after_reap(Err(unresolved.clone().into()), origin, &None, stopped_now)
            .expect("supervision must retain the failed reap");
        assert!(matches!(
            classify_worker_failure(&result, false),
            WorkerFailure::Fatal
        ));
        let secondary = match &result {
            Error::RenewalReap {
                primary, cleanup, ..
            } => {
                assert!(matches!(primary.as_ref(), StoreError::StaleEpoch));
                cleanup
            }
            Error::ElapsedStopped(stop) => stop.cleanup.as_ref().unwrap(),
            _ => panic!("supervision lost the independent cause: {result:?}"),
        };
        assert_eq!(ReapUnresolved::of(secondary), Some(unresolved));
    }
}

fn assert_start_reap_precedence(observed: &start::ClaimFailure, unresolved: &ReapUnresolved) {
    let failure = |cause| {
        Box::new(start::ClaimFailure {
            claim: observed.claim.clone(),
            phase: observed.phase,
            cause: Box::new(cause),
            cleanup: observed
                .cleanup
                .as_ref()
                .and_then(start::retained_launch)
                .cloned()
                .map(start::unconfirmed_launch),
            delivery_cleanup: Some(unresolved.clone().into()),
            cleanup_outcome: None,
        })
    };
    let stopped = Error::elapsed_stopped_start(failure(StartError::Cancelled));
    let independently_failed = Error::Start(Box::new(StartError::AfterClaim(failure(
        StartError::Store(StoreError::StaleEpoch),
    ))));
    for result in [stopped, independently_failed] {
        assert!(matches!(
            classify_worker_failure(&result, false),
            WorkerFailure::Fatal
        ));
        let start = match &result {
            Error::ElapsedStopped(stop) => stop.start.as_deref().unwrap(),
            Error::Start(start) => start.as_ref(),
            _ => unreachable!(),
        };
        let StartError::AfterClaim(after_claim) = start else {
            panic!("{start:?}")
        };
        assert_eq!(
            after_claim
                .delivery_cleanup
                .as_ref()
                .and_then(ReapUnresolved::of),
            Some(unresolved)
        );
    }
}

struct MetadataFault {
    at: usize,
    cancel: Option<Arc<Control>>,
}
struct PausedReceipt {
    inner: Arc<dyn Storage>,
    writes: AtomicUsize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Notify,
    revoke_at_finish: bool,
    unknown_prepare: bool,
    entities: AtomicUsize,
    before_claim: std::sync::Mutex<Option<&'static str>>,
    metadata_fault: std::sync::Mutex<Option<MetadataFault>>,
    cancel_on_read: std::sync::Mutex<Option<Arc<Control>>>,
}
#[async_trait::async_trait]
impl Storage for PausedReceipt {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        let control = self.cancel_on_read.lock().unwrap().take();
        if let Some(control) = control {
            assert!(control.cancel());
        }
        self.inner.read(caller).await
    }
    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        if lane != Lane::Claims {
            return self.inner.write(caller, lane, work).await;
        }
        let mutate = self.before_claim.lock().unwrap().take();
        if let Some(kind) = mutate {
            self.inner
                .transaction(caller.clone(), Lane::Entities, move |u| {
                    let id = if kind == "goal" {
                        "goal_policy"
                    } else {
                        "tsk_policy_other"
                    };
                    let row = u
                        .get(
                            if kind == "goal" {
                                EntityKind::Goal
                            } else {
                                EntityKind::Task
                            },
                            id,
                        )?
                        .unwrap();
                    let mut entity = row.entity;
                    match &mut entity {
                        Entity::Goal(g) => g.status = orch_domain::GoalStatus::Paused,
                        Entity::Task(t) => {
                            t.status = if kind == "dependency" {
                                TaskStatus::Todo
                            } else {
                                TaskStatus::InProgress
                            }
                        }
                        _ => unreachable!(),
                    }
                    u.update(entity, row.revision)?;
                    Ok(())
                })
                .await?;
        }
        let n = self.writes.fetch_add(1, Ordering::SeqCst);
        self.inner.write(caller, lane, work).await?;
        if n == 0 && self.unknown_prepare {
            return Err(StoreError::Backend(orch_core::Error::other(
                "lost preparing receipt",
            )));
        }
        if n == 1 {
            self.entered.notify_one();
            self.release.notified().await;
        }
        Ok(())
    }
    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        // A daemon-owned Claims write is the Running publication: the second
        // Claims write of a start, whose receipt is paused.
        if lane == Lane::Claims {
            let n = self.writes.fetch_add(1, Ordering::SeqCst);
            self.inner
                .write_daemon_owned(caller, lane, work, evidence)
                .await?;
            if n == 1 {
                self.entered.notify_one();
                self.release.notified().await;
            }
            return Ok(());
        }
        let n = if lane == Lane::Entities {
            self.entities.fetch_add(1, Ordering::SeqCst)
        } else {
            usize::MAX
        };
        let fault = {
            let mut pending = self.metadata_fault.lock().unwrap();
            if pending.as_ref().is_some_and(|fault| fault.at == n) {
                pending.take()
            } else {
                None
            }
        };
        if let Some(fault) = fault {
            if let Some(control) = fault.cancel {
                assert!(control.cancel());
            } else {
                self.inner
                    .transaction(caller.clone(), Lane::Entities, |u| {
                        let row = u.get(EntityKind::Task, "tsk_review01")?.unwrap();
                        let Entity::Task(mut task) = row.entity else {
                            panic!()
                        };
                        task.review_criteria = Some(vec![
                            orch_domain::ReviewCriterion::Lint,
                            orch_domain::ReviewCriterion::TestPass,
                        ]);
                        u.update(Entity::Task(task), row.revision)?;
                        Ok(())
                    })
                    .await?;
            }
        }
        if lane == Lane::Entities && n == 1 && self.revoke_at_finish {
            self.inner
                .transaction(caller.clone(), Lane::Entities, |u| {
                    let row = u.get(EntityKind::Config, "preapproval")?.unwrap();
                    u.update(
                        Entity::Config(orch_core::store::ConfigEntry {
                            key: "preapproval".into(),
                            value: "false".into(),
                        }),
                        row.revision,
                    )?;
                    Ok(())
                })
                .await?;
        }
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}
fn caller() -> Caller {
    Caller {
        project: "p".into(),
        principal: Principal::Owner {
            identity: "daemon".into(),
        },
    }
}

/// Both completion routes resolve fixed argv on the daemon's PATH, even when
/// the same launcher's login profile changes PATH and defines command functions.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn local_and_mirror_criteria_use_direct_daemon_argv() {
    for mirrored in [false, true] {
        assert_direct_criterion_route(mirrored, false).await;
    }
}

#[cfg(target_os = "linux")]
#[tokio::test]
async fn failed_criteria_under_auto_keep_only_the_mirror_worktree() {
    for mirrored in [false, true] {
        assert_direct_criterion_route(mirrored, true).await;
    }
}

#[cfg(target_os = "linux")]
async fn assert_direct_criterion_route(mirrored: bool, auto: bool) {
    use crate::peer_facade::{PeerController, PeerWorker, PeerWorkerAdmission};
    use orch_domain::ReviewCriterion::{Lint, TestPass, Typecheck};
    use std::os::unix::fs::PermissionsExt;

    let f = Fixture::new("sqlite").await;
    let project = BoundFixture::new();
    if auto {
        project.init_git();
    }
    let root = &project.root;
    let [bin, home, login] = ["bin", "home", "home/login-bin"].map(|name| {
        let dir = root.path().join(name);
        std::fs::create_dir_all(&dir).expect("create fixture directory");
        dir
    });
    std::fs::write(
        home.join(".profile"),
        r#"
printf p >> "$HOME/profile-runs"
export PATH="$HOME/login-bin:$PATH"
npm() { printf 'profile npm function\n'; }
"#,
    )
    .expect("write fixture profile");
    for (target, body) in [
        (
            bin.join("bash"),
            r#"exec /bin/bash -c '. "$HOME/.profile"; eval "$1"' -- "$2""#,
        ),
        (
            bin.join("npm"),
            r#"printf 'npm (%s) %s\n' "$#" "$*"
if [ "$1" = test ]; then
    printf 'worker-stderr-marker\n' >&2
    exit 1
fi"#,
        ),
        (
            bin.join("npx"),
            r#"printf 'npx (%s) %s\n' "$#" "$*"
printf 'inherited=%s\n' "${SYNTHETIC_CRITERION_TOKEN:+yes}"
printf 'task=%s agent=%s\n' "$ORCH_TASK_ID" "$ORCH_AGENT_ID"
printf 'inherited-prompt=%s\n' "${ORCHESTRY_TASK_PROMPT:+yes}""#,
        ),
        (login.join("npx"), "printf 'profile decoy npx\\n'"),
    ] {
        std::fs::write(&target, format!("#!/bin/sh\n{body}\n"))
            .expect("write synthetic executable");
        std::fs::set_permissions(target, std::fs::Permissions::from_mode(0o700))
            .expect("make fixture executable");
    }
    let lineage = f
        .storage
        .transaction(caller(), Lane::Entities, move |u| {
            if auto {
                u.create(Entity::Config(orch_core::store::ConfigEntry {
                    key: "preapproval".into(),
                    value: "true".into(),
                }))?;
            }
            let mut task = orch_core::test_support::make_task();
            task.id = "tsk_rt00001".into();
            task.status = TaskStatus::Todo;
            task.assignee = None;
            task.attempts = 0;
            task.review_criteria = Some(vec![TestPass, Lint, Typecheck]);
            if mirrored {
                task.labels = [
                    "remote:controller",
                    "remote-ctl:controller-1",
                    "exec:execution-1",
                ]
                .map(String::from)
                .into();
            }
            task.workspace_mode = Some(if auto {
                orch_domain::WorkspaceMode::Worktree
            } else {
                orch_domain::WorkspaceMode::Shared
            });
            u.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = "agent".into();
            agent.adapter = "shell".into();
            agent.status = orch_domain::AgentStatus::Idle;
            agent.current_task = None;
            if auto {
                agent.config.approval_policy = Some(ApprovalPolicy::Auto);
            }
            agent.config.command = Some(if auto {
                "printf retained > marker\n/usr/bin/git add marker && /usr/bin/git commit -m produced"
            } else {
                "echo produced"
            }.into());
            u.create(Entity::Agent(Box::new(agent)))?;
            let ClaimOutcome::Granted(lease) = u.claim_lease(
                &NewLease {
                    task: "probe".into(),
                    agent: "probe".into(),
                    run: "probe".into(),
                },
                0,
            )?
            else {
                panic!()
            };
            u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            Ok(lease.lineage)
        })
        .await
        .expect("criterion route fixture");
    let daemon_path = bin.to_str().expect("UTF-8 fixture path").to_owned();
    let work = Arc::new(SpawnWork::default());
    let manager = Arc::new(
        LinuxHeldProcessManager::new(
            &crate::container::held_image::shared(),
            Some(orch_infra::process::EnvSnapshot {
                base: vec![
                    ("PATH".into(), daemon_path.into()),
                    ("HOME".into(), home.clone().into()),
                    ("SYNTHETIC_CRITERION_TOKEN".into(), "fixture".into()),
                    ("ORCHESTRY_TASK_PROMPT".into(), "previous prompt".into()),
                ],
                forced: Vec::new(),
            }),
            work.clone(),
            2,
        )
        .expect("criterion route fixture"),
    );
    let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
    let spool = ports.spool.clone();
    let config = orch_domain::default_config();
    let clock = Arc::new(FixedClock::new());
    let ids = Arc::new(SeqIdGenerator::new());
    let events = Arc::new(crate::events::EventBus::new());
    let inbound = Arc::new(crate::peer_facade::inbound::Inbound::new(
        f.storage.clone(),
        caller(),
        ids.clone(),
        clock.clone(),
        config.clone(),
        events.clone(),
    ));
    if mirrored {
        inbound
            .connected(&PeerController {
                instance_id: "controller-1".into(),
                name: "controller".into(),
                admission: PeerWorkerAdmission::default(),
            })
            .await
            .expect("admit synthetic mirror");
    }
    let runtime = Runtime::new(
        Dependencies {
            normal: None,
            inbound: mirrored.then(|| Arc::downgrade(&inbound)),
            storage: f.storage.clone(),
            caller: caller(),
            scratch: f.scratch.clone(),
            process: manager.clone(),
            factory: Arc::new(factory_for(ports.process, manager, 2)),
            workspace: ports.workspace,
            admission: Arc::new(orch_core::process::NoopSpawnAdmission),
            config,
            templates: ports.templates,
            skills: Arc::new(FakeSkillLoader::new()),
            clock,
            ids,
            events,
            drop_completion_workspace: false,
        },
        ports.spool,
        lineage,
    )
    .expect("criterion route fixture");
    let job = runtime
        .dispatch(Dispatch {
            task: "tsk_rt00001".into(),
            agent: "agent".into(),
            key: "synthetic-criterion-path".into(),
            explicit: false,
        })
        .await
        .expect("criterion route fixture");
    drop(job);
    let report = tokio::time::timeout(std::time::Duration::from_secs(30), runtime.drain())
        .await
        .expect("criterion route fixture");
    assert_eq!((report.failed, report.completed), (0, 1), "{report:?}");
    assert!(work.is_idle());

    let view = f
        .storage
        .read(caller())
        .await
        .expect("criterion route fixture");
    let row = view
        .get(EntityKind::Task, "tsk_rt00001")
        .await
        .expect("criterion route fixture")
        .expect("criterion route fixture");
    let Entity::Task(task) = row.entity else {
        panic!("task")
    };
    let expected = if auto && !mirrored {
        TaskStatus::Done
    } else {
        TaskStatus::Review
    };
    assert_eq!(task.status, expected, "mirror={mirrored}, auto={auto}");
    let results = task.review_results.expect("criteria started");
    assert_eq!(results.len(), 3, "mirror={mirrored}, results={results:?}");
    let inherited = if mirrored { "" } else { "yes" };
    assert_eq!(results[0].criterion, Typecheck);
    assert!(results[0].passed);
    assert_eq!(
        results[0].output,
        format!(
            "npx (2) tsc --noEmit\ninherited={inherited}\ntask=tsk_rt00001 agent=agent\ninherited-prompt="
        ),
    );
    assert_eq!(results[1].criterion, Lint);
    assert!(results[1].passed);
    assert_eq!(results[1].output, "npm (2) run lint");
    assert_eq!(results[2].criterion, TestPass);
    assert!(!results[2].passed);
    assert_eq!(
        results[2].output,
        "npm (1) test\n\nworker-stderr-marker\nShell command exited with code 1",
    );
    if auto {
        let worktree = root.path().join(".orchestry/workspaces/tsk_rt00001");
        assert_eq!(worktree.is_dir(), mirrored);
        let marker = if mirrored {
            worktree
        } else {
            root.path().into()
        }
        .join("marker");
        assert_eq!(
            std::fs::read(marker).expect("agent committed its work"),
            b"retained"
        );
        assert!(
            view.read_lease("tsk_rt00001")
                .await
                .expect("read lease")
                .is_none()
        );
        assert!(
            spool
                .select()
                .await
                .expect("read acknowledged spool")
                .selected
                .is_none()
        );
    }
    assert_eq!(
        std::fs::read(home.join("profile-runs")).expect("the agent exercised the profile"),
        b"p",
    );
}

/// 1.0 gives a delegated mirror its own system prompt and the delegated
/// description alone. Each thing a local prompt carries from this project is
/// seeded with its own marker: none reaches the stored or the launched mirror
/// prompt, and the waiting message stays pending until a local task takes it.
#[cfg(target_os = "linux")]
#[tokio::test]
async fn mirror_prompt_is_the_delegated_input_alone_and_delivers_no_message() {
    use crate::peer_facade::{PeerController, PeerWorker, PeerWorkerAdmission};

    const SYSTEM: &str = "You are inbound (role-marker)\n\n## Remote execution\n\
        You are executing a task delegated by `controller`.\n\
        Paths refer to this machine; controller files are not available. If a required input is missing, fail and say so.\n\
        Do not use `orch task add`, `orch goal`, or `orch context` here: they are not visible to the requester.\n\
        To ask the requester, run `orch msg send requester@controller \"…\"`.\n\
        Put your result in your final message.";
    // Each local task's prompt is the control: it must carry these.
    const LOCAL_ONLY: [&str; 5] = [
        "context-marker",
        "mail-marker",
        "goal-marker",
        "feedback-marker",
        "roster-marker",
    ];

    for template in [None, Some("template-marker {{ task.description }}")] {
        let f = Fixture::new("sqlite").await;
        let root = tempfile::tempdir().unwrap();
        std::fs::create_dir(root.path().join(".orchestry")).unwrap();
        let lineage = f
            .storage
            .transaction(caller(), Lane::Entities, |u| {
                for (id, mirrored) in [("tsk_mirror1", true), ("tsk_local01", false)] {
                    let mut task = orch_core::test_support::make_task();
                    task.id = id.into();
                    task.status = TaskStatus::Todo;
                    task.attempts = 0;
                    task.assignee = Some("agent".into());
                    task.description = "delegated-input-marker".into();
                    task.feedback = Some("feedback-marker".into());
                    task.goal_id = Some("goal_marker".into());
                    task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                    if mirrored {
                        task.labels = [
                            "remote:controller",
                            "remote-ctl:controller-1",
                            "exec:execution-1",
                            "remote-from:requester",
                        ]
                        .map(String::from)
                        .into();
                    }
                    u.create(Entity::Task(Box::new(task)))?;
                }
                for (id, name, role) in [
                    ("agent", "inbound", "role-marker"),
                    ("other", "roster-marker", "bystander"),
                ] {
                    let mut agent = orch_core::test_support::make_agent();
                    agent.id = id.into();
                    agent.name = name.into();
                    agent.role = Some(role.into());
                    agent.adapter = "shell".into();
                    agent.status = orch_domain::AgentStatus::Idle;
                    agent.current_task = None;
                    agent.config.skills = Some(vec!["own-skill".into()]);
                    agent.config.command = Some(
                        "printf '%s' \"$ORCHESTRY_TASK_PROMPT\" > \"captured-$ORCH_TASK_ID\""
                            .into(),
                    );
                    u.create(Entity::Agent(Box::new(agent)))?;
                }
                u.create(Entity::Goal(Box::new(orch_domain::Goal {
                    id: "goal_marker".into(),
                    title: "goal-marker".into(),
                    description: "goal detail".into(),
                    status: orch_domain::GoalStatus::Active,
                    assignee: None,
                    created_at: "2025-01-01T00:00:00.000Z".into(),
                    updated_at: None,
                })))?;
                u.create(Entity::Context(orch_core::storage::ContextEntry {
                    key: "shared".into(),
                    value: "context-marker".into(),
                    created_at: "2025-01-01T00:00:00.000Z".into(),
                    updated_at: "2025-01-01T00:00:00.000Z".into(),
                    ttl_ms: None,
                    expires_at: None,
                }))?;
                u.create(Entity::Message(Box::new(orch_domain::Message {
                    id: "msg_marker".into(),
                    channel: orch_domain::MessageChannel::Direct,
                    from_agent_id: "other".into(),
                    to_agent_id: Some("agent".into()),
                    subject: "subject".into(),
                    body: "mail-marker".into(),
                    created_at: "2025-01-01T00:00:00.000Z".into(),
                    expires_at: None,
                    status: orch_domain::MessageStatus::Pending,
                    delivered_at: None,
                    team_id: None,
                    reply_to: None,
                })))?;
                let ClaimOutcome::Granted(lease) = u.claim_lease(
                    &NewLease {
                        task: "probe".into(),
                        agent: "probe".into(),
                        run: "probe".into(),
                    },
                    0,
                )?
                else {
                    panic!()
                };
                u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                Ok(lease.lineage)
            })
            .await
            .unwrap();
        let mut config = orch_domain::default_config();
        if let Some(template) = template {
            config.prompt = Some(orch_domain::PromptConfig {
                template: Some(template.into()),
                ..Default::default()
            });
        }
        let clock = Arc::new(FixedClock::new());
        let ids = Arc::new(SeqIdGenerator::new());
        let events = Arc::new(crate::events::EventBus::new());
        let inbound = Arc::new(crate::peer_facade::inbound::Inbound::new(
            f.storage.clone(),
            caller(),
            ids.clone(),
            clock.clone(),
            config.clone(),
            events.clone(),
        ));
        inbound
            .connected(&PeerController {
                instance_id: "controller-1".into(),
                name: "controller".into(),
                admission: PeerWorkerAdmission::default(),
            })
            .await
            .unwrap();
        let (manager, work, _seal) = real(root.path());
        let ports = crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
        let runtime = Runtime::new(
            Dependencies {
                normal: Some(Arc::new(
                    crate::orchestrator::lifecycle_v2::assembly::TrustedNormalSource {
                        config: Arc::new(orch_core::test_support::FakeConfigStore::new()),
                    },
                )),
                inbound: Some(Arc::downgrade(&inbound)),
                storage: f.storage.clone(),
                caller: caller(),
                scratch: f.scratch.clone(),
                process: manager.clone(),
                factory: Arc::new(factory_for(ports.process, manager, 2)),
                workspace: ports.workspace,
                admission: Arc::new(orch_core::process::NoopSpawnAdmission),
                config,
                templates: ports.templates,
                skills: Arc::new(FakeSkillLoader::with_skills([(
                    "own-skill",
                    "skill-marker",
                )])),
                clock,
                ids,
                events,
                drop_completion_workspace: false,
            },
            ports.spool,
            lineage,
        )
        .unwrap();
        let system = format!(
            "{SYSTEM}\n\n{}",
            orch_core::skills::format_skills_block(&[(
                "own-skill".to_owned(),
                "skill-marker".to_owned()
            )])
        );
        for task in ["tsk_mirror1", "tsk_local01"] {
            let job = runtime
                .dispatch(Dispatch {
                    task: task.into(),
                    agent: "agent".into(),
                    key: format!("synthetic-{task}"),
                    explicit: false,
                })
                .await
                .unwrap();
            let outcome = tokio::time::timeout(std::time::Duration::from_secs(20), job.wait())
                .await
                .unwrap()
                .unwrap();
            assert!(outcome.is_ok(), "{outcome:?}");

            let view = f.storage.read(caller()).await.unwrap();
            let runs = view
                .list(
                    &Filter::Runs {
                        task: Some(task.into()),
                        agent: None,
                        finished_since: None,
                    },
                    &Default::default(),
                )
                .await
                .unwrap();
            let [row] = runs.items.as_slice() else {
                panic!("one run of {task}: {runs:?}")
            };
            let Entity::Run(run) = &row.entity else {
                panic!("run")
            };
            let launched =
                std::fs::read_to_string(root.path().join(format!("captured-{task}"))).unwrap();
            let row = view
                .get(EntityKind::Message, "msg_marker")
                .await
                .unwrap()
                .unwrap();
            let Entity::Message(mail) = row.entity else {
                panic!("message")
            };
            if task == "tsk_mirror1" {
                assert_eq!(run.prompt, "delegated-input-marker");
                assert_eq!(launched, format!("{system}\n\ndelegated-input-marker"));
                for marker in LOCAL_ONLY.into_iter().chain(["template-marker"]) {
                    assert!(!launched.contains(marker), "{marker}: {launched}");
                }
                assert_eq!(mail.status, orch_domain::MessageStatus::Pending);
                assert_eq!(mail.delivered_at, None);
            } else {
                let expected: &[&str] = match template {
                    Some(_) => &["template-marker"],
                    None => &LOCAL_ONLY,
                };
                for marker in expected {
                    assert!(launched.contains(marker), "{marker}: {launched}");
                }
                assert_eq!(mail.status, orch_domain::MessageStatus::Delivered);
            }
        }
        let report = tokio::time::timeout(std::time::Duration::from_secs(30), runtime.drain())
            .await
            .unwrap();
        assert_eq!(report.failed, 0, "{report:?}");
        assert!(work.is_idle());
    }
}

// Each owner test runs the owned runtime and its regressions on one storage adapter.
pub(in crate::orchestrator::lifecycle_v2) async fn native_owned_runtime(kind: &str) {
    for (worktree, approve, revoke, criteria, unknown_prepare) in [
        (false, false, 0, 0, false),
        (true, false, 0, 0, false),
        (true, true, 0, 0, false),
        (true, true, 1, 0, false),
        (true, true, 2, 0, false),
        (true, true, 0, 1, false),
        (true, true, 0, 2, false),
        (false, false, 0, 0, true),
    ] {
        for cancel in [false, true] {
            let f = Fixture::new(kind).await;
            let root = tempfile::tempdir().unwrap();
            std::fs::create_dir(root.path().join(".orchestry")).unwrap();
            if worktree {
                std::fs::write(root.path().join("base"), b"synthetic base").unwrap();
                for args in [
                    vec!["init", "-b", "main"],
                    // The checked merge-back runs with no global, system or
                    // environment identity, so it needs one in the repository.
                    vec!["config", "user.name", "Synthetic"],
                    vec!["config", "user.email", "synthetic@example.invalid"],
                    vec!["add", "base"],
                    vec![
                        "-c",
                        "user.name=Synthetic",
                        "-c",
                        "user.email=synthetic@example.invalid",
                        "commit",
                        "-m",
                        "base",
                    ],
                ] {
                    let output = std::process::Command::new("/usr/bin/git")
                        .args(args)
                        .current_dir(root.path())
                        .env_clear()
                        .env("PATH", "/usr/bin:/bin")
                        .env("HOME", root.path())
                        .env("GIT_CONFIG_GLOBAL", "/dev/null")
                        .env("GIT_CONFIG_NOSYSTEM", "1")
                        .output()
                        .unwrap();
                    assert!(
                        output.status.success(),
                        "{}",
                        String::from_utf8_lossy(&output.stderr)
                    );
                }
            }
            use std::os::unix::fs::PermissionsExt;
            let npm = root.path().join("npm");
            std::fs::write(&npm,b"#!/bin/sh\nprintf c > criteria-marker\n/usr/bin/git add criteria-marker\n/usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m criteria >/dev/null\nprintf criterion-in-task\n").unwrap();
            std::fs::set_permissions(npm, std::fs::Permissions::from_mode(0o700)).unwrap();
            std::fs::create_dir(root.path().join("outside")).unwrap();
            std::fs::write(root.path().join("outside/canary"), b"outside unchanged").unwrap();
            let working = if worktree {
                root.path().join(".orchestry/workspaces/tsk_rt00001")
            } else {
                root.path().to_path_buf()
            };
            let lineage = f
            .storage
            .transaction(caller(), Lane::Entities, move |u| {
                if approve {u.create(Entity::Config(orch_core::store::ConfigEntry{key:"preapproval".into(),value:"true".into()}))?;}
                let mut task = orch_core::test_support::make_task();
                task.id = "tsk_rt00001".into();
                task.status = TaskStatus::Todo;
                task.assignee = None;
                task.attempts = 0;
                if criteria>0 {task.review_criteria=Some(vec![orch_domain::ReviewCriterion::Lint]);}
                task.workspace_mode = Some(if worktree {orch_domain::WorkspaceMode::Worktree}else{orch_domain::WorkspaceMode::Shared});
                u.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = "agent".into();
                agent.adapter = "shell".into();
                agent.config.model = Some(prespawn_usage::REQUESTED.into());
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                agent.config.command = Some(if worktree {"printf x >> marker; /usr/bin/git add marker; /usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m produced >/dev/null; printf actual-output"}else{"printf x >> marker; printf actual-output"}.into());
                u.create(Entity::Agent(Box::new(agent)))?;
                let ClaimOutcome::Granted(lease) = u.claim_lease(
                    &NewLease {
                        task: "probe".into(),
                        agent: "probe".into(),
                        run: "probe".into(),
                    },
                    0,
                )?
                else {
                    panic!()
                };
                u.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
                Ok(lease.lineage)
            })
            .await
            .unwrap();
            let storage = Arc::new(PausedReceipt {
                inner: f.storage.clone(),
                writes: AtomicUsize::new(0),
                entered: tokio::sync::Notify::new(),
                release: tokio::sync::Notify::new(),
                revoke_at_finish: revoke == 2,
                entities: AtomicUsize::new(0),
                unknown_prepare,
                before_claim: std::sync::Mutex::new(None),
                metadata_fault: std::sync::Mutex::new(None),
                cancel_on_read: std::sync::Mutex::new(None),
            });
            let (manager, work, _seal) = real(root.path());
            let ports =
                crate::container::diagnostic_fixture::native_runtime_ports(root.path()).await;
            let factory = Arc::new(factory_for(ports.process, manager.clone(), 2));
            let workspace = ports.workspace;
            let spool = ports.spool;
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
                        workspace,
                        admission: Arc::new(orch_core::process::NoopSpawnAdmission),
                        config: orch_domain::default_config(),
                        templates: ports.templates,
                        skills: Arc::new(FakeSkillLoader::new()),
                        clock: Arc::new(FixedClock::new()),
                        ids: Arc::new(SeqIdGenerator::new()),
                        events: Arc::new(crate::events::EventBus::new()),
                        drop_completion_workspace: criteria == 2,
                    },
                    spool,
                    lineage,
                )
                .unwrap(),
            );
            let mut job = runtime
                .dispatch(Dispatch {
                    task: "tsk_rt00001".into(),
                    agent: "agent".into(),
                    key: "synthetic-owned-1".into(),
                    explicit: false,
                })
                .await
                .unwrap();
            tokio::select! {
                result=tokio::time::timeout(std::time::Duration::from_secs(10),storage.entered.notified())=>result.unwrap(),
                result=&mut job.response=>panic!("job refused before actual native start: {result:?}"),
            }
            // A durable request receipt precedes mutable active-task or
            // worker availability, including while the original waiter is held.
            let replay = runtime
                .dispatch(Dispatch {
                    task: "tsk_rt00001".into(),
                    agent: "agent".into(),
                    key: "synthetic-owned-1".into(),
                    explicit: false,
                })
                .await
                .expect("committed active request must replay")
                .wait()
                .await
                .unwrap();
            assert!(matches!(replay.as_ref(),Ok(Outcome::Replay(Some(run))) if run=="run_0000001"));
            assert!(!working.join("marker").exists());
            if criteria > 0 {
                let outside = root.path().join("outside").display().to_string();
                f.storage
                    .transaction(caller(), Lane::Entities, move |u| {
                        let row = u.get(EntityKind::Task, "tsk_rt00001")?.unwrap();
                        let Entity::Task(mut task) = row.entity else {
                            panic!("task")
                        };
                        task.workspace = Some(outside);
                        task.title = "renamed during run".into();
                        u.update(Entity::Task(task), row.revision)?;
                        Ok(())
                    })
                    .await
                    .unwrap();
            }
            if revoke == 1 {
                f.storage
                    .transaction(caller(), Lane::Entities, |u| {
                        let row = u.get(EntityKind::Config, "preapproval")?.unwrap();
                        u.update(
                            Entity::Config(orch_core::store::ConfigEntry {
                                key: "preapproval".into(),
                                value: "false".into(),
                            }),
                            row.revision,
                        )?;
                        Ok(())
                    })
                    .await
                    .unwrap();
            }
            drop(job); // Losing the API waiter does not lose the owned launch.
            let report = if cancel {
                let owner = runtime.clone();
                let drainer = tokio::spawn(async move { owner.drain().await });
                tokio::time::timeout(std::time::Duration::from_secs(5), async {
                    loop {
                        if runtime.workers.try_lock().is_err() {
                            break;
                        }
                        tokio::task::yield_now().await;
                    }
                })
                .await
                .unwrap();
                // A drain observer must not prevent a concurrent stop request.
                assert!(
                    tokio::time::timeout(
                        std::time::Duration::from_secs(1),
                        runtime.cancel("tsk_rt00001")
                    )
                    .await
                    .expect("cancel blocked behind drain")
                );
                storage.release.notify_one();
                drainer.await.unwrap()
            } else {
                storage.release.notify_one();
                runtime.drain().await
            };
            assert_eq!(report.failed, 0, "{kind} cancel={cancel}: {report:?}");
            assert_eq!(report.completed, 1);
            assert!(work.is_idle());
            let view = f.storage.read(caller()).await.unwrap();
            let run = view
                .get(EntityKind::Run, "run_0000001")
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(run.entity,Entity::Run(r) if r.status == if cancel {RunStatus::Cancelled} else {RunStatus::Succeeded})
            );
            assert!(view.read_leases().await.unwrap().is_empty());
            // The shell child reports no usage or model: the stored usage is
            // the requested model beside unknown counters, as on a run that
            // never spawned.
            assert_eq!(
                view.read_run_usage("run_0000001").await.unwrap(),
                Some(prespawn_usage::requested_only()),
                "{kind} cancel={cancel}"
            );
            if approve && !cancel {
                let row = view
                    .get(EntityKind::Task, "tsk_rt00001")
                    .await
                    .unwrap()
                    .unwrap();
                assert!(
                    matches!(row.entity,Entity::Task(t) if t.status==if revoke==0 && criteria!=2 {TaskStatus::Done}else{TaskStatus::Review}),
                    "revoked policy must not grant automatic completion"
                );
                assert!(view.read_pending_intents(0,1000).await.unwrap().iter().all(|intent|!matches!(&intent.payload,orch_core::store::intents::IntentPayload::WorkspaceRemove{task} if task=="tsk_rt00001")),"completed cleanup must durably retire its own intent");
            }
            if worktree && !cancel {
                let record = view
                    .get(EntityKind::Task, "tsk_rt00001")
                    .await
                    .unwrap()
                    .unwrap();
                let Entity::Task(task) = record.entity else {
                    panic!("task")
                };
                let proof = task.proof.unwrap();
                assert!(
                    proof
                        .branch
                        .as_deref()
                        .unwrap()
                        .starts_with("orchestry/tsk_rt00001/")
                );
                if criteria == 2 {
                    assert!(
                        proof
                            .test_results
                            .as_deref()
                            .unwrap()
                            .contains("not executed")
                    );
                    assert!(task.review_results.is_none());
                } else {
                    let expected = if criteria == 1 {
                        vec!["criteria-marker", "marker"]
                    } else {
                        vec!["marker"]
                    };
                    assert_eq!(
                        proof.files_changed, expected,
                        "actual completion must consume checked diff"
                    );
                    if criteria == 1 {
                        assert!(
                            task.review_results
                                .as_ref()
                                .unwrap()
                                .iter()
                                .all(|r| r.passed)
                        );
                    }
                }
            }
            drop(view);
            if cancel {
                assert!(!working.join("marker").exists());
            } else {
                assert_eq!(
                    std::fs::read(if approve && revoke != 1 && criteria != 2 {
                        root.path().join("marker")
                    } else {
                        working.join("marker")
                    })
                    .unwrap(),
                    b"x"
                );
            }
            assert_eq!(
                storage.writes.load(Ordering::SeqCst),
                2,
                "one prepare and one running write"
            );
            f.storage
                .transaction(caller(), Lane::Entities, |u| {
                    let mut task = orch_core::test_support::make_task();
                    task.id = "tsk_ex00001".into();
                    task.status = TaskStatus::Retrying;
                    task.attempts = 3;
                    task.max_attempts = 3;
                    task.assignee = None;
                    u.create(Entity::Task(Box::new(task)))?;
                    Ok(())
                })
                .await
                .unwrap();
            let job = runtime
                .dispatch(Dispatch {
                    task: "tsk_ex00001".into(),
                    agent: "agent".into(),
                    key: "synthetic-exhaustion-1".into(),
                    explicit: false,
                })
                .await
                .unwrap();
            let result = job.wait().await.unwrap();
            assert!(
                matches!(result.as_ref(), Ok(Outcome::Exhausted(1))),
                "{result:?}"
            );
            assert_eq!(runtime.drain().await.failed, 0);
            assert!(work.is_idle());
            let view = f.storage.read(caller()).await.unwrap();
            assert!(
                matches!(view.get(EntityKind::Task,"tsk_ex00001").await.unwrap().unwrap().entity,Entity::Task(t) if t.status==TaskStatus::Failed)
            );
            assert!(
                view.get(EntityKind::Run, "run_0000002")
                    .await
                    .unwrap()
                    .is_none()
            );
            drop(view);
            assert_eq!(
                std::fs::read(root.path().join("outside/canary")).unwrap(),
                b"outside unchanged"
            );
            assert!(!root.path().join("outside/criteria-marker").exists());
            if criteria == 1 && !cancel {
                assert_eq!(
                    std::fs::read(root.path().join("criteria-marker")).unwrap(),
                    b"c"
                );
            }
            if criteria == 2 {
                assert!(!working.join("criteria-marker").exists());
            }
            // Exhaustion is a permanent failure and asks for no removal (E464).
            f.storage
                .transaction(caller(), Lane::Entities, |u| {
                    assert!(u.list_pending_intents(0, 16)?.is_empty());
                    Ok(())
                })
                .await
                .unwrap();
            f.storage
                .transaction(caller(), Lane::Entities, |u| {
                    u.create(Entity::Config(orch_core::store::ConfigEntry {
                        key: "run_cap".into(),
                        value: "0".into(),
                    }))?;
                    let mut task = orch_core::test_support::make_task();
                    task.id = "tsk_cp00001".into();
                    task.status = TaskStatus::Todo;
                    task.assignee = None;
                    task.attempts = 0;
                    u.create(Entity::Task(Box::new(task)))?;
                    Ok(())
                })
                .await
                .unwrap();
            let capped = runtime
                .dispatch(Dispatch {
                    task: "tsk_cp00001".into(),
                    agent: "agent".into(),
                    key: "synthetic-capped-1".into(),
                    explicit: false,
                })
                .await
                .unwrap()
                .wait()
                .await
                .unwrap();
            assert!(
                matches!(capped.as_ref(), Ok(Outcome::AtCapacity)),
                "owner run_cap=0 must refuse before native preparation: {capped:?}"
            );
            assert_eq!(runtime.drain().await.failed, 0);
            if !worktree && !cancel && !unknown_prepare {
                for kind in ["dependency", "goal", "scope"] {
                    f.storage
                        .transaction(caller(), Lane::Entities, move |u| {
                            let cap = u.get(EntityKind::Config, "run_cap")?.unwrap();
                            u.update(
                                Entity::Config(orch_core::store::ConfigEntry {
                                    key: "run_cap".into(),
                                    value: "null".into(),
                                }),
                                cap.revision,
                            )?;
                            for id in ["tsk_policy", "tsk_policy_other"] {
                                if let Some(row) = u.get(EntityKind::Task, id)? {
                                    u.delete(EntityKind::Task, id, row.revision)?;
                                }
                            }
                            if let Some(row) = u.get(EntityKind::Goal, "goal_policy")? {
                                u.delete(EntityKind::Goal, "goal_policy", row.revision)?;
                            }
                            let mut root = orch_core::test_support::make_task();
                            root.id = "tsk_policy".into();
                            root.status = TaskStatus::Todo;
                            root.assignee = None;
                            root.attempts = 0;
                            root.scope = Some(vec!["policy/**".into()]);
                            let mut other = root.clone();
                            other.id = "tsk_policy_other".into();
                            other.status = if kind == "dependency" {
                                TaskStatus::Done
                            } else {
                                TaskStatus::Todo
                            };
                            if kind == "dependency" {
                                root.depends_on = vec![other.id.clone()];
                            }
                            if kind == "goal" {
                                root.goal_id = Some("goal_policy".into());
                                u.create(Entity::Goal(Box::new(orch_domain::Goal {
                                    id: "goal_policy".into(),
                                    title: "synthetic".into(),
                                    description: String::new(),
                                    status: orch_domain::GoalStatus::Active,
                                    assignee: None,
                                    created_at: "synthetic".into(),
                                    updated_at: None,
                                })))?;
                            }
                            u.create(Entity::Task(Box::new(root)))?;
                            u.create(Entity::Task(Box::new(other)))?;
                            Ok(())
                        })
                        .await
                        .unwrap();
                    *storage.before_claim.lock().unwrap() = Some(kind);
                    let outcome = runtime
                        .dispatch(Dispatch {
                            task: "tsk_policy".into(),
                            agent: "agent".into(),
                            key: format!("synthetic-policy-{kind}"),
                            explicit: false,
                        })
                        .await
                        .unwrap()
                        .wait()
                        .await
                        .unwrap();
                    assert!(
                        matches!(outcome.as_ref(), Ok(Outcome::Blocked(Blocked::Unavailable))),
                        "writer must recheck {kind} changed after selection: {outcome:?}"
                    );
                    assert_eq!(runtime.drain().await.failed, 0);
                }
            }
            let stop = runtime.shutdown().await;
            assert_eq!(stop.failed, 0);
            assert!(
                runtime
                    .dispatch(Dispatch {
                        task: "tsk_rt00001".into(),
                        agent: "agent".into(),
                        key: "synthetic-owned-2".into(),
                        explicit: true
                    })
                    .await
                    .is_err()
            );
            if let Some(sql) = &f.sqlite {
                sql.close().await.unwrap();
            }
            eprintln!(
                "OWNED_NATIVE kind={kind} worktree={worktree} approve={approve} revoke={revoke} criteria={criteria} unknown_prepare={unknown_prepare} cancel={cancel} dropped_waiter=true settled=true reaped=true"
            );
        }
    }
    regressions::run(kind).await;
}

#[test]
fn supervision_is_published_for_the_released_child_and_withdrawn_by_cancel_or_drop() {
    let lease = Lease {
        task: "tsk_superv01".into(),
        agent: "agt_one".into(),
        run: "run_one".into(),
        lineage: "lineage-one".into(),
        epoch: 7,
        expires_at: 0,
    };
    let supervision = || crate::orchestrator::lifecycle_v2::assembly::Supervision {
        run: "run_one".into(),
        lease: lease.clone(),
        session: Some("worker:nonce".into()),
    };
    let control = Arc::new(Control::new());
    // Before the child is released there is no custody to tell a controller.
    assert!(control.supervision().is_none());
    let guard = control.supervise(supervision());
    let published = control
        .supervision()
        .expect("the child is released and live");
    // It names exactly the task, the run, the authority session and the lease
    // it was launched under. A renewal moves the expiry and is still that
    // lease; another epoch, run, session or task is not.
    assert!(published.covers("tsk_superv01", "run_one", Some("worker:nonce"), &lease));
    assert!(published.covers(
        "tsk_superv01",
        "run_one",
        Some("worker:nonce"),
        &Lease {
            expires_at: 99,
            ..lease.clone()
        }
    ));
    for (task, run, session, held) in [
        (
            "tsk_superv01",
            "run_one",
            Some("other:nonce"),
            lease.clone(),
        ),
        (
            "tsk_superv01",
            "run_two",
            Some("worker:nonce"),
            lease.clone(),
        ),
        (
            "tsk_other001",
            "run_one",
            Some("worker:nonce"),
            lease.clone(),
        ),
        ("tsk_superv01", "run_one", None, lease.clone()),
        (
            "tsk_superv01",
            "run_one",
            Some("worker:nonce"),
            Lease {
                epoch: 8,
                ..lease.clone()
            },
        ),
    ] {
        assert!(
            !published.covers(task, run, session, &held),
            "{task} {run} {session:?} epoch {}",
            held.epoch
        );
    }
    // A cancel asked of the lifecycle ends the custody a controller may be
    // told about, before the reaper has run and while the guard still lives.
    assert!(control.cancel());
    assert!(control.supervision().is_none());
    assert!(
        control
            .supervision
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_some()
    );
    // The reaper's drop clears the record itself.
    drop(guard);
    assert!(
        control
            .supervision
            .lock()
            .unwrap_or_else(|e| e.into_inner())
            .is_none()
    );
    // A dispatch never cancelled publishes until its child is reaped.
    let control = Arc::new(Control::new());
    let guard = control.supervise(supervision());
    assert!(control.supervision().is_some());
    drop(guard);
    assert!(control.supervision().is_none());
}

type BoundInstall =
    Box<dyn FnOnce(&mut Dependencies, Arc<dyn FinishSpool>) -> Arc<dyn FinishSpool> + Send>;
type BoundObserve = Box<dyn FnOnce(&Runtime) + Send>;
type BoundControl = Box<dyn FnOnce(&Arc<Control>) + Send>;
type BoundCommand =
    Box<dyn for<'a> FnOnce(&'a Runtime) -> futures::future::BoxFuture<'a, ()> + Send>;

/// Consumed by one awaited native construction. Subsequent commands and
/// per-task observations belong to that runtime alone.
#[derive(Default)]
pub(super) struct BoundProbe {
    install: std::sync::Mutex<Option<BoundInstall>>,
    observe: std::sync::Mutex<Option<BoundObserve>>,
    controls: std::sync::Mutex<BTreeMap<String, BoundControl>>,
    command: std::sync::Mutex<Option<(Dispatch, BoundCommand)>>,
    claim_wait: std::sync::Mutex<Option<oneshot::Sender<()>>>,
}

impl BoundProbe {
    /// A probe that only replaces dependencies of the next bound runtime and
    /// sees it before it recovers.
    pub(super) fn installing(
        install: impl FnOnce(&mut Dependencies, Arc<dyn FinishSpool>) -> Arc<dyn FinishSpool>
        + Send
        + 'static,
        observe: impl FnOnce(&Runtime) + Send + 'static,
    ) -> Arc<Self> {
        let probe = Self::default();
        *probe.install.lock().unwrap() = Some(Box::new(install));
        *probe.observe.lock().unwrap() = Some(Box::new(observe));
        Arc::new(probe)
    }

    pub(super) fn install(
        &self,
        deps: &mut Dependencies,
        spool: Arc<dyn FinishSpool>,
    ) -> Arc<dyn FinishSpool> {
        match self.install.lock().unwrap().take() {
            Some(install) => install(deps, spool),
            None => spool,
        }
    }

    pub(super) fn observe(&self, runtime: &Runtime) {
        if let Some(observe) = self.observe.lock().unwrap().take() {
            observe(runtime);
        }
    }

    pub(super) fn prepare_control(&self, request: &Dispatch, control: &Arc<Control>) {
        if let Some(prepare) = self.controls.lock().unwrap().remove(&request.task) {
            prepare(control);
        }
    }

    pub(super) fn observe_claim_wait(&self) {
        if let Some(send) = self.claim_wait.lock().unwrap().take() {
            let _ = send.send(());
        }
    }

    pub(super) fn take_command(&self, request: &Dispatch) -> Option<BoundCommand> {
        let mut command = self.command.lock().unwrap();
        if command.as_ref().is_some_and(|(carrier, _)| {
            (
                &carrier.key,
                &carrier.task,
                &carrier.agent,
                carrier.explicit,
            ) == (
                &request.key,
                &request.task,
                &request.agent,
                request.explicit,
            )
        }) {
            return command.take().map(|(_, command)| command);
        }
        None
    }
}

/// Carry a command past Lifecycle's private Runtime without creating a second
/// owner or granting a real start. The closure and its output are fixture-local.
async fn at_bound_runtime<T: Send + 'static>(
    lifecycle: &super::super::assembly::Lifecycle,
    probe: &BoundProbe,
    command: impl for<'a> FnOnce(&'a Runtime, oneshot::Sender<T>) -> futures::future::BoxFuture<'a, ()>
    + Send
    + 'static,
) -> T {
    let (send, result) = oneshot::channel();
    let request = super::super::assembly::Request {
        task: "tsk_testcarrier".into(),
        agent: "test-carrier".into(),
        key: "test-carrier".into(),
        explicit: false,
    };
    let carrier = Dispatch {
        task: request.task.clone(),
        agent: request.agent.clone(),
        key: request.key.clone(),
        explicit: request.explicit,
    };
    assert!(
        probe
            .command
            .lock()
            .unwrap()
            .replace((carrier, Box::new(move |runtime| command(runtime, send)),))
            .is_none()
    );
    assert!(lifecycle.dispatch(request).await.is_err());
    result.await.expect("typed outcome from the one command")
}

type ConsumedAdvisory = (
    Lease,
    orch_core::process::ProcessIdentity,
    Option<orch_core::process::ExitOutcome>,
);

struct ChildObservation {
    proof: oneshot::Receiver<ProofWitness>,
    control: oneshot::Receiver<Arc<Control>>,
    reap_outcome: oneshot::Receiver<Option<orch_core::process::ProcessIdentity>>,
    advisory: oneshot::Receiver<ConsumedAdvisory>,
    trigger: oneshot::Sender<AdvisoryStop>,
    stopped: oneshot::Receiver<AdvisoryStop>,
}

fn observe_child(probe: &BoundProbe, task: &str) -> ChildObservation {
    let (proof_ready, proof) = oneshot::channel();
    let (control_ready, control) = oneshot::channel();
    let (outcome, reap_outcome) = oneshot::channel();
    let (consumed, advisory) = oneshot::channel();
    let (trigger, after_advisory) = oneshot::channel();
    let (stop, stopped) = oneshot::channel();
    let previous = probe.controls.lock().unwrap().insert(
        task.into(),
        Box::new(move |control| {
            let seams = &control.seams;
            let _ = control_ready.send(control.clone());
            *seams.worker_outcome.lock().unwrap() = Some(Box::new(move |result| {
                let identity = match result {
                    Err(Error::Reap { cleanup, .. }) => ReapUnresolved::of(cleanup)
                        .filter(|reap| reap.completion().identity() == &reap.identity)
                        .map(|reap| reap.identity.clone()),
                    _ => None,
                };
                let _ = outcome.send(identity);
            }));
            *seams.original_proof.lock().unwrap() = Some(proof_ready);
            *seams.after_advisory.lock().unwrap() = Some(after_advisory);
            *seams.advisory_stop.lock().unwrap() = Some(stop);
            *seams.ordinary_unconfirmed_exit.lock().unwrap() =
                Some(Box::new(move |lease, id, outcome| {
                    let _ = consumed.send((lease.clone(), id.clone(), outcome));
                }));
        }),
    );
    assert!(previous.is_none());
    ChildObservation {
        proof,
        control,
        reap_outcome,
        advisory,
        trigger,
        stopped,
    }
}

const ORIGINAL_TASK: &str = "tsk_joinoriginal";
const COMPETING_TASK: &str = "tsk_joincompetitor";

fn child_request(task: &str) -> super::super::assembly::Request {
    super::super::assembly::Request {
        task: task.into(),
        agent: format!("{task}-agent"),
        key: format!("{task}-start"),
        explicit: false,
    }
}

/// Hang guard for every wait in the bound-child tests. It is never a measurement: each wait ends on
/// an observable event (a child-authored marker, a proof, a settlement, a barrier entered) and the
/// assertions check order and custody, never how long a step took. A loaded host may delay any step
/// for many seconds; only a lost wake runs this out.
pub(super) const HANG_GUARD: std::time::Duration = std::time::Duration::from_secs(120);

async fn seed_bound_children(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            for (task_id, marker) in [(ORIGINAL_TASK, "original"), (COMPETING_TASK, "competitor")] {
                let request = child_request(task_id);
                let mut task = orch_core::test_support::make_task();
                task.id = request.task;
                task.status = TaskStatus::Todo;
                task.assignee = None;
                task.attempts = 0;
                task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                unit.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = request.agent;
                agent.adapter = "shell".into();
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                // Keep lifecycle timers from ending the child before the controller guard.
                let guard_ms = HANG_GUARD.as_millis() as u64;
                agent.config.timeout_ms = Some(guard_ms);
                agent.config.stall_timeout_ms = Some(guard_ms);
                agent.config.command = Some(format!(
                    r#"printf ready > "$HOME/{marker}.ready"
while :; do
    if [ -f "$HOME/{marker}.exit" ]; then
        printf '%s' "$$" > "$HOME/{marker}.exiting"
        printf finished
        exit 0
    fi
    if [ -f "$HOME/{marker}.arm" ]; then printf '%s' "$$" > "$HOME/{marker}.armed-ready"; fi
    if [ -f "$HOME/{marker}.ping" ]; then printf alive > "$HOME/{marker}.alive"; fi
    /bin/sleep 0.04
done"#
                ));
                unit.create(Entity::Agent(Box::new(agent)))?;
            }
            Ok(())
        })
        .await
        .unwrap();
}

async fn marker(root: &std::path::Path, name: &str, contents: &[u8]) {
    tokio::time::timeout(HANG_GUARD, async {
        loop {
            if std::fs::read(root.join(name))
                .as_deref()
                .is_ok_and(|value| value == contents)
            {
                return;
            }
            tokio::time::sleep(std::time::Duration::from_millis(5)).await;
        }
    })
    .await
    .unwrap_or_else(|_| panic!("child-authored marker {name} missing"));
}

async fn running_footprint(
    storage: &dyn Storage,
    lease: &Lease,
    proof: &OriginalProof,
) -> (Record, Record) {
    let view = storage.read(caller()).await.unwrap();
    let run = view
        .get(EntityKind::Run, &lease.run)
        .await
        .unwrap()
        .unwrap();
    let task = view
        .get(EntityKind::Task, &lease.task)
        .await
        .unwrap()
        .unwrap();
    let live = view.read_lease(&lease.task).await.unwrap().unwrap();
    assert_eq!(
        (
            &live.task,
            &live.agent,
            &live.run,
            &live.lineage,
            live.epoch
        ),
        (
            &lease.task,
            &lease.agent,
            &lease.run,
            &lease.lineage,
            lease.epoch
        )
    );
    assert!(matches!(&run.entity, Entity::Run(row)
        if row.status == RunStatus::Running && row.pid == Some(proof.identity().pid)
        && row.process_start.as_deref() == Some(proof.identity().start.as_str())));
    (run, task)
}

#[derive(Clone, Copy)]
enum NativeAdvisory {
    Normal,
    EarlyLoss,
    Empty,
    ProofBeforeDrop,
}

#[tokio::test]
async fn bound_original_early_loss_keeps_a_live_same_manager_competitor() {
    bound_child_advisory(NativeAdvisory::EarlyLoss, None, false).await;
}

#[tokio::test]
async fn bound_original_empty_advisory_keeps_a_live_same_manager_competitor() {
    bound_child_advisory(NativeAdvisory::Empty, None, false).await;
}

#[tokio::test]
async fn bound_original_native_drop_follows_proof_with_competitor_live() {
    bound_child_advisory(NativeAdvisory::ProofBeforeDrop, None, false).await;
}

#[tokio::test]
async fn bound_original_early_loss_bounded_cancel_keeps_exact_custody() {
    bound_child_advisory(NativeAdvisory::EarlyLoss, Some(AdvisoryStop::Cancel), false).await;
}

#[tokio::test]
async fn bound_original_empty_bounded_deadline_keeps_exact_custody() {
    bound_child_advisory(NativeAdvisory::Empty, Some(AdvisoryStop::Deadline), false).await;
}

#[tokio::test]
async fn bound_original_empty_bounded_stall_keeps_exact_custody() {
    bound_child_advisory(NativeAdvisory::Empty, Some(AdvisoryStop::Stall), false).await;
}

#[tokio::test]
async fn bound_original_normal_advisory_settles_with_competitor_live() {
    bound_child_advisory(NativeAdvisory::Normal, None, false).await;
}

#[tokio::test]
async fn bound_original_empty_bounded_cancel_keeps_exact_custody() {
    bound_child_advisory(NativeAdvisory::Empty, Some(AdvisoryStop::Cancel), false).await;
}

#[tokio::test]
async fn bound_original_early_loss_bounded_deadline_keeps_exact_custody() {
    bound_child_advisory(
        NativeAdvisory::EarlyLoss,
        Some(AdvisoryStop::Deadline),
        false,
    )
    .await;
}

#[tokio::test]
async fn bound_original_early_loss_bounded_stall_keeps_exact_custody() {
    bound_child_advisory(NativeAdvisory::EarlyLoss, Some(AdvisoryStop::Stall), false).await;
}

#[tokio::test]
async fn bound_early_loss_rejects_selection_of_the_competing_child() {
    bound_child_advisory(NativeAdvisory::EarlyLoss, None, true).await;
}

async fn bound_child_advisory(
    fault: NativeAdvisory,
    bounded: Option<AdvisoryStop>,
    wrong_exit: bool,
) {
    exercise_bound_child_advisory(fault, bounded, wrong_exit, false, None).await;
}

#[tokio::test]
async fn bound_x5_early_loss_same_original_commits_then_retries_ack_and_retires() {
    exercise_bound_child_advisory(NativeAdvisory::EarlyLoss, None, false, true, None).await;
}

#[tokio::test]
async fn bound_x5_empty_same_original_commits_then_retries_ack_and_retires() {
    exercise_bound_child_advisory(NativeAdvisory::Empty, None, false, true, None).await;
}

#[tokio::test]
async fn bound_x5_normal_same_original_commits_then_retries_ack_and_retires() {
    exercise_bound_child_advisory(NativeAdvisory::Normal, None, false, true, None).await;
}

#[tokio::test]
async fn bound_x5_proof_before_drop_same_original_commits_then_retries_ack_and_retires() {
    exercise_bound_child_advisory(NativeAdvisory::ProofBeforeDrop, None, false, true, None).await;
}

#[tokio::test]
async fn bound_x5_empty_waits_for_the_actual_coordinator_return() {
    exercise_bound_child_advisory(
        NativeAdvisory::Empty,
        None,
        false,
        true,
        Some(disposal::BoundReturn::Ordinary),
    )
    .await;
}

#[tokio::test]
async fn bound_x5_early_loss_waits_for_the_actual_coordinator_return() {
    exercise_bound_child_advisory(
        NativeAdvisory::EarlyLoss,
        None,
        false,
        true,
        Some(disposal::BoundReturn::Ordinary),
    )
    .await;
}

#[tokio::test]
async fn bound_x5_empty_waits_for_the_actual_ack_retry_return() {
    exercise_bound_child_advisory(
        NativeAdvisory::Empty,
        None,
        false,
        true,
        Some(disposal::BoundReturn::AckRetry),
    )
    .await;
}

#[tokio::test]
async fn bound_x5_early_loss_waits_for_the_actual_ack_retry_return() {
    exercise_bound_child_advisory(
        NativeAdvisory::EarlyLoss,
        None,
        false,
        true,
        Some(disposal::BoundReturn::AckRetry),
    )
    .await;
}

async fn exercise_bound_child_advisory(
    fault: NativeAdvisory,
    bounded: Option<AdvisoryStop>,
    wrong_exit: bool,
    joined_finish: bool,
    held_return: Option<disposal::BoundReturn>,
) {
    use crate::container::held_launch::HoldGate;
    use futures::FutureExt;
    use std::{panic::AssertUnwindSafe, time::Duration};

    let fixture = BoundFixture::new();
    let root = fixture.root.path();
    let (gate, mut held) = HoldGate::new();
    let joined = joined_finish.then(|| JoinedChildFinish::install(&fixture, held_return));
    let (owner, writer) = fixture.build(Some(gate)).await;
    seed_bound_children(owner.storage.as_ref()).await;
    if joined.is_some() {
        prepare_joined_child_worktree(owner.storage.as_ref()).await;
    }
    let mut original = observe_child(&fixture.probe, ORIGINAL_TASK);
    let mut competitor = observe_child(&fixture.probe, COMPETING_TASK);

    // Always open both child exit gates and resume the manager before joining
    // the runtime, including when an assertion in the selected window fails.
    let mut handle = None;
    let mut proofs = None;
    let stage = X5Stage::new(("scenario entered", "original readiness"));
    let mut competitor_observed = None;
    let mut named_outcome = false;
    let mut competitor_teardown = None;
    let scenario = AssertUnwindSafe(async {
        let original_job = owner.lifecycle.dispatch(child_request(ORIGINAL_TASK)).await.unwrap();
        let original_control = original.control.await.unwrap();
        let first = held.recv().await.expect("held original");
        let original_id = first.identity.clone();
        let faults = first.reap_faults();
        handle = Some(faults.clone());
        assert!(!root.join("original.ready").exists());
        first.proceed();
        let (original_lease, original_proof) = original.proof.await.unwrap();
        let original_proof = original_proof.unwrap();
        assert_eq!(original_proof.identity(), &original_id);
        marker(root, "original.ready", b"ready").await;
        let before_original = running_footprint(owner.storage.as_ref(), &original_lease, &original_proof).await;

        stage.set(("original running footprint", "competitor readiness"));
        let competitor_job = owner.lifecycle.dispatch(child_request(COMPETING_TASK)).await.unwrap();
        let competitor_control = competitor.control.await.unwrap();
        let second = held.recv().await.expect("held competitor");
        let competitor_id = second.identity.clone();
        assert_ne!(original_id, competitor_id);
        assert!(Arc::ptr_eq(&faults, &second.reap_faults()));
        assert!(!root.join("competitor.ready").exists());
        second.proceed();
        let (competitor_lease, competitor_proof) = competitor.proof.await.unwrap();
        let competitor_proof = competitor_proof.unwrap();
        assert_eq!(competitor_proof.identity(), &competitor_id);
        if joined.is_some() {
            competitor_observed = Some((competitor_proof.clone(), competitor_control.clone()));
        }
        marker(root, "competitor.ready", b"ready").await;
        let before_competitor = running_footprint(owner.storage.as_ref(), &competitor_lease, &competitor_proof).await;
        stage.set(("both running footprints", "both children pending at readiness"));
        proofs = Some((original_proof.clone(), competitor_proof.clone()));
        assert_eq!(faults.release_frames(), [original_id.clone(), competitor_id.clone()]);
        eprintln!(
            "before readiness: original={original_id:?} {:?}, competitor={competitor_id:?} {:?}, manager signals={}, cancelled={:?}, worker outcome witnesses empty={:?}",
            original_proof.state(), competitor_proof.state(), faults.signals_sent(),
            (original_control.token.is_cancelled(), competitor_control.token.is_cancelled()),
            (original.reap_outcome.is_empty(), competitor.reap_outcome.is_empty()),
        );
        // E323: only the X5 fixture may take the one named outcome, and only
        // when every link of the chain is proven. Anything else, including a
        // partial chain, falls through to the unchanged assertion below.
        if joined.is_some() && original_proof.state() != Proof::Pending {
            let readiness = renewal_overload::Readiness {
                original: original_proof.state(),
                competitor: competitor_proof.state(),
                original_child: original_id.clone(),
                original_lease: original_lease.clone(),
                witness: original_control.seams.renewal.snapshot(),
                original_cancelled: original_control.token.is_cancelled(),
                competitor_cancelled: competitor_control.token.is_cancelled(),
                original_exit_marker: root.join("original.exit").exists(),
                competitor_exit_marker: root.join("competitor.exit").exists(),
                original_finish_submissions: original_control.seams.finish_submissions.load(Ordering::SeqCst),
                competitor_finish_submissions: competitor_control.seams.finish_submissions.load(Ordering::SeqCst),
                competitor_worker_returned: !competitor.reap_outcome.is_empty(),
                signals_sent: faults.signals_sent(),
                fault_activity: !faults.advisory_dropped_before_proof().is_empty()
                    || faults.inconclusive_wait_seen()
                    || faults.settle_paused_at().is_some(),
            };
            if readiness.classify().is_ok() {
                stage.set(("early renewal refusal witnessed", "original fail-closed return"));
                // The coordinator failed closed: no finish was committed and
                // both Running rows and exact leases are as they were.
                assert_eq!(running_footprint(owner.storage.as_ref(), &original_lease, &original_proof).await, before_original);
                assert_eq!(running_footprint(owner.storage.as_ref(), &competitor_lease, &competitor_proof).await, before_competitor);
                let result = original_job.wait().await.unwrap();
                assert_eq!(result.typed(), renewal_overload::overloaded_result());
                competitor_teardown = renewal_overload::observe_competitor_teardown(
                    &competitor_control,
                    competitor_proof.clone(),
                );
                renewal_overload::announce(&readiness);
                stage.set(("early renewal refusal and fail-closed return", "teardown error inventory"));
                named_outcome = true;
                return;
            }
        }
        assert_eq!(
            (original_proof.state(), competitor_proof.state()),
            (Proof::Pending, Proof::Pending),
            "both exact children must remain pending before reap fault readiness",
        );
        assert!(!root.join("original.exit").exists());
        assert!(!root.join("competitor.exit").exists());

        stage.set(("both children pending at readiness", "reap fault arm"));
        if matches!(fault, NativeAdvisory::Normal) {
            assert!(bounded.is_none() && !wrong_exit);
            drop(original.trigger);
            drop(competitor.trigger);
            if let Some(joined) = &joined {
                joined.select(&original_lease, &before_original, &writer);
            }
            std::fs::write(root.join("original.exit"), []).unwrap();
            stage.set(("original exit requested", "original finish readback"));
            let result = if let Some(joined) = &joined {
                joined.await_retirement(
                    original_job,
                    joined.complete(
                        &owner, &fixture, &original_lease, &original_proof,
                        &competitor_lease, &competitor_proof, &before_competitor, &stage,
                    ),
                    &original_lease.run,
                ).await
            } else {
                original_job.wait().await.unwrap()
            };
            stage.set(("original retirement and return", "competitor liveness after retirement"));
            assert!(!result.failed() && !result.blocked(), "{result:?}");
            assert!(matches!(original_proof.state(), Proof::Reaped(_)));
            assert!(faults.advisory_dropped_before_proof().is_empty());
            assert!(!faults.inconclusive_wait_seen());
            assert_eq!(original_control.seams.finish_submissions.load(Ordering::SeqCst), 1);
            assert_eq!(competitor_control.seams.finish_submissions.load(Ordering::SeqCst), 0);
            std::fs::write(root.join("competitor.ping"), []).unwrap();
            marker(root, "competitor.alive", b"alive").await;
            assert_eq!(competitor_proof.state(), Proof::Pending);
            assert_eq!(running_footprint(owner.storage.as_ref(), &competitor_lease, &competitor_proof).await, before_competitor);
            let view = owner.storage.read(caller()).await.unwrap();
            let finished = view.get(EntityKind::Run, &original_lease.run).await.unwrap().unwrap();
            assert!(matches!(finished.entity, Entity::Run(run) if run.status == RunStatus::Succeeded));
            assert!(view.read_lease(ORIGINAL_TASK).await.unwrap().is_none());
            drop(view);
            std::fs::write(root.join("competitor.exit"), []).unwrap();
            stage.set(("competitor exit requested", "competitor completion"));
            let result = competitor_job.wait().await.unwrap();
            assert!(!result.failed() && !result.blocked(), "{result:?}");
            return;
        }

        let (exit, waiting, advisory, selected_lease, selected_id) = if wrong_exit {
            ("competitor.exit", "original", &mut competitor.advisory, &competitor_lease, &competitor_id)
        } else {
            ("original.exit", "competitor", &mut original.advisory, &original_lease, &original_id)
        };
        // Refresh both child-authored identities after competitor admission.
        for (name, id) in [("original", &original_id), ("competitor", &competitor_id)] {
            std::fs::write(root.join(format!("{name}.arm")), []).unwrap();
            marker(root, &format!("{name}.armed-ready"), id.pid.to_string().as_bytes()).await;
        }
        assert_eq!(
            (original_proof.state(), competitor_proof.state()),
            (Proof::Pending, Proof::Pending),
            "both exact children must remain pending at reap fault arm",
        );
        assert_eq!(faults.signals_sent(), 0, "manager signalled before fault arm");
        eprintln!("arming reap fault for {selected_id:?} with both exact children ready");
        match fault {
            NativeAdvisory::Normal => unreachable!("normal advisory settled above"),
            NativeAdvisory::EarlyLoss => {
                faults.drop_advisory_notifier_before_proof();
                faults.pause_settle(SettleStage::BeforeProof);
            }
            NativeAdvisory::Empty => faults.inject_inconclusive_wait(),
            NativeAdvisory::ProofBeforeDrop => faults.drop_advisory_notifier(),
        }
        std::fs::write(root.join(exit), []).unwrap();
        stage.set(("reap fault armed and exit requested", "selected advisory consumption"));
        let (lease, consumed_by, value) = advisory.await.expect("selected Control consumed advisory");
        assert_eq!((&lease, &consumed_by), (selected_lease, selected_id));
        let exit_receipt = std::fs::read(root.join(exit.replace(".exit", ".exiting"))).ok();
        eprintln!(
            "consumed reap fault: child={consumed_by:?}, advisory={value:?}, exit receipt={exit_receipt:?}, manager signals={}",
            faults.signals_sent(),
        );
        assert_eq!(
            exit_receipt.as_deref(),
            Some(selected_id.pid.to_string().as_bytes()),
            "fault consumption requires the selected child's requested exit receipt",
        );
        assert_eq!(faults.signals_sent(), 0, "manager signalled before fault consumption");
        match fault {
            NativeAdvisory::Normal => unreachable!("normal advisory settled above"),
            NativeAdvisory::EarlyLoss => {
                assert!(value.is_none());
                assert_eq!(faults.advisory_dropped_before_proof().as_slice(), std::slice::from_ref(&consumed_by));
                assert_eq!(faults.settle_paused_at(), Some(SettleStage::BeforeProof));
            }
            NativeAdvisory::Empty => {
                assert_eq!(value, Some(orch_core::process::ExitOutcome::default()));
                assert!(faults.inconclusive_wait_seen());
            }
            NativeAdvisory::ProofBeforeDrop => {
                assert!(value.is_none());
                assert!(matches!(original_proof.state(), Proof::Reaped(_)));
                assert!(faults.advisory_dropped_before_proof().is_empty());
            }
        }
        if wrong_exit {
            let mut original_advisory = original.advisory;
            assert_ne!(consumed_by, original_id, "the exact identity rejects competitor attribution");
            assert!(matches!(original_advisory.try_recv(), Err(oneshot::error::TryRecvError::Empty)));
        }
        stage.set(("selected advisory consumed", "independent child liveness and running footprint"));
        std::fs::write(root.join(format!("{waiting}.ping")), []).unwrap();
        marker(root, &format!("{waiting}.alive"), b"alive").await;
        assert!(!root.join(format!("{waiting}.exit")).exists());
        let independence = if wrong_exit { &original_proof } else { &competitor_proof };
        assert_eq!(independence.state(), Proof::Pending);
        if !matches!(fault, NativeAdvisory::ProofBeforeDrop) {
            assert_eq!(original_proof.state(), Proof::Pending);
        }
        assert_eq!(running_footprint(owner.storage.as_ref(), &original_lease, &original_proof).await, before_original);
        assert_eq!(running_footprint(owner.storage.as_ref(), &competitor_lease, &competitor_proof).await, before_competitor);
        assert_eq!(original_control.seams.finish_submissions.load(Ordering::SeqCst), 0);
        assert_eq!(competitor_control.seams.finish_submissions.load(Ordering::SeqCst), 0);
        eprintln!("advisory consumed by {consumed_by:?}, independent child responded with its proof pending");

        if let Some(stop) = bounded {
            if stop == AdvisoryStop::Cancel {
                assert!(owner.lifecycle.cancel(ORIGINAL_TASK).await);
            }
            original.trigger.send(stop).unwrap();
            assert_eq!(original.stopped.await.unwrap(), stop);
            let bounded_result = original_job.wait().await.unwrap();
            use super::super::assembly::typed::{Failure, Settled};
            assert_eq!(bounded_result.typed(), Settled::Failed(Failure::Reap));
            assert_eq!(original.reap_outcome.await.unwrap(), Some(original_id.clone()));
            assert_eq!(original_control.seams.finish_submissions.load(Ordering::SeqCst), 0);
            assert_eq!(original_proof.state(), Proof::Pending);
            assert_eq!(running_footprint(owner.storage.as_ref(), &original_lease, &original_proof).await, before_original);
            eprintln!(
                "bounded {stop:?}: child={original_id:?}, same reap custody pending, same Running footprint, zero finish submissions",
            );
            faults.resume_reap();
        } else {
            if let Some(joined) = &joined {
                joined.select(&original_lease, &before_original, &writer);
            }
            faults.resume_reap();
            // Dropping the post-advisory trigger lets the ordinary caller continue.
            drop(original.trigger);
            drop(competitor.trigger);
            std::fs::write(root.join("original.exit"), []).unwrap();
            stage.set(("original exit requested", "original finish readback"));
            let result = if let Some(joined) = &joined {
                joined.await_retirement(
                    original_job,
                    joined.complete(
                        &owner, &fixture, &original_lease, &original_proof,
                        &competitor_lease, &competitor_proof, &before_competitor, &stage,
                    ),
                    &original_lease.run,
                ).await
            } else {
                original_job.wait().await.unwrap()
            };
            assert!(!result.failed() && !result.blocked(), "{result:?}");
        }
        // Even a death after the exit receipt could consume the shared fault.
        // Require definitive proof of the requested exit before teardown.
        stage.set(("original retirement and return", "definitive selected exit"));
        let selected_proof = if wrong_exit { &competitor_proof } else { &original_proof };
        // The enclosing scenario guards this wait along with the readiness checks.
        let selected_outcome = loop {
            let outcome = selected_proof.state();
            if outcome != Proof::Pending {
                break outcome;
            }
            tokio::time::sleep(Duration::from_millis(5)).await;
        };
        assert_eq!(
            selected_outcome,
            Proof::Reaped(orch_core::process::ExitOutcome { code: Some(0), signal: None }),
            "fault consumption requires the selected child's normal exit",
        );
        eprintln!("definitive selected exit: child={selected_id:?}, outcome={selected_outcome:?}");
        std::fs::write(root.join("competitor.exit"), []).unwrap();
        stage.set(("competitor exit requested", "competitor completion"));
        let result = competitor_job.wait().await.unwrap();
        assert!(!result.failed() && !result.blocked(), "{result:?}");
    }).catch_unwind();
    let scenario = tokio::time::timeout(HANG_GUARD, scenario).await;

    let diagnose = |stage, observation| {
        if let Some(joined) = &joined {
            joined.diagnose(stage, observation, competitor_observed.as_ref());
        }
    };
    if !matches!(&scenario, Ok(Ok(()))) {
        diagnose(stage.get(), "scenario failure");
    }

    if let Some(faults) = &handle {
        faults.resume_reap();
    }
    if let Some(joined) = &joined {
        joined.unblock();
    }
    std::fs::write(root.join("original.exit"), []).unwrap();
    std::fs::write(root.join("competitor.exit"), []).unwrap();
    let report = tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown()).await;
    if report.is_err() {
        diagnose(
            ("teardown requested", "lifecycle shutdown join"),
            "teardown failure",
        );
    }
    let report = report.expect("joined native lifecycle during teardown");
    if let Some((original, competitor)) = proofs {
        for proof in [original, competitor] {
            let outcome = proof.wait_within(HANG_GUARD).await;
            eprintln!("joined child: {:?} {outcome:?}", proof.identity());
            if !matches!(outcome, Proof::Reaped(_)) {
                diagnose(
                    ("lifecycle shutdown joined", "exact child reap"),
                    "teardown failure",
                );
            }
            assert!(matches!(outcome, Proof::Reaped(_)));
        }
    }
    if !matches!(&scenario, Ok(Ok(()))) {
        diagnose(stage.get(), "after teardown joins");
    }
    if let Some(faults) = handle {
        let settled = faults.unproved().is_empty();
        if !settled {
            diagnose(
                ("child joins checked", "no unproved reap"),
                "teardown failure",
            );
        }
        assert!(settled);
    }
    if named_outcome {
        // Shutdown has joined the workers, so a missing witness is ambiguous.
        let competitor = competitor_teardown
            .and_then(|mut witness| witness.try_recv().ok())
            .flatten();
        let errors = owner
            .lifecycle
            .take_errors()
            .await
            .iter()
            .map(|error| error.typed())
            .collect::<Vec<_>>();
        let accepted =
            renewal_overload::only_the_named_outcome_and_its_teardown(&errors, competitor);
        if !accepted || report.failed() != errors.len() {
            diagnose(stage.get(), "teardown failure");
        }
        assert!(
            accepted,
            "retained errors: {errors:?}; competitor teardown: {competitor:?}"
        );
        assert_eq!(report.failed(), errors.len(), "{report:?}");
    }
    if !matches!(&scenario, Ok(Ok(()))) {
        eprintln!(
            "native controller failure after joined teardown: {:?}",
            owner.lifecycle.take_errors().await
        );
    }
    fixture.close(owner).await;
    eprintln!("native teardown joined both exact children and released data-directory custody");
    if let Err(panic) = scenario.expect("bounded native child controller") {
        std::panic::resume_unwind(panic);
    }
    if !named_outcome {
        if report.completed() != if bounded.is_some() { 1 } else { 2 } {
            diagnose(
                ("data-directory custody released", "completion inventory"),
                "teardown failure",
            );
        }
        assert_eq!(
            report.completed(),
            if bounded.is_some() { 1 } else { 2 },
            "{report:?}"
        );
    }
}

struct E7Finish {
    record: FinishRecord,
    lease: Lease,
    run: Record,
    task: Record,
    authority: Option<crate::container::assembly::CommitControl>,
}

struct E7Completion {
    before: orch_core::store::intents::Intent,
    after: orch_core::store::intents::Intent,
    done_task: Record,
}

struct E7Gate {
    selection: std::sync::OnceLock<E7Finish>,
    executes: AtomicUsize,
    retried_finish: tokio::sync::Notify,
    completions: AtomicUsize,
    terminal_reentries: AtomicUsize,
    completion: std::sync::OnceLock<E7Completion>,
    evidence: AtomicUsize,
    evidence_entered: tokio::sync::Notify,
    evidence_release: tokio::sync::Semaphore,
    cleanup_entered: tokio::sync::Notify,
    cleanup_release: tokio::sync::Semaphore,
    cleanup_calls: AtomicUsize,
    cleanup_refusals: usize,
    delivered_cleanup_refusals: AtomicUsize,
    cleanup_before_refusal: bool,
    completion_refusals: usize,
    refused_completions: AtomicUsize,
    evidence_refusals: usize,
    refused_evidence: AtomicUsize,
    fault: Option<crate::container::assembly::CommitFault>,
    fault_completion: bool,
    fault_finish_and_completion: bool,
    native_child_finish: bool,
}

impl E7Gate {
    fn new() -> Self {
        Self {
            selection: Default::default(),
            executes: Default::default(),
            retried_finish: Default::default(),
            completions: Default::default(),
            terminal_reentries: Default::default(),
            completion: Default::default(),
            evidence: Default::default(),
            evidence_entered: Default::default(),
            evidence_release: tokio::sync::Semaphore::new(0),
            cleanup_entered: Default::default(),
            cleanup_release: tokio::sync::Semaphore::new(0),
            cleanup_calls: Default::default(),
            cleanup_refusals: 0,
            delivered_cleanup_refusals: Default::default(),
            cleanup_before_refusal: false,
            completion_refusals: 0,
            refused_completions: Default::default(),
            evidence_refusals: 1,
            refused_evidence: Default::default(),
            fault: Some(crate::container::assembly::CommitFault::CommittedUnknown),
            fault_completion: false,
            fault_finish_and_completion: false,
            native_child_finish: false,
        }
    }
}

struct E7Storage {
    inner: Arc<dyn Storage>,
    gate: Arc<E7Gate>,
}

struct E7Evidence {
    inner: Arc<dyn CommitEvidence>,
    selected: Arc<AtomicBool>,
    gate: Arc<E7Gate>,
}

#[async_trait::async_trait]
impl CommitEvidence for E7Evidence {
    async fn committed(&self, view: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        if self.selected.load(Ordering::Acquire) {
            assert_eq!(view.caller(), &caller());
            let readback = self.gate.evidence.fetch_add(1, Ordering::SeqCst);
            self.gate.evidence_entered.notify_one();
            self.gate.evidence_release.acquire().await.unwrap().forget();
            if readback < self.gate.evidence_refusals {
                self.gate.refused_evidence.fetch_add(1, Ordering::SeqCst);
                return Err(StoreError::Backend(orch_core::Error::other(
                    "synthetic finish evidence refusal",
                )));
            }
            let prior_finish_readback = usize::from(
                self.gate.fault_finish_and_completion
                    && self.gate.completions.load(Ordering::SeqCst) != 0,
            );
            assert_eq!(
                readback,
                self.gate.evidence_refusals + prior_finish_readback
            );
        }
        let answer = self.inner.committed(view).await;
        if self.selected.load(Ordering::Acquire) {
            let target = self.gate.selection.get().unwrap();
            eprintln!("{}: delegated evidence {answer:?}", target.record.run);
        }
        answer
    }
}

#[async_trait::async_trait]
impl Storage for E7Storage {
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
        who: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let gate = self.gate.clone();
        let selected = Arc::new(AtomicBool::new(false));
        let selection = selected.clone();
        let evidence = Arc::new(E7Evidence {
            inner: evidence,
            selected: selected.clone(),
            gate: gate.clone(),
        });
        let exact_caller = who == caller();
        let result = self.inner.write_daemon_owned(who.clone(), lane, Box::new(move |unit| {
            let Some(target) = gate.selection.get().filter(|_| exact_caller) else {
                return work(unit);
            };
            let record = &target.record;
            let exact_lease = unit.get_lease(&record.task)?.is_some_and(|lease| {
                if gate.native_child_finish {
                    start::same_lease(&lease, &target.lease)
                } else {
                    lease == target.lease
                }
            });
            let before = exact_lease
                && unit.get(EntityKind::Run, &record.run)?.as_ref() == Some(&target.run)
                && unit.get(EntityKind::Task, &record.task)?.as_ref() == Some(&target.task);
            if !before {
                let matching = if let Some(completion) = gate.completion.get() {
                    unit.get_intent(completion.before.id)?.as_ref() == Some(&completion.before)
                        && unit.get(EntityKind::Task, &record.task)?.as_ref() == Some(&completion.done_task)
                        && unit.get_lease(&record.task)?.is_none()
                } else {
                    false
                };
                if matching && gate.refused_completions.load(Ordering::SeqCst) < gate.completion_refusals {
                    gate.refused_completions.fetch_add(1, Ordering::SeqCst);
                    return Err(StoreError::Backend(orch_core::Error::other(
                        "synthetic exact B9 noncommit before executing work",
                    )));
                }
                let terminal = unit.get_lease(&record.task)?.is_none()
                    && unit.get(EntityKind::Run, &record.run)?.is_some_and(|row| {
                        row.revision == target.run.revision.next().unwrap()
                            && matches!(row.entity, Entity::Run(run) if run.status == record.outcome.status)
                    })
                    && unit.get(EntityKind::Task, &record.task)?.is_some_and(|row| {
                        row.revision == target.task.revision.next().unwrap()
                            && matches!(row.entity, Entity::Task(task) if task.status == TaskStatus::Done)
                    });
                let executed = work(unit);
                let changed_intent = if matching {
                    let completion = gate.completion.get().unwrap();
                    unit.get_intent(completion.after.id)?.as_ref() == Some(&completion.after)
                } else {
                    false
                };
                if terminal && !changed_intent {
                    gate.terminal_reentries.fetch_add(1, Ordering::SeqCst);
                    eprintln!("{}: actual writer callback reentered the terminal attempt: {executed:?}", record.run);
                }
                executed?;
                if changed_intent {
                    let completion = gate.completion.get().unwrap();
                    assert_eq!(unit.get(EntityKind::Task, &record.task)?.as_ref(), Some(&completion.done_task));
                    assert!(unit.get_lease(&record.task)?.is_none());
                    let attempt = gate.completions.fetch_add(1, Ordering::SeqCst);
                    if (gate.fault_completion || gate.fault_finish_and_completion) && attempt == 0 {
                        select_episode_fault(target, gate.fault.expect("completion fault"), &selected)?;
                    }
                }
                return Ok(());
            }

            work(unit)?;
            let run = unit.get(EntityKind::Run, &record.run)?.unwrap();
            let task = unit.get(EntityKind::Task, &record.task)?.unwrap();
            let staged = unit.get_lease(&record.task)?.is_none()
                && run.revision == target.run.revision.next().unwrap()
                && task.revision == target.task.revision.next().unwrap()
                && matches!(run.entity, Entity::Run(ref run)
                    if run.status == record.outcome.status && run.agent_id == record.agent
                    && run.task_id == record.task)
                && matches!(task.entity, Entity::Task(ref task) if task.status == TaskStatus::Done);
            if staged {
                let attempt = gate.executes.fetch_add(1, Ordering::SeqCst);
                if attempt == 1 {
                    gate.retried_finish.notify_one();
                }
                if attempt == 0 && (!gate.fault_completion || gate.fault_finish_and_completion) && let Some(fault) = gate.fault {
                    select_episode_fault(target, fault, &selected)?;
                }
            }
            Ok(())
        }), evidence.clone()).await;
        let simulated = self
            .gate
            .selection
            .get()
            .is_some_and(|target| target.authority.is_none())
            && selection.load(Ordering::Acquire);
        if simulated {
            let committed =
                self.gate.fault == Some(crate::container::assembly::CommitFault::CommittedUnknown);
            assert_eq!(result.is_ok(), committed, "FileStorage publication script");
            // FileStorage answers from its transaction directly. Only this
            // decorator withholds that answer and asks genuine readback.
            for pass in 0..=self.gate.evidence_refusals {
                let view = self.inner.read(who.clone()).await?;
                let answer = evidence.committed(view.as_ref()).await;
                if pass == self.gate.evidence_refusals {
                    assert_eq!(answer?, committed, "FileStorage independent readback");
                } else {
                    assert!(matches!(answer, Err(StoreError::Backend(_))));
                }
            }
        }
        result
    }
}

fn select_episode_fault(
    target: &E7Finish,
    fault: crate::container::assembly::CommitFault,
    selected: &AtomicBool,
) -> orch_core::store::Result<()> {
    selected.store(true, Ordering::Release);
    if let Some(physical) = &target.authority {
        physical.arm(fault).unwrap();
    } else if fault == crate::container::assembly::CommitFault::RolledBackUnknown {
        return Err(StoreError::Backend(orch_core::Error::other(
            "scripted FileStorage callback abort before publication",
        )));
    }
    Ok(())
}

struct E7Workspace {
    inner: Arc<dyn orch_core::workspace::TaskWorkspaceManager>,
    gate: Arc<E7Gate>,
}

#[async_trait::async_trait]
impl orch_core::workspace::TaskWorkspaceManager for E7Workspace {
    async fn prepare_for_task(
        &self,
        task: &Task,
        agent: &Agent,
        config: &OrchestratorConfig,
    ) -> orch_core::Result<orch_core::workspace::LocalWorkspace> {
        self.inner.prepare_for_task(task, agent, config).await
    }

    async fn changed_files_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<Vec<String>> {
        self.inner.changed_files_for_task(task, branch).await
    }

    async fn merge_back_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<orch_core::workspace::MergeResult> {
        self.inner.merge_back_for_task(task, branch).await
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        let target = self
            .gate
            .selection
            .get()
            .expect("bound e7 cleanup identity");
        assert_eq!(task, target.record.task);
        let attempt = self.gate.cleanup_calls.fetch_add(1, Ordering::SeqCst);
        self.gate.cleanup_entered.notify_one();
        self.gate.cleanup_release.acquire().await.unwrap().forget();
        if attempt < self.gate.cleanup_refusals {
            if self.gate.cleanup_before_refusal {
                self.inner.cleanup_for_task(task, branch).await?;
            }
            self.gate
                .delivered_cleanup_refusals
                .fetch_add(1, Ordering::SeqCst);
            return Err(orch_core::Error::other("synthetic checked cleanup refusal"));
        }
        self.inner.cleanup_for_task(task, branch).await
    }
}

#[tokio::test]
async fn bound_r2_e7_original_recovery_waits_through_disposal_and_succeeds() {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let fixture = BoundFixture::new();
    fixture.init_git();
    let canary = fixture.root.path().join("outside-canary");
    std::fs::write(&canary, b"retained").unwrap();
    let gate = Arc::new(E7Gate::new());
    let resources = Arc::new(std::sync::OnceLock::new());
    *fixture.probe.install.lock().unwrap() = Some(Box::new({
        let gate = gate.clone();
        let resources = resources.clone();
        move |deps, spool| {
            deps.storage = Arc::new(E7Storage {
                inner: deps.storage.clone(),
                gate: gate.clone(),
            });
            deps.workspace = Arc::new(E7Workspace {
                inner: deps.workspace.clone(),
                gate,
            });
            let observed = Arc::new(ObservedFinishSpool {
                inner: spool,
                submissions: AtomicUsize::new(0),
            });
            assert!(resources.set(observed.clone()).is_ok());
            observed
        }
    }));
    let (owner, faults) = fixture.build(None).await;
    let spool = resources.get().unwrap().clone();
    drop(resources);
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let spool_dir = fixture.root.path().join("data/spool/finish");
    let scenario = AssertUnwindSafe(at_bound_runtime(&owner.lifecycle, &fixture.probe, {
        let gate = gate.clone();
        let observed = observed.clone();
        move |runtime, send| {
            Box::pin(async move {
                let report = staged_e7(runtime, gate, faults, spool, spool_dir, observed).await;
                let _ = send.send(report);
            })
        }
    }))
    .catch_unwind();
    let scenario = tokio::time::timeout(HANG_GUARD, scenario).await;
    gate.evidence_release.add_permits(2);
    gate.cleanup_release.add_permits(1);
    let _report = owner.lifecycle.shutdown().await;
    assert_eq!(std::fs::read(&canary).unwrap(), b"retained");
    fixture.close(owner).await;
    let recovery = scenario
        .expect("e7 controller deadline")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
    assert_eq!(recovery.restart_remaining, 0);
    assert_only_e2_refused(&recovery.finish);
}

struct StagedWorkspaceFinish {
    record: FinishRecord,
    lease: Lease,
    run: Record,
    task: Record,
    path: std::path::PathBuf,
    branch: Option<String>,
}

async fn stage_workspace_finish(
    deps: &Dependencies,
    run_id: &str,
    task_id: &str,
    agent_id: &str,
) -> StagedWorkspaceFinish {
    use super::super::finish::disposal_record_for;
    use crate::container::finish_spool::port::DecisionContext;
    use orch_core::workspace::LocalWorkspace;

    let storage = deps.storage.as_ref();
    let mut record = disposal_record_for(storage, "p", run_id, task_id, agent_id).await;
    record.outcome.status = RunStatus::Succeeded;
    record.outcome.error = None;
    record.outcome.error_kind = None;
    record.policy.retry = None;
    record.policy.completion_override = Some(TaskStatus::Done);
    record.policy.remove_workspace = true;
    record.policy.decision = Some(DecisionContext::ExplicitOverride);

    storage
        .transaction(caller(), Lane::Entities, {
            let task = record.task.clone();
            move |unit| {
                let Record {
                    entity: Entity::Task(mut task),
                    revision,
                    ..
                } = unit.get(EntityKind::Task, &task)?.unwrap()
                else {
                    unreachable!()
                };
                task.workspace_mode = Some(orch_domain::WorkspaceMode::Worktree);
                unit.update(Entity::Task(task), revision)?;
                Ok(())
            }
        })
        .await
        .unwrap();
    let view = storage.read(caller()).await.unwrap();
    let lease = view.read_lease(&record.task).await.unwrap().unwrap();
    let task = view
        .get(EntityKind::Task, &record.task)
        .await
        .unwrap()
        .unwrap();
    let agent = view
        .get(EntityKind::Agent, &record.agent)
        .await
        .unwrap()
        .unwrap();
    drop(view);
    let (Entity::Task(row), Entity::Agent(agent)) = (&task.entity, &agent.entity) else {
        unreachable!()
    };
    let LocalWorkspace::TaskDirectory {
        display_path,
        branch,
        ..
    } = deps
        .workspace
        .prepare_for_task(row, agent, &deps.config)
        .await
        .unwrap()
    else {
        panic!("e7 requires a checked worktree")
    };
    let path = std::path::PathBuf::from(display_path);
    assert!(path.is_dir());
    // What the attempt's own start publishes in one transaction (`start.rs`): the
    // recorded branch, and the same display path on the task and on the run.
    let (task, run) = storage
        .transaction(caller(), Lane::Entities, {
            let branch = branch.clone();
            let display = path.display().to_string();
            let run_id = record.run.clone();
            move |unit| {
                let Record {
                    entity: Entity::Task(mut task),
                    revision,
                    ..
                } = task
                else {
                    unreachable!()
                };
                task.workspace = Some(display.clone());
                task.proof.get_or_insert_with(Default::default).branch = branch;
                let task = unit.update(Entity::Task(task), revision)?;
                let Record {
                    entity: Entity::Run(mut run),
                    revision,
                    ..
                } = unit.get(EntityKind::Run, &run_id)?.unwrap()
                else {
                    unreachable!()
                };
                run.workspace_path = display;
                Ok((task, unit.update(Entity::Run(run), revision)?))
            }
        })
        .await
        .unwrap();

    StagedWorkspaceFinish {
        record,
        lease,
        run,
        task,
        path,
        branch,
    }
}

async fn staged_e7(
    runtime: &Runtime,
    gate: Arc<E7Gate>,
    faults: crate::container::assembly::CommitControl,
    spool: Arc<ObservedFinishSpool>,
    spool_dir: std::path::PathBuf,
    observed: Arc<std::sync::Mutex<Vec<super::super::finish::owner::FinishEvent>>>,
) -> Report {
    let (fresh, fresh_intent, retained) = staged_e2(runtime, &spool).await;
    finish_staged_e7(
        runtime,
        gate,
        Some(faults),
        spool,
        spool_dir,
        observed,
        (fresh, fresh_intent, retained),
    )
    .await
}

async fn staged_e2(
    runtime: &Runtime,
    spool: &ObservedFinishSpool,
) -> (
    FinishRecord,
    orch_core::store::intents::Intent,
    std::path::PathBuf,
) {
    let stage =
        stage_workspace_finish(&runtime.deps, "run_join_e2", "tsk_join_e2", "agt_join_e2").await;
    let intent = replay_staged_e2(runtime, spool, &stage).await;
    (stage.record, intent, stage.path)
}

async fn replay_staged_e2(
    runtime: &Runtime,
    spool: &ObservedFinishSpool,
    stage: &StagedWorkspaceFinish,
) -> orch_core::store::intents::Intent {
    let fresh = &stage.record;
    spool.persist(fresh.clone()).await.unwrap();
    // Nothing independent binds a branch to e2's finished attempt (#834), so its
    // replayed removal is refused: the replay is judged once, claims stay closed.
    assert!(
        matches!(runtime.admit_claim().await.unwrap(), Err(Blocked::Recovery)),
        "e2 actual replay admission"
    );
    let intent = runtime.finish.workspace_intent(&fresh.run).await.unwrap();
    assert!(
        !runtime.continuations.disposals.holds(&stage.lease, &intent),
        "e2 ticket must not imply a registered disposal"
    );
    assert!(matches!(
        runtime.resolve_disposal(&fresh.run, intent.id).await,
        Err(Error::Store(StoreError::StaleEpoch))
    ));
    assert!(stage.path.is_dir());
    assert!(spool.select_exact(fresh.clone()).await.unwrap().is_none());
    assert_only_e2_refused(&runtime.finish.report().await);
    intent
}

/// e2's replayed ticket is the only unresolved custody: refused, its intent
/// pending and its workspace untouched. It alone keeps claims closed.
#[track_caller]
fn assert_only_e2_refused(report: &super::super::finish::owner::Report) {
    assert!(!report.failed);
    assert_eq!((report.active, report.unspooled), (0, 0));
    assert_eq!(
        (
            report.held_acknowledgements,
            report.awaiting_handoff,
            report.refused_replays
        ),
        (0, 0, 1)
    );
    assert!(report.recovery_required);
    assert!(!report.claims_allowed());
}

async fn finish_staged_e7(
    runtime: &Runtime,
    gate: Arc<E7Gate>,
    faults: Option<crate::container::assembly::CommitControl>,
    spool: Arc<ObservedFinishSpool>,
    spool_dir: std::path::PathBuf,
    observed: Arc<std::sync::Mutex<Vec<super::super::finish::owner::FinishEvent>>>,
    (fresh, fresh_intent, retained): (
        FinishRecord,
        orch_core::store::intents::Intent,
        std::path::PathBuf,
    ),
) -> Report {
    use super::super::finish::owner::FinishEvent;
    use crate::container::finish_spool::port::StoredFinish;
    use orch_core::store::intents::IntentPayload;

    let storage = runtime.deps.storage.as_ref();
    assert_eq!(runtime.authority.is_some(), faults.is_some());
    let publications_before = spool.submissions.load(Ordering::SeqCst);
    let StagedWorkspaceFinish {
        record,
        lease,
        run,
        task,
        path,
        branch,
    } = stage_workspace_finish(&runtime.deps, "run_join_e7", "tsk_join_e7", "agt_join_e7").await;
    if let Some(authority) = &runtime.authority {
        assert_eq!(record.lineage, authority.session.lineage);
    }
    let envelope = spool_dir.join(finish_file_name(&record.project, &record.run));
    assert!(
        gate.selection
            .set(E7Finish {
                record: record.clone(),
                lease: lease.clone(),
                run,
                task,
                authority: faults,
            })
            .is_ok()
    );
    *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new({
        let observed = observed.clone();
        move |event| observed.lock().unwrap().push(event)
    }));
    let guard = runtime.serial.lock().await;
    assert!(runtime.cancels.lock().unwrap().is_empty());
    assert!(!runtime.continuations.disposals.pending());

    let (returned, mut early_return) = oneshot::channel();
    let settlement = async {
        let result = settle_completed(
            &runtime.deps,
            &runtime.finish,
            &runtime.continuations.disposals,
            lease.clone(),
            Ok(super::super::completion::Effects {
                branch,
                approved: true,
                remove: true,
            }),
            record.clone(),
            Collector::default(),
        )
        .await;
        let _ = returned.send(());
        result
    };
    let recovery = runtime.recover_startup();
    tokio::pin!(recovery);
    let controller = async {
        let mut held_envelope = None;
        gate.evidence_entered.notified().await;
        eprintln!("e7: first selected evidence reached");
        for readback in 1..=2 {
            if readback == 2 {
                gate.evidence_entered.notified().await;
            }
            assert!(futures::poll!(&mut recovery).is_pending());
            assert_eq!(gate.evidence.load(Ordering::SeqCst), readback);
            assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
            assert_eq!(gate.completions.load(Ordering::SeqCst), 0);
            assert!(runtime.cancels.lock().unwrap().is_empty());
            assert!(runtime.finish.holds_unconfirmed_finish(&record).await);
            assert!(!runtime.continuations.disposals.pending());
            assert!(path.is_dir());
            let selected = spool.select_exact(record.clone()).await.unwrap().unwrap();
            assert_eq!(
                selected.record(),
                &StoredFinish::V2(Box::new(record.clone()))
            );

            let bytes = std::fs::read(&envelope).unwrap();
            let fingerprint = (bytes.len(), BlobHash::of(&bytes));
            if let Some(first) = &held_envelope {
                assert_eq!(&fingerprint, first);
            } else {
                eprintln!(
                    "e7 checked finish record bytes={} sha256={}",
                    fingerprint.0, fingerprint.1
                );
                held_envelope = Some(fingerprint);
            }
            let snapshot = storage.read(caller()).await.unwrap();
            assert!(snapshot.read_lease(&record.task).await.unwrap().is_none());
            assert_eq!(
                snapshot.read_run_usage(&record.run).await.unwrap(),
                Some(record.usage.clone())
            );
            assert_eq!(
                observed.lock().unwrap().len(),
                1,
                "e7 must hold delivery before evidence"
            );
            gate.evidence_release.add_permits(1);
        }
        tokio::select! {
            _ = gate.cleanup_entered.notified() => {}
            _ = &mut early_return => {
                let intent = runtime.finish.workspace_intent(&record.run).await.unwrap();
                let snapshot = storage.read(caller()).await.unwrap();
                assert_eq!(snapshot.read_intent(intent.id).await.unwrap().as_ref(), Some(&intent));
                assert!(path.is_dir());
                panic!("e7 settlement returned while exact open intent and worktree remained");
            }
        }
        eprintln!("e7: checked cleanup reached with original recovery pending");
        // The same recovery waiter remains live while the checked workspace
        // call is held. An accidentally admitted fast recovery can surface
        // its actual result here, before any B9 write is allowed.
        tokio::select! {
            report = &mut recovery => {
                assert!(path.is_dir());
                assert_eq!(gate.completions.load(Ordering::SeqCst), 0);
                panic!("e7 original recovery returned before guarded retirement: {report:?}");
            }
            _ = tokio::time::sleep(std::time::Duration::from_millis(75)) => {}
        }
        assert!(runtime.cancels.lock().unwrap().is_empty());
        let intent = runtime.finish.workspace_intent(&record.run).await.unwrap();
        assert!(runtime.continuations.disposals.holds(&lease, &intent));
        assert_eq!(
            intent.payload,
            IntentPayload::WorkspaceRemove {
                task: record.task.clone()
            }
        );
        assert!(path.is_dir());
        assert!(spool.select_exact(record.clone()).await.unwrap().is_none());
        assert_eq!(gate.completions.load(Ordering::SeqCst), 0);
        let snapshot = storage.read(caller()).await.unwrap();
        assert_eq!(
            snapshot.read_intent(intent.id).await.unwrap().as_ref(),
            Some(&intent)
        );
        let done_task = snapshot
            .get(EntityKind::Task, &record.task)
            .await
            .unwrap()
            .unwrap();
        let mut done = intent.clone();
        done.done_at = Some(runtime.deps.clock.now_ms());
        assert!(
            gate.completion
                .set(E7Completion {
                    before: intent.clone(),
                    after: done,
                    done_task
                })
                .is_ok()
        );
        drop(snapshot);
        gate.cleanup_release.add_permits(1);

        // Retire the exact disposal while recovery is still waiting for the guard.
        while runtime.continuations.disposals.pending() {
            tokio::task::yield_now().await;
        }
        assert!(futures::poll!(&mut recovery).is_pending());
        assert!(runtime.cancels.lock().unwrap().is_empty());
        assert!(runtime.finish.workspace_intent(&record.run).await.is_none());
        assert!(!path.exists());
        let mut done = intent.clone();
        done.done_at = Some(runtime.deps.clock.now_ms());
        let snapshot = storage.read(caller()).await.unwrap();
        assert_eq!(snapshot.read_intent(intent.id).await.unwrap(), Some(done));
        drop(snapshot);
        intent
    };
    let (settled, intent) = tokio::join!(settlement, controller);
    assert!(
        matches!(settled, Ok(Outcome::Finished(Disposition::Committed))),
        "{settled:?}"
    );
    drop(guard);
    let report = recovery
        .await
        .expect("e7 original recovery did not deliver success after guarded retirement");
    let report = require_e7_recovery(true, Some(report));
    eprintln!("e7: original waiter returned after guarded retirement");
    assert_eq!(
        gate.terminal_reentries.load(Ordering::SeqCst),
        0,
        "R3 recovery reentered the writer for the already retired exact attempt"
    );
    assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
    assert_eq!(gate.completions.load(Ordering::SeqCst), 1);
    assert_eq!(
        spool.submissions.load(Ordering::SeqCst),
        publications_before + 1
    );
    assert_eq!(
        runtime.finish.workspace_intent(&fresh.run).await.as_ref(),
        Some(&fresh_intent)
    );
    assert!(retained.is_dir());
    assert!(
        storage
            .read(caller())
            .await
            .unwrap()
            .read_leases()
            .await
            .unwrap()
            .is_empty()
    );
    assert!(matches!(observed.lock().unwrap().as_slice(), [
        FinishEvent::Published(published),
        FinishEvent::SettlementConsumed(delivered),
        FinishEvent::Ack(acknowledged, Ok(())),
        FinishEvent::CoordinatorReturn(returned, Ok(Disposition::Committed)),
        FinishEvent::Forgot(run, id),
    ] if [published, delivered, acknowledged, returned].iter().all(|r| *r == &record)
        && run == &record.run && *id == intent.id));
    let before = storage
        .read(caller())
        .await
        .unwrap()
        .read_totals()
        .await
        .unwrap();
    let repeated = runtime.recover_startup().await.unwrap();
    assert_eq!(repeated.restart_remaining, 0);
    assert_only_e2_refused(&repeated.finish);
    let after = storage.read(caller()).await.unwrap();
    assert_eq!(after.read_totals().await.unwrap(), before);
    assert_eq!(gate.terminal_reentries.load(Ordering::SeqCst), 0);
    assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 1);
    assert_eq!(
        after.read_intent(fresh_intent.id).await.unwrap().as_ref(),
        Some(&fresh_intent)
    );
    assert!(retained.is_dir());
    report
}

fn require_e7_recovery(retired_under_guard: bool, original: Option<Report>) -> Report {
    assert!(
        retired_under_guard,
        "e7 recovery success preceded guarded retirement"
    );
    let report = original.expect("e7 missing success from the original pending recovery future");
    assert_eq!(report.restart_remaining, 0);
    assert_only_e2_refused(&report.finish);
    report
}

#[tokio::test]
async fn bound_c0_automatic_admission_retires_the_checked_worktree() {
    bound_c0(false, true, None, false).await;
}

#[tokio::test]
async fn bound_c0_explicit_admission_replays_the_original_start_receipt() {
    bound_c0(true, true, None, false).await;
}

#[tokio::test]
async fn bound_c0_manual_review_keeps_the_checked_worktree() {
    bound_c0(true, false, None, false).await;
}

#[tokio::test]
async fn bound_c0_automatic_without_preapproval_keeps_the_checked_worktree() {
    bound_c0(false, false, None, false).await;
}

#[derive(Clone, Copy)]
enum AckWake {
    Timer,
    Replay,
}

#[tokio::test]
async fn bound_d5a_timer_retries_ack_without_reexecuting_finish() {
    bound_c0(false, true, Some(AckWake::Timer), false).await;
}

#[tokio::test]
async fn bound_d5b_duplicate_start_wakes_ack_only_with_the_timer_frozen() {
    bound_c0(false, true, Some(AckWake::Replay), false).await;
}

async fn bound_c0(explicit: bool, preapproved: bool, wake: Option<AckWake>, x6: bool) {
    bound_c0_case(explicit, preapproved, wake, x6, C0Completion::Success).await;
}

#[derive(Clone, Copy, Debug)]
enum C0Completion {
    Success,
    DeniedCriteria,
    Retry,
    RejectedStart(X6StartChange),
    ReadStartIntent(X6IntentResponse),
}

#[derive(Clone, Copy, Debug, Eq, PartialEq)]
enum X6IntentResponse {
    Matched,
    Payload,
    Identity,
    CreatedAt,
    DoneAt,
}

impl X6IntentResponse {
    fn offer(
        self,
        original: &orch_core::store::intents::Intent,
    ) -> orch_core::store::intents::Intent {
        use orch_core::store::intents::IntentPayload;

        let mut offered = original.clone();
        match self {
            Self::Matched => {}
            Self::Payload => {
                offered.payload = IntentPayload::ProcessStart {
                    run: "run_other_x6_intent".into(),
                };
            }
            Self::Identity => offered.id = original.id.checked_add(1).unwrap(),
            Self::CreatedAt => {
                // Keep completion consistent with the returned creation time.
                offered.created_at = original.created_at.checked_add(1).unwrap();
                offered.done_at = Some(offered.created_at);
            }
            Self::DoneAt => offered.done_at = Some(original.created_at.checked_add(1).unwrap()),
        }
        offered.payload.validate().unwrap();
        assert_eq!(offered.id != original.id, self == Self::Identity);
        assert_eq!(offered.payload != original.payload, self == Self::Payload);
        assert_eq!(
            offered.created_at != original.created_at,
            self == Self::CreatedAt
        );
        assert_eq!(
            offered.done_at != original.done_at,
            matches!(self, Self::CreatedAt | Self::DoneAt)
        );
        offered
    }
}

#[derive(Clone, Copy, Debug)]
enum X6StartChange {
    RunRevision,
    ProcessStart,
    Lease,
    Intent,
    Task,
    Agent,
}

impl X6StartChange {
    async fn publish(self, storage: &dyn Storage, lease: &Lease, intent: u64) {
        let lease = lease.clone();
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                match self {
                    Self::RunRevision | Self::ProcessStart => {
                        let row = unit.get(EntityKind::Run, &lease.run)?.unwrap();
                        let Entity::Run(mut run) = row.entity else {
                            unreachable!()
                        };
                        if matches!(self, Self::ProcessStart) {
                            run.process_start = Some("different-synthetic-start".into());
                        }
                        unit.update(Entity::Run(run), row.revision)?;
                    }
                    Self::Lease => {
                        assert_eq!(
                            unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?,
                            lease
                        );
                    }
                    Self::Intent => {
                        let original = unit.get_intent(intent)?.unwrap();
                        assert_eq!(
                            unit.delete_finished_intents(
                                original.done_at.unwrap()
                                    + orch_core::store::intents::DONE_RETENTION_MS,
                                2,
                            )?,
                            1
                        );
                    }
                    Self::Task => {
                        let row = unit.get(EntityKind::Task, &lease.task)?.unwrap();
                        let Entity::Task(mut task) = row.entity else {
                            unreachable!()
                        };
                        task.proof.as_mut().unwrap().branch = Some("orch/crossed-receipt".into());
                        unit.update(Entity::Task(task), row.revision)?;
                    }
                    Self::Agent => {
                        let row = unit.get(EntityKind::Agent, &lease.agent)?.unwrap();
                        let Entity::Agent(mut agent) = row.entity else {
                            unreachable!()
                        };
                        agent.current_task = Some("other-synthetic-task".into());
                        unit.update(Entity::Agent(agent), row.revision)?;
                    }
                }
                Ok(())
            })
            .await
            .unwrap();
    }
}

async fn x6_stored_session(
    storage: &dyn Storage,
) -> orch_core::store::leases::restart::RestartSession {
    storage
        .transaction(caller(), Lane::Entities, |unit| unit.get_restart_session())
        .await
        .unwrap()
        .unwrap()
}

#[tokio::test]
async fn join_e117_unbound_mirror_cannot_enter_local_selection_on_both_ports() {
    for kind in ["sqlite", "file"] {
        let f = Fixture::new(kind).await;
        let workspace = BoundFixture::new();
        let deps = elapsed_stop::dependencies_for(&f, workspace.root.path()).await;
        deps.storage
            .transaction(caller(), Lane::Entities, |unit| {
                let mut agent = orch_core::test_support::make_agent();
                agent.id = "agt_e117".into();
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                unit.create(Entity::Agent(Box::new(agent)))?;
                let mut task = orch_core::test_support::make_task();
                task.id = "tsk_e117_local".into();
                task.status = TaskStatus::Todo;
                task.assignee = None;
                task.attempts = 0;
                unit.create(Entity::Task(Box::new(task.clone())))?;
                task.id = "tsk_e117_mirror".into();
                task.labels.push("remote-ctl:synthetic-unbound".into());
                unit.create(Entity::Task(Box::new(task)))?;
                Ok(())
            })
            .await
            .unwrap();

        for explicit in [false, true] {
            let mut request = Dispatch {
                task: "tsk_e117_local".into(),
                agent: "agt_e117".into(),
                key: format!("e117-{explicit}"),
                explicit,
            };
            let selected = select(&deps, &request).await.unwrap();
            assert!(matches!(selected, Ok(local) if local.task.entity.id() == request.task));
            request.task = "tsk_e117_mirror".into();
            assert!(
                matches!(select(&deps, &request).await, Ok(Err(Blocked::Remote))),
                "E117 inactive mirror admitted as a local task"
            );
        }
        let view = deps.storage.read(caller()).await.unwrap();
        assert!(view.read_leases().await.unwrap().is_empty());
        assert_eq!(view.read_totals().await.unwrap().runs, 0);
        drop(view);
        drop(deps);
        if let Some(sql) = f.sqlite {
            sql.close().await.unwrap();
        }
    }
}

#[tokio::test]
async fn bound_c0_denied_criteria_preserve_review_and_the_worktree() {
    bound_c0_case(true, false, None, false, C0Completion::DeniedCriteria).await;
}

#[tokio::test]
async fn bound_c0_failed_agent_writes_the_exact_retry_and_keeps_the_worktree() {
    bound_c0_case(false, true, None, false, C0Completion::Retry).await;
}

#[tokio::test]
async fn bound_c0_explicit_preapproved_failure_records_one_retry() {
    bound_c0_case(true, true, None, false, C0Completion::Retry).await;
}

#[tokio::test]
async fn bound_c0_automatic_without_preapproval_records_one_retry() {
    bound_c0_case(false, false, None, false, C0Completion::Retry).await;
}

#[tokio::test]
async fn bound_c0_explicit_without_preapproval_records_one_retry() {
    bound_c0_case(true, false, None, false, C0Completion::Retry).await;
}

#[tokio::test]
async fn bound_c0_automatic_denied_criteria_keep_review_and_the_worktree() {
    bound_c0_case(false, false, None, false, C0Completion::DeniedCriteria).await;
}

async fn bound_c0_case(
    explicit: bool,
    preapproved: bool,
    wake: Option<AckWake>,
    x6: bool,
    case: C0Completion,
) {
    use super::super::finish::owner::FinishEvent;
    use crate::container::finish_spool::port::{CriteriaState, DecisionContext};
    use crate::container::held_launch::HoldGate;
    use futures::FutureExt;
    use orch_core::store::request_keys::{KeyCheck, RequestScope};
    use orch_domain::ReviewCriterion;
    use std::os::unix::fs::MetadataExt;
    use std::{panic::AssertUnwindSafe, time::Duration};

    let fixture = BoundFixture::new();
    fixture.init_git();
    let root = fixture.root.path();
    let denied = matches!(case, C0Completion::DeniedCriteria);
    let retries = matches!(case, C0Completion::Retry);
    let retires = preapproved && !retries;
    let check_retention = retries || denied;
    let retry_delay_ms = 10_000;
    if denied {
        use std::os::unix::fs::PermissionsExt;
        let npm = root.join("npm");
        std::fs::write(
            &npm,
            b"#!/bin/sh\nprintf denied > \"$HOME/criterion.denied\"\nexit 1\n",
        )
        .unwrap();
        std::fs::set_permissions(&npm, std::fs::Permissions::from_mode(0o700)).unwrap();
    }
    let fixture_prompt = "exact synthetic X6 prompt λ";
    if retries {
        std::fs::write(
            root.join(".orchestry/config.yml"),
            "scheduling:\n  max_concurrent_agents: 2\n  retry_base_delay_ms: 10000\n  retry_max_delay_ms: 300000\n",
        )
        .unwrap();
    }
    if x6 {
        std::fs::write(root.join(".orchestry/config.yml"), format!(
            "scheduling:\n  max_concurrent_agents: 2\nprompt:\n  template: '{fixture_prompt}'\n",
        )).unwrap();
    }
    let mut confirmed_start_intent = None;
    let canary = root.join("outside");
    std::fs::write(&canary, b"unchanged").unwrap();
    let (gate, mut held) = HoldGate::new();
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    let native_session = Arc::new(std::sync::OnceLock::new());
    let x6_finish = x6.then(|| Arc::new(X6Finish::new()));
    let intent_read = Arc::new(std::sync::Mutex::new(None));
    let mut intent_reap = None;
    let mut matched_intent = None;
    let mut x6_start = None;
    let (spool_send, x6_spool) = oneshot::channel();
    if let Some(cut) = &x6_finish {
        let cut = cut.clone();
        let intent_read = intent_read.clone();
        *fixture.probe.install.lock().unwrap() = Some(Box::new(move |deps, spool| {
            assert!(spool_send.send(spool.clone()).is_ok());
            deps.storage = Arc::new(X6FinishStore {
                inner: deps.storage.clone(),
                cut,
                intent_read,
            });
            spool
        }));
    }
    *fixture.probe.observe.lock().unwrap() = Some(Box::new({
        let observed = observed.clone();
        let x6_finish = x6_finish.clone();
        let native_session = native_session.clone();
        move |runtime| {
            assert_eq!(runtime.deps.caller, caller());
            let authority = runtime.authority.as_ref().unwrap();
            assert!(authority.storage(&caller()).is_ok());
            let mut crossed = caller();
            crossed.principal = orch_core::store::Principal::Owner {
                identity: "other-owner".into(),
            };
            assert!(matches!(
                authority.storage(&crossed),
                Err(StoreError::StaleEpoch)
            ));
            crossed = caller();
            crossed.project = "other-project".into();
            assert!(matches!(
                authority.storage(&crossed),
                Err(StoreError::StaleEpoch)
            ));
            assert!(authority.sample().is_ok());
            assert!(!authority.stopped());
            native_session.set(authority.session.clone()).unwrap();
            *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new(move |event| {
                if let Some(cut) = &x6_finish
                    && let FinishEvent::Published(record) = &event
                    && record.outcome.status == RunStatus::Succeeded
                    && record.policy.remove_workspace
                {
                    assert!(cut.record.set(record.clone()).is_ok());
                }
                observed.lock().unwrap().push(event);
            }));
        }
    }));
    let ack_fault = wake.map(|wake| (disposal::BoundAck::inject(&fixture.probe), wake));
    let (owner, writer) = fixture.build(Some(gate)).await;
    if let Some(cut) = &x6_finish {
        assert!(cut.writer.set(writer.clone()).is_ok());
    }

    owner.storage.transaction(caller(), Lane::Entities, move |unit| {
        let mut task = orch_core::test_support::make_task();
        task.id = ORIGINAL_TASK.into();
        task.status = TaskStatus::Todo;
        task.assignee = None;
        task.attempts = 0;
        if denied {
            task.review_criteria = Some(vec![ReviewCriterion::Lint]);
        }
        if retries {
            task.max_attempts = 3;
        }
        task.workspace_mode = Some(orch_domain::WorkspaceMode::Worktree);
        unit.create(Entity::Task(Box::new(task)))?;
        let mut agent = orch_core::test_support::make_agent();
        agent.id = child_request(ORIGINAL_TASK).agent;
        agent.status = orch_domain::AgentStatus::Idle;
        agent.current_task = None;
        agent.adapter = "shell".into();
        agent.config.approval_policy = Some(ApprovalPolicy::Auto);
        agent.config.command = Some(r#"
printf body > child-output
/usr/bin/git add child-output
/usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m child >/dev/null || exit 71
printf '%s\n' "$$" >> "$HOME/child.starts"
printf ready > "$HOME/child.ready"
for attempt in $(/usr/bin/seq 1 15000); do
    if [ -f "$HOME/child.exit" ]; then
        printf 'joined output\n'
        IFS= read -r code < "$HOME/child.exit" || code=0
        exit "$code"
    fi
    /bin/sleep 0.04
done
exit 72"#.into());
        unit.create(Entity::Agent(Box::new(agent)))?;
        unit.create(Entity::Config(orch_core::store::ConfigEntry {
            key: "preapproval".into(),
            value: preapproved.to_string(),
        }))?;
        Ok(())
    }).await.unwrap();

    let request = || {
        let mut request = child_request(ORIGINAL_TASK);
        request.explicit = explicit;
        request
    };
    let child = observe_child(&fixture.probe, ORIGINAL_TASK);
    let scenario = AssertUnwindSafe(async {
        let job = owner.lifecycle.dispatch(request()).await.unwrap();
        let control = child.control.await.unwrap();
        let ack = held.recv().await.unwrap();
        let identity = ack.identity.clone();
        assert!(!root.join("child.ready").exists());
        let reap_faults = ack.reap_faults();
        if x6 {
            let view = owner.storage.read(caller()).await.unwrap();
            let claim = view.read_lease(ORIGINAL_TASK).await.unwrap().unwrap();
            let [intent] = view.read_pending_intents(0, 2).await.unwrap().try_into()
                .expect("one original ProcessStart intent");
            let agent = view.get(EntityKind::Agent, &claim.agent).await.unwrap();
            let intent_ticket = if matches!(case, C0Completion::ReadStartIntent(_)) {
                let original = request();
                assert_eq!(claim.task, original.task);
                assert_eq!(claim.agent, original.agent);
                assert_eq!(intent.payload, orch_core::store::intents::IntentPayload::ProcessStart { run: claim.run.clone() });
                assert_eq!(intent.done_at, None);
                assert_eq!(view.read_intent(intent.id).await.unwrap().as_ref(), Some(&intent));
                assert_eq!(reap_faults.unproved().as_slice(), std::slice::from_ref(&identity));
                let scope = RequestScope::of(&caller(), &original.key).unwrap();
                let digest = request_hash(&Dispatch {
                    task: original.task, agent: original.agent, key: original.key, explicit: original.explicit,
                }).unwrap();
                Some((scope, digest))
            } else {
                None
            };
            drop(view);
            let cut = Arc::new(start::X6Start {
                process: identity.clone(),
                claim,
                readback: Default::default(),
                confirm: tokio::sync::Semaphore::new(0),
            });
            x6_start = Some(cut.clone());
            *control.seams.x6_start.lock().unwrap() = Some(cut.clone());
            let stored_ticket = || {
                let (scope, digest) = intent_ticket.clone().unwrap();
                owner.storage.transaction(caller(), Lane::Entities, move |unit|
                    unit.check_request_key(&scope, "run.start", &digest, FixedClock::new().now_ms())
                )
            };
            if intent_ticket.is_some() {
                assert_eq!(stored_ticket().await.unwrap(), KeyCheck::Replay(cut.claim.run.clone()));
            }
            ack.proceed();
            cut.readback.notified().await;
            assert!(!root.join("child.starts").exists());
            assert!(reap_faults.release_frames().is_empty());
            assert!(!root.join("child.ready").exists());
            let committed = owner.storage.read(caller()).await.unwrap();
            let row = committed.get(EntityKind::Run, &cut.claim.run).await.unwrap().unwrap();
            let Entity::Run(running) = row.entity else { unreachable!() };
            assert_eq!((running.status, running.pid, running.process_start.as_deref()),
                (RunStatus::Running, Some(identity.pid), Some(identity.start.as_str())));
            assert_eq!(running.prompt.as_bytes(), fixture_prompt.as_bytes(), "X6 durable Running prompt differs from the independent input");
            let hash = BlobHash::of(fixture_prompt.as_bytes());
            let bytes = regressions::read_bound_prompt_blob(root, &hash);
            assert_eq!(bytes.len(), fixture_prompt.len());
            assert_eq!(bytes, fixture_prompt.as_bytes());
            eprintln!("X6 start identity={identity:?} run={} lineage={} epoch={}; prompt bytes={} sha256={hash}",
                cut.claim.run, cut.claim.lineage, cut.claim.epoch, bytes.len());
            let mut done: orch_core::store::intents::Intent = intent;
            done.done_at = Some(done.created_at);
            assert_eq!(committed.read_intent(done.id).await.unwrap().as_ref(), Some(&done),
                "X6 durable ProcessStart completion differs from the original intent");
            assert_eq!(committed.read_lease(ORIGINAL_TASK).await.unwrap().as_ref(), Some(&cut.claim));
            assert_eq!(committed.get(EntityKind::Agent, &cut.claim.agent).await.unwrap(), agent);
            if let C0Completion::ReadStartIntent(response) = case {
                use super::super::assembly::typed::{Finish, Settled};

                let before = x6_start_rows(committed.as_ref(), &cut.claim, done.id).await;
                drop(committed);
                let (_, digest) = intent_ticket.as_ref().unwrap();
                assert_eq!(stored_ticket().await.unwrap(), KeyCheck::Replay(cut.claim.run.clone()));
                let offered = response.offer(&done);
                let selected = Arc::new(regressions::X6IntentRead::new(done.clone(), offered.clone()));
                assert!(intent_read.lock().unwrap().replace(selected.clone()).is_none());
                eprintln!("X6 {response:?} intent read simulation, original={done:?}, offered={offered:?}, ticket={digest}");

                if response == X6IntentResponse::Matched {
                    matched_intent = Some((selected, before));
                    confirmed_start_intent = Some(done);
                    cut.confirm.add_permits(1);
                } else {
                    intent_reap = Some(reap_faults.clone());
                    reap_faults.pause_settle(SettleStage::BeforeProof);
                    cut.confirm.add_permits(1);
                    let wait_for_reap = async {
                        while reap_faults.settle_paused_at() != Some(SettleStage::BeforeProof) {
                            tokio::task::yield_now().await;
                        }
                    };
                    let mut completion = std::pin::pin!(job.wait());
                    tokio::select! {
                        biased;
                        Ok((lease, proof)) = child.proof => {
                            selected.assert_once();
                            assert_eq!(lease, cut.claim);
                            assert_eq!(proof.unwrap().identity(), &identity);
                            assert_eq!(reap_faults.release_frames().as_slice(), std::slice::from_ref(&identity));
                            panic!("X6 {response:?} corrected read admitted the original child");
                        }
                        result = &mut completion => panic!("X6 {response:?} answered before the exact reap proof: {result:?}"),
                        () = wait_for_reap => {}
                    }
                    selected.assert_once();
                    assert!(intent_read.lock().unwrap().is_none());
                    assert_eq!(reap_faults.unproved().as_slice(), std::slice::from_ref(&identity));
                    assert!(reap_faults.release_frames().is_empty());
                    assert!(!root.join("child.starts").exists());
                    assert!(!root.join("child.ready").exists());
                    assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
                    let after = owner.storage.read(caller()).await.unwrap();
                    assert_eq!(x6_start_rows(after.as_ref(), &cut.claim, done.id).await, before,
                        "X6 simulated intent mismatch changed the committed receipt");
                    if response == X6IntentResponse::Identity {
                        assert_eq!(after.read_intent(offered.id).await.unwrap(), None);
                    }
                    drop(after);
                    eprintln!("X6 {response:?}: one selected read, exact committed rows retained, original child awaiting reap proof with zero release frames and markers");
                    reap_faults.resume_reap();
                    let typed = completion.await.unwrap().typed();
                    // The refused receipt is settled by its finish (E753 O-1):
                    // before, the typed start refusal was the worker's own
                    // failure and counted as one.
                    assert!(
                        matches!(typed, Settled::Finished(Finish::Committed)),
                        "X6 {response:?}: {typed:?}"
                    );
                    assert!(reap_faults.unproved().is_empty());
                    assert!(reap_faults.release_frames().is_empty());
                    assert!(!root.join("child.starts").exists());
                    assert!(!root.join("child.ready").exists());
                    let joined = owner.lifecycle.drain().await;
                    assert_eq!(joined.failed(), 0);
                    let after = owner.storage.read(caller()).await.unwrap();
                    assert_eq!(after.read_intent(done.id).await.unwrap(), Some(done));
                    assert_eq!(stored_ticket().await.unwrap(), KeyCheck::Replay(cut.claim.run.clone()));
                    let Entity::Run(run) = after.get(EntityKind::Run, &cut.claim.run).await.unwrap().unwrap().entity else {
                        panic!("X6 {response:?}: run row")
                    };
                    assert_eq!(run.status, RunStatus::Failed, "X6 {response:?}");
                    assert!(run.error.as_deref().is_some_and(|error| error.ends_with("synthetic lost publication receipt")), "X6 {response:?}: {run:?}");
                    assert_eq!(after.read_lease(&cut.claim.task).await.unwrap(), None);
                    drop(after);
                    eprintln!("X6 {response:?}: settled failure, exact original intent and ticket at join, no unproved child; {typed:?}");
                    return;
                }
            } else {
            if let C0Completion::RejectedStart(change) = case {
                use super::super::assembly::typed::{Failure, Finish, Phase, Settled, Start, Store};
                let before = x6_start_rows(committed.as_ref(), &cut.claim, done.id).await;
                drop(committed);
                change.publish(owner.storage.as_ref(), &cut.claim, done.id).await;
                let changed = owner.storage.read(caller()).await.unwrap();
                let after = x6_start_rows(changed.as_ref(), &cut.claim, done.id).await;
                let mut expected = before.clone();
                match change {
                    X6StartChange::RunRevision | X6StartChange::ProcessStart => {
                        let row = expected.0.as_mut().unwrap();
                        row.revision = row.revision.next().unwrap();
                        if matches!(change, X6StartChange::ProcessStart) {
                            let Entity::Run(run) = &mut row.entity else { unreachable!() };
                            run.process_start = Some("different-synthetic-start".into());
                        }
                    }
                    X6StartChange::Lease => expected.1 = None,
                    X6StartChange::Intent => expected.2 = None,
                    X6StartChange::Task => {
                        let row = expected.3.as_mut().unwrap();
                        row.revision = row.revision.next().unwrap();
                        let Entity::Task(task) = &mut row.entity else { unreachable!() };
                        task.proof.as_mut().unwrap().branch = Some("orch/crossed-receipt".into());
                    }
                    X6StartChange::Agent => {
                        let row = expected.4.as_mut().unwrap();
                        row.revision = row.revision.next().unwrap();
                        let Entity::Agent(agent) = &mut row.entity else { unreachable!() };
                        agent.current_task = Some("other-synthetic-task".into());
                    }
                }
                assert_ne!(before, expected);
                assert_eq!(after, expected, "X6 {change:?} crossed more than its selected durable row");
                assert_eq!(&x6_stored_session(owner.storage.as_ref()).await, native_session.get().unwrap());
                drop(changed);
                cut.confirm.add_permits(1);
                let completion = tokio::select! {
                    Ok(_) = child.proof => panic!("X6 {change:?} admitted mismatched start custody"),
                    completion = job.wait() => completion.unwrap(),
                };
                let typed = completion.typed();
                let view = owner.storage.read(caller()).await.expect("read after the start answer");
                let settled = x6_start_rows(view.as_ref(), &cut.claim, done.id).await;
                match &typed {
                    Settled::Finished(Finish::Committed) if !matches!(change, X6StartChange::Agent) => {
                        let Some(Record { entity: Entity::Run(run), .. }) = &settled.0 else {
                            panic!("X6 {change:?}: expected the failed run");
                        };
                        assert_eq!(run.status, RunStatus::Failed, "X6 {change:?}: {run:?}");
                        assert!(run.error.as_deref().is_some_and(|error| error.ends_with("synthetic lost publication receipt")), "X6 {change:?}: {run:?}");
                        assert_eq!(settled.1, None, "X6 {change:?}: settled failure released the lease");
                    }
                    Settled::Failed(Failure::UnconfirmedStart { start, .. })
                        if !matches!(change, X6StartChange::Agent)
                            && matches!(start.as_ref(), Start::AfterClaim {
                                phase: Phase::CommitUnknown, cause, cleanup: None, delivery_cleanup: None,
                            } if matches!(cause.as_ref(), Start::Store(Store::Backend(_)))) => {
                            assert_eq!(settled, expected, "X6 {change:?}: unconfirmed start did not settle");
                        }
                    // The agent no longer names this task, so the finish cannot
                    // apply in full. The R41 closure cancels the run and releases
                    // the claim, writes neither task nor agent, and is no settled
                    // failure: the start stays the worker's error.
                    Settled::Failed(Failure::Start(start))
                        if matches!(change, X6StartChange::Agent)
                            && matches!(start, Start::AfterClaim {
                                phase: Phase::CommitUnknown, cause, cleanup: None, delivery_cleanup: None,
                            } if matches!(cause.as_ref(), Start::Store(Store::Backend(_)))) => {
                            let mut closed = expected.clone();
                            let row = closed.0.as_mut().expect("X6 Agent: the claimed run row");
                            row.revision = row.revision.next().expect("one closing revision");
                            let Entity::Run(run) = &mut row.entity else { unreachable!() };
                            let Some(Record { entity: Entity::Run(stored), .. }) = &settled.0 else {
                                panic!("X6 Agent: expected the closed run");
                            };
                            assert!(stored.finished_at.is_some(), "X6 Agent: {stored:?}");
                            run.status = RunStatus::Cancelled;
                            run.finished_at = stored.finished_at.clone();
                            run.error = Some("supervised process ended; finish requires recovery".into());
                            run.error_kind = None;
                            closed.1 = None;
                            assert_eq!(settled, closed, "X6 Agent: closure footprint");
                            assert_eq!(view.read_retry(&cut.claim.task).await.expect("read the retry row"), None);
                        }
                    other => panic!("X6 {change:?} failed outside fresh receipt reconciliation: {other:?}"),
                }
                drop(view);
                assert!(reap_faults.release_frames().is_empty());
                assert!(reap_faults.unproved().is_empty());
                assert!(!root.join("child.starts").exists());
                eprintln!("X6 {change:?}: exact changed durable state, fresh receipt rejected, no release and no unproved child; {typed:?}");
                return;
            }
            let session = native_session.get().unwrap();
            let lease = cut.claim.clone();
            let binding = owner.storage.transaction(caller(), Lane::Entities, {
                let lease = lease.clone();
                move |unit| Ok(unit.get_restart_binding(&lease.task)?.unwrap())
            }).await.unwrap();
            assert_eq!(binding.lease, lease);
            assert_eq!(binding.session, session.sequence);
            let mut crossed_session = session.clone();
            crossed_session.sequence = crossed_session.sequence.checked_add(1).unwrap();
            let mut crossed_fence = lease.clone();
            crossed_fence.epoch = crossed_fence.epoch.checked_add(1).unwrap();
            for (field, offered_session, offered_lease) in [
                ("session", crossed_session, lease.clone()),
                ("fence", session.clone(), crossed_fence),
            ] {
                let evidence = binding.evidence.clone();
                let refusal = owner.storage.transaction(caller(), Lane::Entities, move |unit|
                    unit.renew_restart_binding(
                        &offered_session, &offered_lease, &evidence, FixedClock::new().now_ms()
                    )
                ).await;
                assert!(matches!(refusal, Err(StoreError::StaleEpoch)),
                    "X6 crossed {field} candidate reached restart renewal: {refusal:?}");
                let task = lease.task.clone();
                let current = owner.storage.transaction(caller(), Lane::Entities, move |unit|
                    unit.get_restart_binding(&task)
                ).await.unwrap();
                assert_eq!(current.as_ref(), Some(&binding));
                assert_eq!(&x6_stored_session(owner.storage.as_ref()).await, session);
                assert!(reap_faults.release_frames().is_empty());
                eprintln!("X6 crossed {field} candidate refused with durable binding and stored session unchanged");
            }
            confirmed_start_intent = Some(done);
            cut.confirm.add_permits(1);
            }
        } else {
            ack.proceed();
        }
        let (lease, proof) = child.proof.await.unwrap();
        let proof = proof.unwrap();
        assert_eq!(proof.identity(), &identity);
        if let Some((selected, before)) = matched_intent.take() {
            selected.assert_once();
            assert!(intent_read.lock().unwrap().is_none());
            assert_eq!(reap_faults.release_frames().as_slice(), std::slice::from_ref(&identity));
            let after = owner.storage.read(caller()).await.unwrap();
            assert_eq!(x6_start_rows(after.as_ref(), &lease, confirmed_start_intent.as_ref().unwrap().id).await, before);
            eprintln!("X6 matched intent: one selected read, exact committed rows retained, one original child release");
        }
        let session = native_session.get().unwrap();
        let durable_session = owner.storage.transaction(caller(), Lane::Entities, |unit| {
            unit.get_restart_session()
        }).await.unwrap().unwrap();
        assert_eq!(&durable_session, session, "S3 native binding disagrees with the exact stored session");
        assert_eq!(lease.lineage, session.lineage, "S3 original lease used a different session lineage");
        marker(root, "child.ready", b"ready").await;
        if x6 {
            assert_eq!(
                std::fs::read_to_string(root.join("child.starts")).unwrap(),
                format!("{}\n", identity.pid),
                "X6 must observe exactly one child-authored start marker for the original PID"
            );
        }

        let request = request();
        let hash = request_hash(&Dispatch {
            task: request.task.clone(),
            agent: request.agent.clone(),
            key: request.key.clone(),
            explicit: request.explicit,
        }).unwrap();
        let scope = RequestScope::of(&caller(), &request.key).unwrap();
        let before = owner.storage.read(caller()).await.unwrap();
        let run = before.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
        let Entity::Run(running) = &run.entity else { unreachable!() };
        assert_eq!(running.status, RunStatus::Running);
        assert_eq!(running.process_start.as_deref(), Some(identity.start.as_str()));
        let workspace = std::path::PathBuf::from(&running.workspace_path);
        assert!(workspace.is_dir());
        let workspace_identity = if check_retention {
            assert_eq!(
                (running.task_id.as_str(), running.agent_id.as_str(), running.attempt),
                (request.task.as_str(), request.agent.as_str(), 1),
            );
            assert!(matches!(
                before.get(EntityKind::Config, "preapproval").await.unwrap().unwrap().entity,
                Entity::Config(config) if config.value == preapproved.to_string()
            ));
            assert_eq!(reap_faults.release_frames().as_slice(), std::slice::from_ref(&identity));
            assert_eq!(std::fs::read_to_string(root.join("child.starts")).unwrap(), format!("{}\n", identity.pid));
            assert_eq!(std::fs::read(workspace.join("child-output")).unwrap(), b"body");
            let dir = std::fs::symlink_metadata(&workspace).unwrap();
            Some((dir.dev(), dir.ino()))
        } else {
            None
        };
        assert_eq!(
            owner.storage.transaction(caller(), Lane::Entities, move |unit| {
                unit.check_request_key(&scope, "run.start", &hash, FixedClock::new().now_ms())
            }).await.unwrap(),
            KeyCheck::Replay(lease.run.clone()),
        );
        let replay = owner.lifecycle.dispatch(request).await.unwrap().wait().await.unwrap();
        assert!(replay.replayed(), "{replay:?}");
        let mut changed = child_request(ORIGINAL_TASK);
        changed.explicit = !explicit;
        assert!(owner.lifecycle.dispatch(changed).await.is_err());
        let still = owner.storage.read(caller()).await.unwrap();
        assert_eq!(still.get(EntityKind::Run, &lease.run).await.unwrap(), Some(run));
        assert_eq!(still.read_leases().await.unwrap().len(), 1);
        assert!(observed.lock().unwrap().is_empty());
        assert_eq!(still.read_totals().await.unwrap().runs, 0);
        drop(before);
        drop(still);

        std::fs::write(root.join("child.exit"), if retries { b"9\n" } else { b"0\n" }).unwrap();
        if let Some((fault, wake)) = &ack_fault {
            fault.first().await;
            assert!(workspace.is_dir());
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 1);
            assert!(matches!(observed.lock().unwrap().as_slice(), [
                FinishEvent::Published(_), FinishEvent::SettlementConsumed(_),
            ]));
            fault.release();
            fault.retry_refused().await;
            assert!(workspace.is_dir());
            assert!(matches!(observed.lock().unwrap().as_slice(), [
                FinishEvent::Published(_), FinishEvent::SettlementConsumed(_),
                FinishEvent::Ack(_, Err(FinishFailure::Spool(_))),
                FinishEvent::CoordinatorReturn(_, Err(FinishFailure::Spool(_))),
                FinishEvent::AckRetry(_, _), FinishEvent::Ack(_, Err(FinishFailure::Spool(_))),
            ]));
            tokio::time::pause();
            let frozen = tokio::time::Instant::now();
            match wake {
                AckWake::Timer => tokio::time::advance(Duration::from_millis(101)).await,
                AckWake::Replay => {
                    let repeat = owner.lifecycle.dispatch(child_request(ORIGINAL_TASK));
                    tokio::pin!(repeat);
                    let expiry = std::time::Instant::now() + HANG_GUARD;
                    let job = loop {
                        if let std::task::Poll::Ready(job) = futures::poll!(&mut repeat) {
                            break job.unwrap();
                        }
                        assert!(std::time::Instant::now() < expiry, "ack wake: replay receipt missing");
                        tokio::task::yield_now().await;
                    };
                    assert!(job.wait().await.unwrap().replayed());
                    let removed = fault.removed();
                    tokio::pin!(removed);
                    while futures::poll!(&mut removed).is_pending() {
                        assert!(std::time::Instant::now() < expiry, "ack wake: real replay did not remove the exact spool entry");
                        tokio::task::yield_now().await;
                    }
                    assert_eq!(tokio::time::Instant::now(), frozen);
                }
            }
            tokio::time::resume();
        }
        if denied {
            let criterion = held.recv().await.unwrap();
            assert_ne!(criterion.identity, identity);
            assert!(!root.join("criterion.denied").exists());
            criterion.proceed();
        }
        let completion = job.wait();
        tokio::pin!(completion);
        if let Some(cut) = &x6_finish {
            tokio::select! {
                _ = cut.readback.notified() => {}
                answer = &mut completion => panic!("X6 original returned without selected finish evidence: {answer:?}"),
            }
            let missing = owner.storage.read(caller()).await.unwrap();
            let row = missing.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
            assert!(matches!(row.entity, Entity::Run(run) if run.status == RunStatus::Running
                && run.pid == Some(identity.pid) && run.process_start.as_deref() == Some(identity.start.as_str())));
            assert!(missing.read_lease(ORIGINAL_TASK).await.unwrap().is_some_and(|held| start::same_lease(&held, &lease)));
            assert_eq!(missing.read_totals().await.unwrap().runs, 0);
            assert_eq!(cut.executions.load(Ordering::SeqCst), 1);
            let record = cut.record.get().unwrap();
            let start_intent = confirmed_start_intent.as_ref().unwrap();
            assert_eq!(missing.read_intent(start_intent.id).await.unwrap().as_ref(), Some(start_intent));
            assert!(!missing.read_pending_intents(0, 16).await.unwrap().iter().any(|intent|
                matches!(&intent.payload, orch_core::store::intents::IntentPayload::WorkspaceRemove { task } if task == ORIGINAL_TASK)));
            let held_output = missing.read_events(&lease.run, 0, 100).await.unwrap();
            assert!(held_output.iter().any(|event| event.event.data.to_string().contains("joined output")));
            eprintln!("X6 held finish readback: start intent={} durable event tail={:?}",
                start_intent.id, held_output.last().map(|event| event.seq));
            assert_eq!(
                record.last_event_number, held_output.last().map(|event| event.seq),
                "X6 persisted finish watermark differs from the independent durable event tail"
            );
            assert!(record.event_gaps.is_empty());
            let name = finish_file_name(&record.project, &record.run);
            let envelope = root.join("data/spool/finish").join(name);
            let bytes = std::fs::read(&envelope).unwrap();
            let spool = x6_spool.await.unwrap();
            let checked = spool.select_exact(record.clone()).await
                .expect("X6 checked spool rejected the selected persisted finish")
                .expect("X6 persisted finish unavailable before readback");
            assert!(matches!(checked.record(),
                crate::container::finish_spool::port::StoredFinish::V2(body) if body.as_ref() == record));
            drop(checked);
            use crate::container::finish_spool::port::SpoolError;
            let mut wrong_lineage = record.clone();
            wrong_lineage.lineage = "different-synthetic-lineage".into();
            let mut wrong_epoch = record.clone();
            wrong_epoch.epoch = wrong_epoch.epoch.checked_add(1).unwrap();
            let mut wrong_task = record.clone();
            wrong_task.task = "different-synthetic-task".into();
            let mut wrong_agent = record.clone();
            wrong_agent.agent = "different-synthetic-agent".into();
            for (field, candidate) in [
                ("lineage", wrong_lineage), ("epoch", wrong_epoch),
                ("task", wrong_task), ("agent", wrong_agent),
            ] {
                assert!(matches!(spool.select_exact(candidate).await, Err(SpoolError::Conflict)),
                    "X6 crossed checked finish {field} did not conflict");
            }
            let mut longer = bytes.clone();
            longer.push(b' ');
            assert_eq!(serde_json::from_slice::<serde_json::Value>(&longer).unwrap(),
                serde_json::from_slice::<serde_json::Value>(&bytes).unwrap());
            std::fs::write(&envelope, &longer).unwrap();
            let length_conflict = spool.select_exact(record.clone()).await;
            let actual_longer = std::fs::read(&envelope).unwrap();
            std::fs::write(&envelope, &bytes).unwrap();
            assert_eq!(actual_longer, longer);
            assert!(matches!(length_conflict, Err(SpoolError::Conflict)),
                "X6 checked selection accepted changed stored envelope length");
            assert_eq!(std::fs::read(&envelope).unwrap(), bytes);
            assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
            let still_unsettled = owner.storage.read(caller()).await.unwrap();
            assert_eq!(x6_start_rows(still_unsettled.as_ref(), &lease, start_intent.id).await,
                x6_start_rows(missing.as_ref(), &lease, start_intent.id).await,
                "X6 checked candidate conflicts changed durable evidence");
            drop(spool);
            eprintln!("X6 checked finish candidate conflicts and stored length conflict; restored length={} sha256={}", bytes.len(), BlobHash::of(&bytes));
            assert!(matches!(observed.lock().unwrap().as_slice(), [FinishEvent::Published(_)]));
            assert_eq!(reap_faults.release_frames().as_slice(), std::slice::from_ref(&identity));
            cut.confirm.add_permits(1);
        }
        let completed = completion.await.unwrap();
        if let Some(cut) = &x6_finish {
            assert_eq!(cut.executions.load(Ordering::SeqCst), 2);
            assert_eq!(&x6_stored_session(owner.storage.as_ref()).await, session);
            let release_frames = reap_faults.release_frames();
            assert_eq!(release_frames.as_slice(), std::slice::from_ref(&identity), "X6 exact physical release count");
        }
        assert!(!completed.failed() && !completed.blocked(), "{completed:?}");
        let report = owner.lifecycle.drain().await;
        assert_eq!(report.completed(), 1);
        let after = owner.storage.read(caller()).await.unwrap();
        let terminal = after.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
        let Entity::Run(terminal_run) = terminal.entity else { unreachable!() };
        let expected_run = if retries { RunStatus::Failed } else { RunStatus::Succeeded };
        assert_eq!(terminal_run.status, expected_run, "C0 durable run branch");
        let task = after.get(EntityKind::Task, ORIGINAL_TASK).await.unwrap().unwrap();
        let Entity::Task(task) = task.entity else { unreachable!() };
        let expected = match case {
            C0Completion::Retry => TaskStatus::Retrying,
            _ if retires => TaskStatus::Done,
            _ => TaskStatus::Review,
        };
        assert_eq!(task.status, expected, "C0 durable task policy branch");
        assert_eq!(task.attempts, 1);
        let retry = after.read_retry(ORIGINAL_TASK).await.unwrap();
        if denied {
            assert_eq!(std::fs::read(root.join("criterion.denied")).unwrap(), b"denied");
            let [criterion] = task.review_results.as_deref().unwrap() else {
                panic!("C0 requires exactly one durable denied criterion");
            };
            assert_eq!(criterion.criterion, ReviewCriterion::Lint);
            assert!(!criterion.passed, "C0 denied criterion acquired approval");
        }
        assert!(after.read_lease(ORIGINAL_TASK).await.unwrap().is_none());
        assert_eq!(after.read_totals().await.unwrap().runs, 1);
        assert!(after.read_run_result(&lease.run).await.unwrap().is_none());
        let output = after.read_events(&lease.run, 0, 100).await.unwrap();
        assert!(output.iter().any(|entry| entry.event.data.to_string().contains("joined output")));
        if let Some(intent) = &confirmed_start_intent {
            assert_eq!(after.read_intent(intent.id).await.unwrap().as_ref(), Some(intent));
            let terminal = after.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
            assert!(matches!(terminal.entity, Entity::Run(run) if run.prompt.as_bytes() == fixture_prompt.as_bytes()));
        }
        assert!(output.windows(2).all(|pair| pair[0].seq.checked_add(1) == Some(pair[1].seq)));
        let pending = after.read_pending_intents(0, 16).await.unwrap();
        assert!(
            !pending.iter().any(|intent| matches!(
                &intent.payload,
                orch_core::store::intents::IntentPayload::WorkspaceRemove { task }
                    if task == ORIGINAL_TASK
            )),
            "C0 committed finish left the exact disposal intent open after coordinator quiescence"
        );
        assert_eq!(workspace.is_dir(), !retires);
        assert_eq!(root.join("child-output").is_file(), retires);
        if let Some(workspace_identity) = workspace_identity {
            let dir = std::fs::symlink_metadata(&workspace).unwrap();
            assert_eq!((dir.dev(), dir.ino()), workspace_identity, "C0 exact native worktree identity");
            assert_eq!(std::fs::read(workspace.join("child-output")).unwrap(), b"body");
            assert!(reap_faults.unproved().is_empty());
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 1);
            assert_eq!(terminal_run.attempt, 1);
            let Entity::Agent(agent) = after.get(EntityKind::Agent, &lease.agent).await.unwrap().unwrap().entity else {
                unreachable!()
            };
            assert_eq!(agent.status, orch_domain::AgentStatus::Idle);
            assert!(agent.current_task.is_none());
            assert_eq!(
                (agent.stats.total_runs, agent.stats.tasks_completed, agent.stats.tasks_failed),
                (1, u64::from(denied), u64::from(retries)),
            );
            let totals = after.read_totals().await.unwrap();
            assert_eq!((totals.runs, totals.tasks_completed, totals.tasks_failed), (1, u64::from(denied), 0));
            let page = after.read_retries(None, 2).await.unwrap();
            assert!(page.next.is_none());
            assert_eq!(page.rows.first(), retry.as_ref());
            assert_eq!(page.rows.len(), usize::from(retries));
        }
        let trace = observed.lock().unwrap().clone();
        if let Some(cut) = &x6_finish {
            let record = cut.record.get().unwrap();
            assert_eq!(
                record.last_event_number, output.last().map(|event| event.seq),
                "X6 post-B7 event reader disagrees with the exact persisted watermark"
            );
        }
        assert_eq!(
            trace.iter().filter(|event| matches!(event,
                FinishEvent::SettlementConsumed(record) if record.run == lease.run)).count(),
            1,
            "C0 requires exactly one native B7 delivery for the original run"
        );
        let retirement = if let Some((fault, _)) = &ack_fault {
            fault.verify(&lease.run);
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 1);
            let [
                FinishEvent::Published(published), FinishEvent::SettlementConsumed(delivered),
                FinishEvent::Ack(_, Err(FinishFailure::Spool(_))),
                FinishEvent::CoordinatorReturn(_, Err(FinishFailure::Spool(_))),
                FinishEvent::AckRetry(_, first), FinishEvent::Ack(_, Err(FinishFailure::Spool(_))),
                FinishEvent::AckRetry(_, second), FinishEvent::Ack(acknowledged, Ok(())),
                FinishEvent::AckRetryReturned(returned, intent), FinishEvent::Forgot(run, forgotten),
            ] = trace.as_slice() else { panic!("ack-only handoff transcript: {trace:?}") };
            assert_eq!((first, second, intent), (forgotten, forgotten, forgotten));
            assert_eq!(run, &lease.run);
            assert_eq!((published, delivered, acknowledged), (returned, returned, returned));
            assert!(owner.lifecycle.dispatch(child_request(ORIGINAL_TASK)).await.unwrap().wait().await.unwrap().replayed());
            assert_eq!(observed.lock().unwrap().len(), trace.len());
            eprintln!("D5: one finish delivery, three exact ack attempts, ack retry returned before retirement");
            &trace[9..]
        } else {
            assert!(matches!(&trace[..4], [
                FinishEvent::Published(published),
                FinishEvent::SettlementConsumed(delivered),
                FinishEvent::Ack(acknowledged, Ok(())),
                FinishEvent::CoordinatorReturn(returned, Ok(Disposition::Committed)),
            ] if [published, delivered, acknowledged, returned].iter().all(|record| {
                record.run == lease.run && record.task == lease.task && record.agent == lease.agent
                    && record.lineage == lease.lineage && record.epoch == lease.epoch
            })));
            &trace[4..]
        };
        let FinishEvent::Published(record) = &trace[0] else { unreachable!() };
        assert_eq!(record.outcome.status, expected_run);
        if denied {
            assert!(matches!(&record.policy.decision,
                Some(DecisionContext::Criteria { configuration, observation })
                    if configuration == &[ReviewCriterion::Lint]
                        && observation.state == CriteriaState::Observed
                        && observation.results.as_slice() == [crate::container::finish_spool::port::CriterionOutcome {
                            criterion: ReviewCriterion::Lint,
                            passed: false,
                        }]), "C0 denied criteria provenance");
            assert_eq!(record.policy.completion_override, Some(TaskStatus::Review));
            assert!(!record.policy.remove_workspace);
        }
        if retries {
            let retry = retry.expect("C0 failed child did not leave its durable retry");
            let sampled = record.policy.retry.as_ref().unwrap();
            assert_eq!(record.policy.now_ms, FixedClock::new().now_ms());
            assert_eq!(sampled.next_attempt, 2);
            assert_eq!(sampled.sampled_delay_ms, retry_delay_ms);
            assert_eq!(retry.due_at, FixedClock::new().now_ms() + i64::try_from(retry_delay_ms).unwrap());
            assert_eq!(retry.error, "Shell command exited with code 9", "C0 native retry must carry the original child exit");
            assert_eq!(record.outcome.error.as_deref(), Some(retry.error.as_str()));
            assert_eq!(record.policy.decision, Some(DecisionContext::Ordinary));
            assert_eq!(record.policy.completion_override, None);
            assert!(!record.policy.remove_workspace);
            assert_eq!((retry.task.as_str(), retry.attempt), (ORIGINAL_TASK, 2));
            assert_eq!(retry.error, terminal_run.error.unwrap());
            assert_eq!(retry.due_at, sampled.due_at_ms);
            assert_eq!(sampled.due_at_ms, record.policy.now_ms + i64::try_from(sampled.sampled_delay_ms).unwrap());
        } else {
            assert!(retry.is_none());
        }
        if retires {
            let [FinishEvent::Forgot(run, intent)] = retirement else { panic!("exact retirement") };
            assert_eq!(run, &lease.run);
            let durable = after.read_intent(*intent).await.unwrap().unwrap();
            assert!(durable.done_at.is_some());
        } else {
            assert!(retirement.is_empty());
        }
        eprintln!("C0 {case:?} explicit={explicit} preapproved={preapproved}: one run, original receipt replayed, changed body refused; terminal task {expected:?}");
    }).catch_unwind();
    let result = tokio::time::timeout(HANG_GUARD, scenario).await;
    drop(held);
    std::fs::write(root.join("child.exit"), []).unwrap();
    if let Some((fault, _)) = &ack_fault {
        fault.release();
    }
    if let Some(cut) = x6_start {
        cut.confirm.add_permits(1);
    }
    if let Some(cut) = &x6_finish {
        cut.confirm.add_permits(1);
    }
    if let Some(faults) = intent_reap {
        faults.resume_reap();
    }
    owner.lifecycle.shutdown().await;
    assert_eq!(std::fs::read(&canary).unwrap(), b"unchanged");
    fixture.close(owner).await;
    if let Err(panic) = result.expect("bounded C0 controller") {
        std::panic::resume_unwind(panic);
    }
}

/// The public authority fields and the identity of its existing publication
/// lock. The weak reference observes lifetime without extending custody.
struct S3Authority {
    owner: std::sync::Weak<crate::container::restart_authority::Authority>,
    session: orch_core::store::leases::restart::RestartSession,
    publication: std::sync::Weak<std::sync::Mutex<()>>,
}

impl S3Authority {
    fn capture(runtime: &Runtime) -> Self {
        let authority = runtime.authority.as_ref().unwrap();
        let observed = Self {
            owner: Arc::downgrade(authority),
            session: authority.session.clone(),
            publication: Arc::downgrade(&authority.publication()),
        };
        observed.check(runtime);
        observed
    }

    fn check(&self, runtime: &Runtime) {
        assert_eq!(
            runtime.deps.caller,
            caller(),
            "S3 exact construction and operation caller"
        );
        let authority = runtime.authority.as_ref().unwrap();
        assert!(authority.storage(&caller()).is_ok());
        assert!(
            self.owner.ptr_eq(&Arc::downgrade(authority)),
            "S3 native authority changed"
        );
        assert_eq!(
            authority.session, self.session,
            "S3 authority session changed"
        );
        assert!(
            self.publication
                .ptr_eq(&Arc::downgrade(&authority.publication())),
            "S3 publication guard identity changed"
        );
        assert!(!authority.stopped());
        assert!(authority.sample().is_ok());
    }
}

#[derive(Debug, PartialEq)]
struct S3Rows {
    run: Record,
    task: Record,
    agent: Record,
    lease: Option<Lease>,
    result: Option<orch_core::store::finish::RunResult>,
    usage: Option<orch_core::RunUsage>,
    retry: Option<orch_core::store::retries::Retry>,
    totals: orch_core::store::finish::ProjectTotals,
}

async fn s3_rows(view: &dyn ReadSnapshot, lease: &Lease) -> S3Rows {
    S3Rows {
        run: view
            .get(EntityKind::Run, &lease.run)
            .await
            .unwrap()
            .unwrap(),
        task: view
            .get(EntityKind::Task, &lease.task)
            .await
            .unwrap()
            .unwrap(),
        agent: view
            .get(EntityKind::Agent, &lease.agent)
            .await
            .unwrap()
            .unwrap(),
        lease: view.read_lease(&lease.task).await.unwrap(),
        result: view.read_run_result(&lease.run).await.unwrap(),
        usage: view.read_run_usage(&lease.run).await.unwrap(),
        retry: view.read_retry(&lease.task).await.unwrap(),
        totals: view.read_totals().await.unwrap(),
    }
}

async fn s3_binding(
    storage: &dyn Storage,
    authority: &S3Authority,
) -> Option<orch_core::store::leases::restart::RestartBinding> {
    let (session, binding) = storage
        .transaction(caller(), Lane::Entities, |unit| {
            Ok((
                unit.get_restart_session()?,
                unit.get_restart_binding(ORIGINAL_TASK)?,
            ))
        })
        .await
        .unwrap();
    assert_eq!(
        session.as_ref(),
        Some(&authority.session),
        "S3 durable session mismatch"
    );
    binding
}

struct B2Retry {
    local_callbacks: std::sync::Mutex<Vec<(Caller, Lease)>>,
    selection: std::sync::OnceLock<(Lease, Record)>,
    callbacks: AtomicUsize,
    retry_arrived: tokio::sync::Notify,
    retry_release: tokio::sync::Semaphore,
}

struct B2RetryStore {
    inner: Arc<dyn Storage>,
    retry: Arc<B2Retry>,
}

#[async_trait::async_trait]
impl Storage for B2RetryStore {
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
        if self.retry.callbacks.load(Ordering::SeqCst) == 1 {
            self.retry.retry_arrived.notify_one();
            self.retry.retry_release.acquire().await.unwrap().forget();
        }
        let submitted_by = caller.clone();
        let retry = self.retry.clone();
        self.inner
            .write_daemon_owned(
                caller,
                lane,
                Box::new(move |unit| {
                    if let Some((lease, old)) = retry.selection.get()
                        && retry.callbacks.load(Ordering::SeqCst) < 2
                    {
                        assert_eq!(unit.get_lease(&lease.task)?.as_ref(), Some(lease));
                        assert_eq!(
                            unit.get(EntityKind::Run, old.entity.id())?.as_ref(),
                            Some(old)
                        );
                        let attempt = retry.callbacks.fetch_add(1, Ordering::SeqCst);
                        work(unit)?;
                        assert_ne!(
                            unit.get(EntityKind::Run, old.entity.id())?.as_ref(),
                            Some(old)
                        );
                        assert_eq!(unit.get_lease(&lease.task)?.as_ref(), Some(lease));
                        if attempt == 0 {
                            return Err(StoreError::Backend(orch_core::Error::other(
                                "roll back the selected old finish callback",
                            )));
                        }
                        return Ok(());
                    }
                    if let Some(lease) = unit.get_lease(ORIGINAL_TASK)? {
                        work(unit)?;
                        if unit.get_lease(ORIGINAL_TASK)?.is_none() {
                            retry
                                .local_callbacks
                                .lock()
                                .unwrap()
                                .push((submitted_by, lease));
                        }
                        return Ok(());
                    }
                    work(unit)
                }),
                evidence,
            )
            .await
    }
}

fn bound_finish_record(lease: &Lease) -> FinishRecord {
    use crate::container::finish_spool::port::DecisionContext;
    use orch_core::store::finish::RunOutcome;

    FinishRecord {
        project: caller().project,
        run: lease.run.clone(),
        task: lease.task.clone(),
        agent: lease.agent.clone(),
        lineage: lease.lineage.clone(),
        epoch: lease.epoch,
        outcome: RunOutcome {
            status: RunStatus::Succeeded,
            finished_at: "2026-01-01T00:00:00Z".into(),
            error: None,
            error_kind: None,
            tokens: None,
        },
        result: Some("synthetic result".into()),
        usage: Default::default(),
        last_event_number: None,
        event_gaps: vec![],
        policy: FinishPolicy {
            decision: Some(DecisionContext::Ordinary),
            attempt: 1,
            max_attempts: 1,
            task_autonomous: false,
            remote_controlled: false,
            approval_policy: None,
            completion_override: None,
            local_accounting: false,
            runtime_ms: 0,
            remove_workspace: false,
            now_ms: FixedClock::new().now_ms(),
            retry: None,
        },
    }
}

async fn stage_b2_retained_retry(storage: &dyn Storage) -> (Lease, Record) {
    use orch_core::store::leases::ClaimedRunOutcome;

    storage
        .transaction(caller(), Lane::Claims, |unit| {
            let mut old = orch_core::test_support::make_run();
            old.id = "run_b2_retained_retry".into();
            old.task_id = ORIGINAL_TASK.into();
            old.agent_id = child_request(ORIGINAL_TASK).agent;
            old.status = RunStatus::Running;
            let ClaimedRunOutcome::Granted { lease, record } =
                unit.allocate_claimed_run(old, FixedClock::new().now_ms())?
            else {
                panic!("stage the prior claim before local admission");
            };
            unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            Ok((lease, record))
        })
        .await
        .unwrap()
}

async fn assert_b2_retained_retry(
    fixture: &BoundFixture,
    owner: &crate::container::assembly::Inactive,
    live: &Lease,
    prior: (Lease, Record),
    retry: &Arc<B2Retry>,
    spool: &dyn FinishSpool,
    assert_held: impl Fn(),
) -> FinishRecord {
    let (old_lease, old) = prior;
    assert_eq!(
        (&old_lease.task, &old_lease.agent, &old_lease.lineage),
        (&live.task, &live.agent, &live.lineage)
    );
    assert!(old_lease.epoch < live.epoch && old_lease.run != live.run);
    let record = bound_finish_record(&old_lease);
    retry.selection.set((live.clone(), old.clone())).unwrap();
    let finish = at_bound_runtime(&owner.lifecycle, &fixture.probe, {
        let record = record.clone();
        move |runtime, result| {
            Box::pin(async move {
                let _ = result.send(runtime.finish.submit(record).await);
            })
        }
    });
    tokio::pin!(finish);
    tokio::select! {
        _ = retry.retry_arrived.notified() => {}
        answer = &mut finish => panic!("retained retry did not arrive: {answer:?}"),
    }
    assert_held();
    assert_eq!(retry.callbacks.load(Ordering::SeqCst), 1);
    assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
    let after_rollback = owner.storage.read(caller()).await.unwrap();
    assert_eq!(
        after_rollback
            .get(EntityKind::Run, &record.run)
            .await
            .unwrap(),
        Some(old.clone())
    );
    assert_eq!(
        after_rollback
            .read_lease(&record.task)
            .await
            .unwrap()
            .as_ref(),
        Some(live)
    );
    assert_eq!(after_rollback.read_totals().await.unwrap().runs, 0);
    drop(after_rollback);

    retry.retry_release.add_permits(1);
    assert_eq!(finish.await.unwrap(), Disposition::Committed);
    assert_held();
    assert_eq!(retry.callbacks.load(Ordering::SeqCst), 2);
    assert!(spool.select_exact(record.clone()).await.unwrap().is_none());
    let after = owner.storage.read(caller()).await.unwrap();
    let ended = after
        .get(EntityKind::Run, &record.run)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(ended.revision, old.revision.next().unwrap());
    assert!(matches!(ended.entity, Entity::Run(ref row) if row.status == RunStatus::Succeeded));
    assert_eq!(
        after.read_lease(&record.task).await.unwrap().as_ref(),
        Some(live)
    );
    assert_eq!(after.read_totals().await.unwrap().runs, 0);
    eprintln!(
        "B2 retained async retry: rolled-back callback then committed old run {}, live fence {}:{} held across both",
        record.run, live.run, live.epoch
    );
    record
}

#[derive(Clone, Copy, Debug)]
enum B2Revoker {
    Cancel,
    Shutdown,
    Elapsed,
}

fn b2_elapsed(clock: Arc<std::sync::atomic::AtomicU64>) -> crate::container::assembly::ElapsedSeam {
    use orch_core::clock::{ElapsedOrigin, ElapsedSample};

    crate::container::assembly::ElapsedSeam::scripted(move |session| {
        Ok(ElapsedSample {
            origin: ElapsedOrigin {
                boot_id: "synthetic-boot".into(),
                session: session.into(),
            },
            millis: clock.load(Ordering::SeqCst),
        })
    })
}

async fn latch_b2_elapsed(
    owner: &crate::container::assembly::Inactive,
    fixture: &BoundFixture,
    clock: &std::sync::atomic::AtomicU64,
) {
    clock.store(900, Ordering::SeqCst);
    let latched = at_bound_runtime(&owner.lifecycle, &fixture.probe, |runtime, send| {
        Box::pin(async move {
            let _ = send.send(runtime.authority.as_ref().unwrap().sample());
        })
    })
    .await;
    assert!(latched.is_err(), "scripted elapsed regression latched");
}

macro_rules! b2_bound_case {
    ($name:ident, $revoker:ident, $release_first:expr) => {
        #[tokio::test]
        async fn $name() {
            bound_b2_order(B2Revoker::$revoker, $release_first).await;
        }
    };
}

b2_bound_case!(bound_b2_cancel_first_aborts_the_held_child, Cancel, false);
b2_bound_case!(
    bound_b2_cancel_after_release_reaps_the_original,
    Cancel,
    true
);
b2_bound_case!(
    bound_b2_shutdown_first_aborts_the_held_child,
    Shutdown,
    false
);
b2_bound_case!(
    bound_b2_shutdown_after_release_reaps_the_original,
    Shutdown,
    true
);
b2_bound_case!(bound_b2_elapsed_first_aborts_the_held_child, Elapsed, false);
b2_bound_case!(
    bound_b2_elapsed_after_release_reaps_the_original,
    Elapsed,
    true
);

async fn bound_b2_order(revoker: B2Revoker, release_first: bool) {
    use super::super::assembly::typed::{Failure, Settled};
    use super::super::finish::owner::FinishEvent;
    use crate::container::held_launch::HoldGate;
    use futures::FutureExt;
    use orch_core::store::request_keys::{KeyCheck, RequestScope};
    use std::panic::AssertUnwindSafe;

    let fixture = BoundFixture::new();
    let root = fixture.root.path();
    let clock = Arc::new(std::sync::atomic::AtomicU64::new(1_000));
    let elapsed = b2_elapsed(clock.clone());
    let (gate, mut held) = HoldGate::new();
    let s3_authority = Arc::new(std::sync::OnceLock::new());
    let retry = Arc::new(B2Retry {
        local_callbacks: Default::default(),
        selection: Default::default(),
        callbacks: Default::default(),
        retry_arrived: Default::default(),
        retry_release: tokio::sync::Semaphore::new(0),
    });
    let settlements = Arc::new(std::sync::Mutex::new(Vec::new()));
    *fixture.probe.observe.lock().unwrap() = Some(Box::new({
        let s3_authority = s3_authority.clone();
        let settlements = settlements.clone();
        move |runtime| {
            assert!(s3_authority.set(S3Authority::capture(runtime)).is_ok());
            *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new(move |event| {
                if let FinishEvent::SettlementConsumed(record) = event {
                    settlements.lock().unwrap().push(record);
                }
            }));
        }
    }));
    let (spool_send, spool) = oneshot::channel();
    *fixture.probe.install.lock().unwrap() = Some(Box::new({
        let retry = retry.clone();
        move |deps, spool| {
            deps.storage = Arc::new(B2RetryStore {
                inner: deps.storage.clone(),
                retry,
            });
            assert!(spool_send.send(spool.clone()).is_ok());
            spool
        }
    }));
    let (owner, _) = fixture.build_with_elapsed(Some(gate), elapsed).await;
    let spool = spool.await.unwrap();
    let authority = s3_authority.get().unwrap();
    assert!(
        s3_binding(owner.storage.as_ref(), authority)
            .await
            .is_none()
    );
    seed_bound_children(owner.storage.as_ref()).await;
    let prior = stage_b2_retained_retry(owner.storage.as_ref()).await;
    let (ready, b2) = oneshot::channel();
    let (proceed, wait) = oneshot::channel();
    let (control_send, control) = oneshot::channel();
    *fixture.probe.controls.lock().unwrap() = BTreeMap::from([(
        ORIGINAL_TASK.into(),
        Box::new(move |control: &Arc<Control>| {
            *control.seams.before_release.lock().unwrap() = Some((ready, wait));
            let _ = control_send.send(control.clone());
        }) as BoundControl,
    )]);
    let mut reap_faults = None;
    let mut proceed = Some(proceed);
    let run = AssertUnwindSafe(async {
        let job = owner.lifecycle.dispatch(child_request(ORIGINAL_TASK)).await.unwrap();
        let control = control.await.unwrap();
        let ack = held.recv().await.unwrap();
        let identity = ack.identity.clone();
        let faults = ack.reap_faults();
        reap_faults = Some(faults.clone());
        use orch_core::store::intents::IntentPayload;

        let offered = child_request(ORIGINAL_TASK);
        let claimed = owner.storage.read(caller()).await.unwrap();
        let held_claim = claimed.read_lease(ORIGINAL_TASK).await.unwrap().unwrap();
        assert_eq!(held_claim.agent, offered.agent);
        let mut start_intent = claimed
            .read_pending_intents(0, 16)
            .await
            .unwrap()
            .into_iter()
            .find(|intent| matches!(&intent.payload, IntentPayload::ProcessStart { run } if run == &held_claim.run))
            .expect("S3 exact pending ProcessStart intent for the held helper");
        assert!(start_intent.done_at.is_none());
        drop(claimed);
        ack.proceed();
        b2.await.expect("actual final observation barrier");
        assert!(faults.release_frames().is_empty());
        assert!(!root.join("original.ready").exists());
        let view = owner.storage.read(caller()).await.unwrap();
        let lease = view.read_lease(ORIGINAL_TASK).await.unwrap().unwrap();
        let row = view.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
        assert!(matches!(&row.entity, Entity::Run(run) if run.status == RunStatus::Running
            && run.pid == Some(identity.pid) && run.process_start.as_deref() == Some(identity.start.as_str())));
        assert!(view.read_lease(COMPETING_TASK).await.unwrap().is_none());
        drop(view);

        use orch_core::store::leases::restart::ExecutionIdentity;

        let bound = s3_binding(owner.storage.as_ref(), authority).await.unwrap();
        assert_eq!(bound.lease, lease, "S3 held claim differs from the native binding");
        assert_eq!(bound.session, authority.session.sequence, "S3 held binding session mismatch");
        assert_eq!(bound.lease.lineage, authority.session.lineage);
        let ExecutionIdentity::Local { boot_id, pid, start_ticks } = &bound.evidence else {
            panic!("S3 native binding must identify the real held child");
        };
        assert_eq!(*pid, identity.pid);
        assert_eq!(format!("linux:{boot_id}:{start_ticks}"), identity.start.as_str());
        let snapshot = owner.storage.read(caller()).await.unwrap();
        assert!(start::same_lease(&held_claim, &lease));
        start_intent.done_at = Some(FixedClock::new().now_ms());
        assert_eq!(snapshot.read_intent(start_intent.id).await.unwrap().as_ref(), Some(&start_intent));
        let snapshot = s3_rows(snapshot.as_ref(), &lease).await;
        let exact_authority = s3_authority.clone();
        let ordinary_control = control.clone();
        let (entered, waiting) = oneshot::channel();
        let recovery = at_bound_runtime(&owner.lifecycle, &fixture.probe, move |runtime, send| {
            Box::pin(async move {
                exact_authority.get().unwrap().check(runtime);
                assert!(runtime.cancels.lock().unwrap().contains_key(ORIGINAL_TASK));
                assert!(runtime.serial.try_lock().is_err(), "S3 ordinary start did not hold serial");
                let recover = runtime.recover_startup();
                tokio::pin!(recover);
                assert!(futures::poll!(&mut recover).is_pending());
                eprintln!("S3 original recovery pending behind ordinary native start");
                let _ = entered.send(());
                if release_first {
                    // This carrier is next polled after ordinary supervision appears.
                    // The child waits for the fixture's exit marker. There is
                    // no other local worker. Revocation and drain start only
                    // after this returns. Outbound admission does not change either
                    // registry. The current-thread test cannot run the worker
                    // between these synchronous observations and a ready poll.
                    let check_admission = |cut| {
                        assert!(
                            !runtime.continuations.disposals.pending(),
                            "S3 pending disposal at {cut}"
                        );
                        let cancels = runtime.cancels.lock().unwrap();
                        assert_eq!(cancels.len(), 1, "S3 expected one ordinary registration at {cut}");
                        assert!(
                            cancels.get(ORIGINAL_TASK).is_some_and(|entry| Arc::ptr_eq(entry, &ordinary_control)),
                            "S3 original ordinary control mismatch at {cut}"
                        );
                    };
                    let recovered = std::future::poll_fn(|cx| {
                        check_admission("before recovery poll");
                        let result = std::future::Future::poll(recover.as_mut(), cx);
                        if result.is_ready() {
                            check_admission("after recovery poll");
                            exact_authority.get().unwrap().check(runtime);
                        }
                        result
                    })
                    .await;
                    eprintln!("S3 original recovery readback: no pending disposal, sole exact ordinary control, same reachable authority");
                    let _ = send.send(recovered);
                    return;
                }
                let _ = send.send(recover.await);
            })
        });
        tokio::pin!(recovery);
        assert!(futures::poll!(&mut recovery).is_pending());
        waiting.await.expect("competing recovery reached serial while B2 held");
        assert!(faults.release_frames().is_empty());

        super::super::finish::assert_b2_writer_exclusions(owner.storage.clone(), &lease, &prior.0).await;
        assert!(faults.release_frames().is_empty());
        assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);

        let retained = assert_b2_retained_retry(&fixture, &owner, &lease, prior, &retry, spool.as_ref(), || {
            assert!(faults.release_frames().is_empty());
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
        }).await;

        use super::super::outbound::{Dispatched, Request};
        let remote = Request {
            task: ORIGINAL_TASK.into(),
            agent: "synthetic-agent@fixture".into(),
            key: "synthetic-bound-outbound".into(),
            explicit: false,
        };
        let outbound = owner.outbound.dispatch(remote);
        tokio::pin!(outbound);
        let compete = release_first;
        if compete {
            let (arrive, mut arrived) = oneshot::channel();
            *fixture.probe.claim_wait.lock().unwrap() = Some(arrive);
            loop {
                assert!(futures::poll!(&mut outbound).is_pending(), "outbound returned while B2 retained the serial guard");
                if arrived.try_recv().is_ok() {
                    break;
                }
                tokio::task::yield_now().await;
            }
            assert!(faults.release_frames().is_empty());
            let view = owner.storage.read(caller()).await.unwrap();
            assert_eq!(view.read_leases().await.unwrap().as_slice(), std::slice::from_ref(&lease));
            assert!(view.read_peer_reservation("fixture", "synthetic-bound-outbound").await.unwrap().is_none());
        }
        let mut recovery_result = None;
        if release_first {
            proceed.take().unwrap().send(()).unwrap();
            marker(root, "original.ready", b"ready").await;
            assert_eq!(faults.release_frames().as_slice(), std::slice::from_ref(&identity));
            while owner.lifecycle.supervision(ORIGINAL_TASK).is_none() {
                tokio::task::yield_now().await;
            }
            if compete {
                let (recovered, refused) = tokio::join!(recovery.as_mut(), outbound);
                assert!(matches!(&recovered, Err(Error::Stopped)),
                    "S3 original recovery must refuse while the ordinary control is live: {recovered:?}");
                assert_eq!(s3_binding(owner.storage.as_ref(), authority).await.as_ref(), Some(&bound));
                let view = owner.storage.read(caller()).await.unwrap();
                assert_eq!(s3_rows(view.as_ref(), &lease).await, snapshot,
                    "S3 refused recovery changed the durable ordinary attempt");
                assert_eq!(view.read_intent(start_intent.id).await.unwrap().as_ref(), Some(&start_intent));
                assert!(retry.local_callbacks.lock().unwrap().is_empty());
                eprintln!("S3 live ordinary control excluded the original recovery; exact binding and durable rows retained");
                recovery_result = Some(recovered);
                assert_eq!(refused.unwrap(), Dispatched::Blocked("unavailable"));
                let view = owner.storage.read(caller()).await.unwrap();
                assert_eq!(view.read_leases().await.unwrap().as_slice(), std::slice::from_ref(&lease));
                assert!(view.read_peer_reservation("fixture", "synthetic-bound-outbound").await.unwrap().is_none());
                eprintln!("X3a: outbound reached the real claim gate before release and refused with the live local lease");
            }
        }
        let drain = owner.lifecycle.shutdown();
        tokio::pin!(drain);
        match revoker {
            B2Revoker::Cancel => assert!(owner.lifecycle.cancel(ORIGINAL_TASK).await),
            B2Revoker::Shutdown => {
                assert!(futures::poll!(&mut drain).is_pending());
                assert!(control.token.is_cancelled());
            }
            B2Revoker::Elapsed => latch_b2_elapsed(&owner, &fixture, &clock).await,
        }
        if let Some(proceed) = proceed.take() {
            assert!(faults.release_frames().is_empty());
            assert!(control.seams.completed_b2_aborts.lock().unwrap().is_empty());
            faults.pause_settle(SettleStage::BeforeProof);
            proceed.send(()).unwrap();
            while faults.settle_paused_at() != Some(SettleStage::BeforeProof) {
                tokio::task::yield_now().await;
            }
            assert_eq!(faults.unproved().as_slice(), std::slice::from_ref(&identity));
            assert!(control.seams.completed_b2_aborts.lock().unwrap().is_empty());
            assert!(
                futures::poll!(&mut recovery).is_pending(),
                "B2 abort released its serial owner before the exact reap proof"
            );
            assert_eq!(control.seams.finish_submissions.load(Ordering::SeqCst), 0);
            faults.resume_reap();
        }
        let recovered = match recovery_result {
            Some(result) => result,
            None => recovery.await,
        };
        assert!(matches!(recovered, Err(Error::Stopped)));
        if release_first {
            std::fs::write(root.join("original.exit"), []).unwrap();
        }
        let answer = job.wait().await.unwrap();
        let expected_frames = if release_first { std::slice::from_ref(&identity) } else { &[][..] };
        assert_eq!(
            faults.release_frames().as_slice(),
            expected_frames,
            "GD10 B2 physical release frame disagrees with the admitted revoker order",
        );
        let expected_aborts = if release_first { &[][..] } else { std::slice::from_ref(&identity) };
        assert_eq!(
            control.seams.completed_b2_aborts.lock().unwrap().as_slice(),
            expected_aborts,
            "B2 requires exactly one awaited abort of the held child before return, or zero after release",
        );
        assert!(faults.unproved().is_empty(), "original reap before returning");
        assert_eq!(
            control.seams.finish_submissions.load(Ordering::SeqCst),
            usize::from(!matches!(revoker, B2Revoker::Elapsed)),
            "X4 {revoker:?} needs one admitted local terminal settlement after the exact release/reap, or zero on elapsed stop",
        );
        assert_eq!(root.join("original.ready").exists(), release_first);
        assert!(authority.publication.upgrade().is_some(), "S3 authority dropped before ordinary completion");
        {
            let callbacks = retry.local_callbacks.lock().unwrap();
            if matches!(revoker, B2Revoker::Elapsed) {
                assert!(callbacks.is_empty(), "S3 elapsed refusal executed an ordinary finish");
            } else {
                let [(who, finished)] = callbacks.as_slice() else {
                    panic!("S3 expected one physical ordinary finish callback: {callbacks:?}");
                };
                assert_eq!(who, &caller(), "S3 physical writer caller mismatch");
                assert!(start::same_lease(finished, &lease), "S3 physical callback used a different fence");
                eprintln!("S3 physical ordinary finish: one exact callback for {}", lease.run);
            }
        }
        let binding_after = s3_binding(owner.storage.as_ref(), authority).await;
        // The restart binding records historical identity. Terminal finish
        // releases the live lease, while this original binding stays readable.
        assert_eq!(binding_after.as_ref(), Some(&bound));
        let after = owner.storage.read(caller()).await.unwrap();
        assert_eq!(after.read_intent(start_intent.id).await.unwrap().as_ref(), Some(&start_intent));
        let terminal = after.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
        let Entity::Run(terminal) = terminal.entity else { unreachable!() };
        if matches!(revoker, B2Revoker::Elapsed) {
            assert!(matches!(answer.typed(), Settled::Failed(Failure::ElapsedStopped { .. })), "{answer:?}");
            assert_eq!(terminal.status, RunStatus::Running);
            assert_eq!(after.read_lease(ORIGINAL_TASK).await.unwrap().unwrap().epoch, lease.epoch);
        } else {
            assert!(matches!(terminal.status, RunStatus::Cancelled | RunStatus::Failed), "{answer:?}, {terminal:?}");
            assert!(after.read_lease(ORIGINAL_TASK).await.unwrap().is_none());
            assert_eq!(after.read_totals().await.unwrap().runs, 1);
            let trace = settlements.lock().unwrap();
            if let Some(delivered) = trace.iter().find(|record| record.run == lease.run) {
                assert_eq!((&delivered.task, &delivered.agent, &delivered.lineage, delivered.epoch),
                    (&lease.task, &lease.agent, &lease.lineage, lease.epoch));
                assert_eq!(delivered.outcome.status, terminal.status);
            }
        }
        {
            let settlements = settlements.lock().unwrap();
            assert_eq!(
                settlements.iter().filter(|record| record.run == lease.run).count(),
                usize::from(!matches!(revoker, B2Revoker::Elapsed)),
                "X4 duplicate or missing actual settlement consumption after B2",
            );
            assert_eq!(
                settlements.iter().filter(|record| *record == &retained).count(),
                1,
                "the retained old finish has one B7 delivery after two physical callbacks",
            );
        }
        let offer = child_request(ORIGINAL_TASK);
        let scope = RequestScope::of(&caller(), &offer.key).unwrap();
        let hash = request_hash(&Dispatch {
            task: offer.task,
            agent: offer.agent,
            key: offer.key,
            explicit: offer.explicit,
        }).unwrap();
        assert_eq!(
            owner.storage.transaction(caller(), Lane::Entities, move |unit| {
                unit.check_request_key(&scope, "run.start", &hash, FixedClock::new().now_ms())
            }).await.unwrap(),
            KeyCheck::Replay(lease.run.clone()),
        );
        let live_after = after.read_lease(ORIGINAL_TASK).await.unwrap();
        let totals_after = after.read_totals().await.unwrap();
        let old_after = after.get(EntityKind::Run, &retained.run).await.unwrap().unwrap();
        drop(after);
        super::super::finish::assert_b2_late_retry(owner.storage.as_ref(), caller(), retained.clone()).await;
        let after_replay = owner.storage.read(caller()).await.unwrap();
        assert_eq!(after_replay.get(EntityKind::Run, &retained.run).await.unwrap(), Some(old_after));
        assert_eq!(after_replay.read_lease(ORIGINAL_TASK).await.unwrap(), live_after);
        assert_eq!(after_replay.read_totals().await.unwrap(), totals_after);
        assert_eq!(
            settlements.lock().unwrap().len(),
            1 + usize::from(!matches!(revoker, B2Revoker::Elapsed)),
            "post-resolution writer replay cannot deliver another B7",
        );
        assert!(spool.select_exact(retained).await.unwrap().is_none());
        eprintln!("B2 revoker={revoker:?} release_first={release_first}: recovery refused on the same runtime, exact release frames={}, terminal={:?}",
            faults.release_frames().len(), terminal.status);
        if matches!(revoker, B2Revoker::Shutdown) {
            let _ = drain.await;
        }
    }).catch_unwind();
    let result = tokio::time::timeout(HANG_GUARD, run).await;
    retry.retry_release.add_permits(1);
    if let Some(proceed) = proceed.take() {
        let _ = owner.lifecycle.cancel(ORIGINAL_TASK).await;
        let _ = proceed.send(());
    }
    if let Some(faults) = &reap_faults {
        faults.resume_reap();
    }
    std::fs::write(root.join("original.exit"), []).unwrap();
    tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
        .await
        .unwrap();
    if let Some(faults) = reap_faults {
        assert!(faults.unproved().is_empty());
    }
    drop(spool);
    fixture.close(owner).await;
    assert!(
        authority.publication.upgrade().is_none(),
        "S3 publication guard retained after joined fixture close"
    );
    assert!(
        authority.owner.upgrade().is_none(),
        "S3 native authority retained after joined fixture close"
    );
    eprintln!("S3 publication guard released after joined fixture close");
    if let Err(panic) = result.expect("bounded B2 controller") {
        std::panic::resume_unwind(panic);
    }
}

struct DisposalCut {
    commit: bool,
    physical: Option<crate::container::assembly::CommitControl>,
    intent: std::sync::OnceLock<E7Completion>,
    callbacks: AtomicUsize,
    readbacks: AtomicUsize,
    entered: tokio::sync::Notify,
    release: tokio::sync::Semaphore,
}

impl DisposalCut {
    fn new(commit: bool, physical: Option<crate::container::assembly::CommitControl>) -> Self {
        Self {
            commit,
            physical,
            intent: Default::default(),
            callbacks: Default::default(),
            readbacks: Default::default(),
            entered: Default::default(),
            release: tokio::sync::Semaphore::new(0),
        }
    }
}

struct DisposalCutStore {
    inner: Arc<dyn Storage>,
    cut: Arc<DisposalCut>,
}

struct DisposalCutWorkspace {
    inner: Arc<dyn orch_core::workspace::TaskWorkspaceManager>,
    storage: Arc<dyn Storage>,
    cut: Arc<DisposalCut>,
    clock: Arc<dyn Clock>,
}

#[async_trait::async_trait]
impl orch_core::workspace::TaskWorkspaceManager for DisposalCutWorkspace {
    async fn prepare_for_task(
        &self,
        task: &Task,
        agent: &Agent,
        config: &OrchestratorConfig,
    ) -> orch_core::Result<orch_core::workspace::LocalWorkspace> {
        self.inner.prepare_for_task(task, agent, config).await
    }

    async fn changed_files_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<Vec<String>> {
        self.inner.changed_files_for_task(task, branch).await
    }

    async fn merge_back_for_task(
        &self,
        task: &str,
        branch: &str,
    ) -> orch_core::Result<orch_core::workspace::MergeResult> {
        self.inner.merge_back_for_task(task, branch).await
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        use orch_core::store::intents::IntentPayload;

        let view = self.storage.read(caller()).await.unwrap();
        let [before] = view
            .read_pending_intents(0, 2)
            .await
            .unwrap()
            .try_into()
            .expect("one pending intent in the isolated disposal fixture");
        assert_eq!(
            before.payload,
            IntentPayload::WorkspaceRemove { task: task.into() }
        );
        let done_task = view.get(EntityKind::Task, task).await.unwrap().unwrap();
        assert!(
            matches!(&done_task.entity, Entity::Task(row) if row.status == TaskStatus::Done
            && row.proof.as_ref().and_then(|proof| proof.branch.as_deref()) == branch)
        );
        assert!(view.read_lease(task).await.unwrap().is_none());
        drop(view);
        let mut after = before.clone();
        after.done_at = Some(self.clock.now_ms());
        if let Some(expected) = self.cut.intent.get() {
            assert_eq!(
                (&before, &after, &done_task),
                (&expected.before, &expected.after, &expected.done_task)
            );
        } else {
            assert!(
                self.cut
                    .intent
                    .set(E7Completion {
                        before,
                        after,
                        done_task
                    })
                    .is_ok()
            );
        }
        self.inner.cleanup_for_task(task, branch).await
    }
}

fn install_disposal_cut(deps: &mut Dependencies, cut: Arc<DisposalCut>) {
    deps.workspace = Arc::new(DisposalCutWorkspace {
        inner: deps.workspace.clone(),
        storage: deps.storage.clone(),
        clock: deps.clock.clone(),
        cut: cut.clone(),
    });
    deps.storage = Arc::new(DisposalCutStore {
        inner: deps.storage.clone(),
        cut,
    });
}

struct DisposalCutEvidence {
    inner: Arc<dyn CommitEvidence>,
    cut: Arc<DisposalCut>,
    selected: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl CommitEvidence for DisposalCutEvidence {
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        if !self.selected.load(Ordering::Acquire) {
            return self.inner.committed(snapshot).await;
        }
        assert_eq!(snapshot.caller(), &caller());
        self.cut.readbacks.fetch_add(1, Ordering::SeqCst);
        self.cut.entered.notify_one();
        self.cut.release.acquire().await.unwrap().forget();
        let confirmed = self.inner.committed(snapshot).await?;
        assert_eq!(confirmed, self.cut.commit);
        Ok(confirmed)
    }
}

#[async_trait::async_trait]
impl Storage for DisposalCutStore {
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
        who: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let cut = self.cut.clone();
        let selected = Arc::new(AtomicBool::new(false));
        let evidence = Arc::new(DisposalCutEvidence {
            inner: evidence,
            cut: cut.clone(),
            selected: selected.clone(),
        });
        let owner = who == caller();
        let work = Box::new(move |unit: &mut dyn orch_core::store::UnitOfWork| {
            use orch_core::store::intents::IntentPayload;

            let Some(intent) = cut.intent.get().filter(|_| owner) else {
                return work(unit);
            };
            let IntentPayload::WorkspaceRemove { task } = &intent.before.payload else {
                unreachable!()
            };
            let before = unit.get_intent(intent.before.id)?.as_ref() == Some(&intent.before)
                && unit.get_lease(task)?.is_none()
                && unit.get(EntityKind::Task, task)?.as_ref() == Some(&intent.done_task);
            work(unit)?;
            if before
                && unit.get_intent(intent.after.id)?.as_ref() == Some(&intent.after)
                && unit.get_lease(task)?.is_none()
                && unit.get(EntityKind::Task, task)?.as_ref() == Some(&intent.done_task)
                && cut.callbacks.fetch_add(1, Ordering::SeqCst) == 0
            {
                if let Some(physical) = &cut.physical {
                    let fault = if cut.commit {
                        crate::container::assembly::CommitFault::CommittedUnknown
                    } else {
                        crate::container::assembly::CommitFault::RolledBackUnknown
                    };
                    physical.arm(fault).unwrap();
                }
                selected.store(true, Ordering::Release);
                if cut.physical.is_none() && !cut.commit {
                    return Err(StoreError::Backend(orch_core::Error::other(
                        "scripted file intent rollback before publication",
                    )));
                }
            }
            Ok(())
        });
        let result = self
            .inner
            .write_daemon_owned(who.clone(), lane, work, evidence.clone())
            .await;
        if self.cut.physical.is_none() && evidence.selected.load(Ordering::Acquire) {
            assert_eq!(result.is_ok(), self.cut.commit);
            let readback = self.inner.read(who).await?;
            assert_eq!(
                evidence.committed(readback.as_ref()).await?,
                self.cut.commit
            );
        }
        result
    }
}

#[tokio::test]
async fn join_d3a_common_port_confirms_the_exact_completed_intent() {
    bound_disposal_cut(true).await;
    file_disposal_cut(true).await;
}

#[tokio::test]
async fn join_d3b_common_port_retries_the_exact_open_intent_after_absence() {
    bound_disposal_cut(false).await;
    file_disposal_cut(false).await;
}

#[tokio::test]
async fn join_d3b_file_retries_after_durable_absence() {
    file_disposal_cut(false).await;
}

async fn bound_disposal_cut(commit: bool) {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let fixture = BoundFixture::new();
    fixture.init_git();
    // The construction exposes the existing writer control before it calls
    // new_bound. Receive it in that one construction's dependency decorator.
    let (send, faults) = std::sync::mpsc::channel();
    let cut = Arc::new(std::sync::OnceLock::new());
    *fixture.probe.install.lock().unwrap() = Some(Box::new({
        let cut = cut.clone();
        move |deps, spool| {
            let selected = Arc::new(DisposalCut::new(commit, Some(faults.try_recv().unwrap())));
            install_disposal_cut(deps, selected.clone());
            assert!(cut.set(selected).is_ok());
            spool
        }
    }));
    let owner = fixture
        .build_with_fault_sender(
            None,
            crate::container::assembly::ElapsedSeam::default(),
            send,
        )
        .await;
    let cut = cut.get().unwrap().clone();
    let result = tokio::time::timeout(
        HANG_GUARD,
        AssertUnwindSafe(at_bound_runtime(&owner.lifecycle, &fixture.probe, {
            let cut = cut.clone();
            move |runtime, send| {
                Box::pin(async move {
                    audit_disposal_cut(runtime, cut).await;
                    let _ = send.send(());
                })
            }
        }))
        .catch_unwind(),
    )
    .await;
    cut.release.add_permits(1);
    owner.lifecycle.shutdown().await;
    fixture.close(owner).await;
    if let Err(panic) = result.expect("native completion evidence deadline") {
        std::panic::resume_unwind(panic);
    }
}

async fn file_disposal_cut(commit: bool) {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let fixture = BoundFixture::new();
    fixture.init_git();
    let file = Fixture::new("file").await;
    let cut = Arc::new(DisposalCut::new(commit, None));
    let mut deps = elapsed_stop::dependencies_for(&file, fixture.root.path()).await;
    // The synthetic FileStorage session uses the same settlement and disposal
    // owner as the native arm. It has its own checked worktree and real spool.
    let lineage = file
        .storage
        .transaction(caller(), Lane::Claims, |unit| {
            let ClaimOutcome::Granted(lease) = unit.claim_lease(
                &NewLease {
                    task: "lineage".into(),
                    agent: "lineage".into(),
                    run: "lineage".into(),
                },
                0,
            )?
            else {
                unreachable!()
            };
            unit.release_lease(&lease.task, &lease.lineage, lease.epoch)?;
            Ok(lease.lineage)
        })
        .await
        .unwrap();
    install_disposal_cut(&mut deps, cut.clone());
    let spool = crate::orchestrator::lifecycle_v2::finish::disposal_test_spool(&file).await;
    let runtime = Runtime::new(deps, spool, lineage).unwrap();
    let result = tokio::time::timeout(
        HANG_GUARD,
        AssertUnwindSafe(audit_disposal_cut(&runtime, cut.clone())).catch_unwind(),
    )
    .await;
    cut.release.add_permits(1);
    runtime.shutdown().await;
    if let Err(panic) = result.expect("file completion evidence deadline") {
        std::panic::resume_unwind(panic);
    }
}

async fn audit_disposal_cut(runtime: &Runtime, cut: Arc<DisposalCut>) {
    use super::super::finish::owner::FinishEvent;

    let StagedWorkspaceFinish {
        record,
        lease,
        path,
        branch,
        ..
    } = stage_workspace_finish(&runtime.deps, "run_join_d3", "tsk_join_d3", "agt_join_d3").await;
    assert!(path.is_dir());
    let storage = runtime.deps.storage.clone();
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new({
        let events = events.clone();
        move |event| events.lock().unwrap().push(event)
    }));
    let effects = Ok(super::super::completion::Effects {
        branch,
        approved: true,
        remove: true,
    });
    let settle = settle_completed(
        &runtime.deps,
        &runtime.finish,
        &runtime.continuations.disposals,
        lease.clone(),
        effects,
        record.clone(),
        Collector::default(),
    );
    let observe = async {
        cut.entered.notified().await;
        let intent = cut.intent.get().unwrap();
        assert!(!path.exists());
        assert!(
            runtime
                .continuations
                .disposals
                .holds(&lease, &intent.before)
        );
        assert_eq!(
            runtime.finish.workspace_intent(&record.run).await.as_ref(),
            Some(&intent.before),
            "D3 must retain the exact Owner ticket while B9 evidence is still pending"
        );
        let snapshot = storage.read(caller()).await.unwrap();
        let expected = if cut.commit {
            &intent.after
        } else {
            &intent.before
        };
        assert_eq!(
            snapshot.read_intent(expected.id).await.unwrap().as_ref(),
            Some(expected)
        );
        assert!(snapshot.read_lease(&record.task).await.unwrap().is_none());
        assert_eq!(cut.callbacks.load(Ordering::SeqCst), 1);
        assert!(
            !events
                .lock()
                .unwrap()
                .iter()
                .any(|event| matches!(event, FinishEvent::Forgot(..)))
        );
        cut.release.add_permits(1);
    };
    let (settled, ()) = tokio::join!(settle, observe);
    assert!(
        matches!(settled, Ok(Outcome::Finished(Disposition::Committed))),
        "{settled:?}"
    );
    let completed = &cut.intent.get().unwrap().after;
    assert_eq!(
        storage
            .read(caller())
            .await
            .unwrap()
            .read_intent(completed.id)
            .await
            .unwrap()
            .as_ref(),
        Some(completed),
        "D3 cannot report success or forget with the exact durable intent still open"
    );
    assert_eq!(
        cut.callbacks.load(Ordering::SeqCst),
        if cut.commit { 1 } else { 2 }
    );
    assert_eq!(cut.readbacks.load(Ordering::SeqCst), 1);
    assert!(!runtime.continuations.disposals.pending());
    assert!(runtime.finish.workspace_intent(&record.run).await.is_none());
    assert!(matches!(events.lock().unwrap().as_slice(), [
        FinishEvent::Published(_), FinishEvent::SettlementConsumed(_), FinishEvent::Ack(_, Ok(())),
        FinishEvent::CoordinatorReturn(_, Ok(Disposition::Committed)), FinishEvent::Forgot(run, id),
    ] if run == &record.run && *id == completed.id));
    eprintln!(
        "D3 commit={} backend={}: exact intent completed once; callbacks={}",
        cut.commit,
        if cut.physical.is_some() {
            "physical SQLite"
        } else {
            "FileStorage simulation"
        },
        cut.callbacks.load(Ordering::SeqCst)
    );
}

struct X6Finish {
    writer: std::sync::OnceLock<crate::container::assembly::CommitControl>,
    record: std::sync::OnceLock<FinishRecord>,
    executions: AtomicUsize,
    readback: tokio::sync::Notify,
    confirm: tokio::sync::Semaphore,
}

impl X6Finish {
    fn new() -> Self {
        Self {
            writer: Default::default(),
            record: Default::default(),
            executions: Default::default(),
            readback: Default::default(),
            confirm: tokio::sync::Semaphore::new(0),
        }
    }
}

struct X6FinishStore {
    inner: Arc<dyn Storage>,
    cut: Arc<X6Finish>,
    intent_read: Arc<std::sync::Mutex<Option<Arc<regressions::X6IntentRead>>>>,
}

struct X6FinishEvidence {
    inner: Arc<dyn CommitEvidence>,
    cut: Arc<X6Finish>,
    selected: Arc<AtomicBool>,
}

#[async_trait::async_trait]
impl CommitEvidence for X6FinishEvidence {
    async fn committed(&self, view: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        if self.selected.load(Ordering::Acquire) {
            assert_eq!(view.caller(), &caller());
            self.cut.readback.notify_one();
            self.cut.confirm.acquire().await.unwrap().forget();
            let confirmed = self.inner.committed(view).await?;
            assert!(!confirmed, "X6 must prove absence before finish retry");
            return Ok(confirmed);
        }
        self.inner.committed(view).await
    }
}

#[async_trait::async_trait]
impl Storage for X6FinishStore {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        let view = self.inner.read(caller).await?;
        let selected = self.intent_read.lock().unwrap().take();
        Ok(match selected {
            Some(selected) => selected.wrap(view),
            None => view,
        })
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
        who: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let cut = self.cut.clone();
        let selected = Arc::new(AtomicBool::new(false));
        let evidence = Arc::new(X6FinishEvidence {
            inner: evidence,
            cut: cut.clone(),
            selected: selected.clone(),
        });
        let eligible = who == caller() && lane == Lane::Entities;
        self.inner.write_daemon_owned(who, lane, Box::new(move |unit| {
            let Some(wanted) = cut.record.get().filter(|_| eligible) else {
                return work(unit);
            };
            let (lease, run, task) = (
                unit.get_lease(&wanted.task)?,
                unit.get(EntityKind::Run, &wanted.run)?,
                unit.get(EntityKind::Task, &wanted.task)?,
            );
            let target = lease.is_some_and(|lease| {
                (lease.task, lease.agent, lease.run, lease.lineage, lease.epoch)
                    == (wanted.task.clone(), wanted.agent.clone(), wanted.run.clone(), wanted.lineage.clone(), wanted.epoch)
            }) && matches!(&run, Some(row) if matches!(&row.entity, Entity::Run(run)
                if run.status == RunStatus::Running && run.task_id == wanted.task && run.agent_id == wanted.agent))
                && matches!(&task, Some(row) if matches!(&row.entity, Entity::Task(task)
                    if task.status == TaskStatus::InProgress && task.proof.as_ref().is_some_and(|proof| proof.branch.is_some())));
            work(unit)?;
            if target {
                let after_run = unit.get(EntityKind::Run, &wanted.run)?.unwrap();
                let after_task = unit.get(EntityKind::Task, &wanted.task)?.unwrap();
                assert_eq!(after_run.revision, run.unwrap().revision.next().unwrap());
                assert_eq!(after_task.revision, task.unwrap().revision.next().unwrap());
                assert!(matches!(after_run.entity, Entity::Run(run) if run.status == wanted.outcome.status
                    && run.task_id == wanted.task && run.agent_id == wanted.agent));
                assert!(matches!(after_task.entity, Entity::Task(task) if task.status == TaskStatus::Done));
                assert!(unit.get_lease(&wanted.task)?.is_none());
                if cut.executions.fetch_add(1, Ordering::SeqCst) == 0 {
                    cut.writer.get().unwrap().arm(crate::container::assembly::CommitFault::RolledBackUnknown).unwrap();
                    selected.store(true, Ordering::Release);
                }
            }
            Ok(())
        }), evidence).await
    }
}

async fn x6_start_rows(
    view: &dyn ReadSnapshot,
    claim: &Lease,
    intent: u64,
) -> (
    Option<Record>,
    Option<Lease>,
    Option<orch_core::store::intents::Intent>,
    Option<Record>,
    Option<Record>,
) {
    (
        view.get(EntityKind::Run, &claim.run).await.unwrap(),
        view.read_lease(&claim.task).await.unwrap(),
        view.read_intent(intent).await.unwrap(),
        view.get(EntityKind::Task, &claim.task).await.unwrap(),
        view.get(EntityKind::Agent, &claim.agent).await.unwrap(),
    )
}

#[tokio::test]
async fn bound_x6_rejects_durable_run_revision() {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::RejectedStart(X6StartChange::RunRevision),
    )
    .await;
}

#[tokio::test]
async fn bound_x6_rejects_durable_process_start() {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::RejectedStart(X6StartChange::ProcessStart),
    )
    .await;
}

#[tokio::test]
async fn bound_x6_rejects_durable_lease_revocation() {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::RejectedStart(X6StartChange::Lease),
    )
    .await;
}

#[tokio::test]
async fn bound_x6_rejects_durable_intent_disappearance() {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::RejectedStart(X6StartChange::Intent),
    )
    .await;
}

#[tokio::test]
async fn bound_x6_rejects_durable_task_receipt() {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::RejectedStart(X6StartChange::Task),
    )
    .await;
}

#[tokio::test]
async fn bound_x6_rejects_durable_agent_receipt() {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::RejectedStart(X6StartChange::Agent),
    )
    .await;
}

async fn bound_x6_intent_response(response: X6IntentResponse) {
    bound_c0_case(
        false,
        true,
        None,
        true,
        C0Completion::ReadStartIntent(response),
    )
    .await;
}

#[tokio::test]
async fn bound_x6_present_intent_matched() {
    bound_x6_intent_response(X6IntentResponse::Matched).await;
}

#[tokio::test]
async fn bound_x6_present_intent_payload() {
    bound_x6_intent_response(X6IntentResponse::Payload).await;
}

#[tokio::test]
async fn bound_x6_present_intent_identity() {
    bound_x6_intent_response(X6IntentResponse::Identity).await;
}

#[tokio::test]
async fn bound_x6_present_intent_created_at() {
    bound_x6_intent_response(X6IntentResponse::CreatedAt).await;
}

#[tokio::test]
async fn bound_x6_present_intent_done_at() {
    bound_x6_intent_response(X6IntentResponse::DoneAt).await;
}

#[tokio::test]
async fn bound_x6_reconciles_running_then_retries_only_the_absent_finish() {
    bound_c0(false, true, None, true).await;
}

// E709: exercise the real local and outbound routes with an installed Book.
async fn e709_controls(
    owner: &crate::container::assembly::Inactive,
) -> (Arc<joined_controls::Controls>, u64) {
    use joined_controls::{Book, Controls};

    let saved = owner
        .storage
        .saved_dispatch(caller())
        .expect("owner switch");
    saved.save(false).await.expect("persist dispatch Off");
    assert_eq!(
        saved.load().await.expect("read saved dispatch"),
        Some(false)
    );
    let controls = Arc::new(Controls::new(std::time::Instant::now));
    controls.step(Book::activate);
    owner.lifecycle.ask_controls(controls.clone());
    assert!(!controls.step(Book::sample).dispatch_on);
    let batch = controls
        .step(Book::register_batch)
        .expect("live batch while Off");
    (controls, batch)
}

#[tokio::test]
async fn e709_local_batch_starts_one_child_with_dispatch_off() {
    use joined_controls::{Launch, LaunchSample, Row};

    let fixture = BoundFixture::new();
    let root = fixture.root.path();
    fixture.init_git();
    let (owner, _) = fixture.build(None).await;
    let task = owner
        .storage
        .transaction(caller(), Lane::Entities, |unit| {
            let mut task = orch_core::test_support::make_task();
            task.id = ORIGINAL_TASK.into();
            task.status = TaskStatus::Todo;
            task.assignee = None;
            task.attempts = 0;
            task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
            let row = unit.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = child_request(ORIGINAL_TASK).agent;
            agent.adapter = "shell".into();
            agent.status = orch_domain::AgentStatus::Idle;
            agent.current_task = None;
            agent.config.command = Some("printf x >> \"$HOME/e709.starts\"".into());
            unit.create(Entity::Agent(Box::new(agent)))?;
            Ok(row)
        })
        .await
        .expect("seed local task and fake agent");
    let (controls, ended) = e709_controls(&owner).await;
    controls.step(|book, seen| book.release_batch(ended, seen));
    let batch = controls
        .step(joined_controls::Book::register_batch)
        .expect("new live batch");
    let runtime = owner.lifecycle.runtime();

    for (key, origin, refusal) in [
        (
            "wrong",
            Origin::Batch(batch + 1),
            joined_controls::Refusal::Interrupted,
        ),
        (
            "ended",
            Origin::Batch(ended),
            joined_controls::Refusal::Interrupted,
        ),
        (
            "automatic",
            Origin::Automatic,
            joined_controls::Refusal::SwitchedOff,
        ),
    ] {
        let launch = Arc::new(Launch::open(controls.clone(), origin, Row::Off).expect("launch"));
        let result = runtime
            .dispatch_controlled(
                Dispatch {
                    task: ORIGINAL_TASK.into(),
                    agent: child_request(ORIGINAL_TASK).agent,
                    key: format!("e709-local-{key}-0123456789"),
                    explicit: false,
                },
                Some(launch.clone()),
            )
            .await
            .expect("local job")
            .wait()
            .await
            .expect("refused completion");
        assert!(
            matches!(result.as_ref(), Ok(Outcome::Blocked(Blocked::Controls(reason))) if *reason == refusal),
            "{result:?}"
        );
        assert_eq!(launch.release(), LaunchSample::default());
        let view = owner.storage.read(caller()).await.expect("refused state");
        assert_eq!(
            view.get(EntityKind::Task, ORIGINAL_TASK)
                .await
                .expect("task row")
                .as_ref(),
            Some(&task)
        );
        assert!(view.read_leases().await.expect("leases").is_empty());
        assert!(
            rows(
                view.as_ref(),
                Filter::Runs {
                    task: Some(ORIGINAL_TASK.into()),
                    agent: None,
                    finished_since: None,
                }
            )
            .await
            .expect("runs")
            .is_empty()
        );
        assert!(!root.join("e709.starts").exists());
    }

    let launch = Arc::new(
        Launch::open(controls.clone(), Origin::Batch(batch), Row::Off).expect("batch launch"),
    );
    let job = runtime
        .dispatch_controlled(
            Dispatch {
                task: ORIGINAL_TASK.into(),
                agent: child_request(ORIGINAL_TASK).agent,
                key: "e709-local-positive-0123456789".into(),
                explicit: false,
            },
            Some(launch.clone()),
        )
        .await
        .expect("local batch job");
    let result = tokio::time::timeout(HANG_GUARD, job.wait())
        .await
        .expect("local batch completes")
        .expect("local response");
    assert!(
        matches!(result.as_ref(), Ok(Outcome::Finished(_))),
        "{result:?}"
    );
    let sample = launch.release();
    assert!(sample.effect_possible);
    assert_eq!(sample.runs.len(), 1);
    let view = owner.storage.read(caller()).await.expect("committed state");
    let run = view
        .get(EntityKind::Run, &sample.runs[0])
        .await
        .expect("run read");
    assert!(
        matches!(run, Some(Record { entity: Entity::Run(run), .. }) if run.task_id == ORIGINAL_TASK)
    );
    assert_eq!(
        std::fs::read(root.join("e709.starts")).expect("child marker"),
        b"x"
    );
    drop(view);
    controls.step(|book, seen| book.release_batch(batch, seen));
    owner.lifecycle.shutdown().await;
    fixture.close(owner).await;
}

// R85 (T24 7.7): the disk floor on the actual local route, both origins.
mod disk_floor_route {
    use super::*;
    use crate::attention::inputs::DiskProbe;
    use crate::container::assembly::Inactive;
    use crate::disk_floor::FilesystemSpace;
    use crate::orchestrator::lifecycle_v2::assembly::{
        self, StartReceipt, admission::DiskAdmission,
    };
    use joined_controls::{Book, Row};
    use std::path::{Path, PathBuf};

    const DATA: &str = "/invented/data";
    const WORKSPACES: &str = "/invented/workspaces";
    const GIB: u64 = 1024 * 1024 * 1024;
    const AT_FLOOR: u64 = 5 * GIB;
    const SHORT: u64 = 5 * GIB - 1;

    /// What each filesystem answers next: free bytes, no answer, or never.
    #[derive(Clone, Copy)]
    enum Reading {
        Free(u64),
        Denied,
        Hung,
        Held,
    }

    struct Probe {
        readings: std::sync::Mutex<[Reading; 2]>,
        samples: AtomicUsize,
        entered: tokio::sync::Notify,
        dropped: AtomicUsize,
        resume: tokio::sync::Semaphore,
    }

    struct Dropped<'a>(&'a AtomicUsize);

    impl Drop for Dropped<'_> {
        fn drop(&mut self) {
            self.0.fetch_add(1, Ordering::SeqCst);
        }
    }

    impl Probe {
        fn read(&self, data: Reading, workspaces: Reading) {
            *self.readings.lock().expect("readings") = [data, workspaces];
        }
    }

    #[async_trait::async_trait]
    impl DiskProbe for Probe {
        async fn space(&self, path: &Path) -> std::io::Result<FilesystemSpace> {
            self.samples.fetch_add(1, Ordering::SeqCst);
            let index = usize::from(path == Path::new(WORKSPACES));
            let reading = self.readings.lock().expect("readings")[index];
            match reading {
                Reading::Free(available_bytes) => Ok(FilesystemSpace {
                    available_bytes,
                    total_bytes: 10 * GIB,
                }),
                Reading::Denied => Err(std::io::ErrorKind::PermissionDenied.into()),
                Reading::Held => {
                    self.entered.notify_one();
                    self.resume
                        .acquire()
                        .await
                        .expect("disk gate remains open")
                        .forget();
                    Ok(FilesystemSpace {
                        available_bytes: AT_FLOOR,
                        total_bytes: 10 * GIB,
                    })
                }
                Reading::Hung => {
                    let _dropped = Dropped(&self.dropped);
                    self.entered.notify_one();
                    std::future::pending().await
                }
            }
        }
    }

    struct Held {
        fixture: BoundFixture,
        owner: Inactive,
        probe: Arc<Probe>,
        writer: crate::container::assembly::CommitControl,
    }

    /// One invented project with one task and one fake agent, its runtime held
    /// to a scripted disk floor.
    async fn held(status: TaskStatus, attempts: u32) -> Held {
        held_with_gate(status, attempts, None).await
    }

    async fn held_with_gate(
        status: TaskStatus,
        attempts: u32,
        gate: Option<Arc<crate::container::held_launch::HoldGate>>,
    ) -> Held {
        let fixture = BoundFixture::new();
        fixture.init_git();
        let (owner, writer) = fixture.build(gate).await;
        owner
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let mut task = orch_core::test_support::make_task();
                task.id = ORIGINAL_TASK.into();
                task.status = status;
                task.assignee = None;
                task.attempts = attempts;
                task.max_attempts = 3;
                task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                unit.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = child_request(ORIGINAL_TASK).agent;
                agent.adapter = "shell".into();
                agent.status = orch_domain::AgentStatus::Idle;
                agent.current_task = None;
                agent.config.command = Some("printf x >> \"$HOME/r85.starts\"".into());
                unit.create(Entity::Agent(Box::new(agent)))?;
                Ok(())
            })
            .await
            .expect("seed local task and fake agent");
        let probe = Arc::new(Probe {
            readings: std::sync::Mutex::new([Reading::Free(AT_FLOOR); 2]),
            samples: AtomicUsize::new(0),
            entered: tokio::sync::Notify::new(),
            dropped: AtomicUsize::new(0),
            resume: tokio::sync::Semaphore::new(0),
        });
        owner.lifecycle.ask_disk(Arc::new(DiskAdmission::new(
            probe.clone(),
            PathBuf::from(DATA),
            PathBuf::from(WORKSPACES),
        )));
        Held {
            fixture,
            owner,
            probe,
            writer,
        }
    }

    fn request(key: &str) -> Dispatch {
        Dispatch {
            task: ORIGINAL_TASK.into(),
            agent: child_request(ORIGINAL_TASK).agent,
            key: format!("r85-{key}-0123456789"),
            explicit: false,
        }
    }

    impl Held {
        /// The tick's entry, or with `by_owner` the one a task run asks through.
        async fn start(&self, by_owner: bool, request: Dispatch) -> Result<Job> {
            let runtime = self.owner.lifecycle.runtime();
            if by_owner {
                runtime.dispatch_for_owner(&caller(), request).await
            } else {
                runtime.dispatch(request).await
            }
        }

        async fn settled(&self, job: Job) -> Completion {
            tokio::time::timeout(HANG_GUARD, job.wait())
                .await
                .expect("the start settles")
                .expect("local response")
        }

        /// Every row a local start writes, and the fake agent's own mark.
        async fn state(&self) -> (Option<Record>, Option<Record>, usize, usize, bool) {
            let view = self.owner.storage.read(caller()).await.expect("state");
            let agent = child_request(ORIGINAL_TASK).agent;
            let runs = Filter::Runs {
                task: Some(ORIGINAL_TASK.into()),
                agent: None,
                finished_since: None,
            };
            (
                view.get(EntityKind::Task, ORIGINAL_TASK)
                    .await
                    .expect("task row"),
                view.get(EntityKind::Agent, &agent)
                    .await
                    .expect("agent row"),
                view.read_leases().await.expect("leases").len(),
                rows(view.as_ref(), runs).await.expect("runs").len(),
                self.fixture.root.path().join("r85.starts").exists(),
            )
        }

        async fn close(self) {
            self.owner.lifecycle.shutdown().await;
            self.fixture.close(self.owner).await;
        }
    }

    #[tokio::test]
    async fn r85_local_starts_of_both_origins_are_refused_and_write_nothing() {
        for by_owner in [false, true] {
            let held = held(TaskStatus::Todo, 0).await;
            let before = held.state().await;
            assert_eq!((before.2, before.3, before.4), (0, 0, false));
            for (data, workspaces, low) in [
                (Reading::Free(SHORT), Reading::Free(AT_FLOOR), true),
                (Reading::Free(AT_FLOOR), Reading::Free(SHORT), true),
                (Reading::Denied, Reading::Free(AT_FLOOR), false),
                (Reading::Free(SHORT), Reading::Denied, false),
            ] {
                held.probe.read(data, workspaces);
                let job = held.start(by_owner, request("one")).await.expect("job");
                let result = held.settled(job).await;
                let refused = match result.as_ref() {
                    Ok(Outcome::Blocked(Blocked::DiskFloor)) => Some(true),
                    Ok(Outcome::Blocked(Blocked::DiskUnavailable)) => Some(false),
                    _ => None,
                };
                assert_eq!(refused, Some(low), "{by_owner} {result:?}");
                assert_eq!(held.state().await, before, "a refused start wrote");
            }
            // The same key starts once both are at their floor, so no refusal
            // stored it.
            held.probe
                .read(Reading::Free(AT_FLOOR), Reading::Free(AT_FLOOR));
            let job = held.start(by_owner, request("one")).await.expect("job");
            let result = held.settled(job).await;
            assert!(
                matches!(result.as_ref(), Ok(Outcome::Finished(_))),
                "{by_owner} {result:?}"
            );
            let after = held.state().await;
            assert_eq!((after.3, after.4), (1, true));
            assert_ne!(after.0, before.0);
            held.close().await;
        }
    }

    #[tokio::test]
    async fn native_start_has_the_agent_prompt_on_disk_before_tx2() {
        let (gate, mut helpers) = crate::container::held_launch::HoldGate::new();
        let held = held_with_gate(TaskStatus::Todo, 0, Some(gate)).await;
        let launch = request("custody");
        let agent = launch.agent.clone();
        held.owner
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let mut row = unit.get(EntityKind::Agent, &agent)?.expect("seeded agent");
                let Entity::Agent(agent) = &mut row.entity else {
                    panic!("agent row")
                };
                agent.config.command = Some(
                    r#"printf '%s' "$ORCHESTRY_TASK_PROMPT" > "$HOME/received-prompt""#.into(),
                );
                unit.update(row.entity, row.revision)?;
                Ok(())
            })
            .await
            .expect("configure the synthetic child");
        let job = held.start(false, launch).await.expect("start job");
        let helper = tokio::time::timeout(HANG_GUARD, helpers.recv())
            .await
            .expect("held launch arrives")
            .expect("one held helper");

        let filter = Filter::Runs {
            task: Some(ORIGINAL_TASK.into()),
            agent: None,
            finished_since: None,
        };
        let view = held
            .owner
            .storage
            .read(caller())
            .await
            .expect("pre-TX2 snapshot");
        let records = rows(view.as_ref(), filter.clone())
            .await
            .expect("preparing Run");
        let [record] = records.as_slice() else {
            panic!("one preparing Run")
        };
        let Entity::Run(run) = &record.entity else {
            panic!("Run row")
        };
        assert_eq!(run.status, RunStatus::Preparing);
        assert!(run.prompt.is_empty());
        drop(view);

        let root = held.fixture.root.path();
        let received = root.join("received-prompt");
        assert!(!received.exists(), "held agent has not received the prompt");
        let mut objects = BTreeSet::new();
        for first in std::fs::read_dir(root.join("data/blobs/sha256")).expect("object tree") {
            for second in
                std::fs::read_dir(first.expect("first shard").path()).expect("first directory")
            {
                for object in std::fs::read_dir(second.expect("second shard").path())
                    .expect("second directory")
                {
                    objects.insert(object.expect("prompt object").path());
                }
            }
        }

        helper.proceed();
        let settled = held.settled(job).await;
        assert!(
            matches!(settled.as_ref(), Ok(Outcome::Finished(_))),
            "{settled:?}"
        );
        let view = held
            .owner
            .storage
            .read(caller())
            .await
            .expect("settled snapshot");
        let records = rows(view.as_ref(), filter).await.expect("settled Run");
        let [record] = records.as_slice() else {
            panic!("one settled Run")
        };
        let Entity::Run(run) = &record.entity else {
            panic!("Run row")
        };
        assert!(!run.prompt.is_empty());
        let hash = BlobHash::of(run.prompt.as_bytes()).to_string();
        let path = root
            .join("data/blobs/sha256")
            .join(&hash[..2])
            .join(&hash[2..4])
            .join(&hash);
        assert!(
            objects.contains(&path),
            "the eventual reference was already on disk while held"
        );
        assert_eq!(
            std::fs::read(path).expect("native prompt object"),
            run.prompt.as_bytes()
        );
        let agent_prompt =
            std::fs::read_to_string(received).expect("released child wrote its input");
        assert!(
            agent_prompt == run.prompt
                || agent_prompt
                    .strip_suffix(&run.prompt)
                    .is_some_and(|system| system.ends_with("\n\n")),
            "the stored prompt is the user text delivered to the adapter",
        );
        drop(view);
        held.close().await;
    }

    #[tokio::test]
    async fn disk_floor_refusal_creates_no_held_child_with_native_staging() {
        let (gate, mut helpers) = crate::container::held_launch::HoldGate::new();
        let held = held_with_gate(TaskStatus::Todo, 0, Some(gate)).await;
        held.probe
            .read(Reading::Free(SHORT), Reading::Free(AT_FLOOR));
        let before = held.state().await;
        let job = held
            .start(false, request("floor-custody"))
            .await
            .expect("start request");
        let settled = held.settled(job).await;
        assert!(
            matches!(settled.as_ref(), Ok(Outcome::Blocked(Blocked::DiskFloor))),
            "{settled:?}"
        );
        assert!(matches!(
            helpers.try_recv(),
            Err(tokio::sync::mpsc::error::TryRecvError::Empty)
        ));
        assert_eq!(held.state().await, before);
        held.close().await;
    }

    struct StagingProbe {
        storage: SqliteStorage,
        parked: Option<tokio::sync::Notify>,
        dropped: AtomicBool,
        calls: AtomicUsize,
    }

    #[async_trait::async_trait]
    impl PromptStaging for StagingProbe {
        async fn stage(
            &self,
            prompt: String,
        ) -> orch_core::store::Result<(String, Box<dyn start::StagedPrompt>)> {
            self.calls.fetch_add(1, Ordering::SeqCst);
            let Some(parked) = &self.parked else {
                return Err(StoreError::Backend(orch_core::Error::other(
                    "synthetic staging refusal",
                )));
            };
            struct Custody<'a>(orch_infra::sqlite::StagedRunPrompt, &'a AtomicBool);
            impl Drop for Custody<'_> {
                fn drop(&mut self) {
                    self.1.store(true, Ordering::SeqCst);
                }
            }
            let hold = self
                .storage
                .stage_run_prompt(&prompt, &Default::default())?;
            let custody = Custody(hold, &self.dropped);
            assert!(custody.0.matches(&prompt));
            parked.notify_one();
            std::future::pending().await
        }
    }

    async fn pre_factory_fixture(park: bool) -> (Fixture, Runtime, Arc<StagingProbe>) {
        let fixture = Fixture::new("sqlite").await;
        let root = fixture.root.path();
        std::fs::create_dir(root.join(".orchestry")).expect("invented project path");
        seed_bound_children(fixture.storage.as_ref()).await;
        let deps = cascade_dependencies(&fixture, root).await;
        let spool = crate::orchestrator::lifecycle_v2::finish::disposal_test_spool(&fixture).await;
        let storage = fixture.sqlite.as_ref().expect("SQLite fixture").clone();
        let authority = crate::container::restart_authority::Authority::begin(
            Arc::new(storage.clone()),
            caller(),
        )
        .await
        .expect("bind to the fixture's SQLite lineage");
        let runtime = Runtime::new_bound_r41(deps, spool, Arc::new(authority))
            .await
            .expect("inactive runtime");
        let probe = Arc::new(StagingProbe {
            storage,
            parked: park.then(tokio::sync::Notify::new),
            dropped: AtomicBool::new(false),
            calls: AtomicUsize::new(0),
        });
        runtime.stage_prompts_with(probe.clone());
        (fixture, runtime, probe)
    }

    #[tokio::test]
    async fn staging_refusal_settles_before_the_factory_is_called() {
        let (fixture, runtime, probe) = pre_factory_fixture(false).await;
        let job = runtime
            .dispatch(request("stage-error"))
            .await
            .expect("start job");
        let result = tokio::time::timeout(HANG_GUARD, job.wait())
            .await
            .expect("start settled")
            .expect("worker reply");
        assert!(
            matches!(result.as_ref(), Ok(Outcome::Finished(_))),
            "{result:?}"
        );
        assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
        let view = fixture
            .storage
            .read(caller())
            .await
            .expect("native snapshot");
        let records = rows(
            view.as_ref(),
            Filter::Runs {
                task: Some(ORIGINAL_TASK.into()),
                agent: None,
                finished_since: None,
            },
        )
        .await
        .expect("failed Run");
        let [record] = records.as_slice() else {
            panic!("one failed Run")
        };
        let Entity::Run(run) = &record.entity else {
            panic!("Run row")
        };
        assert_eq!(run.status, RunStatus::Failed);
        assert!(
            run.error
                .as_deref()
                .is_some_and(|error| error.contains("synthetic staging refusal"))
        );
        assert!(run.pid.is_none() && run.prompt.is_empty());
        assert!(view.read_leases().await.expect("leases").is_empty());
        drop(view);
        runtime.shutdown().await;
        drop(runtime);
        fixture
            .sqlite
            .expect("SQLite fixture")
            .close()
            .await
            .expect("close invented storage");
    }

    #[tokio::test]
    async fn stopping_or_cancelling_pre_factory_drops_staged_custody() {
        for stop in [false, true] {
            let (fixture, runtime, probe) = pre_factory_fixture(true).await;
            let job = runtime
                .dispatch(request("parked-stage"))
                .await
                .expect("start job");
            tokio::time::timeout(
                HANG_GUARD,
                probe.parked.as_ref().expect("stage barrier").notified(),
            )
            .await
            .expect("the rendered prompt was staged");
            assert!(!probe.dropped.load(Ordering::SeqCst));
            if stop {
                runtime.shutdown().await;
            } else {
                assert!(runtime.cancel(ORIGINAL_TASK).await);
            }
            let _result = tokio::time::timeout(HANG_GUARD, job.wait())
                .await
                .expect("start settled")
                .expect("worker reply");
            assert!(probe.dropped.load(Ordering::SeqCst));
            assert_eq!(probe.calls.load(Ordering::SeqCst), 1);
            let view = fixture
                .storage
                .read(caller())
                .await
                .expect("native snapshot");
            let records = rows(
                view.as_ref(),
                Filter::Runs {
                    task: Some(ORIGINAL_TASK.into()),
                    agent: None,
                    finished_since: None,
                },
            )
            .await
            .expect("settled Run");
            let [record] = records.as_slice() else {
                panic!("one Run")
            };
            let Entity::Run(run) = &record.entity else {
                panic!("Run row")
            };
            assert!(run.pid.is_none() && run.prompt.is_empty());
            drop(view);
            if !stop {
                runtime.shutdown().await;
            }
            drop(runtime);
            fixture
                .sqlite
                .expect("SQLite fixture")
                .close()
                .await
                .expect("close invented storage");
        }
    }

    #[tokio::test]
    async fn r85_a_spent_retry_budget_is_not_written_under_the_floor() {
        let held = held(TaskStatus::Retrying, 3).await;
        let before = held.state().await;
        held.probe
            .read(Reading::Free(SHORT), Reading::Free(AT_FLOOR));
        let job = held.start(false, request("spent")).await.expect("job");
        let result = held.settled(job).await;
        assert!(
            matches!(result.as_ref(), Ok(Outcome::Blocked(Blocked::DiskFloor))),
            "{result:?}"
        );
        assert_eq!(held.state().await, before);

        held.probe
            .read(Reading::Free(AT_FLOOR), Reading::Free(AT_FLOOR));
        let job = held.start(false, request("spent")).await.expect("job");
        let result = held.settled(job).await;
        assert!(
            matches!(result.as_ref(), Ok(Outcome::Exhausted(1))),
            "{result:?}"
        );
        assert_ne!(held.state().await.0, before.0);
        held.close().await;
    }

    #[tokio::test]
    async fn r85_a_stored_receipt_and_a_changed_body_precede_the_floor() {
        for by_owner in [false, true] {
            let held = held(TaskStatus::Todo, 0).await;
            let job = held.start(by_owner, request("kept")).await.expect("job");
            let result = held.settled(job).await;
            assert!(
                matches!(result.as_ref(), Ok(Outcome::Finished(_))),
                "{result:?}"
            );
            let started = held.state().await;
            let samples = held.probe.samples.load(Ordering::SeqCst);
            held.probe.read(Reading::Free(SHORT), Reading::Denied);

            let job = held.start(by_owner, request("kept")).await.expect("job");
            let replayed = held.settled(job).await;
            assert!(
                matches!(replayed.as_ref(), Ok(Outcome::Replay(Some(_)))),
                "{replayed:?}"
            );
            let changed = Dispatch {
                explicit: true,
                ..request("kept")
            };
            let conflict = held.start(by_owner, changed).await.map(drop);
            assert!(
                matches!(
                    &conflict,
                    Err(Error::Start(error)) if matches!(**error, StartError::RequestKeyConflict)
                ),
                "{conflict:?}"
            );
            assert_eq!(held.probe.samples.load(Ordering::SeqCst), samples);
            assert_eq!(held.state().await, started);
            held.close().await;
        }
    }

    async fn start_before_prepare(held: &Held) -> Job {
        held.probe.read(Reading::Held, Reading::Free(AT_FLOOR));
        let job = held
            .start(false, request("before-prepare"))
            .await
            .expect("start registered");
        tokio::time::timeout(HANG_GUARD, held.probe.entered.notified())
            .await
            .expect("start reached the disk sample after selection");
        job
    }

    #[tokio::test]
    async fn stale_selection_rolls_back_and_allows_a_fresh_start() {
        let held = held(TaskStatus::Todo, 0).await;
        let job = start_before_prepare(&held).await;
        held.owner
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                let row = unit
                    .get(EntityKind::Task, ORIGINAL_TASK)?
                    .expect("selected task");
                let Entity::Task(mut task) = row.entity else {
                    panic!("task row");
                };
                task.title = "changed while the first start waited".into();
                unit.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .expect("revise selected task");
        let revised = held.state().await;
        held.probe.resume.add_permits(1);
        let refused = held.settled(job).await;
        assert!(
            matches!(refused.as_ref(), Err(Error::Start(start))
            if matches!(start.as_ref(), StartError::Store(StoreError::StaleRevision { kind: EntityKind::Task, .. }))),
            "{refused:?}"
        );
        assert_eq!(held.state().await, revised);

        held.probe
            .read(Reading::Free(AT_FLOOR), Reading::Free(AT_FLOOR));
        let next = held
            .start(false, request("fresh-selection"))
            .await
            .expect("fresh start admitted");
        let next = held.settled(next).await;
        assert!(
            matches!(next.as_ref(), Ok(Outcome::Finished(Disposition::Committed))),
            "{next:?}"
        );
        held.close().await;
    }

    #[tokio::test]
    async fn unconfirmed_preparing_write_still_closes_admission() {
        use crate::container::assembly::CommitFault;

        let held = held(TaskStatus::Todo, 0).await;
        let before = held.state().await;
        let job = start_before_prepare(&held).await;
        held.writer
            .arm(CommitFault::RolledBackUnknown)
            .expect("arm the preparing COMMIT fault");
        held.probe.resume.add_permits(1);
        let refused = held.settled(job).await;
        assert!(
            matches!(refused.as_ref(), Err(Error::Start(start))
            if matches!(start.as_ref(), StartError::PrepareUnknown { .. })),
            "{refused:?}"
        );
        assert_eq!(held.state().await, before);

        let runtime = held.owner.lifecycle.runtime();
        assert!(matches!(
            held.start(false, request("after-unknown")).await,
            Err(Error::Stopped)
        ));
        assert!(matches!(runtime.admit_claim().await, Err(Error::Stopped)));
        assert!(matches!(
            runtime.admit_transition().await,
            Err(Error::Stopped)
        ));
        assert_eq!(runtime.drain().await.failed, 1);
        assert_eq!(held.owner.lifecycle.take_errors().await.len(), 1);
        held.close().await;
    }

    fn receipt_request(key: &str) -> assembly::Request {
        let Dispatch {
            task,
            agent,
            key,
            explicit,
        } = request(key);
        assembly::Request {
            task,
            agent,
            key,
            explicit,
        }
    }

    #[tokio::test]
    async fn start_receipt_follows_release_and_precedes_job_completion() {
        let held = held(TaskStatus::Todo, 0).await;
        let (controls, batch) = e709_controls(&held.owner).await;
        let launch =
            Launch::open(controls.clone(), Origin::Batch(batch), Row::Off).expect("launch request");
        let (at_release, release_reached) = oneshot::channel();
        let (release, hold_release) = oneshot::channel();
        let (at_outcome, outcome_reached) = oneshot::channel();
        let (complete, hold_outcome) = oneshot::channel();
        let lifecycle = &held.owner.lifecycle;
        lifecycle
            .runtime()
            .bound_test
            .as_ref()
            .expect("test owner")
            .controls
            .lock()
            .expect("control setup")
            .insert(
                ORIGINAL_TASK.into(),
                Box::new(move |control| {
                    *control.seams.before_release.lock().expect("hold release") =
                        Some((at_release, hold_release));
                    *control
                        .seams
                        .before_worker_outcome
                        .lock()
                        .expect("hold job") = Some((at_outcome, hold_outcome));
                }),
            );
        let (began, job) = lifecycle
            .start_controlled(receipt_request("receipt"), Arc::new(launch))
            .await
            .expect("retained worker");
        let mut began = std::pin::pin!(began.wait());
        let mut job = std::pin::pin!(job.wait());
        tokio::time::timeout(HANG_GUARD, release_reached)
            .await
            .expect("worker before release")
            .expect("release barrier");
        assert!(futures::poll!(began.as_mut()).is_pending());
        assert!(futures::poll!(job.as_mut()).is_pending());
        release.send(()).expect("allow release");
        let began = tokio::time::timeout(HANG_GUARD, began.as_mut())
            .await
            .expect("start decision")
            .expect("start reply");
        let Began::Released { run } = began else {
            panic!("expected release, got {began:?}");
        };
        controls.step(|book, seen| book.release_batch(batch, seen));
        assert!(
            controls.step(Book::register_batch).is_ok(),
            "released seat settled"
        );
        tokio::time::timeout(HANG_GUARD, outcome_reached)
            .await
            .expect("worker before completion reply")
            .expect("job barrier");
        assert!(futures::poll!(job.as_mut()).is_pending());
        complete.send(()).expect("allow completion reply");
        let completion = tokio::time::timeout(HANG_GUARD, job.as_mut())
            .await
            .expect("worker completion")
            .expect("completion reply");
        assert!(!completion.failed());
        let (replayed, replay_job) = lifecycle
            .start_controlled(
                receipt_request("receipt"),
                Arc::new(Launch::open(controls, Origin::Owner, Row::Off).expect("replay observer")),
            )
            .await
            .expect("stored receipt");
        assert!(matches!(
            replayed.wait().await.expect("replay reply"),
            Began::Replayed { run: Some(replay) } if replay == run
        ));
        assert!(replay_job.wait().await.expect("replay job").replayed());
        held.close().await;
    }

    #[tokio::test]
    async fn start_receipt_refuses_stale_batches_and_observes_stop() {
        let held = held(TaskStatus::Todo, 0).await;
        let (controls, batch) = e709_controls(&held.owner).await;
        let before = held.state().await;
        let lifecycle = &held.owner.lifecycle;
        let stale = Launch::open(controls.clone(), Origin::Batch(batch + 1), Row::Off)
            .expect("stale batch request");
        let (began, job) = lifecycle
            .start_controlled(receipt_request("stale"), Arc::new(stale))
            .await
            .expect("worker");
        let began = tokio::time::timeout(HANG_GUARD, began.wait())
            .await
            .expect("early refusal")
            .expect("refusal reply");
        assert!(matches!(
            began, Began::Ended(outcome)
                if outcome.typed() == assembly::typed::Settled::Blocked("interrupted")
        ));
        assert!(job.wait().await.expect("completion reply").blocked());
        assert_eq!(held.probe.samples.load(Ordering::SeqCst), 0);
        assert_eq!(held.state().await, before);

        held.probe.read(Reading::Hung, Reading::Free(AT_FLOOR));
        let active = Launch::open(controls.clone(), Origin::Batch(batch), Row::Off)
            .expect("active batch request");
        let (began, job) = lifecycle
            .start_controlled(receipt_request("stop"), Arc::new(active))
            .await
            .expect("worker");
        tokio::time::timeout(HANG_GUARD, held.probe.entered.notified())
            .await
            .expect("active batch reached disk sampling");
        controls.fences().publish_stop(std::time::Instant::now());
        let began = tokio::time::timeout(HANG_GUARD, began.wait())
            .await
            .expect("Stop cuts off sampling")
            .expect("refusal reply");
        assert!(matches!(
            began, Began::Ended(outcome)
                if outcome.typed() == assembly::typed::Settled::Blocked("shutting_down")
        ));
        assert!(job.wait().await.expect("completion reply").blocked());
        assert_eq!(held.state().await, before);
        held.close().await;
    }

    #[tokio::test]
    async fn start_receipt_refuses_a_batch_without_the_lifecycle_book() {
        let held = held(TaskStatus::Todo, 0).await;
        let before = held.state().await;
        let controls = Arc::new(joined_controls::Controls::new(std::time::Instant::now));
        controls.step(Book::activate);
        let batch = controls.step(Book::register_batch).expect("foreign batch");
        let launch =
            Launch::open(controls, Origin::Batch(batch), Row::Off).expect("launch request");
        let (began, job) = held
            .owner
            .lifecycle
            .start_controlled(receipt_request("no-book"), Arc::new(launch))
            .await
            .expect("worker");
        let began = tokio::time::timeout(HANG_GUARD, began.wait())
            .await
            .expect("no-book refusal")
            .expect("refusal reply");
        assert!(matches!(
            began, Began::Ended(outcome)
                if outcome.typed() == assembly::typed::Settled::Blocked("interrupted")
        ));
        assert!(job.wait().await.expect("completion reply").blocked());
        assert_eq!(held.probe.samples.load(Ordering::SeqCst), 0);
        assert_eq!(held.state().await, before);
        held.close().await;
    }

    #[tokio::test]
    async fn start_receipt_reports_worker_lost() {
        let held = held(TaskStatus::Todo, 0).await;
        let (controls, batch) = e709_controls(&held.owner).await;
        let launch = Launch::open(controls, Origin::Batch(batch), Row::Off).expect("active batch");
        held.probe.read(Reading::Hung, Reading::Free(AT_FLOOR));
        let (send, response) = oneshot::channel();
        let job = held
            .owner
            .lifecycle
            .runtime()
            .start_controlled(request("lost"), Arc::new(launch), send)
            .await
            .expect("worker");
        tokio::time::timeout(HANG_GUARD, held.probe.entered.notified())
            .await
            .expect("worker is waiting before final admission");
        job.worker.as_ref().expect("owned worker").abort();
        let result = tokio::time::timeout(HANG_GUARD, StartReceipt(response).wait())
            .await
            .expect("loss closes the receipt");
        assert_eq!(
            result.expect_err("lost start").typed(),
            assembly::typed::Failure::WorkerLost
        );
        assert!(matches!(job.wait().await, Err(Error::WorkerLost)));
        held.close().await;
    }

    #[derive(Debug, Clone, Copy)]
    enum Stop {
        Task,
        Daemon,
        Loss,
    }

    #[tokio::test]
    async fn r85_a_stop_or_loss_during_a_sample_refuses_without_a_write() {
        for stop in [Stop::Task, Stop::Daemon, Stop::Loss] {
            let held = held(TaskStatus::Todo, 0).await;
            let (controls, _) = e709_controls(&held.owner).await;
            let before = held.state().await;
            held.probe.read(Reading::Hung, Reading::Free(AT_FLOOR));
            let job = held.start(true, request("stopped")).await.expect("job");
            tokio::time::timeout(HANG_GUARD, held.probe.entered.notified())
                .await
                .expect("the sample is waiting");
            match stop {
                Stop::Task => {
                    assert!(held.owner.lifecycle.cancel(ORIGINAL_TASK).await);
                }
                Stop::Daemon => {
                    controls.fences().publish_stop(std::time::Instant::now());
                }
                Stop::Loss => {
                    controls.fences().publish_loss();
                    controls.fences().publish_stop(std::time::Instant::now());
                }
            }
            let result = held.settled(job).await;
            let expected = match (stop, result.as_ref()) {
                (Stop::Task, Ok(Outcome::Cancelled)) => true,
                (Stop::Daemon, Ok(Outcome::Blocked(Blocked::Controls(refusal)))) => {
                    *refusal == joined_controls::Refusal::ShuttingDown
                }
                (Stop::Loss, Ok(Outcome::Blocked(Blocked::Controls(refusal)))) => {
                    *refusal == joined_controls::Refusal::OwnershipLost
                }
                _ => false,
            };
            assert!(expected, "{stop:?} {result:?}");
            assert_eq!(held.probe.dropped.load(Ordering::SeqCst), 1);
            assert_eq!(held.state().await, before, "{stop:?} wrote");
            held.close().await;
        }
    }
}

mod peer_contest {
    use super::*;
    use crate::{
        orchestrator::lifecycle_v2::{
            assembly,
            outbound::{Dispatched, Request},
        },
        peer_facade::runtime::{Error as PeerError, Phase},
    };
    use futures::FutureExt;
    use orch_core::{
        remote::{
            RemoteBridge, RemoteExecuteHandle, RemoteExecutionAuthority, RemoteOutcome,
            RemoteRunEvent, RemoteSubmit,
        },
        store::leases::restart::{
            ExecutionIdentity, KnownPeerClosure, PeerAuthority, PeerReservation,
            PeerReservationState, PeerTransition,
        },
    };
    use std::{panic::AssertUnwindSafe, sync::Mutex as StdMutex};
    use tokio::sync::{Notify, Semaphore, mpsc};

    const ALIAS: &str = "fixture";
    const WORKER: &str = "synthetic-worker";
    const AGENT: &str = "remote-fixture";

    struct Transport {
        controller: String,
        issuer: Box<dyn PeerAuthority>,
        link: StdMutex<Option<Box<dyn orch_core::store::leases::restart::PeerLink>>>,
        pin: StdMutex<Option<String>>,
        submitted: StdMutex<Vec<RemoteSubmit>>,
        events: StdMutex<Option<mpsc::UnboundedSender<RemoteRunEvent>>>,
        event_binding: StdMutex<Option<Arc<Notify>>>,
        crossed: AtomicBool,
        attached: Notify,
        attach_release: Semaphore,
        terminal_queries: StdMutex<Vec<PeerTransition>>,
        acknowledgements: StdMutex<Vec<PeerReservation>>,
        fail_ack: AtomicBool,
        ack_failed: AtomicUsize,
        fail_attachments: AtomicBool,
        cancellations: StdMutex<Vec<(String, String)>>,
        // The native close discards queued commands for this reservation.
        // The E903 tests arm the corresponding queue on the scripted bridge.
        cancel_queue: StdMutex<Option<Vec<String>>>,
        terminal_outcome: StdMutex<Option<RemoteOutcome>>,
    }

    impl Transport {
        fn open_stream(&self) -> RemoteExecuteHandle {
            let (sender, events) = mpsc::unbounded_channel();
            assert!(
                self.events
                    .lock()
                    .expect("stream slot")
                    .replace(sender)
                    .is_none()
            );
            RemoteExecuteHandle {
                pid: 0,
                events: Box::pin(futures::stream::unfold(events, |mut events| async move {
                    events.recv().await.map(|event| (event, events))
                })),
            }
        }

        fn buffer_event(&self) {
            use orch_core::adapter::{AgentEvent, AgentEventKind};

            self.events
                .lock()
                .expect("stream sender")
                .as_ref()
                .expect("live event sender")
                .send(RemoteRunEvent::Numbered {
                    seq: 1,
                    event: AgentEvent::new(
                        AgentEventKind::Output,
                        "2027-01-01T00:00:00.000Z",
                        serde_json::json!({"text": "buffered output"}),
                    ),
                })
                .expect("buffer one event");
        }
    }

    #[async_trait::async_trait]
    impl RemoteBridge for Transport {
        fn submit(&self, _: RemoteSubmit) -> orch_core::Result<RemoteExecuteHandle> {
            panic!("fixture only accepts the native original Submit");
        }

        async fn cancel(&self, alias: &str, key: &str) -> orch_core::Result<()> {
            assert_eq!(alias, ALIAS);
            assert_eq!(self.pin.lock().unwrap().as_deref(), Some(key));
            self.cancellations
                .lock()
                .unwrap()
                .push((alias.into(), key.into()));
            if let Some(queue) = self.cancel_queue.lock().expect("cancel queue").as_mut() {
                queue.push(key.into());
            }
            Ok(())
        }

        async fn send_msg(&self, _: &str, _: &orch_domain::Message) -> orch_core::Result<()> {
            panic!("this fixture has no message sender");
        }
    }

    #[async_trait::async_trait]
    impl RemoteExecutionAuthority for Transport {
        fn preflight_original(&self, request: &RemoteSubmit) -> orch_core::Result<()> {
            assert_eq!(
                (request.alias.as_str(), request.agent_id.as_str()),
                (ALIAS, AGENT)
            );
            assert!(!request.prompt.is_empty());
            Ok(())
        }

        fn pin_selected(&self, alias: &str, key: &str, worker: &str) -> orch_core::Result<()> {
            assert_eq!((alias, worker), (ALIAS, WORKER));
            assert!(self.pin.lock().unwrap().replace(key.into()).is_none());
            Ok(())
        }

        fn submit_original(&self, request: RemoteSubmit) -> orch_core::Result<RemoteExecuteHandle> {
            assert_eq!(
                self.pin.lock().unwrap().as_deref(),
                Some(request.exec_key.as_str())
            );
            self.submitted.lock().unwrap().push(request);
            Ok(self.open_stream())
        }

        fn original_binding(&self, alias: &str, key: &str) -> orch_core::Result<ExecutionIdentity> {
            assert_eq!(alias, ALIAS);
            assert_eq!(self.pin.lock().unwrap().as_deref(), Some(key));
            if let Some(binding) = self
                .event_binding
                .lock()
                .expect("event binding witness")
                .take()
            {
                binding.notify_one();
            }
            Ok(ExecutionIdentity::PeerV2 {
                controller_id: self.controller.clone(),
                alias: alias.into(),
                execution_key: if self.crossed.load(Ordering::SeqCst) {
                    "other-fixture-run".into()
                } else {
                    key.into()
                },
                worker_task_id: "tsk_synthetic_mirror".into(),
                session: format!("worker:{}", "n".repeat(32)),
            })
        }

        async fn observe(&self, transition: PeerTransition) -> orch_core::Result<()> {
            let mut link = self.link.lock().unwrap();
            let link = link.get_or_insert_with(|| self.issuer.link(ALIAS).unwrap());
            link.challenge(transition).unwrap().confirm().unwrap();
            Ok(())
        }

        async fn observe_terminal(
            &self,
            transition: PeerTransition,
        ) -> orch_core::Result<Arc<RemoteOutcome>> {
            self.terminal_queries
                .lock()
                .unwrap()
                .push(transition.clone());
            let challenge = |transition| {
                self.link
                    .lock()
                    .unwrap()
                    .as_ref()
                    .unwrap()
                    .challenge(transition)
                    .unwrap()
            };
            let held = challenge(transition.clone());
            self.attached.notify_one();
            self.attach_release.acquire().await.unwrap().forget();
            if self.fail_attachments.load(Ordering::SeqCst) {
                return Err(orch_core::Error::other("synthetic terminal Attach failure"));
            }
            let outcome = self
                .terminal_outcome
                .lock()
                .unwrap()
                .clone()
                .unwrap_or_else(|| RemoteOutcome::Succeeded {
                    summary: "confirmed peer result".into(),
                    files_changed: vec![],
                    branch: None,
                    review_results: None,
                    tokens: None,
                });
            // The test's own work, a competing child's start included, can hold this reply
            // past the authority's five-second window. Answer a fresh challenge for the same
            // transition on the same link; it supersedes the held one.
            let fresh = challenge(transition);
            assert!(matches!(
                held.confirm_terminal(outcome.clone()),
                Err(StoreError::StaleEpoch)
            ));
            Ok(fresh.confirm_terminal(outcome).unwrap())
        }

        fn acknowledge_closed(&self, closure: &KnownPeerClosure) -> orch_core::Result<()> {
            self.acknowledgements
                .lock()
                .unwrap()
                .push(closure.reservation().clone());
            if self.fail_ack.load(Ordering::SeqCst) {
                self.ack_failed.fetch_add(1, Ordering::SeqCst);
                return Err(orch_core::Error::other(
                    "synthetic closure acknowledgement failure",
                ));
            }
            self.events.lock().unwrap().take();
            if let Some(queue) = self.cancel_queue.lock().expect("cancel queue").as_mut() {
                queue.retain(|key| key != &closure.reservation().execution_key);
            }
            Ok(())
        }
    }

    fn scripted_transport(controller: String, issuer: Box<dyn PeerAuthority>) -> Arc<Transport> {
        Arc::new(Transport {
            controller,
            issuer,
            link: Default::default(),
            pin: Default::default(),
            submitted: Default::default(),
            events: Default::default(),
            event_binding: Default::default(),
            crossed: Default::default(),
            attached: Default::default(),
            attach_release: Semaphore::new(0),
            terminal_queries: Default::default(),
            acknowledgements: Default::default(),
            fail_ack: Default::default(),
            ack_failed: Default::default(),
            fail_attachments: Default::default(),
            cancellations: Default::default(),
            cancel_queue: Default::default(),
            terminal_outcome: Default::default(),
        })
    }

    async fn install_transport(
        owner: &crate::container::assembly::Inactive,
        controller: String,
    ) -> Arc<Transport> {
        let transport = scripted_transport(controller, owner.peer.take_issuer().expect("issuer"));
        assert!(owner.peer.prepare().await.unwrap().is_empty());
        owner
            .peer
            .install(transport.clone(), transport.clone(), vec![])
            .unwrap();
        // The scripted link reports itself ready, as the transport would.
        use crate::peer_facade::PeerFacade as _;
        let facade = &owner.facade;
        let registry = facade.remotes().await.expect("the registry");
        let ticket = facade
            .link_begin(&registry[0], facade.link_numbers()[ALIAS])
            .expect("link attempt");
        let status = facade
            .read_status(ALIAS)
            .await
            .expect("status read")
            .expect("the published status");
        facade.link_ready(&ticket, &status);
        transport
    }

    impl crate::joined_controls::Acceptance for Transport {
        fn accept_original(
            &self,
            request: RemoteSubmit,
            permit: &dyn Fn() -> bool,
        ) -> crate::joined_controls::Accepted {
            assert!(permit(), "the batch supplies the second permission");
            crate::joined_controls::Accepted::Accepted(
                self.submit_original(request).expect("synthetic Submit"),
            )
        }

        fn discard_unsent(&self, _: &str, _: &str) -> bool {
            false
        }
    }

    struct OwnerCancel {
        fixture: BoundFixture,
        directory: regressions::BoundPeerDirectory,
        owner: crate::container::assembly::Inactive,
        transport: Arc<Transport>,
        reservation: PeerReservation,
    }

    impl OwnerCancel {
        async fn open() -> Self {
            let fixture = BoundFixture::new();
            let directory =
                regressions::BoundPeerDirectory::publish(fixture.root.path(), ALIAS, WORKER, AGENT)
                    .await;
            let (owner, _) = fixture.build(None).await;
            seed_bound_children(owner.storage.as_ref()).await;
            let transport = install_transport(&owner, directory.peer_id().await).await;
            *transport.cancel_queue.lock().expect("arm queue") = Some(vec![]);
            let sent = owner
                .outbound
                .dispatch(Request {
                    task: ORIGINAL_TASK.into(),
                    agent: format!("{AGENT}@{ALIAS}"),
                    key: "e903-original-peer-claim".into(),
                    explicit: false,
                })
                .await
                .expect("one original dispatch");
            let Dispatched::Submitted { run, .. } = sent else {
                panic!("expected submitted, got {sent:?}");
            };
            let view = owner.storage.read(caller()).await.expect("original read");
            let reservation = view
                .read_peer_reservation(ALIAS, &run)
                .await
                .expect("reservation read")
                .expect("original reservation")
                .reservation;
            drop(view);
            let bound = owner
                .peer
                .bind(reservation.clone())
                .expect("bound operation")
                .wait()
                .await
                .expect("bound answer");
            assert!(matches!(bound.as_ref(), Ok(Phase::Bound)));
            Self {
                fixture,
                directory,
                owner,
                transport,
                reservation,
            }
        }

        fn order() -> super::super::super::cancel::Order {
            use super::super::super::cancel::Order;
            Order {
                task: ORIGINAL_TASK.into(),
                revision: None,
                key: Some("e903-original-owner-cancel".into()),
                hash: None,
                caller: Some(caller()),
                result: Box::new(|_, _| Ok("cancelled".into())),
                writer: None,
                seen: Arc::default(),
            }
        }

        async fn cancel(
            &self,
            order: super::super::super::cancel::Order,
        ) -> std::result::Result<
            super::super::super::cancel::Outcome,
            super::super::super::cancel::Error,
        > {
            tokio::time::timeout(HANG_GUARD, self.owner.lifecycle.cancel_unleased(order))
                .await
                .expect("owner cancel watchdog")
        }

        fn assert_queue(&self, expected: &[String]) {
            assert_eq!(
                self.transport
                    .cancel_queue
                    .lock()
                    .expect("queued frames")
                    .as_deref(),
                Some(expected),
            );
            assert_eq!(
                self.transport
                    .submitted
                    .lock()
                    .expect("original submits")
                    .len(),
                1
            );
        }

        async fn assert_held(&self) {
            let view = self
                .owner
                .storage
                .read(caller())
                .await
                .expect("held snapshot");
            assert_eq!(
                view.read_lease(ORIGINAL_TASK).await.expect("lease"),
                Some(self.reservation.lease.clone())
            );
            let row = view
                .read_peer_reservation(ALIAS, &self.reservation.execution_key)
                .await
                .expect("reservation read")
                .expect("retained reservation");
            assert_eq!(row.state, PeerReservationState::Bound);
            assert_eq!(row.reservation, self.reservation);
            self.assert_queue(&[]);
            assert!(
                self.transport
                    .acknowledgements
                    .lock()
                    .expect("retire witness")
                    .is_empty()
            );
            assert!(
                self.owner
                    .peer
                    .retains_stream(ALIAS, &self.reservation.execution_key)
            );
            assert!(
                !self
                    .transport
                    .events
                    .lock()
                    .expect("stream sender")
                    .as_ref()
                    .expect("stream is live")
                    .is_closed()
            );
        }

        async fn close(self) {
            let report = self.close_with_report().await;
            assert_eq!(report.failed(), 0, "{report:?}");
        }

        async fn close_with_report(self) -> assembly::Report {
            let peer = self.owner.peer.shutdown().await;
            let mut report = self.owner.lifecycle.shutdown().await;
            report.include_peer(peer);
            drop(self.transport);
            self.directory.close().await;
            self.fixture.close(self.owner).await;
            report
        }
    }

    async fn e903_closed(
        owner: &crate::container::assembly::Inactive,
        reservation: &PeerReservation,
    ) -> (Record, Record, u64) {
        let view = owner.storage.read(caller()).await.expect("closed snapshot");
        let row = view
            .read_peer_reservation(ALIAS, &reservation.execution_key)
            .await
            .expect("closed read")
            .expect("kept tombstone");
        assert_eq!(row.state, PeerReservationState::Closed);
        assert_eq!(&row.reservation, reservation);
        assert!(
            view.read_lease(ORIGINAL_TASK)
                .await
                .expect("released lease")
                .is_none()
        );
        assert!(
            view.read_retry(ORIGINAL_TASK)
                .await
                .expect("retry read")
                .is_none()
        );
        let run = view
            .get(EntityKind::Run, &reservation.lease.run)
            .await
            .expect("run read")
            .expect("one recorded run");
        assert_eq!(
            rows(
                view.as_ref(),
                Filter::Runs {
                    task: Some(ORIGINAL_TASK.into()),
                    agent: None,
                    finished_since: None,
                }
            )
            .await
            .expect("list recorded attempts")
            .as_slice(),
            std::slice::from_ref(&run)
        );
        assert!(
            matches!(&run.entity, Entity::Run(row) if row.status == RunStatus::Cancelled
            && row.error.as_deref() == Some("Remote run cancelled by owner; outcome unknown")
            && row.attempt == 1)
        );
        let task = view
            .get(EntityKind::Task, ORIGINAL_TASK)
            .await
            .expect("task read")
            .expect("cancelled task");
        assert!(
            matches!(&task.entity, Entity::Task(row) if row.status == TaskStatus::Cancelled
            && row.attempts == 1)
        );
        (task, run, view.read_totals().await.expect("totals").runs)
    }

    #[tokio::test]
    async fn e903_buffered_event_after_owner_close_shuts_down_cleanly() {
        use super::super::super::cancel::Outcome;

        let case = OwnerCancel::open().await;
        let mut order = OwnerCancel::order();
        let store = case.owner.storage.clone();
        let transport = case.transport.clone();
        order.writer = Some(Arc::new(move |caller, work| {
            let (store, transport) = (store.clone(), transport.clone());
            Box::pin(async move {
                store.transaction(caller, Lane::Entities, work).await?;
                // Deliver between the durable close and eviction. The binding
                // lookup proves the reader took the frame and entered append
                // before the writer returns and Stop can cut off the read.
                let reached = Arc::new(Notify::new());
                *transport.event_binding.lock().expect("arm event witness") = Some(reached.clone());
                transport.buffer_event();
                tokio::time::timeout(HANG_GUARD, reached.notified())
                    .await
                    .expect("reader takes buffered event");
                Ok(())
            })
        }));
        assert!(matches!(case.cancel(order).await, Ok(Outcome::Cancelled)));
        e903_closed(&case.owner, &case.reservation).await;
        let expected = case.reservation.clone();
        let transport = case.transport.clone();
        case.close().await;
        assert_eq!(
            transport
                .acknowledgements
                .lock()
                .expect("acknowledgements")
                .as_slice(),
            std::slice::from_ref(&expected),
        );
        assert_eq!(
            transport
                .cancel_queue
                .lock()
                .expect("surviving Cancel")
                .as_deref(),
            Some(std::slice::from_ref(&expected.execution_key)),
        );
    }

    #[tokio::test]
    async fn e903_buffered_event_with_wrong_run_attempt_stays_failed() {
        use super::super::super::cancel::Outcome;

        let case = OwnerCancel::open().await;
        let mut order = OwnerCancel::order();
        let store = case.owner.storage.clone();
        let transport = case.transport.clone();
        let peer = case.owner.peer.clone();
        let run = case.reservation.lease.run.clone();
        order.writer = Some(Arc::new(move |caller, work| {
            let (store, transport, peer, run) =
                (store.clone(), transport.clone(), peer.clone(), run.clone());
            Box::pin(async move {
                store
                    .transaction(caller.clone(), Lane::Entities, work)
                    .await?;
                store
                    .transaction(caller, Lane::Entities, move |unit| {
                        let record = unit.get(EntityKind::Run, &run)?.expect("closed run");
                        let Entity::Run(mut changed) = record.entity else {
                            panic!("run row");
                        };
                        changed.attempt += 1;
                        unit.update(Entity::Run(changed), record.revision)?;
                        Ok(())
                    })
                    .await?;
                transport.buffer_event();
                tokio::time::timeout(HANG_GUARD, peer.consumer_failed.notified())
                    .await
                    .expect("wrong run attempt fails the consumer");
                Ok(())
            })
        }));
        assert!(matches!(case.cancel(order).await, Ok(Outcome::Cancelled)));
        assert!(case.owner.peer.shutdown().await.iter().any(|joined| {
            matches!(
                joined,
                Ok(phase) if matches!(phase.as_ref(), Err(PeerError::Store(StoreError::StaleEpoch)))
            )
        }));
        let report = case.close_with_report().await;
        assert_eq!(report.failed(), 1, "{report:?}");
    }

    #[tokio::test]
    async fn e903_owner_cancel_leaves_one_frame_and_late_terminal_changes_nothing() {
        use super::super::super::cancel::Outcome;

        let case = OwnerCancel::open().await;
        assert!(matches!(
            case.cancel(OwnerCancel::order()).await,
            Ok(Outcome::Cancelled)
        ));
        case.assert_queue(std::slice::from_ref(&case.reservation.execution_key));
        assert_eq!(
            case.transport
                .acknowledgements
                .lock()
                .expect("retirement before send")
                .as_slice(),
            std::slice::from_ref(&case.reservation),
        );
        assert!(
            !case
                .owner
                .peer
                .retains_stream(ALIAS, &case.reservation.execution_key)
        );
        assert!(matches!(
            case.cancel(OwnerCancel::order()).await,
            Ok(Outcome::Replay)
        ));
        case.assert_queue(std::slice::from_ref(&case.reservation.execution_key));
        let before = e903_closed(&case.owner, &case.reservation).await;
        let late = case
            .owner
            .peer
            .settle(
                case.reservation.clone(),
                bound_finish_record(&case.reservation.lease),
                &orch_domain::default_config().scheduling,
            )
            .expect("late terminal operation")
            .wait()
            .await
            .expect("late terminal answer");
        assert!(matches!(late.as_ref(), Ok(Phase::AlreadyClosed)));
        assert_eq!(
            case.transport
                .acknowledgements
                .lock()
                .expect("late acknowledgement")
                .len(),
            1
        );
        case.assert_queue(std::slice::from_ref(&case.reservation.execution_key));
        assert!(
            case.transport
                .terminal_queries
                .lock()
                .expect("terminal queries")
                .is_empty()
        );
        assert_eq!(e903_closed(&case.owner, &case.reservation).await, before);
        case.close().await;
    }

    #[tokio::test]
    async fn e903_refused_close_keeps_the_stream_and_queues_nothing() {
        let case = OwnerCancel::open().await;
        let mut order = OwnerCancel::order();
        // The encoder runs after the unit has staged the peer close.
        order.result = Box::new(|_, _| Err(StoreError::Unrepresentable));
        assert!(matches!(
            case.cancel(order).await,
            Err(super::super::super::cancel::Error::Store(
                StoreError::Unrepresentable
            ))
        ));
        case.assert_held().await;
        case.close().await;
    }

    #[tokio::test]
    async fn e903_stale_run_attempt_refuses_without_transport_effects() {
        use super::super::super::cancel::Outcome;
        let case = OwnerCancel::open().await;
        let mut order = OwnerCancel::order();
        let store = case.owner.storage.clone();
        let run = case.reservation.lease.run.clone();
        order.writer = Some(Arc::new(move |caller, work| {
            let (store, run) = (store.clone(), run.clone());
            Box::pin(async move {
                store
                    .transaction(caller.clone(), Lane::Entities, move |unit| {
                        let record = unit.get(EntityKind::Run, &run)?.expect("original run");
                        let Entity::Run(mut changed) = record.entity else {
                            panic!("run row")
                        };
                        changed.attempt += 1;
                        unit.update(Entity::Run(changed), record.revision)?;
                        Ok(())
                    })
                    .await?;
                store.transaction(caller, Lane::Entities, work).await
            })
        }));
        assert!(matches!(
            case.cancel(order).await,
            Ok(Outcome::ActiveExecution)
        ));
        case.assert_held().await;
        case.close().await;
    }

    #[tokio::test]
    async fn e903_removed_registration_receives_no_cancel() {
        use super::super::super::cancel::Outcome;
        let case = OwnerCancel::open().await;
        let mut order = OwnerCancel::order();
        let store = case.owner.storage.clone();
        let aliases = case.owner.peer.aliases.clone();
        order.writer = Some(Arc::new(move |caller, work| {
            let (store, aliases) = (store.clone(), aliases.clone());
            Box::pin(async move {
                store.transaction(caller, Lane::Entities, work).await?;
                // Settle the removal after durable closure, before the bridge
                // can use its earlier registration sample.
                let removal = aliases.begin_removal(ALIAS).expect("removal owns alias");
                removal.selects(removal.listed().expect("listed registration"));
                removal.ended();
                Ok(())
            })
        }));
        assert!(matches!(case.cancel(order).await, Ok(Outcome::Cancelled)));
        assert!(case.owner.peer.aliases.registered_number(ALIAS).is_none());
        case.assert_queue(&[]);
        assert!(
            !case
                .owner
                .peer
                .retains_stream(ALIAS, &case.reservation.execution_key)
        );
        assert!(
            case.transport
                .acknowledgements
                .lock()
                .expect("closure acknowledgements")
                .is_empty()
        );
        assert!(
            case.transport
                .cancellations
                .lock()
                .expect("cancel attempts")
                .is_empty()
        );
        e903_closed(&case.owner, &case.reservation).await;
        case.close().await;
    }

    #[tokio::test]
    async fn e903_terminal_observation_after_owner_close_keeps_the_cancel() {
        e903_terminal_owner_close(false).await;
    }

    #[tokio::test]
    async fn e903_terminal_observation_without_owner_outcome_keeps_the_stale_error() {
        e903_terminal_owner_close(true).await;
    }

    async fn e903_terminal_owner_close(unrelated_close: bool) {
        use super::super::super::cancel::Outcome;

        let case = OwnerCancel::open().await;
        let transport = case.transport.clone();
        transport
            .events
            .lock()
            .expect("stream slot")
            .as_ref()
            .expect("live sender")
            .send(RemoteRunEvent::terminal_hint(
                "2027-01-01T00:00:00.000Z".into(),
            ))
            .expect("terminal hint delivered");
        tokio::time::timeout(HANG_GUARD, transport.attached.notified())
            .await
            .expect("consumer enters terminal observation before close");
        assert!(matches!(
            case.cancel(OwnerCancel::order()).await,
            Ok(Outcome::Cancelled)
        ));
        let expected = case.reservation.clone();
        if unrelated_close {
            let run = expected.lease.run.clone();
            case.owner
                .storage
                .transaction(caller(), Lane::Entities, move |unit| {
                    let entry = unit.get(EntityKind::Run, &run)?.expect("closed run");
                    let Entity::Run(mut changed) = entry.entity else {
                        panic!("run row")
                    };
                    changed.error = Some("synthetic unrelated cancellation".into());
                    unit.update(Entity::Run(changed), entry.revision)?;
                    Ok(())
                })
                .await
                .expect("store the unrelated cancellation outcome");
        }
        transport.attach_release.add_permits(1);
        if unrelated_close {
            tokio::time::timeout(HANG_GUARD, case.owner.peer.consumer_failed.notified())
                .await
                .expect("the unrelated stale error reaches the shutdown report");
            assert!(case.owner.peer.shutdown().await.iter().any(|result| {
                matches!(result, Ok(phase) if matches!(phase.as_ref(), Err(PeerError::Store(StoreError::StaleEpoch))))
            }));
        } else {
            e903_closed(&case.owner, &expected).await;
        }
        assert_eq!(
            case.close_with_report().await.failed(),
            usize::from(unrelated_close)
        );
        assert_eq!(
            transport
                .acknowledgements
                .lock()
                .expect("closure acknowledgements")
                .as_slice(),
            std::slice::from_ref(&expected)
        );
        assert_eq!(
            transport
                .cancel_queue
                .lock()
                .expect("retained Cancel")
                .as_deref(),
            Some(std::slice::from_ref(&expected.execution_key))
        );
    }

    #[tokio::test]
    async fn e903_cancel_before_first_restart_registry_observation_retires_and_enqueues() {
        use super::super::super::cancel::Outcome;

        let OwnerCancel {
            fixture,
            directory,
            owner,
            transport,
            reservation,
        } = OwnerCancel::open().await;
        let peer_report = owner.peer.shutdown().await;
        let mut report = owner.lifecycle.shutdown().await;
        report.include_peer(peer_report);
        assert_eq!(report.failed(), 0, "{report:?}");
        let storage = owner.storage.clone();
        drop(owner);
        storage.close().await.expect("close original storage");
        drop(storage);
        drop(transport);

        let fixture = fixture.reacquire_for_restart();
        let (owner, _) = fixture.build(None).await;
        assert_eq!(
            owner
                .peer
                .prepare()
                .await
                .expect("recover the original stream")
                .len(),
            1
        );
        let transport = scripted_transport(
            reservation.controller_id.clone(),
            owner.peer.take_issuer().expect("issuer"),
        );
        *transport.pin.lock().expect("recovered binding") = Some(reservation.execution_key.clone());
        *transport.cancel_queue.lock().expect("arm queue") = Some(vec![]);
        owner
            .install_peer_transport(
                transport.clone(),
                transport.clone(),
                vec![transport.open_stream()],
                None,
            )
            .expect("install the recovered stream");
        assert!(owner.peer.aliases.registered_number(ALIAS).is_none());
        assert!(owner.peer.retains_stream(ALIAS, &reservation.execution_key));
        assert!(matches!(
            tokio::time::timeout(
                HANG_GUARD,
                owner.lifecycle.cancel_unleased(OwnerCancel::order())
            )
            .await
            .expect("cancel watchdog"),
            Ok(Outcome::Cancelled)
        ));
        e903_closed(&owner, &reservation).await;
        assert!(!owner.peer.retains_stream(ALIAS, &reservation.execution_key));
        assert_eq!(
            transport
                .acknowledgements
                .lock()
                .expect("closure acknowledgements")
                .as_slice(),
            std::slice::from_ref(&reservation)
        );
        assert_eq!(
            transport
                .cancel_queue
                .lock()
                .expect("retained Cancel")
                .as_deref(),
            Some(std::slice::from_ref(&reservation.execution_key))
        );
        assert!(transport.submitted.lock().expect("submits").is_empty());
        assert!(owner.peer.shutdown().await.is_empty());
        assert_eq!(owner.lifecycle.shutdown().await.failed(), 0);
        drop(transport);
        directory.close().await;
        fixture.close(owner).await;
    }

    #[tokio::test]
    async fn e903_cancel_during_refused_removal_retires_and_enqueues_once() {
        use super::super::super::cancel::Outcome;
        use crate::peer_facade::runtime::RemoveAnswer;

        let case = OwnerCancel::open().await;
        let entered = Arc::new(Notify::new());
        let release = Arc::new(Notify::new());
        let removal = case
            .owner
            .peer
            .remove_remote(
                ALIAS.into(),
                false,
                case.owner.storage.clone(),
                Arc::new({
                    let (entered, release) = (entered.clone(), release.clone());
                    move || {
                        let (entered, release) = (entered.clone(), release.clone());
                        Box::pin(async move {
                            entered.notify_one();
                            release.notified().await;
                        })
                    }
                }),
                Box::new(|_| {
                    Box::pin(async { panic!("a refused removal must never edit the registry") })
                }),
            )
            .expect("removal admitted");
        tokio::time::timeout(HANG_GUARD, entered.notified())
            .await
            .expect("removal owns the alias");
        let mut cancel = Box::pin(case.cancel(OwnerCancel::order()));
        let retired = async {
            while case
                .owner
                .peer
                .retains_stream(ALIAS, &case.reservation.execution_key)
            {
                tokio::task::yield_now().await;
            }
        };
        tokio::select! {
            result = tokio::time::timeout(HANG_GUARD, retired) => {
                result.expect("local custody retired while removal owns the alias");
            }
            result = &mut cancel => panic!("cancel returned before removal settled: {result:?}"),
        }
        case.assert_queue(&[]);
        assert!(
            case.transport
                .acknowledgements
                .lock()
                .expect("closure acknowledgements")
                .is_empty()
        );
        assert!(
            case.transport
                .cancellations
                .lock()
                .expect("cancel attempts")
                .is_empty()
        );
        release.notify_one();
        assert!(matches!(removal.await, Ok(RemoveAnswer::Unconfirmed(_))));
        assert!(matches!(cancel.await, Ok(Outcome::Cancelled)));
        case.assert_queue(std::slice::from_ref(&case.reservation.execution_key));
        assert_eq!(
            case.transport
                .acknowledgements
                .lock()
                .expect("closure acknowledgements")
                .as_slice(),
            std::slice::from_ref(&case.reservation)
        );
        assert_eq!(
            case.transport
                .cancellations
                .lock()
                .expect("cancel attempts")
                .as_slice(),
            &[(ALIAS.into(), case.reservation.execution_key.clone())]
        );
        e903_closed(&case.owner, &case.reservation).await;
        case.close().await;
    }

    #[tokio::test]
    async fn e903_dropped_waiter_keeps_the_writers_close_and_enqueue() {
        use super::super::super::cancel::Outcome;
        let case = OwnerCancel::open().await;
        let mut order = OwnerCancel::order();
        let store = case.owner.storage.clone();
        let entered = Arc::new(Notify::new());
        let proceed = Arc::new(Notify::new());
        let (reached, release) = (entered.clone(), proceed.clone());
        order.writer = Some(Arc::new(move |caller, work| {
            let (store, reached, release) = (store.clone(), reached.clone(), release.clone());
            Box::pin(async move {
                reached.notify_one();
                release.notified().await;
                store.transaction(caller, Lane::Entities, work).await
            })
        }));
        let mut waiter = Box::pin(case.cancel(order));
        tokio::select! {
            _ = entered.notified() => {},
            result = &mut waiter => panic!("cancel answered before its writer: {result:?}"),
        }
        drop(waiter);
        proceed.notify_one();
        assert!(matches!(
            case.cancel(OwnerCancel::order()).await,
            Ok(Outcome::Replay)
        ));
        case.assert_queue(std::slice::from_ref(&case.reservation.execution_key));
        e903_closed(&case.owner, &case.reservation).await;
        case.close().await;
    }

    #[tokio::test]
    async fn e903_restart_admits_only_the_selected_peer_after_link_loss() {
        use super::super::super::cancel::{Outcome, Transaction};
        use crate::orchestrator::claim_v2::{ClaimResult, RemoteClaimRequest, reserve_remote};
        use orch_core::store::leases::restart::ReservationOutcome;
        let OwnerCancel {
            fixture,
            directory,
            owner,
            transport,
            reservation,
        } = OwnerCancel::open().await;
        let controller = reservation.controller_id.clone();
        owner
            .storage
            .transaction(caller(), Lane::Claims, move |unit| {
                let session = unit.get_restart_session()?.expect("current session");
                let task = unit
                    .get(EntityKind::Task, COMPETING_TASK)?
                    .expect("other task");
                let mut agent = orch_core::test_support::make_agent();
                agent.id = format!("other-agent@{ALIAS}");
                agent.adapter = "remote".into();
                agent.remote = Some(orch_domain::RemoteRef {
                    alias: ALIAS.into(),
                    online: true,
                });
                let ClaimResult::Reserved { lease, .. } = reserve_remote(
                    unit,
                    RemoteClaimRequest {
                        task_id: COMPETING_TASK.into(),
                        task_revision: task.revision,
                        agent_id: agent.id.clone(),
                        run_id: "other-synthetic-run".into(),
                        now_ms: 1000,
                        prompt: "other synthetic prompt".into(),
                        workspace_path: "remote:fixture".into(),
                    },
                    &agent,
                    false,
                )?
                else {
                    panic!("second reservation must be allocatable");
                };
                let other = PeerReservation {
                    execution_key: lease.run.clone(),
                    lease,
                    session: session.sequence,
                    controller_id: controller,
                    alias: ALIAS.into(),
                };
                assert_eq!(
                    unit.reserve_peer(&session, &other)?,
                    ReservationOutcome::Created
                );
                Ok(())
            })
            .await
            .expect("store unrelated unknown custody");
        owner.peer.shutdown().await;
        owner.lifecycle.shutdown().await;
        let store = owner.storage.clone();
        drop(owner);
        store.close().await.expect("close old storage");
        drop(store);
        let fixture = fixture.reacquire_for_restart();
        let (owner, _) = fixture.build(None).await;
        assert_eq!(
            owner
                .lifecycle
                .runtime()
                .continuations
                .restart_remaining
                .load(Ordering::Acquire),
            2
        );
        assert!(matches!(
            owner.lifecycle.cancel_unleased(OwnerCancel::order()).await,
            Ok(Outcome::RecoveryPending)
        ));
        let held = owner
            .storage
            .read(caller())
            .await
            .expect("refused snapshot");
        assert_eq!(
            held.read_lease(ORIGINAL_TASK).await.expect("peer lease"),
            Some(reservation.lease.clone())
        );
        drop(held);
        assert!(matches!(
            owner.lifecycle.runtime().admit_transition().await,
            Ok(Err(Blocked::Recovery))
        ));
        let mut wrong = OwnerCancel::order();
        wrong.task = COMPETING_TASK.into();
        wrong.key = Some("e903-other-owner-cancel".into());
        let resolution = Transaction::new(
            owner
                .lifecycle
                .runtime()
                .authority
                .clone()
                .expect("current authority"),
            caller(),
            Arc::new(FixedClock::new()),
        );
        assert!(matches!(
            resolution.apply(wrong).await,
            Ok(Outcome::Cancelled)
        ));
        assert!(matches!(
            owner.lifecycle.runtime().admit_transition().await,
            Ok(Err(Blocked::Recovery))
        ));
        let mut wrong = OwnerCancel::order();
        wrong.task = COMPETING_TASK.into();
        wrong.key = Some("e903-other-owner-cancel".into());
        assert!(matches!(
            owner.lifecycle.cancel_unleased(wrong).await,
            Ok(Outcome::RecoveryPending)
        ));
        let cancelled = owner.lifecycle.cancel_unleased(OwnerCancel::order()).await;
        assert!(matches!(cancelled, Ok(Outcome::Cancelled)), "{cancelled:?}");
        e903_closed(&owner, &reservation).await;
        assert_eq!(
            transport.submitted.lock().expect("original submits").len(),
            1
        );
        assert!(
            transport
                .cancellations
                .lock()
                .expect("cancel attempts")
                .is_empty()
        );
        owner.peer.shutdown().await;
        owner.lifecycle.shutdown().await;
        drop(transport);
        directory.close().await;
        fixture.close(owner).await;
    }

    #[tokio::test]
    async fn e709_outbound_batch_reserves_and_submits_once_with_dispatch_off() {
        use crate::joined_controls::{Launch, LaunchSample, Row};

        let fixture = BoundFixture::new();
        let directory =
            regressions::BoundPeerDirectory::publish(fixture.root.path(), ALIAS, WORKER, AGENT)
                .await;
        let (owner, _) = fixture.build(None).await;
        seed_bound_children(owner.storage.as_ref()).await;
        let transport = install_transport(&owner, directory.peer_id().await).await;
        let (controls, ended) = e709_controls(&owner).await;
        controls.step(|book, seen| book.release_batch(ended, seen));
        let batch = controls
            .step(crate::joined_controls::Book::register_batch)
            .expect("new live batch");
        let request = |key| Request {
            task: ORIGINAL_TASK.into(),
            agent: format!("{AGENT}@{ALIAS}"),
            key: format!("e709-remote-{key}-0123456789"),
            explicit: false,
        };
        let view = owner.storage.read(caller()).await.expect("initial view");
        let before = view
            .get(EntityKind::Task, ORIGINAL_TASK)
            .await
            .expect("initial task");
        assert!(before.is_some());
        drop(view);

        for (key, origin, blocked) in [
            ("wrong", Origin::Batch(batch + 1), "interrupted"),
            ("ended", Origin::Batch(ended), "interrupted"),
            ("automatic", Origin::Automatic, "switched_off"),
        ] {
            let launch =
                Arc::new(Launch::open(controls.clone(), origin, Row::Off).expect("launch"));
            let result = owner
                .outbound
                .dispatch_controlled(request(key), Some((launch.clone(), transport.clone())))
                .await
                .expect("remote refusal");
            assert_eq!(result, Dispatched::Blocked(blocked));
            assert_eq!(launch.release(), LaunchSample::default());
            assert!(transport.pin.lock().expect("pin witness").is_none());
            assert!(
                transport
                    .submitted
                    .lock()
                    .expect("Submit witness")
                    .is_empty()
            );
            let view = owner.storage.read(caller()).await.expect("refused view");
            assert_eq!(
                view.get(EntityKind::Task, ORIGINAL_TASK)
                    .await
                    .expect("unchanged task"),
                before
            );
            assert!(view.read_leases().await.expect("no leases").is_empty());
            assert!(
                view.read_peer_discovery()
                    .await
                    .expect("no peer reservations")
                    .is_empty()
            );
        }

        let launch = Arc::new(
            Launch::open(controls.clone(), Origin::Batch(batch), Row::Off).expect("batch launch"),
        );
        let Dispatched::Submitted { run, .. } = owner
            .outbound
            .dispatch_controlled(
                request("positive"),
                Some((launch.clone(), transport.clone())),
            )
            .await
            .expect("controlled outbound response")
        else {
            panic!("live batch must submit while dispatch is Off");
        };
        let view = owner.storage.read(caller()).await.expect("committed view");
        let reservations = view.read_peer_discovery().await.expect("one reservation");
        assert!(
            matches!(reservations.as_slice(), [orch_core::store::leases::restart::PeerDiscovery::Uncertain(row)] if row.execution_key == run)
        );
        assert!(
            matches!(transport.submitted.lock().expect("Submit witness").as_slice(), [request] if request.exec_key == run)
        );
        assert_eq!(launch.release().runs, [run]);
        drop(view);
        controls.step(|book, seen| book.release_batch(batch, seen));
        owner.peer.shutdown().await;
        owner.lifecycle.shutdown().await;
        directory.close().await;
        fixture.close(owner).await;
    }

    const RACE_FIRST: &str = "tsk_1776first";
    const RACE_SECOND: &str = "tsk_1776second";
    const NEXT_LOCAL: &str = "tsk_1776local";
    const NEXT_REMOTE: &str = "tsk_1776remote";
    const NEXT_CANCEL: &str = "tsk_1776cancel";

    async fn seed_refusal_tasks(owner: &crate::container::assembly::Inactive) {
        owner
            .storage
            .transaction(caller(), Lane::Entities, |unit| {
                for id in [
                    RACE_FIRST,
                    RACE_SECOND,
                    NEXT_LOCAL,
                    NEXT_REMOTE,
                    NEXT_CANCEL,
                ] {
                    let mut task = orch_core::test_support::make_task();
                    task.id = id.into();
                    task.status = TaskStatus::Todo;
                    task.assignee = None;
                    task.workspace_mode = Some(orch_domain::WorkspaceMode::Shared);
                    unit.create(Entity::Task(Box::new(task)))?;
                }
                for task in [RACE_FIRST, RACE_SECOND, NEXT_LOCAL] {
                    let mut agent = orch_core::test_support::make_agent();
                    agent.id = refusal_agent(task);
                    agent.adapter = "shell".into();
                    agent.status = orch_domain::AgentStatus::Idle;
                    agent.current_task = None;
                    agent.config.command = Some("printf finished".into());
                    unit.create(Entity::Agent(Box::new(agent)))?;
                }
                Ok(())
            })
            .await
            .expect("seed invented tasks and scripted agents");
    }

    fn refusal_agent(task: &str) -> String {
        format!("agt_{task}")
    }

    fn local_request(task: &str, key: &str) -> Dispatch {
        Dispatch {
            task: task.into(),
            agent: refusal_agent(task),
            key: key.into(),
            explicit: false,
        }
    }

    async fn worker_answer(job: Job) -> Completion {
        tokio::time::timeout(HANG_GUARD, job.wait())
            .await
            .expect("worker settled")
            .expect("worker replied")
    }

    async fn contest_start_keys(
        owner: &crate::container::assembly::Inactive,
        second_key: &str,
    ) -> (Completion, Completion) {
        let runtime = owner.lifecycle.runtime();
        let gate = runtime
            .admit_claim()
            .await
            .expect("gate")
            .expect("admission");
        // Both start receipts are absent at registration. Only after both
        // workers exist can either of them check again and claim under the gate.
        let first = runtime
            .dispatch(local_request(RACE_FIRST, "issue1776-shared-key"))
            .await
            .expect("first registered start");
        let second = runtime
            .dispatch(local_request(RACE_SECOND, second_key))
            .await
            .expect("second registered start");
        drop(gate);
        tokio::join!(worker_answer(first), worker_answer(second))
    }

    #[tokio::test]
    async fn worker_request_key_conflict_keeps_all_three_admission_routes_open() {
        use super::super::super::cancel;

        let fixture = BoundFixture::new();
        fixture.init_git();
        let directory =
            regressions::BoundPeerDirectory::publish(fixture.root.path(), ALIAS, WORKER, AGENT)
                .await;
        let (owner, _) = fixture.build(None).await;
        seed_refusal_tasks(&owner).await;
        let transport = install_transport(&owner, directory.peer_id().await).await;
        let before = owner.storage.read(caller()).await.expect("before conflict");
        let (first, second) = contest_start_keys(&owner, "issue1776-shared-key").await;
        let conflict = |answer: &Completion| {
            matches!(answer.as_ref(), Err(Error::Start(error))
                if matches!(error.as_ref(), StartError::RequestKeyConflict))
        };
        let finished = |answer: &Completion| {
            matches!(
                answer.as_ref(),
                Ok(Outcome::Finished(Disposition::Committed))
            )
        };
        let loser = if finished(&first) && conflict(&second) {
            RACE_SECOND
        } else if conflict(&first) && finished(&second) {
            RACE_FIRST
        } else {
            panic!("one committed start and one typed conflict: {first:?}, {second:?}");
        };
        let after = owner.storage.read(caller()).await.expect("after conflict");
        for (kind, id) in [
            (EntityKind::Task, loser.to_owned()),
            (EntityKind::Agent, refusal_agent(loser)),
        ] {
            assert_eq!(
                after.get(kind, &id).await.expect("after row"),
                before.get(kind, &id).await.expect("before row")
            );
        }
        assert!(
            rows(
                after.as_ref(),
                Filter::Runs {
                    task: Some(loser.into()),
                    agent: None,
                    finished_since: None,
                }
            )
            .await
            .expect("loser's runs")
            .is_empty()
        );
        assert!(after.read_leases().await.expect("leases").is_empty());
        let cancel_revision = after
            .get(EntityKind::Task, NEXT_CANCEL)
            .await
            .expect("cancel task read")
            .expect("cancel task")
            .revision;
        drop((before, after));

        let local = owner
            .lifecycle
            .runtime()
            .dispatch(local_request(NEXT_LOCAL, "issue1776-next-local"))
            .await
            .expect("unrelated local start admitted");
        let local = worker_answer(local).await;
        assert!(finished(&local), "{local:?}");

        let remote = owner
            .outbound
            .dispatch(Request {
                task: NEXT_REMOTE.into(),
                agent: format!("{AGENT}@{ALIAS}"),
                key: "issue1776-next-remote".into(),
                explicit: false,
            })
            .await
            .expect("unrelated remote claim admitted");
        let Dispatched::Submitted { task, run, .. } = remote else {
            panic!("expected scripted remote Submit, got {remote:?}");
        };
        assert_eq!(task, NEXT_REMOTE);
        assert!(
            matches!(transport.submitted.lock().expect("Submit witness").as_slice(),
            [request] if request.exec_key == run)
        );

        assert_eq!(
            owner
                .lifecycle
                .cancel_unleased(cancel::Request {
                    task: NEXT_CANCEL.into(),
                    revision: cancel_revision,
                    key: "issue1776-next-cancel".into(),
                })
                .await
                .expect("unrelated owner transition admitted"),
            cancel::Outcome::Cancelled
        );
        let view = owner
            .storage
            .read(caller())
            .await
            .expect("after all three routes");
        assert!(
            view.read_peer_reservation(ALIAS, &run)
                .await
                .expect("remote reservation read")
                .is_some()
        );
        assert!(
            matches!(view.get(EntityKind::Task, NEXT_CANCEL).await.expect("cancelled row"),
            Some(row) if matches!(&row.entity, Entity::Task(task) if task.status == TaskStatus::Cancelled))
        );
        drop(view);

        owner.peer.shutdown().await;
        assert_eq!(owner.lifecycle.shutdown().await.failed(), 0);
        assert!(owner.lifecycle.take_errors().await.is_empty());
        directory.close().await;
        drop(transport);
        fixture.close(owner).await;
    }

    #[tokio::test]
    async fn concurrent_starts_with_distinct_keys_both_commit() {
        let fixture = BoundFixture::new();
        fixture.init_git();
        let (owner, _) = fixture.build(None).await;
        seed_refusal_tasks(&owner).await;
        let (first, second) = contest_start_keys(&owner, "issue1776-distinct-key").await;
        for answer in [first, second] {
            assert!(
                matches!(
                    answer.as_ref(),
                    Ok(Outcome::Finished(Disposition::Committed))
                ),
                "{answer:?}"
            );
        }
        owner.lifecycle.shutdown().await;
        fixture.close(owner).await;
    }

    fn assert_x3a_transcript(released: bool, answered: bool, submits: usize) {
        assert!(
            released || !answered,
            "X3a refusal preceded local B2 release"
        );
        assert_eq!(submits, 0, "X3a GD8 recorded an unauthorized peer Submit");
    }

    async fn assert_x3a_only_local(view: &dyn ReadSnapshot, original: &Record, lease: &Lease) {
        let runs = rows(
            view,
            Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            },
        )
        .await
        .unwrap();
        assert_eq!(&runs, std::slice::from_ref(original));
        assert_eq!(
            view.read_leases().await.unwrap().as_slice(),
            std::slice::from_ref(lease)
        );
        assert!(
            view.read_peer_reservation(ALIAS, &lease.run)
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn bound_x3a_local_first_refuses_after_b2_with_no_peer_submit() {
        use crate::container::held_launch::HoldGate;

        let fixture = BoundFixture::new();
        let root = fixture.root.path();
        let directory = regressions::BoundPeerDirectory::publish(root, ALIAS, WORKER, AGENT).await;
        let (gate, mut held) = HoldGate::new();
        let (owner, _) = fixture.build(Some(gate)).await;
        let transport = install_transport(&owner, directory.peer_id().await).await;
        seed_bound_children(owner.storage.as_ref()).await;
        let (ready, b2) = oneshot::channel();
        let (proceed, wait) = oneshot::channel();
        let mut proceed = Some(proceed);
        fixture.probe.controls.lock().unwrap().insert(
            ORIGINAL_TASK.into(),
            Box::new(move |control| {
                *control.seams.before_release.lock().unwrap() = Some((ready, wait));
            }),
        );

        let scenario = AssertUnwindSafe(async {
            let job = owner.lifecycle.dispatch(child_request(ORIGINAL_TASK)).await.unwrap();
            let ack = held.recv().await.unwrap();
            let identity = ack.identity.clone();
            let faults = ack.reap_faults();
            ack.proceed();
            b2.await.unwrap();

            let remote = Request {
                task: ORIGINAL_TASK.into(),
                agent: format!("{AGENT}@{ALIAS}"),
                key: "joined-x3a-local-first".into(),
                explicit: false,
            };
            let (arrive, mut arrived) = oneshot::channel();
            *fixture.probe.claim_wait.lock().unwrap() = Some(arrive);
            let outbound = owner.outbound.dispatch(remote.clone());
            tokio::pin!(outbound);
            loop {
                let polled = futures::poll!(&mut outbound);
                let submits = transport.submitted.lock().unwrap().len();
                assert_x3a_transcript(false, polled.is_ready(), submits);
                match arrived.try_recv() {
                    Ok(()) => break,
                    Err(oneshot::error::TryRecvError::Empty) => tokio::task::yield_now().await,
                    Err(error) => panic!("X3a outbound claim observer closed: {error}"),
                }
            }
            assert!(faults.release_frames().is_empty());
            let view = owner.storage.read(caller()).await.unwrap();
            let lease = view.read_lease(ORIGINAL_TASK).await.unwrap().unwrap();
            let running = view.get(EntityKind::Run, &lease.run).await.unwrap().unwrap();
            assert!(matches!(&running.entity, Entity::Run(run) if run.status == RunStatus::Running
                && run.pid == Some(identity.pid) && run.process_start.as_deref() == Some(identity.start.as_str())));
            assert_x3a_only_local(view.as_ref(), &running, &lease).await;
            drop(view);
            eprintln!("X3a original local held at B2, actual outbound reached serial with zero reservation and Submit");

            proceed.take().unwrap().send(()).unwrap();
            marker(root, "original.ready", b"ready").await;
            let answer = outbound.await.unwrap();
            assert_eq!(answer, Dispatched::Blocked("unavailable"));
            assert_eq!(faults.release_frames(), [identity]);
            let view = owner.storage.read(caller()).await.unwrap();
            assert_x3a_only_local(view.as_ref(), &running, &lease).await;
            assert!(transport.pin.lock().unwrap().is_none());
            assert_x3a_transcript(true, true, transport.submitted.lock().unwrap().len());
            drop(view);
            let scope = orch_core::store::request_keys::RequestScope::of(&caller(), &remote.key).unwrap();
            let digest = request_hash(&Dispatch {
                task: remote.task,
                agent: remote.agent,
                key: remote.key,
                explicit: remote.explicit,
            }).unwrap();
            assert_eq!(
                owner.storage.transaction(caller(), Lane::Entities, move |unit| {
                    unit.check_request_key(&scope, "run.start", &digest, FixedClock::new().now_ms())
                }).await.unwrap(),
                orch_core::store::request_keys::KeyCheck::New,
                "X3a refused outbound must leave its original request key fresh",
            );
            eprintln!("X3a actual typed refusal after release, original lease retained, zero peer Submit");

            std::fs::write(root.join("original.exit"), []).unwrap();
            let result = job.wait().await.unwrap();
            assert!(!result.failed() && !result.blocked(), "{result:?}");
            assert!(faults.unproved().is_empty());
        }).catch_unwind();
        let result = tokio::time::timeout(HANG_GUARD, scenario).await;
        if let Some(proceed) = proceed {
            let _ = owner.lifecycle.cancel(ORIGINAL_TASK).await;
            let _ = proceed.send(());
        }
        std::fs::write(root.join("original.exit"), []).unwrap();
        tokio::time::timeout(HANG_GUARD, owner.lifecycle.shutdown())
            .await
            .unwrap();
        owner.peer.shutdown().await;
        drop(transport);
        directory.close().await;
        fixture.close(owner).await;
        if let Err(panic) = result.expect("X3a controller watchdog") {
            std::panic::resume_unwind(panic);
        }
    }

    #[tokio::test]
    async fn bound_x3b_held_peer_attach_refuses_local_and_replays_exact_close() {
        bound_peer_contest(None).await;
    }

    #[tokio::test]
    async fn bound_b2_peer_close_reaches_writer_while_local_release_is_held() {
        bound_peer_contest(Some((B2Revoker::Cancel, false))).await;
    }

    #[tokio::test]
    async fn bound_b2_local_release_precedes_independent_peer_close() {
        bound_peer_contest(Some((B2Revoker::Cancel, true))).await;
    }

    #[tokio::test]
    async fn bound_b2_peer_close_then_shutdown_refuses_local_release() {
        bound_peer_contest(Some((B2Revoker::Shutdown, false))).await;
    }

    #[tokio::test]
    async fn bound_b2_local_release_precedes_peer_close_then_shutdown() {
        bound_peer_contest(Some((B2Revoker::Shutdown, true))).await;
    }

    #[tokio::test]
    async fn bound_b2_peer_close_then_elapsed_refuses_local_release() {
        bound_peer_contest(Some((B2Revoker::Elapsed, false))).await;
    }

    #[tokio::test]
    async fn bound_b2_local_release_precedes_peer_close_then_elapsed() {
        bound_peer_contest(Some((B2Revoker::Elapsed, true))).await;
    }

    struct PeerB2<'a> {
        hold: &'a mut mpsc::UnboundedReceiver<crate::container::held_launch::HoldAck>,
        writer: &'a crate::container::assembly::CommitControl,
        revoker: B2Revoker,
        release_first: bool,
        clock: Arc<std::sync::atomic::AtomicU64>,
    }

    #[derive(Clone, Copy)]
    enum PeerTail {
        LostResult,
        FailedAck,
        FailedAttach,
        FailedAttachThenCancel,
    }

    #[tokio::test]
    async fn bound_peer_terminal_survives_lost_result_and_interrupted_drain() {
        bound_peer_scenario(None, Some(PeerTail::LostResult)).await;
    }

    #[tokio::test]
    async fn bound_peer_terminal_keeps_primary_close_across_secondary_ack_error() {
        bound_peer_scenario(None, Some(PeerTail::FailedAck)).await;
    }

    #[tokio::test]
    async fn bound_peer_failed_terminal_attach_retains_the_owned_error() {
        bound_peer_scenario(None, Some(PeerTail::FailedAttach)).await;
    }

    #[tokio::test]
    async fn bound_peer_failed_attach_then_cancellation_and_failed_ack_keep_exact_close() {
        bound_peer_scenario(None, Some(PeerTail::FailedAttachThenCancel)).await;
    }

    async fn bound_peer_contest(order: Option<(B2Revoker, bool)>) {
        bound_peer_scenario(order, None).await;
    }

    async fn bound_peer_scenario(order: Option<(B2Revoker, bool)>, tail: Option<PeerTail>) {
        use crate::container::held_launch::HoldGate;

        let fixture = BoundFixture::new();
        let canary = fixture.root.path().join("peer-owner-canary");
        std::fs::write(&canary, b"peer owner retained").unwrap();
        let directory =
            regressions::BoundPeerDirectory::publish(fixture.root.path(), ALIAS, WORKER, AGENT)
                .await;
        let (gate, mut hold) = HoldGate::new();
        let clock = Arc::new(std::sync::atomic::AtomicU64::new(1_000));
        let (owner, writer) = fixture
            .build_with_elapsed(order.map(|_| gate), b2_elapsed(clock.clone()))
            .await;
        seed_bound_children(owner.storage.as_ref()).await;
        let transport = install_transport(&owner, directory.peer_id().await).await;
        let b2 = order.map(|(revoker, release_first)| PeerB2 {
            hold: &mut hold,
            writer: &writer,
            revoker,
            release_first,
            clock,
        });
        let scenario =
            AssertUnwindSafe(contest(&fixture, &owner, &transport, b2, tail)).catch_unwind();
        let result = tokio::time::timeout(HANG_GUARD, scenario).await;
        transport.attach_release.add_permits(1);
        owner.peer.shutdown().await;
        std::fs::write(fixture.root.path().join("competitor.exit"), []).unwrap();
        owner.lifecycle.shutdown().await;
        let remaining_transport = Arc::downgrade(&transport);
        assert_eq!(
            Arc::strong_count(&transport),
            1,
            "only the fixture still owns transport after the joined drain"
        );
        drop(transport);
        assert!(
            remaining_transport.upgrade().is_none(),
            "peer transport retained past its joined shutdown"
        );
        directory.close().await;
        assert_eq!(std::fs::read(&canary).unwrap(), b"peer owner retained");
        fixture.close(owner).await;
        if let Err(panic) = result.expect("peer-first watchdog") {
            std::panic::resume_unwind(panic);
        }
    }

    async fn contest(
        fixture: &BoundFixture,
        owner: &crate::container::assembly::Inactive,
        transport: &Transport,
        b2: Option<PeerB2<'_>>,
        tail: Option<PeerTail>,
    ) {
        let b2_test = b2.is_some();
        let remote = Request {
            task: ORIGINAL_TASK.into(),
            agent: format!("{AGENT}@{ALIAS}"),
            key: "joined-peer-first".into(),
            explicit: false,
        };
        let sent = owner
            .outbound
            .dispatch_with_fixture_terminal_reader(remote.clone())
            .await
            .expect("submit the original for the peer-close contest");
        let Dispatched::Submitted {
            task,
            run,
            agent,
            alias,
            epoch,
        } = sent
        else {
            panic!("expected the original submission, got {sent:?}");
        };
        assert_eq!(
            (&task, &agent, alias.as_str()),
            (&remote.task, &remote.agent, ALIAS)
        );
        let storage = owner.storage.as_ref();
        let view = storage.read(caller()).await.unwrap();
        let row = view
            .read_peer_reservation(ALIAS, &run)
            .await
            .unwrap()
            .unwrap();
        assert_eq!(row.state, PeerReservationState::Uncertain);
        let reservation = row.reservation;
        assert_eq!(reservation.controller_id, transport.controller);
        assert_eq!(reservation.execution_key, run);
        assert_eq!(reservation.lease.epoch, epoch);
        assert_eq!(
            view.read_leases().await.unwrap().as_slice(),
            std::slice::from_ref(&reservation.lease)
        );
        assert!(view.get(EntityKind::Agent, &agent).await.unwrap().is_none());
        let task_before = view.get(EntityKind::Task, &task).await.unwrap();
        let run_before = view.get(EntityKind::Run, &run).await.unwrap();
        assert!(
            matches!(run_before.as_ref().map(|r| &r.entity), Some(Entity::Run(r)) if r.pid.is_none() && r.agent_id == agent)
        );
        drop(view);
        assert!(matches!(
            owner
                .peer
                .bind(reservation.clone())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::Bound)
        ));

        let mut record = bound_finish_record(&reservation.lease);
        record.result = Some("unconfirmed hint".into());
        transport
            .events
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .send(RemoteRunEvent::terminal_hint(
                record.outcome.finished_at.clone(),
            ))
            .unwrap();
        assert!(
            owner
                .peer
                .next(ALIAS, &run)
                .await
                .unwrap()
                .unwrap()
                .is_terminal_hint()
        );
        let config = OrchestratorConfig::default();
        transport.crossed.store(true, Ordering::SeqCst);
        let wrong = owner
            .peer
            .settle(reservation.clone(), record.clone(), &config.scheduling)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(
            matches!(wrong.as_ref(), Err(PeerError::Association)),
            "X3b pre-close association refusal: {wrong:?}"
        );
        assert!(transport.terminal_queries.lock().unwrap().is_empty());
        assert!(transport.acknowledgements.lock().unwrap().is_empty());

        transport.crossed.store(false, Ordering::SeqCst);
        let mut phase = owner
            .peer
            .settle(reservation.clone(), record.clone(), &config.scheduling)
            .unwrap();
        transport.attached.notified().await;
        let local = owner
            .lifecycle
            .dispatch(child_request(ORIGINAL_TASK))
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(
            local.block_kind(),
            Some("unavailable"),
            "held peer attempt must refuse the local worker: {local:?}"
        );
        let held = storage.read(caller()).await.unwrap();
        assert_eq!(held.get(EntityKind::Run, &run).await.unwrap(), run_before);
        assert_eq!(
            held.get(EntityKind::Task, &task).await.unwrap(),
            task_before
        );
        assert_eq!(
            held.read_leases().await.unwrap().as_slice(),
            std::slice::from_ref(&reservation.lease)
        );
        assert!(
            matches!(held.read_peer_reservation(ALIAS, &run).await.unwrap(),
            Some(row) if row.state == PeerReservationState::Bound && row.reservation == reservation)
        );
        assert_eq!(held.read_totals().await.unwrap().runs, 0);
        assert!(transport.acknowledgements.lock().unwrap().is_empty());
        assert!(!fixture.root.path().join("original.ready").exists());
        drop(held);

        if let Some(PeerTail::FailedAttach | PeerTail::FailedAttachThenCancel) = tail {
            transport.fail_attachments.store(true, Ordering::SeqCst);
            transport.attach_release.add_permits(1);
            let failed = phase.wait().await.unwrap();
            assert!(matches!(failed.as_ref(), Err(PeerError::Transport(error))
                if error.to_string().contains("synthetic terminal Attach failure")));
            let after_failure = storage.read(caller()).await.unwrap();
            assert_eq!(
                after_failure.get(EntityKind::Run, &run).await.unwrap(),
                run_before
            );
            assert_eq!(
                after_failure.get(EntityKind::Task, &task).await.unwrap(),
                task_before
            );
            assert_eq!(
                after_failure.read_lease(&task).await.unwrap().as_ref(),
                Some(&reservation.lease)
            );
            assert!(
                matches!(after_failure.read_peer_reservation(ALIAS, &run).await.unwrap(),
                Some(row) if row.state == PeerReservationState::Bound && row.reservation == reservation)
            );
            assert_eq!(after_failure.read_totals().await.unwrap().runs, 0);
            assert!(transport.acknowledgements.lock().unwrap().is_empty());
            drop(after_failure);

            if matches!(tail, Some(PeerTail::FailedAttachThenCancel)) {
                transport.fail_attachments.store(false, Ordering::SeqCst);
                let cancelled = owner
                    .peer
                    .cancel(ALIAS.into(), run.clone())
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                assert!(matches!(cancelled.as_ref(), Ok(Phase::CancellationPending)));
                let after_cancel = storage.read(caller()).await.unwrap();
                assert_eq!(
                    after_cancel.get(EntityKind::Run, &run).await.unwrap(),
                    run_before
                );
                assert_eq!(
                    after_cancel.get(EntityKind::Task, &task).await.unwrap(),
                    task_before
                );
                assert_eq!(
                    after_cancel.read_lease(&task).await.unwrap().as_ref(),
                    Some(&reservation.lease)
                );
                assert_eq!(after_cancel.read_totals().await.unwrap().runs, 0);
                assert!(transport.acknowledgements.lock().unwrap().is_empty());
                drop(after_cancel);

                *transport.terminal_outcome.lock().unwrap() = Some(RemoteOutcome::Cancelled {
                    reason: "confirmed synthetic cancellation".into(),
                });
                transport.fail_ack.store(true, Ordering::SeqCst);
                let retry = owner
                    .peer
                    .settle(reservation.clone(), record.clone(), &config.scheduling)
                    .unwrap();
                transport.attached.notified().await;
                transport.attach_release.add_permits(1);
                let settled = retry.wait().await.unwrap();
                assert!(matches!(settled.as_ref(), Ok(Phase::Settled)));
                assert_eq!(transport.ack_failed.load(Ordering::SeqCst), 1);
                let closed = storage.read(caller()).await.unwrap();
                let terminal = closed.get(EntityKind::Run, &run).await.unwrap().unwrap();
                assert_eq!(
                    terminal.revision,
                    run_before.as_ref().unwrap().revision.next().unwrap()
                );
                assert!(
                    matches!(&terminal.entity, Entity::Run(row)
                    if row.status == RunStatus::Cancelled
                        && row.error.as_deref() == Some("confirmed synthetic cancellation")),
                    "GM10 owned peer terminal outcome differs from the expected cancellation: {:?}",
                    terminal.entity
                );
                let terminal_task = closed.get(EntityKind::Task, &task).await.unwrap();
                assert!(closed.read_lease(&task).await.unwrap().is_none());
                assert_eq!(closed.read_totals().await.unwrap().runs, 1);
                assert!(
                    matches!(closed.read_peer_reservation(ALIAS, &run).await.unwrap(),
                    Some(row) if row.state == PeerReservationState::Closed && row.reservation == reservation)
                );
                drop(closed);

                transport.fail_ack.store(false, Ordering::SeqCst);
                let replay = owner
                    .peer
                    .settle(reservation.clone(), record, &config.scheduling)
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                assert!(matches!(replay.as_ref(), Ok(Phase::AlreadyClosed)));
                let after_replay = storage.read(caller()).await.unwrap();
                assert_eq!(
                    after_replay.get(EntityKind::Run, &run).await.unwrap(),
                    Some(terminal)
                );
                assert_eq!(
                    after_replay.get(EntityKind::Task, &task).await.unwrap(),
                    terminal_task
                );
                assert_eq!(after_replay.read_totals().await.unwrap().runs, 1);
                assert_eq!(
                    &*transport.cancellations.lock().unwrap(),
                    &[(ALIAS.into(), run.clone())]
                );
                assert_eq!(
                    &*transport.acknowledgements.lock().unwrap(),
                    &[reservation.clone(), reservation.clone()]
                );
                let queries = transport.terminal_queries.lock().unwrap();
                assert_eq!(queries.len(), 2);
                assert_eq!(queries[0].lease, reservation.lease);
                assert_eq!(queries[0].lease, queries[1].lease);
                assert_eq!(queries[0].evidence, queries[1].evidence);
            } else {
                assert!(transport.cancellations.lock().unwrap().is_empty());
                assert_eq!(transport.terminal_queries.lock().unwrap().len(), 1);
            }
            let joined = owner.peer.shutdown().await;
            assert_eq!(
                joined
                    .iter()
                    .filter(|result| matches!(result, Ok(result) if Arc::ptr_eq(result, &failed)))
                    .count(),
                1
            );
            eprintln!("owned peer drain retained the original typed Attach error for {run}");
            return;
        }

        if let Some(tail) = tail {
            let failed_ack = matches!(tail, PeerTail::FailedAck);
            transport.fail_ack.store(failed_ack, Ordering::SeqCst);
            if failed_ack {
                transport.attach_release.add_permits(1);
                let result = phase.wait().await.unwrap();
                assert!(matches!(result.as_ref(), Ok(Phase::Settled)));
                assert_eq!(transport.ack_failed.load(Ordering::SeqCst), 1);
                transport.fail_ack.store(false, Ordering::SeqCst);
                let replay = owner
                    .peer
                    .settle(reservation.clone(), record, &config.scheduling)
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                assert!(matches!(replay.as_ref(), Ok(Phase::AlreadyClosed)));
            } else {
                drop(phase);
                {
                    let interrupted = owner.peer.shutdown();
                    tokio::pin!(interrupted);
                    assert!(futures::poll!(&mut interrupted).is_pending());
                    assert!(transport.acknowledgements.lock().unwrap().is_empty());
                    let held = storage.read(caller()).await.unwrap();
                    assert_eq!(held.get(EntityKind::Run, &run).await.unwrap(), run_before);
                    assert_eq!(
                        held.read_lease(&task).await.unwrap().as_ref(),
                        Some(&reservation.lease)
                    );
                }
                transport.attach_release.add_permits(1);
            }
            let joined = owner.peer.shutdown().await;
            let committed = joined.iter().filter(|item| {
                matches!(item, Ok(result) if matches!(result.as_ref(), Ok(Phase::Settled)))
            }).count();
            assert_eq!(
                committed, 1,
                "owned drain retains exactly one original peer close"
            );
            let repeated = owner.peer.shutdown().await;
            assert_eq!(joined.len(), repeated.len());
            assert!(joined.iter().zip(repeated).all(|(original, again)| {
                matches!((original, again), (Ok(original), Ok(again)) if Arc::ptr_eq(original, &again))
            }));
            let after = storage.read(caller()).await.unwrap();
            let finished = after.get(EntityKind::Run, &run).await.unwrap().unwrap();
            assert_eq!(
                finished.revision,
                run_before.unwrap().revision.next().unwrap()
            );
            assert!(
                matches!(finished.entity, Entity::Run(row) if row.status == RunStatus::Succeeded)
            );
            assert!(after.read_lease(&task).await.unwrap().is_none());
            assert!(
                matches!(after.read_peer_reservation(ALIAS, &run).await.unwrap(),
                Some(row) if row.state == PeerReservationState::Closed && row.reservation == reservation)
            );
            assert_eq!(after.read_totals().await.unwrap().runs, 1);
            assert_eq!(transport.submitted.lock().unwrap().len(), 1);
            assert_eq!(transport.terminal_queries.lock().unwrap().len(), 1);
            let expected_acks = if failed_ack {
                vec![reservation.clone(), reservation]
            } else {
                vec![reservation]
            };
            assert_eq!(
                transport.acknowledgements.lock().unwrap().as_slice(),
                expected_acks.as_slice()
            );
            eprintln!(
                "peer terminal: secondary acknowledgement failed={failed_ack}, one durable close survived the joined drain"
            );
            return;
        }

        let local_b2 = if let Some(PeerB2 {
            hold,
            writer,
            revoker,
            release_first,
            clock,
        }) = b2
        {
            use crate::container::assembly::CommitFault;

            let (ready, arrived) = oneshot::channel();
            let (proceed, wait) = oneshot::channel();
            let (observe_control, control) = oneshot::channel();
            *fixture.probe.controls.lock().unwrap() = BTreeMap::from([(
                COMPETING_TASK.into(),
                Box::new(move |control: &Arc<Control>| {
                    *control.seams.before_release.lock().unwrap() = Some((ready, wait));
                    assert!(observe_control.send(control.clone()).is_ok());
                }) as BoundControl,
            )]);
            let job = owner
                .lifecycle
                .dispatch(child_request(COMPETING_TASK))
                .await
                .unwrap();
            let control = control.await.unwrap();
            let ack = hold.recv().await.unwrap();
            let identity = ack.identity.clone();
            let faults = ack.reap_faults();
            ack.proceed();
            arrived.await.unwrap();
            assert!(faults.release_frames().is_empty());

            let held = storage.read(caller()).await.unwrap();
            let lease = held.read_lease(COMPETING_TASK).await.unwrap().unwrap();
            let running = held
                .get(EntityKind::Run, &lease.run)
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(&running.entity, Entity::Run(row) if row.status == RunStatus::Running
                && row.pid == Some(identity.pid)
                && row.process_start.as_deref() == Some(identity.start.as_str()))
            );
            assert_ne!(lease.run, reservation.lease.run);
            assert_ne!(lease.task, reservation.lease.task);
            assert_ne!(lease.agent, reservation.lease.agent);
            drop(held);

            writer.arm(CommitFault::RolledBackUnknown).unwrap();
            transport.attach_release.add_permits(1);
            let rolled_back = phase.wait().await.unwrap();
            assert!(
                matches!(rolled_back.as_ref(), Err(PeerError::Store(_))),
                "{rolled_back:?}"
            );
            let unchanged = storage.read(caller()).await.unwrap();
            assert_eq!(
                unchanged.get(EntityKind::Run, &run).await.unwrap(),
                run_before
            );
            assert_eq!(
                unchanged.get(EntityKind::Task, &task).await.unwrap(),
                task_before
            );
            assert_eq!(
                unchanged.read_lease(&task).await.unwrap().as_ref(),
                Some(&reservation.lease)
            );
            assert_eq!(
                unchanged.read_lease(COMPETING_TASK).await.unwrap().as_ref(),
                Some(&lease)
            );
            assert!(
                matches!(unchanged.read_peer_reservation(ALIAS, &run).await.unwrap(),
                Some(row) if row.reservation == reservation && row.state == PeerReservationState::Bound)
            );
            assert!(transport.acknowledgements.lock().unwrap().is_empty());
            drop(unchanged);

            phase = owner
                .peer
                .settle(reservation.clone(), record.clone(), &config.scheduling)
                .unwrap();
            transport.attached.notified().await;
            let proceed = if release_first {
                proceed.send(()).unwrap();
                marker(fixture.root.path(), "competitor.ready", b"ready").await;
                assert_eq!(
                    faults.release_frames().as_slice(),
                    std::slice::from_ref(&identity)
                );
                None
            } else {
                Some(proceed)
            };
            Some((
                job, proceed, identity, faults, lease, running, control, revoker, clock,
            ))
        } else {
            None
        };
        transport.attach_release.add_permits(1);
        let settled = phase.wait().await.unwrap();
        assert!(
            matches!(settled.as_ref(), Ok(Phase::Settled)),
            "{settled:?}"
        );
        let closed = storage.read(caller()).await.unwrap();
        assert!(
            matches!(closed.read_peer_reservation(ALIAS, &run).await.unwrap(),
            Some(row) if row.state == PeerReservationState::Closed && row.reservation == reservation)
        );
        assert!(closed.read_lease(&task).await.unwrap().is_none());
        if let Some((_, proceed, identity, faults, lease, running, _, _, _)) = &local_b2 {
            let frames = if proceed.is_none() {
                std::slice::from_ref(identity)
            } else {
                &[]
            };
            assert_eq!(faults.release_frames().as_slice(), frames);
            assert_eq!(
                closed.read_leases().await.unwrap().as_slice(),
                std::slice::from_ref(lease)
            );
            assert_eq!(
                closed
                    .get(EntityKind::Run, &lease.run)
                    .await
                    .unwrap()
                    .as_ref(),
                Some(running)
            );
            assert_eq!(
                fixture.root.path().join("competitor.ready").exists(),
                proceed.is_none()
            );
            eprintln!(
                "B2 peer close: exact reservation {}:{} rolled back then closed, local {}:{} release preceded close={}",
                reservation.lease.run,
                reservation.lease.epoch,
                lease.run,
                lease.epoch,
                proceed.is_none()
            );
        } else {
            assert!(closed.read_leases().await.unwrap().is_empty());
        }
        let first = closed.get(EntityKind::Run, &run).await.unwrap().unwrap();
        let terminal_task = closed.get(EntityKind::Task, &task).await.unwrap().unwrap();
        assert!(matches!(&first.entity, Entity::Run(r) if r.status == RunStatus::Succeeded));
        assert_eq!(first.revision, run_before.unwrap().revision.next().unwrap());
        drop(closed);

        let mut retained = None;
        if let Some((job, proceed, identity, faults, lease, _, control, revoker, clock)) = local_b2
        {
            let drain = owner.lifecycle.shutdown();
            tokio::pin!(drain);
            match revoker {
                B2Revoker::Cancel => assert!(owner.lifecycle.cancel(COMPETING_TASK).await),
                B2Revoker::Shutdown => {
                    assert!(futures::poll!(&mut drain).is_pending());
                    assert!(control.token.is_cancelled());
                }
                B2Revoker::Elapsed => latch_b2_elapsed(owner, fixture, &clock).await,
            }
            let release_first = proceed.is_none();
            if let Some(proceed) = proceed {
                proceed.send(()).unwrap();
            } else {
                std::fs::write(fixture.root.path().join("competitor.exit"), []).unwrap();
            }
            let answer = job.wait().await.unwrap();
            let expected = if release_first {
                &[][..]
            } else {
                std::slice::from_ref(&identity)
            };
            assert_eq!(
                control.seams.completed_b2_aborts.lock().unwrap().as_slice(),
                expected
            );
            assert_eq!(faults.release_frames().len(), usize::from(release_first));
            assert!(faults.unproved().is_empty());
            assert_eq!(
                fixture.root.path().join("competitor.ready").exists(),
                release_first
            );
            let observed = storage.read(caller()).await.unwrap();
            let local = observed
                .get(EntityKind::Run, &lease.run)
                .await
                .unwrap()
                .unwrap();
            let Entity::Run(row) = local.entity else {
                unreachable!()
            };
            assert_eq!(row.pid, Some(identity.pid));
            if matches!(revoker, B2Revoker::Elapsed) {
                use super::super::super::assembly::typed::{Failure, Settled};
                assert!(matches!(
                    answer.typed(),
                    Settled::Failed(Failure::ElapsedStopped { .. })
                ));
                assert_eq!(row.status, RunStatus::Running);
                assert_eq!(
                    observed.read_lease(COMPETING_TASK).await.unwrap().as_ref(),
                    Some(&lease)
                );
                retained = Some(lease);
            } else {
                assert!(matches!(
                    row.status,
                    RunStatus::Cancelled | RunStatus::Failed
                ));
                assert!(observed.read_lease(COMPETING_TASK).await.unwrap().is_none());
            }
            eprintln!(
                "B2 local revoker={revoker:?} release_first={release_first} terminal={:?}",
                row.status
            );
        }

        let mut other_hint = record;
        other_hint.result = Some("different hint after close".into());
        let replay = owner
            .peer
            .settle(reservation.clone(), other_hint, &config.scheduling)
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert_eq!(
            owner.outbound.dispatch(remote).await.unwrap(),
            Dispatched::Replay(Some(run.clone()))
        );
        let after = storage.read(caller()).await.unwrap();
        assert_eq!(after.get(EntityKind::Run, &run).await.unwrap(), Some(first));
        assert_eq!(
            after.get(EntityKind::Task, &task).await.unwrap(),
            Some(terminal_task)
        );
        assert_eq!(
            after.read_leases().await.unwrap().as_slice(),
            retained.as_slice()
        );
        let submissions = transport.submitted.lock().unwrap().clone();
        assert_eq!(
            submissions.len(),
            1,
            "GD8 exclusion requires exactly one peer submission across local contention and replay"
        );
        {
            let attaches = transport.terminal_queries.lock().unwrap();
            assert_eq!(attaches.len(), if b2_test { 2 } else { 1 });
            for attach in attaches.iter() {
                assert_eq!(attach.lease, reservation.lease);
                assert_eq!(
                    attach.evidence,
                    transport.original_binding(ALIAS, &run).unwrap()
                );
            }
        }
        {
            let acknowledgements = transport.acknowledgements.lock().unwrap();
            if retained.is_some() {
                assert_eq!(
                    acknowledgements.as_slice(),
                    std::slice::from_ref(&reservation)
                );
                assert!(matches!(
                    replay.as_ref(),
                    Err(PeerError::Store(StoreError::StaleEpoch))
                ));
                eprintln!(
                    "B2 elapsed: original peer closure preserved, replay refused before new acknowledgement"
                );
            } else {
                assert_eq!(
                    acknowledgements.as_slice(),
                    [reservation.clone(), reservation]
                );
                let replay_phase = replay.as_ref().as_ref().ok();
                assert!(
                    matches!(replay_phase, Some(Phase::AlreadyClosed)),
                    "GM11 exact correlated replay must be AlreadyClosed: {replay:?}"
                );
            }
        }
        assert!(matches!(
            owner.peer.next(ALIAS, &run).await,
            Err(PeerError::Association)
        ));
        eprintln!(
            "X3b: genuine peer allocation; crossed original refused; local unavailable during held Attach; one terminal revision and two correlated acknowledgements"
        );
    }

    // T12 FULL, same-attempt local outcome collapse. The native runtime allocates one remote
    // attempt (run, lease, reservation, one SQLite authority). BOTH terminal routes are then
    // offered for that identical attempt: the peer close through terminal Attach, and a local
    // terminal record through the real finish owner (spool, writer, acknowledgement). Reservation
    // exclusion alone is not the property; the property is that the first durable outcome wins
    // whatever the order, with every durable row left as the first route made it. Observed
    // dispositions differ by route. After a peer-first close, a late local offer, equal or
    // different, returns Committed with no durable change, and resubmitting it is delivered and
    // settled by the owner again (accepted residual #818). After a local-first outcome, the peer
    // close is refused with StaleEpoch before any closure or acknowledgement, and the
    // reservation stays Bound (accepted residual #819). The local record is injected through the
    // owner entry; no production controller issues one for a peer-reserved attempt, so this is
    // labelled a writer-level collision, not a reachable controller schedule.
    use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
    use orch_core::store::finish::{ProjectTotals, RunResult};
    use orch_core::store::leases::restart::PeerReservationRecord;

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum CollapseOrder {
        PeerFirst,
        LocalFirst,
    }

    #[derive(Clone, Copy, Debug, PartialEq)]
    enum Offer {
        /// The second route offers the outcome the first route already made durable.
        Equal,
        /// The second route offers a different terminal outcome for the same attempt.
        Different,
    }

    /// Every durable fact the attempt can change, read through the port.
    #[derive(Clone, Debug, PartialEq)]
    struct AttemptFootprint {
        run: Option<Record>,
        task: Option<Record>,
        leases: Vec<Lease>,
        reservation: Option<PeerReservationRecord>,
        result: Option<RunResult>,
        usage: Option<orch_core::RunUsage>,
        totals: ProjectTotals,
    }

    async fn attempt_footprint(storage: &dyn Storage, run: &str, task: &str) -> AttemptFootprint {
        let view = storage.read(caller()).await.unwrap();
        AttemptFootprint {
            run: view.get(EntityKind::Run, run).await.unwrap(),
            task: view.get(EntityKind::Task, task).await.unwrap(),
            leases: view.read_leases().await.unwrap(),
            reservation: view.read_peer_reservation(ALIAS, run).await.unwrap(),
            result: view.read_run_result(run).await.unwrap(),
            usage: view.read_run_usage(run).await.unwrap(),
            totals: view.read_totals().await.unwrap(),
        }
    }

    /// The exactly-one-effective-outcome check, field by field, so a failure names the second
    /// effect: the run row and revision, the task row, the lease set, the reservation row, the
    /// stored result and usage, and the project totals must all equal what the first route made
    /// durable.
    fn assert_collapsed(first: &AttemptFootprint, later: &AttemptFootprint, route: &str) {
        assert_eq!(
            later.run, first.run,
            "{route}: second effective run outcome"
        );
        assert_eq!(
            later.task, first.task,
            "{route}: second effective task outcome"
        );
        assert_eq!(later.leases, first.leases, "{route}: lease set changed");
        assert_eq!(
            later.reservation, first.reservation,
            "{route}: reservation state changed"
        );
        assert_eq!(later.result, first.result, "{route}: stored result changed");
        assert_eq!(later.usage, first.usage, "{route}: usage changed");
        assert_eq!(
            later.totals, first.totals,
            "{route}: totals counted a second terminal"
        );
    }

    fn finish_kinds(events: &[FinishEvent], run: &str) -> Vec<&'static str> {
        events
            .iter()
            .filter_map(|event| match event {
                FinishEvent::Published(record) if record.run == run => Some("published"),
                FinishEvent::SettlementConsumed(record) if record.run == run => {
                    Some("settlement-consumed")
                }
                FinishEvent::Ack(record, Ok(())) if record.run == run => Some("ack-ok"),
                FinishEvent::Ack(record, Err(_)) if record.run == run => Some("ack-failed"),
                FinishEvent::AckRetry(record, _) if record.run == run => Some("ack-retry"),
                FinishEvent::AckRetryReturned(record, _) if record.run == run => {
                    Some("ack-retry-returned")
                }
                FinishEvent::CoordinatorReturn(record, _) if record.run == run => {
                    Some("coordinator-return")
                }
                FinishEvent::Forgot(forgot, _) if forgot == run => Some("forgot"),
                _ => None,
            })
            .collect()
    }

    #[tokio::test]
    async fn same_attempt_peer_first_equal_local_offer_collapses_without_a_second_effect() {
        same_attempt_scenario(CollapseOrder::PeerFirst, Offer::Equal).await;
    }

    #[tokio::test]
    async fn same_attempt_peer_first_different_local_offer_collapses_without_a_second_effect() {
        same_attempt_scenario(CollapseOrder::PeerFirst, Offer::Different).await;
    }

    #[tokio::test]
    async fn same_attempt_local_first_equal_peer_close_is_refused_without_a_second_effect() {
        same_attempt_scenario(CollapseOrder::LocalFirst, Offer::Equal).await;
    }

    #[tokio::test]
    async fn same_attempt_local_first_different_peer_close_is_refused_without_a_second_effect() {
        same_attempt_scenario(CollapseOrder::LocalFirst, Offer::Different).await;
    }

    /// Negative control for the collapse check itself: a transcript with a second effective
    /// outcome in any one field must fail the same assertions the real schedules use, and the
    /// unchanged transcript must pass them.
    #[tokio::test]
    async fn same_attempt_collapse_check_rejects_every_second_effect_it_names() {
        let fixture = BoundFixture::new();
        let (owner, _writer) = fixture
            .build_with_elapsed(
                None,
                b2_elapsed(Arc::new(std::sync::atomic::AtomicU64::new(1))),
            )
            .await;
        seed_bound_children(owner.storage.as_ref()).await;
        let first = attempt_footprint(owner.storage.as_ref(), "run_absent", ORIGINAL_TASK).await;
        assert_collapsed(&first, &first.clone(), "unchanged control");
        let task = first.task.clone().expect("seeded task");
        let mut doctored = Vec::new();
        let mut second_run = first.clone();
        second_run.run = Some(Record {
            entity: Entity::Run(Box::new(orch_core::test_support::make_run())),
            revision: orch_core::store::Revision::ONE,
            position: 1,
        });
        doctored.push(("run", second_run));
        let mut second_task = first.clone();
        second_task.task = Some(Record {
            revision: task.revision.next().unwrap(),
            ..task
        });
        doctored.push(("task", second_task));
        let other_lease = Lease {
            task: ORIGINAL_TASK.into(),
            agent: "other".into(),
            run: "other-run".into(),
            lineage: "lineage".into(),
            epoch: 9,
            expires_at: 0,
        };
        let mut second_lease = first.clone();
        second_lease.leases.push(other_lease.clone());
        doctored.push(("lease", second_lease));
        let mut second_reservation = first.clone();
        second_reservation.reservation = Some(PeerReservationRecord {
            reservation: PeerReservation {
                lease: other_lease,
                session: 1,
                controller_id: "controller".into(),
                alias: ALIAS.into(),
                execution_key: "other-run".into(),
            },
            state: PeerReservationState::Closed,
        });
        doctored.push(("reservation", second_reservation));
        let mut second_result = first.clone();
        second_result.result = Some(RunResult {
            summary: "second".into(),
        });
        doctored.push(("result", second_result));
        let mut second_total = first.clone();
        second_total.totals.runs += 1;
        doctored.push(("totals", second_total));
        let mut second_usage = first.clone();
        second_usage.usage = Some(orch_core::RunUsage {
            model: Some("second".into()),
            ..Default::default()
        });
        doctored.push(("usage", second_usage));
        for (field, transcript) in doctored {
            let rejected = std::panic::catch_unwind(AssertUnwindSafe(|| {
                assert_collapsed(&first, &transcript, "doctored")
            }));
            assert!(
                rejected.is_err(),
                "a second effective {field} was not rejected by the collapse check"
            );
        }
        fixture.close(owner).await;
    }

    async fn same_attempt_scenario(order: CollapseOrder, offer: Offer) {
        let fixture = BoundFixture::new();
        let canary = fixture.root.path().join("peer-owner-canary");
        std::fs::write(&canary, b"peer owner retained").unwrap();
        let directory =
            regressions::BoundPeerDirectory::publish(fixture.root.path(), ALIAS, WORKER, AGENT)
                .await;
        let clock = Arc::new(std::sync::atomic::AtomicU64::new(1_000));
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        *fixture.probe.observe.lock().unwrap() = Some(Box::new({
            let events = events.clone();
            move |runtime| {
                *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new(move |event| {
                    events.lock().unwrap().push(event);
                }));
            }
        }));
        let (owner, _writer) = fixture.build_with_elapsed(None, b2_elapsed(clock)).await;
        seed_bound_children(owner.storage.as_ref()).await;
        let transport = install_transport(&owner, directory.peer_id().await).await;
        let scenario = AssertUnwindSafe(same_attempt(
            &fixture, &owner, &transport, &events, order, offer,
        ))
        .catch_unwind();
        let result = tokio::time::timeout(HANG_GUARD, scenario).await;
        transport.attach_release.add_permits(1);
        owner.peer.shutdown().await;
        std::fs::write(fixture.root.path().join("competitor.exit"), []).unwrap();
        owner.lifecycle.shutdown().await;
        let remaining_transport = Arc::downgrade(&transport);
        assert_eq!(
            Arc::strong_count(&transport),
            1,
            "only the fixture still owns transport after the joined drain"
        );
        drop(transport);
        assert!(
            remaining_transport.upgrade().is_none(),
            "peer transport retained past its joined shutdown"
        );
        directory.close().await;
        assert_eq!(std::fs::read(&canary).unwrap(), b"peer owner retained");
        fixture.close(owner).await;
        if let Err(panic) = result.expect("same-attempt watchdog") {
            std::panic::resume_unwind(panic);
        }
    }

    async fn same_attempt(
        fixture: &BoundFixture,
        owner: &crate::container::assembly::Inactive,
        transport: &Transport,
        events: &Arc<std::sync::Mutex<Vec<FinishEvent>>>,
        order: CollapseOrder,
        offer: Offer,
    ) {
        let remote = Request {
            task: ORIGINAL_TASK.into(),
            agent: format!("{AGENT}@{ALIAS}"),
            key: "same-attempt-collapse".into(),
            explicit: false,
        };
        let Dispatched::Submitted {
            task, run, epoch, ..
        } = owner
            .outbound
            .dispatch_with_fixture_terminal_reader(remote.clone())
            .await
            .expect("submit the original for the same-attempt contest")
        else {
            panic!("expected the original submission");
        };
        let storage = owner.storage.as_ref();
        let view = storage.read(caller()).await.unwrap();
        let reservation = view
            .read_peer_reservation(ALIAS, &run)
            .await
            .unwrap()
            .unwrap()
            .reservation;
        drop(view);
        assert_eq!(reservation.lease.epoch, epoch);
        assert!(matches!(
            owner
                .peer
                .bind(reservation.clone())
                .unwrap()
                .wait()
                .await
                .unwrap()
                .as_ref(),
            Ok(Phase::Bound)
        ));
        let before = attempt_footprint(storage, &run, &task).await;
        let before_revision = before.run.as_ref().unwrap().revision;
        assert!(matches!(
            before.run.as_ref().map(|row| &row.entity),
            Some(Entity::Run(row)) if row.status == RunStatus::Preparing && row.finished_at.is_none()
        ));
        assert_eq!(
            before.leases.as_slice(),
            std::slice::from_ref(&reservation.lease)
        );
        assert_eq!(before.totals.runs, 0);

        // The peer route: a confirmed terminal outcome behind one held terminal Attach. The local
        // route: one finish record for the identical (run, task, agent, lineage, epoch).
        let finished_at = "2026-01-01T00:00:00.000Z";
        let mut hint = bound_finish_record(&reservation.lease);
        hint.outcome.finished_at = finished_at.into();
        hint.result = Some("unconfirmed hint".into());
        // The peer route stamps its terminal outcome from the settle policy clock, not from the
        // hint's own timestamp, so that clock is what an equal local record must carry.
        let peer_finished_at = orch_core::clock::iso_from_epoch_ms(hint.policy.now_ms);
        let confirmed = RemoteOutcome::Succeeded {
            summary: "confirmed peer result".into(),
            files_changed: vec![],
            branch: None,
            review_results: None,
            tokens: None,
        };
        let (remote_outcome, mut local) = match (order, offer) {
            (CollapseOrder::PeerFirst, Offer::Equal)
            | (CollapseOrder::LocalFirst, Offer::Equal) => {
                let mut local = bound_finish_record(&reservation.lease);
                local.result = Some("confirmed peer result".into());
                (confirmed, local)
            }
            (CollapseOrder::PeerFirst, Offer::Different) => {
                let mut local = bound_finish_record(&reservation.lease);
                local.outcome.status = RunStatus::Failed;
                local.outcome.error = Some("local late failure".into());
                local.result = Some("local different result".into());
                (confirmed, local)
            }
            (CollapseOrder::LocalFirst, Offer::Different) => {
                let mut local = bound_finish_record(&reservation.lease);
                local.result = Some("local result".into());
                (
                    RemoteOutcome::Cancelled {
                        reason: "confirmed synthetic cancellation".into(),
                    },
                    local,
                )
            }
        };
        local.outcome.finished_at = peer_finished_at.clone();
        local.policy.attempt = 1;
        // The transport confirms exactly this outcome, and the same production projection that
        // the peer close applies yields the run outcome and result it will make durable.
        *transport.terminal_outcome.lock().unwrap() = Some(remote_outcome.clone());
        let (peer_run, peer_result) = remote_outcome.finish_fields(peer_finished_at.clone());
        let peer_summary = peer_result.map(|result| result.summary);
        match offer {
            Offer::Equal => {
                assert_eq!(
                    local.outcome, peer_run,
                    "an equal offer carries the projected peer run outcome"
                );
                assert_eq!(
                    local.result, peer_summary,
                    "an equal offer carries the projected peer result"
                );
            }
            Offer::Different => {
                assert_ne!(
                    local.outcome.status, peer_run.status,
                    "a conflicting offer differs in terminal status"
                );
                assert_ne!(
                    local.result, peer_summary,
                    "a conflicting offer differs in result"
                );
            }
        }
        transport
            .events
            .lock()
            .unwrap()
            .as_ref()
            .unwrap()
            .send(RemoteRunEvent::terminal_hint(finished_at.into()))
            .unwrap();
        assert!(
            owner
                .peer
                .next(ALIAS, &run)
                .await
                .unwrap()
                .unwrap()
                .is_terminal_hint()
        );
        let config = OrchestratorConfig::default();
        let peer_close = || async {
            transport.attach_release.add_permits(1);
            owner
                .peer
                .settle(reservation.clone(), hint.clone(), &config.scheduling)
                .unwrap()
                .wait()
                .await
                .unwrap()
        };
        let local_offer = |record: FinishRecord| {
            at_bound_runtime(&owner.lifecycle, &fixture.probe, move |runtime, result| {
                Box::pin(async move {
                    let _ = result.send(runtime.finish.submit(record).await);
                })
            })
        };
        let transcript = || {
            (
                transport.submitted.lock().unwrap().len(),
                transport.terminal_queries.lock().unwrap().len(),
                transport.acknowledgements.lock().unwrap().len(),
                finish_kinds(&events.lock().unwrap(), &run),
            )
        };
        assert_eq!(transcript(), (1, 0, 0, vec![]));

        match order {
            CollapseOrder::PeerFirst => {
                // A crossed original binding is refused before any close or acknowledgement,
                // and nothing durable moves; the exact binding then closes once.
                transport.crossed.store(true, Ordering::SeqCst);
                let crossed = owner
                    .peer
                    .settle(reservation.clone(), hint.clone(), &config.scheduling)
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                assert!(
                    matches!(crossed.as_ref(), Err(PeerError::Association)),
                    "{crossed:?}"
                );
                transport.crossed.store(false, Ordering::SeqCst);
                assert_collapsed(
                    &before,
                    &attempt_footprint(storage, &run, &task).await,
                    "crossed association before the close",
                );
                assert_eq!(transcript(), (1, 0, 0, vec![]));
                let closed = peer_close().await;
                assert!(matches!(closed.as_ref(), Ok(Phase::Settled)), "{closed:?}");
                let first = attempt_footprint(storage, &run, &task).await;
                assert!(matches!(
                    first.run.as_ref().map(|row| (&row.entity, row.revision)),
                    Some((Entity::Run(row), revision))
                        if row.status == RunStatus::Succeeded
                            && row.finished_at.as_deref() == Some(peer_finished_at.as_str())
                            && revision == before_revision.next().unwrap()
                ));
                assert!(first.leases.is_empty());
                assert!(matches!(
                    &first.reservation,
                    Some(row) if row.state == PeerReservationState::Closed
                        && row.reservation == reservation
                ));
                assert_eq!(first.totals.runs, 1);
                assert_eq!(first.totals.tasks_completed, 1);
                assert_eq!(
                    first.result,
                    Some(RunResult {
                        summary: "confirmed peer result".into()
                    })
                );
                assert_eq!(transcript(), (1, 1, 1, vec![]));

                // Storage-level late offer: the shared writer applies nothing for the closed run.
                super::super::super::finish::assert_b2_late_retry(storage, caller(), local.clone())
                    .await;
                assert_collapsed(
                    &first,
                    &attempt_footprint(storage, &run, &task).await,
                    "late local writer offer",
                );
                assert_eq!(transcript(), (1, 1, 1, vec![]));

                // Owner-level offer: the owner maps the no-effect writer answer to Committed for
                // an equal AND a different record; it has no equal/different mapping of its own.
                // Nothing durable moves and the peer transport sees nothing. The owner's own
                // published, settlement and acknowledgement events for its record are the only
                // additional deliveries.
                let disposition = local_offer(local.clone()).await;
                assert_eq!(
                    disposition,
                    Ok(Disposition::Committed),
                    "local owner mapping of a late {offer:?} offer"
                );
                assert_collapsed(
                    &first,
                    &attempt_footprint(storage, &run, &task).await,
                    "late local owner offer",
                );
                assert_eq!(
                    transcript(),
                    (1, 1, 1, vec!["published", "settlement-consumed", "ack-ok"])
                );
                let again = local_offer(local.clone()).await;
                assert_eq!(again, Ok(Disposition::Committed));
                // An explicit re-submission is a new owner submission: it is delivered to its
                // submitter again, with no durable effect and no peer-side traffic.
                assert_eq!(
                    transcript(),
                    (
                        1,
                        1,
                        1,
                        vec![
                            "published",
                            "settlement-consumed",
                            "ack-ok",
                            "published",
                            "settlement-consumed",
                            "ack-ok"
                        ]
                    )
                );
                assert_collapsed(
                    &first,
                    &attempt_footprint(storage, &run, &task).await,
                    "repeated local owner offer",
                );

                // Replays: the exact correlated peer close is acknowledged again, without a
                // second durable effect; the same request key replays the one original run.
                let replay = peer_close().await;
                assert!(
                    matches!(replay.as_ref(), Ok(Phase::AlreadyClosed)),
                    "{replay:?}"
                );
                assert_collapsed(
                    &first,
                    &attempt_footprint(storage, &run, &task).await,
                    "correlated peer replay",
                );
                let (submitted, queries, acknowledged, _) = transcript();
                assert_eq!((submitted, queries, acknowledged), (1, 1, 2));
            }
            CollapseOrder::LocalFirst => {
                let disposition = local_offer(local.clone()).await;
                assert_eq!(disposition, Ok(Disposition::Committed));
                let first = attempt_footprint(storage, &run, &task).await;
                assert!(matches!(
                    first.run.as_ref().map(|row| (&row.entity, row.revision)),
                    Some((Entity::Run(row), revision))
                        if row.status == RunStatus::Succeeded
                            && row.finished_at.as_deref() == Some(peer_finished_at.as_str())
                            && revision == before_revision.next().unwrap()
                ));
                assert!(first.leases.is_empty());
                assert_eq!(first.totals.runs, 1);
                assert_eq!(first.totals.tasks_completed, 1);
                assert_eq!(
                    first.result.as_ref().map(|result| result.summary.as_str()),
                    local.result.as_deref()
                );
                // The reservation row is untouched: the peer route never ran.
                assert!(matches!(
                    &first.reservation,
                    Some(row) if row.state == PeerReservationState::Bound
                        && row.reservation == reservation
                ));
                assert_eq!(
                    transcript(),
                    (1, 0, 0, vec!["published", "settlement-consumed", "ack-ok"])
                );

                // The peer close reads its confirmed terminal Attach and is refused by the
                // writer before any closure, acknowledgement or second terminal.
                let refused = peer_close().await;
                assert!(
                    matches!(
                        refused.as_ref(),
                        Err(PeerError::Store(StoreError::StaleEpoch))
                    ),
                    "{refused:?}"
                );
                assert_collapsed(
                    &first,
                    &attempt_footprint(storage, &run, &task).await,
                    "peer close after the local outcome",
                );
                let repeated = peer_close().await;
                assert!(
                    matches!(
                        repeated.as_ref(),
                        Err(PeerError::Store(StoreError::StaleEpoch))
                    ),
                    "{repeated:?}"
                );
                assert_collapsed(
                    &first,
                    &attempt_footprint(storage, &run, &task).await,
                    "repeated peer close after the local outcome",
                );
                let (submitted, queries, acknowledged, kinds) = transcript();
                assert_eq!((submitted, acknowledged), (1, 0));
                assert_eq!(queries, 2);
                assert_eq!(kinds, ["published", "settlement-consumed", "ack-ok"]);

                // The local record, resubmitted after the refused peer closes, returns Committed
                // and every durable row stays as the first outcome made it. The owner events of
                // this resubmission are not asserted here (see the #818 residual).
                let replay = local_offer(local.clone()).await;
                assert_eq!(replay, Ok(Disposition::Committed));
                assert_collapsed(
                    &first,
                    &attempt_footprint(storage, &run, &task).await,
                    "local replay after the refused peer close",
                );
            }
        }
        // Both orders: the one request key still names the one original run and sends nothing.
        assert_eq!(
            owner.outbound.dispatch(remote).await.unwrap(),
            Dispatched::Replay(Some(run.clone()))
        );
        assert_eq!(transport.submitted.lock().unwrap().len(), 1);
        assert_eq!(
            transport.cancellations.lock().unwrap().len(),
            0,
            "no cancellation reached the peer"
        );
        let after = attempt_footprint(storage, &run, &task).await;
        assert_eq!(
            after.run.as_ref().map(|row| row.revision),
            Some(before_revision.next().unwrap()),
            "exactly one terminal revision for the identical attempt"
        );
        eprintln!(
            "same-attempt {order:?} {offer:?}: one terminal revision for {run}; second route left no durable effect, peer acknowledgements {}",
            transport.acknowledgements.lock().unwrap().len()
        );
    }
}

type ChildFootprint = (Record, Record);

// The controller owns these labels. The current check is set before the
// existing wait or assertion, so a failure retains the previous observation.
type X5Stage = std::cell::Cell<(&'static str, &'static str)>;

const X5_INJECTED_ACK: usize = 1;
const X5_INNER_ACK: usize = 2;
const X5_INNER_SELECT: usize = 4;

tokio::task_local! {
    // Scoped to one exact selection's acknowledgement, including any awaits
    // inside BoundAck. Another worker's inner call cannot mark this attempt.
    static X5_INNER_ACK_ENTERED: std::cell::Cell<bool>;
}

struct X5AckSpool {
    inner: Arc<dyn FinishSpool>,
    failures: Arc<AtomicUsize>,
    injected_layer: bool,
}

#[async_trait::async_trait]
impl FinishSpool for X5AckSpool {
    async fn persist(&self, record: FinishRecord) -> spool_port::Result<()> {
        self.inner.persist(record).await
    }

    async fn select(&self) -> spool_port::Result<spool_port::Selection> {
        self.inner.select().await
    }

    async fn traverse(
        &self,
        cursor: &spool_port::FinishTraversal,
    ) -> spool_port::Result<spool_port::TraversalStep> {
        self.inner.traverse(cursor).await
    }

    async fn select_exact(
        &self,
        record: FinishRecord,
    ) -> spool_port::Result<Option<Arc<dyn spool_port::SelectedFinish>>> {
        let competitor = record.task == COMPETING_TASK;
        let result = self.inner.select_exact(record).await;
        if !competitor {
            return result;
        }
        if !self.injected_layer && result.is_err() {
            self.failures.fetch_or(X5_INNER_SELECT, Ordering::SeqCst);
        }
        result.map(|selected| {
            selected.map(|inner| {
                Arc::new(X5AckSelection {
                    inner,
                    failures: self.failures.clone(),
                    injected_layer: self.injected_layer,
                }) as Arc<dyn spool_port::SelectedFinish>
            })
        })
    }
}

struct X5AckSelection {
    inner: Arc<dyn spool_port::SelectedFinish>,
    failures: Arc<AtomicUsize>,
    injected_layer: bool,
}

#[async_trait::async_trait]
impl spool_port::SelectedFinish for X5AckSelection {
    fn record(&self) -> &spool_port::StoredFinish {
        self.inner.record()
    }

    async fn acknowledge(&self) -> spool_port::Result<()> {
        if self.injected_layer {
            X5_INNER_ACK_ENTERED
                .scope(std::cell::Cell::new(false), async {
                    let result = self.inner.acknowledge().await;
                    // BoundAck's only error before calling its selected inner
                    // acknowledgement is the fixture's injected refusal.
                    if result.is_err() && !X5_INNER_ACK_ENTERED.with(std::cell::Cell::get) {
                        self.failures.fetch_or(X5_INJECTED_ACK, Ordering::SeqCst);
                    }
                    result
                })
                .await
        } else {
            let _ = X5_INNER_ACK_ENTERED.try_with(|entered| entered.set(true));
            let result = self.inner.acknowledge().await;
            if result.is_err() {
                self.failures.fetch_or(X5_INNER_ACK, Ordering::SeqCst);
            }
            result
        }
    }
}

struct JoinedChildFinish {
    ack: disposal::BoundAck,
    ack_failures: Arc<AtomicUsize>,
    held_return: Option<disposal::BoundReturn>,
    cut: Arc<E7Gate>,
    events: Arc<std::sync::Mutex<Vec<super::super::finish::owner::FinishEvent>>>,
    selected: Arc<
        std::sync::OnceLock<(
            Lease,
            ChildFootprint,
            crate::container::assembly::CommitControl,
        )>,
    >,
}

impl JoinedChildFinish {
    fn install(fixture: &BoundFixture, held_return: Option<disposal::BoundReturn>) -> Self {
        use super::super::finish::owner::FinishEvent;
        fixture.init_git();
        let ack = disposal::BoundAck::install(&fixture.probe, held_return);
        let ack_failures = Arc::new(AtomicUsize::new(0));
        let cut = Arc::new(E7Gate {
            evidence_refusals: 0,
            native_child_finish: true,
            ..E7Gate::new()
        });
        let selected = Arc::new(std::sync::OnceLock::<(
            Lease,
            ChildFootprint,
            crate::container::assembly::CommitControl,
        )>::new());
        let events = Arc::new(std::sync::Mutex::new(Vec::new()));
        let mut install = fixture.probe.install.lock().unwrap();
        let wrap_ack = install.take().unwrap();
        *install = Some(Box::new({
            let cut = cut.clone();
            let failures = ack_failures.clone();
            move |deps, spool| {
                deps.storage = Arc::new(E7Storage {
                    inner: deps.storage.clone(),
                    gate: cut.clone(),
                });
                deps.workspace = Arc::new(E7Workspace {
                    inner: deps.workspace.clone(),
                    gate: cut,
                });
                let inner = Arc::new(X5AckSpool {
                    inner: spool,
                    failures: failures.clone(),
                    injected_layer: false,
                });
                let outer = wrap_ack(deps, inner);
                Arc::new(X5AckSpool {
                    inner: outer,
                    failures,
                    injected_layer: true,
                })
            }
        }));
        *fixture.probe.observe.lock().unwrap() = Some(Box::new({
            let cut = cut.clone();
            let selected = selected.clone();
            let events = events.clone();
            move |runtime| {
                *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new(move |event| {
                    if let FinishEvent::Published(record) = &event {
                        if record.task != ORIGINAL_TASK {
                            return;
                        }
                        let (lease, (run, task), writer) =
                            selected.get().expect("selected original");
                        assert_eq!(
                            (&record.run, &record.agent, &record.lineage, record.epoch),
                            (&lease.run, &lease.agent, &lease.lineage, lease.epoch)
                        );
                        if let Some(first) = cut.selection.get() {
                            assert_eq!(
                                &first.record, record,
                                "repeated X5 publication changed identity"
                            );
                        } else {
                            assert!(
                                cut.selection
                                    .set(E7Finish {
                                        record: record.clone(),
                                        lease: lease.clone(),
                                        run: run.clone(),
                                        task: task.clone(),
                                        authority: Some(writer.clone()),
                                    })
                                    .is_ok()
                            );
                        }
                    }
                    events.lock().unwrap().push(event);
                }));
            }
        }));
        Self {
            ack,
            ack_failures,
            held_return,
            cut,
            events,
            selected,
        }
    }

    fn diagnose(
        &self,
        (last, stalled): (&str, &str),
        observation: &str,
        competitor: Option<&(OriginalProof, Arc<Control>)>,
    ) {
        let exit = competitor.map(|(proof, _)| proof.state());
        let cancelled = competitor.is_some_and(|(proof, control)| {
            control
                .seams
                .renewal
                .snapshot()
                .reaps
                .iter()
                .any(|reap| &reap.child == proof.identity() && reap.cancelled)
        });
        let (status, signal) = match exit {
            Some(Proof::Reaped(outcome)) => (outcome.code, outcome.signal),
            _ => (None, None),
        };
        let exit = if status.is_some() || signal.is_some() {
            "observed"
        } else {
            "unknown"
        };
        let cancellation = if cancelled { "witnessed" } else { "unknown" };
        let failures = self.ack_failures.load(Ordering::SeqCst);
        eprintln!(
            "X5 {observation}: last={last}; stalled={stalled}; competitor exit={exit} status={status:?} signal={signal:?} cancellation={cancellation}; competitor exact spool failures observed: injected ack={}, inner ack={}, inner select={}",
            failures & X5_INJECTED_ACK != 0,
            failures & X5_INNER_ACK != 0,
            failures & X5_INNER_SELECT != 0,
        );
    }

    fn select(
        &self,
        lease: &Lease,
        before: &ChildFootprint,
        writer: &crate::container::assembly::CommitControl,
    ) {
        // Checked completion saves the changed-file proof before publishing
        // the finish. Predict that exact update from the fixture's one file.
        let (mut run, mut task) = before.clone();
        let Entity::Task(row) = &mut task.entity else {
            unreachable!()
        };
        row.proof.as_mut().unwrap().files_changed = vec!["original-output".into()];
        let branch = row.proof.as_ref().unwrap().branch.clone().unwrap();
        task.revision = task.revision.next().unwrap();
        // The merge warning is on the run from before Git until the finish.
        let Entity::Run(row) = &mut run.entity else {
            unreachable!()
        };
        row.error = Some(super::super::completion::merge_warning(&branch));
        run.revision = run.revision.next().unwrap();
        assert!(
            self.selected
                .set((lease.clone(), (run, task), writer.clone()))
                .is_ok()
        );
    }

    async fn await_retirement(
        &self,
        original: super::super::assembly::Job,
        retirement: impl std::future::Future<Output = ()>,
        run: &str,
    ) -> super::super::assembly::Completion {
        use super::super::finish::owner::FinishEvent;

        let result = original.wait();
        tokio::pin!(result, retirement);
        let answer = tokio::select! {
            answer = &mut result => {
                let deliveries = self.events.lock().unwrap().iter().filter(|event| {
                    matches!(event, FinishEvent::SettlementConsumed(body) if body.run == run)
                }).count();
                assert_eq!(
                    deliveries, 1,
                    "X5 definitive original returned without exactly one B7: {answer:?}"
                );
                assert!(
                    answer.as_ref().is_ok_and(|status| !status.failed() && !status.blocked()),
                    "X5 committed original returned without the B11 retry continuation: {answer:?}"
                );
                retirement.await;
                answer
            }
            () = &mut retirement => result.await,
        };
        answer.unwrap()
    }

    fn unblock(&self) {
        self.cut.evidence_release.add_permits(2);
        self.cut.cleanup_release.add_permits(2);
        self.ack.release();
        self.ack.release_return();
    }

    #[allow(
        clippy::too_many_arguments,
        reason = "the original and competitor capabilities are read independently"
    )]
    async fn complete(
        &self,
        owner: &crate::container::assembly::Inactive,
        fixture: &BoundFixture,
        original: &Lease,
        proof: &OriginalProof,
        competitor: &Lease,
        competing_proof: &OriginalProof,
        competing_before: &ChildFootprint,
        stage: &X5Stage,
    ) {
        use super::super::finish::owner::FinishEvent;
        tokio::time::timeout(
            std::time::Duration::from_secs(90),
            self.cut.evidence_entered.notified(),
        )
        .await
        .expect("X5 original proof consumption did not reach finish readback");
        stage.set((
            "original finish readback entered",
            "readback custody and competitor liveness",
        ));
        assert_eq!(self.cut.executes.load(Ordering::SeqCst), 1);
        assert_eq!(self.cut.evidence.load(Ordering::SeqCst), 1);
        assert_eq!(self.cut.cleanup_calls.load(Ordering::SeqCst), 0);
        assert_eq!(
            proof.state(),
            Proof::Reaped(orch_core::process::ExitOutcome {
                code: Some(0),
                signal: None
            })
        );
        assert_eq!(competing_proof.state(), Proof::Pending);
        assert_eq!(
            &running_footprint(owner.storage.as_ref(), competitor, competing_proof).await,
            competing_before
        );
        let record = &self.cut.selection.get().unwrap().record;
        assert!(matches!(self.events.lock().unwrap().as_slice(),
            [FinishEvent::Published(body)] if body == record));
        let view = owner.storage.read(caller()).await.unwrap();
        let terminal = view
            .get(EntityKind::Run, &original.run)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(terminal.entity, Entity::Run(run) if run.status == RunStatus::Succeeded));
        assert!(view.read_lease(&original.task).await.unwrap().is_none());
        let workspace = match &self.selected.get().unwrap().1.0.entity {
            Entity::Run(row) => std::path::PathBuf::from(&row.workspace_path),
            _ => unreachable!(),
        };
        drop(view);
        assert!(workspace.is_dir());
        self.cut.evidence_release.add_permits(1);
        if self.held_return != Some(disposal::BoundReturn::Ordinary) {
            stage.set((
                "original finish readback verified",
                "first injected ack refusal",
            ));
            self.ack.first().await;
            assert_eq!(self.cut.cleanup_calls.load(Ordering::SeqCst), 0);
            self.ack.release();
            stage.set(("first injected ack entered", "ack retry refusal"));
            self.ack.retry_refused().await;
        }
        let exact_file = fixture
            .root
            .path()
            .join("data/spool/finish")
            .join(finish_file_name(&record.project, &record.run));
        if let Some(held_return) = self.held_return {
            let last = if held_return == disposal::BoundReturn::Ordinary {
                "original finish readback verified"
            } else {
                "ack retry refusal observed"
            };
            stage.set((last, "selected coordinator or ack retry return gate"));
            tokio::select! {
                biased;
                () = self.cut.cleanup_entered.notified() => {
                    panic!("X5 B8 began before the actual selected return");
                }
                () = self.ack.return_held() => {}
            }
            stage.set((
                "selected return held",
                "held-return custody and competitor liveness",
            ));
            let pending = self.events.lock().unwrap().clone();
            assert!(
                matches!(&pending[..2], [
                FinishEvent::Published(published), FinishEvent::SettlementConsumed(delivered),
            ] if published == record && delivered == record),
                "X5 B7 delivered an altered record before the selected return"
            );
            assert!(
                !pending.iter().any(|event| match event {
                    FinishEvent::CoordinatorReturn(_, _) =>
                        held_return == disposal::BoundReturn::Ordinary,
                    FinishEvent::AckRetryReturned(_, _) =>
                        held_return == disposal::BoundReturn::AckRetry,
                    _ => false,
                }),
                "X5 selected return was already observed at its gate"
            );
            assert_eq!(
                self.cut.cleanup_calls.load(Ordering::SeqCst),
                0,
                "X5 B8 began before the actual selected return"
            );
            assert!(!exact_file.exists());
            assert!(workspace.is_dir());
            let held = owner.storage.read(caller()).await.unwrap();
            let intents = held.read_pending_intents(0, 16).await.unwrap();
            let matching: Vec<_> = intents.iter().filter(|intent| matches!(&intent.payload,
                orch_core::store::intents::IntentPayload::WorkspaceRemove { task } if task == &original.task
            )).collect();
            assert_eq!(matching.len(), 1);
            assert!(matching[0].done_at.is_none());
            assert_eq!(competing_proof.state(), Proof::Pending);
            assert_eq!(
                &running_footprint(owner.storage.as_ref(), competitor, competing_proof).await,
                competing_before
            );
            eprintln!(
                "X5 physical B11 removal precedes the held return with the exact open intent {} and no B8",
                matching[0].id
            );
            drop(held);
            self.ack.release_return();
        }
        let last = if self.held_return.is_some() {
            "selected return released"
        } else {
            "ack retry refusal observed"
        };
        stage.set((last, "workspace removal entry"));
        self.cut.cleanup_entered.notified().await;
        stage.set((
            "workspace removal entered",
            "ack and cleanup intent verification",
        ));
        let before_remove = self.events.lock().unwrap().clone();
        let view = owner.storage.read(caller()).await.unwrap();
        let id = match before_remove.as_slice() {
            [
                FinishEvent::Published(published),
                FinishEvent::SettlementConsumed(delivered),
                FinishEvent::Ack(acked, Ok(())),
                FinishEvent::CoordinatorReturn(returned, Ok(Disposition::Committed)),
            ] => {
                assert!(self.held_return == Some(disposal::BoundReturn::Ordinary));
                assert!(
                    [published, delivered, acked]
                        .into_iter()
                        .all(|body| body == record),
                    "X5 B7/B11 changed the original persisted payload"
                );
                check_x5_submitted_return(returned, record);
                let intents = view.read_pending_intents(0, 16).await.unwrap();
                let [intent] = intents.as_slice() else {
                    panic!("expected one exact cleanup intent: {intents:?}")
                };
                intent.id
            }
            [
                FinishEvent::Published(published),
                FinishEvent::SettlementConsumed(delivered),
                FinishEvent::Ack(first_failure, Err(FinishFailure::Spool(_))),
                FinishEvent::CoordinatorReturn(initial_return, Err(FinishFailure::Spool(_))),
                FinishEvent::AckRetry(first_retry, first),
                FinishEvent::Ack(second_failure, Err(FinishFailure::Spool(_))),
                FinishEvent::AckRetry(second_retry, second),
                FinishEvent::Ack(acked, Ok(())),
                FinishEvent::AckRetryReturned(returned, id),
            ] => {
                assert!(self.held_return != Some(disposal::BoundReturn::Ordinary));
                assert_eq!(
                    (first, second),
                    (id, id),
                    "X5 ack-retry returned the wrong intent identity"
                );
                check_x5_submitted_return(initial_return, record);
                assert!(
                    [
                        published,
                        delivered,
                        first_failure,
                        first_retry,
                        second_failure,
                        second_retry,
                        acked,
                        returned
                    ]
                    .into_iter()
                    .all(|body| body == record),
                    "X5 B7/B11 or ack-retry return changed the original payload"
                );
                *id
            }
            _ => panic!("X5 exact B7, B11 and acknowledgement return before B8: {before_remove:?}"),
        };
        let events = view.read_events(&original.run, 0, 100).await.unwrap();
        assert_eq!(
            record.last_event_number,
            events.last().map(|event| event.seq)
        );
        assert!(record.event_gaps.is_empty());
        let intent = view.read_intent(id).await.unwrap().unwrap();
        assert!(intent.done_at.is_none());
        assert!(workspace.is_dir());
        assert_eq!(competing_proof.state(), Proof::Pending);
        drop(view);

        assert!(
            !exact_file.try_exists().unwrap(),
            "X5 B8 started while the acknowledgement still owned the exact spool file"
        );
        self.ack.verify(&original.run);

        self.cut.cleanup_release.add_permits(1);
        stage.set((
            "ack verified and removal released",
            "retirement and competitor liveness",
        ));
        // A B7 receiver can finish before a retained acknowledgement and
        // disposal return. Wait on the real forget event and then read storage.
        loop {
            if self.events.lock().unwrap().iter().any(|event| matches!(event, FinishEvent::Forgot(run, intent) if run == &original.run && *intent == id)) {
                break;
            }
            tokio::task::yield_now().await;
        }
        let view = owner.storage.read(caller()).await.unwrap();
        assert!(
            view.read_intent(id)
                .await
                .unwrap()
                .unwrap()
                .done_at
                .is_some()
        );
        assert_eq!(view.read_totals().await.unwrap().runs, 1);
        assert!(!workspace.exists());
        assert_eq!(competing_proof.state(), Proof::Pending);
        assert_eq!(self.events.lock().unwrap().len(), before_remove.len() + 1);
        assert!(fixture.root.path().join("original.exiting").is_file());
        stage.set(("retirement verified", "original job return"));
        eprintln!(
            "X5 original {:?}: definitive exit before B6, one physical finish, ordered B11 retry and checked retirement with competitor {:?} live",
            proof.identity(),
            competing_proof.identity()
        );
    }
}

fn check_x5_submitted_return(submitted: &FinishRecord, persisted: &FinishRecord) {
    // CoordinatorReturn carries the submitted body. The collector adds its
    // watermark before the Owner publishes the durable finish.
    let mut expected = persisted.clone();
    expected.last_event_number = submitted.last_event_number;
    assert_eq!(
        submitted, &expected,
        "X5 coordinator return changed the submitted payload"
    );
}

async fn prepare_joined_child_worktree(storage: &dyn Storage) {
    storage.transaction(caller(), Lane::Entities, |unit| {
        let row = unit.get(EntityKind::Task, ORIGINAL_TASK)?.unwrap();
        let Entity::Task(mut task) = row.entity else { unreachable!() };
        task.workspace_mode = Some(orch_domain::WorkspaceMode::Worktree);
        unit.update(Entity::Task(task), row.revision)?;
        let agent = child_request(ORIGINAL_TASK).agent;
        let row = unit.get(EntityKind::Agent, &agent)?.unwrap();
        let Entity::Agent(mut agent) = row.entity else { unreachable!() };
        agent.config.approval_policy = Some(ApprovalPolicy::Auto);
        let command = agent.config.command.take().unwrap();
        agent.config.command = Some(format!(
            "printf original > original-output\n/usr/bin/git add original-output\n/usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m original >/dev/null || exit 71\n{command}"
        ));
        unit.update(Entity::Agent(agent), row.revision)?;
        unit.create(Entity::Config(orch_core::store::ConfigEntry {
            key: "preapproval".into(), value: "true".into()
        }))?;
        Ok(())
    }).await.unwrap();
}

#[cfg(test)]
mod file_native {
    use super::{BlobHash, Lane, StorageExt, caller};
    use orch_core::store::intents::Intent;
    use orch_core::store::request_keys::{KeyCheck, RequestScope};
    use orch_infra::storage::v2::{DiskRestart, FileStorage};
    use serde::Deserialize;
    use std::collections::BTreeSet;
    use std::os::unix::fs::MetadataExt;
    use std::path::Path;
    use tokio::io::AsyncReadExt;

    const START_OP: &str = "run.start";

    #[derive(Debug, PartialEq, Eq)]
    struct Document {
        sha256: BlobHash,
        inode: u64,
        parsed: serde_json::Value,
    }

    // Use one opened file for the bytes and inode so the witness describes
    // the same publication even if a later write replaces the pathname.
    async fn document(root: &Path) -> Option<Document> {
        let path = root.join("p-70/state.json");
        let mut file = match tokio::fs::File::open(&path).await {
            Ok(file) => file,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => return None,
            Err(error) => panic!("open file reference document {}: {error}", path.display()),
        };
        let inode = file.metadata().await.unwrap().ino();
        let mut bytes = Vec::new();
        file.read_to_end(&mut bytes).await.unwrap();
        Some(Document {
            sha256: BlobHash::of(&bytes),
            inode,
            parsed: serde_json::from_slice(&bytes).unwrap(),
        })
    }

    #[derive(Debug, Deserialize, PartialEq, Eq)]
    struct KeyRow {
        identity: String,
        run: String,
        epoch: u64,
        key: String,
        op: String,
        req_sha256: String,
        result: Option<String>,
    }

    struct ExpectedKey {
        scope: RequestScope,
        sha256: String,
        changed_sha256: String,
        result: String,
        now_ms: i64,
    }

    impl ExpectedKey {
        fn row(&self) -> KeyRow {
            KeyRow {
                identity: self.scope.identity().into(),
                run: self.scope.run().into(),
                epoch: self.scope.epoch(),
                key: self.scope.key().into(),
                op: START_OP.into(),
                req_sha256: self.sha256.clone(),
                result: Some(self.result.clone()),
            }
        }
    }

    // Check the complete raw key set before probing known scopes. A typed
    // lookup cannot detect a row under an unexpected scope.
    async fn assert_exact_keys(root: &Path, before: &Document, expected: &[ExpectedKey]) {
        let rows = before
            .parsed
            .pointer("/request_keys/rows")
            .expect("the document must contain the request-key rows");
        let actual: Vec<KeyRow> = serde_json::from_value(rows.clone()).unwrap();
        let expected_rows: Vec<_> = expected.iter().map(ExpectedKey::row).collect();
        assert_eq!(
            actual, expected_rows,
            "exact durable request-key projection"
        );
        for key in expected {
            for (hash, expected) in [
                (&key.sha256, KeyCheck::Replay(key.result.clone())),
                (&key.changed_sha256, KeyCheck::Mismatch),
            ] {
                let scope = key.scope.clone();
                let hash = hash.clone();
                let now_ms = key.now_ms;
                let actual = FileStorage::new(root)
                    .transaction(caller(), Lane::Entities, move |unit| {
                        unit.check_request_key(&scope, START_OP, &hash, now_ms)
                    })
                    .await
                    .unwrap();
                assert_eq!(actual, expected);
            }
        }
        assert_eq!(document(root).await.as_ref(), Some(before));
    }

    fn assert_restart_append(
        before: &DiskRestart,
        after: &DiskRestart,
        before_doc: &Document,
        after_doc: &Document,
        lineage: &str,
    ) {
        let prior = before.head.expect("the first session was published");
        assert_eq!(after.head, Some(prior + 1));
        assert_eq!(before.head, Some(1));
        let (new, history) = after
            .history
            .split_last()
            .expect("the second session exists");
        assert_eq!(history, before.history.as_slice());
        assert_eq!(new.sequence, prior + 1);
        assert_eq!(new.previous, Some(prior));
        assert_eq!(new.lineage, lineage);
        for session in &after.history {
            assert_eq!(session.identity.len(), 32);
            assert!(
                session
                    .identity
                    .bytes()
                    .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
            );
        }
        assert!(!history.iter().any(|prior| prior.identity == new.identity));
        assert_eq!(after.bindings, before.bindings);

        let mut before_fields = before_doc.parsed.as_object().unwrap().clone();
        let mut after_fields = after_doc.parsed.as_object().unwrap().clone();
        assert_eq!(
            before_fields.remove("restart").unwrap(),
            serde_json::to_value(before).unwrap()
        );
        assert_eq!(
            after_fields.remove("restart").unwrap(),
            serde_json::to_value(after).unwrap()
        );
        assert_eq!(
            before_fields, after_fields,
            "restart changed the project outside its session state"
        );
    }

    use super::*;
    use crate::container::assembly::{
        ElapsedSeam, FileInactive, Inactive, TestSeam, build_file_native, build_with_seam,
    };
    use crate::container::held_launch::HoldGate;
    use crate::orchestrator::lifecycle_v2::assembly::{Lifecycle, Request, typed};
    use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use std::path::PathBuf;

    #[derive(Clone, Copy, Debug)]
    pub(super) enum Store {
        File,
        #[allow(dead_code, reason = "the signed N-WS1 fixture selects this branch")]
        Sqlite,
    }

    pub(super) struct NativeFixture {
        root: tempfile::TempDir,
        holder: Holder,
    }

    impl NativeFixture {
        fn holder() -> Holder {
            Holder {
                kind: LockKind::Daemon,
                pid: std::process::id(),
                started_at: "fixture".into(),
                binary_version: "test".into(),
                executable: "/synthetic".into(),
            }
        }

        pub(super) fn root_path(&self) -> &Path {
            self.root.path()
        }

        /// Custody of a fixture another process built.
        pub(super) fn acquire_at(root: &Path) -> Arc<DataDir> {
            Arc::new(
                DataDir::acquire(&root.join("data"), &Self::holder())
                    .expect("exclusive fixture DataDir custody"),
            )
        }

        pub(super) fn new() -> Self {
            use std::os::unix::fs::PermissionsExt;
            let mut root = tempfile::Builder::new()
                .permissions(std::fs::Permissions::from_mode(0o700))
                .tempdir()
                .unwrap();
            if std::env::var_os("L4_KEEP_FIXTURE").is_some() {
                root.disable_cleanup(true);
                eprintln!("L4 control fixture {}", root.path().display());
            }
            let path = root.path();
            std::fs::create_dir(path.join(".orchestry")).unwrap();
            std::fs::write(
                path.join(".orchestry/config.yml"),
                "scheduling:\n  max_concurrent_agents: 2\n",
            )
            .unwrap();
            std::fs::write(path.join("bash"), b"#!/bin/sh\nexec /bin/sh -c \"$2\"\n").unwrap();
            std::fs::set_permissions(path.join("bash"), std::fs::Permissions::from_mode(0o700))
                .unwrap();
            crate::container::held_image::place(&path.join("held-image"));
            for args in [
                &["init", "-b", "main"][..],
                // The preapproved cases merge in this repository with the
                // workspace tool's cleared environment, so the identity must
                // live in the repository, not on the host.
                &["config", "--local", "user.name", "Synthetic"][..],
                &[
                    "config",
                    "--local",
                    "user.email",
                    "synthetic@example.invalid",
                ][..],
                &[
                    "-c",
                    "user.name=Synthetic",
                    "-c",
                    "user.email=synthetic@example.invalid",
                    "commit",
                    "--allow-empty",
                    "-m",
                    "base",
                ][..],
            ] {
                let result = std::process::Command::new("/usr/bin/git")
                    .args(args)
                    .current_dir(path)
                    .env_clear()
                    .env("HOME", path)
                    .env("PATH", "/usr/bin:/bin")
                    .env("GIT_CONFIG_NOSYSTEM", "1")
                    .env("LANG", "C.UTF-8")
                    .env("LC_ALL", "C.UTF-8")
                    .output()
                    .unwrap();
                assert!(
                    result.status.success(),
                    "{}",
                    String::from_utf8_lossy(&result.stderr)
                );
            }
            Self {
                root,
                holder: Self::holder(),
            }
        }

        pub(super) fn data(&self) -> PathBuf {
            self.root.path().join("data")
        }

        pub(super) fn file_root(&self) -> PathBuf {
            self.data().join("file-native")
        }

        pub(super) fn acquire(&self) -> Arc<DataDir> {
            Arc::new(
                DataDir::acquire(&self.data(), &self.holder)
                    .expect("exclusive fixture DataDir custody"),
            )
        }

        pub(super) async fn build(
            &self,
            store: Store,
            data: Arc<DataDir>,
            probe: Arc<BoundProbe>,
            gate: Option<Arc<HoldGate>>,
        ) -> Built {
            Self::build_at(self.root.path(), store, data, probe, gate).await
        }

        pub(super) async fn build_at(
            root: &Path,
            store: Store,
            data: Arc<DataDir>,
            probe: Arc<BoundProbe>,
            gate: Option<Arc<HoldGate>>,
        ) -> Built {
            let environment = orch_infra::process::EnvSnapshot {
                base: vec![
                    ("HOME".into(), root.as_os_str().into()),
                    (
                        "PATH".into(),
                        std::env::join_paths([root, Path::new("/usr/bin")]).unwrap(),
                    ),
                    ("GIT_CONFIG_NOSYSTEM".into(), "1".into()),
                    ("LANG".into(), "C.UTF-8".into()),
                    ("LC_ALL".into(), "C.UTF-8".into()),
                ],
                forced: vec![],
            };
            let seams = crate::container::EngineSeams {
                clock: Arc::new(FixedClock::new()),
                ids: Arc::new(SeqIdGenerator::new()),
                global_config_path: Some(root.join("global.yml")),
                claude_prompt_directory: Some(root.join("claude-prompts")),
            };
            let image = root.join("held-image");
            BOUND_TEST
                .scope(probe, async {
                    match store {
                        Store::File => Built::File(
                            build_file_native(
                                root.into(),
                                data,
                                caller(),
                                image,
                                environment,
                                seams,
                                ElapsedSeam::default(),
                                gate,
                            )
                            .await
                            .unwrap(),
                        ),
                        Store::Sqlite => Built::Sqlite(Box::new(
                            build_with_seam(
                                root.into(),
                                data,
                                caller(),
                                image,
                                environment,
                                seams,
                                ElapsedSeam::default(),
                                TestSeam { gate, faults: None },
                            )
                            .await
                            .unwrap(),
                        )),
                    }
                })
                .await
        }

        async fn start(
            &self,
            store: Store,
            data: Arc<DataDir>,
            probe: Arc<BoundProbe>,
            gate: Option<Arc<HoldGate>>,
        ) -> FileInactive {
            let pre = document(&self.file_root()).await.map(|doc| doc.sha256);
            let database = data.database_path();
            let built = self.build(store, data, probe, gate).await;
            assert!(
                !database.exists(),
                "unexpected SQLite database in file-native fixture"
            );
            let post = document(&self.file_root()).await;
            assert!(
                post.as_ref()
                    .is_some_and(|doc| Some(&doc.sha256) != pre.as_ref()),
                "build_file_native did not publish its restart session to the expected root"
            );
            let post = post.unwrap();
            assert_eq!(
                post.parsed
                    .pointer("/restart/head")
                    .and_then(serde_json::Value::as_i64),
                Some(1)
            );
            built.file()
        }
    }

    pub(super) enum Built {
        File(FileInactive),
        Sqlite(Box<Inactive>),
    }

    /// A fixture's store opened with no runtime over it.
    pub(super) struct Cold {
        storage: Arc<dyn Storage>,
        sqlite: Option<SqliteStorage>,
        file_root: PathBuf,
    }

    impl Cold {
        /// The head restart session as stored. A cold File store has no session
        /// of its own and refuses the transaction read, so it is read back.
        pub(super) async fn session(&self) -> orch_core::store::leases::restart::RestartSession {
            if self.sqlite.is_some() {
                return super::x6_stored_session(self.storage()).await;
            }
            let restart = FileStorage::new(&self.file_root)
                .restart_readback(caller())
                .await
                .unwrap();
            let last = restart.history.last().unwrap();
            assert_eq!(restart.head, Some(last.sequence));
            last.session()
        }

        pub(super) fn storage(&self) -> &dyn Storage {
            self.storage.as_ref()
        }

        pub(super) async fn close(self) {
            if let Some(sqlite) = self.sqlite {
                sqlite.close().await.unwrap();
            }
        }
    }

    pub(super) async fn cold_storage(store: Store, data: &Arc<DataDir>, file_root: &Path) -> Cold {
        match store {
            Store::File => Cold {
                storage: Arc::new(FileStorage::new(file_root)),
                sqlite: None,
                file_root: file_root.into(),
            },
            Store::Sqlite => {
                let sqlite = SqliteStorage::open(data.clone(), StorageOptions::default()).unwrap();
                Cold {
                    storage: Arc::new(sqlite.clone()),
                    sqlite: Some(sqlite),
                    file_root: file_root.into(),
                }
            }
        }
    }

    impl Built {
        pub(super) fn lifecycle(&self) -> &Lifecycle {
            match self {
                Self::File(file) => &file.lifecycle,
                Self::Sqlite(sqlite) => &sqlite.lifecycle,
            }
        }

        pub(super) async fn close(self) {
            match self {
                Self::File(file) => file.shutdown().await.unwrap(),
                Self::Sqlite(sqlite) => {
                    sqlite.lifecycle.shutdown().await;
                    let storage = sqlite.storage.clone();
                    drop(sqlite);
                    storage.close().await.unwrap();
                }
            }
        }

        fn file(self) -> FileInactive {
            match self {
                Self::File(file) => file,
                Self::Sqlite(sqlite) => {
                    drop(sqlite);
                    unreachable!("the wrong-store guard comes before file extraction")
                }
            }
        }
    }

    struct Snapshot {
        view: Box<dyn ReadSnapshot>,
        restart: DiskRestart,
        raw: Document,
        spool: BTreeMap<String, (usize, BlobHash)>,
        file_blobs: BTreeMap<PathBuf, BlobHash>,
        data_blobs: BTreeMap<PathBuf, BlobHash>,
        referenced: BTreeSet<String>,
    }

    async fn blob_inventory(root: &Path) -> BTreeMap<PathBuf, BlobHash> {
        let mut pending = vec![root.to_owned()];
        let mut files = BTreeMap::new();
        while let Some(path) = pending.pop() {
            let mut dir = match tokio::fs::read_dir(&path).await {
                Ok(dir) => dir,
                Err(error) if path == root && error.kind() == std::io::ErrorKind::NotFound => {
                    continue;
                }
                Err(error) => panic!("read blob directory {}: {error}", path.display()),
            };
            while let Some(entry) = dir.next_entry().await.unwrap() {
                let path = entry.path();
                let kind = entry.file_type().await.unwrap();
                if kind.is_dir() {
                    pending.push(path);
                } else {
                    assert!(kind.is_file());
                    let hash = BlobHash::of(&tokio::fs::read(&path).await.unwrap());
                    files.insert(path.strip_prefix(root).unwrap().to_owned(), hash);
                }
            }
        }
        files
    }

    fn document_references(raw: &Document) -> BTreeSet<String> {
        // File-backed text records carry the object references beside the
        // rendered row. Retry text stores chunk references separately.
        fn hashes(value: &serde_json::Value, references: &mut BTreeSet<String>) {
            match value {
                serde_json::Value::Object(fields) => {
                    if let Some(chunks) = fields.get("chunks").and_then(serde_json::Value::as_array)
                    {
                        references
                            .extend(chunks.iter().map(|hash| hash.as_str().unwrap().to_owned()));
                    } else if let Some(sha256) =
                        fields.get("sha256").and_then(serde_json::Value::as_str)
                    {
                        references.insert(sha256.into());
                    }
                    for item in fields.values() {
                        hashes(item, references);
                    }
                }
                serde_json::Value::Array(items) => {
                    for item in items {
                        hashes(item, references);
                    }
                }
                _ => {}
            }
        }

        let mut references = BTreeSet::new();
        for record in raw.parsed["records"].as_array().unwrap() {
            hashes(&record["texts"], &mut references);
        }
        hashes(&raw.parsed["retries"], &mut references);
        references
    }

    async fn snapshot(fixture: &NativeFixture) -> Snapshot {
        let root = fixture.file_root();
        let fresh = FileStorage::new(&root);
        let view = fresh.read(caller()).await.unwrap();
        let restart = fresh.restart_readback(caller()).await.unwrap();
        let raw = document(&root).await.unwrap();
        assert_eq!(
            raw.parsed.get("restart"),
            Some(&serde_json::to_value(&restart).unwrap())
        );
        for suffix in ["", "-wal", "-shm"] {
            assert!(!fixture.data().join(format!("orch.db{suffix}")).exists());
        }
        let mut spool = BTreeMap::new();
        let mut entries = tokio::fs::read_dir(fixture.data().join("spool/finish"))
            .await
            .unwrap();
        while let Some(entry) = entries.next_entry().await.unwrap() {
            let bytes = tokio::fs::read(entry.path()).await.unwrap();
            let prior = spool.insert(
                entry.file_name().into_string().unwrap(),
                (bytes.len(), BlobHash::of(&bytes)),
            );
            assert!(prior.is_none());
        }
        let file_blobs = blob_inventory(&root.join("p-70/blobs")).await;
        let data_blobs = blob_inventory(&fixture.data().join("blobs")).await;
        let referenced = document_references(&raw);
        for hash in &referenced {
            assert!(
                file_blobs
                    .values()
                    .any(|actual| actual.to_string() == *hash),
                "document refers to an absent checked file blob: {hash}"
            );
        }
        Snapshot {
            view,
            restart,
            raw,
            spool,
            file_blobs,
            data_blobs,
            referenced,
        }
    }

    fn copy_request(request: &Request) -> Request {
        Request {
            task: request.task.clone(),
            agent: request.agent.clone(),
            key: request.key.clone(),
            explicit: request.explicit,
        }
    }

    pub(super) async fn replay(
        lifecycle: &Lifecycle,
        probe: &BoundProbe,
        request: &Request,
        run: &str,
    ) {
        let dispatch = Dispatch {
            task: request.task.clone(),
            agent: request.agent.clone(),
            key: request.key.clone(),
            explicit: request.explicit,
        };
        let receipt = at_bound_runtime(lifecycle, probe, |rt, send| {
            Box::pin(async move {
                send.send(rt.dispatch(dispatch).await.unwrap().wait().await.unwrap())
                    .unwrap();
            })
        })
        .await;
        assert!(matches!(receipt.as_ref(), Ok(Outcome::Replay(Some(id))) if id == run));
        let mut changed = copy_request(request);
        changed.explicit = !changed.explicit;
        let Err(error) = lifecycle.dispatch(changed).await else {
            panic!("changed start body was admitted under the exact key");
        };
        assert_eq!(
            error.typed(),
            typed::Failure::Start(typed::Start::RequestKeyConflict)
        );
    }

    async fn restart(
        fixture: &NativeFixture,
        owner: FileInactive,
        keys: &[ExpectedKey],
        requests: &[Request],
        tasks: &[(&str, &str, &Path, bool)],
    ) {
        use orch_core::store::intents::IntentPayload;

        eprintln!(
            "pre-shutdown file refs={}",
            Arc::strong_count(&owner.storage)
        );
        owner.shutdown().await.unwrap();
        let data = fixture.acquire();
        let before = snapshot(fixture).await;
        assert_exact_keys(&fixture.file_root(), &before.raw, keys).await;
        let probe = Arc::new(BoundProbe::default());
        let built = fixture
            .build(Store::File, data, probe.clone(), None)
            .await
            .file();
        let after = snapshot(fixture).await;
        let lineage = match tokio::fs::read_to_string(fixture.file_root().join("lineage")).await {
            Ok(lineage) => lineage,
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => "file-lineage-1".into(),
            Err(error) => panic!("fixture lineage: {error}"),
        };
        assert_restart_append(
            &before.restart,
            &after.restart,
            &before.raw,
            &after.raw,
            &lineage,
        );
        assert_ne!(before.raw.inode, after.raw.inode);
        assert_exact_keys(&fixture.file_root(), &after.raw, keys).await;
        assert!(before.view.read_leases().await.unwrap().is_empty());
        assert!(after.view.read_leases().await.unwrap().is_empty());
        assert_eq!(before.spool, after.spool);
        assert_eq!(before.file_blobs, after.file_blobs);
        assert_eq!(before.data_blobs, after.data_blobs);
        assert_eq!(before.referenced, after.referenced);
        assert!(after.spool.keys().all(|name| name == "unrelated.keep"));
        let runs: Vec<_> = tasks
            .iter()
            .map(|(run, _, _, _)| (*run).to_owned())
            .collect();
        let (remaining, tickets) = at_bound_runtime(&built.lifecycle, &probe, move |rt, send| {
            Box::pin(async move {
                let remaining = rt.continuations.restart_remaining.load(Ordering::Acquire);
                let mut tickets = Vec::new();
                for run in runs {
                    tickets.push(rt.finish.workspace_intent(&run).await);
                }
                send.send((remaining, tickets)).unwrap();
            })
        })
        .await;
        assert_eq!(remaining, 0);
        assert!(tickets.into_iter().all(|ticket| ticket.is_none()));
        let open = after.view.read_pending_intents(0, 64).await.unwrap();
        assert_eq!(open, before.view.read_pending_intents(0, 64).await.unwrap());
        let expected_open: Vec<_> = tasks
            .iter()
            .filter(|(_, task, _, _)| *task == "tsk_join_e2")
            .collect();
        assert_eq!(open.len(), expected_open.len());
        for (intent, (_, task, _, _)) in open.iter().zip(expected_open) {
            assert_eq!(
                intent.payload,
                IntentPayload::WorkspaceRemove {
                    task: (*task).into()
                }
            );
            assert_raw_intent(&after.raw, intent);
        }
        for (_, _, worktree, present) in tasks {
            assert_eq!(worktree.is_dir(), *present);
        }
        eprintln!(
            "restart history {}→{}; preserved {} keys and {} open intents",
            before.restart.head.unwrap(),
            after.restart.head.unwrap(),
            keys.len(),
            open.len()
        );
        for (request, key) in requests.iter().zip(keys) {
            let prior = snapshot(fixture).await;
            replay(&built.lifecycle, &probe, request, &key.result).await;
            assert_eq!(snapshot(fixture).await.raw, prior.raw);
        }
        built.shutdown().await.unwrap();
        let _reacquired = fixture.acquire();
    }

    struct PausePersist {
        inner: Arc<dyn FinishSpool>,
        published: std::sync::OnceLock<FinishRecord>,
        ready: tokio::sync::Notify,
        release: tokio::sync::Semaphore,
    }

    #[async_trait::async_trait]
    impl FinishSpool for PausePersist {
        async fn persist(&self, finish: FinishRecord) -> spool_port::Result<()> {
            self.inner.persist(finish.clone()).await?;
            assert!(
                self.published.set(finish).is_ok(),
                "duplicate B3 submission"
            );
            self.ready.notify_one();
            self.release.acquire().await.unwrap().forget();
            Ok(())
        }

        async fn select(&self) -> spool_port::Result<spool_port::Selection> {
            self.inner.select().await
        }

        async fn traverse(
            &self,
            cursor: &spool_port::FinishTraversal,
        ) -> spool_port::Result<spool_port::TraversalStep> {
            self.inner.traverse(cursor).await
        }

        async fn select_exact(
            &self,
            finish: FinishRecord,
        ) -> spool_port::Result<Option<Arc<dyn spool_port::SelectedFinish>>> {
            self.inner.select_exact(finish).await
        }
    }

    async fn c0(store_kind: Store, explicit: bool, preapproved: bool) {
        let fixture = NativeFixture::new();
        let data = fixture.acquire();
        let root = fixture.root.path();
        let store = FileStorage::new(fixture.file_root());
        store.transaction(caller(), Lane::Entities, move |unit| {
            let mut task = orch_core::test_support::make_task();
            task.id = ORIGINAL_TASK.into();
            task.status = TaskStatus::Todo;
            task.assignee = None;
            task.attempts = 0;
            task.workspace_mode = Some(orch_domain::WorkspaceMode::Worktree);
            unit.create(Entity::Task(Box::new(task)))?;
            let mut agent = orch_core::test_support::make_agent();
            agent.id = child_request(ORIGINAL_TASK).agent;
            agent.status = orch_domain::AgentStatus::Idle;
            agent.current_task = None;
            agent.adapter = "shell".into();
            agent.config.approval_policy = Some(ApprovalPolicy::Auto);
            agent.config.command = Some(r#"
printf body > child-output
/usr/bin/git add child-output
/usr/bin/git -c user.name=Synthetic -c user.email=synthetic@example.invalid commit -m child >/dev/null || exit 71
printf '%s\n' "$$" >> "$HOME/child.starts"
printf ready > "$HOME/child.ready"
for attempt in $(/usr/bin/seq 1 15000); do
    if [ -f "$HOME/child.exit" ]; then
        printf 'joined output\n'
        exit 0
    fi
    /bin/sleep 0.04
done
exit 72"#.into());
            unit.create(Entity::Agent(Box::new(agent)))?;
            unit.create(Entity::Config(orch_core::store::ConfigEntry {
                key: "preapproval".into(),
                value: preapproved.to_string(),
            }))?;
            Ok(())
        }).await.unwrap();
        let probe = Arc::new(BoundProbe::default());
        let (hold, mut spawned) = HoldGate::new();
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        *probe.observe.lock().unwrap() = Some(Box::new({
            let observed = observed.clone();
            move |rt| {
                *rt.finish.finish_observer.lock().unwrap() =
                    Some(Box::new(move |event| observed.lock().unwrap().push(event)));
            }
        }));
        let calls = Arc::new(AtomicUsize::new(0));
        let (spool_send, spool) = oneshot::channel();
        *probe.install.lock().unwrap() = Some(Box::new({
            let calls = calls.clone();
            let observed = observed.clone();
            move |deps, spool| {
                deps.workspace = Arc::new(FileWorkspace {
                    inner: deps.workspace.clone(),
                    cleanup: CleanupWatch::Finished {
                        calls,
                        events: observed,
                    },
                });
                let wrapper = Arc::new(PausePersist {
                    inner: spool,
                    published: Default::default(),
                    ready: Default::default(),
                    release: tokio::sync::Semaphore::new(0),
                });
                assert!(spool_send.send(wrapper.clone()).is_ok());
                wrapper
            }
        }));
        let child = observe_child(&probe, ORIGINAL_TASK);
        let owner = fixture
            .start(store_kind, data, probe.clone(), Some(hold))
            .await;
        let spool = spool.await.unwrap();
        let mut request = child_request(ORIGINAL_TASK);
        request.explicit = explicit;
        let digest = |explicit| {
            request_hash(&Dispatch {
                task: request.task.clone(),
                agent: request.agent.clone(),
                key: request.key.clone(),
                explicit,
            })
            .unwrap()
        };

        let before = snapshot(&fixture).await;
        assert!(before.view.read_leases().await.unwrap().is_empty());
        assert!(before.restart.bindings.is_empty());
        let job = owner
            .lifecycle
            .dispatch(copy_request(&request))
            .await
            .unwrap();
        let ack = spawned.recv().await.unwrap();
        let identity = ack.identity.clone();
        let prepared = snapshot(&fixture).await;
        let lease = prepared
            .view
            .read_lease(ORIGINAL_TASK)
            .await
            .unwrap()
            .unwrap();
        let row = prepared
            .view
            .get(EntityKind::Run, &lease.run)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(row.entity, Entity::Run(run) if run.status == RunStatus::Preparing));
        assert!(!prepared.restart.bindings.contains_key(ORIGINAL_TASK));
        assert!(!root.join("child.starts").exists());
        ack.proceed();
        let (bound_lease, proof) = child.proof.await.unwrap();
        assert_eq!(bound_lease, lease);
        assert_eq!(proof.unwrap().identity(), &identity);
        marker(root, "child.ready", b"ready").await;
        let running = snapshot(&fixture).await;
        let binding = running
            .restart
            .bindings
            .get(ORIGINAL_TASK)
            .unwrap()
            .binding();
        assert_eq!(binding.lease, lease);
        assert_eq!(binding.session, 1);
        assert_eq!(
            binding.evidence,
            orch_infra::clock::observe_local_process(identity.pid).unwrap()
        );
        let ExecutionIdentity::Local {
            boot_id,
            pid,
            start_ticks,
        } = &binding.evidence
        else {
            panic!("the native binding must identify the held original");
        };
        assert_eq!(*pid, identity.pid);
        assert_eq!(
            format!("linux:{boot_id}:{start_ticks}"),
            identity.start.as_str()
        );
        assert_eq!(
            std::fs::read_to_string(root.join("child.starts")).unwrap(),
            format!("{}\n", identity.pid)
        );
        let row = running
            .view
            .get(EntityKind::Run, &lease.run)
            .await
            .unwrap()
            .unwrap();
        let Entity::Run(run) = &row.entity else {
            unreachable!()
        };
        assert_eq!(run.status, RunStatus::Running);
        assert_eq!(run.pid, Some(identity.pid));
        assert_eq!(run.process_start.as_deref(), Some(identity.start.as_str()));
        let workspace = PathBuf::from(&run.workspace_path);
        assert!(workspace.is_dir());
        let key = ExpectedKey {
            scope: RequestScope::of(&caller(), &request.key).unwrap(),
            sha256: digest(explicit),
            changed_sha256: digest(!explicit),
            result: lease.run.clone(),
            now_ms: FixedClock::new().now_ms(),
        };
        if explicit && preapproved {
            assert_exact_keys(
                &fixture.file_root(),
                &running.raw,
                std::slice::from_ref(&key),
            )
            .await;
            replay(&owner.lifecycle, &probe, &request, &lease.run).await;
            let held = snapshot(&fixture).await;
            assert_eq!(held.view.read_leases().await.unwrap(), vec![lease.clone()]);
            assert_eq!(
                held.view.get(EntityKind::Run, &lease.run).await.unwrap(),
                Some(row)
            );
            assert_eq!(held.view.read_totals().await.unwrap().runs, 0);
            assert_eq!(held.raw, running.raw);
            assert!(observed.lock().unwrap().is_empty());
        }
        tokio::fs::write(root.join("child.exit"), b"0\n")
            .await
            .unwrap();
        spool.ready.notified().await;
        let b3 = snapshot(&fixture).await;
        let stored = spool.published.get().unwrap();
        assert_eq!(stored.run, lease.run);
        let stored = stored.clone();
        let name = finish_file_name(&stored.project, &stored.run);
        let (length, sha) = &b3.spool[&name];
        let encoded = tokio::fs::read(fixture.data().join("spool/finish").join(&name))
            .await
            .unwrap();
        assert_eq!(encoded.len(), *length);
        assert_eq!(BlobHash::of(&encoded), *sha);
        let envelope: serde_json::Value = serde_json::from_slice(&encoded).unwrap();
        let checksum = envelope["checksum"]
            .as_str()
            .expect("checked envelope digest");
        assert_eq!(checksum.len(), 64);
        eprintln!("checked FinishRecord checksum={checksum}");
        let selection = spool.select_exact(stored.clone()).await.unwrap().unwrap();
        assert_eq!(
            selection.record(),
            &spool_port::StoredFinish::V2(Box::new(stored.clone()))
        );
        drop(selection);
        assert_eq!(b3.view.read_totals().await.unwrap().runs, 0);
        assert!(observed.lock().unwrap().is_empty());
        eprintln!("L-SPOOL held persisted B3 envelope bytes={length} sha256={sha}");
        spool.release.add_permits(1);
        let result = job.wait().await.unwrap();
        drop(spool);
        assert!(!result.failed() && !result.blocked());
        assert_eq!(owner.lifecycle.drain().await.completed(), 1);
        let terminal = snapshot(&fixture).await;
        let row = terminal
            .view
            .get(EntityKind::Task, ORIGINAL_TASK)
            .await
            .unwrap()
            .unwrap();
        assert!(
            matches!(row.entity, Entity::Task(task) if task.status == if preapproved { TaskStatus::Done } else { TaskStatus::Review })
        );
        assert_eq!(
            terminal.view.read_run_result(&lease.run).await.unwrap(),
            None
        );
        assert!(
            terminal
                .raw
                .parsed
                .get("finish_results")
                .unwrap()
                .as_object()
                .unwrap()
                .is_empty()
        );
        let intents = terminal
            .raw
            .parsed
            .pointer("/intents/rows")
            .unwrap()
            .as_object()
            .unwrap();
        let removals: Vec<_> = intents.iter().filter(|(_, row)| {
            let payload = serde_json::from_value::<orch_core::store::intents::IntentPayload>(row["payload"].clone()).unwrap();
            matches!(payload, orch_core::store::intents::IntentPayload::WorkspaceRemove { task } if task == ORIGINAL_TASK)
        }).collect();
        assert_eq!(removals.len(), usize::from(preapproved));
        for (id, row) in removals {
            let intent = terminal
                .view
                .read_intent(id.parse().unwrap())
                .await
                .unwrap()
                .unwrap();
            assert!(intent.done_at.is_some());
            assert_eq!(row["done_at"].as_i64(), intent.done_at);
        }
        let record = terminal
            .view
            .get(EntityKind::Run, &lease.run)
            .await
            .unwrap()
            .unwrap();
        assert!(matches!(record.entity, Entity::Run(run) if run.status == RunStatus::Succeeded));
        assert_eq!(terminal.view.read_totals().await.unwrap().runs, 1);
        assert!(terminal.view.read_leases().await.unwrap().is_empty());
        assert!(terminal.spool.is_empty());
        assert_eq!(
            workspace.is_dir(),
            !preapproved,
            "C0 did not retire the checked worktree at quiescence"
        );
        assert_eq!(calls.load(Ordering::SeqCst), usize::from(preapproved));
        {
            let events = observed.lock().unwrap();
            // CoordinatorReturn names the input to submit_collected. That
            // input precedes collector drainage into the persisted record.
            let mut submitted = stored.clone();
            submitted.last_event_number = None;
            let tail = match events.as_slice() {
                [
                    FinishEvent::Published(published),
                    FinishEvent::SettlementConsumed(delivered),
                    FinishEvent::Ack(acknowledged, Ok(())),
                    FinishEvent::CoordinatorReturn(returned, Ok(Disposition::Committed)),
                    tail @ ..,
                ] if [published, delivered, acknowledged]
                    .iter()
                    .all(|record| *record == &stored)
                    && returned == &submitted =>
                {
                    tail
                }
                other => panic!("C0 B3/B7/B11/return order: {other:?}"),
            };
            if preapproved {
                assert!(matches!(tail, [FinishEvent::Forgot(id, _)] if id == &lease.run));
            } else {
                assert!(tail.is_empty());
            }
        }
        replay(&owner.lifecycle, &probe, &request, &lease.run).await;
        assert_eq!(snapshot(&fixture).await.raw, terminal.raw);
        restart(
            &fixture,
            owner,
            &[key],
            &[request],
            &[(&lease.run, ORIGINAL_TASK, &workspace, !preapproved)],
        )
        .await;
    }

    #[tokio::test]
    async fn file_native_c0_automatic_retires_the_checked_worktree() {
        const STORE: Store = Store::File;
        tokio::time::timeout(HANG_GUARD, c0(STORE, false, true))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn file_native_c0_explicit_replays_the_original_start_receipt() {
        const STORE: Store = Store::File;
        tokio::time::timeout(HANG_GUARD, c0(STORE, true, true))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn file_native_c0_manual_review_keeps_the_checked_worktree() {
        const STORE: Store = Store::File;
        tokio::time::timeout(HANG_GUARD, c0(STORE, true, false))
            .await
            .unwrap();
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum CutPoint {
        None,
        Finish,
        Abort,
        Completion,
    }

    #[derive(Debug, Clone, Copy, PartialEq, Eq)]
    enum EvidencePass {
        Refused,
        Answered(bool),
    }

    #[derive(Debug, PartialEq, Eq)]
    enum PortEvent {
        WriteReturned(bool),
        EvidencePass(usize, EvidencePass),
    }

    struct CutTarget {
        lease: Lease,
        run: Record,
        task: Record,
        record: FinishRecord,
        point: CutPoint,
        refusals: usize,
    }

    struct CutGate {
        target: std::sync::OnceLock<CutTarget>,
        executes: AtomicUsize,
        completions: AtomicUsize,
        returned_flag: AtomicBool,
        returned: tokio::sync::Notify,
        entered: tokio::sync::Notify,
        pass_done: tokio::sync::Notify,
        pass_checked: tokio::sync::Semaphore,
        finish_captures: std::sync::Mutex<Vec<(usize, BlobHash)>>,
        completion_entered: tokio::sync::Notify,
        completion_checked: tokio::sync::Notify,
        completion_admissions: AtomicUsize,
        release: tokio::sync::Semaphore,
        grants: AtomicUsize,
        events: std::sync::Mutex<Vec<PortEvent>>,
        admissions: std::sync::Mutex<Vec<(&'static str, Lane, Caller)>>,
    }

    impl CutGate {
        fn new() -> Self {
            Self {
                target: Default::default(),
                executes: Default::default(),
                completions: Default::default(),
                returned_flag: Default::default(),
                returned: Default::default(),
                entered: Default::default(),
                pass_done: Default::default(),
                pass_checked: tokio::sync::Semaphore::new(0),
                finish_captures: Default::default(),
                completion_entered: Default::default(),
                completion_checked: Default::default(),
                completion_admissions: Default::default(),
                release: tokio::sync::Semaphore::new(0),
                grants: Default::default(),
                events: Default::default(),
                admissions: Default::default(),
            }
        }

        fn admitted(&self, method: &'static str, lane: Lane, who: &Caller) {
            if self.target.get().is_some() {
                self.admissions
                    .lock()
                    .unwrap()
                    .push((method, lane, who.clone()));
            }
        }

        fn grant(&self) {
            self.grants.fetch_add(1, Ordering::SeqCst);
            self.release.add_permits(1);
        }
    }

    struct FileCut {
        inner: Arc<dyn Storage>,
        root: PathBuf,
        selected: Arc<std::sync::Mutex<Option<Arc<CutGate>>>>,
    }

    #[async_trait::async_trait]
    impl Storage for FileCut {
        async fn read(&self, who: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
            self.inner.read(who).await
        }

        async fn write(
            &self,
            who: Caller,
            lane: Lane,
            work: WriteWork,
        ) -> orch_core::store::Result<()> {
            if let Some(gate) = self.selected.lock().unwrap().as_ref() {
                gate.admitted("write (including transaction)", lane, &who);
            }
            self.inner.write(who, lane, work).await
        }

        async fn write_daemon_owned(
            &self,
            who: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> orch_core::store::Result<()> {
            use orch_core::store::intents::IntentPayload;

            let selected_gate = self.selected.lock().unwrap().clone();
            let Some(selected_gate) = selected_gate else {
                return self
                    .inner
                    .write_daemon_owned(who, lane, work, evidence)
                    .await;
            };
            selected_gate.admitted("write_daemon_owned", lane, &who);
            if let Some(target) = selected_gate
                .target
                .get()
                .filter(|target| target.point == CutPoint::Abort)
            {
                let path = self
                    .root
                    .with_file_name("spool")
                    .join("finish")
                    .join(finish_file_name(&target.record.project, &target.record.run));
                match tokio::fs::read(path).await {
                    Ok(bytes) => selected_gate
                        .finish_captures
                        .lock()
                        .unwrap()
                        .push((bytes.len(), BlobHash::of(&bytes))),
                    Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
                    Err(error) => panic!("read selected checked finish: {error}"),
                }
            }
            if selected_gate
                .target
                .get()
                .is_some_and(|target| target.point == CutPoint::Completion)
                && selected_gate.executes.load(Ordering::SeqCst) == 1
            {
                assert_eq!(
                    selected_gate
                        .completion_admissions
                        .fetch_add(1, Ordering::SeqCst),
                    0,
                    "no second B9 admission"
                );
                selected_gate.completion_entered.notify_one();
                selected_gate.completion_checked.notified().await;
            }
            let gate = selected_gate.clone();
            let selected = Arc::new(AtomicBool::new(false));
            let found = selected.clone();
            let result = self.inner.write_daemon_owned(who.clone(), lane, Box::new(move |unit| {
                let Some(target) = gate.target.get() else { return work(unit); };
                let lease = &target.lease;
                if unit.get_lease(&lease.task)?.as_ref() == Some(lease) {
                    assert_eq!(unit.get(EntityKind::Run, &lease.run)?.as_ref(), Some(&target.run));
                    assert_eq!(unit.get(EntityKind::Task, &lease.task)?.as_ref(), Some(&target.task));
                    let matching = |intent: &orch_core::store::intents::Intent| {
                        matches!(&intent.payload, IntentPayload::WorkspaceRemove { task } if task == &lease.task)
                    };
                    assert!(!unit.list_pending_intents(0, 64)?.iter().any(matching));
                    let attempt = gate.executes.fetch_add(1, Ordering::SeqCst);
                    work(unit)?;
                    assert!(unit.get_lease(&lease.task)?.is_none());
                    assert!(matches!(unit.get(EntityKind::Run, &lease.run)?,
                        Some(Record { entity: Entity::Run(row), revision, .. })
                            if row.status == target.record.outcome.status
                            && row.agent_id == lease.agent
                            && row.task_id == lease.task
                            && revision == target.run.revision.next().unwrap()));
                    assert!(matches!(unit.get(EntityKind::Task, &lease.task)?,
                        Some(Record { entity: Entity::Task(row), revision, .. })
                            if row.status == TaskStatus::Done
                            && revision == target.task.revision.next().unwrap()));
                    let staged: Vec<_> = unit.list_pending_intents(0, 64)?.into_iter().filter(matching).collect();
                    let [intent] = staged.as_slice() else { panic!("one exact WorkspaceRemove intent must be staged") };
                    assert_eq!(intent.created_at, target.record.policy.now_ms);
                    assert_eq!(intent.done_at, None);
                    if attempt == 0 && matches!(target.point, CutPoint::Finish | CutPoint::Abort) {
                        found.store(true, Ordering::Release);
                        if target.point == CutPoint::Abort {
                            return Err(StoreError::Backend(orch_core::Error::other("scripted file abort before publication")));
                        }
                    }
                    return Ok(());
                }
                let before = unit.list_pending_intents(0, 64)?.into_iter().find(|intent|
                    matches!(&intent.payload, IntentPayload::WorkspaceRemove { task } if task == &lease.task));
                work(unit)?;
                if let Some(mut intent) = before {
                    intent.done_at = Some(FixedClock::new().now_ms());
                    assert_eq!(unit.get_intent(intent.id)?.as_ref(), Some(&intent));
                    let attempt = gate.completions.fetch_add(1, Ordering::SeqCst);
                    assert_eq!(attempt, 0, "no second B9 admission");
                    found.store(target.point == CutPoint::Completion, Ordering::Release);
                }
                Ok(())
            }), evidence.clone()).await;
            if !selected.load(Ordering::Acquire) {
                return result;
            }
            let gate = &selected_gate;
            gate.events
                .lock()
                .unwrap()
                .push(PortEvent::WriteReturned(result.is_ok()));
            gate.entered.notify_one();
            let target = gate.target.get().unwrap();
            let refusals = target.refusals;
            for index in 0..=refusals {
                gate.release.acquire().await.unwrap().forget();
                let view = FileStorage::new(&self.root).read(who.clone()).await?;
                let answer = evidence.committed(view.as_ref()).await;
                let answer = if index < refusals {
                    assert!(
                        answer.is_ok(),
                        "L-PORT simulated refusal only replaces a real answer"
                    );
                    Err(StoreError::Backend(orch_core::Error::other(
                        "L-PORT simulated refusal",
                    )))
                } else {
                    answer
                };
                let event = match answer {
                    Err(StoreError::Backend(_)) if index < refusals => EvidencePass::Refused,
                    Err(error) => return Err(error),
                    Ok(committed) => {
                        assert_eq!(
                            committed,
                            result.is_ok(),
                            "L-PORT real evidence disagrees with the original write"
                        );
                        EvidencePass::Answered(committed)
                    }
                };
                eprintln!("L-PORT simulated evidence pass {}: {event:?}", index + 1);
                gate.events
                    .lock()
                    .unwrap()
                    .push(PortEvent::EvidencePass(index + 1, event));
                gate.pass_done.notify_one();
                if refusals != 0 || target.point == CutPoint::Abort {
                    gate.pass_checked.acquire().await.unwrap().forget();
                }
            }
            gate.returned_flag.store(true, Ordering::Release);
            gate.returned.notify_one();
            result
        }
    }

    struct FinishTrace {
        events: std::sync::Mutex<Vec<FinishEvent>>,
        b7: tokio::sync::Notify,
    }

    impl FinishTrace {
        fn new() -> Self {
            Self {
                events: Default::default(),
                b7: Default::default(),
            }
        }

        fn record(&self, event: FinishEvent) {
            let b7 = matches!(event, FinishEvent::SettlementConsumed(_));
            self.events.lock().unwrap().push(event);
            if b7 {
                self.b7.notify_one();
            }
        }
    }

    async fn staged(store: Store, point: CutPoint) {
        let fixture = Arc::new(NativeFixture::new());
        let data = fixture.acquire();
        let probe = Arc::new(BoundProbe::default());
        let gate = Arc::new(CutGate::new());
        let cleanup = Arc::new(E7Gate::new());
        let trace = Arc::new(FinishTrace::new());
        *probe.install.lock().unwrap() = Some(Box::new({
            let gate = gate.clone();
            let cleanup = cleanup.clone();
            let file_root = fixture.file_root();
            move |deps, spool| {
                deps.storage = Arc::new(FileCut {
                    inner: deps.storage.clone(),
                    root: file_root,
                    selected: Arc::new(std::sync::Mutex::new(Some(gate))),
                });
                deps.workspace = Arc::new(E7Workspace {
                    inner: deps.workspace.clone(),
                    gate: cleanup,
                });
                spool
            }
        }));
        *probe.observe.lock().unwrap() = Some(Box::new({
            let trace = trace.clone();
            move |rt| {
                *rt.finish.finish_observer.lock().unwrap() =
                    Some(Box::new(move |event| trace.record(event)))
            }
        }));
        let owner = fixture.start(store, data, probe.clone(), None).await;
        let workspace = at_bound_runtime(&owner.lifecycle, &probe, {
            let fixture = fixture.clone();
            move |runtime, send| {
                Box::pin(async move {
                    let path =
                        staged_vector(runtime, &fixture, &gate, &cleanup, &trace, point).await;
                    send.send(path).unwrap();
                })
            }
        })
        .await;
        restart(
            &fixture,
            owner,
            &[],
            &[],
            &[("run_join_cut", "tsk_join_cut", &workspace, false)],
        )
        .await;
    }

    fn assert_raw_intent(raw: &Document, intent: &orch_core::store::intents::Intent) {
        assert_eq!(
            raw.parsed["intents"]["rows"][intent.id.to_string()],
            serde_json::json!({ "payload": intent.payload, "created_at": intent.created_at, "done_at": intent.done_at })
        );
    }

    fn assert_retry_digest(gate: &CutGate) {
        let captures = gate.finish_captures.lock().unwrap();
        let [first, second] = captures.as_slice() else {
            panic!("expected two effects from the same checked finish: {captures:?}");
        };
        assert_eq!(first, second, "retry changed the checked finish digest");
        eprintln!(
            "first and retried checked finish bytes={} sha256={}",
            first.0, first.1
        );
    }

    async fn staged_vector(
        runtime: &Runtime,
        fixture: &NativeFixture,
        gate: &CutGate,
        cleanup: &E7Gate,
        trace: &FinishTrace,
        point: CutPoint,
    ) -> PathBuf {
        let StagedWorkspaceFinish {
            record,
            lease,
            run,
            task,
            path,
            branch,
        } = stage_workspace_finish(
            &runtime.deps,
            "run_join_cut",
            "tsk_join_cut",
            "agt_join_cut",
        )
        .await;
        assert!(
            cleanup
                .selection
                .set(E7Finish {
                    record: record.clone(),
                    lease: lease.clone(),
                    run: run.clone(),
                    task: task.clone(),
                    authority: None,
                })
                .is_ok()
        );
        assert!(
            gate.target
                .set(CutTarget {
                    lease: lease.clone(),
                    run,
                    task,
                    record: record.clone(),
                    point,
                    refusals: 0,
                })
                .is_ok()
        );
        let before = snapshot(fixture).await;
        assert!(path.is_dir());
        assert_eq!(
            before.view.read_lease(&lease.task).await.unwrap(),
            Some(lease.clone())
        );
        let settlement = settle_completed(
            &runtime.deps,
            &runtime.finish,
            &runtime.continuations.disposals,
            lease.clone(),
            Ok(super::super::super::completion::Effects {
                branch,
                approved: true,
                remove: true,
            }),
            record.clone(),
            Collector::default(),
        );
        let checks = async {
            if point == CutPoint::Completion {
                cleanup.cleanup_entered.notified().await;
                assert!(path.is_dir());
                let intent = runtime.finish.workspace_intent(&lease.run).await.unwrap();
                assert!(intent.done_at.is_none());
                assert!(runtime.continuations.disposals.holds(&lease, &intent));
                cleanup.cleanup_release.add_permits(1);
                gate.completion_entered.notified().await;
                let before_b9 = snapshot(fixture).await;
                assert!(!path.is_dir());
                assert_eq!(
                    before_b9.view.read_intent(intent.id).await.unwrap(),
                    Some(intent.clone())
                );
                assert_raw_intent(&before_b9.raw, &intent);
                gate.completion_checked.notify_one();
                gate.entered.notified().await;
                let held = snapshot(fixture).await;
                let mut done = intent.clone();
                done.done_at = Some(runtime.deps.clock.now_ms());
                assert_raw_intent(&held.raw, &done);
                assert_eq!(held.view.read_intent(intent.id).await.unwrap(), Some(done));
                assert_ne!(before_b9.raw.inode, held.raw.inode);
                assert!(!path.is_dir());
                assert_eq!(
                    runtime.finish.workspace_intent(&lease.run).await,
                    Some(intent.clone())
                );
                assert!(
                    runtime.continuations.disposals.holds(&lease, &intent),
                    "ticket held"
                );
                assert!(
                    trace
                        .events
                        .lock()
                        .unwrap()
                        .iter()
                        .all(|event| !matches!(event, FinishEvent::Forgot(_, _)))
                );
            } else {
                #[derive(Debug, PartialEq, Eq)]
                enum Arrival {
                    Returned,
                    B7,
                    Entered,
                }
                let first = tokio::select! {
                    biased;
                    _ = gate.returned.notified() => Arrival::Returned,
                    _ = trace.b7.notified() => Arrival::B7,
                    _ = gate.entered.notified() => Arrival::Entered,
                };
                assert_eq!(
                    first,
                    Arrival::Entered,
                    "FileCut returned or B7 was delivered before an evidence pass"
                );
                assert_eq!(gate.grants.load(Ordering::SeqCst), 0);
                assert_eq!(gate.release.available_permits(), 0);
                assert!(!gate.returned_flag.load(Ordering::Acquire));
                assert_eq!(gate.admissions.lock().unwrap().len(), 1);
                assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
                assert_eq!(cleanup.cleanup_calls.load(Ordering::SeqCst), 0);
                assert!(matches!(
                    trace.events.lock().unwrap().as_slice(),
                    [FinishEvent::Published(_)]
                ));
                let held = snapshot(fixture).await;
                assert!(path.is_dir());
                assert_eq!(held.spool.len(), 1);
                let committed = point == CutPoint::Finish;
                assert_eq!(
                    gate.events.lock().unwrap().as_slice(),
                    [PortEvent::WriteReturned(committed)]
                );
                if committed {
                    assert_ne!(before.raw.inode, held.raw.inode);
                    assert!(held.view.read_lease(&lease.task).await.unwrap().is_none());
                    assert_eq!(
                        held.view.read_run_usage(&lease.run).await.unwrap(),
                        Some(record.usage.clone())
                    );
                } else {
                    // Capture D2 before granting evidence. Compare that held
                    // snapshot after the real absence answer, before letting
                    // FileCut return the error that permits the retry.
                    gate.grant();
                    gate.pass_done.notified().await;
                    assert_eq!(
                        held.raw, before.raw,
                        "AA1 changed the held document before absence"
                    );
                    assert_eq!(held.referenced, before.referenced);
                    assert_eq!(held.file_blobs, before.file_blobs);
                    assert_eq!(held.data_blobs, before.data_blobs);
                    assert_eq!(
                        held.view.read_lease(&lease.task).await.unwrap(),
                        Some(lease.clone())
                    );
                    gate.pass_checked.add_permits(1);
                }
            }
            if point != CutPoint::Abort {
                gate.grant();
            }
            gate.returned.notified().await;
            let expected = EvidencePass::Answered(point != CutPoint::Abort);
            assert_eq!(
                gate.events.lock().unwrap().last(),
                Some(&PortEvent::EvidencePass(1, expected))
            );
            if point != CutPoint::Completion {
                trace.b7.notified().await;
                assert_eq!(gate.grants.load(Ordering::SeqCst), 1);
                cleanup.cleanup_entered.notified().await;
                assert_eq!(
                    gate.executes.load(Ordering::SeqCst),
                    if point == CutPoint::Abort { 2 } else { 1 }
                );
                cleanup.cleanup_release.add_permits(1);
            }
        };
        tokio::pin!(settlement, checks);
        let result = tokio::select! {
            result = &mut settlement => {
                assert!(matches!(result, Ok(Outcome::Finished(Disposition::Committed))), "{result:?}");
                checks.await;
                result
            }
            () = &mut checks => settlement.await,
        };
        assert!(
            matches!(result, Ok(Outcome::Finished(Disposition::Committed))),
            "{result:?}"
        );
        let end = snapshot(fixture).await;
        assert!(end.spool.is_empty());
        assert!(end.view.read_leases().await.unwrap().is_empty());
        assert_eq!(
            end.view.read_run_usage(&lease.run).await.unwrap(),
            Some(record.usage.clone())
        );
        assert!(runtime.finish.workspace_intent(&lease.run).await.is_none());
        assert_eq!(gate.completions.load(Ordering::SeqCst), 1);
        assert_eq!(
            gate.completion_admissions.load(Ordering::SeqCst),
            usize::from(point == CutPoint::Completion)
        );
        assert_eq!(cleanup.cleanup_calls.load(Ordering::SeqCst), 1);
        if point == CutPoint::Abort {
            assert_retry_digest(gate);
        }
        assert!(!path.is_dir());
        assert!(matches!(trace.events.lock().unwrap().as_slice(), [
            FinishEvent::Published(published),
            FinishEvent::SettlementConsumed(delivered),
            FinishEvent::Ack(ack, Ok(())),
            FinishEvent::CoordinatorReturn(returned, Ok(Disposition::Committed)),
            FinishEvent::Forgot(run, _),
        ] if [published, delivered, ack, returned].iter().all(|r| *r == &record) && run == &record.run));
        path.clone()
    }

    #[tokio::test]
    async fn file_native_ac1_holds_the_published_finish_at_b6() {
        const STORE: Store = Store::File;
        tokio::time::timeout(HANG_GUARD, staged(STORE, CutPoint::Finish))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn file_native_aa1_resubmits_after_absent_publication() {
        const STORE: Store = Store::File;
        tokio::time::timeout(HANG_GUARD, staged(STORE, CutPoint::Abort))
            .await
            .unwrap();
    }

    #[tokio::test]
    async fn file_native_d3a_retains_ticket_during_completion_readback() {
        const STORE: Store = Store::File;
        tokio::time::timeout(HANG_GUARD, staged(STORE, CutPoint::Completion))
            .await
            .unwrap();
    }

    #[derive(Default)]
    struct FileAck {
        attempts: std::sync::Mutex<Vec<String>>,
        removed: std::sync::Mutex<Vec<String>>,
        traversed: std::sync::Mutex<Vec<String>>,
        refused: tokio::sync::Notify,
    }

    struct FileAckSpool {
        inner: Arc<dyn FinishSpool>,
        ack: Arc<FileAck>,
    }

    struct FileAckSelection {
        inner: Arc<dyn spool_port::SelectedFinish>,
        ack: Arc<FileAck>,
    }

    #[async_trait::async_trait]
    impl spool_port::SelectedFinish for FileAckSelection {
        fn record(&self) -> &spool_port::StoredFinish {
            self.inner.record()
        }

        async fn acknowledge(&self) -> spool_port::Result<()> {
            let spool_port::StoredFinish::V2(record) = self.record() else {
                panic!("the fixture only writes checked current finish records");
            };
            let attempt = {
                let mut attempts = self.ack.attempts.lock().unwrap();
                attempts.push(record.run.clone());
                attempts.len()
            };
            if attempt <= 2 {
                assert_eq!(record.run, "run_join_e1");
                if attempt == 2 {
                    self.ack.refused.notify_one();
                }
                return Err(spool_port::SpoolError::Unavailable);
            }
            self.inner.acknowledge().await?;
            self.ack.removed.lock().unwrap().push(record.run.clone());
            Ok(())
        }
    }

    #[async_trait::async_trait]
    impl FinishSpool for FileAckSpool {
        async fn persist(&self, record: FinishRecord) -> spool_port::Result<()> {
            self.inner.persist(record).await
        }

        async fn select(&self) -> spool_port::Result<spool_port::Selection> {
            self.inner.select().await
        }

        async fn traverse(
            &self,
            cursor: &spool_port::FinishTraversal,
        ) -> spool_port::Result<spool_port::TraversalStep> {
            let mut step = self.inner.traverse(cursor).await?;
            if let Some(Ok(selected)) = &step.entry
                && let spool_port::StoredFinish::V2(record) = selected.record()
            {
                self.ack.traversed.lock().unwrap().push(record.run.clone());
                step.entry = Some(Ok(Arc::new(FileAckSelection {
                    inner: selected.clone(),
                    ack: self.ack.clone(),
                })));
            }
            Ok(step)
        }

        async fn select_exact(
            &self,
            record: FinishRecord,
        ) -> spool_port::Result<Option<Arc<dyn spool_port::SelectedFinish>>> {
            Ok(self.inner.select_exact(record).await?.map(|inner| {
                Arc::new(FileAckSelection {
                    inner,
                    ack: self.ack.clone(),
                }) as Arc<dyn spool_port::SelectedFinish>
            }))
        }
    }

    enum CleanupWatch {
        Selected(Arc<std::sync::Mutex<Option<Arc<E7Gate>>>>),
        Finished {
            calls: Arc<AtomicUsize>,
            events: Arc<std::sync::Mutex<Vec<FinishEvent>>>,
        },
    }

    struct FileWorkspace {
        inner: Arc<dyn orch_core::workspace::TaskWorkspaceManager>,
        cleanup: CleanupWatch,
    }

    #[async_trait::async_trait]
    impl orch_core::workspace::TaskWorkspaceManager for FileWorkspace {
        async fn prepare_for_task(
            &self,
            task: &Task,
            agent: &Agent,
            config: &OrchestratorConfig,
        ) -> orch_core::Result<orch_core::workspace::LocalWorkspace> {
            self.inner.prepare_for_task(task, agent, config).await
        }

        async fn changed_files_for_task(
            &self,
            task: &str,
            branch: &str,
        ) -> orch_core::Result<Vec<String>> {
            self.inner.changed_files_for_task(task, branch).await
        }

        async fn merge_back_for_task(
            &self,
            task: &str,
            branch: &str,
        ) -> orch_core::Result<orch_core::workspace::MergeResult> {
            self.inner.merge_back_for_task(task, branch).await
        }

        async fn cleanup_for_task(
            &self,
            task: &str,
            branch: Option<&str>,
        ) -> orch_core::Result<()> {
            match &self.cleanup {
                CleanupWatch::Selected(selected) => {
                    let gate = selected.lock().unwrap().as_ref().unwrap().clone();
                    E7Workspace {
                        inner: self.inner.clone(),
                        gate,
                    }
                    .cleanup_for_task(task, branch)
                    .await
                }
                CleanupWatch::Finished { calls, events } => {
                    assert!(
                        matches!(events.lock().unwrap().last(),
                        Some(FinishEvent::CoordinatorReturn(record, Ok(Disposition::Committed))) if record.task == task),
                        "C0 B8 entered before the original successful coordinator return"
                    );
                    assert_eq!(calls.fetch_add(1, Ordering::SeqCst), 0);
                    self.inner.cleanup_for_task(task, branch).await
                }
            }
        }
    }

    async fn staged_key(
        runtime: &Runtime,
        record: &FinishRecord,
        number: usize,
    ) -> (Dispatch, ExpectedKey) {
        let offer = Dispatch {
            task: record.task.clone(),
            agent: record.agent.clone(),
            key: format!("joined-r2-start-{number}"),
            explicit: false,
        };
        let key = ExpectedKey {
            scope: RequestScope::of(&caller(), &offer.key).unwrap(),
            sha256: request_hash(&offer).unwrap(),
            changed_sha256: request_hash(&Dispatch {
                explicit: true,
                ..offer.clone()
            })
            .unwrap(),
            result: record.run.clone(),
            now_ms: runtime.deps.clock.now_ms(),
        };
        runtime
            .deps
            .storage
            .transaction(caller(), Lane::Entities, {
                let scope = key.scope.clone();
                let hash = key.sha256.clone();
                let run = key.result.clone();
                let now = key.now_ms;
                move |unit| unit.store_request_key(&scope, START_OP, &hash, &run, now)
            })
            .await
            .unwrap();
        (offer, key)
    }

    struct R2Row {
        cut: Arc<std::sync::Mutex<Option<Arc<CutGate>>>>,
        workspace: Arc<std::sync::Mutex<Option<Arc<E7Gate>>>>,
        ack: Arc<FileAck>,
        trace: Arc<FinishTrace>,
    }

    fn r2_gates(stage: &StagedWorkspaceFinish, number: usize) -> (Arc<CutGate>, Arc<E7Gate>) {
        let gate = Arc::new(CutGate::new());
        let point = match number {
            3 | 7 => CutPoint::Finish,
            4 => CutPoint::Abort,
            6 => CutPoint::Completion,
            _ => CutPoint::None,
        };
        let refusals = match number {
            3 | 4 => 2,
            7 => 1,
            _ => 0,
        };
        assert!(
            gate.target
                .set(CutTarget {
                    lease: stage.lease.clone(),
                    run: stage.run.clone(),
                    task: stage.task.clone(),
                    record: stage.record.clone(),
                    point,
                    refusals,
                })
                .is_ok()
        );
        let mut workspace = E7Gate::new();
        workspace.cleanup_refusals = usize::from(number == 5);
        assert!(
            workspace
                .selection
                .set(E7Finish {
                    record: stage.record.clone(),
                    lease: stage.lease.clone(),
                    run: stage.run.clone(),
                    task: stage.task.clone(),
                    authority: None,
                })
                .is_ok()
        );
        (gate, Arc::new(workspace))
    }

    async fn r2_canonical_wake(
        runtime: &Runtime,
        offer: Dispatch,
        run: &str,
        mut arrived: impl FnMut() -> bool,
    ) {
        let frozen = tokio::time::Instant::now();
        let deadline = std::time::Instant::now() + HANG_GUARD;
        let replay = runtime.dispatch(offer);
        tokio::pin!(replay);
        let job = loop {
            if let std::task::Poll::Ready(job) = futures::poll!(&mut replay) {
                break job.expect("exact canonical start replay was refused");
            }
            assert!(
                std::time::Instant::now() < deadline,
                "exact canonical start replay did not return"
            );
            tokio::task::yield_now().await;
        };
        let receipt = job.wait().await.unwrap();
        assert!(matches!(receipt.as_ref(), Ok(Outcome::Replay(Some(id))) if id == run));
        while !arrived() {
            assert!(
                std::time::Instant::now() < deadline,
                "canonical replay did not wake the held retirement"
            );
            tokio::task::yield_now().await;
        }
        assert_eq!(frozen, tokio::time::Instant::now());
    }

    fn r2_event(text: &str) -> orch_domain::RunEvent {
        orch_domain::RunEvent {
            timestamp: "2026-01-01T00:00:00Z".into(),
            event_type: orch_domain::RunEventType::AgentOutput,
            data: serde_json::json!({ "text": text }),
        }
    }

    async fn seed_r2_collector(runtime: &Runtime, stage: &mut StagedWorkspaceFinish) {
        let storage = runtime.deps.storage.as_ref();
        let mut prefix = Collector::default();
        prefix.push(r2_event("prefix one")).unwrap();
        prefix.push(r2_event("prefix two")).unwrap();
        prefix.drain(storage, caller(), &mut stage.record).await;
        assert_eq!(stage.record.last_event_number, Some(2));
        for text in ["prefix three", "duplicate must not replace prefix"] {
            let mut collector = Collector::after(2);
            collector.push(r2_event(text)).unwrap();
            collector.drain(storage, caller(), &mut stage.record).await;
        }
        let mut tail = Collector::after(3);
        for index in 1..=300 {
            tail.push(r2_event(&format!("tail {index}"))).unwrap();
        }
        tail.drain(storage, caller(), &mut stage.record).await;
        assert_eq!(stage.record.last_event_number, Some(303));
        assert_eq!(stage.record.event_gaps, [(3, 44)]);
        stage.run = storage
            .read(caller())
            .await
            .unwrap()
            .get(EntityKind::Run, &stage.record.run)
            .await
            .unwrap()
            .unwrap();
    }

    async fn assert_r2_collector(view: &dyn ReadSnapshot, run: &str) {
        use orch_core::store::events::EventGap;
        let prefix = view.read_events(run, 0, 3).await.unwrap();
        assert_eq!(prefix.len(), 3);
        for (index, (row, text)) in prefix
            .iter()
            .zip(["prefix one", "prefix two", "prefix three"])
            .enumerate()
        {
            assert_eq!(row.seq, index as u64 + 1);
            assert_eq!(row.event, r2_event(text));
        }
        let tail = view.read_events(run, 3, 300).await.unwrap();
        assert_eq!(tail.len(), 256);
        for (row, sequence) in tail.iter().zip(48..=303) {
            assert_eq!(row.seq, sequence);
            assert_eq!(row.event, r2_event(&format!("tail {}", sequence - 3)));
        }
        assert_eq!(
            view.read_event_gaps(run).await.unwrap(),
            [EventGap {
                after_seq: 3,
                dropped: 44
            }]
        );
    }

    struct FrozenClock(AtomicBool);

    impl FrozenClock {
        fn pause() -> Self {
            tokio::time::pause();
            Self(AtomicBool::new(true))
        }

        fn resume(&self) {
            if self.0.swap(false, Ordering::AcqRel) {
                tokio::time::resume();
            }
        }
    }

    impl Drop for FrozenClock {
        fn drop(&mut self) {
            self.resume();
        }
    }

    struct RetainedE2 {
        run: String,
        intent: Intent,
        workspace: PathBuf,
    }

    impl RetainedE2 {
        async fn assert_at(&self, runtime: &Runtime, durable: &Snapshot) {
            assert_eq!(
                runtime.finish.workspace_intent(&self.run).await.as_ref(),
                Some(&self.intent),
                "e7 must retain the exact e2 Owner ticket"
            );
            assert_raw_intent(&durable.raw, &self.intent);
            assert_eq!(
                durable
                    .view
                    .read_intent(self.intent.id)
                    .await
                    .unwrap()
                    .as_ref(),
                Some(&self.intent)
            );
            assert!(self.workspace.is_dir());
        }
    }

    struct R2Episode<'a> {
        number: usize,
        offer: Option<Dispatch>,
        retained_e2: Option<&'a RetainedE2>,
    }

    async fn r2_live(
        runtime: &Runtime,
        fixture: &NativeFixture,
        corpus: &R2Row,
        stage: &StagedWorkspaceFinish,
        before: &Snapshot,
        spool: &FileAckSpool,
        episode: R2Episode<'_>,
    ) {
        let R2Episode {
            number,
            offer,
            retained_e2,
        } = episode;
        let e2 = (number == 7).then(|| retained_e2.expect("e2 ticket captured before e7"));
        let gate = corpus.cut.lock().unwrap().as_ref().unwrap().clone();
        let workspace = corpus.workspace.lock().unwrap().as_ref().unwrap().clone();
        let record = &stage.record;
        let lease = &stage.lease;
        let frozen = matches!(number, 1 | 5).then(FrozenClock::pause);
        let guard = runtime.serial.lock().await;
        assert!(runtime.cancels.lock().unwrap().is_empty());
        assert!(!runtime.continuations.disposals.pending());
        let recovery = runtime.recover_startup();
        tokio::pin!(recovery);
        let settlement = settle_completed(
            &runtime.deps,
            &runtime.finish,
            &runtime.continuations.disposals,
            lease.clone(),
            Ok(super::super::super::completion::Effects {
                branch: stage.branch.clone(),
                approved: true,
                remove: true,
            }),
            record.clone(),
            Collector::default(),
        );
        let port_work = async {
            match number {
                1 => {
                    corpus.ack.refused.notified().await;
                    let held = snapshot(fixture).await;
                    assert!(stage.path.is_dir());
                    let ticket = runtime.finish.workspace_intent(&record.run).await.unwrap();
                    assert_eq!(
                        held.view.read_intent(ticket.id).await.unwrap(),
                        Some(ticket.clone())
                    );
                    assert!(runtime.continuations.disposals.holds(lease, &ticket));
                    assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
                    r2_canonical_wake(runtime, offer.clone().unwrap(), &record.run, || {
                        workspace.cleanup_calls.load(Ordering::SeqCst) == 1
                    })
                    .await;
                    frozen.as_ref().unwrap().resume();
                }
                3 | 4 | 7 => {
                    gate.entered.notified().await;
                    if number == 3 || number == 7 {
                        assert!(futures::poll!(&mut recovery).is_pending());
                    }
                    let held = snapshot(fixture).await;
                    assert!(stage.path.is_dir());
                    assert!(runtime.finish.holds_unconfirmed_finish(record).await);
                    let finish_name = finish_file_name(&record.project, &record.run);
                    if let Some(e2) = e2 {
                        let selected = spool
                            .select_exact(record.clone())
                            .await
                            .unwrap()
                            .expect("e7 checked finish entry must remain held at B6");
                        assert_eq!(
                            selected.record(),
                            &spool_port::StoredFinish::V2(Box::new(record.clone()))
                        );
                        assert!(
                            held.spool.contains_key(&finish_name),
                            "e7 held B6 spool entry"
                        );
                        assert!(!corpus.trace.events.lock().unwrap().iter().any(|event|
                            matches!(event, FinishEvent::SettlementConsumed(body) if body.run == record.run)),
                            "e7 B7 before affirmative readback");
                        e2.assert_at(runtime, &held).await;
                    }
                    assert_eq!(gate.admissions.lock().unwrap().len(), 1);
                    assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
                    assert_eq!(workspace.cleanup_calls.load(Ordering::SeqCst), 0);
                    if number == 4 {
                        assert_eq!(held.raw, before.raw);
                    } else {
                        assert!(held.view.read_lease(&lease.task).await.unwrap().is_none());
                        assert_eq!(
                            held.view.read_run_usage(&lease.run).await.unwrap(),
                            Some(record.usage.clone())
                        );
                    }
                    if number == 3 {
                        assert!(!runtime.continuations.disposals.pending());
                        runtime.continuations.disposals.offer(&record.run);
                        let tick = FrozenClock::pause();
                        tokio::time::advance(std::time::Duration::from_millis(101)).await;
                        assert!(futures::poll!(&mut recovery).is_pending());
                        drop(tick);
                        assert_eq!(snapshot(fixture).await.raw, held.raw);
                        assert!(!runtime.continuations.disposals.pending());
                        eprintln!("R2 e3 offered B12 for the held run before B6 readback");
                    }
                    let refusals = if number == 7 { 1 } else { 2 };
                    for pass in 1..=refusals + 1 {
                        if number == 3 {
                            assert_eq!(
                                gate.admissions.lock().unwrap().len(),
                                1,
                                "GD5 extra terminal writer callback before committed evidence"
                            );
                            assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
                            assert!(futures::poll!(&mut recovery).is_pending());
                            assert!(!corpus.trace.events.lock().unwrap().iter().any(|event|
                                matches!(event, FinishEvent::SettlementConsumed(body) if body.run == record.run)));
                        }
                        if number == 7 && pass > 1 {
                            assert_eq!(
                                snapshot(fixture).await.spool,
                                held.spool,
                                "e7 spool changed during B6 refusal"
                            );
                            assert!(!corpus.trace.events.lock().unwrap().iter().any(|event|
                                matches!(event, FinishEvent::SettlementConsumed(body) if body.run == record.run)),
                                "e7 B7 during B6 refusal");
                        }
                        gate.grant();
                        gate.pass_done.notified().await;
                        let expected = if pass <= refusals {
                            EvidencePass::Refused
                        } else {
                            EvidencePass::Answered(number != 4)
                        };
                        assert_eq!(
                            gate.events.lock().unwrap().last(),
                            Some(&PortEvent::EvidencePass(pass, expected)),
                            "e{number} evidence pass {pass}"
                        );
                        if number == 4 && pass <= refusals {
                            assert_eq!(
                                gate.admissions.lock().unwrap().len(),
                                1,
                                "no resubmit after refusal {pass}"
                            );
                            let no_effect = snapshot(fixture).await;
                            assert_eq!(no_effect.raw, before.raw);
                            assert_eq!(no_effect.referenced, before.referenced);
                            assert_eq!(no_effect.file_blobs, before.file_blobs);
                            assert_eq!(no_effect.data_blobs, before.data_blobs);
                            assert_eq!(
                                no_effect.view.read_lease(&lease.task).await.unwrap(),
                                Some(lease.clone())
                            );
                        }
                        gate.pass_checked.add_permits(1);
                    }
                }
                5 | 6 => {}
                _ => unreachable!(),
            }
            workspace.cleanup_entered.notified().await;
            let intent = runtime.finish.workspace_intent(&record.run).await.unwrap();
            assert!(runtime.continuations.disposals.holds(lease, &intent));
            let held = snapshot(fixture).await;
            assert!(stage.path.is_dir());
            assert_eq!(
                held.view.read_intent(intent.id).await.unwrap(),
                Some(intent.clone())
            );
            assert_eq!(gate.completions.load(Ordering::SeqCst), 0);
            if number == 5 {
                workspace.cleanup_release.add_permits(1);
                while workspace.delivered_cleanup_refusals.load(Ordering::SeqCst) == 0 {
                    tokio::task::yield_now().await;
                }
                assert_eq!(workspace.cleanup_calls.load(Ordering::SeqCst), 1);
                let admissions = gate.admissions.lock().unwrap().len();
                r2_canonical_wake(runtime, offer.clone().unwrap(), &record.run, || {
                    workspace.cleanup_calls.load(Ordering::SeqCst) == 2
                })
                .await;
                assert_eq!(snapshot(fixture).await.raw, held.raw);
                assert_eq!(
                    gate.completions.load(Ordering::SeqCst),
                    0,
                    "no completion during held replay"
                );
                assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
                assert_eq!(
                    &gate.admissions.lock().unwrap()[admissions..],
                    &[("write (including transaction)", Lane::Entities, caller())]
                );
                assert!(runtime.continuations.disposals.holds(lease, &intent));
                frozen.as_ref().unwrap().resume();
            }
            if number == 7 {
                assert!(futures::poll!(&mut recovery).is_pending());
            }
            workspace.cleanup_release.add_permits(1);
            if number == 6 {
                gate.completion_entered.notified().await;
                let open = snapshot(fixture).await;
                assert!(!stage.path.is_dir());
                assert_raw_intent(&open.raw, &intent);
                assert_eq!(
                    open.view.read_intent(intent.id).await.unwrap(),
                    Some(intent.clone())
                );
                gate.completion_checked.notify_one();
                gate.entered.notified().await;
                let done = snapshot(fixture).await;
                let mut expected = intent.clone();
                expected.done_at = Some(FixedClock::new().now_ms());
                assert_raw_intent(&done.raw, &expected);
                assert_eq!(
                    done.view.read_intent(intent.id).await.unwrap(),
                    Some(expected)
                );
                assert!(!stage.path.is_dir());
                assert!(
                    runtime.continuations.disposals.holds(lease, &intent),
                    "ticket held"
                );
                assert_eq!(
                    runtime.finish.workspace_intent(&record.run).await.as_ref(),
                    Some(&intent)
                );
                gate.grant();
            }
            intent
        };
        let (result, mut completed) = tokio::join!(settlement, port_work);
        assert!(
            matches!(result, Ok(Outcome::Finished(Disposition::Committed))),
            "e{number}: {result:?}"
        );
        let durable = snapshot(fixture).await;
        completed.done_at = Some(runtime.deps.clock.now_ms());
        assert_raw_intent(&durable.raw, &completed);
        assert_eq!(
            durable.view.read_intent(completed.id).await.unwrap(),
            Some(completed)
        );
        assert!(runtime.cancels.lock().unwrap().is_empty());
        assert!(!runtime.continuations.disposals.pending());
        assert!(runtime.finish.workspace_intent(&record.run).await.is_none());
        assert!(!stage.path.is_dir());
        assert!(durable.view.read_pending_intents(0, 64).await.unwrap().iter().all(|row|
            !matches!(&row.payload, orch_core::store::intents::IntentPayload::WorkspaceRemove { task } if task == &record.task)));
        assert_eq!(gate.completions.load(Ordering::SeqCst), 1);
        if number == 3 || number == 7 {
            assert!(futures::poll!(&mut recovery).is_pending());
            if let Some(e2) = e2 {
                e2.assert_at(runtime, &durable).await;
            }
            drop(guard);
            let recovered = recovery.await.unwrap();
            assert_eq!(recovered.restart_remaining, 0);
            assert_only_e2_refused(&recovered.finish);
            let after_recovery = snapshot(fixture).await;
            assert_eq!(after_recovery.raw, durable.raw);
            if let Some(e2) = e2 {
                e2.assert_at(runtime, &after_recovery).await;
                eprintln!(
                    "R2 e7 retained the exact e2 Owner ticket, durable intent and workspace through original recovery"
                );
            }
        }
    }

    async fn run_r2(
        runtime: &Runtime,
        fixture: &NativeFixture,
        corpus: &R2Row,
        spool: &FileAckSpool,
    ) -> (Vec<(String, String, PathBuf)>, Vec<ExpectedKey>) {
        let mut keys = Vec::new();
        let mut tasks = Vec::new();
        let mut executions = 0;
        let mut retained_e2 = None;
        for number in 1..=7 {
            let run = format!("run_join_e{number}");
            let task = format!("tsk_join_e{number}");
            let agent = format!("agt_join_e{number}");
            let mut stage = stage_workspace_finish(&runtime.deps, &run, &task, &agent).await;
            if number == 4 {
                seed_r2_collector(runtime, &mut stage).await;
            }
            let offer = if number == 1 || number == 5 {
                let (offer, key) = staged_key(runtime, &stage.record, number).await;
                keys.push(key);
                Some(offer)
            } else {
                None
            };
            let (gate, workspace) = r2_gates(&stage, number);
            *corpus.cut.lock().unwrap() = Some(gate.clone());
            *corpus.workspace.lock().unwrap() = Some(workspace.clone());
            let offset = corpus.trace.events.lock().unwrap().len();
            let before = snapshot(fixture).await;
            assert_eq!(
                before.view.read_lease(&task).await.unwrap(),
                Some(stage.lease.clone())
            );
            assert!(stage.path.is_dir());
            if number == 2 {
                spool.persist(stage.record.clone()).await.unwrap();
                // Nothing independent binds a branch to e2's finished attempt (#834),
                // so its replayed removal is refused: judged once, claims stay closed.
                assert!(
                    matches!(runtime.admit_claim().await.unwrap(), Err(Blocked::Recovery)),
                    "opaque e2 replay must be refused"
                );
                assert_only_e2_refused(&runtime.finish.report().await);
                let retained = runtime.finish.workspace_intent(&run).await.unwrap();
                assert!(
                    !runtime
                        .continuations
                        .disposals
                        .holds(&stage.lease, &retained)
                );
                assert!(matches!(
                    runtime.resolve_disposal(&run, retained.id).await,
                    Err(Error::Store(StoreError::StaleEpoch))
                ));
                let retained_at_exit = snapshot(fixture).await;
                assert_raw_intent(&retained_at_exit.raw, &retained);
                assert_eq!(
                    retained_at_exit
                        .view
                        .read_intent(retained.id)
                        .await
                        .unwrap(),
                    Some(retained.clone())
                );
                retained_e2 = Some(RetainedE2 {
                    run: run.clone(),
                    intent: retained,
                    workspace: stage.path.clone(),
                });
            } else {
                r2_live(
                    runtime,
                    fixture,
                    corpus,
                    &stage,
                    &before,
                    spool,
                    R2Episode {
                        number,
                        offer,
                        retained_e2: retained_e2.as_ref(),
                    },
                )
                .await;
            }
            let after = snapshot(fixture).await;
            let settled = after
                .view
                .get(EntityKind::Run, &run)
                .await
                .unwrap()
                .unwrap();
            assert!(
                matches!(settled.entity, Entity::Run(row) if row.status == RunStatus::Succeeded)
            );
            assert!(after.view.read_lease(&task).await.unwrap().is_none());
            assert_eq!(
                after.view.read_run_usage(&run).await.unwrap(),
                Some(stage.record.usage.clone())
            );
            assert_eq!(after.spool.keys().collect::<Vec<_>>(), ["unrelated.keep"]);
            assert_eq!(stage.path.is_dir(), number == 2);
            {
                let events = &corpus.trace.events.lock().unwrap()[offset..];
                assert_eq!(events.iter().filter(|e| matches!(e, FinishEvent::SettlementConsumed(record) if record.run == run)).count(), usize::from(number != 2));
                assert_eq!(
                    events
                        .iter()
                        .filter(|e| matches!(e, FinishEvent::Forgot(id, _) if id == &run))
                        .count(),
                    usize::from(number != 2)
                );
            }
            let counts = (
                gate.executes.load(Ordering::SeqCst),
                gate.completions.load(Ordering::SeqCst),
                workspace.cleanup_calls.load(Ordering::SeqCst),
            );
            assert_eq!(
                counts,
                match number {
                    2 => (1, 0, 0),
                    4 => (2, 1, 1),
                    5 => (1, 1, 2),
                    _ => (1, 1, 1),
                },
                "R2 e{number} exact writes and cleanup"
            );
            executions += counts.0;
            assert_eq!(
                corpus.ack.removed.lock().unwrap().as_slice(),
                (1..=number)
                    .map(|n| format!("run_join_e{n}"))
                    .collect::<Vec<_>>()
            );
            assert_eq!(corpus.ack.attempts.lock().unwrap().len(), number + 2);
            eprintln!(
                "R2 e{number} port executes={} B9={} B8={} spool removals={} attempts={}",
                counts.0,
                counts.1,
                counts.2,
                number,
                number + 2
            );
            if number == 4 {
                assert_retry_digest(&gate);
                assert_r2_collector(after.view.as_ref(), &run).await;
            }
            tasks.push((run, task, stage.path));
            *corpus.cut.lock().unwrap() = None;
            *corpus.workspace.lock().unwrap() = None;
        }
        assert_eq!(executions, 8);
        assert_eq!(
            corpus.ack.traversed.lock().unwrap().as_slice(),
            ["run_join_e2"]
        );
        assert_eq!(
            snapshot(fixture)
                .await
                .view
                .read_totals()
                .await
                .unwrap()
                .runs,
            7
        );
        (tasks, keys)
    }

    async fn r2(store: Store) {
        let fixture = Arc::new(NativeFixture::new());
        let data = fixture.acquire();
        let probe = Arc::new(BoundProbe::default());
        let row = Arc::new(R2Row {
            cut: Default::default(),
            workspace: Default::default(),
            ack: Default::default(),
            trace: Arc::new(FinishTrace::new()),
        });
        let (spool_send, spool) = oneshot::channel();
        *probe.install.lock().unwrap() = Some(Box::new({
            let row = row.clone();
            let file_root = fixture.file_root();
            move |deps, spool| {
                deps.storage = Arc::new(FileCut {
                    inner: deps.storage.clone(),
                    root: file_root,
                    selected: row.cut.clone(),
                });
                deps.workspace = Arc::new(FileWorkspace {
                    inner: deps.workspace.clone(),
                    cleanup: CleanupWatch::Selected(row.workspace.clone()),
                });
                let spool = Arc::new(FileAckSpool {
                    inner: spool,
                    ack: row.ack.clone(),
                });
                assert!(spool_send.send(spool.clone()).is_ok());
                spool
            }
        }));
        *probe.observe.lock().unwrap() = Some(Box::new({
            let trace = row.trace.clone();
            move |rt| {
                *rt.finish.finish_observer.lock().unwrap() =
                    Some(Box::new(move |event| trace.record(event)))
            }
        }));
        let owner = fixture.start(store, data, probe.clone(), None).await;
        let canary = fixture.root.path().join("outside-r2-file");
        let unrelated = fixture.data().join("spool/finish/unrelated.keep");
        tokio::fs::write(&canary, b"outside r2").await.unwrap();
        tokio::fs::write(&unrelated, b"unrelated r2").await.unwrap();
        let spool = spool.await.unwrap();
        use futures::FutureExt;

        let run = at_bound_runtime(&owner.lifecycle, &probe, {
            let fixture = fixture.clone();
            let row = row.clone();
            move |runtime, send| {
                Box::pin(async move {
                    let result = run_r2(runtime, &fixture, &row, &spool).await;
                    assert!(send.send(result).is_ok());
                })
            }
        });
        let run = std::panic::AssertUnwindSafe(run).catch_unwind();
        let (tasks, keys) = match tokio::time::timeout(HANG_GUARD, run).await {
            Ok(Ok(report)) => report,
            stopped => {
                if let Some(cut) = row.cut.lock().unwrap().as_ref() {
                    cut.release.add_permits(4);
                    cut.pass_checked.add_permits(4);
                    cut.completion_checked.notify_one();
                }
                if let Some(cleanup) = row.workspace.lock().unwrap().as_ref() {
                    cleanup.cleanup_release.add_permits(4);
                }
                let shutdown = owner.shutdown().await;
                eprintln!("R2 joined failed fixture shutdown: {shutdown:?}");
                let reacquired = fixture.acquire();
                drop(reacquired);
                match stopped {
                    Ok(Err(payload)) => std::panic::resume_unwind(payload),
                    Err(error) => panic!("R2 controller deadline: {error}"),
                    Ok(Ok(_)) => unreachable!(),
                }
            }
        };
        let retained = tasks
            .iter()
            .enumerate()
            .map(|(index, (run, task, workspace))| {
                (run.as_str(), task.as_str(), workspace.as_path(), index == 1)
            })
            .collect::<Vec<_>>();
        restart(&fixture, owner, &keys, &[], &retained).await;
        assert_eq!(tokio::fs::read(canary).await.unwrap(), b"outside r2");
        assert_eq!(tokio::fs::read(unrelated).await.unwrap(), b"unrelated r2");
    }

    #[tokio::test]
    async fn file_native_r2_seven_episodes() {
        const STORE: Store = Store::File;
        r2(STORE).await;
    }
}
