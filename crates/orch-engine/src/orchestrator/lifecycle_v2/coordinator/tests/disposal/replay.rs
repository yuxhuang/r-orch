//! The revised R2 witness through one production runtime.
use super::*;
use crate::orchestrator::lifecycle_v2::finish::disposal_record_for;

/// The controller installs each observer only after the preceding writer and disposal return.
struct CorpusStorage {
    current: std::sync::Mutex<Option<Arc<CountWrites>>>,
    inner: Arc<dyn Storage>,
}

#[async_trait::async_trait]
impl Storage for CorpusStorage {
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
        let current = self
            .current
            .lock()
            .unwrap()
            .clone()
            .expect("episode observer");
        current
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

/// What the attempt's own start publishes (`start.rs`): the recorded branch and one
/// workspace display path on both the task and the run. Replay disposal needs it.
fn replay_branch_of(task: &str) -> String {
    format!("orchestry/{task}/synthetic")
}

async fn publish_attempt_evidence(storage: &dyn Storage, record: &FinishRecord, display: String) {
    let (task, run) = (record.task.clone(), record.run.clone());
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let Record {
                entity: Entity::Task(mut row),
                revision,
                ..
            } = unit.get(EntityKind::Task, &task)?.unwrap()
            else {
                unreachable!()
            };
            row.workspace = Some(display.clone());
            row.proof.get_or_insert_with(Default::default).branch = Some(replay_branch_of(&task));
            unit.update(Entity::Task(row), revision)?;
            let Record {
                entity: Entity::Run(mut row),
                revision,
                ..
            } = unit.get(EntityKind::Run, &run)?.unwrap()
            else {
                unreachable!()
            };
            row.workspace_path = display;
            unit.update(Entity::Run(row), revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

struct CorpusCleanup(std::collections::BTreeMap<String, Arc<Cleanup>>);

#[async_trait::async_trait]
impl TaskWorkspaceManager for CorpusCleanup {
    async fn prepare_for_task(
        &self,
        _: &Task,
        _: &Agent,
        _: &OrchestratorConfig,
    ) -> orch_core::Result<LocalWorkspace> {
        panic!("replay must not prepare a workspace")
    }

    async fn changed_files_for_task(&self, _: &str, _: &str) -> orch_core::Result<Vec<String>> {
        panic!("replay must not inspect a new workspace")
    }

    async fn merge_back_for_task(&self, _: &str, _: &str) -> orch_core::Result<MergeResult> {
        panic!("replay must not merge")
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        // Only the replayed episode carries a recorded branch; the others are live.
        let recorded = (task == "tsk_e0000002").then(|| replay_branch_of(task));
        assert_eq!(branch, recorded.as_deref());
        self.0[task].cleanup_for_task(task, None).await
    }
}

async fn corpus_footprint(
    storage: &dyn Storage,
    record: &FinishRecord,
) -> (Option<Lease>, Record, Record) {
    let view = storage.read(caller()).await.unwrap();
    (
        view.read_lease(&record.task).await.unwrap(),
        view.get(EntityKind::Run, &record.run)
            .await
            .unwrap()
            .unwrap(),
        view.get(EntityKind::Task, &record.task)
            .await
            .unwrap()
            .unwrap(),
    )
}

/// Hang guard for the whole R2 controller and for its one real-time spin on the
/// request-key replay. It is not a measurement. Every step waits on an observable
/// signal (a barrier entered, a cleanup call received, a settlement returned) and
/// the assertions check the order and the custody that resulted, never how long
/// any step took.
pub(super) const R2_OUTER: std::time::Duration = std::time::Duration::from_secs(300);

#[tokio::test]
async fn r2_one_runtime_replays_the_remaining_corpus_and_preserves_exact_custody() {
    tokio::time::timeout(R2_OUTER, replay_corpus())
        .await
        .expect("R2 controller deadline");
}

async fn replay_corpus() {
    let f = Fixture::new("memory").await;
    let (_data_root, _data, sql, control) = synthetic_sqlite();
    let storage: Arc<dyn Storage> = Arc::new(sql.clone());
    let router = Arc::new(CorpusStorage {
        current: Default::default(),
        inner: storage.clone(),
    });
    let canary = f.root.path().join("outside-canary");
    std::fs::write(&canary, b"untouched").unwrap();

    let mut corpus = Vec::new();
    let mut workspaces = std::collections::BTreeMap::new();
    let mut receivers = Vec::new();
    for index in 1..=7 {
        let run = format!("run_e{index:07}");
        let task = format!("tsk_e{index:07}");
        let agent = format!("agt_e{index:07}");
        let mut record = disposal_record_for(storage.as_ref(), "p", &run, &task, &agent).await;
        record.outcome.status = RunStatus::Succeeded;
        record.outcome.error = None;
        record.outcome.error_kind = None;
        record.policy.retry = None;
        record.policy.completion_override = Some(TaskStatus::Done);
        record.policy.remove_workspace = true;
        record.policy.decision = Some(DecisionContext::ExplicitOverride);
        let path = f.root.path().join(&task);
        std::fs::create_dir(&path).unwrap();
        if index == 2 {
            let display = f.root.path().join("workspaces").join(&task);
            publish_attempt_evidence(storage.as_ref(), &record, display.display().to_string())
                .await;
        }
        let (entered, calls) = mpsc::unbounded_channel();
        workspaces.insert(
            task.clone(),
            Arc::new(Cleanup {
                task,
                path,
                failures: AtomicUsize::new(usize::from(index == 5)),
                calls: AtomicUsize::new(0),
                entered,
                release_first: Notify::new(),
            }),
        );
        let before = corpus_footprint(storage.as_ref(), &record).await;
        assert_eq!(before.0.as_ref().unwrap().epoch, record.epoch);
        corpus.push((record, before));
        receivers.push(calls);
    }
    let cleanup = Arc::new(CorpusCleanup(workspaces));
    let mut deps = elapsed_stop::dependencies_for(&f, f.root.path()).await;
    deps.workspace = cleanup.clone();
    deps.storage = router.clone();
    let spool = disposal_test_spool(&f).await;
    let ack = Arc::new(AckBarrier {
        refusals: 2,
        ..Default::default()
    });
    let runtime_spool = Arc::new(AckSpool {
        inner: spool.clone(),
        barrier: ack.clone(),
    });
    let runtime =
        Arc::new(Runtime::new(deps, runtime_spool.clone(), corpus[0].0.lineage.clone()).unwrap());

    let mut finished = Vec::new();
    let mut finish_callbacks = 0;
    let mut deliveries = 0;
    let mut completions = 0;
    for (offset, ((record, (lease, before_run, before_task)), calls)) in
        corpus.iter().zip(&mut receivers).enumerate()
    {
        let episode = offset + 1;
        let lease = lease.as_ref().unwrap();
        let workspace = &cleanup.0[&record.task];
        let cut = match episode {
            2 | 3 | 4 | 6 | 7 => Some(Arc::new(Cut {
                control: control.clone(),
                fault: if episode == 4 {
                    CommitFault::RolledBackUnknown
                } else {
                    CommitFault::CommittedUnknown
                },
                submission: if matches!(episode, 2 | 6) { 2 } else { 1 },
                finish: !matches!(episode, 2 | 6),
                expect_removal: false,
                entered: Notify::new(),
                release: Notify::new(),
                answers: Default::default(),
                readbacks: AtomicUsize::new(0),
                refusals: if episode == 4 {
                    2
                } else {
                    usize::from(episode == 7)
                },
            })),
            _ => None,
        };
        let writes = Arc::new(CountWrites {
            inner: storage.clone(),
            task: record.task.clone(),
            run: record.run.clone(),
            submits: AtomicUsize::new(0),
            executes: Arc::new(AtomicUsize::new(0)),
            refuse_completion: false,
            finish_footprints: Default::default(),
            cuts: cut.iter().cloned().collect(),
        });
        *router.current.lock().unwrap() = Some(writes.clone());
        let offer = || Dispatch {
            task: record.task.clone(),
            agent: record.agent.clone(),
            key: format!("r2-start-offer-{episode}"),
            explicit: false,
        };
        let request = offer();
        let hash = request_hash(&request).unwrap();
        let now = runtime.deps.clock.now_ms();
        let run = record.run.clone();
        storage
            .transaction(caller(), Lane::Entities, move |u| {
                let scope = RequestScope::of(&caller(), &request.key)?;
                u.store_request_key(&scope, "run.start", &hash, &run, now)
            })
            .await
            .unwrap();

        let intent = if episode == 2 {
            // This entry has never been sent to the live owner. Pass the same opaque
            // traversal supplied by the real spool through claim admission.
            runtime_spool.persist(record.clone()).await.unwrap();
            assert_eq!(writes.submits.load(Ordering::SeqCst), 0);
            assert!(runtime.finish.workspace_intent(&record.run).await.is_none());
            assert_eq!(
                corpus_footprint(storage.as_ref(), record).await.0.as_ref(),
                Some(lease)
            );
            let admission = runtime.admit_claim();
            tokio::pin!(admission);
            tokio::select! {
                call = calls.recv() => assert_eq!(call, Some(1)),
                result = &mut admission => panic!("replay returned before checked disposal: {result:?}"),
            }
            let intent = runtime.finish.workspace_intent(&record.run).await.unwrap();
            assert!(ack.traversed.lock().unwrap().contains(&record.run));
            assert!(runtime.continuations.disposals.holds(lease, &intent));
            assert_eq!(
                storage
                    .read(caller())
                    .await
                    .unwrap()
                    .read_intent(intent.id)
                    .await
                    .unwrap(),
                Some(intent.clone())
            );
            assert!(
                !runtime_spool
                    .select_exact(record.clone())
                    .await
                    .unwrap()
                    .is_some()
            );
            workspace.release_first.notify_one();
            let cut = cut.as_ref().unwrap();
            tokio::select! {
                () = cut.entered.notified() => {}
                result = &mut admission => panic!("replay returned without confirming the disposal commit: {result:?}"),
            }
            assert!(runtime.continuations.disposals.holds(lease, &intent));
            assert_eq!(
                runtime.finish.workspace_intent(&record.run).await.as_ref(),
                Some(&intent)
            );
            let view = storage.read(caller()).await.unwrap();
            assert!(
                view.read_intent(intent.id)
                    .await
                    .unwrap()
                    .unwrap()
                    .done_at
                    .is_some()
            );
            drop(view);
            cut.release.notify_one();
            drop(admission.await.unwrap().expect("fresh replay disposed"));
            assert!(runtime.finish.workspace_intent(&record.run).await.is_none());
            assert!(matches!(
                runtime.resolve_disposal(&record.run, intent.id).await,
                Err(Error::Store(StoreError::StaleEpoch))
            ));
            assert!(!workspace.path.exists());
            completions += 1;
            intent
        } else {
            let mut settlement = tokio::spawn({
                let runtime = runtime.clone();
                let record = record.clone();
                let lease = lease.clone();
                async move {
                    let _guard = runtime.serial.lock().await;
                    settle_completed(
                        &runtime.deps,
                        &runtime.finish,
                        &runtime.continuations.disposals,
                        lease,
                        Ok(Effects {
                            branch: None,
                            approved: true,
                            remove: true,
                        }),
                        record,
                        Collector::default(),
                    )
                    .await
                }
            });
            let recovery = runtime.recover_startup();
            tokio::pin!(recovery);
            if episode == 1 {
                ack.entered.notified().await;
                assert!(futures::poll!(&mut recovery).is_pending());
                assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
                assert!(runtime.finish.workspace_intent(&record.run).await.is_some());
                assert!(workspace.path.is_dir());
                assert_eq!(writes.executes.load(Ordering::SeqCst), 1);
                ack.release.notify_one();
                ack.retry_refused.notified().await;
                let intent = runtime.finish.workspace_intent(&record.run).await.unwrap();
                assert!(runtime.continuations.disposals.holds(lease, &intent));
                assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
                assert!(calls.try_recv().is_err());
                assert_eq!(writes.executes.load(Ordering::SeqCst), 1);
            }
            if let Some(cut) = cut.as_ref().filter(|cut| cut.finish) {
                for readback in 1..=cut.refusals + 1 {
                    tokio::select! {
                        () = cut.entered.notified() => {}
                        call = calls.recv() => panic!("R2 e{episode}: cleanup {call:?} before readback {readback}"),
                        result = &mut settlement => panic!("R2 e{episode}: settled before readback {readback}: {result:?}"),
                    }
                    assert!(futures::poll!(&mut recovery).is_pending());
                    assert_eq!(cut.readbacks.load(Ordering::SeqCst), readback);
                    assert_eq!(writes.submits.load(Ordering::SeqCst), 1);
                    assert!(runtime.finish.holds_unconfirmed_finish(record).await);
                    assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
                    if episode == 3 {
                        let before_tick = tokio::time::Instant::now();
                        tokio::time::pause();
                        tokio::time::advance(std::time::Duration::from_millis(101)).await;
                        assert!(
                            tokio::time::Instant::now() - before_tick
                                >= std::time::Duration::from_millis(101)
                        );
                        assert!(futures::poll!(&mut recovery).is_pending());
                        assert_eq!(writes.submits.load(Ordering::SeqCst), 1);
                        assert_eq!(writes.executes.load(Ordering::SeqCst), 1);
                        assert_eq!(cut.readbacks.load(Ordering::SeqCst), readback);
                        assert!(runtime.finish.holds_unconfirmed_finish(record).await);
                        tokio::time::resume();
                        eprintln!("R2 e3: injected retry tick kept the same unconfirmed attempt");
                    }
                    let (held, run, task) = corpus_footprint(storage.as_ref(), record).await;
                    if episode == 4 {
                        assert_eq!(held.as_ref(), Some(lease));
                        assert_eq!((&run, &task), (before_run, before_task));
                    } else {
                        assert!(held.is_none());
                        assert_eq!(run.revision, before_run.revision.next().unwrap());
                        assert_eq!(task.revision, before_task.revision.next().unwrap());
                    }
                    eprintln!(
                        "R2 e{episode}: recovery waiting at readback {readback}, epoch {}, lease present={}",
                        lease.epoch,
                        held.is_some()
                    );
                    cut.release.notify_one();
                }
            }
            if episode == 1 {
                let duplicate = runtime.dispatch(offer());
                tokio::pin!(duplicate);
                // Keep the fallback timer from advancing while the real request-key
                // replay wakes the still-pending exact acknowledgement retry.
                tokio::time::pause();
                let frozen = tokio::time::Instant::now();
                let deadline = std::time::Instant::now() + R2_OUTER;
                let job = loop {
                    if let std::task::Poll::Ready(job) = futures::poll!(&mut duplicate) {
                        break job.unwrap();
                    }
                    assert!(
                        std::time::Instant::now() < deadline,
                        "D5b: request-key replay did not return"
                    );
                    tokio::task::yield_now().await;
                };
                let result = job.wait().await.unwrap();
                assert!(
                    matches!(result.as_ref(), Ok(Outcome::Replay(Some(run))) if run == &record.run)
                );
                loop {
                    if let Ok(call) = calls.try_recv() {
                        assert_eq!(call, 1);
                        break;
                    }
                    assert!(
                        std::time::Instant::now() < deadline,
                        "D5b: duplicate did not retry exact acknowledgement while fallback was frozen"
                    );
                    tokio::task::yield_now().await;
                }
                assert_eq!(tokio::time::Instant::now(), frozen);
                tokio::time::resume();
                eprintln!(
                    "R2 e1: duplicate woke exact acknowledgement, fallback clock stayed fixed"
                );
            } else {
                tokio::select! {
                    call = calls.recv() => assert_eq!(call, Some(1)),
                    result = &mut settlement => panic!("R2 e{episode}: returned before cleanup: {result:?}"),
                }
            }
            let intent = runtime.finish.workspace_intent(&record.run).await.unwrap();
            assert!(runtime.continuations.disposals.holds(lease, &intent));
            assert!(futures::poll!(&mut recovery).is_pending());
            if episode == 5 {
                assert!(workspace.path.is_dir());
                let duplicate = runtime
                    .dispatch(offer())
                    .await
                    .unwrap()
                    .wait()
                    .await
                    .unwrap();
                assert!(
                    matches!(duplicate.as_ref(), Ok(Outcome::Replay(Some(run))) if run == &record.run)
                );
            }
            workspace.release_first.notify_one();
            if let Some(cut) = cut.as_ref().filter(|cut| !cut.finish) {
                cut.entered.notified().await;
                assert!(!settlement.is_finished());
                assert!(runtime.continuations.disposals.holds(lease, &intent));
                assert_eq!(
                    runtime.finish.workspace_intent(&record.run).await.as_ref(),
                    Some(&intent)
                );
                let view = storage.read(caller()).await.unwrap();
                assert!(
                    view.read_intent(intent.id)
                        .await
                        .unwrap()
                        .unwrap()
                        .done_at
                        .is_some()
                );
                cut.release.notify_one();
            }
            assert!(matches!(
                settlement.await.unwrap(),
                Ok(Outcome::Finished(Disposition::Committed))
            ));
            deliveries += 1;
            completions += 1;
            if episode == 7 {
                let report = recovery.await.unwrap();
                assert_eq!(report.restart_remaining, 0);
                assert!(report.finish.claims_allowed());
                eprintln!(
                    "R2 e7: the waiting startup admission entered real recovery after settlement"
                );
            }
            assert!(
                runtime.finish.workspace_intent(&record.run).await.is_none(),
                "R2 e{episode}: exact ticket still held after completion"
            );
            assert!(!runtime.continuations.disposals.holds(lease, &intent));
            assert!(!workspace.path.exists());
            assert_eq!(
                workspace.calls.load(Ordering::SeqCst),
                1 + usize::from(episode == 5)
            );
            intent
        };
        let physical_finishes = 1 + usize::from(episode == 4);
        {
            let footprints = writes.finish_footprints.lock().unwrap();
            assert_eq!(
                footprints.len(),
                physical_finishes,
                "R2 e{episode}: executing finish count"
            );
            assert_eq!(&footprints[0].0, lease);
            if episode == 4 {
                assert_eq!(footprints[0], footprints[1]);
            }
        }
        finish_callbacks += physical_finishes;
        let expected_writes = physical_finishes + 1;
        assert_eq!(
            writes.submits.load(Ordering::SeqCst),
            expected_writes,
            "R2 e{episode}: unexpected submission"
        );
        assert_eq!(writes.executes.load(Ordering::SeqCst), expected_writes);
        if let Some(cut) = &cut {
            assert_eq!(*cut.answers.lock().unwrap(), [episode != 4]);
        }
        let duplicate = runtime
            .dispatch(offer())
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(matches!(duplicate.as_ref(), Ok(Outcome::Replay(Some(run))) if run == &record.run));
        drop(
            runtime
                .admit_claim()
                .await
                .unwrap()
                .expect("duplicate claim offer inert"),
        );
        assert_eq!(
            writes.submits.load(Ordering::SeqCst),
            expected_writes,
            "R2 e{episode}: unexpected submission"
        );
        assert_eq!(writes.executes.load(Ordering::SeqCst), expected_writes);

        finished.push(intent);
        for (i, (offered, (original_lease, original_run, original_task))) in
            corpus.iter().enumerate()
        {
            let (held, run, task) = corpus_footprint(storage.as_ref(), offered).await;
            assert!(spool.select_exact(offered.clone()).await.unwrap().is_none());
            let ticket = runtime.finish.workspace_intent(&offered.run).await;
            if let Some(intent) = finished.get(i) {
                assert!(held.is_none());
                assert_eq!(run.revision, original_run.revision.next().unwrap());
                assert_eq!(task.revision, original_task.revision.next().unwrap());
                assert!(
                    matches!(run.entity, Entity::Run(run) if run.status == RunStatus::Succeeded)
                );
                assert!(
                    matches!(task.entity, Entity::Task(task) if task.status == TaskStatus::Done)
                );
                let view = storage.read(caller()).await.unwrap();
                let durable = view.read_intent(intent.id).await.unwrap().unwrap();
                assert_eq!(
                    (durable.id, durable.created_at, &durable.payload),
                    (intent.id, intent.created_at, &intent.payload)
                );
                assert!(durable.done_at.is_some());
                assert!(ticket.is_none());
                assert!(!cleanup.0[&offered.task].path.exists());
            } else {
                assert_eq!(held.as_ref(), original_lease.as_ref());
                assert_eq!((&run, &task), (original_run, original_task));
                assert!(ticket.is_none());
            }
        }
        let selected = ack.acknowledged.lock().unwrap().clone();
        let expected: Vec<_> = corpus[..episode]
            .iter()
            .map(|(record, _)| record.run.clone())
            .collect();
        assert_eq!(selected, expected);
        eprintln!(
            "R2 e{episode}: retained/retired corpus checked, epoch {}, callbacks {finish_callbacks}, delivered {deliveries}, completed {completions}, acknowledgements {}",
            lease.epoch,
            selected.len()
        );
    }
    assert_eq!((finish_callbacks, deliveries, completions), (8, 6, 7));
    assert_eq!(ack.attempts.load(Ordering::SeqCst), 9);
    assert_eq!(ack.removals.load(Ordering::SeqCst), 7);
    assert_eq!(*ack.traversed.lock().unwrap(), [corpus[1].0.run.clone()]);
    assert_eq!(ack.publications.load(Ordering::SeqCst), 7);
    assert_eq!(std::fs::read(&canary).unwrap(), b"untouched");
    assert!(!runtime.continuations.disposals.pending());
    let view = storage.read(caller()).await.unwrap();
    assert_eq!(view.read_totals().await.unwrap().runs, 7);
    assert!(view.read_leases().await.unwrap().is_empty());
    drop(view);
    runtime.shutdown().await;
    drop(runtime);
    drop(router);
    drop(storage);
    assert_skipped_landing(sql, corpus.len()).await;
}

#[tokio::test]
async fn startup_replay_disposes_the_checked_workspace_after_reopening_file_storage() {
    let workspace = BoundFixture::new();
    workspace.init_git();
    let file = Fixture::new("file").await;
    let deps = elapsed_stop::dependencies_for(&file, workspace.root.path()).await;
    let stage = stage_workspace_finish(&deps, "run_replay", "tsk_replay", "agt_replay").await;
    let unrelated = disposal_record_for(
        file.storage.as_ref(),
        "p",
        "run_other",
        "tsk_other",
        "agt_other",
    )
    .await;
    let unrelated_before = corpus_footprint(file.storage.as_ref(), &unrelated).await;
    let spool = disposal_test_spool(&file).await;
    spool.persist(stage.record.clone()).await.unwrap();

    let reopen = || reopen_disposal_file_storage(&file);
    let runtime = Runtime::new(
        deps.rebound(reopen()),
        spool.clone(),
        stage.record.lineage.clone(),
    )
    .unwrap();
    let report = runtime.recover_startup().await.unwrap();
    assert!(report.finish.claims_allowed());
    assert_eq!(report.restart_remaining, 1);
    assert_eq!(report.pending_disposals, 0);
    assert!(!stage.path.exists());
    assert!(
        spool
            .select_exact(stage.record.clone())
            .await
            .unwrap()
            .is_none()
    );
    let storage = reopen();
    let snapshot = storage.read(caller()).await.unwrap();
    let intent = snapshot.read_intent(1).await.unwrap().unwrap();
    assert_eq!(
        intent.payload,
        orch_core::store::intents::IntentPayload::WorkspaceRemove {
            task: stage.record.task.clone()
        }
    );
    assert!(intent.done_at.is_some());
    assert_eq!(
        corpus_footprint(storage.as_ref(), &unrelated).await,
        unrelated_before
    );
    runtime.shutdown().await;
    drop(runtime);

    let restarted =
        Runtime::new(deps.rebound(reopen()), spool, stage.record.lineage.clone()).unwrap();
    assert_eq!(restarted.recover_startup().await.unwrap().finish.removed, 0);
    let snapshot = storage.read(caller()).await.unwrap();
    assert_eq!(snapshot.read_intent(intent.id).await.unwrap(), Some(intent));
    assert_eq!(
        corpus_footprint(storage.as_ref(), &unrelated).await,
        unrelated_before
    );
    restarted.shutdown().await;
}

#[tokio::test]
async fn startup_replay_refuses_a_changed_attempt_before_workspace_cleanup() {
    tokio::time::timeout(R2_OUTER, async {
        let fixture = BoundFixture::new();
        fixture.init_git();
        let file = Fixture::new("file").await;
        let deps = elapsed_stop::dependencies_for(&file, fixture.root.path()).await;
        let stage = stage_workspace_finish(&deps, "run_replay", "tsk_replay", "agt_replay").await;
        let unrelated = disposal_record_for(
            file.storage.as_ref(), "p", "run_other", "tsk_other", "agt_other",
        ).await;
        let unrelated_before = corpus_footprint(file.storage.as_ref(), &unrelated).await;
        let barrier = Arc::new(AckBarrier {
            hold_ack_retry_return: true,
            ..Default::default()
        });
        let spool = Arc::new(AckSpool {
            inner: disposal_test_spool(&file).await,
            barrier: barrier.clone(),
        });
        spool.persist(stage.record.clone()).await.unwrap();
        let runtime = Runtime::new(deps, spool.clone(), stage.record.lineage.clone()).unwrap();
        let mut recovery = std::pin::pin!(runtime.recover_startup());
        tokio::select! {
            () = barrier.return_held.notified() => {}
            report = &mut recovery => panic!("startup returned before replay acknowledgement: {report:?}"),
        }
        let intent = runtime.finish.workspace_intent(&stage.record.run).await.unwrap();
        let task_id = stage.record.task.clone();
        file.storage.transaction(caller(), Lane::Entities, move |unit| {
            let row = unit.get(EntityKind::Task, &task_id)?.unwrap();
            let Entity::Task(mut task) = row.entity else { unreachable!() };
            task.attempts += 1;
            unit.update(Entity::Task(task), row.revision)
        }).await.unwrap();
        barrier.return_release.notify_one();
        let report = recovery.await.unwrap();
        assert!(report.finish.recovery_required);
        assert!(!report.finish.claims_allowed());
        assert_eq!(report.restart_remaining, 1);
        assert!(stage.path.is_dir());
        assert!(runtime.continuations.disposals.holds(&stage.lease, &intent));
        assert_eq!(runtime.finish.workspace_intent(&stage.record.run).await.as_ref(), Some(&intent));
        let view = file.storage.read(caller()).await.unwrap();
        assert_eq!(view.read_intent(intent.id).await.unwrap(), Some(intent));
        assert_eq!(corpus_footprint(file.storage.as_ref(), &unrelated).await, unrelated_before);
        runtime.shutdown().await;
    }).await.expect("startup replay test deadline");
}

#[derive(Default)]
struct NativeEpisode(std::sync::Mutex<Option<Arc<E7Gate>>>);

impl NativeEpisode {
    fn select(&self, gate: Arc<E7Gate>) {
        *self.0.lock().unwrap() = Some(gate);
    }

    fn selected(&self) -> Option<Arc<E7Gate>> {
        self.0.lock().unwrap().clone()
    }
}

struct NativeCorpusStorage {
    inner: Arc<dyn Storage>,
    episode: Arc<NativeEpisode>,
}

#[async_trait::async_trait]
impl Storage for NativeCorpusStorage {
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
        if let Some(gate) = self.episode.selected() {
            E7Storage {
                inner: self.inner.clone(),
                gate,
            }
            .write_daemon_owned(caller, lane, work, evidence)
            .await
        } else {
            self.inner
                .write_daemon_owned(caller, lane, work, evidence)
                .await
        }
    }
}

struct NativeCorpusWorkspace {
    inner: Arc<dyn TaskWorkspaceManager>,
    episode: Arc<NativeEpisode>,
}

#[async_trait::async_trait]
impl TaskWorkspaceManager for NativeCorpusWorkspace {
    async fn prepare_for_task(
        &self,
        task: &Task,
        agent: &Agent,
        config: &OrchestratorConfig,
    ) -> orch_core::Result<LocalWorkspace> {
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
    ) -> orch_core::Result<MergeResult> {
        self.inner.merge_back_for_task(task, branch).await
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        match self.episode.selected() {
            Some(gate) => {
                E7Workspace {
                    inner: self.inner.clone(),
                    gate,
                }
                .cleanup_for_task(task, branch)
                .await
            }
            None if task == "tsk_join_e2" => self.inner.cleanup_for_task(task, branch).await,
            None => panic!("cleanup owns the selected episode"),
        }
    }
}

#[tokio::test]
async fn bound_r2_native_seven_episodes_and_outbound_b6_contest() {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let fixture = BoundFixture::new();
    fixture.init_git();
    let canary = fixture.root.path().join("outside-r2");
    std::fs::write(&canary, b"outside").unwrap();
    let episode = Arc::new(NativeEpisode::default());
    let ack = Arc::new(AckBarrier {
        refusals: 2,
        ..Default::default()
    });
    let installed = Arc::new(std::sync::OnceLock::new());
    *fixture.probe.install.lock().unwrap() = Some(Box::new({
        let episode = episode.clone();
        let ack = ack.clone();
        let spool = installed.clone();
        move |deps, inner| {
            deps.storage = Arc::new(NativeCorpusStorage {
                inner: deps.storage.clone(),
                episode: episode.clone(),
            });
            deps.workspace = Arc::new(NativeCorpusWorkspace {
                inner: deps.workspace.clone(),
                episode,
            });
            let observed = Arc::new(ObservedFinishSpool {
                inner: Arc::new(AckSpool {
                    inner,
                    barrier: ack,
                }),
                submissions: AtomicUsize::new(0),
            });
            assert!(spool.set(observed.clone()).is_ok());
            observed
        }
    }));
    let (owner, writer) = fixture.build(None).await;
    let spool = installed.get().unwrap().clone();
    drop(installed);
    let spool_dir = fixture.root.path().join("data/spool/finish");
    let unknown = spool_dir.join("unrelated.keep");
    std::fs::write(&unknown, b"unrelated").unwrap();
    let command_episode = episode.clone();
    let command_ack = ack.clone();
    let outbound = owner.outbound.clone();
    let probe = fixture.probe.clone();
    let scenario = AssertUnwindSafe(at_bound_runtime(
        &owner.lifecycle,
        &fixture.probe,
        move |runtime, done| {
            Box::pin(async move {
                let corpus = JoinedR2 {
                    episode: command_episode,
                    ack: command_ack,
                };
                let report = corpus
                    .run(
                        runtime,
                        Some(writer),
                        spool,
                        spool_dir,
                        Some((&outbound, &probe)),
                    )
                    .await;
                let _ = done.send(report);
            })
        },
    ))
    .catch_unwind();
    let outcome = tokio::time::timeout(R2_OUTER, scenario).await;
    if let Some(gate) = episode.selected() {
        gate.evidence_release.add_permits(4);
        gate.cleanup_release.add_permits(4);
    }
    ack.release.notify_one();
    owner.peer.shutdown().await;
    owner.lifecycle.shutdown().await;
    assert_eq!(std::fs::read(&canary).unwrap(), b"outside");
    assert_eq!(std::fs::read(&unknown).unwrap(), b"unrelated");
    fixture.close(owner).await;
    let report = outcome
        .expect("composed R2 watchdog")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
    assert_eq!(report.restart_remaining, 0);
    assert!(report.finish.claims_allowed());
}

type B6Outbound<'a> = (
    &'a super::super::super::super::outbound::Outbound,
    &'a BoundProbe,
);

struct JoinedR2 {
    episode: Arc<NativeEpisode>,
    ack: Arc<AckBarrier>,
}

impl JoinedR2 {
    async fn run(
        &self,
        runtime: &Runtime,
        writer: Option<CommitControl>,
        spool: Arc<ObservedFinishSpool>,
        spool_dir: PathBuf,
        peer: Option<B6Outbound<'_>>,
    ) -> Report {
        let corpus = self;
        let adapter = if writer.is_some() {
            "physical SQLite"
        } else {
            "FileStorage response simulation"
        };
        let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
        *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new({
            let observed = observed.clone();
            move |event| observed.lock().unwrap().push(event)
        }));
        let mut totals = [0; 3];
        let mut runs = Vec::new();
        let mut e2 = None;
        for number in 1..7 {
            eprintln!("R2 {adapter}: enter episode e{number}");
            let run = format!("run_join_e{number}");
            if number == 2 {
                let before = observed.lock().unwrap().len();
                let gate = native_episode_gate(2);
                corpus.episode.select(gate.clone());
                let fresh =
                    stage_workspace_finish(&runtime.deps, &run, "tsk_join_e2", "agt_join_e2").await;
                select_native_finish(&gate, &fresh, writer.as_ref());
                let ticket = replay_staged_e2(runtime, &spool, &fresh, Some(&gate)).await;
                assert!(matches!(
                    &observed.lock().unwrap()[before..],
                    [crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent::Forgot(run, id)]
                        if run == &fresh.record.run && *id == ticket.id
                ));
                assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
                assert_eq!(gate.completions.load(Ordering::SeqCst), 1);
                assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 1);
                totals[2] += 1;
                verify_native_terminal(runtime, &fresh).await;
                e2 = Some((fresh.record, ticket, fresh.path));
                totals[0] += 1;
            } else {
                let gate = native_episode_gate(number);
                corpus.episode.select(gate.clone());
                let mut stage = stage_workspace_finish(
                    &runtime.deps,
                    &run,
                    &format!("tsk_join_e{number}"),
                    &format!("agt_join_e{number}"),
                )
                .await;
                if number == 4 {
                    seed_native_r2_collector(runtime, &mut stage).await;
                }
                select_native_finish(&gate, &stage, writer.as_ref());
                let offset = observed.lock().unwrap().len();
                let peer = if number == 3 { peer } else { None };
                let ticket =
                    native_live_episode(runtime, &spool, &corpus.ack, &gate, &stage, number, peer)
                        .await;
                let (deliveries, forgets) = {
                    let events = observed.lock().unwrap();
                    check_native_episode_events(&events[offset..], &stage.record, ticket.id, number)
                };
                if number == 4 {
                    assert_eq!(deliveries, 1);
                    eprintln!(
                        "S5 {adapter}: observed {deliveries} internal B7 before durable event readback"
                    );
                    check_native_r2_collector(runtime, &stage).await;
                }
                let events = observed.lock().unwrap();
                if number == 5 {
                    crate::orchestrator::lifecycle_v2::finish::check_joined_h2(
                        &events[offset..],
                        &stage.record,
                        ticket.id,
                        "joined-r2-start-5",
                    );
                }
                let executions = gate.executes.load(Ordering::SeqCst);
                assert_eq!(
                    executions,
                    if number == 4 { 2 } else { 1 },
                    "R2 e{number} finish callback count"
                );
                assert_eq!(gate.completions.load(Ordering::SeqCst), 1);
                assert_eq!(
                    gate.cleanup_calls.load(Ordering::SeqCst),
                    if number == 5 { 2 } else { 1 }
                );
                totals[0] += executions;
                totals[1] += deliveries;
                totals[2] += forgets;
            }
            runs.push(run);
            if let Some((record, ticket, path)) = &e2 {
                assert!(runtime.finish.workspace_intent(&record.run).await.is_none());
                assert!(!path.exists());
                let view = runtime.deps.storage.read(caller()).await.unwrap();
                assert_eq!(
                    view.read_intent(ticket.id).await.unwrap().as_ref(),
                    Some(ticket)
                );
            }
            assert_eq!(*corpus.ack.acknowledged.lock().unwrap(), runs);
            assert_eq!(corpus.ack.publications.load(Ordering::SeqCst), number);
            if number == 3 {
                let before = runtime
                    .deps
                    .storage
                    .read(caller())
                    .await
                    .unwrap()
                    .read_totals()
                    .await
                    .unwrap();
                let report = runtime.recover_startup().await.unwrap();
                assert_eq!(report.restart_remaining, 0);
                assert!(report.finish.claims_allowed());
                let view = runtime.deps.storage.read(caller()).await.unwrap();
                assert_eq!(view.read_totals().await.unwrap(), before);
                assert_eq!(*corpus.ack.acknowledged.lock().unwrap(), runs);
                assert_eq!(corpus.ack.publications.load(Ordering::SeqCst), number);
            }
        }

        let gate = Arc::new(E7Gate::new());
        corpus.episode.select(gate.clone());
        let report = finish_staged_e7(
            runtime,
            gate.clone(),
            writer,
            spool,
            spool_dir,
            Arc::new(std::sync::Mutex::new(Vec::new())),
            e2.expect("e2 completed its exact ticket"),
        )
        .await;
        totals[0] += gate.executes.load(Ordering::SeqCst);
        totals[1] += 1; // The guarded e7 transcript checks its sole actual B7.
        totals[2] += gate.completions.load(Ordering::SeqCst);
        runs.push("run_join_e7".into());
        assert_eq!(*corpus.ack.traversed.lock().unwrap(), ["run_join_e2"]);
        assert_eq!(*corpus.ack.acknowledged.lock().unwrap(), runs);
        assert_eq!(corpus.ack.publications.load(Ordering::SeqCst), 7);
        assert_eq!(corpus.ack.removals.load(Ordering::SeqCst), 7);
        assert_eq!(corpus.ack.attempts.load(Ordering::SeqCst), 9);
        assert_eq!(
            *corpus.ack.attempted.lock().unwrap(),
            [runs[0].clone(), runs[0].clone()]
                .into_iter()
                .chain(runs)
                .collect::<Vec<_>>()
        );
        assert_eq!(totals, [8, 6, 7]);
        eprintln!(
            "R2 {adapter}: seven distinct publications; {} finish callbacks, {} B7 deliveries, {} B9 completions, 7 removals in 9 attempts",
            totals[0], totals[1], totals[2]
        );
        report
    }
}

#[tokio::test]
async fn join_r2_file_port_matches_seven_episode_retirement() {
    exercise_file_r2(false).await;
}

#[tokio::test]
async fn file_r3_original_recovery_waits_through_disposal_and_succeeds() {
    exercise_file_r2(true).await;
}

async fn exercise_file_r2(recovery_only: bool) {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let workspace = BoundFixture::new();
    workspace.init_git();
    let canary = workspace.root.path().join("outside-r2-file");
    std::fs::write(&canary, b"outside").unwrap();
    let file = Fixture::new("file").await;
    let lineage = file_lineage(&file).await;
    let mut deps = elapsed_stop::dependencies_for(&file, workspace.root.path()).await;
    let corpus = JoinedR2 {
        episode: Default::default(),
        ack: Arc::new(AckBarrier {
            refusals: if recovery_only { 0 } else { 2 },
            ..Default::default()
        }),
    };
    deps.storage = Arc::new(NativeCorpusStorage {
        inner: deps.storage.clone(),
        episode: corpus.episode.clone(),
    });
    deps.workspace = Arc::new(NativeCorpusWorkspace {
        inner: deps.workspace.clone(),
        episode: corpus.episode.clone(),
    });
    let spool = Arc::new(ObservedFinishSpool {
        inner: Arc::new(AckSpool {
            inner: disposal_test_spool(&file).await,
            barrier: corpus.ack.clone(),
        }),
        submissions: AtomicUsize::new(0),
    });
    let spool_dir = file.root.path().join("finish-data/spool/finish");
    let unknown = spool_dir.join("unrelated.keep");
    std::fs::write(&unknown, b"unrelated").unwrap();
    let runtime = Runtime::new(deps, spool.clone(), lineage).unwrap();
    let scenario = AssertUnwindSafe(async {
        if recovery_only {
            let fresh = staged_e2(&runtime, &spool).await;
            let gate = Arc::new(E7Gate::new());
            corpus.episode.select(gate.clone());
            finish_staged_e7(
                &runtime,
                gate,
                None,
                spool,
                spool_dir,
                Default::default(),
                fresh,
            )
            .await
        } else {
            corpus.run(&runtime, None, spool, spool_dir, None).await
        }
    })
    .catch_unwind();
    let outcome = tokio::time::timeout(R2_OUTER, scenario).await;
    if let Some(gate) = corpus.episode.selected() {
        gate.evidence_release.add_permits(4);
        gate.cleanup_release.add_permits(4);
    }
    corpus.ack.release.notify_one();
    runtime.shutdown().await;
    assert_eq!(std::fs::read(&canary).unwrap(), b"outside");
    assert_eq!(std::fs::read(&unknown).unwrap(), b"unrelated");
    let report = outcome
        .expect("FileStorage R2 watchdog")
        .unwrap_or_else(|panic| std::panic::resume_unwind(panic));
    assert_eq!(report.restart_remaining, 0);
    assert!(report.finish.claims_allowed());
}

async fn file_lineage(file: &Fixture) -> String {
    file.storage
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
        .unwrap()
}

fn native_episode_gate(number: usize) -> Arc<E7Gate> {
    let fault = match number {
        3 | 6 => Some(CommitFault::CommittedUnknown),
        4 => Some(CommitFault::RolledBackUnknown),
        _ => None,
    };
    Arc::new(E7Gate {
        fault,
        fault_completion: number == 6,
        evidence_refusals: if matches!(number, 3 | 4) { 2 } else { 0 },
        cleanup_refusals: usize::from(number == 5),
        ..E7Gate::new()
    })
}

fn select_native_finish(
    gate: &E7Gate,
    stage: &StagedWorkspaceFinish,
    writer: Option<&CommitControl>,
) {
    assert!(
        gate.selection
            .set(E7Finish {
                record: stage.record.clone(),
                lease: stage.lease.clone(),
                run: stage.run.clone(),
                task: stage.task.clone(),
                authority: writer.cloned(),
            })
            .is_ok()
    );
}

async fn verify_native_terminal(runtime: &Runtime, stage: &StagedWorkspaceFinish) {
    let view = runtime.deps.storage.read(caller()).await.unwrap();
    assert!(view.read_lease(&stage.record.task).await.unwrap().is_none());
    let run = view
        .get(EntityKind::Run, &stage.record.run)
        .await
        .unwrap()
        .unwrap();
    let task = view
        .get(EntityKind::Task, &stage.record.task)
        .await
        .unwrap()
        .unwrap();
    assert_eq!(run.revision, stage.run.revision.next().unwrap());
    assert_eq!(task.revision, stage.task.revision.next().unwrap());
    assert!(matches!(run.entity, Entity::Run(row) if row.status == stage.record.outcome.status));
    assert!(matches!(task.entity, Entity::Task(row) if row.status == TaskStatus::Done));
    assert_eq!(
        view.read_run_usage(&stage.record.run)
            .await
            .unwrap()
            .as_ref(),
        Some(&stage.record.usage)
    );
}

fn check_native_episode_events(
    events: &[crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent],
    record: &FinishRecord,
    intent: u64,
    number: usize,
) -> (usize, usize) {
    use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent::*;
    let deliveries = events
        .iter()
        .filter(|event| matches!(event, SettlementConsumed(body) if body == record))
        .count();
    let forgets = events
        .iter()
        .filter(|event| matches!(event, Forgot(run, id) if run == &record.run && *id == intent))
        .count();
    assert_eq!((deliveries, forgets), (1, 1));
    assert!(matches!(events.first(), Some(Published(body)) if body == record));
    assert!(matches!(events.last(), Some(Forgot(run, id)) if run == &record.run && *id == intent));
    if number == 1 {
        assert!(matches!(events, [
            Published(body), SettlementConsumed(delivered), Ack(_, Err(FinishFailure::Spool(_))),
            CoordinatorReturn(_, Err(FinishFailure::Spool(_))), AckRetry(_, _),
            Ack(_, Err(FinishFailure::Spool(_))), AckRetry(_, _), Ack(removed, Ok(())),
            AckRetryReturned(returned, id), Forgot(_, _),
        ] if [body, delivered, removed, returned].iter().all(|body| *body == record) && *id == intent));
    } else {
        assert!(matches!(events, [
            Published(body), SettlementConsumed(delivered), Ack(removed, Ok(())),
            CoordinatorReturn(returned, Ok(Disposition::Committed)), Forgot(_, _),
        ] if [body, delivered, removed, returned].iter().all(|body| *body == record)));
    }
    (deliveries, forgets)
}

pub(super) async fn store_retirement_start(
    runtime: &Runtime,
    record: &FinishRecord,
    key: &str,
) -> Dispatch {
    let offer = Dispatch {
        task: record.task.clone(),
        agent: record.agent.clone(),
        key: key.into(),
        explicit: false,
    };
    let scope = RequestScope::of(&caller(), &offer.key).unwrap();
    let hash = request_hash(&offer).unwrap();
    let run = record.run.clone();
    let now = runtime.deps.clock.now_ms();
    runtime
        .deps
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.store_request_key(&scope, "run.start", &hash, &run, now)
        })
        .await
        .unwrap();
    offer
}

async fn native_live_episode(
    runtime: &Runtime,
    spool: &ObservedFinishSpool,
    ack: &AckBarrier,
    gate: &E7Gate,
    stage: &StagedWorkspaceFinish,
    number: usize,
    peer: Option<B6Outbound<'_>>,
) -> orch_core::store::intents::Intent {
    let record = &stage.record;
    let storage = runtime.deps.storage.as_ref();
    let offer = if matches!(number, 1 | 3 | 4 | 5) {
        Some(store_retirement_start(runtime, record, &format!("joined-r2-start-{number}")).await)
    } else {
        None
    };

    let (returned, mut early_return) = oneshot::channel();
    let settlement = async {
        let _held = runtime.serial.lock().await;
        let result = settle_completed(
            &runtime.deps,
            &runtime.finish,
            &runtime.continuations.disposals,
            stage.lease.clone(),
            Ok(Effects {
                branch: stage.branch.clone(),
                approved: true,
                remove: true,
            }),
            record.clone(),
            Collector::default(),
        )
        .await;
        if number == 4 && matches!(result, Ok(Outcome::Finished(Disposition::Committed))) {
            assert!(
                !stage.path.exists(),
                "R2 e4 returned without retiring the exact worktree"
            );
            assert!(runtime.finish.workspace_intent(&record.run).await.is_none());
        }
        let _ = returned.send(());
        result
    };
    let controller = async {
        if number == 1 {
            ack.entered.notified().await;
            assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
            assert!(stage.path.is_dir());
            assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
            assert_eq!(ack.attempts.load(Ordering::SeqCst), 1);
            let intent = runtime.finish.workspace_intent(&record.run).await.unwrap();
            ack.release.notify_one();
            tokio::select! {
                _ = ack.retry_refused.notified() => {}
                _ = &mut early_return => missing_disposal_handoff(runtime, stage, gate).await,
            }
            assert_eq!(ack.attempts.load(Ordering::SeqCst), 2);
            assert!(runtime.continuations.disposals.holds(&stage.lease, &intent));
            if ack.hold_retry_success {
                let refused_at = ack.retry_refused_at.lock().unwrap().unwrap();
                tokio::select! {
                    _ = ack.retry_entered.notified() => {}
                    _ = tokio::time::sleep(super::super::HANG_GUARD) => {
                        let view = storage.read(caller()).await.unwrap();
                        assert_eq!(view.read_intent(intent.id).await.unwrap().as_ref(), Some(&intent));
                        assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
                        assert!(stage.path.is_dir());
                        assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 0);
                        panic!("D5a timer did not wake the retained exact acknowledgement");
                    }

                    _ = &mut early_return => missing_disposal_handoff(runtime, stage, gate).await,
                }
                assert!(refused_at.elapsed() >= std::time::Duration::from_millis(100));
                assert!(runtime.continuations.disposals.holds(&stage.lease, &intent));
                assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 0);
                assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
                ack.retry_release.notify_one();
            } else {
                check_live_replay(runtime, offer.clone().unwrap(), stage, gate, false).await;
            }
        }

        let claim_at_cleanup = Notify::new();
        let contest = async {
            if let Some((outbound, probe)) = peer {
                outbound_waits_at_b6(outbound, probe, runtime, gate, stage, &claim_at_cleanup)
                    .await;
            } else if number == 3 {
                let recovery = runtime.recover_startup();
                tokio::pin!(recovery);
                for readback in 1..=3 {
                    gate.evidence_entered.notified().await;
                    assert!(futures::poll!(&mut recovery).is_pending());
                    if readback == 1 {
                        offer_during_finish_readback(runtime, gate, stage).await;
                    }
                    check_committed_readback_hold(runtime, gate, stage, readback).await;
                    gate.evidence_release.add_permits(1);
                }
                let report = recovery.await.unwrap();
                assert_eq!(report.restart_remaining, 0);
                assert!(report.finish.claims_allowed());
                assert_eq!(
                    gate.terminal_reentries.load(Ordering::SeqCst),
                    0,
                    "e3 original same-Runtime recovery reentered the retired writer"
                );
            } else if number == 4 {
                let recovery = runtime.recover_startup();
                tokio::pin!(recovery);
                for read in 1..=3 {
                    tokio::select! {
                        _ = gate.evidence_entered.notified() => {}
                        _ = gate.retried_finish.notified() => {
                            panic!("R2 e4 retried before both refusals and the real absence readback");
                        }
                    }
                    assert!(
                        futures::poll!(&mut recovery).is_pending(),
                        "e4 recovery admitted before exact absence and retry"
                    );
                    assert_eq!(
                        gate.evidence.load(Ordering::SeqCst),
                        read,
                        "e4 must observe both refusals and the real absence readback"
                    );
                    assert_eq!(
                        gate.refused_evidence.load(Ordering::SeqCst),
                        read - 1,
                        "e4 evidence refusal transcript"
                    );
                    assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
                    assert!(runtime.finish.holds_unconfirmed_finish(record).await);
                    assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
                    assert_eq!(
                        corpus_footprint(storage, record).await,
                        (
                            Some(stage.lease.clone()),
                            stage.run.clone(),
                            stage.task.clone()
                        )
                    );
                    assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 0);
                    gate.evidence_release.add_permits(1);
                }
                let report = recovery.await.unwrap();
                assert_eq!(report.restart_remaining, 0);
                assert!(report.finish.claims_allowed());
                assert_eq!(gate.executes.load(Ordering::SeqCst), 2);
                assert_eq!(gate.terminal_reentries.load(Ordering::SeqCst), 0);
            }
        };
        let cleanup = async {
            tokio::select! {
                _ = gate.cleanup_entered.notified() => {}
                _ = &mut early_return => missing_disposal_handoff(runtime, stage, gate).await,
            }
            let intent = runtime.finish.workspace_intent(&record.run).await.unwrap();
            assert!(runtime.continuations.disposals.holds(&stage.lease, &intent));
            if number == 4 {
                assert!(matches!(
                    runtime.resolve_disposal(&record.run, intent.id + 1).await,
                    Err(Error::Store(StoreError::StaleEpoch))
                ));
                assert!(matches!(
                    runtime.resolve_disposal(&record.run, intent.id).await,
                    Err(Error::Stopped)
                ));
                assert_eq!(
                    runtime.finish.workspace_intent(&record.run).await.as_ref(),
                    Some(&intent),
                    "e4 lost original Owner ticket while checked disposal was held"
                );
                assert!(runtime.continuations.disposals.holds(&stage.lease, &intent));
                eprintln!(
                    "R2 e4: wrong ticket refused; exact resolution remained owned by held disposal"
                );
            }
            assert!(stage.path.is_dir());
            assert!(spool.select_exact(record.clone()).await.unwrap().is_none());
            assert_eq!(gate.completions.load(Ordering::SeqCst), 0);
            verify_native_terminal(runtime, stage).await;

            let (mut done, done_task) = {
                let view = storage.read(caller()).await.unwrap();
                assert_eq!(
                    view.read_intent(intent.id).await.unwrap().as_ref(),
                    Some(&intent)
                );
                let task = view
                    .get(EntityKind::Task, &record.task)
                    .await
                    .unwrap()
                    .unwrap();
                (intent.clone(), task)
            };
            done.done_at = Some(runtime.deps.clock.now_ms());
            assert!(
                gate.completion
                    .set(E7Completion {
                        before: intent.clone(),
                        after: done.clone(),
                        done_task
                    })
                    .is_ok()
            );
            if peer.is_some() {
                claim_at_cleanup.notified().await;
            }
            if number == 5 {
                check_live_replay(runtime, offer.clone().unwrap(), stage, gate, true).await;
                verify_native_terminal(runtime, stage).await;
            }
            gate.cleanup_release.add_permits(1);
            if number == 6 {
                gate.evidence_entered.notified().await;
                assert_eq!(gate.evidence.load(Ordering::SeqCst), 1);
                assert_eq!(gate.completions.load(Ordering::SeqCst), 1);
                assert!(!stage.path.exists());
                assert!(runtime.continuations.disposals.holds(&stage.lease, &intent));
                assert_eq!(
                    runtime.finish.workspace_intent(&record.run).await.as_ref(),
                    Some(&intent),
                    "D3a selected ticket disappeared before exact B9 evidence"
                );
                let view = storage.read(caller()).await.unwrap();
                assert_eq!(
                    view.read_intent(intent.id).await.unwrap().as_ref(),
                    Some(&done)
                );
                gate.evidence_release.add_permits(1);
            }
            done
        };
        let ((), done) = tokio::join!(contest, cleanup);
        done
    };
    let (result, done) = tokio::join!(settlement, controller);
    assert_eq!(
        gate.terminal_reentries.load(Ordering::SeqCst),
        0,
        "extra writer callback on the same terminal attempt"
    );
    assert!(
        matches!(result, Ok(Outcome::Finished(Disposition::Committed))),
        "{result:?}"
    );
    if let Some(offer) = offer {
        let footprint = corpus_footprint(storage, record).await;
        let publications = spool.submissions.load(Ordering::SeqCst);
        let attempts = ack.attempts.load(Ordering::SeqCst);
        let cleanup_calls = gate.cleanup_calls.load(Ordering::SeqCst);
        let callbacks = gate.executes.load(Ordering::SeqCst);
        let completions = gate.completions.load(Ordering::SeqCst);
        let replay = runtime
            .dispatch(offer)
            .await
            .unwrap_or_else(|error| {
                panic!("post-retirement replay refused the original start receipt: {error:?}")
            })
            .wait()
            .await
            .unwrap();
        assert!(
            matches!(replay.as_ref(), Ok(Outcome::Replay(Some(run))) if run == &record.run),
            "post-retirement replay lost the original start receipt"
        );
        assert_eq!(corpus_footprint(storage, record).await, footprint);
        assert_eq!(spool.submissions.load(Ordering::SeqCst), publications);
        assert_eq!(ack.attempts.load(Ordering::SeqCst), attempts);
        assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), cleanup_calls);
        assert_eq!(gate.executes.load(Ordering::SeqCst), callbacks);
        assert_eq!(gate.completions.load(Ordering::SeqCst), completions);
        assert_eq!(gate.terminal_reentries.load(Ordering::SeqCst), 0);
        eprintln!(
            "R2 e{number}: original start receipt replayed without another callback or cleanup"
        );
    }
    assert!(!stage.path.exists());
    assert!(!runtime.continuations.disposals.pending());
    assert!(runtime.finish.workspace_intent(&record.run).await.is_none());
    let view = storage.read(caller()).await.unwrap();
    assert_eq!(
        view.read_intent(done.id).await.unwrap().as_ref(),
        Some(&done)
    );
    done
}

async fn missing_disposal_handoff(
    runtime: &Runtime,
    stage: &StagedWorkspaceFinish,
    gate: &E7Gate,
) -> ! {
    let intent = runtime
        .finish
        .workspace_intent(&stage.record.run)
        .await
        .unwrap();
    let view = runtime.deps.storage.read(caller()).await.unwrap();
    assert_eq!(
        view.read_intent(intent.id).await.unwrap().as_ref(),
        Some(&intent)
    );
    assert!(stage.path.is_dir());
    assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 0);
    panic!("retirement returned with the original durable intent open and exact worktree intact");
}

/// Keep the fallback clock stationary while the accepted canonical replay wakes
/// the actual registered disposal. The wall deadline only detects a lost wake.
async fn check_live_replay(
    runtime: &Runtime,
    offer: Dispatch,
    stage: &StagedWorkspaceFinish,
    gate: &E7Gate,
    cleanup: bool,
) {
    use futures::FutureExt;
    tokio::time::pause();
    let frozen = tokio::time::Instant::now();
    let evidence = std::panic::AssertUnwindSafe(async {
        let limit = std::time::Instant::now() + super::super::HANG_GUARD;
        if cleanup {
            gate.cleanup_release.add_permits(1);
            while gate.delivered_cleanup_refusals.load(Ordering::SeqCst) == 0 {
                assert!(
                    std::time::Instant::now() < limit,
                    "first checked cleanup did not return its refusal"
                );
                tokio::task::yield_now().await;
            }
            let ticket = runtime
                .finish
                .workspace_intent(&stage.record.run)
                .await
                .unwrap();
            assert!(runtime.continuations.disposals.holds(&stage.lease, &ticket));
            assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 1);
        }
        let replay = runtime.dispatch(offer);
        tokio::pin!(replay);
        let job = loop {
            if let std::task::Poll::Ready(job) = futures::poll!(&mut replay) {
                break job.expect("exact canonical start replay was refused");
            }
            assert!(
                std::time::Instant::now() < limit,
                "exact start replay did not return"
            );
            tokio::task::yield_now().await;
        };
        let result = job.wait().await.unwrap();
        assert!(
            matches!(result.as_ref(), Ok(Outcome::Replay(Some(run))) if run == &stage.record.run)
        );
        eprintln!(
            "canonical replay returned original run {} with fallback clock held",
            stage.record.run
        );
        let expected_calls = if cleanup { 2 } else { 1 };
        while gate.cleanup_calls.load(Ordering::SeqCst) < expected_calls {
            assert!(
                std::time::Instant::now() < limit,
                "exact replay failed to wake live retirement"
            );
            tokio::task::yield_now().await;
        }
        assert_eq!(tokio::time::Instant::now(), frozen);
        assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), expected_calls);
        assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
        assert_eq!(gate.completions.load(Ordering::SeqCst), 0);
        assert!(stage.path.is_dir());
        assert!(runtime.cancels.lock().unwrap().is_empty());
    })
    .catch_unwind()
    .await;
    tokio::time::resume();
    if let Err(panic) = evidence {
        std::panic::resume_unwind(panic);
    }
}

async fn outbound_waits_at_b6(
    outbound: &super::super::super::super::outbound::Outbound,
    probe: &BoundProbe,
    runtime: &Runtime,
    gate: &E7Gate,
    stage: &StagedWorkspaceFinish,
    claim_at_cleanup: &Notify,
) {
    use super::super::super::super::outbound::{Dispatched, Request};

    let recovery = runtime.recover_startup();
    tokio::pin!(recovery);
    for readback in 1..=2 {
        gate.evidence_entered.notified().await;
        assert!(futures::poll!(&mut recovery).is_pending());
        if readback == 1 {
            offer_during_finish_readback(runtime, gate, stage).await;
        }
        check_committed_readback_hold(runtime, gate, stage, readback).await;
        gate.evidence_release.add_permits(1);
    }

    gate.evidence_entered.notified().await;
    check_committed_readback_hold(runtime, gate, stage, 3).await;
    let (arrive, mut arrived) = oneshot::channel();
    assert!(probe.claim_wait.lock().unwrap().replace(arrive).is_none());
    let key = "joined-outbound-b6";
    let dispatch = outbound.dispatch(Request {
        task: stage.record.task.clone(),
        agent: "synthetic-agent@fixture".into(),
        key: key.into(),
        explicit: false,
    });
    tokio::pin!(dispatch);
    assert!(futures::poll!(&mut dispatch).is_pending());
    assert!(matches!(
        arrived.try_recv(),
        Err(oneshot::error::TryRecvError::Empty)
    ));
    assert!(futures::poll!(&mut recovery).is_pending());
    let view = runtime.deps.storage.read(caller()).await.unwrap();
    assert!(
        view.read_peer_reservation("fixture", key)
            .await
            .unwrap()
            .is_none()
    );
    drop(view);
    gate.evidence_release.add_permits(1);
    // The request-key lookup is itself a write. SQLite settles the
    // ambiguous receipt before that lookup can reach the claim gate.
    // Checked cleanup holds the same serial guard so we can observe
    // the subsequent route before either contender obtains it.
    loop {
        match arrived.try_recv() {
            Ok(()) => break,
            Err(oneshot::error::TryRecvError::Empty) => {}
            Err(error) => panic!("outbound claim observer lost: {error}"),
        }
        if let std::task::Poll::Ready(result) = futures::poll!(&mut dispatch) {
            panic!("outbound returned without reaching the held claim gate: {result:?}");
        }
        tokio::task::yield_now().await;
    }
    assert!(futures::poll!(&mut recovery).is_pending());
    assert!(futures::poll!(&mut dispatch).is_pending());
    claim_at_cleanup.notify_one();
    let (result, report) = tokio::join!(dispatch, recovery);
    assert_eq!(result.unwrap(), Dispatched::Blocked("unavailable"));
    let report = report.unwrap();
    assert_eq!(report.restart_remaining, 0);
    assert!(report.finish.claims_allowed());
    let view = runtime.deps.storage.read(caller()).await.unwrap();
    assert!(
        view.read_peer_reservation("fixture", key)
            .await
            .unwrap()
            .is_none()
    );
    assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
    eprintln!(
        "X3a B6: outbound remained pending at held committed readback, reached serial during checked disposal and refused after retirement; original recovery completed"
    );
}

async fn offer_during_finish_readback(
    runtime: &Runtime,
    gate: &E7Gate,
    stage: &StagedWorkspaceFinish,
) {
    assert!(!runtime.continuations.disposals.pending());
    runtime.continuations.disposals.offer(&stage.record.run);
    tokio::time::sleep(std::time::Duration::from_millis(101)).await;
    assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
    assert_eq!(gate.terminal_reentries.load(Ordering::SeqCst), 0);
    assert!(runtime.finish.holds_unconfirmed_finish(&stage.record).await);
    assert!(!runtime.continuations.disposals.pending());
    eprintln!(
        "B12: offered exact run while committed readback owned the callback; no disposal or second writer entry"
    );
}

async fn check_committed_readback_hold(
    runtime: &Runtime,
    gate: &E7Gate,
    stage: &StagedWorkspaceFinish,
    readback: usize,
) {
    assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
    assert_eq!(gate.evidence.load(Ordering::SeqCst), readback);
    assert_eq!(
        gate.terminal_reentries.load(Ordering::SeqCst),
        0,
        "GD5 extra terminal writer callback before committed evidence"
    );
    assert_eq!(gate.refused_evidence.load(Ordering::SeqCst), readback - 1);
    assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 0);
    assert!(runtime.finish.holds_unconfirmed_finish(&stage.record).await);
    verify_native_terminal(runtime, stage).await;
}

fn r2_output(text: &str) -> orch_domain::RunEvent {
    orch_domain::RunEvent {
        timestamp: "2026-01-01T00:00:00Z".into(),
        event_type: orch_domain::RunEventType::AgentOutput,
        data: serde_json::json!({ "text": text }),
    }
}

async fn seed_native_r2_collector(runtime: &Runtime, stage: &mut StagedWorkspaceFinish) {
    let storage = runtime.deps.storage.as_ref();
    let mut prefix = Collector::default();
    prefix.push(r2_output("prefix one")).unwrap();
    prefix.push(r2_output("prefix two")).unwrap();
    prefix.drain(storage, caller(), &mut stage.record).await;
    assert_eq!(stage.record.last_event_number, Some(2));

    for text in ["prefix three", "duplicate must not replace prefix"] {
        let mut resumed = Collector::after(2);
        resumed.push(r2_output(text)).unwrap();
        assert_eq!(resumed.last_sequence(), 3);
        resumed.drain(storage, caller(), &mut stage.record).await;
    }
    let mut tail = Collector::after(3);
    for index in 1..=300 {
        tail.push(r2_output(&format!("tail {index}"))).unwrap();
    }
    assert_eq!(tail.last_sequence(), 303);
    tail.drain(storage, caller(), &mut stage.record).await;
    assert_eq!(stage.record.last_event_number, Some(303));
    assert_eq!(stage.record.event_gaps, [(3, 44)]);
    let view = storage.read(caller()).await.unwrap();
    stage.run = view
        .get(EntityKind::Run, &stage.record.run)
        .await
        .unwrap()
        .unwrap();
    let mut exhausted = Collector::after(u64::MAX);
    assert!(matches!(
        exhausted.push(r2_output("overflow")),
        Err(StoreError::CounterExhausted)
    ));
    assert_eq!(exhausted.last_sequence(), u64::MAX);
}

async fn check_native_r2_collector(runtime: &Runtime, stage: &StagedWorkspaceFinish) {
    use orch_core::store::events::EventGap;
    let view = runtime.deps.storage.read(caller()).await.unwrap();
    let tail = view.read_events(&stage.record.run, 3, 300).await.unwrap();
    let prefix = view.read_events(&stage.record.run, 0, 3).await.unwrap();
    assert_eq!(prefix.len(), 3);
    for (index, text) in ["prefix one", "prefix two", "prefix three"]
        .into_iter()
        .enumerate()
    {
        assert_eq!(prefix[index].seq, index as u64 + 1);
        assert_eq!(
            prefix[index].event,
            r2_output(text),
            "S5 replay changed durable first-writer bytes"
        );
    }
    assert_eq!(
        tail.len(),
        256,
        "S5 retained row count after the resume offset"
    );
    for (row, expected) in tail.iter().zip(48..=303) {
        assert_eq!(
            row.seq, expected,
            "S5 resume offset changed a durable sequence"
        );
        assert_eq!(
            row.event,
            r2_output(&format!("tail {}", expected - 3)),
            "S5 durable payload disagrees with its exact resumed sequence"
        );
    }
    assert_eq!(
        stage.record.last_event_number,
        tail.last().map(|event| event.seq),
        "R2 e4 finish watermark must match the durable collector tail after B7"
    );
    assert_eq!(
        view.read_event_gaps(&stage.record.run).await.unwrap(),
        [EventGap {
            after_seq: 3,
            dropped: 44
        }],
        "S5 durable gap differs from the bounded collector loss"
    );
    eprintln!(
        "R2 e4: collector preserved prefix through 3, gap of 44 and durable tail 48..=303 after both finish attempts"
    );
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum DisposalFailure {
    AfterRemoval,
    DuplicateWake,
    BeforeCompletion,
    Exhausted,
    CommittedUnknown,
    AckTimer,
    AckReplay,
    CombinedUnknown,
}

#[tokio::test]
async fn bound_d1a_rechecks_after_real_cleanup_removes_the_workspace() {
    exercise_disposal_failure(DisposalFailure::AfterRemoval).await;
}

#[tokio::test]
async fn bound_d2_rechecks_absence_after_separate_completion_noncommit() {
    exercise_disposal_failure(DisposalFailure::BeforeCompletion).await;
}

#[tokio::test]
async fn bound_d4_exhausts_cleanup_and_requires_exact_explicit_resolution() {
    exercise_disposal_failure(DisposalFailure::Exhausted).await;
}

#[tokio::test]
async fn bound_d1b_exact_replay_wakes_cleanup() {
    exercise_disposal_failure(DisposalFailure::DuplicateWake).await;
}

#[tokio::test]
async fn bound_d3a_retains_ticket_during_exact_completion_readback() {
    exercise_disposal_failure(DisposalFailure::CommittedUnknown).await;
}

#[tokio::test]
async fn bound_d5a_ack_only_timer_retires() {
    exercise_disposal_failure(DisposalFailure::AckTimer).await;
}

#[tokio::test]
async fn bound_d5b_exact_replay_wakes_ack_only() {
    exercise_disposal_failure(DisposalFailure::AckReplay).await;
}

#[tokio::test]
async fn file_d1a_rechecks_after_checked_removal() {
    exercise_file_disposal(DisposalFailure::AfterRemoval).await;
}

#[tokio::test]
async fn file_d1b_exact_replay_wakes_cleanup() {
    exercise_file_disposal(DisposalFailure::DuplicateWake).await;
}

#[tokio::test]
async fn file_d2_rechecks_after_completion_noncommit() {
    exercise_file_disposal(DisposalFailure::BeforeCompletion).await;
}

#[tokio::test]
async fn file_d3a_retains_ticket_during_exact_completion_readback() {
    exercise_file_disposal(DisposalFailure::CommittedUnknown).await;
}

#[tokio::test]
async fn file_d4_requires_exact_resolution() {
    exercise_file_disposal(DisposalFailure::Exhausted).await;
}

#[tokio::test]
async fn file_d5a_ack_only_timer_retires() {
    exercise_file_disposal(DisposalFailure::AckTimer).await;
}

#[tokio::test]
async fn file_d5b_exact_replay_wakes_ack_only() {
    exercise_file_disposal(DisposalFailure::AckReplay).await;
}

#[tokio::test]
async fn bound_x1_committed_finish_failed_cleanup_and_unknown_completion_retire_once() {
    exercise_disposal_failure(DisposalFailure::CombinedUnknown).await;
}

async fn exercise_disposal_failure(failure: DisposalFailure) {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let fixture = BoundFixture::new();
    fixture.init_git();
    let canary = fixture.root.path().join("retirement-canary");
    std::fs::write(&canary, b"untouched").unwrap();
    let gate = disposal_failure_gate(failure);
    let ack = retirement_ack(failure);
    let installed = Arc::new(std::sync::OnceLock::new());
    *fixture.probe.install.lock().unwrap() = Some(Box::new({
        let gate = gate.clone();
        let ack = ack.clone();
        let installed = installed.clone();
        move |deps, spool| {
            deps.storage = Arc::new(E7Storage {
                inner: deps.storage.clone(),
                gate: gate.clone(),
            });
            deps.workspace = Arc::new(E7Workspace {
                inner: deps.workspace.clone(),
                gate,
            });
            let spool = observe_retirement_spool(spool, ack);
            assert!(installed.set(spool.clone()).is_ok());
            spool
        }
    }));
    let (owner, writer) = fixture.build(None).await;
    let command_gate = gate.clone();
    let spool = installed.get().unwrap().clone();
    drop(installed);
    let command_ack = ack.clone();
    let scenario = AssertUnwindSafe(at_bound_runtime(
        &owner.lifecycle,
        &fixture.probe,
        move |runtime, done| {
            Box::pin(async move {
                drive_standalone_retirement(
                    runtime,
                    &spool,
                    &command_ack,
                    &command_gate,
                    Some(&writer),
                    failure,
                )
                .await;
                let _ = done.send(());
            })
        },
    ))
    .catch_unwind();
    let outcome = tokio::time::timeout(super::super::HANG_GUARD, scenario).await;
    gate.cleanup_release.add_permits(4);
    gate.evidence_release.add_permits(4);
    ack.release.notify_one();
    ack.retry_release.notify_one();
    owner.peer.shutdown().await;
    owner.lifecycle.shutdown().await;
    assert_eq!(std::fs::read(&canary).unwrap(), b"untouched");
    fixture.close(owner).await;
    if let Err(panic) = outcome.expect("disposal failure controller watchdog") {
        std::panic::resume_unwind(panic);
    }
}

async fn exercise_file_disposal(failure: DisposalFailure) {
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let workspace = BoundFixture::new();
    workspace.init_git();
    let canary = workspace.root.path().join("retirement-file-canary");
    std::fs::write(&canary, b"untouched").unwrap();
    let file = Fixture::new("file").await;
    let lineage = file_lineage(&file).await;
    let gate = disposal_failure_gate(failure);
    let ack = retirement_ack(failure);
    let mut deps = elapsed_stop::dependencies_for(&file, workspace.root.path()).await;
    deps.storage = Arc::new(E7Storage {
        inner: deps.storage.clone(),
        gate: gate.clone(),
    });
    deps.workspace = Arc::new(E7Workspace {
        inner: deps.workspace.clone(),
        gate: gate.clone(),
    });
    let spool = observe_retirement_spool(disposal_test_spool(&file).await, ack.clone());
    let runtime = Runtime::new(deps, spool.clone(), lineage).unwrap();
    let scenario = drive_standalone_retirement(&runtime, &spool, &ack, &gate, None, failure);
    let outcome = tokio::time::timeout(
        super::super::HANG_GUARD,
        AssertUnwindSafe(scenario).catch_unwind(),
    )
    .await;
    gate.cleanup_release.add_permits(4);
    gate.evidence_release.add_permits(4);
    ack.release.notify_one();
    ack.retry_release.notify_one();
    runtime.shutdown().await;
    assert_eq!(std::fs::read(&canary).unwrap(), b"untouched");
    if let Err(panic) = outcome.expect("FileStorage disposal failure controller watchdog") {
        std::panic::resume_unwind(panic);
    }
}

fn retirement_ack(failure: DisposalFailure) -> Arc<AckBarrier> {
    Arc::new(AckBarrier {
        refusals: match failure {
            DisposalFailure::AckTimer | DisposalFailure::AckReplay => 2,
            _ => 0,
        },
        hold_retry_success: failure == DisposalFailure::AckTimer,
        ..Default::default()
    })
}

fn observe_retirement_spool(
    inner: Arc<dyn FinishSpool>,
    barrier: Arc<AckBarrier>,
) -> Arc<ObservedFinishSpool> {
    Arc::new(ObservedFinishSpool {
        inner: Arc::new(AckSpool { inner, barrier }),
        submissions: AtomicUsize::new(0),
    })
}

async fn drive_standalone_retirement(
    runtime: &Runtime,
    spool: &ObservedFinishSpool,
    ack: &AckBarrier,
    gate: &E7Gate,
    writer: Option<&CommitControl>,
    failure: DisposalFailure,
) {
    let number = match failure {
        DisposalFailure::CommittedUnknown => 6,
        DisposalFailure::AckTimer | DisposalFailure::AckReplay => 1,
        _ => {
            audit_disposal_failure(runtime, gate, writer, failure).await;
            assert_eq!(ack.publications.load(Ordering::SeqCst), 1);
            assert_eq!(ack.removals.load(Ordering::SeqCst), 1);
            return;
        }
    };
    let stage = stage_workspace_finish(
        &runtime.deps,
        "run_join_retirement",
        "tsk_join_retirement",
        "agt_join_retirement",
    )
    .await;
    select_native_finish(gate, &stage, writer);
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new({
        let events = events.clone();
        move |event| events.lock().unwrap().push(event)
    }));
    let done = native_live_episode(runtime, spool, ack, gate, &stage, number, None).await;
    assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
    assert_eq!(gate.completions.load(Ordering::SeqCst), 1);
    assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 1);
    assert_eq!(ack.attempts.load(Ordering::SeqCst), 1 + ack.refusals);
    assert_eq!(ack.publications.load(Ordering::SeqCst), 1);
    assert_eq!(ack.removals.load(Ordering::SeqCst), 1);
    check_native_episode_events(&events.lock().unwrap(), &stage.record, done.id, number);
}

fn disposal_failure_gate(failure: DisposalFailure) -> Arc<E7Gate> {
    Arc::new(E7Gate {
        fault: matches!(
            failure,
            DisposalFailure::CombinedUnknown | DisposalFailure::CommittedUnknown
        )
        .then_some(CommitFault::CommittedUnknown),
        fault_completion: failure == DisposalFailure::CommittedUnknown,
        fault_finish_and_completion: failure == DisposalFailure::CombinedUnknown,
        evidence_refusals: 0,
        cleanup_refusals: match failure {
            DisposalFailure::AfterRemoval | DisposalFailure::CombinedUnknown => 1,
            DisposalFailure::DuplicateWake => 1,
            DisposalFailure::BeforeCompletion
            | DisposalFailure::CommittedUnknown
            | DisposalFailure::AckTimer
            | DisposalFailure::AckReplay => 0,
            DisposalFailure::Exhausted => 3,
        },
        cleanup_before_refusal: matches!(
            failure,
            DisposalFailure::AfterRemoval | DisposalFailure::CombinedUnknown
        ),
        completion_refusals: usize::from(failure == DisposalFailure::BeforeCompletion),
        ..E7Gate::new()
    })
}

async fn audit_disposal_failure(
    runtime: &Runtime,
    gate: &E7Gate,
    writer: Option<&CommitControl>,
    failure: DisposalFailure,
) {
    use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
    use std::time::Duration;

    let stage = stage_workspace_finish(
        &runtime.deps,
        "run_join_cleanup",
        "tsk_join_cleanup",
        "agt_join_cleanup",
    )
    .await;
    let offer = if failure == DisposalFailure::DuplicateWake {
        Some(store_retirement_start(runtime, &stage.record, "standalone-d1b-start").await)
    } else {
        None
    };
    select_native_finish(gate, &stage, writer);
    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new({
        let events = events.clone();
        move |event| events.lock().unwrap().push(event)
    }));
    let (returned, mut early_return) = tokio::sync::oneshot::channel();
    let settlement = async {
        let _guard = runtime.serial.lock().await;
        let outcome = settle_completed(
            &runtime.deps,
            &runtime.finish,
            &runtime.continuations.disposals,
            stage.lease.clone(),
            Ok(Effects {
                branch: stage.branch.clone(),
                approved: true,
                remove: true,
            }),
            stage.record.clone(),
            Collector::default(),
        )
        .await;
        let _ = returned.send(());
        outcome
    };
    let controller = async {
        if failure == DisposalFailure::CombinedUnknown {
            gate.evidence_entered.notified().await;
            assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
            assert_eq!(gate.evidence.load(Ordering::SeqCst), 1);
            assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 0);
            assert!(runtime.finish.holds_unconfirmed_finish(&stage.record).await);
            assert_eq!(
                gate.terminal_reentries.load(Ordering::SeqCst),
                0,
                "extra writer callback on the same terminal attempt"
            );
            assert!(matches!(
                events.lock().unwrap().as_slice(),
                [FinishEvent::Published(record)] if record == &stage.record
            ));
            verify_native_terminal(runtime, &stage).await;
            gate.evidence_release.add_permits(1);
        }
        tokio::select! {
            _ = gate.cleanup_entered.notified() => {}
            _ = &mut early_return => {
                let open = runtime.finish.workspace_intent(&stage.record.run).await.unwrap();
                let view = runtime.deps.storage.read(caller()).await.unwrap();
                assert_eq!(view.read_intent(open.id).await.unwrap().as_ref(), Some(&open));
                assert!(open.done_at.is_none());
                assert!(stage.path.is_dir());
                assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 0);
                panic!("X1 lost actual continuation after durable finish: exact open intent and worktree remain");
            }
        }
        assert!(stage.path.is_dir());
        let open = runtime
            .finish
            .workspace_intent(&stage.record.run)
            .await
            .unwrap();
        let view = runtime.deps.storage.read(caller()).await.unwrap();
        let task = view
            .get(EntityKind::Task, &stage.record.task)
            .await
            .unwrap()
            .unwrap();
        let mut done = open.clone();
        done.done_at = Some(runtime.deps.clock.now_ms());
        assert!(
            gate.completion
                .set(E7Completion {
                    before: open.clone(),
                    after: done.clone(),
                    done_task: task
                })
                .is_ok()
        );
        drop(view);

        for attempt in 1..=if failure == DisposalFailure::Exhausted {
            3
        } else {
            2
        } {
            if attempt != 1 {
                tokio::select! {
                    _ = gate.cleanup_entered.notified() => {}
                    _ = tokio::time::sleep(super::super::HANG_GUARD), if failure == DisposalFailure::AfterRemoval => {
                        let view = runtime.deps.storage.read(caller()).await.unwrap();
                        assert_eq!(view.read_intent(open.id).await.unwrap().as_ref(), Some(&open));
                        assert!(!stage.path.exists());
                        assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 1);
                        assert!(runtime.continuations.disposals.holds(&stage.lease, &open));
                        panic!("D1a timer did not wake the retained exact cleanup");
                    }
                    _ = &mut early_return => {
                        let view = runtime.deps.storage.read(caller()).await.unwrap();
                        assert_eq!(view.read_intent(open.id).await.unwrap().as_ref(), Some(&open));
                        panic!("retirement returned before checked cleanup retry; exact intent is still open");
                    }
                }
            }
            eprintln!("{failure:?}: B8 attempt {attempt}");
            assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), attempt);
            assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
            assert_eq!(gate.completions.load(Ordering::SeqCst), 0);
            assert_eq!(
                stage.path.is_dir(),
                attempt == 1
                    || matches!(
                        failure,
                        DisposalFailure::Exhausted | DisposalFailure::DuplicateWake
                    )
            );
            assert!(runtime.continuations.disposals.holds(&stage.lease, &open));
            assert_eq!(
                runtime
                    .finish
                    .workspace_intent(&stage.record.run)
                    .await
                    .as_ref(),
                Some(&open),
                "D1 must retain the exact Owner ticket through the failed checked removal"
            );
            let view = runtime.deps.storage.read(caller()).await.unwrap();
            assert_eq!(
                view.read_intent(open.id).await.unwrap().as_ref(),
                Some(&open)
            );
            assert!(view.read_lease(&stage.record.task).await.unwrap().is_none());
            drop(view);
            assert_eq!(
                gate.terminal_reentries.load(Ordering::SeqCst),
                0,
                "extra writer callback on the same terminal attempt"
            );
            assert!(matches!(
                events.lock().unwrap().as_slice(),
                [
                    FinishEvent::Published(_),
                    FinishEvent::SettlementConsumed(_),
                    FinishEvent::Ack(_, Ok(())),
                    FinishEvent::CoordinatorReturn(_, Ok(Disposition::Committed))
                ]
            ));
            if attempt == 1
                && let Some(offer) = &offer
            {
                check_live_replay(runtime, offer.clone(), &stage, gate, true).await;
            } else {
                gate.cleanup_release.add_permits(1);
            }
        }
        if failure == DisposalFailure::CombinedUnknown {
            gate.evidence_entered.notified().await;
            assert_eq!(gate.evidence.load(Ordering::SeqCst), 2);
            assert_eq!(gate.completions.load(Ordering::SeqCst), 1);
            assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 2);
            assert!(!stage.path.exists());
            assert!(runtime.continuations.disposals.holds(&stage.lease, &open));
            assert!(
                !events
                    .lock()
                    .unwrap()
                    .iter()
                    .any(|event| matches!(event, FinishEvent::Forgot(..)))
            );
            let view = runtime.deps.storage.read(caller()).await.unwrap();
            assert_eq!(
                view.read_intent(open.id).await.unwrap().as_ref(),
                Some(&done)
            );
            eprintln!(
                "X1: B6 committed readback, one failed checked cleanup and exact B9 committed readback"
            );
            gate.evidence_release.add_permits(1);
        }
        (open, done)
    };
    let (settled, (open, done)) = tokio::join!(settlement, controller);
    assert_eq!(
        gate.terminal_reentries.load(Ordering::SeqCst),
        0,
        "extra writer callback on the same terminal attempt"
    );

    if failure == DisposalFailure::Exhausted {
        let view = runtime.deps.storage.read(caller()).await.unwrap();
        assert_eq!(
            view.read_intent(open.id).await.unwrap().as_ref(),
            Some(&open)
        );
        assert!(stage.path.is_dir());
        assert!(
            matches!(
                settled,
                Err(Error::Completion {
                    finish: Disposition::Committed,
                    ..
                })
            ),
            "D4 reported success with exact intent open and workspace still present"
        );
        drop(view);
        for _ in 0..2 {
            tokio::time::sleep(Duration::from_millis(101)).await;
            assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 3);
            assert!(runtime.continuations.disposals.holds(&stage.lease, &open));
            assert!(stage.path.is_dir());
        }
        assert!(matches!(
            runtime
                .resolve_disposal(&stage.record.run, open.id.checked_add(1).unwrap())
                .await,
            Err(Error::Store(StoreError::StaleEpoch))
        ));
        eprintln!("D4: wrong intent refused after two post-exhaustion ticks");
        let explicit = runtime
            .resolve_disposal(&stage.record.run, open.id)
            .await
            .unwrap();
        let explicit = explicit.wait();
        tokio::pin!(explicit);
        tokio::select! {
            _ = gate.cleanup_entered.notified() => {},
            early = &mut explicit => panic!("D4 explicit resolution returned before B8: {early:?}"),
        }
        assert_eq!(gate.cleanup_calls.load(Ordering::SeqCst), 4);
        assert_eq!(gate.completions.load(Ordering::SeqCst), 0);
        gate.cleanup_release.add_permits(1);
        explicit.await.unwrap();
    } else {
        if failure == DisposalFailure::BeforeCompletion
            && !matches!(settled, Ok(Outcome::Finished(Disposition::Committed)))
        {
            let view = runtime.deps.storage.read(caller()).await.unwrap();
            assert!(!stage.path.exists());
            assert_eq!(
                view.read_intent(open.id).await.unwrap().as_ref(),
                Some(&open)
            );
            panic!("D2 checked absence did not retire the original intent: {settled:?}");
        }
        assert!(
            matches!(settled, Ok(Outcome::Finished(Disposition::Committed))),
            "{settled:?}"
        );
    }

    assert_eq!(
        gate.refused_completions.load(Ordering::SeqCst),
        usize::from(failure == DisposalFailure::BeforeCompletion)
    );
    assert_eq!(gate.completions.load(Ordering::SeqCst), 1);
    assert_eq!(gate.executes.load(Ordering::SeqCst), 1);
    assert!(!stage.path.exists());
    assert!(!runtime.continuations.disposals.pending());
    assert!(
        runtime
            .finish
            .workspace_intent(&stage.record.run)
            .await
            .is_none()
    );
    let view = runtime.deps.storage.read(caller()).await.unwrap();
    assert_eq!(
        view.read_intent(open.id).await.unwrap().as_ref(),
        Some(&done)
    );
    assert_eq!(
        events
            .lock()
            .unwrap()
            .iter()
            .filter(|event| matches!(event,
            FinishEvent::SettlementConsumed(record) if record == &stage.record))
            .count(),
        1,
        "X1 exactly one actual settlement consumption for the immutable record",
    );
    check_native_episode_events(&events.lock().unwrap(), &stage.record, open.id, 5);
    eprintln!(
        "{failure:?}: exact checked removal and one confirmed completion, with no repeated finish"
    );
}

#[tokio::test]
async fn join_c0_file_policy_preserves_review_or_retires_the_exact_worktree() {
    for (explicit, preapproved) in [(false, true), (true, true), (false, false), (true, false)] {
        file_c0_policy(explicit, preapproved, C0Completion::Success).await;
    }
}

#[tokio::test]
async fn join_c0_file_denied_criteria_keep_review_and_the_worktree() {
    file_c0_policy(true, false, C0Completion::DeniedCriteria).await;
}

#[tokio::test]
async fn join_c0_file_retry_settles_once_and_retains_the_worktree() {
    file_c0_policy(false, true, C0Completion::Retry).await;
}

#[tokio::test]
async fn join_c0_file_explicit_preapproved_retry_retains_the_worktree() {
    file_c0_policy(true, true, C0Completion::Retry).await;
}

#[tokio::test]
async fn join_c0_file_explicit_without_preapproval_retry_retains_the_worktree() {
    file_c0_policy(true, false, C0Completion::Retry).await;
}

#[tokio::test]
async fn join_c0_file_automatic_without_preapproval_retry_retains_the_worktree() {
    file_c0_policy(false, false, C0Completion::Retry).await;
}

#[tokio::test]
async fn join_c0_file_automatic_denied_criteria_keep_review_and_the_worktree() {
    file_c0_policy(false, false, C0Completion::DeniedCriteria).await;
}

async fn file_c0_policy(explicit: bool, preapproved: bool, case: C0Completion) {
    use crate::container::finish_spool::port::{
        CriteriaObservation, CriteriaState, CriterionOutcome, DecisionContext, RetryObservation,
    };
    use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
    use orch_domain::ReviewCriterion;
    use std::os::unix::fs::MetadataExt;

    let denied = matches!(case, C0Completion::DeniedCriteria);
    let retries = matches!(case, C0Completion::Retry);
    let workspace = BoundFixture::new();
    workspace.init_git();
    let file = Fixture::new("file").await;
    let deps = elapsed_stop::dependencies_for(&file, workspace.root.path()).await;
    file.storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.create(Entity::Config(orch_core::store::ConfigEntry {
                key: "preapproval".into(),
                value: preapproved.to_string(),
            }))?;
            Ok(())
        })
        .await
        .unwrap();
    let mut stage =
        stage_workspace_finish(&deps, "run_file_c0", "tsk_file_c0", "agt_file_c0").await;
    stage.record.policy.approval_policy = Some(ApprovalPolicy::Auto);
    let retained_marker = stage.path.join("c0-retained");
    let retained = if retries || denied {
        std::fs::write(&retained_marker, b"original staged worktree").unwrap();
        let dir = std::fs::symlink_metadata(&stage.path).unwrap();
        Some((dir.dev(), dir.ino()))
    } else {
        None
    };
    let criterion = ReviewCriterion::Lint;
    let denied_observation = orch_domain::ReviewResult {
        criterion,
        passed: false,
        output: "synthetic denied criterion observation".into(),
    };
    let configuration = if denied {
        vec![ReviewCriterion::Lint]
    } else {
        vec![]
    };
    let observation = CriteriaObservation {
        state: CriteriaState::Observed,
        results: configuration
            .iter()
            .map(|&criterion| CriterionOutcome {
                criterion,
                passed: false,
            })
            .collect(),
    };
    if denied {
        let task_id = stage.record.task.clone();
        stage.task = file
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Task, &task_id)?.unwrap();
                let Entity::Task(mut task) = row.entity else {
                    unreachable!()
                };
                task.review_criteria = Some(vec![ReviewCriterion::Lint]);
                // The real criterion writer precedes settlement on the native path.
                // On the common port this result is part of the staged input.
                task.review_results = Some(vec![denied_observation]);
                unit.update(Entity::Task(task), row.revision)
            })
            .await
            .unwrap();
    }
    stage.record.policy.completion_override = (!preapproved).then_some(TaskStatus::Review);
    stage.record.policy.remove_workspace = preapproved;
    stage.record.policy.decision = Some(if preapproved {
        DecisionContext::Auto {
            configuration,
            observation,
        }
    } else {
        DecisionContext::Criteria {
            configuration,
            observation,
        }
    });
    if retries {
        let task_id = stage.record.task.clone();
        stage.task = file
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Task, &task_id)?.unwrap();
                let Entity::Task(mut task) = row.entity else {
                    unreachable!()
                };
                task.max_attempts = 3;
                unit.update(Entity::Task(task), row.revision)
            })
            .await
            .unwrap();
        stage.record.outcome.status = RunStatus::Failed;
        stage.record.outcome.error = Some("synthetic failed child observation".into());
        stage.record.policy.decision = Some(DecisionContext::Ordinary);
        stage.record.policy.completion_override = None;
        stage.record.policy.remove_workspace = false;
        stage.record.policy.max_attempts = 3;
        stage.record.policy.retry = Some(RetryObservation {
            next_attempt: 2,
            base_delay_ms: 20,
            max_delay_ms: 100,
            sampled_delay_ms: 20,
            due_at_ms: stage.record.policy.now_ms + 20,
        });
    }
    let spool = disposal_test_spool(&file).await;
    let runtime = Runtime::new(deps, spool.clone(), stage.lease.lineage.clone()).unwrap();
    let offer = Dispatch {
        task: stage.record.task.clone(),
        agent: stage.record.agent.clone(),
        key: "file-c0-canonical-start".into(),
        explicit,
    };
    let scope = RequestScope::of(&caller(), &offer.key).unwrap();
    let hash = request_hash(&offer).unwrap();
    let run = stage.record.run.clone();
    let now = runtime.deps.clock.now_ms();
    assert_eq!(runtime.deps.caller, caller());
    assert!(runtime.authority.is_none());
    let before = file.storage.read(caller()).await.unwrap();
    assert!(matches!(
        before.get(EntityKind::Config, "preapproval").await.unwrap().unwrap().entity,
        Entity::Config(config) if config.value == preapproved.to_string()
    ));
    let agent_before = before
        .get(EntityKind::Agent, &stage.record.agent)
        .await
        .unwrap()
        .unwrap();
    let Entity::Agent(agent_before) = agent_before.entity else {
        unreachable!()
    };
    drop(before);
    file.storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.store_request_key(&scope, "run.start", &hash, &run, now)
        })
        .await
        .unwrap();
    let replay = runtime
        .dispatch(offer.clone())
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(matches!(replay.as_ref(), Ok(Outcome::Replay(Some(run))) if run == &stage.record.run));
    assert!(
        runtime
            .dispatch(Dispatch {
                explicit: !explicit,
                ..offer
            })
            .await
            .is_err()
    );
    assert_eq!(
        corpus_footprint(file.storage.as_ref(), &stage.record).await,
        (
            Some(stage.lease.clone()),
            stage.run.clone(),
            stage.task.clone()
        )
    );
    let observed = Arc::new(std::sync::Mutex::new(Vec::new()));
    *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new({
        let observed = observed.clone();
        move |event| observed.lock().unwrap().push(event)
    }));
    let approved = preapproved && !retries;
    let settled = settle_completed(
        &runtime.deps,
        &runtime.finish,
        &runtime.continuations.disposals,
        stage.lease.clone(),
        Ok(Effects {
            branch: stage.branch.clone(),
            approved,
            remove: approved,
        }),
        stage.record.clone(),
        Collector::default(),
    )
    .await;
    runtime.shutdown().await;
    assert!(matches!(
        settled,
        Ok(Outcome::Finished(Disposition::Committed))
    ));
    let view = file.storage.read(caller()).await.unwrap();
    let task = view
        .get(EntityKind::Task, &stage.record.task)
        .await
        .unwrap()
        .unwrap();
    let run = view
        .get(EntityKind::Run, &stage.record.run)
        .await
        .unwrap()
        .unwrap();
    let expected = match case {
        C0Completion::Retry => TaskStatus::Retrying,
        _ if approved => TaskStatus::Done,
        _ => TaskStatus::Review,
    };
    if denied {
        let Entity::Task(task) = &task.entity else {
            unreachable!()
        };
        let [criterion] = task.review_results.as_deref().unwrap() else {
            panic!("C0 staged criterion must survive settlement exactly once");
        };
        assert_eq!(criterion.criterion, ReviewCriterion::Lint);
        assert!(
            !criterion.passed,
            "C0 staged failed criterion acquired approval"
        );
        assert_eq!(criterion.output, "synthetic denied criterion observation");
    }
    if let Some(retained) = retained {
        let Entity::Run(run) = &run.entity else {
            unreachable!()
        };
        assert_eq!(run.attempt, 1);
        assert_eq!(run.error, stage.record.outcome.error);
        let Entity::Agent(agent) = view
            .get(EntityKind::Agent, &stage.record.agent)
            .await
            .unwrap()
            .unwrap()
            .entity
        else {
            unreachable!()
        };
        assert_eq!(agent.status, orch_domain::AgentStatus::Idle);
        assert!(agent.current_task.is_none());
        assert_eq!(
            (
                agent.stats.total_runs,
                agent.stats.tasks_completed,
                agent.stats.tasks_failed
            ),
            (
                agent_before.stats.total_runs + 1,
                agent_before.stats.tasks_completed + u64::from(denied),
                agent_before.stats.tasks_failed + u64::from(retries)
            ),
        );
        let totals = view.read_totals().await.unwrap();
        assert_eq!(
            (totals.runs, totals.tasks_completed, totals.tasks_failed),
            (1, u64::from(denied), 0)
        );
        let dir = std::fs::symlink_metadata(&stage.path).unwrap();
        assert_eq!(
            (dir.dev(), dir.ino()),
            retained,
            "C0 exact staged worktree identity"
        );
        assert_eq!(
            std::fs::read(&retained_marker).unwrap(),
            b"original staged worktree"
        );
    }
    assert!(
        matches!(task.entity, Entity::Task(task) if task.status == expected && task.attempts == 1),
        "C0 FileStorage durable task policy"
    );
    assert!(matches!(run.entity, Entity::Run(run) if run.status == stage.record.outcome.status));
    let retry = view.read_retry(&stage.record.task).await.unwrap();
    let page = view.read_retries(None, 2).await.unwrap();
    assert!(page.next.is_none());
    assert_eq!(page.rows.first(), retry.as_ref());
    assert_eq!(page.rows.len(), usize::from(retries));
    if retries {
        let retry = retry.expect("C0 FileStorage live settlement did not store its retry");
        assert_eq!(
            (&retry.task, retry.attempt, retry.due_at),
            (&stage.record.task, 2, stage.record.policy.now_ms + 20)
        );
        assert_eq!(Some(&retry.error), stage.record.outcome.error.as_ref());
    } else {
        assert!(retry.is_none());
    }
    assert_eq!(task.revision, stage.task.revision.next().unwrap());
    assert_eq!(run.revision, stage.run.revision.next().unwrap());
    assert_eq!(view.read_totals().await.unwrap().runs, 1);
    assert_eq!(
        view.read_run_usage(&stage.record.run)
            .await
            .unwrap()
            .as_ref(),
        Some(&stage.record.usage)
    );
    assert_eq!(
        view.read_run_result(&stage.record.run)
            .await
            .unwrap()
            .map(|item| item.summary),
        stage.record.result
    );
    assert!(view.read_lease(&stage.record.task).await.unwrap().is_none());
    if approved && stage.path.is_dir() {
        let [open]: [orch_core::store::intents::Intent; 1] = view
            .read_pending_intents(0, 2)
            .await
            .unwrap()
            .try_into()
            .expect("C0 missing retirement must retain one exact open intent");
        assert_eq!(
            open.payload,
            orch_core::store::intents::IntentPayload::WorkspaceRemove {
                task: stage.record.task.clone(),
            }
        );
        assert!(open.done_at.is_none());
        panic!(
            "C0 lost actual continuation after durable finish: exact open intent and worktree remain"
        );
    }
    assert!(stage.path.exists() != approved);
    assert!(
        spool
            .select_exact(stage.record.clone())
            .await
            .unwrap()
            .is_none()
    );
    let trace = observed.lock().unwrap().clone();
    let [
        FinishEvent::Published(published),
        FinishEvent::SettlementConsumed(delivered),
        FinishEvent::Ack(acked, Ok(())),
        FinishEvent::CoordinatorReturn(returned, Ok(Disposition::Committed)),
        tail @ ..,
    ] = trace.as_slice()
    else {
        panic!("C0 first-effect and delivery order: {trace:?}")
    };
    assert!(
        [published, delivered, acked, returned]
            .into_iter()
            .all(|item| item == &stage.record)
    );
    if approved {
        let [FinishEvent::Forgot(run, id)] = tail else {
            panic!("C0 requires exactly one retirement")
        };
        let intent = view.read_intent(*id).await.unwrap().unwrap();
        assert_eq!(run, &stage.record.run);
        assert!(intent.done_at.is_some());
        assert_eq!(
            intent.payload,
            orch_core::store::intents::IntentPayload::WorkspaceRemove {
                task: stage.record.task
            }
        );
    } else {
        assert!(tail.is_empty());
        assert!(view.read_pending_intents(0, 16).await.unwrap().is_empty());
    }
    eprintln!(
        "C0 synthetic FileStorage {case:?} explicit={explicit} preapproved={preapproved}: {expected:?}, checked retirement={approved}"
    );
}

struct Au1Evidence {
    entered: Notify,
    release: tokio::sync::Semaphore,
    reads: AtomicUsize,
    errors: AtomicUsize,
    genuine: std::sync::Mutex<Vec<bool>>,
}

struct Au1Readback {
    inner: Arc<dyn CommitEvidence>,
    probe: Arc<Au1Evidence>,
}

#[async_trait::async_trait]
impl CommitEvidence for Au1Readback {
    async fn committed(&self, view: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        assert_eq!(view.caller(), &caller());
        let read = self.probe.reads.fetch_add(1, Ordering::SeqCst);
        self.probe.entered.notify_one();
        self.probe.release.acquire().await.unwrap().forget();
        if read < 2 {
            self.probe.errors.fetch_add(1, Ordering::SeqCst);
            eprintln!("AU1 B6 returned typed evidence error #{}", read + 1);
            return Err(StoreError::Backend(orch_core::Error::other(
                "standalone AU1 unresolved finish evidence",
            )));
        }
        let answer = self.inner.committed(view).await?;
        self.probe.genuine.lock().unwrap().push(answer);
        eprintln!("AU1 B6 genuine readback: committed={answer}");
        Ok(answer)
    }
}

struct Au1Storage {
    inner: Arc<dyn Storage>,
    physical: Option<CommitControl>,
    committed: bool,
    original: Lease,
    replay_submits: AtomicUsize,
    replay_executes: Arc<AtomicUsize>,
    submits: AtomicUsize,
    executes: Arc<AtomicUsize>,
    reissued: Notify,
    evidence: Arc<Au1Evidence>,
}

#[async_trait::async_trait]
impl Storage for Au1Storage {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        self.inner.read(caller).await
    }

    async fn write(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
    ) -> orch_core::store::Result<()> {
        self.replay_submits.fetch_add(1, Ordering::SeqCst);
        let executes = self.replay_executes.clone();
        self.inner
            .write(
                caller,
                lane,
                Box::new(move |unit| {
                    executes.fetch_add(1, Ordering::SeqCst);
                    work(unit)
                }),
            )
            .await
    }

    async fn write_daemon_owned(
        &self,
        caller: Caller,
        lane: Lane,
        work: WriteWork,
        evidence: Arc<dyn CommitEvidence>,
    ) -> orch_core::store::Result<()> {
        let first = self.submits.fetch_add(1, Ordering::SeqCst) == 0;
        let executes = self.executes.clone();
        let original = self.original.clone();
        let physical = self.physical.clone();
        let committed = self.committed;
        let work = Box::new(move |unit: &mut dyn orch_core::store::UnitOfWork| {
            executes.fetch_add(1, Ordering::SeqCst);
            if first {
                assert_eq!(unit.get_lease(&original.task)?.as_ref(), Some(&original));
            }
            work(unit)?;
            if first {
                assert!(unit.get_lease(&original.task)?.is_none());
                if let Some(control) = physical {
                    let fault = if committed {
                        CommitFault::CommittedUnknown
                    } else {
                        CommitFault::RolledBackUnknown
                    };
                    control.arm(fault).unwrap();
                } else if !committed {
                    return Err(StoreError::Backend(orch_core::Error::other(
                        "standalone AU1 file abort before publication",
                    )));
                }
            }
            Ok(())
        });
        if !first {
            let result = self
                .inner
                .write_daemon_owned(caller, lane, work, evidence)
                .await;
            self.reissued.notify_one();
            return result;
        }
        let evidence = Arc::new(Au1Readback {
            inner: evidence,
            probe: self.evidence.clone(),
        });
        if self.physical.is_some() {
            return self
                .inner
                .write_daemon_owned(caller, lane, work, evidence)
                .await;
        }

        // FileStorage has already published or aborted the real callback.
        // Delay its response while the common-port evidence predicate runs on
        // independent file snapshots. A simulated absence releases a retry.
        let result = self
            .inner
            .write_daemon_owned(caller.clone(), lane, work, evidence.clone())
            .await;
        assert_eq!(result.is_ok(), committed);
        for read in 1..=3 {
            let snapshot = self.inner.read(caller.clone()).await?;
            match evidence.committed(snapshot.as_ref()).await {
                Ok(true) => return result,
                Ok(false) => {
                    return Err(StoreError::Backend(orch_core::Error::other(
                        "standalone AU1 file evidence reported absence",
                    )));
                }
                Err(StoreError::Backend(_)) if read < 3 => {}
                Err(error) => return Err(error),
            }
        }
        unreachable!("the third simulated evidence answer returns");
    }
}

#[tokio::test]
async fn join_au1a_sqlite_b12_offer_between_evidence_errors() {
    check_au1_b12("sqlite", true).await;
}

#[tokio::test]
async fn join_au1b_sqlite_b12_offer_between_evidence_errors() {
    check_au1_b12("sqlite", false).await;
}

#[tokio::test]
async fn join_au1a_file_b12_offer_between_simulated_evidence_errors() {
    check_au1_b12("file", true).await;
}

#[tokio::test]
async fn join_au1b_file_b12_offer_between_simulated_evidence_errors() {
    check_au1_b12("file", false).await;
}

async fn check_au1_b12(kind: &str, committed: bool) {
    use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
    use futures::FutureExt;
    use std::panic::AssertUnwindSafe;

    let f = Fixture::new(if kind == "sqlite" { "memory" } else { kind }).await;
    let sqlite = (kind == "sqlite").then(synthetic_sqlite);
    let (storage, physical, spool) = if let Some((_, data, sql, control)) = &sqlite {
        (
            Arc::new(sql.clone()) as Arc<dyn Storage>,
            Some(control.clone()),
            crate::container::finish_spool::open(data.clone())
                .await
                .unwrap(),
        )
    } else {
        (f.storage.clone(), None, disposal_test_spool(&f).await)
    };
    let mut record = disposal_test_record(storage.as_ref()).await;
    record.outcome.error = Some("original standalone AU1 error".into());
    let before = corpus_footprint(storage.as_ref(), &record).await;
    let lease = before.0.clone().unwrap();
    let writes = Arc::new(Au1Storage {
        inner: storage.clone(),
        physical,
        committed,
        original: lease.clone(),
        replay_submits: AtomicUsize::new(0),
        replay_executes: Arc::default(),
        submits: AtomicUsize::new(0),
        executes: Arc::default(),
        reissued: Notify::new(),
        evidence: Arc::new(Au1Evidence {
            entered: Notify::new(),
            release: tokio::sync::Semaphore::new(0),
            reads: AtomicUsize::new(0),
            errors: AtomicUsize::new(0),
            genuine: Default::default(),
        }),
    });
    let ack = Arc::new(AckBarrier {
        hold_retry_success: true,
        ..Default::default()
    });
    let runtime_root = tempfile::tempdir().unwrap();
    let mut deps = elapsed_stop::dependencies_for(&f, runtime_root.path()).await;
    deps.storage = writes.clone();
    let offer = Dispatch {
        task: record.task.clone(),
        agent: record.agent.clone(),
        key: "standalone-au1-original-start".into(),
        explicit: false,
    };
    let scope = RequestScope::of(&caller(), &offer.key).unwrap();
    let hash = request_hash(&offer).unwrap();
    let run = record.run.clone();
    let now = deps.clock.now_ms();
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.store_request_key(&scope, "run.start", &hash, &run, now)
        })
        .await
        .unwrap();
    let runtime = Runtime::new(
        deps,
        Arc::new(AckSpool {
            inner: spool.clone(),
            barrier: ack.clone(),
        }),
        record.lineage.clone(),
    )
    .unwrap();

    let events = Arc::new(std::sync::Mutex::new(Vec::new()));
    *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new({
        let events = events.clone();
        move |event| events.lock().unwrap().push(event)
    }));
    let drive = async {
        let settlement = async {
            let _gate = runtime.serial.lock().await;
            settle_completed(
                &runtime.deps,
                &runtime.finish,
                &runtime.continuations.disposals,
                lease,
                Ok(Effects {
                    branch: None,
                    approved: false,
                    remove: false,
                }),
                record.clone(),
                Collector::default(),
            )
            .await
        };
        let recovery = runtime.recover_startup();
        let replay = async { runtime.dispatch(offer).await.unwrap().wait().await.unwrap() };
        tokio::pin!(settlement, recovery, replay);
        let mut replayed = None;
        for read in 1..=3 {
            tokio::select! {
                () = writes.evidence.entered.notified() => {}
                () = writes.reissued.notified() => {
                    eprintln!("{kind}: prematurity observed after {} typed errors, callbacks={}",
                        writes.evidence.errors.load(Ordering::SeqCst),
                        writes.executes.load(Ordering::SeqCst));
                    assert_eq!(writes.executes.load(Ordering::SeqCst), 1,
                        "AU1 I6: actual second callback before genuine evidence");
                    panic!("AU1: unexpected reissue notification before evidence");
                }
                answer = &mut settlement => panic!("AU1 settled before readback {read}: {answer:?}"),
            }
            assert_eq!(writes.evidence.reads.load(Ordering::SeqCst), read);
            assert_eq!(writes.evidence.errors.load(Ordering::SeqCst), read - 1);
            assert!(writes.evidence.genuine.lock().unwrap().is_empty());
            assert_eq!(writes.submits.load(Ordering::SeqCst), 1);
            assert_eq!(writes.executes.load(Ordering::SeqCst), 1);
            assert!(futures::poll!(&mut recovery).is_pending());
            assert!(runtime.finish.holds_unconfirmed_finish(&record).await);
            assert!(runtime.finish.workspace_intent(&record.run).await.is_none());
            assert!(runtime.cancels.lock().unwrap().is_empty());
            assert!(!runtime.continuations.disposals.pending());

            if read == 2 {
                // Exercise the exact B12 target between the two evidence
                // errors. Unconfirmed custody has no selectable disposal.
                if kind == "sqlite" {
                    runtime.continuations.disposals.offer(&record.run);
                    // The canonical replay also needs the serialized writer.
                    // Poll once without waiting behind the retained operation.
                    assert!(futures::poll!(&mut replay).is_pending());
                    assert_eq!(writes.replay_submits.load(Ordering::SeqCst), 1);
                    assert_eq!(writes.replay_executes.load(Ordering::SeqCst), 0);
                    eprintln!(
                        "physical SQLite: B12 exact offer found empty registry; canonical replay entered writer port with zero lookup callbacks"
                    );
                } else {
                    let receipt = (&mut replay).await;
                    assert!(
                        matches!(receipt.as_ref(), Ok(Outcome::Replay(Some(run))) if run == &record.run)
                    );
                    assert_eq!(writes.replay_submits.load(Ordering::SeqCst), 1);
                    assert_eq!(writes.replay_executes.load(Ordering::SeqCst), 1);
                    replayed = Some(receipt);
                    eprintln!(
                        "common-port FileStorage simulation: canonical B12 replay returned original run; offer found empty registry"
                    );
                }
                assert!(!runtime.continuations.disposals.pending());
                assert!(futures::poll!(&mut recovery).is_pending());
            }
            if kind == "sqlite" && read == 3 {
                assert!(futures::poll!(&mut replay).is_pending());
                assert_eq!(writes.replay_executes.load(Ordering::SeqCst), 0);
            }
            let exact = spool.select_exact(record.clone()).await.unwrap();
            assert!(
                matches!(exact.as_ref().map(|entry| entry.record()), Some(StoredFinish::V2(body))
                if body.as_ref() == &record),
                "AU1 I4: exact original spool custody lost before confirmation"
            );
            assert!(matches!(events.lock().unwrap().as_slice(),
                [FinishEvent::Published(body)] if body == &record));
            assert_eq!(ack.attempts.load(Ordering::SeqCst), 0);
            let held = corpus_footprint(storage.as_ref(), &record).await;
            if committed {
                assert!(held.0.is_none());
                assert_eq!(held.1.revision, before.1.revision.next().unwrap());
                assert_eq!(held.2.revision, before.2.revision.next().unwrap());
            } else {
                assert_eq!(held, before);
            }
            drop(exact);
            writes.evidence.release.add_permits(1);
        }

        tokio::select! {
            () = ack.retry_entered.notified() => {}
            answer = &mut settlement => panic!("AU1 returned before held B11 acknowledgement: {answer:?}"),
        }
        assert_eq!(*writes.evidence.genuine.lock().unwrap(), [committed]);
        assert_eq!(writes.evidence.errors.load(Ordering::SeqCst), 2);
        let executions = if committed { 1 } else { 2 };
        assert_eq!(writes.submits.load(Ordering::SeqCst), executions);
        assert_eq!(writes.executes.load(Ordering::SeqCst), executions);
        assert!(futures::poll!(&mut recovery).is_pending());
        assert!(matches!(events.lock().unwrap().as_slice(),
            [FinishEvent::Published(body), FinishEvent::SettlementConsumed(delivered)]
                if body == &record && delivered == &record));
        assert!(
            matches!(spool.select_exact(record.clone()).await.unwrap().unwrap().record(),
            StoredFinish::V2(body) if body.as_ref() == &record)
        );
        let (held, run, task) = corpus_footprint(storage.as_ref(), &record).await;
        assert!(held.is_none());
        assert_eq!(run.revision, before.1.revision.next().unwrap());
        assert_eq!(task.revision, before.2.revision.next().unwrap());
        assert!(matches!(run.entity, Entity::Run(run)
            if run.status == record.outcome.status && run.error == record.outcome.error
                && run.error_kind == record.outcome.error_kind && run.tokens == record.outcome.tokens));
        let view = storage.read(caller()).await.unwrap();
        assert_eq!(view.read_totals().await.unwrap().runs, 1);
        assert_eq!(
            view.read_run_usage(&record.run).await.unwrap().as_ref(),
            Some(&record.usage)
        );
        assert_eq!(
            view.read_run_result(&record.run)
                .await
                .unwrap()
                .map(|result| result.summary),
            record.result
        );
        assert_eq!(
            view.read_retry(&record.task).await.unwrap().unwrap().due_at,
            1020
        );
        drop(view);
        ack.retry_release.notify_one();
        assert!(matches!(
            settlement.await.unwrap(),
            Outcome::Finished(Disposition::Committed)
        ));
        let receipt = match replayed {
            Some(receipt) => receipt,
            None => replay.await,
        };
        assert!(matches!(receipt.as_ref(), Ok(Outcome::Replay(Some(run))) if run == &record.run));
        assert_eq!(writes.replay_executes.load(Ordering::SeqCst), 1);
        assert!(matches!(events.lock().unwrap().as_slice(),
            [FinishEvent::Published(published), FinishEvent::SettlementConsumed(delivered),
             FinishEvent::Ack(acknowledged, Ok(())),
             FinishEvent::CoordinatorReturn(returned, Ok(Disposition::Committed))]
            if [published, delivered, acknowledged, returned].into_iter().all(|body| body == &record)));
        let recovered = recovery.await.unwrap();
        assert_eq!(recovered.restart_remaining, 0);
        assert!(recovered.finish.claims_allowed());
        assert_eq!(recovered.finish.pending, 0);
        assert!(!runtime.continuations.disposals.pending());
        assert!(ack.traversed.lock().unwrap().is_empty());
        assert_eq!(ack.removals.load(Ordering::SeqCst), 1);
        assert_eq!(*ack.acknowledged.lock().unwrap(), [record.run.clone()]);
        assert_eq!(writes.executes.load(Ordering::SeqCst), executions);
        assert!(spool.select_exact(record.clone()).await.unwrap().is_none());
        eprintln!(
            "{kind}: joined replay and original recovery, {executions} executions, one durable effect, one B7, one removal"
        );
    };
    let result = tokio::time::timeout(
        super::super::HANG_GUARD,
        AssertUnwindSafe(drive).catch_unwind(),
    )
    .await;
    writes.evidence.release.add_permits(3);
    ack.retry_release.notify_one();
    let shutdown = runtime.shutdown().await;
    if let Some((_, _, sql, _)) = &sqlite {
        sql.close().await.unwrap();
    }
    match result.expect("standalone AU1 controller deadline") {
        Ok(()) => {
            assert_eq!(shutdown.failed, 0);
            assert_eq!(shutdown.finish.active, 0);
        }
        Err(panic) => std::panic::resume_unwind(panic),
    }
}
