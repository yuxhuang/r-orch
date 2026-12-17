//! Replay disposal custody (#782): a settled replay survives acknowledgement
//! faults, a detached handoff stays visible, and workspace authority is judged
//! before the port. Both genuine stores, one real checked workspace each.
use super::replay::{R2_OUTER, store_retirement_start};
use super::*;
use crate::orchestrator::lifecycle_v2::completion::recorded_branch_names_task;

/// Records every cleanup call and refuses every other workspace operation.
/// `stale_after_effect` changes the task row once the real removal returned.
struct Probe {
    inner: Arc<dyn TaskWorkspaceManager>,
    cleanups: std::sync::Mutex<Vec<(String, Option<String>)>>,
    stale_after_effect: Option<Arc<dyn Storage>>,
    /// Holds the first cleanup call: entered, then wait for a release.
    hold: Option<(Notify, Notify)>,
}

impl Probe {
    fn cleanups(&self) -> Vec<(String, Option<String>)> {
        self.cleanups.lock().unwrap().clone()
    }
}

#[async_trait::async_trait]
impl TaskWorkspaceManager for Probe {
    async fn prepare_for_task(
        &self,
        _: &Task,
        _: &Agent,
        _: &OrchestratorConfig,
    ) -> orch_core::Result<LocalWorkspace> {
        panic!("replay must not prepare a workspace")
    }

    async fn changed_files_for_task(&self, _: &str, _: &str) -> orch_core::Result<Vec<String>> {
        panic!("replay must not inspect a workspace")
    }

    async fn merge_back_for_task(&self, _: &str, _: &str) -> orch_core::Result<MergeResult> {
        panic!("replay must not merge")
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        self.cleanups
            .lock()
            .unwrap()
            .push((task.to_owned(), branch.map(str::to_owned)));
        if let Some((entered, release)) = &self.hold {
            entered.notify_one();
            release.notified().await;
        }
        self.inner.cleanup_for_task(task, branch).await?;
        if let Some(storage) = &self.stale_after_effect {
            let task = task.to_owned();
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
                    row.priority += 1;
                    unit.update(Entity::Task(row), revision)?;
                    Ok(())
                })
                .await
                .expect("synthetic state change after the effect");
        }
        Ok(())
    }
}

/// Evidence the finished attempt's start publishes, damaged before the finish.
#[derive(Clone, Copy, Debug)]
enum Damage {
    MissingBranch,
    MalformedBranch,
    OverlongSlug,
    ForeignBranch,
    ForeignRunPath,
    RelativeRunPath,
    ParentRunPath,
    EmptyRunPath,
    MissingTaskWorkspace,
    ConflictingTaskWorkspace,
}

const DAMAGE: [Damage; 10] = [
    Damage::MissingBranch,
    Damage::MalformedBranch,
    Damage::OverlongSlug,
    Damage::ForeignBranch,
    Damage::ForeignRunPath,
    Damage::RelativeRunPath,
    Damage::ParentRunPath,
    Damage::EmptyRunPath,
    Damage::MissingTaskWorkspace,
    Damage::ConflictingTaskWorkspace,
];

/// Damage the evidence the finished attempt's start published, before the finish.
async fn apply_damage(storage: &dyn Storage, stage: &StagedWorkspaceFinish, damage: Damage) {
    let (task, run, other) = (
        stage.record.task.clone(),
        stage.record.run.clone(),
        "tsk_other".to_owned(),
    );
    let good = stage.path.display().to_string();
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
            let Record {
                entity: Entity::Run(mut attempt),
                revision: run_revision,
                ..
            } = unit.get(EntityKind::Run, &run)?.unwrap()
            else {
                unreachable!()
            };
            let proof = row.proof.get_or_insert_with(Default::default);
            match damage {
                Damage::MissingBranch => proof.branch = None,
                Damage::MalformedBranch => proof.branch = Some("main".into()),
                Damage::OverlongSlug => {
                    proof.branch = Some(format!("orchestry/{task}/{}", "a".repeat(41)));
                }
                Damage::ForeignBranch => {
                    proof.branch = Some(format!("orchestry/{other}/x"));
                }
                Damage::ForeignRunPath => {
                    attempt.workspace_path = good.replace(&task, &other);
                    row.workspace = Some(attempt.workspace_path.clone());
                }
                Damage::RelativeRunPath => {
                    attempt.workspace_path = format!("workspaces/{task}");
                    row.workspace = Some(attempt.workspace_path.clone());
                }
                Damage::ParentRunPath => {
                    attempt.workspace_path = format!("/x/../workspaces/{task}");
                    row.workspace = Some(attempt.workspace_path.clone());
                }
                Damage::EmptyRunPath => {
                    attempt.workspace_path = String::new();
                    row.workspace = Some(String::new());
                }
                Damage::MissingTaskWorkspace => row.workspace = None,
                Damage::ConflictingTaskWorkspace => {
                    row.workspace = Some(format!("{good}-other"));
                }
            }
            unit.update(Entity::Task(row), revision)?;
            unit.update(Entity::Run(attempt), run_revision)?;
            Ok(())
        })
        .await
        .unwrap();
}

struct Case {
    f: Fixture,
    _root: BoundFixture,
    stage: StagedWorkspaceFinish,
    extra: Vec<StagedWorkspaceFinish>,
    writes: Arc<CountWrites>,
    probe: Arc<Probe>,
    spool: Arc<dyn FinishSpool>,
    deps: Option<Dependencies>,
}

impl Case {
    async fn new(kind: &str, damage: Option<Damage>, stale_after_effect: bool) -> Self {
        Self::held(kind, damage, stale_after_effect, false, &[]).await
    }

    async fn held(
        kind: &str,
        damage: Option<Damage>,
        stale_after_effect: bool,
        hold_cleanup: bool,
        extras: &[Damage],
    ) -> Self {
        let root = BoundFixture::new();
        root.init_git();
        let f = Fixture::new(kind).await;
        let deps = elapsed_stop::dependencies_for(&f, root.root.path()).await;
        let stage =
            stage_workspace_finish(&deps, "run_custody", "tsk_custody", "agt_custody").await;
        if let Some(damage) = damage {
            apply_damage(f.storage.as_ref(), &stage, damage).await;
        }
        let mut extra = Vec::new();
        for (index, damage) in extras.iter().enumerate() {
            let (run, task, agent) = (
                format!("run_damaged{index}"),
                format!("tsk_damaged{index}"),
                format!("agt_damaged{index}"),
            );
            let staged = stage_workspace_finish(&deps, &run, &task, &agent).await;
            apply_damage(f.storage.as_ref(), &staged, *damage).await;
            extra.push(staged);
        }
        let writes = Arc::new(CountWrites {
            inner: f.storage.clone(),
            task: stage.record.task.clone(),
            run: stage.record.run.clone(),
            submits: AtomicUsize::new(0),
            executes: Arc::new(AtomicUsize::new(0)),
            refuse_completion: false,
            finish_footprints: Default::default(),
            cuts: vec![],
        });
        let probe = Arc::new(Probe {
            inner: deps.workspace.clone(),
            cleanups: Default::default(),
            stale_after_effect: stale_after_effect.then(|| f.storage.clone()),
            hold: hold_cleanup.then(|| (Notify::new(), Notify::new())),
        });
        let mut counted = deps.rebound(writes.clone());
        counted.workspace = probe.clone();
        let spool = disposal_test_spool(&f).await;
        Self {
            f,
            _root: root,
            stage,
            extra,
            writes,
            probe,
            spool,
            deps: Some(counted),
        }
    }

    fn runtime(&mut self, spool: Arc<dyn FinishSpool>) -> Runtime {
        Runtime::new(
            self.deps.take().unwrap(),
            spool,
            self.stage.record.lineage.clone(),
        )
        .unwrap()
    }

    fn submits(&self) -> usize {
        self.writes.submits.load(Ordering::SeqCst)
    }

    async fn intent(&self, runtime: &Runtime) -> orch_core::store::intents::Intent {
        let ticket = runtime
            .finish
            .workspace_intent(&self.stage.record.run)
            .await
            .expect("the finish issued a removal intent");
        let stored = self
            .f
            .storage
            .read(caller())
            .await
            .unwrap()
            .read_intent(ticket.id)
            .await
            .unwrap();
        assert_eq!(stored.as_ref(), Some(&ticket), "durable intent is open");
        ticket
    }

    async fn close(self) {
        if let Some(sqlite) = &self.f.sqlite {
            sqlite.close().await.unwrap();
        }
    }
}

fn ack_spool(case: &Case, barrier: &Arc<AckBarrier>) -> Arc<AckSpool> {
    Arc::new(AckSpool {
        inner: case.spool.clone(),
        barrier: barrier.clone(),
    })
}

async fn acknowledgement_fault(kind: &str, after_unlink: bool) {
    let mut case = Case::new(kind, None, false).await;
    let barrier = Arc::new(AckBarrier {
        refusals: 2,
        unlink_before_refusal: after_unlink,
        ..Default::default()
    });
    // The first refused acknowledgement waits for a release; grant it up front.
    barrier.release.notify_one();
    let spool = ack_spool(&case, &barrier);
    spool.persist(case.stage.record.clone()).await.unwrap();
    let runtime = case.runtime(spool.clone());

    let first = runtime.recover_startup().await;
    assert!(first.is_err(), "{kind}: acknowledgement fault is reported");
    assert_eq!(case.submits(), 1, "{kind}: one finish submission");
    let intent = case.intent(&runtime).await;
    assert!(intent.done_at.is_none());
    let report = runtime.finish.report().await;
    assert_eq!(report.held_acknowledgements, 1);
    assert!(!report.claims_allowed());
    assert!(
        runtime.finish.replay_disposals().await.is_empty(),
        "{kind}: no ticket is eligible before a durable acknowledgement"
    );
    assert!(case.stage.path.is_dir());
    assert!(case.probe.cleanups().is_empty());
    assert_eq!(
        case.spool
            .select_exact(case.stage.record.clone())
            .await
            .unwrap()
            .is_some(),
        !after_unlink,
        "{kind}: the cut is {}",
        if after_unlink {
            "after the unlink"
        } else {
            "before the unlink"
        }
    );

    // A second fault while the same Owner retries: claims stay refused and the
    // finish is still not submitted again.
    assert!(runtime.admit_claim().await.is_err());
    assert_eq!(case.submits(), 1);
    assert!(case.stage.path.is_dir());
    assert!(case.probe.cleanups().is_empty());
    assert_eq!(runtime.finish.report().await.held_acknowledgements, 1);

    // The fault clears: the retained exact acknowledgement is retried, the same
    // ticket is promoted and disposed of exactly once.
    let report = runtime.recover_startup().await.expect("fault cleared");
    assert!(report.finish.claims_allowed(), "{:?}", report.finish);
    assert_eq!(report.pending_disposals, 0);
    assert_eq!(report.finish.held_acknowledgements, 0);
    assert!(!case.stage.path.exists());
    assert_eq!(
        case.probe.cleanups(),
        vec![(case.stage.record.task.clone(), case.stage.branch.clone())]
    );
    assert!(case.stage.branch.is_some());
    assert!(
        case.spool
            .select_exact(case.stage.record.clone())
            .await
            .unwrap()
            .is_none()
    );
    let view = case.f.storage.read(caller()).await.unwrap();
    assert!(
        view.read_intent(intent.id)
            .await
            .unwrap()
            .unwrap()
            .done_at
            .is_some()
    );
    drop(view);
    assert_eq!(case.submits(), 2, "{kind}: one finish and one completion");
    assert_eq!(barrier.publications.load(Ordering::SeqCst), 1);

    // A duplicate start offer and a later claim submit nothing.
    let offer = store_retirement_start(&runtime, &case.stage.record, "custody-duplicate").await;
    let duplicate = runtime.dispatch(offer).await.unwrap().wait().await.unwrap();
    assert!(
        matches!(duplicate.as_ref(), Ok(Outcome::Replay(Some(run))) if run == &case.stage.record.run)
    );
    drop(
        runtime
            .admit_claim()
            .await
            .unwrap()
            .expect("claims admitted"),
    );
    assert_eq!(case.submits(), 2);
    assert_eq!(case.probe.cleanups().len(), 1);
    runtime.shutdown().await;
    case.close().await;
}

/// One test per store, so the two genuine backends run beside each other.
macro_rules! per_store {
    ($name:ident, $run:expr) => {
        mod $name {
            use super::*;
            #[tokio::test]
            async fn file() {
                tokio::time::timeout(R2_OUTER, $run("file"))
                    .await
                    .expect("custody deadline");
            }
            #[tokio::test]
            async fn sqlite() {
                tokio::time::timeout(R2_OUTER, $run("sqlite"))
                    .await
                    .expect("custody deadline");
            }
        }
    };
}

per_store!(
    replay_keeps_one_settled_finish_through_an_acknowledgement_failure_before_the_unlink,
    |kind| acknowledgement_fault(kind, false)
);
per_store!(
    replay_keeps_one_settled_finish_through_an_acknowledgement_failure_after_the_unlink,
    |kind| acknowledgement_fault(kind, true)
);

async fn dropped_waiter_at_the_acknowledgement_barrier(kind: &str) {
    let mut case = Case::new(kind, None, false).await;
    let barrier = Arc::new(AckBarrier {
        hold_ack_retry_return: true,
        ..Default::default()
    });
    let spool = ack_spool(&case, &barrier);
    spool.persist(case.stage.record.clone()).await.unwrap();
    let runtime = case.runtime(spool);
    {
        let admission = runtime.admit_claim();
        tokio::pin!(admission);
        tokio::select! {
            () = barrier.return_held.notified() => {}
            result = &mut admission => panic!("admission returned at the barrier: {result:?}"),
        }
        // The waiter is dropped here, with the acknowledgement held.
    }
    let report = runtime.finish.report().await;
    assert_eq!(
        report.active, 1,
        "{kind}: the handoff is active until it settles"
    );
    assert!(!report.claims_allowed());
    let mut shutdown = std::pin::pin!(runtime.shutdown());
    assert!(
        futures::poll!(&mut shutdown).is_pending(),
        "{kind}: shutdown joins the detached worker"
    );
    barrier.return_release.notify_one();
    let report = shutdown.await;
    assert_eq!(case.submits(), 1);
    let intent = case.intent(&runtime).await;
    assert!(intent.done_at.is_none());
    assert!(
        runtime
            .continuations
            .disposals
            .holds(&case.stage.lease, &intent)
    );
    assert_eq!(
        report.pending_disposals, 1,
        "{kind}: custody counted after the owner joined"
    );
    assert_eq!(report.finish.active, 0);
    assert!(report.finish.recovery_required);
    assert!(!report.finish.claims_allowed());
    assert_eq!(
        report.finish.refused_replays, 0,
        "{kind}: not counted twice"
    );
    assert!(case.stage.path.is_dir());
    assert!(case.probe.cleanups().is_empty());
    case.close().await;
}

per_store!(
    a_dropped_waiter_at_the_acknowledgement_barrier_leaves_the_joined_report_honest,
    dropped_waiter_at_the_acknowledgement_barrier
);

async fn dropped_waiter_during_the_handoff(kind: &str) {
    let mut case = Case::held(kind, None, false, true, &[]).await;
    let spool = case.spool.clone();
    spool.persist(case.stage.record.clone()).await.unwrap();
    let runtime = case.runtime(spool);
    let (entered, release) = case.probe.hold.as_ref().unwrap();
    {
        let admission = runtime.admit_claim();
        tokio::pin!(admission);
        tokio::select! {
            () = entered.notified() => {}
            result = &mut admission => panic!("admission returned during the handoff: {result:?}"),
        }
        // The waiter is dropped here, with the checked removal in flight.
    }
    let report = runtime.finish.report().await;
    assert_eq!(
        report.active, 1,
        "{kind}: the handoff stays active until it settles"
    );
    assert!(!report.claims_allowed());
    assert!(case.stage.path.is_dir());
    let mut shutdown = std::pin::pin!(runtime.shutdown());
    assert!(futures::poll!(&mut shutdown).is_pending());
    release.notify_one();
    let report = shutdown.await;
    assert_eq!(report.finish.active, 0);
    assert_eq!(report.pending_disposals, 0, "{kind}: the removal settled");
    assert!(!case.stage.path.exists());
    assert_eq!(case.probe.cleanups().len(), 1);
    assert_eq!(case.submits(), 2);
    let view = case.f.storage.read(caller()).await.unwrap();
    let intent = view.read_intent(1).await.unwrap().unwrap();
    assert!(intent.done_at.is_some(), "{kind}: completed exactly once");
    drop(view);
    case.close().await;
}

per_store!(
    a_dropped_waiter_during_the_handoff_leaves_it_active_until_it_settles,
    dropped_waiter_during_the_handoff
);

/// A valid finish beside one finish for each way the evidence can be damaged. The
/// damaged ones are refused before the port and stay pending; the valid one is
/// still disposed of.
async fn refused_evidence(kind: &str) {
    let mut case = Case::held(kind, None, false, false, &DAMAGE).await;
    let spool = case.spool.clone();
    spool.persist(case.stage.record.clone()).await.unwrap();
    for staged in &case.extra {
        spool.persist(staged.record.clone()).await.unwrap();
    }
    let runtime = case.runtime(spool);
    let report = runtime.recover_startup().await.expect("recovery completes");
    assert_eq!(report.finish.refused_replays, DAMAGE.len(), "{kind}");
    assert!(report.finish.recovery_required);
    assert!(!report.finish.claims_allowed());
    assert_eq!(report.pending_disposals, 0, "{kind}: none was registered");
    assert_eq!(
        case.probe.cleanups(),
        vec![(case.stage.record.task.clone(), case.stage.branch.clone())],
        "{kind}: only the valid replay reached the port"
    );
    assert!(!case.stage.path.exists());
    let view = case.f.storage.read(caller()).await.unwrap();
    for (damage, staged) in DAMAGE.iter().zip(&case.extra) {
        let label = format!("{kind} {damage:?}");
        assert!(staged.path.is_dir(), "{label}: workspace untouched");
        let ticket = runtime
            .finish
            .workspace_intent(&staged.record.run)
            .await
            .unwrap_or_else(|| panic!("{label}: ticket kept"));
        let stored = view.read_intent(ticket.id).await.unwrap();
        assert_eq!(stored.as_ref(), Some(&ticket), "{label}: intent pending");
        assert!(ticket.done_at.is_none(), "{label}");
        assert!(
            case.spool
                .select_exact(staged.record.clone())
                .await
                .unwrap()
                .is_none(),
            "{label}: the settled finish is retired exactly"
        );
    }
    drop(view);
    assert_eq!(
        case.submits(),
        DAMAGE.len() + 2,
        "{kind}: finishes + one completion"
    );
    assert!(matches!(
        runtime.admit_claim().await.unwrap(),
        Err(Blocked::Recovery)
    ));
    assert_eq!(case.probe.cleanups().len(), 1);
    assert_eq!(case.submits(), DAMAGE.len() + 2);
    runtime.shutdown().await;
    case.close().await;
}

per_store!(
    replay_refuses_missing_malformed_foreign_or_conflicting_evidence_before_the_port,
    refused_evidence
);

/// The conversion refusal is independent of the acknowledgement: it reaches the
/// shared report even when the only waiter is gone.
async fn refusal_after_a_dropped_waiter(kind: &str) {
    let mut case = Case::held(kind, Some(Damage::MissingBranch), false, false, &[]).await;
    let barrier = Arc::new(AckBarrier {
        hold_ack_retry_return: true,
        ..Default::default()
    });
    let spool = ack_spool(&case, &barrier);
    spool.persist(case.stage.record.clone()).await.unwrap();
    let runtime = case.runtime(spool);
    {
        let admission = runtime.admit_claim();
        tokio::pin!(admission);
        tokio::select! {
            () = barrier.return_held.notified() => {}
            result = &mut admission => panic!("admission returned at the barrier: {result:?}"),
        }
    }
    let mut shutdown = std::pin::pin!(runtime.shutdown());
    assert!(futures::poll!(&mut shutdown).is_pending());
    barrier.return_release.notify_one();
    let report = shutdown.await;
    assert_eq!(report.finish.refused_replays, 1, "{kind}");
    assert!(report.finish.recovery_required);
    assert!(!report.finish.claims_allowed());
    assert_eq!(report.pending_disposals, 0, "{kind}: not counted twice");
    assert!(case.probe.cleanups().is_empty());
    assert!(case.stage.path.is_dir());
    assert_eq!(case.submits(), 1);
    let intent = case.intent(&runtime).await;
    assert!(intent.done_at.is_none());
    case.close().await;
}

per_store!(
    a_conversion_refusal_reaches_the_shared_report_when_the_waiter_is_dropped,
    refusal_after_a_dropped_waiter
);

async fn valid_evidence(kind: &str) {
    {
        let mut case = Case::new(kind, None, false).await;
        let spool = case.spool.clone();
        spool.persist(case.stage.record.clone()).await.unwrap();
        let runtime = case.runtime(spool);
        let report = runtime.recover_startup().await.unwrap();
        assert!(report.finish.claims_allowed(), "{kind}");
        assert_eq!(
            case.probe.cleanups(),
            vec![(case.stage.record.task.clone(), case.stage.branch.clone())]
        );
        assert!(
            case.stage.branch.as_deref().is_some_and(|branch| {
                recorded_branch_names_task(&case.stage.record.task, branch)
            })
        );
        assert_eq!(case.submits(), 2);
        assert!(!case.stage.path.exists());
        runtime.shutdown().await;
        case.close().await;
    }
}

async fn stale_between_effect_and_completion(kind: &str) {
    {
        let mut case = Case::new(kind, None, true).await;
        let spool = case.spool.clone();
        spool.persist(case.stage.record.clone()).await.unwrap();
        let runtime = case.runtime(spool);
        let report = runtime.recover_startup().await.unwrap();
        let intent = case.intent(&runtime).await;
        assert_eq!(case.probe.cleanups().len(), 1, "{kind}: the effect ran");
        assert!(!case.stage.path.exists(), "{kind}: the workspace is gone");
        assert!(intent.done_at.is_none(), "{kind}: completion was refused");
        assert!(
            runtime
                .continuations
                .disposals
                .holds(&case.stage.lease, &intent)
        );
        assert_eq!(report.pending_disposals, 1);
        assert!(report.finish.recovery_required);
        assert!(!report.finish.claims_allowed());
        assert!(matches!(
            runtime.admit_claim().await.unwrap(),
            Err(Blocked::Recovery)
        ));
        assert_eq!(case.probe.cleanups().len(), 1, "{kind}: no second removal");
        runtime.shutdown().await;
        case.close().await;
    }
}

per_store!(
    replay_with_valid_evidence_calls_the_port_once_with_the_recorded_branch,
    valid_evidence
);
per_store!(
    state_changed_between_the_effect_and_completion_keeps_the_intent_pending,
    stale_between_effect_and_completion
);

#[test]
fn the_recorded_branch_grammar_is_the_whole_name_of_the_bound_task() {
    let task = "tsk_abc123";
    for valid in [
        "orchestry/tsk_abc123/fix-it",
        "orchestry/tsk_abc123/0",
        "orchestry/tsk_abc123/tsk_abc123",
    ] {
        assert!(recorded_branch_names_task(task, valid), "{valid}");
    }
    let long = format!("orchestry/{task}/{}", "a".repeat(41));
    let edge = format!("orchestry/{task}/{}", "a".repeat(40));
    assert!(recorded_branch_names_task(task, &edge));
    for invalid in [
        "main",
        "orchestry/tsk_abc123",
        "orchestry/tsk_abc123/",
        "orchestry/tsk_abc123/Upper",
        "orchestry/tsk_abc123/a/b",
        "orchestry/tsk_other/x",
        "orchestry/TSK_ABC123/x",
        "refs/heads/orchestry/tsk_abc123/x",
        "orchestry//tsk_abc123/x",
        long.as_str(),
    ] {
        assert!(!recorded_branch_names_task(task, invalid), "{invalid}");
    }
    for task in ["", ".", "..", "a/b", "a b"] {
        assert!(!recorded_branch_names_task(
            task,
            &format!("orchestry/{task}/x")
        ));
    }
}
