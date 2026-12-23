//! Replay disposal custody (#782): a settled replay survives acknowledgement
//! faults, a detached handoff stays visible, and a replayed removal is refused
//! because nothing independent binds a branch to the finished attempt (#834).
//! Counts come from the tickets, so a failed pass can neither erase nor hide one.
//! The Owner counts the store's pending removals no ticket accounts for, whether
//! an earlier process left them or a write of this process that kept no ticket.
//! Both genuine stores, one real checked workspace per finish.
use super::replay::{R2_OUTER, store_retirement_start};
use super::*;
use std::collections::BTreeSet;
use std::sync::atomic::AtomicBool;

/// Records every cleanup call and refuses every other workspace operation. A
/// replayed removal must never reach it; if one does, the real removal runs so
/// the test sees the damage as well as the call.
struct Probe {
    inner: Arc<dyn TaskWorkspaceManager>,
    cleanups: std::sync::Mutex<Vec<(String, Option<String>)>>,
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
        self.inner.cleanup_for_task(task, branch).await
    }
}

/// Fails traversal and chosen acknowledgements on demand, so a recovery pass can
/// be cut short at an exact point.
#[derive(Default)]
struct Faults {
    traverse: AtomicBool,
    /// Fail the next traversal once any acknowledgement has succeeded.
    trip_after_acknowledgement: AtomicBool,
    acknowledge: std::sync::Mutex<BTreeSet<String>>,
}

struct FaultSpool {
    inner: Arc<dyn FinishSpool>,
    faults: Arc<Faults>,
}

struct FaultSelection {
    inner: Arc<dyn SelectedFinish>,
    faults: Arc<Faults>,
}

#[async_trait::async_trait]
impl SelectedFinish for FaultSelection {
    fn record(&self) -> &StoredFinish {
        self.inner.record()
    }

    async fn acknowledge(&self) -> SpoolResult<()> {
        if let StoredFinish::V2(record) = self.record()
            && self
                .faults
                .acknowledge
                .lock()
                .unwrap()
                .contains(&record.run)
        {
            return Err(SpoolError::Unavailable);
        }
        self.inner.acknowledge().await?;
        if self
            .faults
            .trip_after_acknowledgement
            .load(Ordering::SeqCst)
        {
            self.faults.traverse.store(true, Ordering::SeqCst);
        }
        Ok(())
    }
}

#[async_trait::async_trait]
impl FinishSpool for FaultSpool {
    async fn persist(&self, record: FinishRecord) -> SpoolResult<()> {
        self.inner.persist(record).await
    }

    async fn select(&self) -> SpoolResult<Selection> {
        self.inner.select().await
    }

    async fn traverse(&self, cursor: &FinishTraversal) -> SpoolResult<TraversalStep> {
        if self.faults.traverse.load(Ordering::SeqCst) {
            return Err(SpoolError::Unavailable);
        }
        let mut step = self.inner.traverse(cursor).await?;
        if let Some(Ok(selected)) = &step.entry {
            step.entry = Some(Ok(Arc::new(FaultSelection {
                inner: selected.clone(),
                faults: self.faults.clone(),
            })));
        }
        Ok(step)
    }

    async fn select_exact(
        &self,
        record: FinishRecord,
    ) -> SpoolResult<Option<Arc<dyn SelectedFinish>>> {
        self.inner.select_exact(record).await
    }
}

/// How the evidence the finished attempt's start published differs from the
/// well-formed record. Replay refuses every one of them, and the well-formed one
/// too: only evidence independent of the task's own mutable proof could authorize
/// a branch, and none exists.
#[derive(Clone, Copy, Debug)]
enum Damage {
    /// Matching proof, paths and attempt: the case an inference would accept.
    WellFormed,
    /// A valid R106 name of the same task, but not the worktree's real branch.
    AlternateBranch,
    /// The checkout is gone while the real branch ref remains.
    AbsentCheckout,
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
    if matches!(damage, Damage::AbsentCheckout) {
        std::fs::remove_dir_all(&stage.path).unwrap();
    }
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
                Damage::WellFormed | Damage::AbsentCheckout => {}
                Damage::AlternateBranch => {
                    proof.branch = Some(format!("orchestry/{task}/alternate"));
                }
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
    root: BoundFixture,
    stage: StagedWorkspaceFinish,
    extra: Vec<StagedWorkspaceFinish>,
    writes: Arc<CountWrites>,
    probe: Arc<Probe>,
    spool: Arc<dyn FinishSpool>,
    base: Dependencies,
    deps: Option<Dependencies>,
}

impl Case {
    async fn new(kind: &str, damage: Damage) -> Self {
        Self::held(kind, damage, &[]).await
    }

    async fn held(kind: &str, damage: Damage, extras: &[Damage]) -> Self {
        let root = BoundFixture::new();
        root.init_git();
        let f = Fixture::new(kind).await;
        let deps = elapsed_stop::dependencies_for(&f, root.root.path()).await;
        let stage =
            stage_workspace_finish(&deps, "run_custody", "tsk_custody", "agt_custody").await;
        apply_damage(f.storage.as_ref(), &stage, damage).await;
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
        });
        let mut counted = deps.rebound(writes.clone());
        counted.workspace = probe.clone();
        let spool = disposal_test_spool(&f).await;
        Self {
            f,
            root,
            stage,
            extra,
            writes,
            probe,
            spool,
            base: deps,
            deps: Some(counted),
        }
    }

    /// A second runtime over the same stores and workspaces, as after a restart:
    /// a fresh Owner whose custody starts empty.
    fn restarted(&self, storage: Arc<dyn Storage>, spool: Arc<dyn FinishSpool>) -> Runtime {
        let mut deps = self.base.rebound(storage);
        deps.workspace = self.probe.clone();
        Runtime::new(deps, spool, self.stage.record.lineage.clone()).unwrap()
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

    /// Open workspace-removal intents in the store: ids are allocated in order, so
    /// the first absent id ends the list.
    async fn open_intents(&self) -> usize {
        let view = self.f.storage.read(caller()).await.unwrap();
        let (mut open, mut id) = (0, 1);
        while let Some(intent) = view.read_intent(id).await.unwrap() {
            open += usize::from(intent.done_at.is_none());
            id += 1;
        }
        open
    }

    /// The Owner's ticket for a finish, checked against the stored intent.
    async fn intent(&self, runtime: &Runtime, run: &str) -> orch_core::store::intents::Intent {
        let ticket = runtime
            .finish
            .workspace_intent(run)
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
        assert!(ticket.done_at.is_none());
        ticket
    }

    /// The worktree's branch ref, read from the repository's own ref files so no
    /// process is spawned: a loose ref, or a line of `packed-refs`.
    fn branch_ref_exists(&self, staged: &StagedWorkspaceFinish) -> bool {
        let branch = staged.branch.as_deref().expect("a worktree branch");
        let git = self.root.root.path().join(".git");
        git.join("refs/heads").join(branch).is_file()
            || std::fs::read_to_string(git.join("packed-refs")).is_ok_and(|packed| {
                packed
                    .lines()
                    .any(|l| l.ends_with(&format!(" refs/heads/{branch}")))
            })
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

fn fault_spool(case: &Case) -> (Arc<FaultSpool>, Arc<Faults>) {
    let faults = Arc::new(Faults::default());
    (
        Arc::new(FaultSpool {
            inner: case.spool.clone(),
            faults: faults.clone(),
        }),
        faults,
    )
}

/// The counts a joined or live report must show, each ticket once.
#[track_caller]
fn assert_counts(
    label: &str,
    report: &crate::orchestrator::lifecycle_v2::finish::owner::Report,
    held: usize,
    awaiting: usize,
    refused: usize,
) {
    assert_eq!(report.held_acknowledgements, held, "{label}: held");
    assert_eq!(report.awaiting_handoff, awaiting, "{label}: awaiting");
    assert_eq!(report.refused_replays, refused, "{label}: refused");
    assert!(!report.claims_allowed(), "{label}: claims stay closed");
}

async fn acknowledgement_fault(kind: &str, after_unlink: bool) {
    let mut case = Case::new(kind, Damage::WellFormed).await;
    let run = case.stage.record.run.clone();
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
    case.intent(&runtime, &run).await;
    assert_counts(kind, &runtime.finish.report().await, 1, 0, 0);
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
    assert_counts(kind, &runtime.finish.report().await, 1, 0, 0);

    // The fault clears: the retained exact acknowledgement is retried and the
    // same ticket is judged once. Nothing authorizes its removal, so the intent
    // stays pending, the workspace is untouched and the finish is not repeated.
    let report = runtime.recover_startup().await.expect("fault cleared");
    assert_counts(kind, &report.finish, 0, 0, 1);
    assert!(report.finish.recovery_required);
    assert_eq!(report.pending_disposals, 0);
    assert!(case.stage.path.is_dir());
    assert!(case.probe.cleanups().is_empty());
    assert!(
        case.spool
            .select_exact(case.stage.record.clone())
            .await
            .unwrap()
            .is_none(),
        "{kind}: the settled finish is retired exactly"
    );
    case.intent(&runtime, &run).await;
    assert_eq!(case.open_intents().await, 1);
    assert_eq!(case.submits(), 1, "{kind}: the finish and nothing else");
    assert_eq!(barrier.publications.load(Ordering::SeqCst), 1);

    // A duplicate start offer and a later claim submit nothing and stay blocked.
    let offer = store_retirement_start(&runtime, &case.stage.record, "custody-duplicate").await;
    let duplicate = runtime.dispatch(offer).await.unwrap().wait().await.unwrap();
    assert!(
        matches!(duplicate.as_ref(), Ok(Outcome::Replay(Some(run))) if run == &case.stage.record.run),
        "{kind}: a duplicate start replays the recorded run"
    );
    assert!(matches!(
        runtime.admit_claim().await.unwrap(),
        Err(Blocked::Recovery)
    ));
    assert_eq!(case.submits(), 1);
    assert!(case.probe.cleanups().is_empty());
    assert_counts(kind, &runtime.finish.report().await, 0, 0, 1);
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

/// The waiter is dropped while the acknowledgement is held; the detached worker
/// finishes, judges the ticket and leaves it in the joined report.
async fn dropped_waiter_at_the_acknowledgement_barrier(kind: &str) {
    let mut case = Case::new(kind, Damage::WellFormed).await;
    let run = case.stage.record.run.clone();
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
    assert_eq!(report.finish.active, 0);
    assert_counts(kind, &report.finish, 0, 0, 1);
    assert!(report.finish.recovery_required);
    assert_eq!(
        report.pending_disposals, 0,
        "{kind}: a refused ticket is not also registered"
    );
    assert_eq!(
        case.open_intents().await,
        1,
        "{kind}: the joined counts match the open intents"
    );
    case.intent(&runtime, &run).await;
    assert_eq!(case.submits(), 1);
    assert!(case.stage.path.is_dir());
    assert!(case.probe.cleanups().is_empty());
    case.close().await;
}

per_store!(
    a_dropped_waiter_at_the_acknowledgement_barrier_leaves_the_joined_report_honest,
    dropped_waiter_at_the_acknowledgement_barrier
);

/// Recover a set of finishes in one runtime and require every one of them to be
/// refused before the port: intents pending, workspaces untouched, counted once.
async fn refused_before_the_port(kind: &str, primary: Damage, extras: &[Damage]) {
    let mut case = Case::held(kind, primary, extras).await;
    let spool = case.spool.clone();
    spool.persist(case.stage.record.clone()).await.unwrap();
    for staged in &case.extra {
        spool.persist(staged.record.clone()).await.unwrap();
    }
    let total = 1 + extras.len();
    let runtime = case.runtime(spool);
    let report = runtime.recover_startup().await.expect("recovery completes");
    assert_counts(kind, &report.finish, 0, 0, total);
    assert!(report.finish.recovery_required);
    assert_eq!(report.pending_disposals, 0, "{kind}: none was registered");
    assert!(
        case.probe.cleanups().is_empty(),
        "{kind}: zero workspace calls"
    );
    let view = case.f.storage.read(caller()).await.unwrap();
    let mut staged: Vec<_> = vec![(primary, &case.stage)];
    staged.extend(extras.iter().copied().zip(&case.extra));
    for (damage, staged) in &staged {
        let label = format!("{kind} {damage:?}");
        if matches!(damage, Damage::AbsentCheckout) {
            assert!(!staged.path.exists(), "{label}");
            assert!(
                case.branch_ref_exists(staged),
                "{label}: the real branch ref remains"
            );
        } else {
            assert!(staged.path.is_dir(), "{label}: workspace untouched");
        }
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
    assert_eq!(case.open_intents().await, total, "{kind}");
    assert_eq!(
        case.submits(),
        total,
        "{kind}: one finish each, no completion"
    );

    // Judging them again counts them again from the tickets, not on top.
    assert!(matches!(
        runtime.admit_claim().await.unwrap(),
        Err(Blocked::Recovery)
    ));
    assert_counts(kind, &runtime.finish.report().await, 0, 0, total);
    assert!(case.probe.cleanups().is_empty());
    assert_eq!(case.submits(), total);
    runtime.shutdown().await;
    case.close().await;
}

async fn refused_damaged_evidence(kind: &str) {
    refused_before_the_port(kind, Damage::WellFormed, &DAMAGE).await;
}

/// Evidence an inference would accept: matching proof, a valid same-task branch
/// that is not the worktree's, and an absent checkout beside a surviving ref.
async fn refused_without_a_witness(kind: &str) {
    refused_before_the_port(
        kind,
        Damage::WellFormed,
        &[Damage::AlternateBranch, Damage::AbsentCheckout],
    )
    .await;
}

per_store!(
    replay_refuses_missing_malformed_foreign_or_conflicting_evidence_before_the_port,
    refused_damaged_evidence
);
per_store!(
    replay_refuses_matching_proof_an_alternate_branch_and_an_absent_checkout_without_a_witness,
    refused_without_a_witness
);

/// A pass that fails in traversal after a refusal leaves the refusal count and
/// the open intent as they were.
async fn refusal_then_traversal_error(kind: &str) {
    let mut case = Case::new(kind, Damage::WellFormed).await;
    let run = case.stage.record.run.clone();
    let (spool, faults) = fault_spool(&case);
    spool.persist(case.stage.record.clone()).await.unwrap();
    let runtime = case.runtime(spool);
    let report = runtime.recover_startup().await.expect("first pass");
    assert_counts(kind, &report.finish, 0, 0, 1);

    faults.traverse.store(true, Ordering::SeqCst);
    assert!(runtime.admit_claim().await.is_err(), "{kind}: pass fails");
    let live = runtime.finish.report().await;
    assert_counts(kind, &live, 0, 0, 1);
    assert!(live.last_error.is_some() && live.recovery_required);

    // The failed pass is retried: still one refusal for one ticket.
    faults.traverse.store(false, Ordering::SeqCst);
    assert!(matches!(
        runtime.admit_claim().await.unwrap(),
        Err(Blocked::Recovery)
    ));
    let report = runtime.shutdown().await;
    assert_counts(kind, &report.finish, 0, 0, 1);
    assert_eq!(report.pending_disposals, 0);
    assert_eq!(case.open_intents().await, 1);
    case.intent(&runtime, &run).await;
    assert_eq!(case.submits(), 1, "{kind}: no second settlement");
    assert!(case.probe.cleanups().is_empty());
    assert!(case.stage.path.is_dir());
    case.close().await;
}

/// A ticket acknowledged by a pass that then fails before its handoff is still
/// reported, once, until a completed handoff judges it.
async fn acknowledgement_then_spool_error_before_the_handoff(kind: &str) {
    let mut case = Case::held(kind, Damage::WellFormed, &[Damage::WellFormed]).await;
    let (spool, faults) = fault_spool(&case);
    faults
        .trip_after_acknowledgement
        .store(true, Ordering::SeqCst);
    spool.persist(case.stage.record.clone()).await.unwrap();
    spool.persist(case.extra[0].record.clone()).await.unwrap();
    let runtime = case.runtime(spool);
    assert!(
        runtime.recover_startup().await.is_err(),
        "{kind}: the second traversal fails"
    );
    // Exactly one finish was settled and acknowledged, and nothing judged it.
    let live = runtime.finish.report().await;
    assert_counts(kind, &live, 0, 1, 0);
    assert!(live.recovery_required);
    assert_eq!(case.submits(), 1);
    assert_eq!(case.open_intents().await, 1);
    assert!(case.probe.cleanups().is_empty());

    // Retry: the second finish settles, both tickets are judged once each.
    faults
        .trip_after_acknowledgement
        .store(false, Ordering::SeqCst);
    faults.traverse.store(false, Ordering::SeqCst);
    let report = runtime.recover_startup().await.expect("retry");
    assert_counts(kind, &report.finish, 0, 0, 2);
    assert_eq!(report.pending_disposals, 0);
    assert_eq!(case.open_intents().await, 2);
    assert_eq!(case.submits(), 2, "{kind}: each finish settled once");
    let report = runtime.shutdown().await;
    assert_counts(kind, &report.finish, 0, 0, 2);
    assert_eq!(case.open_intents().await, 2);
    assert!(case.probe.cleanups().is_empty());
    assert!(case.stage.path.is_dir() && case.extra[0].path.is_dir());
    case.close().await;
}

/// One ticket refused earlier, one acknowledged by a failed pass and one still
/// held: three open intents, three counts, then retry and shutdown.
async fn mixed_tickets_retry_and_shutdown(kind: &str) {
    let mut case = Case::held(
        kind,
        Damage::WellFormed,
        &[Damage::WellFormed, Damage::WellFormed],
    )
    .await;
    let (spool, faults) = fault_spool(&case);
    let refused = case.stage.record.clone();
    let runtime = case.runtime(spool.clone());

    // 1. One finish is settled, acknowledged and refused by a complete pass.
    spool.persist(refused.clone()).await.unwrap();
    let report = runtime.recover_startup().await.expect("complete pass");
    assert_counts(kind, &report.finish, 0, 0, 1);

    // 2. Two more are published. The first the traversal reaches is acknowledged,
    // then a spool error ends its pass before the handoff.
    let (a, b) = (case.extra[0].record.clone(), case.extra[1].record.clone());
    spool.persist(a.clone()).await.unwrap();
    spool.persist(b.clone()).await.unwrap();
    let Some(Ok(first)) = case
        .spool
        .traverse(&FinishTraversal::default())
        .await
        .unwrap()
        .entry
    else {
        panic!("a published finish is traversed first");
    };
    let StoredFinish::V2(first) = first.record() else {
        panic!("a current finish");
    };
    let held = if first.run == a.run { b } else { a };
    faults
        .trip_after_acknowledgement
        .store(true, Ordering::SeqCst);
    assert!(runtime.recover_startup().await.is_err());
    assert_counts(kind, &runtime.finish.report().await, 0, 1, 1);
    assert_eq!(case.submits(), 2);

    // 3. The other is settled but cannot be acknowledged. The failed pass keeps
    // all three visible, each once: the awaiting ticket is judged only by a
    // completed handoff.
    faults
        .trip_after_acknowledgement
        .store(false, Ordering::SeqCst);
    faults.traverse.store(false, Ordering::SeqCst);
    faults.acknowledge.lock().unwrap().insert(held.run.clone());
    assert!(runtime.recover_startup().await.is_err());
    let live = runtime.finish.report().await;
    assert_counts(kind, &live, 1, 1, 1);
    assert_eq!(case.open_intents().await, 3, "{kind}: counts match intents");
    assert_eq!(case.submits(), 3);

    // 4. Retry: the held acknowledgement clears and every ticket is judged.
    faults.acknowledge.lock().unwrap().clear();
    let report = runtime.recover_startup().await.expect("retry");
    assert_counts(kind, &report.finish, 0, 0, 3);
    assert_eq!(report.pending_disposals, 0, "{kind}: none registered twice");
    assert_eq!(case.submits(), 3, "{kind}: no finish settled twice");
    assert!(case.probe.cleanups().is_empty(), "{kind}: no disposal");

    // 5. Shutdown joins and reports the same three, still open.
    let report = runtime.shutdown().await;
    assert_counts(kind, &report.finish, 0, 0, 3);
    assert_eq!(report.pending_disposals, 0);
    assert_eq!(case.open_intents().await, 3);
    for staged in std::iter::once(&case.stage).chain(&case.extra) {
        assert!(staged.path.is_dir());
    }
    case.close().await;
}

per_store!(
    a_traversal_error_after_a_refusal_keeps_the_refusal_count,
    refusal_then_traversal_error
);
per_store!(
    a_spool_error_after_an_acknowledgement_keeps_the_ticket_visible_before_the_handoff,
    acknowledgement_then_spool_error_before_the_handoff
);
per_store!(
    mixed_held_awaiting_and_refused_tickets_are_each_counted_once_through_retry_and_shutdown,
    mixed_tickets_retry_and_shutdown
);

/// Each kind of unresolved replay custody, and an unfinished inventory of pending
/// removals, closes claims by itself, whether or not a failed pass also marked
/// recovery as required. A counted removal does not: it holds only its own task
/// (E451).
#[test]
fn each_unresolved_custody_count_closes_claims_on_its_own() {
    use crate::orchestrator::lifecycle_v2::finish::owner::Report;
    let clean = Report {
        recovered: true,
        ..Default::default()
    };
    assert!(clean.claims_allowed());
    let held = Report {
        held_acknowledgements: 1,
        ..clean.clone()
    };
    let awaiting = Report {
        awaiting_handoff: 1,
        ..clean.clone()
    };
    let refused = Report {
        refused_replays: 1,
        ..clean.clone()
    };
    let leftover = Report {
        unowned_removals: 1,
        ..clean.clone()
    };
    let incomplete = Report {
        inventory_incomplete: true,
        ..clean.clone()
    };
    for (kind, report) in [
        ("held", held),
        ("awaiting", awaiting),
        ("refused", refused),
        ("incomplete", incomplete),
    ] {
        assert!(!report.claims_allowed(), "{kind}");
    }
    assert!(leftover.claims_allowed());
}

/// Counts the pages of pending intents a snapshot serves and can fail one.
#[derive(Default)]
struct Pages {
    calls: AtomicUsize,
    widest: AtomicUsize,
    /// Fail the call with this number, counted from one; zero fails none.
    fail_at: AtomicUsize,
    /// Serve the first page again whatever the cursor says: a store whose pages
    /// do not advance. Calls beyond the sixth fail so a missing check ends.
    stuck: AtomicBool,
}

struct PagedStorage {
    inner: Arc<dyn Storage>,
    pages: Arc<Pages>,
}

struct PagedView {
    inner: Box<dyn ReadSnapshot>,
    pages: Arc<Pages>,
}

#[async_trait::async_trait]
impl Storage for PagedStorage {
    async fn read(&self, caller: Caller) -> orch_core::store::Result<Box<dyn ReadSnapshot>> {
        Ok(Box::new(PagedView {
            inner: self.inner.read(caller).await?,
            pages: self.pages.clone(),
        }))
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

#[async_trait::async_trait]
impl orch_core::store::intents::IntentRead for PagedView {
    async fn read_intent(&self, id: u64) -> orch_core::store::Result<Option<Intent>> {
        self.inner.read_intent(id).await
    }

    async fn read_pending_intents(
        &self,
        after: u64,
        limit: usize,
    ) -> orch_core::store::Result<Vec<Intent>> {
        let call = self.pages.calls.fetch_add(1, Ordering::SeqCst) + 1;
        self.pages.widest.fetch_max(limit, Ordering::SeqCst);
        if call == self.pages.fail_at.load(Ordering::SeqCst)
            || (self.pages.stuck.load(Ordering::SeqCst) && call > 6)
        {
            return Err(StoreError::Backend(orch_core::Error::other(
                "synthetic page refusal",
            )));
        }
        let after = if self.pages.stuck.load(Ordering::SeqCst) {
            0
        } else {
            after
        };
        self.inner.read_pending_intents(after, limit).await
    }
}

#[async_trait::async_trait]
impl orch_core::store::finish::FinishRead for PagedView {
    async fn read_run_usage(
        &self,
        run: &str,
    ) -> orch_core::store::Result<Option<orch_core::RunUsage>> {
        self.inner.read_run_usage(run).await
    }

    async fn read_run_result(
        &self,
        run: &str,
    ) -> orch_core::store::Result<Option<orch_core::store::finish::RunResult>> {
        self.inner.read_run_result(run).await
    }

    async fn read_totals(
        &self,
    ) -> orch_core::store::Result<orch_core::store::finish::ProjectTotals> {
        self.inner.read_totals().await
    }
}

#[async_trait::async_trait]
impl orch_core::store::retries::stream::RetryTextRead for PagedView {
    async fn read_retry_text(
        &self,
        after: Option<&orch_core::store::retries::RetryCursor>,
        limit: usize,
        sink: Box<dyn orch_core::store::retries::stream::RetryTextSink>,
        cancellation: tokio_util::sync::CancellationToken,
    ) -> std::result::Result<
        orch_core::store::retries::stream::RetryTextPage,
        orch_core::store::retries::stream::RetryStreamError,
    > {
        self.inner
            .read_retry_text(after, limit, sink, cancellation)
            .await
    }
}

#[async_trait::async_trait]
impl orch_core::store::attention::AttentionRead for PagedView {
    async fn read_attention(
        &self,
        id: u64,
    ) -> orch_core::store::Result<Option<orch_core::store::attention::Attention>> {
        self.inner.read_attention(id).await
    }

    async fn read_attention_page(
        &self,
        filter: orch_core::store::attention::AttentionFilter,
        after: Option<&orch_core::store::attention::AttentionCursor>,
        limit: usize,
    ) -> orch_core::store::Result<orch_core::store::attention::AttentionPage> {
        self.inner.read_attention_page(filter, after, limit).await
    }
}

#[async_trait::async_trait]
impl orch_core::store::events::EventRead for PagedView {
    async fn read_events(
        &self,
        run: &str,
        after_seq: u64,
        limit: usize,
    ) -> orch_core::store::Result<Vec<orch_core::store::events::SequencedEvent>> {
        self.inner.read_events(run, after_seq, limit).await
    }

    async fn read_events_tail(
        &self,
        run: &str,
        count: usize,
    ) -> orch_core::store::Result<Vec<orch_core::store::events::SequencedEvent>> {
        self.inner.read_events_tail(run, count).await
    }

    async fn read_event_gaps(
        &self,
        run: &str,
    ) -> orch_core::store::Result<Vec<orch_core::store::events::EventGap>> {
        self.inner.read_event_gaps(run).await
    }
}

#[async_trait::async_trait]
impl orch_core::store::leases::LeaseRead for PagedView {
    async fn read_lease(&self, task: &str) -> orch_core::store::Result<Option<Lease>> {
        self.inner.read_lease(task).await
    }

    async fn read_agent_lease(&self, agent: &str) -> orch_core::store::Result<Option<Lease>> {
        self.inner.read_agent_lease(agent).await
    }

    async fn read_leases(&self) -> orch_core::store::Result<Vec<Lease>> {
        self.inner.read_leases().await
    }
}

#[async_trait::async_trait]
impl orch_core::store::retries::RetryRead for PagedView {
    async fn read_retry(
        &self,
        task: &str,
    ) -> orch_core::store::Result<Option<orch_core::store::retries::Retry>> {
        self.inner.read_retry(task).await
    }

    async fn read_due_retries(
        &self,
        now_ms: i64,
        limit: usize,
    ) -> orch_core::store::Result<Vec<orch_core::store::retries::Retry>> {
        self.inner.read_due_retries(now_ms, limit).await
    }

    async fn read_retries(
        &self,
        after: Option<&orch_core::store::retries::RetryCursor>,
        limit: usize,
    ) -> orch_core::store::Result<orch_core::store::retries::RetryPage> {
        self.inner.read_retries(after, limit).await
    }
}

impl orch_core::store::expiry::ExpiryRead for PagedView {}

#[async_trait::async_trait]
impl ReadSnapshot for PagedView {
    fn caller(&self) -> &Caller {
        self.inner.caller()
    }

    async fn get(&self, kind: EntityKind, id: &str) -> orch_core::store::Result<Option<Record>> {
        self.inner.get(kind, id).await
    }

    async fn list(
        &self,
        filter: &Filter,
        page: &PageRequest,
    ) -> orch_core::store::Result<orch_core::store::Page<Record>> {
        self.inner.list(filter, page).await
    }
}

use crate::orchestrator::lifecycle_v2::finish::owner::INVENTORY_PAGE;
use orch_core::store::intents::{Intent, IntentPayload};

/// Every pending intent, oldest first.
async fn pending(storage: &dyn Storage) -> Vec<Intent> {
    let view = storage.read(caller()).await.unwrap();
    view.read_pending_intents(0, 1_000).await.unwrap()
}

fn is_removal(intent: &Intent) -> bool {
    matches!(intent.payload, IntentPayload::WorkspaceRemove { .. })
}

/// A finish that committed its removal intent and retired its spool record in an
/// earlier process leaves a pending row and no ticket. A fresh Owner must still
/// report it, refuse a claim of that task alone and leave the row and the
/// workspace alone.
async fn fresh_owner_after_a_retired_finish(kind: &str) {
    let mut case = Case::new(kind, Damage::WellFormed).await;
    let run = case.stage.record.run.clone();
    case.spool.persist(case.stage.record.clone()).await.unwrap();
    let first = case.runtime(case.spool.clone());
    let report = first.recover_startup().await.expect("first process");
    assert_counts(kind, &report.finish, 0, 0, 1);
    assert_eq!(
        report.finish.unowned_removals, 0,
        "{kind}: a ticket is not history"
    );
    let intent = case.intent(&first, &run).await;
    first.shutdown().await;
    drop(first);
    assert!(
        case.spool
            .select_exact(case.stage.record.clone())
            .await
            .unwrap()
            .is_none(),
        "{kind}: the spool record is retired"
    );

    let writes: Arc<dyn Storage> = case.writes.clone();
    let fresh = case.restarted(writes, case.spool.clone());
    let report = fresh
        .recover_startup()
        .await
        .expect("a fresh owner recovers");
    let finish = &report.finish;
    assert_eq!(finish.unowned_removals, 1, "{kind}: the row is reported");
    assert!(!finish.inventory_incomplete);
    assert_eq!(
        (
            finish.held_acknowledgements,
            finish.awaiting_handoff,
            finish.refused_replays
        ),
        (0, 0, 0),
        "{kind}: no ticket exists, so no ticket is counted"
    );
    assert!(!finish.recovery_required && finish.claims_allowed());
    assert_eq!(report.pending_disposals, 0);
    assert!(
        fresh.finish.workspace_intent(&run).await.is_none(),
        "{kind}: a stored row is never a ticket"
    );
    drop(
        fresh
            .admit_task_claim("tsk_unrelated")
            .await
            .unwrap()
            .expect("an unrelated task is admitted"),
    );
    assert!(matches!(
        fresh.admit_task_claim("tsk_custody").await.unwrap(),
        Err(Blocked::Recovery)
    ));
    let result = fresh
        .dispatch(Dispatch {
            task: "tsk_custody".into(),
            agent: "agt_custody".into(),
            key: "synthetic-retired-removal".into(),
            explicit: true,
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(
        matches!(result.as_ref(), Ok(Outcome::Blocked(Blocked::Recovery))),
        "{kind}: {result:?}"
    );
    // Nothing was written or removed.
    assert_eq!(pending(case.f.storage.as_ref()).await, vec![intent]);
    assert_eq!(case.submits(), 1, "{kind}: the finish is not repeated");
    assert!(case.probe.cleanups().is_empty());
    assert!(case.stage.path.is_dir());
    let report = fresh.shutdown().await;
    assert_eq!(report.finish.unowned_removals, 1);
    assert!(report.finish.claims_allowed());
    case.close().await;
}

/// A project exhaustion: one root task with a `Retrying` budget spent, exactly as
/// the local and the outbound claim paths find it, and any tasks that wait on it.
/// Returns the root's row.
async fn exhausted_root(storage: &dyn Storage, id: &str, dependents: &[&str]) -> Record {
    let (id, dependents) = (
        id.to_owned(),
        dependents
            .iter()
            .map(|d| (*d).to_owned())
            .collect::<Vec<_>>(),
    );
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            let mut root = orch_core::test_support::make_task();
            root.id = id.clone();
            root.status = TaskStatus::Retrying;
            root.assignee = None;
            root.attempts = 3;
            root.max_attempts = 3;
            let row = unit.create(Entity::Task(Box::new(root.clone())))?;
            for dependent in dependents {
                let mut task = root.clone();
                task.id = dependent;
                task.status = TaskStatus::Todo;
                task.attempts = 0;
                task.depends_on = vec![id.clone()];
                unit.create(Entity::Task(Box::new(task)))?;
            }
            Ok(row)
        })
        .await
        .unwrap()
}

/// A removal some write left pending with no ticket in this process.
async fn leave_removal(storage: &dyn Storage, task: &str) {
    let payload = IntentPayload::WorkspaceRemove { task: task.into() };
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            unit.add_intent(&payload, 2_000)?;
            Ok(())
        })
        .await
        .unwrap();
}

async fn status(storage: &dyn Storage, id: &str) -> TaskStatus {
    let view = storage.read(caller()).await.unwrap();
    let row = view.get(EntityKind::Task, id).await.unwrap().unwrap();
    let Entity::Task(task) = row.entity else {
        panic!("expected task")
    };
    task.status
}

async fn seed_idle_agent(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let mut agent = orch_core::test_support::make_agent();
            agent.id = "agent".into();
            agent.adapter = "shell".into();
            agent.status = orch_domain::AgentStatus::Idle;
            agent.current_task = None;
            unit.create(Entity::Agent(Box::new(agent)))?;
            Ok(())
        })
        .await
        .unwrap();
}

/// Parks one daemon-owned write inside its unit of work, on the writer's own
/// thread: after the request's closure staged its rows, before the writer's
/// COMMIT, which is the last act the closure can delay. Reads are never parked,
/// as on both real stores, where only writers are serialized.
struct ParkWrite {
    inner: Arc<dyn Storage>,
    /// Failed tasks the parked unit itself saw, staged and uncommitted.
    staged: Arc<AtomicUsize>,
    park: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            std::sync::mpsc::Receiver<()>,
        )>,
    >,
}

impl ParkWrite {
    fn new(inner: Arc<dyn Storage>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            staged: Arc::new(AtomicUsize::new(0)),
            park: std::sync::Mutex::new(None),
        })
    }

    /// Parks the next daemon-owned write. The returned receiver fires when that
    /// write is on the writer with its rows staged; sending on, or dropping, the
    /// returned sender lets it go on to COMMIT.
    fn arm(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (entered, entry) = tokio::sync::oneshot::channel();
        let (release, held) = std::sync::mpsc::channel();
        let previous = self.park.lock().unwrap().replace((entered, held));
        assert!(previous.is_none(), "a write is already armed");
        (entry, release)
    }
}

#[async_trait::async_trait]
impl Storage for ParkWrite {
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
        let parked = self.park.lock().unwrap().take();
        let work: WriteWork = match parked {
            None => work,
            Some((entered, held)) => {
                let staged = self.staged.clone();
                Box::new(move |unit| {
                    work(unit)?;
                    let failed = orch_core::store::Filter::Tasks {
                        status: Some(TaskStatus::Failed),
                        goal: None,
                    };
                    let failed = unit.list(&failed, &Default::default())?.items.len();
                    staged.store(failed, Ordering::SeqCst);
                    let _ = entered.send(());
                    // A dropped sender (the test failed) releases the writer too.
                    let _ = held.recv();
                    Ok(())
                })
            }
        };
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}

/// A runtime with no staged finish, no lease and an empty spool: the clean
/// startup of a project whose later work is its own.
struct Bare {
    f: Fixture,
    _root: BoundFixture,
    deps: Dependencies,
    runtime: Runtime,
    spool: Arc<dyn FinishSpool>,
}

impl Bare {
    async fn new(kind: &str) -> Self {
        Self::over(kind, |storage| storage).await
    }

    /// The runtime reaches the store through `view`; the fixture and any
    /// restarted runtime keep the store itself.
    async fn over(kind: &str, view: impl FnOnce(Arc<dyn Storage>) -> Arc<dyn Storage>) -> Self {
        let root = BoundFixture::new();
        root.init_git();
        let f = Fixture::new(kind).await;
        let deps = elapsed_stop::dependencies_for(&f, root.root.path()).await;
        let spool = disposal_test_spool(&f).await;
        let runtime = Runtime::new(
            deps.rebound(view(f.storage.clone())),
            spool.clone(),
            "p-1".into(),
        )
        .unwrap();
        Self {
            f,
            _root: root,
            deps,
            runtime,
            spool,
        }
    }

    /// A second runtime over the same store: a restart's fresh Owner.
    fn restarted(&self) -> Runtime {
        Runtime::new(
            self.deps.rebound(self.f.storage.clone()),
            self.spool.clone(),
            "p-2".into(),
        )
        .unwrap()
    }

    async fn close(self) {
        if let Some(sqlite) = &self.f.sqlite {
            sqlite.close().await.unwrap();
        }
    }
}

/// With nothing pending the inventory is empty and claims are not held back by
/// it. The real local exhaustion writer then asks for no removal (E464). A
/// removal written without a ticket is counted by the next admission of the same
/// process, with no restart in between, and refuses a claim of its task alone. The joined
/// reports of a drain and of a shutdown count rows written after that admission.
/// Counting writes nothing, and a restarted Owner agrees.
async fn clean_startup_then_later_removals_are_counted_in_process(kind: &str) {
    let bare = Bare::new(kind).await;
    let runtime = &bare.runtime;
    let storage = bare.f.storage.as_ref();
    seed_idle_agent(storage).await;

    let report = runtime.recover_startup().await.expect("clean startup");
    assert_eq!(report.finish.unowned_removals, 0);
    assert!(!report.finish.inventory_incomplete && !report.finish.recovery_required);
    assert!(report.finish.claims_allowed(), "{kind}: claims stay open");
    assert!(pending(storage).await.is_empty());
    drop(
        runtime
            .admit_claim()
            .await
            .unwrap()
            .expect("a clean startup admits a claim"),
    );

    exhausted_root(storage, "tsk_exhausted", &[]).await;
    let result = runtime
        .dispatch(Dispatch {
            task: "tsk_exhausted".into(),
            agent: "agent".into(),
            key: "synthetic-exhaustion-own".into(),
            explicit: false,
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(
        matches!(result.as_ref(), Ok(Outcome::Exhausted(1))),
        "{kind}: {result:?}"
    );
    assert!(
        pending(storage).await.is_empty(),
        "{kind}: exhaustion asks for no removal"
    );
    assert_eq!(
        runtime.continuations.disposals.len(),
        0,
        "{kind}: the writer registered no disposal"
    );

    drop(
        runtime
            .admit_task_claim("tsk_exhausted")
            .await
            .unwrap()
            .expect("an exhausted task is not held"),
    );
    assert_eq!(runtime.finish.report().await.unowned_removals, 0);

    // A removal written without a ticket is counted by the next admission: no
    // restart, and only its task is refused.
    leave_removal(storage, "tsk_exhausted").await;
    let rows = pending(storage).await;
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            let mut task = orch_core::test_support::make_task();
            task.id = "tsk_next".into();
            task.status = TaskStatus::Todo;
            task.assignee = None;
            task.attempts = 0;
            unit.create(Entity::Task(Box::new(task)))?;
            Ok(())
        })
        .await
        .unwrap();
    assert!(matches!(
        runtime.admit_task_claim("tsk_exhausted").await.unwrap(),
        Err(Blocked::Recovery)
    ));
    let live = runtime.finish.report().await;
    assert_eq!(live.unowned_removals, 1, "{kind}: counted once");
    assert!(!live.recovery_required && live.claims_allowed());
    drop(
        runtime
            .admit_task_claim("tsk_next")
            .await
            .unwrap()
            .expect("an unrelated task is admitted"),
    );
    let own = runtime
        .dispatch(Dispatch {
            task: "tsk_exhausted".into(),
            agent: "agent".into(),
            key: "synthetic-after-exhaustion".into(),
            explicit: true,
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(
        matches!(own.as_ref(), Ok(Outcome::Blocked(Blocked::Recovery))),
        "{kind}: {own:?}"
    );
    let view = storage.read(caller()).await.unwrap();
    assert!(
        view.read_leases().await.unwrap().is_empty(),
        "{kind}: no claim"
    );
    drop(view);

    // A removal written after the last admission is in the next joined report,
    // and one written after that is in the shutdown's: neither needs an admission.
    leave_removal(storage, "tsk_second").await;
    let joined = runtime.drain().await;
    assert_eq!(joined.failed, 0);
    assert_eq!(joined.finish.unowned_removals, 2, "{kind}: joined");
    assert!(!joined.finish.inventory_incomplete && joined.finish.claims_allowed());
    assert_eq!(joined.pending_disposals, 0);
    leave_removal(storage, "tsk_late").await;
    let report = runtime.shutdown().await;
    assert_eq!(report.finish.unowned_removals, 3, "{kind}: shutdown");
    assert!(report.finish.claims_allowed());
    // The Owner's own shutdown re-reads the inventory too, rather than relying
    // on the drain the runtime ran just before it.
    leave_removal(storage, "tsk_owner").await;
    let owned = runtime.finish.shutdown().await.expect("owner shutdown");
    assert_eq!(owned.unowned_removals, 4, "{kind}: owner shutdown");
    // Counting changed nothing, and a restarted Owner reaches the same count.
    let all = pending(storage).await;
    assert_eq!(all.len(), 4);
    assert_eq!(all[0], rows[0], "{kind}: the first row is untouched");
    let restarted = bare.restarted();
    let report = restarted.recover_startup().await.expect("restart");
    assert_eq!(
        report.finish.unowned_removals, 4,
        "{kind}: same after restart"
    );
    restarted.shutdown().await;
    bare.close().await;
}

/// Local exhaustion commits under the admission gate. The exhausted start is
/// parked after its claim attempt and before the exhaustion write, so nothing is
/// durable yet. A competing claim admission is then started for real: it cannot
/// take the gate. Once the write commits and the gate is released it is
/// admitted, with no lease and no removal asked for (E464).
///
/// With the gate dropped before the write the gate is free while the start is
/// parked and the first assertion fails.
async fn local_exhaustion_holds_the_admission_gate_until_its_write_is_durable(kind: &str) {
    let bare = Bare::new(kind).await;
    let runtime = &bare.runtime;
    let storage = bare.f.storage.as_ref();
    seed_idle_agent(storage).await;
    runtime.recover_startup().await.expect("clean startup");
    assert!(pending(storage).await.is_empty());
    exhausted_root(storage, "tsk_exhausted", &[]).await;

    let job = runtime
        .dispatch(Dispatch {
            task: "tsk_exhausted".into(),
            agent: "agent".into(),
            key: "synthetic-exhaustion-parked".into(),
            explicit: false,
        })
        .await
        .unwrap();
    // The worker has not been polled yet (single-threaded test runtime, no await
    // since the spawn), so the barrier is in place before it can reach the write.
    let (reached_send, reached) = tokio::sync::oneshot::channel();
    let (proceed, wait) = tokio::sync::oneshot::channel();
    *runtime
        .cancels
        .lock()
        .unwrap()
        .get("tsk_exhausted")
        .expect("the dispatched start's control")
        .seams
        .before_exhaustion
        .lock()
        .unwrap() = Some((reached_send, wait));
    reached
        .await
        .expect("the exhausted start reached its exhaustion write");

    assert_eq!(
        status(storage, "tsk_exhausted").await,
        TaskStatus::Retrying,
        "{kind}: nothing is durable at the boundary"
    );
    assert!(
        runtime.serial.try_lock().is_err(),
        "{kind}: the admission gate is held while the exhaustion write is pending"
    );
    // A competing admission, polled once: it started and cannot make progress,
    // because the only thing it can wait on is the gate that is held above and
    // that this test alone releases.
    let mut contender = Box::pin(runtime.admit_task_claim("tsk_exhausted"));
    assert!(
        futures::poll!(contender.as_mut()).is_pending(),
        "{kind}: the competing admission waits behind the exhausted start"
    );

    proceed.send(()).unwrap();
    let result = job.wait().await.unwrap();
    assert!(
        matches!(result.as_ref(), Ok(Outcome::Exhausted(1))),
        "{kind}: {result:?}"
    );
    drop(
        contender
            .await
            .unwrap()
            .expect("the competing admission is admitted after the commit"),
    );
    assert_eq!(status(storage, "tsk_exhausted").await, TaskStatus::Failed);
    assert!(pending(storage).await.is_empty(), "{kind}: no removal");
    let view = storage.read(caller()).await.unwrap();
    assert!(
        view.read_leases().await.unwrap().is_empty(),
        "{kind}: no lease"
    );
    drop(view);
    assert!(
        runtime.serial.try_lock().is_ok(),
        "{kind}: the gate is released"
    );
    let live = runtime.finish.report().await;
    assert_eq!(live.unowned_removals, 0, "{kind}");
    assert!(live.claims_allowed());
    let joined = runtime.drain().await;
    assert_eq!(joined.failed, 0);
    assert_eq!(joined.finish.unowned_removals, 0, "{kind}: joined");
    assert!(joined.finish.claims_allowed());
    runtime.shutdown().await;
    bare.close().await;
}

/// The real local exhaustion write is parked on the writer after the start has
/// crossed `before_exhaustion` and before COMMIT, with its failed task staged, and
/// a competing claim admission is polled in that interval (#782). A pending
/// admission alone proves nothing there: its claim write would queue behind the
/// parked writer on both stores whatever holds the gate, and its inventory read
/// is not parked at all. What shows the admission gate excludes it, independent
/// of storage serialization, is that the admission has reached the gate and has
/// not passed it, and that the start still holds the gate.
///
/// A gate released after the barrier and before the writer fails the passed
/// check: the contender's first poll takes the free gate.
async fn pending_local_exhaustion_write_keeps_the_competing_admission_at_the_gate(kind: &str) {
    let mut parked = None;
    let bare = Bare::over(kind, |storage| {
        let view = ParkWrite::new(storage);
        parked = Some(view.clone());
        view
    })
    .await;
    let parked = parked.expect("the view wraps the runtime's store");
    let runtime = &bare.runtime;
    let storage = bare.f.storage.as_ref();
    seed_idle_agent(storage).await;
    runtime.recover_startup().await.expect("clean startup");
    assert!(pending(storage).await.is_empty());
    exhausted_root(storage, "tsk_exhausted", &[]).await;

    let job = runtime
        .dispatch(Dispatch {
            task: "tsk_exhausted".into(),
            agent: "agent".into(),
            key: "synthetic-exhaustion-pending-write".into(),
            explicit: false,
        })
        .await
        .unwrap();
    // The worker has not been polled yet (single-threaded test runtime, no await
    // since the spawn), so the barrier is in place before it can reach the write.
    let (reached_send, reached) = tokio::sync::oneshot::channel();
    let (proceed, wait) = tokio::sync::oneshot::channel();
    *runtime
        .cancels
        .lock()
        .unwrap()
        .get("tsk_exhausted")
        .expect("the dispatched start's control")
        .seams
        .before_exhaustion
        .lock()
        .unwrap() = Some((reached_send, wait));
    reached
        .await
        .expect("the exhausted start reached its exhaustion write");

    // Cross the barrier and park the write the start then makes: the next
    // daemon-owned write through this store is the exhaustion writer's.
    let (entered, release) = parked.arm();
    proceed.send(()).unwrap();
    entered
        .await
        .expect("the exhaustion write entered the writer");
    assert_eq!(
        parked.staged.load(Ordering::SeqCst),
        1,
        "{kind}: the parked unit holds its staged failure"
    );

    // Inside the pending write nothing is durable and reads are not held up.
    assert_eq!(
        status(storage, "tsk_exhausted").await,
        TaskStatus::Retrying,
        "{kind}: nothing is durable while the write is pending"
    );
    let gate = &runtime.claim_gate;
    let (arrived, passed) = (
        gate.arrived.load(Ordering::SeqCst),
        gate.passed.load(Ordering::SeqCst),
    );
    let mut contender = Box::pin(runtime.admit_task_claim("tsk_exhausted"));
    for round in 0..3 {
        assert!(
            futures::poll!(contender.as_mut()).is_pending(),
            "{kind}: round {round}: the competing admission waits"
        );
        tokio::task::yield_now().await;
    }
    assert_eq!(
        gate.arrived.load(Ordering::SeqCst),
        arrived + 1,
        "{kind}: the competing admission reached the gate"
    );
    assert_eq!(
        gate.passed.load(Ordering::SeqCst),
        passed,
        "{kind}: the competing admission passed the gate while the exhaustion write was pending"
    );
    assert!(
        runtime.serial.try_lock().is_err(),
        "{kind}: the start still holds the admission gate"
    );
    assert_eq!(
        status(storage, "tsk_exhausted").await,
        TaskStatus::Retrying,
        "{kind}: still nothing durable after the polls"
    );

    // Let the write commit: the start settles, releases the gate, and only then
    // does the contender pass it.
    release.send(()).unwrap();
    let result = job.wait().await.unwrap();
    assert!(
        matches!(result.as_ref(), Ok(Outcome::Exhausted(1))),
        "{kind}: {result:?}"
    );
    drop(
        contender
            .await
            .unwrap()
            .expect("the competing admission is admitted after the commit"),
    );
    assert_eq!(
        gate.passed.load(Ordering::SeqCst),
        passed + 1,
        "{kind}: the competing admission took the gate once it was released"
    );
    assert_eq!(status(storage, "tsk_exhausted").await, TaskStatus::Failed);
    assert!(pending(storage).await.is_empty(), "{kind}: no removal");
    let view = storage.read(caller()).await.unwrap();
    assert!(
        view.read_leases().await.unwrap().is_empty(),
        "{kind}: no claim and no lease"
    );
    drop(view);
    assert!(
        runtime.serial.try_lock().is_ok(),
        "{kind}: the gate is released"
    );
    let live = runtime.finish.report().await;
    assert_eq!(live.unowned_removals, 0, "{kind}");
    assert!(live.claims_allowed());
    let joined = runtime.drain().await;
    assert_eq!(joined.failed, 0);
    assert_eq!(joined.finish.unowned_removals, 0, "{kind}: joined");
    assert!(joined.finish.claims_allowed());
    runtime.shutdown().await;
    bare.close().await;
}

/// The outbound claim keeps the guard its admission hands it through the same
/// writer (`outbound.rs`). With that guard held across the real writer a second
/// claim of the task waits, and is admitted once it is released: the writer asks
/// for no removal (E464).
async fn claim_guard_held_through_the_exhaustion_writer_orders_the_next_admission(kind: &str) {
    let bare = Bare::new(kind).await;
    let runtime = &bare.runtime;
    let storage = bare.f.storage.as_ref();
    seed_idle_agent(storage).await;
    runtime.recover_startup().await.expect("clean startup");
    let row = exhausted_root(storage, "tsk_outbound", &[]).await;

    let guard = runtime
        .admit_claim()
        .await
        .unwrap()
        .expect("a clean startup admits a claim");
    let mut contender = Box::pin(runtime.admit_task_claim("tsk_outbound"));
    assert!(
        futures::poll!(contender.as_mut()).is_pending(),
        "{kind}: the competing admission waits behind the claim"
    );
    crate::orchestrator::lifecycle_v2::permanent_failure::exhausted(
        runtime.deps.storage.as_ref(),
        runtime.deps.caller.clone(),
        row,
        "retry budget exhausted".into(),
        runtime.deps.clock.now_ms(),
    )
    .await
    .unwrap();
    assert!(
        futures::poll!(contender.as_mut()).is_pending(),
        "{kind}: still waiting while the writer's guard is held"
    );
    drop(guard);
    drop(
        contender
            .await
            .unwrap()
            .expect("the competing admission is admitted"),
    );
    assert_eq!(status(storage, "tsk_outbound").await, TaskStatus::Failed);
    assert!(pending(storage).await.is_empty(), "{kind}: no removal");
    let view = storage.read(caller()).await.unwrap();
    assert!(view.read_leases().await.unwrap().is_empty());
    drop(view);
    runtime.shutdown().await;
    bare.close().await;
}

/// The outbound claim path hands its exhausted row to the same writer with the
/// same arguments (`outbound.rs`), which asks for no removal (E464). Removals of
/// the three tasks it failed, left without a ticket, count once each, and so
/// does an unowned twin of the tracked ticket's payload, beside a genuine tracked
/// replay ticket that must not count twice.
async fn outbound_style_exhaustion_beside_a_tracked_ticket_is_counted_once(kind: &str) {
    let mut case = Case::new(kind, Damage::WellFormed).await;
    case.spool.persist(case.stage.record.clone()).await.unwrap();
    let run = case.stage.record.run.clone();
    let runtime = case.runtime(case.spool.clone());
    let report = runtime.recover_startup().await.expect("first pass");
    assert_counts(kind, &report.finish, 0, 0, 1);
    assert_eq!(
        report.finish.unowned_removals, 0,
        "{kind}: a ticket is owned"
    );
    let ticket = case.intent(&runtime, &run).await;

    let root = exhausted_root(
        case.f.storage.as_ref(),
        "tsk_outbound",
        &["tsk_dep1", "tsk_dep2"],
    )
    .await;
    let events = crate::orchestrator::lifecycle_v2::permanent_failure::exhausted(
        runtime.deps.storage.as_ref(),
        runtime.deps.caller.clone(),
        root,
        "retry budget exhausted".into(),
        runtime.deps.clock.now_ms(),
    )
    .await
    .unwrap();
    assert_eq!(
        events
            .iter()
            .filter(|event| matches!(
                event,
                orch_domain::OrchestratorEvent::TaskStatusChanged { .. }
            ))
            .count(),
        3,
        "{kind}: the writer failed the root and both dependents"
    );
    let rows = pending(case.f.storage.as_ref()).await;
    assert_eq!(
        rows.iter().filter(|row| is_removal(row)).count(),
        1,
        "{kind}: only the tracked ticket's removal"
    );
    for task in ["tsk_outbound", "tsk_dep1", "tsk_dep2"] {
        leave_removal(case.f.storage.as_ref(), task).await;
    }
    // A second, unowned row with the very payload of the tracked ticket: custody
    // is the exact intent id with its payload, not the payload alone.
    let twin = {
        let payload = ticket.payload.clone();
        case.f
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.add_intent(&payload, 2_000)
            })
            .await
            .unwrap()
    };
    assert_ne!(twin.id, ticket.id);
    assert_eq!(twin.payload, ticket.payload);
    let rows = pending(case.f.storage.as_ref()).await;
    assert_eq!(rows.iter().filter(|row| is_removal(row)).count(), 5);
    assert!(rows.contains(&ticket) && rows.contains(&twin));

    let joined = runtime.drain().await;
    assert_eq!(joined.finish.unowned_removals, 4, "{kind}: joined");
    assert_counts(kind, &joined.finish, 0, 0, 1);
    assert!(matches!(
        runtime.admit_claim().await.unwrap(),
        Err(Blocked::Recovery)
    ));
    let live = runtime.finish.report().await;
    assert_eq!(live.unowned_removals, 4, "{kind}: each unowned row once");
    assert_eq!(
        live.unowned_removals + live.refused_replays,
        rows.len(),
        "{kind}: every pending removal is counted once"
    );
    let report = runtime.shutdown().await;
    assert_eq!(report.finish.unowned_removals, 4);
    assert_counts(kind, &report.finish, 0, 0, 1);
    assert_eq!(pending(case.f.storage.as_ref()).await, rows);
    assert!(case.probe.cleanups().is_empty());
    assert!(case.stage.path.is_dir());
    case.close().await;
}

/// Reads the Owner's joined report from inside the real cleanup call of a live
/// completion, where the removal is open and its ticket is registered.
struct Watch {
    inner: Arc<dyn TaskWorkspaceManager>,
    owner: std::sync::OnceLock<Arc<crate::orchestrator::lifecycle_v2::finish::owner::Owner>>,
    storage: Arc<dyn Storage>,
    seen: std::sync::Mutex<Vec<(usize, usize)>>,
}

#[async_trait::async_trait]
impl TaskWorkspaceManager for Watch {
    async fn prepare_for_task(
        &self,
        _: &Task,
        _: &Agent,
        _: &OrchestratorConfig,
    ) -> orch_core::Result<LocalWorkspace> {
        panic!("a live completion only removes")
    }

    async fn changed_files_for_task(&self, _: &str, _: &str) -> orch_core::Result<Vec<String>> {
        panic!("a live completion only removes")
    }

    async fn merge_back_for_task(&self, _: &str, _: &str) -> orch_core::Result<MergeResult> {
        panic!("a live completion only removes")
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        let report = self.owner.get().expect("owner").joined_report().await;
        let open = pending(self.storage.as_ref()).await.len();
        self.seen
            .lock()
            .unwrap()
            .push((report.unowned_removals, open));
        self.inner.cleanup_for_task(task, branch).await
    }
}

/// Tracked live work is deducted by its exact ticket while its disposal is in
/// flight, and leaves no debt once the disposal completes.
async fn live_work_is_deducted_in_flight_and_leaves_no_debt(kind: &str) {
    use crate::orchestrator::lifecycle_v2::completion::Effects;

    let mut case = Case::new(kind, Damage::WellFormed).await;
    let watch = Arc::new(Watch {
        inner: case.probe.clone(),
        owner: Default::default(),
        storage: case.f.storage.clone(),
        seen: Default::default(),
    });
    case.deps.as_mut().unwrap().workspace = watch.clone();
    let runtime = case.runtime(case.spool.clone());
    assert!(watch.owner.set(runtime.finish.clone()).is_ok());
    runtime.recover_startup().await.expect("startup");
    let run = case.stage.record.run.clone();
    let out = {
        let _gate = runtime.serial.lock().await;
        settle_completed(
            &runtime.deps,
            &runtime.finish,
            &runtime.continuations.disposals,
            case.stage.lease.clone(),
            Ok(Effects {
                branch: case.stage.branch.clone(),
                approved: true,
                remove: true,
            }),
            case.stage.record.clone(),
            Collector::default(),
        )
        .await
    };
    assert!(
        matches!(out, Ok(Outcome::Finished(Disposition::Committed))),
        "{kind}: {out:?}"
    );
    assert_eq!(
        *watch.seen.lock().unwrap(),
        vec![(0, 1)],
        "{kind}: one open removal, owned by the live ticket, counted as none"
    );
    assert!(runtime.finish.workspace_intent(&run).await.is_none());
    assert!(pending(case.f.storage.as_ref()).await.is_empty());
    // Nothing is left to count, and the next admission is not held back by it.
    let report = runtime.recover_startup().await.expect("after completion");
    assert_eq!(report.restart_remaining, 0);
    assert_eq!(report.finish.unowned_removals, 0, "{kind}: no false debt");
    assert!(report.finish.claims_allowed());
    drop(
        runtime
            .admit_claim()
            .await
            .unwrap()
            .expect("a completed live disposal leaves no debt"),
    );
    let report = runtime.shutdown().await;
    assert_eq!(report.finish.unowned_removals, 0);
    assert_eq!(case.probe.cleanups().len(), 1);
    case.close().await;
}

/// Collects the fields of every warning as `name=value` text, with no formatter
/// in between to hide what the log would actually contain.
pub(in crate::orchestrator::lifecycle_v2::coordinator) struct Warnings(
    pub(in crate::orchestrator::lifecycle_v2::coordinator) Arc<std::sync::Mutex<Vec<String>>>,
);

impl tracing::Subscriber for Warnings {
    fn enabled(&self, _: &tracing::Metadata<'_>) -> bool {
        true
    }
    fn new_span(&self, _: &tracing::span::Attributes<'_>) -> tracing::span::Id {
        tracing::span::Id::from_u64(1)
    }
    fn record(&self, _: &tracing::span::Id, _: &tracing::span::Record<'_>) {}
    fn record_follows_from(&self, _: &tracing::span::Id, _: &tracing::span::Id) {}
    fn event(&self, event: &tracing::Event<'_>) {
        struct Fields(String);
        impl tracing::field::Visit for Fields {
            fn record_debug(&mut self, field: &tracing::field::Field, value: &dyn std::fmt::Debug) {
                self.0.push_str(&format!("{}={value:?} ", field.name()));
            }
        }
        let mut fields = Fields(String::new());
        event.record(&mut fields);
        self.0.lock().unwrap().push(fields.0);
    }
    fn enter(&self, _: &tracing::span::Id) {}
    fn exit(&self, _: &tracing::span::Id) {}
}

/// A bound startup whose inventory fails on a later page returns before it can
/// yield a runtime, and its Owner goes with it. The counts the inventory reached
/// are surfaced first, as one fixed warning carrying only counts and flags,
/// while the error the constructor returns stays the generic storage failure.
/// Run through the real bound constructor on each store.
async fn failed_bound_startup_surfaces_redacted_counts(kind: &str) {
    use crate::container::restart_authority::Authority;

    let root = BoundFixture::new();
    root.init_git();
    let f = Fixture::new(kind).await;
    let held = steady_authority(&f, kind).await;
    let (authority, storage) = (held.authority.clone(), held.storage.clone());
    let backlog = INVENTORY_PAGE + 3;
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            for n in 0..backlog {
                unit.add_intent(
                    &IntentPayload::WorkspaceRemove {
                        task: format!("tsk_secret{n}"),
                    },
                    1_000,
                )?;
            }
            Ok(())
        })
        .await
        .unwrap();

    let pages = Arc::new(Pages::default());
    let probe = Arc::new(BoundProbe::default());
    let construct = async |authority: Arc<Authority>| {
        let pages = pages.clone();
        *probe.install.lock().unwrap() = Some(Box::new(move |deps, spool| {
            deps.storage = Arc::new(PagedStorage {
                inner: deps.storage.clone(),
                pages: pages.clone(),
            });
            spool
        }));
        let deps = elapsed_stop::dependencies_for(&f, root.root.path()).await;
        let spool = disposal_test_spool(&f).await;
        BOUND_TEST
            .scope(probe.clone(), Runtime::new_bound(deps, spool, authority))
            .await
    };

    // The second page fails: the first page's count is a lower bound.
    pages.fail_at.store(2, Ordering::SeqCst);
    let warnings = Arc::new(std::sync::Mutex::new(Vec::new()));
    let failure = {
        let _logs = tracing::subscriber::set_default(Warnings(warnings.clone()));
        construct(authority.clone())
            .await
            .err()
            .expect("startup fails with the inventory")
    };
    assert_eq!(
        failure.to_string(),
        "finish failed: Storage; primary: None",
        "{kind}: the failure class stays the generic storage one"
    );
    let logged = warnings.lock().unwrap().clone();
    assert_eq!(logged.len(), 1, "{kind}: one warning: {logged:?}");
    let text = &logged[0];
    for fixed in [
        "message=pending workspace removals need resolution ",
        &format!("unowned_removals={INVENTORY_PAGE} "),
        "inventory_incomplete=true ",
        "held_acknowledgements=0 ",
        "awaiting_handoff=0 ",
        "refused_replays=0 ",
        "claims_allowed=false ",
    ] {
        assert!(
            text.contains(fixed),
            "{kind}: {fixed:?} missing from {text:?}"
        );
    }
    // Counts and flags only: no identity, payload, path or error detail.
    for leaked in [
        "tsk_secret",
        "WorkspaceRemove",
        "synthetic page refusal",
        "run_",
        "/",
    ] {
        assert!(
            !text.contains(leaked),
            "{kind}: {leaked:?} leaked into {text:?}"
        );
    }
    assert_eq!(
        pages.calls.load(Ordering::SeqCst),
        2,
        "{kind}: stopped at the failure"
    );

    // Exact retry: the same constructor reads every row once and counts them all.
    pages.fail_at.store(0, Ordering::SeqCst);
    pages.calls.store(0, Ordering::SeqCst);
    let runtime = construct(authority.clone()).await.expect("retry");
    let report = runtime.finish.report().await;
    assert_eq!(report.unowned_removals, backlog, "{kind}: exact retry");
    assert!(!report.inventory_incomplete && report.claims_allowed());
    assert!(matches!(
        runtime.admit_task_claim("tsk_secret0").await.unwrap(),
        Err(Blocked::Recovery)
    ));
    runtime.shutdown().await;
    drop(runtime);
    if let Some(sqlite) = &f.sqlite {
        sqlite.close().await.unwrap();
    }
}

/// Two removals from an earlier process, a backlog of over two pages beside rows
/// of other kinds and a finished removal, and one ticket this Owner replays:
/// each pending removal is counted once, a failed page never lowers the count,
/// and retry reaches the exact total.
async fn paged_inventory_counts_each_removal_once_through_failure_and_retry(kind: &str) {
    let mut case = Case::held(
        kind,
        Damage::WellFormed,
        &[Damage::WellFormed, Damage::WellFormed],
    )
    .await;
    let (a, b, c) = (
        case.stage.record.clone(),
        case.extra[0].record.clone(),
        case.extra[1].record.clone(),
    );
    case.spool.persist(a).await.unwrap();
    case.spool.persist(b).await.unwrap();
    let first = case.runtime(case.spool.clone());
    let report = first.recover_startup().await.expect("first process");
    assert_counts(kind, &report.finish, 0, 0, 2);
    first.shutdown().await;
    drop(first);

    let backlog = 2 * INVENTORY_PAGE + 3;
    case.f
        .storage
        .transaction(caller(), Lane::Entities, move |unit| {
            for n in 0..backlog {
                unit.add_intent(
                    &IntentPayload::WorkspaceRemove {
                        task: format!("tsk_old{n}"),
                    },
                    1_000,
                )?;
            }
            for hash in ['a', 'b'] {
                unit.add_intent(
                    &IntentPayload::BlobDelete {
                        hash: hash.to_string().repeat(64),
                    },
                    1_000,
                )?;
            }
            let done = unit.add_intent(
                &IntentPayload::WorkspaceRemove {
                    task: "tsk_finished".into(),
                },
                1_000,
            )?;
            unit.finish_intent(done.id, 1_001)?;
            Ok(())
        })
        .await
        .unwrap();
    let before = pending(case.f.storage.as_ref()).await;
    assert!(before.len() > 2 * INVENTORY_PAGE);

    case.spool.persist(c.clone()).await.unwrap();
    let pages = Arc::new(Pages::default());
    let paged = Arc::new(PagedStorage {
        inner: case.writes.clone(),
        pages: pages.clone(),
    });
    let fresh = case.restarted(paged, case.spool.clone());
    // The second page fails: what the first page counted is all that is known.
    pages.fail_at.store(2, Ordering::SeqCst);
    assert!(
        fresh.recover_startup().await.is_err(),
        "{kind}: page failure"
    );
    let live = fresh.finish.report().await;
    let ticket = fresh
        .finish
        .workspace_intent(&c.run)
        .await
        .expect("c's ticket");
    let first_page = before[..INVENTORY_PAGE]
        .iter()
        .filter(|row| is_removal(row))
        .count();
    assert_eq!(live.unowned_removals, first_page, "{kind}: lower bound");
    assert!(live.inventory_incomplete && live.recovery_required);
    assert!(!live.claims_allowed());
    assert!(live.last_error.is_some());
    assert_eq!(
        (
            live.held_acknowledgements,
            live.awaiting_handoff,
            live.refused_replays
        ),
        (0, 0, 1),
        "{kind}: the judged ticket is not hidden by the failed inventory"
    );

    // Retry: one count per row, the replayed ticket excluded.
    pages.fail_at.store(0, Ordering::SeqCst);
    pages.calls.store(0, Ordering::SeqCst);
    let report = fresh.recover_startup().await.expect("retry");
    let rows = pending(case.f.storage.as_ref()).await;
    let expected = rows.iter().filter(|row| is_removal(row)).count() - 1;
    assert!(rows.contains(&ticket));
    assert_eq!(
        rows.len(),
        before.len() + 1,
        "{kind}: only c's finish added a row"
    );
    assert_eq!(report.finish.unowned_removals, expected);
    assert!(expected > 2 * INVENTORY_PAGE);
    assert!(!report.finish.inventory_incomplete);
    assert_counts(kind, &report.finish, 0, 0, 1);
    assert_eq!(
        report.finish.unowned_removals + report.finish.refused_replays,
        rows.iter().filter(|row| is_removal(row)).count(),
        "{kind}: every pending removal is counted once"
    );
    assert_eq!(
        pages.calls.load(Ordering::SeqCst),
        rows.len().div_ceil(INVENTORY_PAGE) + 1,
        "{kind}: bounded pages, then the empty one"
    );
    assert_eq!(pages.widest.load(Ordering::SeqCst), INVENTORY_PAGE);

    // A later failure keeps the count and closes claims again until it is read.
    pages.calls.store(0, Ordering::SeqCst);
    pages.fail_at.store(1, Ordering::SeqCst);
    assert!(fresh.admit_claim().await.is_err());
    let live = fresh.finish.report().await;
    assert_eq!(live.unowned_removals, expected);
    assert!(live.inventory_incomplete && !live.claims_allowed());
    pages.fail_at.store(0, Ordering::SeqCst);
    assert!(matches!(
        fresh.admit_claim().await.unwrap(),
        Err(Blocked::Recovery)
    ));
    let report = fresh.shutdown().await;
    assert_eq!(report.finish.unowned_removals, expected);
    assert!(!report.finish.inventory_incomplete);
    assert_counts(kind, &report.finish, 0, 0, 1);
    assert_eq!(report.pending_disposals, 0);

    // Counting changed nothing: same rows, no disposal, no repeated finish.
    assert_eq!(pending(case.f.storage.as_ref()).await, rows);
    assert_eq!(case.submits(), 3, "{kind}: one finish each");
    assert!(case.probe.cleanups().is_empty());
    for staged in std::iter::once(&case.stage).chain(&case.extra) {
        assert!(staged.path.is_dir());
    }
    case.close().await;
}

/// A page that does not advance never ends and would count its rows again: the
/// inventory refuses it as incomplete, keeping the count of the first page only.
async fn a_page_that_does_not_advance_is_incomplete_and_counts_each_row_once(kind: &str) {
    let bare = Bare::new(kind).await;
    let storage = bare.f.storage.as_ref();
    storage
        .transaction(caller(), Lane::Entities, move |unit| {
            for n in 0..INVENTORY_PAGE + 3 {
                unit.add_intent(
                    &IntentPayload::WorkspaceRemove {
                        task: format!("tsk_stuck{n}"),
                    },
                    1_000,
                )?;
            }
            Ok(())
        })
        .await
        .unwrap();
    let pages = Arc::new(Pages::default());
    pages.stuck.store(true, Ordering::SeqCst);
    let paged = Arc::new(PagedStorage {
        inner: bare.f.storage.clone(),
        pages: pages.clone(),
    });
    let runtime = Runtime::new(
        bare.deps.rebound(paged),
        bare.spool.clone(),
        "p-stuck".into(),
    )
    .unwrap();
    assert!(runtime.recover_startup().await.is_err(), "{kind}: refused");
    let live = runtime.finish.report().await;
    assert_eq!(
        live.unowned_removals, INVENTORY_PAGE,
        "{kind}: the first page counted once"
    );
    assert!(live.inventory_incomplete && !live.claims_allowed());
    assert_eq!(
        pages.calls.load(Ordering::SeqCst),
        2,
        "{kind}: stopped at once"
    );
    runtime.shutdown().await;
    bare.close().await;
}

/// E451: an inventory that did not finish cannot say whose removals are
/// pending, so it stops every claim; a complete one holds only the named task.
async fn an_incomplete_inventory_stops_every_claim(kind: &str) {
    let pages = Arc::new(Pages::default());
    let bare = Bare::over(kind, |inner| {
        Arc::new(PagedStorage {
            inner,
            pages: pages.clone(),
        })
    })
    .await;
    let runtime = &bare.runtime;
    let storage = bare.f.storage.as_ref();
    seed_idle_agent(storage).await;
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            for id in ["tsk_left", "tsk_free"] {
                let mut task = orch_core::test_support::make_task();
                task.id = id.into();
                task.status = TaskStatus::Todo;
                task.assignee = None;
                unit.create(Entity::Task(Box::new(task)))?;
            }
            unit.add_intent(
                &IntentPayload::WorkspaceRemove {
                    task: "tsk_left".into(),
                },
                1_000,
            )?;
            Ok(())
        })
        .await
        .unwrap();

    pages.fail_at.store(1, Ordering::SeqCst);
    assert!(
        runtime.admit_task_claim("tsk_free").await.is_err(),
        "{kind}: the pass fails"
    );
    let live = runtime.finish.report().await;
    assert!(live.inventory_incomplete && !live.claims_allowed());

    pages.fail_at.store(0, Ordering::SeqCst);
    drop(
        runtime
            .admit_task_claim("tsk_free")
            .await
            .unwrap()
            .expect("a complete inventory admits an unrelated task"),
    );
    assert!(matches!(
        runtime.admit_task_claim("tsk_left").await.unwrap(),
        Err(Blocked::Recovery)
    ));
    assert_eq!(runtime.finish.report().await.unowned_removals, 1);

    // A dispatch whose own inventory fails claims nothing either.
    let free = |view: Box<dyn ReadSnapshot>| async move {
        let row = view.get(EntityKind::Task, "tsk_free").await.unwrap();
        (row, view.read_leases().await.unwrap())
    };
    let before = free(storage.read(caller()).await.unwrap()).await;
    pages.calls.store(0, Ordering::SeqCst);
    pages.fail_at.store(1, Ordering::SeqCst);
    let result = runtime
        .dispatch(Dispatch {
            task: "tsk_free".into(),
            agent: "agent".into(),
            key: "synthetic-incomplete-inventory".into(),
            explicit: false,
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(
        matches!(result.as_ref(), Err(Error::Finish { .. })),
        "{kind}: {result:?}"
    );
    assert_eq!(free(storage.read(caller()).await.unwrap()).await, before);
    assert!(before.1.is_empty(), "{kind}: no claim");
    pages.fail_at.store(0, Ordering::SeqCst);
    runtime.shutdown().await;
    bare.close().await;
}

per_store!(
    an_incomplete_inventory_stops_every_claim_beside_a_leftover,
    an_incomplete_inventory_stops_every_claim
);
per_store!(
    a_page_that_does_not_advance_is_incomplete_and_counts_each_row_once,
    a_page_that_does_not_advance_is_incomplete_and_counts_each_row_once
);

per_store!(
    a_fresh_owner_reports_a_pending_removal_left_by_a_retired_finish_and_holds_only_its_task,
    fresh_owner_after_a_retired_finish
);
per_store!(
    a_clean_startup_then_a_real_exhaustion_leaves_none_and_later_removals_are_counted,
    clean_startup_then_later_removals_are_counted_in_process
);
per_store!(
    removals_beside_a_tracked_ticket_are_counted_once_and_exhaustion_adds_none,
    outbound_style_exhaustion_beside_a_tracked_ticket_is_counted_once
);
per_store!(
    local_exhaustion_holds_the_admission_gate_until_its_write_is_durable,
    local_exhaustion_holds_the_admission_gate_until_its_write_is_durable
);
per_store!(
    a_pending_local_exhaustion_write_keeps_the_competing_admission_at_the_gate,
    pending_local_exhaustion_write_keeps_the_competing_admission_at_the_gate
);
per_store!(
    a_claim_guard_held_through_the_exhaustion_writer_orders_the_next_admission,
    claim_guard_held_through_the_exhaustion_writer_orders_the_next_admission
);
per_store!(
    live_work_is_deducted_in_flight_and_leaves_no_debt,
    live_work_is_deducted_in_flight_and_leaves_no_debt
);
per_store!(
    a_failed_bound_startup_surfaces_redacted_counts_and_keeps_the_storage_failure,
    failed_bound_startup_surfaces_redacted_counts
);
per_store!(
    a_paged_inventory_counts_each_pending_removal_once_through_failure_and_retry,
    paged_inventory_counts_each_removal_once_through_failure_and_retry
);

/// The same-process schedule the replay path once covered: the finish has
/// committed and its acknowledgement is held, then the attempt advances before
/// the handoff. The replay is refused anyway, with no workspace call.
async fn stale_attempt_at_the_held_acknowledgement(kind: &str) {
    let mut case = Case::new(kind, Damage::WellFormed).await;
    let (run, task) = (
        case.stage.record.run.clone(),
        case.stage.record.task.clone(),
    );
    let barrier = Arc::new(AckBarrier {
        hold_ack_retry_return: true,
        ..Default::default()
    });
    let spool = ack_spool(&case, &barrier);
    spool.persist(case.stage.record.clone()).await.unwrap();
    let runtime = case.runtime(spool);
    let mut recovery = std::pin::pin!(runtime.recover_startup());
    tokio::select! {
        () = barrier.return_held.notified() => {}
        report = &mut recovery => panic!("{kind}: startup returned before the acknowledgement: {report:?}"),
    }
    // Committed, acknowledged, not yet judged: advance the attempt now.
    let original = runtime
        .finish
        .workspace_intent(&run)
        .await
        .expect("the finish issued a removal intent");
    let advanced = {
        let task = task.clone();
        case.f
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let Record {
                    entity: Entity::Task(mut row),
                    revision,
                    ..
                } = unit.get(EntityKind::Task, &task)?.unwrap()
                else {
                    unreachable!()
                };
                row.attempts += 1;
                let attempts = row.attempts;
                unit.update(Entity::Task(row), revision)?;
                Ok(attempts)
            })
            .await
            .unwrap()
    };
    barrier.return_release.notify_one();
    let report = recovery.await.expect("{kind}: recovery completes");
    assert_counts(kind, &report.finish, 0, 0, 1);
    assert!(report.finish.recovery_required);
    assert_eq!(report.pending_disposals, 0, "{kind}: nothing registered");
    assert!(
        !runtime
            .continuations
            .disposals
            .holds(&case.stage.lease, &original)
    );
    assert!(
        case.probe.cleanups().is_empty(),
        "{kind}: zero workspace calls"
    );
    assert!(case.stage.path.is_dir());
    assert_eq!(case.submits(), 1, "{kind}: one settlement");
    assert_eq!(barrier.publications.load(Ordering::SeqCst), 1);
    assert_eq!(
        runtime.finish.workspace_intent(&run).await.as_ref(),
        Some(&original),
        "{kind}: the original ticket"
    );
    let stored = case
        .f
        .storage
        .read(caller())
        .await
        .unwrap()
        .read_intent(original.id)
        .await
        .unwrap();
    assert_eq!(stored.as_ref(), Some(&original), "{kind}: intent pending");
    assert_eq!(case.open_intents().await, 1);
    assert!(
        case.spool
            .select_exact(case.stage.record.clone())
            .await
            .unwrap()
            .is_none(),
        "{kind}: the settled finish is retired exactly"
    );
    let view = case.f.storage.read(caller()).await.unwrap();
    assert!(
        matches!(view.get(EntityKind::Task, &task).await.unwrap().unwrap().entity,
            Entity::Task(row) if row.attempts == advanced),
        "{kind}: the advance persists"
    );
    drop(view);
    assert!(matches!(
        runtime.admit_claim().await.unwrap(),
        Err(Blocked::Recovery)
    ));
    let report = runtime.shutdown().await;
    assert_counts(kind, &report.finish, 0, 0, 1);
    assert_eq!(case.open_intents().await, 1);
    assert!(case.probe.cleanups().is_empty());
    assert_eq!(case.submits(), 1);
    case.close().await;
}

per_store!(
    an_attempt_advanced_at_the_held_acknowledgement_is_refused_with_no_workspace_call,
    stale_attempt_at_the_held_acknowledgement
);

/// What changes between the live removal and its completion write.
#[derive(Clone, Copy, Debug)]
enum Intervening {
    /// The task leaves `Done`.
    TaskStatus,
    /// Another writer completes the same removal intent.
    IntentFinished,
}

/// Runs the real checked removal, then commits one intervening change, so the
/// completion write that follows meets state it did not authorize.
struct Intervene {
    inner: Arc<dyn TaskWorkspaceManager>,
    storage: Arc<dyn Storage>,
    change: Intervening,
    ran: AtomicBool,
}

#[async_trait::async_trait]
impl TaskWorkspaceManager for Intervene {
    async fn prepare_for_task(
        &self,
        _: &Task,
        _: &Agent,
        _: &OrchestratorConfig,
    ) -> orch_core::Result<LocalWorkspace> {
        panic!("a live completion only removes")
    }

    async fn changed_files_for_task(&self, _: &str, _: &str) -> orch_core::Result<Vec<String>> {
        panic!("a live completion only removes")
    }

    async fn merge_back_for_task(&self, _: &str, _: &str) -> orch_core::Result<MergeResult> {
        panic!("a live completion only removes")
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        self.inner.cleanup_for_task(task, branch).await?;
        if self.ran.swap(true, Ordering::SeqCst) {
            return Ok(());
        }
        let (task, change) = (task.to_owned(), self.change);
        self.storage
            .transaction(caller(), Lane::Entities, move |unit| {
                match change {
                    Intervening::TaskStatus => {
                        let Record {
                            entity: Entity::Task(mut row),
                            revision,
                            ..
                        } = unit.get(EntityKind::Task, &task)?.unwrap()
                        else {
                            unreachable!()
                        };
                        assert_eq!(row.status, TaskStatus::Done);
                        row.status = TaskStatus::Review;
                        unit.update(Entity::Task(row), revision)?;
                    }
                    Intervening::IntentFinished => {
                        let removal = unit
                            .list_pending_intents(0, 16)?
                            .into_iter()
                            .find(is_removal)
                            .expect("the removal intent is open");
                        unit.finish_intent(removal.id, 7_001)?;
                    }
                }
                Ok(())
            })
            .await
            .map_err(|_| orch_core::Error::other("synthetic intervening change failed"))
    }
}

/// A genuinely authorized live completion removes the workspace, then meets a
/// real intervening change on its completion write: the write is fenced, the
/// original ticket stays registered and claims stay closed.
async fn stale_state_at_the_authorized_completion(kind: &str, change: Intervening) {
    use crate::orchestrator::lifecycle_v2::completion::Effects;

    let mut case = Case::new(kind, Damage::WellFormed).await;
    let intervene = Arc::new(Intervene {
        inner: case.probe.clone(),
        storage: case.f.storage.clone(),
        change,
        ran: AtomicBool::new(false),
    });
    case.deps.as_mut().unwrap().workspace = intervene.clone();
    let runtime = case.runtime(case.spool.clone());
    let run = case.stage.record.run.clone();
    let out = {
        let _gate = runtime.serial.lock().await;
        settle_completed(
            &runtime.deps,
            &runtime.finish,
            &runtime.continuations.disposals,
            case.stage.lease.clone(),
            Ok(Effects {
                branch: case.stage.branch.clone(),
                approved: true,
                remove: true,
            }),
            case.stage.record.clone(),
            Collector::default(),
        )
        .await
    };
    let label = format!("{kind} {change:?}");
    assert!(
        matches!(&out, Err(Error::Completion {
            primary,
            finish: Disposition::Committed,
            cleanup: None,
        }) if matches!(**primary, Error::Store(StoreError::StaleEpoch))),
        "{label}: {out:?}"
    );
    assert!(
        intervene.ran.load(Ordering::SeqCst),
        "{label}: the change ran"
    );
    let original = runtime
        .finish
        .workspace_intent(&run)
        .await
        .expect("the owner keeps the run's intent");
    assert!(original.done_at.is_none());
    assert!(
        runtime
            .continuations
            .disposals
            .holds(&case.stage.lease, &original),
        "{label}: the original ticket stays registered"
    );
    assert!(matches!(
        runtime.admit_claim().await.unwrap(),
        Err(Blocked::Recovery)
    ));
    assert_eq!(
        case.probe.cleanups().len(),
        1,
        "{label}: one effect, no repeat"
    );
    assert!(!case.stage.path.exists(), "{label}: the effect ran");
    assert_eq!(
        case.submits(),
        2,
        "{label}: the finish and the fenced write"
    );
    let view = case.f.storage.read(caller()).await.unwrap();
    let stored = view.read_intent(original.id).await.unwrap().unwrap();
    let row = view
        .get(EntityKind::Task, &case.stage.record.task)
        .await
        .unwrap()
        .unwrap();
    drop(view);
    match change {
        Intervening::TaskStatus => {
            assert_eq!(stored, original, "{label}: the intent is not retired");
            assert!(matches!(row.entity, Entity::Task(task) if task.status == TaskStatus::Review));
        }
        Intervening::IntentFinished => {
            let mut expected = original.clone();
            expected.done_at = Some(7_001);
            assert_eq!(stored, expected, "{label}: only the other writer's change");
            assert!(matches!(row.entity, Entity::Task(task) if task.status == TaskStatus::Done));
        }
    }
    // Explicit resolution after the state is restored retires the intent once.
    if matches!(change, Intervening::TaskStatus) {
        let task_id = case.stage.record.task.clone();
        case.f
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let Record {
                    entity: Entity::Task(mut row),
                    revision,
                    ..
                } = unit.get(EntityKind::Task, &task_id)?.unwrap()
                else {
                    unreachable!()
                };
                row.status = TaskStatus::Done;
                unit.update(Entity::Task(row), revision)?;
                Ok(())
            })
            .await
            .unwrap();
    }
    runtime
        .resolve_disposal(&run, original.id)
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    assert!(!runtime.continuations.disposals.pending(), "{label}");
    assert!(runtime.finish.workspace_intent(&run).await.is_none());
    let view = case.f.storage.read(caller()).await.unwrap();
    assert!(
        view.read_intent(original.id)
            .await
            .unwrap()
            .unwrap()
            .done_at
            .is_some(),
        "{label}: retired by the explicit resolution"
    );
    runtime.shutdown().await;
    case.close().await;
}

async fn stale_task_status_at_the_authorized_completion(kind: &str) {
    stale_state_at_the_authorized_completion(kind, Intervening::TaskStatus).await;
}

async fn stale_intent_at_the_authorized_completion(kind: &str) {
    stale_state_at_the_authorized_completion(kind, Intervening::IntentFinished).await;
}

per_store!(
    a_task_that_leaves_done_before_the_authorized_completion_keeps_the_original_ticket,
    stale_task_status_at_the_authorized_completion
);
per_store!(
    an_intent_completed_elsewhere_before_the_authorized_completion_keeps_the_original_ticket,
    stale_intent_at_the_authorized_completion
);
