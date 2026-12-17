//! Replay disposal custody (#782): a settled replay survives acknowledgement
//! faults, a detached handoff stays visible, and a replayed removal is refused
//! because nothing independent binds a branch to the finished attempt (#834).
//! Counts come from the tickets, so a failed pass can neither erase nor hide one.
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

/// Each kind of unresolved replay custody closes claims by itself, whether or not
/// a failed pass also marked recovery as required.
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
    for (kind, report) in [("held", held), ("awaiting", awaiting), ("refused", refused)] {
        assert!(!report.claims_allowed(), "{kind}");
    }
}
