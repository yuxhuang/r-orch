//! Live finish-to-removal continuation against a private store and synthetic workspace.
use super::*;
use crate::container::finish_spool::port::{
    DecisionContext, FinishTraversal, Result as SpoolResult, SelectedFinish, Selection, SpoolError,
    StoredFinish, TraversalStep,
};
use crate::orchestrator::lifecycle_v2::{
    completion::Effects,
    finish::{
        CommitControl, CommitFault, assert_skipped_landing, disposal_test_record,
        disposal_test_spool, synthetic_sqlite,
    },
};
use orch_core::{
    store::request_keys::RequestScope,
    workspace::{LocalWorkspace, MergeResult, TaskWorkspaceManager},
};
use std::path::PathBuf;
use tokio::sync::{Notify, mpsc};

struct Cleanup {
    task: String,
    path: PathBuf,
    failures: AtomicUsize,
    calls: AtomicUsize,
    entered: mpsc::UnboundedSender<usize>,
    release_first: tokio::sync::Notify,
}
#[async_trait::async_trait]
impl TaskWorkspaceManager for Cleanup {
    async fn prepare_for_task(
        &self,
        _: &Task,
        _: &Agent,
        _: &OrchestratorConfig,
    ) -> orch_core::Result<LocalWorkspace> {
        panic!("disposal must not prepare a workspace")
    }

    async fn changed_files_for_task(&self, _: &str, _: &str) -> orch_core::Result<Vec<String>> {
        panic!("disposal must not inspect a new workspace")
    }

    async fn merge_back_for_task(&self, _: &str, _: &str) -> orch_core::Result<MergeResult> {
        panic!("disposal must not merge")
    }

    async fn cleanup_for_task(&self, task: &str, branch: Option<&str>) -> orch_core::Result<()> {
        assert_eq!((task, branch), (self.task.as_str(), None));
        let call = self.calls.fetch_add(1, Ordering::SeqCst) + 1;
        let result = if call <= self.failures.load(Ordering::SeqCst) {
            Err(orch_core::Error::other("synthetic cleanup refusal"))
        } else {
            match std::fs::remove_dir(&self.path) {
                Ok(()) => Ok(()),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(()),
                Err(error) => Err(orch_core::Error::io("synthetic cleanup", &self.path, error)),
            }
        };
        self.entered.send(call).unwrap();
        if call == 1 {
            self.release_first.notified().await;
        }
        result
    }
}

type FinishFootprint = (Lease, Record, Record);

pub(super) struct CountWrites {
    inner: Arc<dyn Storage>,
    task: String,
    run: String,
    pub(super) submits: AtomicUsize,
    pub(super) executes: Arc<AtomicUsize>,
    refuse_completion: bool,
    finish_footprints: Arc<std::sync::Mutex<Vec<FinishFootprint>>>,
    cuts: Vec<Arc<Cut>>,
}

pub(super) struct Cut {
    control: CommitControl,
    fault: CommitFault,
    submission: usize,
    finish: bool,
    expect_removal: bool,
    pub(super) entered: Notify,
    pub(super) release: Notify,
    answers: std::sync::Mutex<Vec<bool>>,
    readbacks: AtomicUsize,
    refusals: usize,
}

impl CountWrites {
    pub(super) fn hold_cancelled_finish(
        inner: Arc<dyn Storage>,
        control: CommitControl,
        lease: &Lease,
    ) -> (Arc<Self>, Arc<Cut>) {
        let cut = Arc::new(Cut {
            control,
            fault: CommitFault::CommittedUnknown,
            // The confirmation barrier is the first daemon-owned write.
            submission: 2,
            finish: true,
            expect_removal: false,
            entered: Notify::new(),
            release: Notify::new(),
            answers: Default::default(),
            readbacks: AtomicUsize::new(0),
            refusals: 0,
        });
        let writes = Arc::new(Self {
            inner,
            task: lease.task.clone(),
            run: lease.run.clone(),
            submits: AtomicUsize::new(0),
            executes: Arc::new(AtomicUsize::new(0)),
            refuse_completion: false,
            finish_footprints: Default::default(),
            cuts: vec![cut.clone()],
        });
        (writes, cut)
    }
}

struct Observe {
    inner: Arc<dyn CommitEvidence>,
    cut: Arc<Cut>,
}
#[async_trait::async_trait]
impl CommitEvidence for Observe {
    async fn committed(&self, view: &dyn ReadSnapshot) -> orch_core::store::Result<bool> {
        let readback = self.cut.readbacks.fetch_add(1, Ordering::SeqCst) + 1;
        self.cut.entered.notify_one();
        self.cut.release.notified().await;
        if readback <= self.cut.refusals {
            return Err(StoreError::Backend(orch_core::Error::other(
                "synthetic readback refusal",
            )));
        }
        let answer = self.inner.committed(view).await?;
        self.cut.answers.lock().unwrap().push(answer);
        Ok(answer)
    }
}

#[async_trait::async_trait]
impl Storage for CountWrites {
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
        let n = self.submits.fetch_add(1, Ordering::SeqCst) + 1;
        if self.refuse_completion && n == 2 {
            return Err(StoreError::Backend(orch_core::Error::other(
                "completion not executed",
            )));
        }
        let task = self.task.clone();
        let run = self.run.clone();
        let executes = self.executes.clone();
        let finish_footprints = self.finish_footprints.clone();
        let cut = self.cuts.iter().find(|cut| n == cut.submission).cloned();
        let evidence = if let Some(cut) = &cut {
            Arc::new(Observe {
                inner: evidence,
                cut: cut.clone(),
            }) as Arc<dyn CommitEvidence>
        } else {
            evidence
        };
        self.inner
            .write_daemon_owned(
                caller,
                lane,
                Box::new(move |unit| {
                    executes.fetch_add(1, Ordering::SeqCst);
                    let held = unit.get_lease(&task)?.filter(|lease| lease.run == run);
                    work(unit)?;
                    let was_held = held.is_some();
                    if let Some(lease) = held {
                        finish_footprints.lock().unwrap().push((
                            lease,
                            unit.get(EntityKind::Run, &run)?.unwrap(),
                            unit.get(EntityKind::Task, &task)?.unwrap(),
                        ));
                    }
                    if let Some(cut) = cut {
                        if cut.expect_removal {
                            let intent = unit.get_intent(1)?.expect("expected removal intent");
                            assert_eq!(
                                intent.payload,
                                orch_core::store::intents::IntentPayload::WorkspaceRemove {
                                    task: task.clone(),
                                }
                            );
                            assert_eq!(intent.done_at.is_none(), cut.finish);
                        }
                        assert_eq!(was_held, cut.finish);
                        assert!(unit.get_lease(&task)?.is_none());
                        cut.control.arm(cut.fault).unwrap();
                    }
                    Ok(())
                }),
                evidence,
            )
            .await
    }
}

#[derive(Default)]
struct AckBarrier {
    refusals: usize,
    /// A refused acknowledgement first unlinks the entry, like a failed
    /// directory sync after the removal.
    unlink_before_refusal: bool,
    retry_refused: Notify,
    hold_retry_success: bool,
    hold_finish_return: bool,
    hold_ack_retry_return: bool,
    return_held: Notify,
    return_release: Notify,
    retry_refused_at: std::sync::Mutex<Option<tokio::time::Instant>>,
    retry_entered: Notify,
    retry_release: Notify,
    entered: Notify,
    release: Notify,
    publications: AtomicUsize,
    attempts: AtomicUsize,
    attempted: std::sync::Mutex<Vec<String>>,
    removals: AtomicUsize,
    traversed: std::sync::Mutex<Vec<String>>,
    acknowledged: std::sync::Mutex<Vec<String>>,
}
struct AckSpool {
    inner: Arc<dyn FinishSpool>,
    barrier: Arc<AckBarrier>,
}
struct AckSelection {
    inner: Arc<dyn SelectedFinish>,
    barrier: Arc<AckBarrier>,
}
#[async_trait::async_trait]
impl SelectedFinish for AckSelection {
    fn record(&self) -> &StoredFinish {
        self.inner.record()
    }

    async fn acknowledge(&self) -> SpoolResult<()> {
        let count = self.barrier.attempts.fetch_add(1, Ordering::SeqCst);
        if let StoredFinish::V2(record) = self.record() {
            self.barrier
                .attempted
                .lock()
                .unwrap()
                .push(record.run.clone());
        }
        if count < self.barrier.refusals {
            if self.barrier.unlink_before_refusal {
                self.inner.acknowledge().await?;
            }
            if count == 0 {
                self.barrier.entered.notify_one();
                self.barrier.release.notified().await;
            } else {
                if self.barrier.hold_retry_success {
                    *self.barrier.retry_refused_at.lock().unwrap() =
                        Some(tokio::time::Instant::now());
                }
                self.barrier.retry_refused.notify_one();
            }
            return Err(SpoolError::Unavailable);
        }
        if count == self.barrier.refusals && self.barrier.hold_retry_success {
            self.barrier.retry_entered.notify_one();
            self.barrier.retry_release.notified().await;
        }
        self.inner.acknowledge().await?;
        self.barrier.removals.fetch_add(1, Ordering::SeqCst);
        if let StoredFinish::V2(record) = self.record() {
            self.barrier
                .acknowledged
                .lock()
                .unwrap()
                .push(record.run.clone());
        }
        if count == self.barrier.refusals && self.barrier.hold_ack_retry_return {
            self.barrier.return_held.notify_one();
            self.barrier.return_release.notified().await;
        }
        Ok(())
    }
}
#[async_trait::async_trait]
impl FinishSpool for AckSpool {
    async fn persist(&self, record: FinishRecord) -> SpoolResult<()> {
        self.barrier.publications.fetch_add(1, Ordering::SeqCst);
        self.inner.persist(record).await
    }

    async fn select(&self) -> SpoolResult<Selection> {
        self.inner.select().await
    }

    async fn traverse(&self, cursor: &FinishTraversal) -> SpoolResult<TraversalStep> {
        let mut step = self.inner.traverse(cursor).await?;
        if self.barrier.hold_finish_return && self.barrier.removals.load(Ordering::SeqCst) == 1 {
            self.barrier.return_held.notify_one();
            self.barrier.return_release.notified().await;
        }
        if let Some(Ok(selected)) = &step.entry
            && let StoredFinish::V2(record) = selected.record()
        {
            self.barrier
                .traversed
                .lock()
                .unwrap()
                .push(record.run.clone());
            step.entry = Some(Ok(Arc::new(AckSelection {
                inner: selected.clone(),
                barrier: self.barrier.clone(),
            })));
        }
        Ok(step)
    }

    async fn select_exact(
        &self,
        record: FinishRecord,
    ) -> SpoolResult<Option<Arc<dyn SelectedFinish>>> {
        Ok(self.inner.select_exact(record).await?.map(|inner| {
            Arc::new(AckSelection {
                inner,
                barrier: self.barrier.clone(),
            }) as Arc<dyn SelectedFinish>
        }))
    }
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Retry {
    Tick,
    Duplicate,
    RefusedCompletion,
    ArmedCompletion,
    CommittedUnknown,
    RolledBackUnknown,
    CompetingRecovery,
    ReadbackError,
    FailedAck,
    Explicit,
    RetainedReadback,
    CombinedCommitted,
    CombinedAbsent,
}

#[tokio::test]
async fn live_disposal_retries_after_tick_and_retires_once() {
    check(Retry::Tick).await;
}

#[tokio::test]
async fn live_disposal_coalesces_duplicate_start_offers() {
    check(Retry::Duplicate).await;
}

#[tokio::test]
async fn live_disposal_rechecks_absence_after_completion_refusal() {
    check(Retry::RefusedCompletion).await;
}

#[tokio::test]
async fn armed_stop_retries_only_the_intent_write_after_a_checked_removal() {
    check(Retry::ArmedCompletion).await;
}

#[tokio::test]
async fn live_disposal_parks_until_explicit_resolution() {
    check(Retry::Explicit).await;
}

#[tokio::test]
async fn live_disposal_committed_unknown_waits_for_existing_completion() {
    check(Retry::CommittedUnknown).await;
}

#[tokio::test]
async fn live_disposal_rolled_back_unknown_retries_after_absence() {
    check(Retry::RolledBackUnknown).await;
}

#[tokio::test]
async fn live_disposal_recovery_admission_waits_before_selection() {
    check(Retry::CompetingRecovery).await;
}

#[tokio::test]
async fn live_disposal_retries_failed_exact_ack_before_touching_workspace() {
    check(Retry::FailedAck).await;
}

#[tokio::test]
async fn live_disposal_finish_readback_error_retries_only_readback() {
    check(Retry::ReadbackError).await;
}

#[tokio::test]
async fn live_disposal_retains_one_finish_through_five_inconclusive_reads() {
    check(Retry::RetainedReadback).await;
}

#[tokio::test]
async fn live_disposal_combines_committed_finish_failed_cleanup_and_unknown_completion() {
    check(Retry::CombinedCommitted).await;
}

#[tokio::test]
async fn live_disposal_combines_absent_finish_identical_retry_and_failed_cleanup() {
    check(Retry::CombinedAbsent).await;
}

async fn check(retry: Retry) {
    let f = Fixture::new("memory").await;
    let (_data_root, _data, sql, control) = synthetic_sqlite();
    let storage: Arc<dyn Storage> = Arc::new(sql.clone());
    let cut = |submission, finish, fault, refusals| {
        Arc::new(Cut {
            control: control.clone(),
            fault,
            submission,
            finish,
            expect_removal: true,
            entered: Notify::new(),
            release: Notify::new(),
            answers: Default::default(),
            readbacks: AtomicUsize::new(0),
            refusals,
        })
    };
    let mut cuts = Vec::new();
    if matches!(
        retry,
        Retry::CommittedUnknown | Retry::CombinedCommitted | Retry::Explicit
    ) {
        cuts.push(cut(2, false, CommitFault::CommittedUnknown, 0));
    }
    if retry == Retry::RolledBackUnknown {
        cuts.push(cut(2, false, CommitFault::RolledBackUnknown, 0));
    }
    let refusals = match retry {
        Retry::ReadbackError => 1,
        Retry::RetainedReadback => 5,
        _ => 0,
    };
    if matches!(
        retry,
        Retry::CompetingRecovery
            | Retry::ReadbackError
            | Retry::RetainedReadback
            | Retry::CombinedCommitted
            | Retry::CombinedAbsent
    ) {
        let fault = if retry == Retry::CombinedAbsent {
            CommitFault::RolledBackUnknown
        } else {
            CommitFault::CommittedUnknown
        };
        cuts.push(cut(1, true, fault, refusals));
    }
    let mut record = disposal_test_record(storage.as_ref()).await;
    record.outcome.status = RunStatus::Succeeded;
    record.outcome.error = None;
    record.outcome.error_kind = None;
    record.policy.retry = None;
    record.policy.completion_override = Some(TaskStatus::Done);
    record.policy.remove_workspace = true;
    record.policy.decision = Some(DecisionContext::ExplicitOverride);

    let view = storage.read(caller()).await.unwrap();
    let lease = view.read_lease("task").await.unwrap().unwrap();
    let before = view.get(EntityKind::Run, "run").await.unwrap().unwrap();
    let task_before = view.get(EntityKind::Task, "task").await.unwrap().unwrap();
    drop(view);
    let workspace = f.root.path().join("synthetic-workspace");
    let canary = f.root.path().join("outside-canary");
    std::fs::create_dir(&workspace).unwrap();
    std::fs::write(&canary, b"untouched").unwrap();
    let (entered, mut calls) = mpsc::unbounded_channel();
    let cleanup = Arc::new(Cleanup {
        task: lease.task.clone(),
        path: workspace.clone(),
        failures: AtomicUsize::new(match retry {
            Retry::Explicit => 3,
            Retry::Tick | Retry::Duplicate | Retry::CombinedCommitted | Retry::CombinedAbsent => 1,
            _ => 0,
        }),
        calls: AtomicUsize::new(0),
        entered,
        release_first: tokio::sync::Notify::new(),
    });
    let refused_completion = matches!(retry, Retry::RefusedCompletion | Retry::ArmedCompletion);
    let writes = Arc::new(CountWrites {
        inner: storage.clone(),
        task: lease.task.clone(),
        run: lease.run.clone(),
        submits: AtomicUsize::new(0),
        executes: Arc::new(AtomicUsize::new(0)),
        refuse_completion: refused_completion,
        finish_footprints: Default::default(),
        cuts: cuts.clone(),
    });
    let mut deps = elapsed_stop::dependencies_for(&f, f.root.path()).await;
    deps.workspace = cleanup.clone();
    deps.storage = writes.clone();
    let spool = disposal_test_spool(&f).await;
    let ack = Arc::new(AckBarrier {
        refusals: usize::from(retry == Retry::FailedAck),
        ..Default::default()
    });
    let runtime_spool = Arc::new(AckSpool {
        inner: spool.clone(),
        barrier: ack.clone(),
    });
    let runtime = Arc::new(Runtime::new(deps, runtime_spool, record.lineage.clone()).unwrap());
    let deliveries = Arc::new(std::sync::Mutex::new(Vec::new()));
    if retry == Retry::CombinedAbsent {
        use super::super::super::finish::owner::FinishEvent;

        let deliveries = deliveries.clone();
        *runtime.finish.finish_observer.lock().unwrap() = Some(Box::new(move |event| {
            if let FinishEvent::SettlementConsumed(record) = event {
                deliveries.lock().unwrap().push(record);
            }
        }));
    }
    let offer = || Dispatch {
        task: "task".into(),
        agent: "agent".into(),
        key: "same-start-key-0001".into(),
        explicit: false,
    };
    let request = offer();
    let hash = request_hash(&request).unwrap();
    let now = runtime.deps.clock.now_ms();
    storage
        .transaction(caller(), Lane::Entities, move |u| {
            let scope = RequestScope::of(&caller(), &request.key)?;
            u.store_request_key(&scope, "run.start", &hash, "run", now)
        })
        .await
        .unwrap();

    let mut settlement = tokio::spawn({
        let runtime = runtime.clone();
        let record = record.clone();
        let lease = lease.clone();
        async move {
            let _gate = runtime.serial.lock().await;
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
    if let Some(cut) = cuts.iter().find(|cut| cut.finish) {
        for readback in 1..=cut.refusals + 1 {
            cut.entered.notified().await;
            assert_eq!(cut.readbacks.load(Ordering::SeqCst), readback);
            if retry == Retry::CompetingRecovery {
                assert!(
                    futures::poll!(&mut recovery).is_pending(),
                    "R3: recovery reached selection while B6 was held"
                );
            }
            assert_eq!(writes.submits.load(Ordering::SeqCst), 1);
            assert_eq!(writes.executes.load(Ordering::SeqCst), 1);
            assert!(cut.answers.lock().unwrap().is_empty());
            assert_eq!(ack.attempts.load(Ordering::SeqCst), 0);
            assert!(
                runtime.finish.holds_unconfirmed_finish(&record).await,
                "B6: original owner lost unconfirmed finish custody"
            );
            assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
            assert!(calls.try_recv().is_err());
            assert!(workspace.is_dir());
            assert!(!settlement.is_finished());
            let view = storage.read(caller()).await.unwrap();
            let durable_run = view.get(EntityKind::Run, "run").await.unwrap().unwrap();
            let durable_task = view.get(EntityKind::Task, "task").await.unwrap().unwrap();
            let durable_intent = view.read_intent(1).await.unwrap();
            if retry == Retry::CombinedAbsent {
                assert_eq!(durable_run, before);
                assert_eq!(durable_task, task_before);
                assert_eq!(
                    view.read_lease("task").await.unwrap().as_ref(),
                    Some(&lease)
                );
                assert_eq!(durable_intent, None);
            } else {
                assert_eq!(durable_run.revision, before.revision.next().unwrap());
                assert_eq!(durable_task.revision, task_before.revision.next().unwrap());
                assert!(
                    matches!(durable_run.entity, Entity::Run(run) if run.status == RunStatus::Succeeded)
                );
                assert!(
                    matches!(durable_task.entity, Entity::Task(task) if task.status == TaskStatus::Done)
                );
                assert!(view.read_lease("task").await.unwrap().is_none());
                let intent = durable_intent.unwrap();
                assert_eq!(intent.done_at, None);
                assert_eq!(
                    intent.payload,
                    orch_core::store::intents::IntentPayload::WorkspaceRemove {
                        task: lease.task.clone(),
                    }
                );
            }
            drop(view);
            if retry == Retry::RetainedReadback {
                tokio::time::sleep(std::time::Duration::from_millis(60)).await;
                assert_eq!(cut.readbacks.load(Ordering::SeqCst), readback);
                assert_eq!(writes.submits.load(Ordering::SeqCst), 1);
                assert!(calls.try_recv().is_err());
                assert!(!settlement.is_finished());
            }
            eprintln!(
                "B6 readback {readback}: finish submissions=1 callbacks=1 deliveries=0; exact spool retained"
            );
            cut.release.notify_one();
        }
    }
    if ack.refusals > 0 {
        ack.entered.notified().await;
        let intent = runtime.finish.workspace_intent("run").await.unwrap();
        assert!(workspace.is_dir());
        assert!(calls.try_recv().is_err());
        assert!(spool.select_exact(record.clone()).await.unwrap().is_some());
        assert_eq!(writes.submits.load(Ordering::SeqCst), 1);
        assert_eq!(
            storage
                .read(caller())
                .await
                .unwrap()
                .read_intent(intent.id)
                .await
                .unwrap(),
            Some(intent)
        );
        eprintln!("B11: exact acknowledgement held; durable removal open, no cleanup yet");
        ack.release.notify_one();
    }
    tokio::select! {
        call = calls.recv() => assert_eq!(call, Some(1)),
        result = &mut settlement => {
            if retry == Retry::CombinedAbsent {
                assert!(matches!(result, Ok(Ok(Outcome::Finished(Disposition::Committed)))));
                let cut = cuts.iter().find(|cut| cut.finish).unwrap();
                assert_eq!(cut.answers.lock().unwrap().as_slice(), [false]);
                assert_eq!(writes.executes.load(Ordering::SeqCst), 2);
                assert_eq!(writes.submits.load(Ordering::SeqCst), 2);
                {
                    let footprints = writes.finish_footprints.lock().unwrap();
                    assert_eq!(footprints[0], footprints[1]);
                }
                assert_eq!(deliveries.lock().unwrap().as_slice(), [record.clone()]);
                assert_eq!(ack.removals.load(Ordering::SeqCst), 1);
                assert!(spool.select_exact(record.clone()).await.unwrap().is_none());
                let open = runtime.finish.workspace_intent("run").await.unwrap();
                let view = storage.read(caller()).await.unwrap();
                assert_eq!(view.read_intent(open.id).await.unwrap().as_ref(), Some(&open));
                assert!(open.done_at.is_none());
                assert!(workspace.is_dir());
                assert_eq!(cleanup.calls.load(Ordering::SeqCst), 0);
                eprintln!("X2 returned with exact acknowledged finish, open intent {} and untouched workspace", open.id);
            }
            panic!("B8: settlement returned before disposal: {result:?}");
        },
    }
    let intent = runtime.finish.workspace_intent("run").await.unwrap();
    let view = storage.read(caller()).await.unwrap();
    assert_eq!(
        view.read_intent(intent.id).await.unwrap().as_ref(),
        Some(&intent)
    );
    assert_eq!(intent.done_at, None);
    assert_eq!(ack.removals.load(Ordering::SeqCst), 1);
    assert_eq!(
        view.get(EntityKind::Run, "run")
            .await
            .unwrap()
            .unwrap()
            .revision,
        before.revision.next().unwrap()
    );
    assert!(view.read_lease("task").await.unwrap().is_none());
    let task_after = view.get(EntityKind::Task, "task").await.unwrap().unwrap();
    assert_eq!(task_after.revision, task_before.revision.next().unwrap());
    assert!(matches!(task_after.entity, Entity::Task(task) if task.status == TaskStatus::Done));
    assert!(spool.select_exact(record.clone()).await.unwrap().is_none());
    let failed_cleanup = matches!(
        retry,
        Retry::Tick
            | Retry::Duplicate
            | Retry::Explicit
            | Retry::CombinedCommitted
            | Retry::CombinedAbsent
    );
    let finish_attempts = 1 + usize::from(retry == Retry::CombinedAbsent);
    assert_eq!(writes.submits.load(Ordering::SeqCst), finish_attempts);
    assert_eq!(writes.executes.load(Ordering::SeqCst), finish_attempts);
    assert!(runtime.continuations.disposals.holds(&lease, &intent));
    assert_eq!(workspace.is_dir(), failed_cleanup);
    assert_eq!(std::fs::read(&canary).unwrap(), b"untouched");
    eprintln!(
        "B8 first removal: exact intent {} open; lease absent; spool acknowledged; finish ran once",
        intent.id
    );
    drop(view);
    if retry == Retry::ArmedCompletion {
        runtime.arm_worker_shutdown(
            tokio::time::Instant::now() + std::time::Duration::from_secs(10),
            || {},
        );
    }
    if retry == Retry::Duplicate {
        assert!(
            matches!(runtime.dispatch(offer()).await.unwrap().wait().await.unwrap().as_ref(), Ok(Outcome::Replay(Some(run))) if run == "run")
        );
        // Keep Tokio time fixed while the real retry and its SQLite reads run.
        // The scheduler stays runnable so paused time cannot auto-advance.
        tokio::time::pause();
        let frozen = tokio::time::Instant::now();
        let limit = std::time::Instant::now() + super::HANG_GUARD;
        cleanup.release_first.notify_one();
        loop {
            if let Ok(call) = calls.try_recv() {
                assert_eq!(call, 2);
                break;
            }
            assert!(
                std::time::Instant::now() < limit,
                "duplicate wake missed while fallback held"
            );
            tokio::task::yield_now().await;
        }
        assert_eq!(tokio::time::Instant::now(), frozen);
        tokio::time::resume();
        eprintln!("B12 duplicate replay drove retry #2 while fallback time stayed fixed");
    } else {
        cleanup.release_first.notify_one();
    }
    if let Some(cut) = cuts
        .iter()
        .find(|cut| !cut.finish && retry != Retry::Explicit)
    {
        cut.entered.notified().await;
        let view = storage.read(caller()).await.unwrap();
        assert_eq!(
            view.read_intent(intent.id)
                .await
                .unwrap()
                .unwrap()
                .done_at
                .is_some(),
            retry != Retry::RolledBackUnknown
        );
        assert_eq!(
            runtime.finish.workspace_intent("run").await.as_ref(),
            Some(&intent)
        );
        assert_eq!(writes.submits.load(Ordering::SeqCst), 2);
        assert!(!settlement.is_finished());
        drop(view);
        eprintln!(
            "B9: completion readback held; ticket retained and no second completion submitted"
        );
        cut.release.notify_one();
    }
    if retry == Retry::Explicit {
        let Err(error) = settlement.await.unwrap() else {
            panic!("cleanup budget should park");
        };
        let Error::Completion {
            finish: Disposition::Committed,
            primary,
            cleanup: None,
        } = error
        else {
            panic!("D4: expected committed finish with a typed primary, got {error:?}");
        };
        assert!(matches!(
            *primary,
            Error::Process(orch_core::Error::Domain(orch_domain::DomainError::Other(ref message)))
                if message == "synthetic cleanup refusal"
        ));
        assert!(runtime.continuations.disposals.holds(&lease, &intent));
        assert_eq!(calls.try_recv().unwrap(), 2);
        assert_eq!(calls.try_recv().unwrap(), 3);
        assert!(runtime.continuations.disposals.pending());
        assert!(workspace.is_dir());
        assert!(matches!(
            runtime.resolve_disposal("run", intent.id + 1).await,
            Err(Error::Store(StoreError::StaleEpoch))
        ));
        for interval in 1..=2 {
            runtime.continuations.disposals.offer("run");
            runtime.continuations.disposals.offer("run");
            let before_tick = tokio::time::Instant::now();
            tokio::time::sleep(std::time::Duration::from_millis(101)).await;
            assert!(
                tokio::time::Instant::now() - before_tick >= std::time::Duration::from_millis(101)
            );
            assert_eq!(cleanup.calls.load(Ordering::SeqCst), 3);
            assert_eq!(writes.submits.load(Ordering::SeqCst), 1);
            assert_eq!(writes.executes.load(Ordering::SeqCst), 1);
            assert_eq!(ack.removals.load(Ordering::SeqCst), 1);
            assert!(runtime.continuations.disposals.holds(&lease, &intent));
            eprintln!("D4 parked interval {interval}: two offers, zero extra work");
        }
        assert_eq!(
            runtime.finish.workspace_intent("run").await.as_ref(),
            Some(&intent)
        );
        assert!(matches!(
            runtime.admit_claim().await.unwrap(),
            Err(Blocked::Recovery)
        ));
        cleanup.failures.store(0, Ordering::SeqCst);
        let resolution = runtime.resolve_disposal("run", intent.id).await.unwrap();
        let cut = cuts.iter().find(|cut| !cut.finish).unwrap();
        cut.entered.notified().await;
        let view = storage.read(caller()).await.unwrap();
        assert!(
            view.read_intent(intent.id)
                .await
                .unwrap()
                .unwrap()
                .done_at
                .is_some()
        );
        assert!(runtime.continuations.disposals.holds(&lease, &intent));
        assert_eq!(
            runtime.finish.workspace_intent("run").await.as_ref(),
            Some(&intent)
        );
        assert_eq!(writes.submits.load(Ordering::SeqCst), 2);
        assert_eq!(writes.executes.load(Ordering::SeqCst), 2);
        drop(view);
        cut.release.notify_one();
        resolution.wait().await.unwrap();
        eprintln!("D4: same disposal-only resolution confirmed completion before forget");
        assert_eq!(cleanup.calls.load(Ordering::SeqCst), 4);
        assert!(matches!(
            runtime.resolve_disposal("run", intent.id).await,
            Err(Error::Store(StoreError::StaleEpoch))
        ));
    } else {
        assert!(matches!(
            settlement.await.unwrap(),
            Ok(Outcome::Finished(Disposition::Committed))
        ));
        assert_eq!(
            cleanup.calls.load(Ordering::SeqCst),
            if failed_cleanup
                || matches!(retry, Retry::RefusedCompletion | Retry::RolledBackUnknown)
            {
                2
            } else {
                1
            }
        );
    }

    assert!(!workspace.exists());
    assert_eq!(std::fs::read(&canary).unwrap(), b"untouched");
    assert!(!runtime.continuations.disposals.pending());
    assert!(runtime.finish.workspace_intent("run").await.is_none());
    let view = storage.read(caller()).await.unwrap();
    assert!(
        view.read_intent(intent.id)
            .await
            .unwrap()
            .unwrap()
            .done_at
            .is_some()
    );
    assert_eq!(view.read_totals().await.unwrap().runs, 1);
    let executed = finish_attempts + 1 + usize::from(retry == Retry::RolledBackUnknown);
    assert_eq!(writes.executes.load(Ordering::SeqCst), executed);
    assert_eq!(
        writes.submits.load(Ordering::SeqCst),
        finish_attempts + 1 + usize::from(refused_completion || retry == Retry::RolledBackUnknown)
    );
    drop(view);
    assert!(
        matches!(runtime.dispatch(offer()).await.unwrap().wait().await.unwrap().as_ref(), Ok(Outcome::Replay(Some(run))) if run == "run")
    );
    assert_eq!(writes.executes.load(Ordering::SeqCst), executed);
    if retry == Retry::CompetingRecovery {
        assert!(recovery.await.unwrap().finish.claims_allowed());
        assert!(
            runtime
                .recover_startup()
                .await
                .unwrap()
                .finish
                .claims_allowed()
        );
        assert_eq!(writes.executes.load(Ordering::SeqCst), executed);
    }
    assert_eq!(ack.publications.load(Ordering::SeqCst), 1);
    assert_eq!(ack.attempts.load(Ordering::SeqCst), 1 + ack.refusals);
    assert_eq!(ack.removals.load(Ordering::SeqCst), 1);
    {
        let footprints = writes.finish_footprints.lock().unwrap();
        assert_eq!(footprints.len(), finish_attempts);
        assert_eq!(footprints[0].0, lease);
        if retry == Retry::CombinedAbsent {
            assert_eq!(
                footprints[0], footprints[1],
                "X2 finish retry changed identity or durable body"
            );
            assert_eq!(deliveries.lock().unwrap().as_slice(), [record.clone()]);
            eprintln!(
                "X2: confirmed absence, identical callback effects, one exact B7, acknowledged spool and retired workspace"
            );
        }
    }
    for cut in &cuts {
        assert_eq!(
            *cut.answers.lock().unwrap(),
            [!matches!(cut.fault, CommitFault::RolledBackUnknown)]
        );
    }
    eprintln!(
        "B9/B10: same intent complete, ticket forgotten; finish callbacks={finish_attempts}, total callbacks={executed}"
    );
    runtime.shutdown().await;
    assert_skipped_landing(sql, 1).await;
    eprintln!("SQLite terminal task landing_state=skipped with one task row");
}

pub(in crate::orchestrator::lifecycle_v2::coordinator) mod custody;
mod replay;

/// Two selected acknowledgement refusals before the exact spool removal. The
/// fixture controller releases the first one and observes the ack-only retry.
#[derive(Clone, Copy, PartialEq, Eq)]
pub(super) enum BoundReturn {
    Ordinary,
    AckRetry,
}

pub(super) struct BoundAck(Arc<AckBarrier>);

impl BoundAck {
    pub(super) fn inject(probe: &BoundProbe) -> Self {
        Self::install(probe, None)
    }

    pub(super) fn install(probe: &BoundProbe, held_return: Option<BoundReturn>) -> Self {
        let barrier = Arc::new(AckBarrier {
            refusals: if held_return == Some(BoundReturn::Ordinary) {
                0
            } else {
                2
            },
            hold_finish_return: held_return == Some(BoundReturn::Ordinary),
            hold_ack_retry_return: held_return == Some(BoundReturn::AckRetry),
            ..Default::default()
        });
        *probe.install.lock().unwrap() = Some(Box::new({
            let barrier = barrier.clone();
            move |_, spool| {
                Arc::new(AckSpool {
                    inner: spool,
                    barrier,
                })
            }
        }));
        Self(barrier)
    }

    pub(super) async fn first(&self) {
        self.0.entered.notified().await;
    }

    pub(super) fn release(&self) {
        self.0.release.notify_one();
    }

    pub(super) async fn retry_refused(&self) {
        self.0.retry_refused.notified().await;
        assert_eq!(self.0.attempts.load(Ordering::SeqCst), 2);
        assert_eq!(self.0.removals.load(Ordering::SeqCst), 0);
    }

    pub(super) async fn removed(&self) {
        while self.0.removals.load(Ordering::SeqCst) == 0 {
            tokio::task::yield_now().await;
        }
    }

    pub(super) async fn return_held(&self) {
        self.0.return_held.notified().await;
    }

    pub(super) fn release_return(&self) {
        self.0.return_release.notify_one();
    }

    pub(super) fn verify(&self, run: &str) {
        assert_eq!(self.0.publications.load(Ordering::SeqCst), 1);
        assert_eq!(self.0.attempts.load(Ordering::SeqCst), 1 + self.0.refusals);
        assert_eq!(self.0.removals.load(Ordering::SeqCst), 1);
        assert_eq!(self.0.acknowledged.lock().unwrap().as_slice(), [run]);
        assert!(
            self.0
                .attempted
                .lock()
                .unwrap()
                .iter()
                .all(|attempt| attempt == run)
        );
    }
}

/// Counts calls at the boundary of the real checked worktree manager.
struct CountCleanup {
    inner: Arc<dyn TaskWorkspaceManager>,
    calls: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl TaskWorkspaceManager for CountCleanup {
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
        assert_eq!(task, ORIGINAL_TASK);
        assert!(branch.is_some());
        self.calls.fetch_add(1, Ordering::SeqCst);
        self.inner.cleanup_for_task(task, branch).await
    }
}

#[tokio::test]
async fn armed_stop_drains_the_disposal_held_after_spool_removal() {
    stop_after_spool_removal(StopDisposal::Live).await;
}

#[tokio::test]
async fn armed_stop_retains_the_disposal_when_the_branch_proof_changes() {
    stop_after_spool_removal(StopDisposal::Stale).await;
}

#[tokio::test]
async fn armed_stop_retains_the_disposal_released_at_the_cutoff() {
    stop_after_spool_removal(StopDisposal::Cutoff).await;
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum StopDisposal {
    Live,
    Stale,
    Cutoff,
}

async fn stop_after_spool_removal(scenario: StopDisposal) {
    use crate::StopPart;
    use crate::joined_controls::LineEnd;
    use crate::orchestrator::lifecycle_v2::finish::owner::FinishEvent;
    use file_native::{Built, NativeFixture, Store};

    let fixture = NativeFixture::new();
    let root = fixture.root_path();
    let probe = Arc::new(BoundProbe::default());
    let ack = BoundAck::install(&probe, Some(BoundReturn::Ordinary));
    let calls = Arc::new(AtomicUsize::new(0));
    let forgotten = Arc::new(std::sync::Mutex::new(Vec::new()));
    {
        let mut install = probe.install.lock().expect("fixture spool installer");
        let wrap_ack = install.take().expect("held acknowledgement");
        let calls = calls.clone();
        *install = Some(Box::new(move |deps, spool| {
            deps.workspace = Arc::new(CountCleanup {
                inner: deps.workspace.clone(),
                calls,
            });
            wrap_ack(deps, spool)
        }));
        let forgotten = forgotten.clone();
        *probe.observe.lock().expect("fixture runtime observer") = Some(Box::new(move |runtime| {
            *runtime
                .finish
                .finish_observer
                .lock()
                .expect("finish observer") = Some(Box::new(move |event| {
                if let FinishEvent::Forgot(run, intent) = event {
                    forgotten
                        .lock()
                        .expect("retired tickets")
                        .push((run, intent));
                }
            }));
        }));
    }
    let Built::Sqlite(owner) = fixture
        .build(Store::Sqlite, fixture.acquire(), probe, None)
        .await
    else {
        panic!("private SQLite fixture");
    };
    seed_bound_children(owner.storage.as_ref()).await;
    prepare_joined_child_worktree(owner.storage.as_ref()).await;
    std::fs::write(root.join("original.exit"), b"exit").expect("permit the fixture child to exit");
    let job = owner
        .lifecycle
        .dispatch(child_request(ORIGINAL_TASK))
        .await
        .expect("admit fixture child");
    tokio::time::timeout(HANG_GUARD, ack.return_held())
        .await
        .expect("hold after exact spool removal");
    let view = owner
        .storage
        .read(caller())
        .await
        .expect("held finish snapshot");
    let rows = view
        .read_pending_intents(0, 16)
        .await
        .expect("pending removals");
    let [intent] = rows.as_slice() else {
        panic!("expected exactly one pending removal: {rows:?}");
    };
    assert_eq!(
        intent.payload,
        orch_core::store::intents::IntentPayload::WorkspaceRemove {
            task: ORIGINAL_TASK.into(),
        }
    );
    let terminal = view
        .get(EntityKind::Task, ORIGINAL_TASK)
        .await
        .expect("read task")
        .expect("terminal task");
    let Entity::Task(task) = terminal.entity else {
        panic!("task row")
    };
    assert_eq!(task.status, TaskStatus::Done);
    assert!(
        task.proof
            .as_ref()
            .and_then(|proof| proof.branch.as_ref())
            .is_some()
    );
    let run = ack.0.acknowledged.lock().expect("acknowledged runs")[0].clone();
    assert!(
        view.read_lease(ORIGINAL_TASK)
            .await
            .expect("held lease snapshot")
            .is_none()
    );
    let run_row = view
        .get(EntityKind::Run, &run)
        .await
        .expect("read run")
        .expect("finished run");
    let Entity::Run(run_row) = run_row.entity else {
        panic!("run row")
    };
    let workspace = PathBuf::from(&run_row.workspace_path);
    assert!(workspace.join("original-output").is_file());
    assert!(
        !root
            .join("data/spool/finish")
            .join(finish_file_name(&caller().project, &run))
            .exists()
    );
    ack.verify(&run);
    assert_eq!(calls.load(Ordering::SeqCst), 0);
    drop(view);
    if scenario == StopDisposal::Stale {
        let mut task = task;
        task.proof.as_mut().expect("change existing proof").branch = Some("other-branch".into());
        owner
            .storage
            .transaction(caller(), Lane::Entities, move |unit| {
                unit.update(Entity::Task(task), terminal.revision)
                    .map(|_| ())
            })
            .await
            .expect("change branch while the original continuation is held");
    }

    let runtime = (*owner).for_lifecycle_stop_test();
    let entered = runtime.watch_lifecycle_stop();
    let told = Arc::new(std::sync::Mutex::new(BTreeMap::new()));
    let (give_back, returned) = oneshot::channel();
    let mut admitted = tokio::time::Instant::now();
    if scenario == StopDisposal::Cutoff {
        // The drain deadline (11 s, E868) has elapsed before releasing the return.
        admitted -= crate::container::assembly::STOP_DRAIN;
    }
    let mut stop = runtime.stop_admitted_reporting(
        admitted,
        give_back,
        Arc::new({
            let told = told.clone();
            move |part, end, _| {
                assert!(told.lock().expect("stop lines").insert(part, end).is_none());
            }
        }),
    );
    tokio::time::timeout(HANG_GUARD, entered)
        .await
        .expect("stop begins joining the held lifecycle");
    ack.release_return();
    let answer = job.wait().await.expect("held worker returned");
    let stopped = stop
        .wait()
        .await
        .as_ref()
        .expect("the stop joined custody and closed storage");
    assert!(stopped.workspace_outstanding.is_empty());
    let removed = scenario == StopDisposal::Live;
    let expected = if removed {
        LineEnd::Done
    } else {
        LineEnd::Failed
    };
    let lines = told.lock().expect("stop lines").clone();
    assert_eq!(
        (lines[&StopPart::Disposals], lines[&StopPart::Seats]),
        (expected, expected),
        "checked cleanup calls: {}",
        calls.load(Ordering::SeqCst),
    );
    assert_eq!(answer.failed(), !removed);
    let data = returned.await.expect("exclusive directory handed back");
    let calls_expected = usize::from(removed);
    assert_eq!(calls.load(Ordering::SeqCst), calls_expected);
    let expected_forgotten = if removed {
        vec![(run, intent.id)]
    } else {
        vec![]
    };
    assert_eq!(
        *forgotten.lock().expect("retired tickets"),
        expected_forgotten
    );

    let (recovery_tx, recovery_rx) = oneshot::channel();
    let fresh_probe = BoundProbe::installing(
        {
            let calls = calls.clone();
            move |deps, spool| {
                deps.workspace = Arc::new(CountCleanup {
                    inner: deps.workspace.clone(),
                    calls,
                });
                spool
            }
        },
        move |runtime| {
            let _ = recovery_tx.send((runtime.finish.clone(), runtime.continuations.clone()));
        },
    );
    let Built::Sqlite(fresh) = fixture
        .build(Store::Sqlite, data, fresh_probe.clone(), None)
        .await
    else {
        panic!("reopen private SQLite fixture");
    };
    let (finish, continuations) = recovery_rx.await.expect("fresh finish owner");
    let inventory = finish.report().await;
    assert_eq!(inventory.unowned_removals, usize::from(!removed));
    assert_eq!(inventory.refused_replays, 0);
    assert_eq!(continuations.disposals.len(), 0);
    let view = fresh
        .storage
        .read(caller())
        .await
        .expect("reopened SQLite snapshot");
    let actual = view
        .read_intent(intent.id)
        .await
        .expect("same intent lookup")
        .expect("same intent");
    if !removed {
        assert_eq!(&actual, intent);
        assert!(workspace.join("original-output").is_file());
        assert!(finish.removal_pending(ORIGINAL_TASK).await);
    } else {
        assert!(actual.done_at.is_some());
        assert!(!workspace.exists());
        assert!(!finish.removal_pending(ORIGINAL_TASK).await);
    }
    drop(view);
    if !removed {
        let mut offer = child_request(ORIGINAL_TASK);
        offer.key = "fresh-owner-same-task".into();
        let same = fresh
            .lifecycle
            .dispatch(offer)
            .await
            .expect("check held task")
            .wait()
            .await
            .expect("held task response");
        assert_eq!(same.block_kind(), Some(Blocked::Recovery.as_str()));
    }
    at_bound_runtime(&fresh.lifecycle, &fresh_probe, |runtime, send| {
        Box::pin(async move {
            assert!(
                runtime
                    .admit_claim()
                    .await
                    .expect("unrelated claim admission")
                    .is_ok()
            );
            send.send(()).expect("admission observed");
        })
    })
    .await;
    assert_eq!(calls.load(Ordering::SeqCst), calls_expected);
    drop((finish, continuations));
    Built::Sqlite(fresh).close().await;
}
