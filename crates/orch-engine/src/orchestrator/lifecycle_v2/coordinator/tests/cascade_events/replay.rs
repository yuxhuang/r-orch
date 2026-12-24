//! A protected ordinary finish crosses the coordinator's replay and admission boundaries.

use super::*;
use crate::container::finish_spool::port::{
    FinishTraversal, SelectedFinish, Selection, SpoolError, StoredFinish, TraversalStep,
};
use crate::orchestrator::lifecycle_v2::finish::owner::Failure;
use orch_core::{
    RunUsage,
    store::{
        events::EventGap,
        finish::{ProjectTotals, RunResult},
        intents::Intent,
        retries::Retry,
    },
};
use orch_domain::OrchestratorEvent;
use std::sync::Mutex as StdMutex;

#[cfg(target_os = "linux")]
mod imported;
mod writer;
use writer::{Action, RefusingWriter};

const ROOT: &str = "tsk_root";
const RUN: &str = "run_last";
const AGENT: &str = "agt_last";
const MIDDLE: &str = "tsk_middle";
const SECOND: &str = "tsk_second";
const LEAF: &str = "tsk_leaf";
const SIBLING: &str = "tsk_unrelated";
const REASON: &str = "dependency failed permanently";

#[derive(Debug, PartialEq)]
enum Observation {
    CommitReturned,
    Notice(OrchestratorEvent),
    AckEntered,
}

type SettlementTrace = Arc<StdMutex<Vec<Observation>>>;

#[derive(Debug, PartialEq)]
struct Footprint {
    tasks: [Record; 5],
    run: Record,
    agent: Record,
    retry: Option<Retry>,
    leases: Vec<Lease>,
    intents: Vec<Intent>,
    result: Option<RunResult>,
    usage: Option<RunUsage>,
    gaps: Vec<EventGap>,
    totals: ProjectTotals,
}

impl Footprint {
    async fn read(storage: &dyn Storage) -> Self {
        let view = storage.read(caller()).await.unwrap();
        let mut tasks = Vec::new();
        for id in [ROOT, MIDDLE, SECOND, LEAF, SIBLING] {
            tasks.push(view.get(EntityKind::Task, id).await.unwrap().unwrap());
        }
        Self {
            tasks: tasks.try_into().unwrap(),
            run: view.get(EntityKind::Run, RUN).await.unwrap().unwrap(),
            agent: view.get(EntityKind::Agent, AGENT).await.unwrap().unwrap(),
            retry: view.read_retry(SECOND).await.unwrap(),
            leases: view.read_leases().await.unwrap(),
            intents: view.read_pending_intents(0, 20).await.unwrap(),
            result: view.read_run_result(RUN).await.unwrap(),
            usage: view.read_run_usage(RUN).await.unwrap(),
            gaps: view.read_event_gaps(RUN).await.unwrap(),
            totals: view.read_totals().await.unwrap(),
        }
    }
}

async fn seed(storage: &dyn Storage) -> FinishRecord {
    let mut record = disposal_record_for(storage, "p", RUN, ROOT, AGENT).await;
    record.policy.max_attempts = record.policy.attempt;
    record.policy.retry = None;
    record.outcome.error = Some("synthetic adapter error".into());
    record.last_event_number = Some(3);
    record.event_gaps = vec![(0, 3)];
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            for (id, parent, status) in [
                (MIDDLE, Some(ROOT), TaskStatus::Retrying),
                (SECOND, Some(ROOT), TaskStatus::Retrying),
                (LEAF, Some(MIDDLE), TaskStatus::Todo),
                (SIBLING, None, TaskStatus::Done),
            ] {
                let mut task = orch_core::test_support::make_task();
                task.id = id.into();
                task.status = status;
                task.depends_on = parent.into_iter().map(str::to_owned).collect();
                unit.create(Entity::Task(Box::new(task)))?;
            }
            unit.put_retry(&Retry {
                task: SECOND.into(),
                attempt: 2,
                due_at: 0,
                error: "synthetic dependent retry".into(),
            })
        })
        .await
        .unwrap();
    record
}

fn expected_notices() -> Vec<OrchestratorEvent> {
    [
        (MIDDLE, TaskStatus::Retrying),
        (SECOND, TaskStatus::Retrying),
        (LEAF, TaskStatus::Todo),
    ]
    .into_iter()
    .flat_map(|(id, from)| {
        [
            OrchestratorEvent::TaskStatusChanged {
                task_id: id.into(),
                from,
                to: TaskStatus::Failed,
            },
            OrchestratorEvent::TaskCascadeFailed {
                task_id: id.into(),
                failed_dependency_id: ROOT.into(),
                reason: REASON.into(),
            },
        ]
    })
    .collect()
}

struct AckBoundary {
    storage: Arc<dyn Storage>,
    trace: SettlementTrace,
    refuse: AtomicBool,
    seen: StdMutex<Vec<Footprint>>,
}

#[async_trait::async_trait]
trait SpoolObserver: Send + Sync {
    fn persisted(&self, _record: FinishRecord) {}

    async fn before_ack(&self, record: &StoredFinish) -> spool_port::Result<()>;
}

#[async_trait::async_trait]
impl SpoolObserver for AckBoundary {
    async fn before_ack(&self, record: &StoredFinish) -> spool_port::Result<()> {
        assert!(matches!(record, StoredFinish::V2(record) if record.run == RUN));
        self.trace.lock().unwrap().push(Observation::AckEntered);
        let footprint = Footprint::read(self.storage.as_ref()).await;
        self.seen.lock().unwrap().push(footprint);
        if self.refuse.load(Ordering::SeqCst) {
            return Err(SpoolError::Unavailable);
        }
        Ok(())
    }
}

struct ObservedSpool {
    inner: Arc<dyn FinishSpool>,
    ack: Arc<dyn SpoolObserver>,
}

struct ObservedSelection {
    inner: Arc<dyn SelectedFinish>,
    ack: Arc<dyn SpoolObserver>,
}

#[async_trait::async_trait]
impl SelectedFinish for ObservedSelection {
    fn record(&self) -> &StoredFinish {
        self.inner.record()
    }

    async fn acknowledge(&self) -> spool_port::Result<()> {
        self.ack.before_ack(self.record()).await?;
        self.inner.acknowledge().await
    }
}

impl ObservedSpool {
    fn observe(&self, inner: Arc<dyn SelectedFinish>) -> Arc<dyn SelectedFinish> {
        Arc::new(ObservedSelection {
            inner,
            ack: self.ack.clone(),
        })
    }
}

#[async_trait::async_trait]
impl FinishSpool for ObservedSpool {
    async fn persist(&self, record: FinishRecord) -> spool_port::Result<()> {
        self.inner.persist(record.clone()).await?;
        self.ack.persisted(record);
        Ok(())
    }

    async fn select(&self) -> spool_port::Result<Selection> {
        let mut selection = self.inner.select().await?;
        selection.selected = selection.selected.map(|selected| self.observe(selected));
        Ok(selection)
    }

    async fn traverse(&self, cursor: &FinishTraversal) -> spool_port::Result<TraversalStep> {
        let mut step = self.inner.traverse(cursor).await?;
        step.entry = step
            .entry
            .map(|entry| entry.map(|selected| self.observe(selected)));
        Ok(step)
    }

    async fn select_exact(
        &self,
        record: FinishRecord,
    ) -> spool_port::Result<Option<Arc<dyn SelectedFinish>>> {
        Ok(self
            .inner
            .select_exact(record)
            .await?
            .map(|selected| self.observe(selected)))
    }
}

#[derive(Clone, Copy)]
enum Gate {
    Protected,
    AckUnavailable,
    Open,
}

fn awaiting_ack(error: &Error) -> bool {
    matches!(
        error,
        Error::Finish {
            failure: Failure::Spool(SpoolError::Unavailable),
            ..
        }
    )
}

async fn claim_gates(runtime: &Runtime, expected: Gate) {
    let other = runtime.admit_claim().await;
    match expected {
        Gate::Protected => assert!(matches!(other.unwrap(), Err(Blocked::Recovery))),
        Gate::AckUnavailable => assert!(matches!(&other, Err(error) if awaiting_ack(error))),
        Gate::Open => assert!(other.unwrap().is_ok()),
    }

    // An absent agent gives a positive control for passing admission without a launch.
    let answer = runtime
        .dispatch(Dispatch {
            task: SIBLING.into(),
            agent: "agt_unavailable".into(),
            key: "synthetic-cascade-admission".into(),
            explicit: false,
        })
        .await
        .unwrap()
        .wait()
        .await
        .unwrap();
    match expected {
        Gate::Protected => assert!(matches!(
            answer.as_ref(),
            Ok(Outcome::Blocked(Blocked::Recovery))
        )),
        Gate::AckUnavailable => {
            assert!(matches!(answer.as_ref(), Err(error) if awaiting_ack(error)))
        }
        Gate::Open => assert!(matches!(
            answer.as_ref(),
            Ok(Outcome::Blocked(Blocked::Unavailable))
        )),
    }
}

fn assert_settlement(before: &Footprint, after: &Footprint, record: &FinishRecord) {
    for (prior, settled) in before.tasks.iter().zip(&after.tasks).take(4) {
        assert_eq!(settled.revision, prior.revision.next().unwrap());
        assert!(matches!(&settled.entity, Entity::Task(task) if task.status == TaskStatus::Failed));
    }
    assert_eq!(after.tasks[4], before.tasks[4]);
    assert_eq!(after.run.revision, before.run.revision.next().unwrap());
    assert!(matches!(
        &after.run.entity,
        Entity::Run(run) if run.status == RunStatus::Failed && run.error == record.outcome.error
    ));
    assert!(after.retry.is_none());
    assert!(after.leases.is_empty());
    assert_eq!(after.intents, before.intents);
    assert_eq!(record.event_gaps, [(0, 3)]);
    assert_eq!(
        after.gaps,
        [EventGap {
            after_seq: 0,
            dropped: 3,
        }]
    );
    assert_eq!(
        after.result.as_ref().map(|r| &r.summary),
        record.result.as_ref()
    );
    assert_eq!(after.usage.as_ref(), Some(&record.usage));
    assert_eq!(
        after.totals,
        ProjectTotals {
            runs: before.totals.runs + 1,
            tasks_completed: before.totals.tasks_completed,
            tasks_failed: before.totals.tasks_failed + 1,
            runtime_ms: before.totals.runtime_ms + record.policy.runtime_ms,
            tokens_input: Some(before.totals.tokens_input.unwrap_or_default()),
            tokens_output: before.totals.tokens_output,
            tokens_reasoning: Some(before.totals.tokens_reasoning.unwrap_or_default() + 7),
            tokens_cache_read: before.totals.tokens_cache_read,
            tokens_cache_write: Some(before.totals.tokens_cache_write.unwrap_or_default() + 2),
        }
    );
    assert!(matches!(
        (&before.agent.entity, &after.agent.entity),
        (Entity::Agent(prior), Entity::Agent(settled))
            if settled.stats.tasks_failed == prior.stats.tasks_failed + 1
                && settled.current_task.is_none()
    ));
}

#[tokio::test]
async fn protected_final_cascade_replays_after_repair_and_ack_failure() {
    for kind in ["file", "sqlite"] {
        tokio::time::timeout(Duration::from_secs(45), scenario(kind))
            .await
            .unwrap_or_else(|_| panic!("{kind}: coordinator did not finish"));
    }
}

async fn scenario(kind: &str) {
    let f = Fixture::new(kind).await;
    let root = tempfile::tempdir().unwrap();
    tokio::fs::create_dir(root.path().join(".orchestry"))
        .await
        .unwrap();
    let record = seed(f.storage.as_ref()).await;
    let before = Footprint::read(f.storage.as_ref()).await;
    assert!(matches!(&before.run.entity, Entity::Run(run) if run.status == RunStatus::Running));
    assert_eq!(before.leases.len(), 1);
    assert!(before.retry.is_some());
    let trace = SettlementTrace::default();
    let writer = RefusingWriter::new(f.storage.clone(), trace.clone());
    let mut deps = cascade_dependencies(&f, root.path()).await;
    deps.storage = writer.clone();
    let mut subscriber = deps.events.subscribe();
    let observed = trace.clone();
    let _ = deps.events.on_any(move |event| {
        if !matches!(event, OrchestratorEvent::AgentOutput { run_id, .. } if run_id == "run_noise")
        {
            observed
                .lock()
                .unwrap()
                .push(Observation::Notice(event.clone()));
        }
    });
    let ack = Arc::new(AckBoundary {
        storage: f.storage.clone(),
        trace: trace.clone(),
        refuse: AtomicBool::new(true),
        seen: StdMutex::default(),
    });
    let real_spool = disposal_test_spool(&f).await;
    let spool_path = f
        .root
        .path()
        .join("finish-data/spool/finish")
        .join(finish_file_name("p", RUN));
    let spool = Arc::new(ObservedSpool {
        inner: real_spool.clone(),
        ack: ack.clone(),
    });
    let runtime = Runtime::new(
        deps.rebound(writer.clone()),
        spool.clone(),
        record.lineage.clone(),
    )
    .unwrap();

    assert_eq!(
        runtime.finish.submit(record.clone()).await,
        Ok(Disposition::RecoveryRequired)
    );
    assert_eq!(
        runtime.finish.refusal(&record).await,
        Some(StoreError::InvalidFinish("synthetic dependent refusal".into()).to_string())
    );
    claim_gates(&runtime, Gate::Protected).await;
    assert_eq!(Footprint::read(f.storage.as_ref()).await, before);
    assert!(trace.lock().unwrap().is_empty());
    assert!(ack.seen.lock().unwrap().is_empty());
    assert_eq!(runtime.finish.report().await.unspooled, 0);
    let protected_bytes = tokio::fs::read(&spool_path).await.unwrap();
    assert!(
        real_spool
            .select_exact(record.clone())
            .await
            .unwrap()
            .is_some()
    );
    assert_eq!(
        writer.take_trace(),
        [vec![
            Action::Finish,
            Action::Gap,
            Action::Dependent(MIDDLE),
            Action::Dependent(SECOND),
        ]]
    );

    writer.repair();
    // Repair leaves the first owner's classified refusal in place. A new
    // owner must read the checked file and submit it under the same lineage.
    claim_gates(&runtime, Gate::Protected).await;
    assert!(writer.take_trace().is_empty());
    assert_eq!(runtime.shutdown().await.failed, 0);
    drop(runtime);

    let runtime = Runtime::new(
        deps.rebound(writer.clone()),
        spool.clone(),
        record.lineage.clone(),
    )
    .unwrap();
    assert!(matches!(runtime.recover_startup().await, Err(error) if awaiting_ack(&error)));
    let committed = Footprint::read(f.storage.as_ref()).await;
    assert_settlement(&before, &committed, &record);
    let notices = expected_notices();
    let notice_count = notices.len();
    let expected_trace: Vec<_> = std::iter::once(Observation::CommitReturned)
        .chain(notices.into_iter().map(Observation::Notice))
        .chain(std::iter::once(Observation::AckEntered))
        .collect();
    assert_eq!(
        *trace.lock().unwrap(),
        expected_trace,
        "repaired commit must return before cascade notices and acknowledgement"
    );
    {
        let observed = ack.seen.lock().unwrap();
        assert_eq!(observed.len(), 1);
        assert_eq!(observed[0], committed);
    }
    assert_eq!(
        writer.take_trace(),
        [vec![
            Action::Finish,
            Action::Gap,
            Action::Dependent(MIDDLE),
            Action::Dependent(SECOND),
            Action::Dependent(LEAF),
            Action::RunEvidence,
        ]]
    );
    claim_gates(&runtime, Gate::AckUnavailable).await;
    assert_eq!(runtime.finish.report().await.held_acknowledgements, 1);
    assert_eq!(tokio::fs::read(&spool_path).await.unwrap(), protected_bytes);
    assert!(
        writer.take_trace().is_empty(),
        "ack-only retry resubmitted the finish"
    );
    assert!(
        real_spool
            .select_exact(record.clone())
            .await
            .unwrap()
            .is_some()
    );
    // The dispatch worker reports the injected spool error at shutdown.
    let shutdown = runtime.shutdown().await;
    assert_eq!(shutdown.failed, 1);
    assert_eq!(shutdown.finish.held_acknowledgements, 1);
    drop(runtime);

    // A streaming reader can miss every cascade notice while the synchronous
    // observer and durable rows still agree that settlement happened once.
    for _ in 0..crate::events::EVENT_CHANNEL_CAPACITY {
        deps.events.emit(OrchestratorEvent::AgentOutput {
            agent_id: "agt_unrelated".into(),
            run_id: "run_noise".into(),
            data: "synthetic output".into(),
        });
    }
    assert!(subscriber.try_drain().iter().all(
        |event| matches!(event.as_ref(), OrchestratorEvent::AgentOutput { run_id, .. } if run_id == "run_noise")
    ));
    assert_eq!(subscriber.skipped(), notice_count as u64);
    {
        let mut trace = trace.lock().unwrap();
        assert!(
            trace
                .split_off(expected_trace.len())
                .iter()
                .all(|observation| *observation == Observation::AckEntered)
        );
        trace.clear();
    }

    // Lose the in-memory ack ticket. Only the checked spool and durable rows
    // are available to the new owner, so this pass must prove no effect.
    ack.refuse.store(false, Ordering::SeqCst);
    let runtime = Runtime::new(deps, spool, record.lineage.clone()).unwrap();
    let report = runtime.recover_startup().await.unwrap().finish;
    assert!(report.claims_allowed());
    assert_eq!(
        (report.removed, report.pending, report.held_acknowledgements),
        (1, 0, 0)
    );
    assert_eq!(writer.take_trace(), [vec![Action::Finish]]);
    claim_gates(&runtime, Gate::Open).await;
    assert!(writer.take_trace().is_empty());
    assert_eq!(Footprint::read(f.storage.as_ref()).await, committed);
    assert_eq!(*trace.lock().unwrap(), [Observation::AckEntered]);
    assert!(real_spool.select_exact(record).await.unwrap().is_none());
    assert_eq!(runtime.shutdown().await.failed, 0);
    drop((runtime, ack, real_spool, writer));
    if let Some(sql) = &f.sqlite {
        sql.close().await.unwrap();
    }
    let reopened = reopen_fixture(kind, f).unwrap();
    assert_eq!(Footprint::read(reopened.storage.as_ref()).await, committed);
    if let Some(sql) = &reopened.sqlite {
        sql.close().await.unwrap();
    }
}
