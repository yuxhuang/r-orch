//! Protected recovery across independent finish holds and a cold restart, on the
//! File and SQLite stores: shared runs, controls and cold reads.

use super::*;
use crate::container::finish_spool::port::{
    FinishTraversal, SelectedFinish, Selection, SpoolError, StoredFinish, TraversalStep,
};
use orch_core::{
    RunUsage,
    store::{
        finish::{ProjectTotals, RunResult},
        retries::Retry,
    },
};
use std::{
    collections::{BTreeMap, BTreeSet},
    path::{Path, PathBuf},
    sync::Mutex as StdMutex,
};

#[cfg(target_os = "linux")]
mod cuts;
mod holds;
mod writer;
use writer::{FaultWriter, Faults};

/// One claimed run and, where its failure cascades, the task that waits on it.
#[derive(Clone, Copy)]
struct Ids {
    run: &'static str,
    task: &'static str,
    agent: &'static str,
    dependent: Option<&'static str>,
}

/// A Todo task and a due retry, each with its idle agent: eligible work that
/// only a claim gate can hold back.
const ORDINARY: (&str, &str) = ("tsk_ordinary", "agt_ordinary");
const DUE: (&str, &str) = ("tsk_due", "agt_due");

/// The adapter's failure, cascading for good: no retry is left.
fn shape(record: &mut FinishRecord, error: &str) {
    record.policy.max_attempts = record.policy.attempt;
    record.policy.retry = None;
    record.outcome.error = Some(error.into());
}

async fn seed_run(storage: &dyn Storage, ids: Ids, error: &str) -> FinishRecord {
    let mut record = disposal_record_for(storage, "p", ids.run, ids.task, ids.agent).await;
    shape(&mut record, error);
    if let Some(dependent) = ids.dependent {
        storage
            .transaction(caller(), Lane::Entities, move |unit| {
                let mut task = orch_core::test_support::make_task();
                task.id = dependent.into();
                task.depends_on = vec![ids.task.into()];
                unit.create(Entity::Task(Box::new(task))).map(|_| ())
            })
            .await
            .unwrap();
    }
    record
}

async fn seed_candidates(storage: &dyn Storage) {
    storage
        .transaction(caller(), Lane::Entities, |unit| {
            for ((task_id, agent_id), status, attempts) in [
                (ORDINARY, TaskStatus::Todo, 0),
                (DUE, TaskStatus::Retrying, 1),
            ] {
                let mut task = orch_core::test_support::make_task();
                task.id = task_id.into();
                task.status = status;
                task.attempts = attempts;
                unit.create(Entity::Task(Box::new(task)))?;
                let mut agent = orch_core::test_support::make_agent();
                agent.id = agent_id.into();
                unit.create(Entity::Agent(Box::new(agent)))?;
            }
            unit.put_retry(&Retry {
                task: DUE.0.into(),
                attempt: 2,
                due_at: 0,
                error: "synthetic due retry".into(),
            })
        })
        .await
        .unwrap();
}

/// Every row the run's finish would write.
#[derive(Debug, PartialEq)]
struct Owned {
    task: Record,
    dependent: Option<Record>,
    run: Record,
    agent: Record,
    lease: Option<Lease>,
    retry: Option<Retry>,
    result: Option<RunResult>,
    usage: Option<RunUsage>,
}

async fn owned(storage: &dyn Storage, ids: Ids) -> Owned {
    let view = storage.read(caller()).await.unwrap();
    let dependent = match ids.dependent {
        Some(id) => Some(view.get(EntityKind::Task, id).await.unwrap().unwrap()),
        None => None,
    };
    Owned {
        task: view.get(EntityKind::Task, ids.task).await.unwrap().unwrap(),
        dependent,
        run: view.get(EntityKind::Run, ids.run).await.unwrap().unwrap(),
        agent: view
            .get(EntityKind::Agent, ids.agent)
            .await
            .unwrap()
            .unwrap(),
        lease: view
            .read_leases()
            .await
            .unwrap()
            .into_iter()
            .find(|lease| lease.run == ids.run),
        retry: view.read_retry(ids.task).await.unwrap(),
        result: view.read_run_result(ids.run).await.unwrap(),
        usage: view.read_run_usage(ids.run).await.unwrap(),
    }
}

async fn totals(storage: &dyn Storage) -> ProjectTotals {
    let view = storage.read(caller()).await.unwrap();
    view.read_totals().await.unwrap()
}

/// One finish, applied once: the run and its tasks each moved one revision.
fn assert_settled_once(before: &Owned, after: &Owned, record: &FinishRecord) {
    assert_eq!(after.run.revision, before.run.revision.next().unwrap());
    assert!(matches!(
        &after.run.entity,
        Entity::Run(run) if run.status == RunStatus::Failed && run.error == record.outcome.error
    ));
    assert_eq!(after.task.revision, before.task.revision.next().unwrap());
    assert!(matches!(
        &after.task.entity,
        Entity::Task(task) if task.status == TaskStatus::Failed
    ));
    if let (Some(before), Some(after)) = (&before.dependent, &after.dependent) {
        assert_eq!(after.revision, before.revision.next().unwrap());
        assert!(matches!(
            &after.entity,
            Entity::Task(task) if task.status == TaskStatus::Failed
        ));
    }
    assert!(after.lease.is_none());
    assert_eq!(
        after.result.as_ref().map(|result| &result.summary),
        record.result.as_ref()
    );
    assert_eq!(after.usage.as_ref(), Some(&record.usage));
}

type AfterPublication = Box<dyn Fn(&str, bool) + Send + Sync>;

/// What the checked spool is told to do, and what it was asked to do.
#[derive(Default)]
struct SpoolControls {
    /// Runs whose acknowledgement is unavailable.
    held: StdMutex<BTreeSet<String>>,
    /// Whether each publication attempt succeeded, per run.
    published: StdMutex<BTreeMap<String, Vec<bool>>>,
    after_publication: StdMutex<Option<AfterPublication>>,
    /// The process exits on this run's acknowledgement.
    exit_on_ack: StdMutex<Option<String>>,
}

impl SpoolControls {
    fn attempts(&self, run: &str) -> Vec<bool> {
        self.published
            .lock()
            .unwrap()
            .get(run)
            .cloned()
            .unwrap_or_default()
    }
}

/// The real checked spool behind `SpoolControls`.
struct ControlledSpool {
    inner: Arc<dyn FinishSpool>,
    controls: Arc<SpoolControls>,
}

struct ControlledSelection {
    inner: Arc<dyn SelectedFinish>,
    controls: Arc<SpoolControls>,
}

#[async_trait::async_trait]
impl SelectedFinish for ControlledSelection {
    fn record(&self) -> &StoredFinish {
        self.inner.record()
    }

    async fn acknowledge(&self) -> spool_port::Result<()> {
        if let StoredFinish::V2(record) = self.inner.record() {
            if self.controls.exit_on_ack.lock().unwrap().as_deref() == Some(record.run.as_str()) {
                std::process::abort();
            }
            if self.controls.held.lock().unwrap().contains(&record.run) {
                return Err(SpoolError::Unavailable);
            }
        }
        self.inner.acknowledge().await
    }
}

impl ControlledSpool {
    fn new(inner: Arc<dyn FinishSpool>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            controls: Arc::default(),
        })
    }

    fn wrap(&self, inner: Arc<dyn SelectedFinish>) -> Arc<dyn SelectedFinish> {
        Arc::new(ControlledSelection {
            inner,
            controls: self.controls.clone(),
        })
    }
}

#[async_trait::async_trait]
impl FinishSpool for ControlledSpool {
    async fn persist(&self, record: FinishRecord) -> spool_port::Result<()> {
        let run = record.run.clone();
        let answer = self.inner.persist(record).await;
        self.controls
            .published
            .lock()
            .unwrap()
            .entry(run.clone())
            .or_default()
            .push(answer.is_ok());
        if let Some(hook) = self.controls.after_publication.lock().unwrap().as_ref() {
            hook(&run, answer.is_ok());
        }
        answer
    }

    async fn select(&self) -> spool_port::Result<Selection> {
        self.inner.select().await
    }

    async fn traverse(&self, cursor: &FinishTraversal) -> spool_port::Result<TraversalStep> {
        let mut step = self.inner.traverse(cursor).await?;
        step.entry = step
            .entry
            .map(|entry| entry.map(|selected| self.wrap(selected)));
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
            .map(|selected| self.wrap(selected)))
    }
}

/// The names published under `spool/finish`.
fn finish_names(spool_data: &Path) -> Vec<String> {
    let mut names: Vec<_> = std::fs::read_dir(spool_data.join("spool/finish"))
        .unwrap()
        .map(|entry| entry.unwrap().file_name().into_string().unwrap())
        .collect();
    names.sort();
    names
}

/// A real publication failure: a directory sits where the error text's object
/// belongs, so the checked publisher refuses it. Remove it to repair.
fn obstruct(spool_data: &Path, error: &str) -> PathBuf {
    let path = spool_data
        .join("spool/error-blobs/objects")
        .join(BlobHash::of(error.as_bytes()).to_string());
    std::fs::create_dir(&path).unwrap();
    path
}

/// Both admission paths refuse while an ordinary task and a due retry wait.
async fn assert_both_gates_closed(runtime: &Runtime, label: &str) {
    assert!(matches!(
        runtime.admit_claim().await.unwrap(),
        Err(Blocked::Recovery)
    ));
    for (task, agent) in [ORDINARY, DUE] {
        let answer = runtime
            .dispatch(Dispatch {
                task: task.into(),
                agent: agent.into(),
                key: format!("{label}-{task}"),
                explicit: false,
            })
            .await
            .unwrap()
            .wait()
            .await
            .unwrap();
        assert!(
            matches!(answer.as_ref(), Ok(Outcome::Blocked(Blocked::Recovery))),
            "{label}: {task} was not held"
        );
    }
}

/// Under the admission guard, both waiting claims commit: they were eligible.
async fn assert_eligible_claims_commit(runtime: &Runtime, storage: &dyn Storage) {
    use crate::orchestrator::claim_v2::{self, ClaimRequest, ClaimResult};

    for ((task_id, agent_id), due) in [(ORDINARY, false), (DUE, true)] {
        let _gate = runtime.admit_claim().await.unwrap().expect("admitted");
        let view = storage.read(caller()).await.unwrap();
        let request = ClaimRequest {
            task_id: task_id.into(),
            task_revision: view
                .get(EntityKind::Task, task_id)
                .await
                .unwrap()
                .unwrap()
                .revision,
            agent_id: agent_id.into(),
            agent_revision: view
                .get(EntityKind::Agent, agent_id)
                .await
                .unwrap()
                .unwrap()
                .revision,
            run_id: format!("claimed-{task_id}"),
            now_ms: 100,
        };
        drop(view);
        let claimed = if due {
            claim_v2::claim_due_retry(storage, caller(), request).await
        } else {
            claim_v2::claim(storage, caller(), request).await
        }
        .unwrap();
        assert!(
            matches!(claimed, ClaimResult::Reserved { .. }),
            "{claimed:?}"
        );
    }
}
