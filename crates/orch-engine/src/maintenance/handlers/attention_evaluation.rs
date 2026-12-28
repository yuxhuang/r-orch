//! The `attention.evaluate` job over its built inputs: the disk floor of the
//! data directory and of the project's workspaces, and dispatch off with work
//! waiting. Inactive: nothing in the daemon builds one.

use std::num::NonZeroU64;
use std::sync::Arc;

use async_trait::async_trait;
use orch_core::clock::Clock;
use orch_core::store::{self, attention::DiskSubject};
use tokio::runtime::Handle;
use tokio::sync::Mutex;
use tokio::task::JoinSet;

use crate::attention::inputs::DiskInput;
use crate::attention::persist::Evaluator;
use crate::attention::waiting::WaitingInput;
use crate::maintenance::driver::{CheckpointTrigger, JobError, Jobs, Ran, WalSample};
use crate::maintenance::timer::{Job, next_due_at};

/// From a completed evaluation to the next (spec, "Maintenance jobs").
const PERIOD_MS: NonZeroU64 = NonZeroU64::new(30 * 1_000).expect("thirty seconds is not zero");

/// What one project's evaluation looks at, and what judges it. It lives as long
/// as the jobs do: a disk input keeps a probe that has not returned, and the
/// waiting input keeps how long each task has waited.
pub struct AttentionSubjects {
    pub evaluator: Arc<Evaluator>,
    pub project: String,
    pub clock: Arc<dyn Clock>,
    pub data: DiskInput,
    /// The workspaces of `project`.
    pub workspaces: DiskInput,
    pub waiting: Mutex<WaitingInput>,
}

impl AttentionSubjects {
    /// The three subjects are evaluated side by side and all of them to their
    /// end, so one that fails holds back no other.
    async fn evaluate(&self) -> store::Result<()> {
        let clock = self.clock.as_ref();
        let workspaces = DiskSubject::ProjectWorkspaces {
            project: self.project.clone(),
        };
        let (data, workspaces, dispatch) = futures::join!(
            self.evaluator
                .disk_floor(DiskSubject::DataDirectory, async || {
                    self.data.sample(clock, &DiskSubject::DataDirectory).await
                }),
            self.evaluator.disk_floor(workspaces.clone(), async || {
                self.workspaces.sample(clock, &workspaces).await
            }),
            self.evaluator.dispatch_off(&self.project, async || {
                self.waiting.lock().await.sample().await
            }),
        );
        data?;
        workspaces?;
        dispatch?;
        Ok(())
    }
}

/// Runs one evaluation at a time.
///
/// The evaluator's futures cannot be proven `Send`, which a job's future must
/// be, so a blocking thread of the runtime drives each evaluation.
pub struct AttentionEvaluation {
    subjects: Arc<AttentionSubjects>,
    /// The evaluation under way. A job that is dropped leaves it here.
    flight: Mutex<JoinSet<store::Result<()>>>,
}

impl AttentionEvaluation {
    pub fn new(subjects: AttentionSubjects) -> Self {
        Self {
            subjects: Arc::new(subjects),
            flight: Mutex::new(JoinSet::new()),
        }
    }

    async fn run(&self) -> Result<i64, JobError> {
        let mut flight = self.flight.lock().await;
        let subjects = self.subjects.clone();
        let runtime = Handle::current();
        flight.spawn_blocking(move || runtime.block_on(subjects.evaluate()));
        flight
            .join_next()
            .await
            .ok_or("the evaluation was lost")???;
        next_due_at(self.subjects.clock.now_ms(), PERIOD_MS)
            .ok_or_else(|| "the next pass is past the largest timestamp".into())
    }

    /// Retire the evaluator and the disk inputs, then wait for an evaluation
    /// that a dropped job left, which that retirement ends.
    pub async fn retire(&self) {
        let subjects = &self.subjects;
        futures::join!(
            subjects.evaluator.retire(),
            subjects.data.retire(),
            subjects.workspaces.retire()
        );
        let mut flight = self.flight.lock().await;
        while flight.join_next().await.is_some() {}
    }
}

/// `jobs` with the `attention.evaluate` step. Every other job and every
/// due-time save stay with `jobs`.
pub struct WithAttentionEvaluation<'a> {
    pub jobs: &'a dyn Jobs,
    pub evaluation: &'a AttentionEvaluation,
}

#[async_trait]
impl Jobs for WithAttentionEvaluation<'_> {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        if job != Job::EvaluateAttention {
            return self.jobs.run(job).await;
        }

        let next_due_at = self.evaluation.run().await?;
        Ok(Ran::Completed { next_due_at })
    }

    async fn look(&self) -> Result<WalSample, JobError> {
        self.jobs.look().await
    }

    async fn checkpoint(&self, trigger: CheckpointTrigger) -> Result<i64, JobError> {
        self.jobs.checkpoint(trigger).await
    }

    async fn save_due(&self, job: Job, due_at: i64) -> store::Result<()> {
        self.jobs.save_due(job, due_at).await
    }
}
