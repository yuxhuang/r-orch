//! The daemon's one submitter for the lease expiry job (spec, "Lease expiry
//! contract"). Every step is one claims-lane `write_daemon_owned` unit, so the
//! executor settles an unknown COMMIT before any lane moves again. This owner
//! keeps the job's place: which submission is next, which due the pass carries
//! and whether it may submit at all. Inactive until the daemon registers it.

use std::sync::{Arc, Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use orch_core::store::expiry::{ExpiryJob, ExpiryStepKind};
use orch_core::store::{
    self, Caller, CommitEvidence, ReadSnapshot, Storage, StoreError, UnitOfWork, WriteWork,
};

use crate::sqlite::SqliteStorage;
use crate::sqlite::expiry::PERIOD_MS;

/// Why a submission did not commit.
#[derive(Debug, thiserror::Error)]
pub enum ExpirySubmitError {
    /// Nothing of the unit committed. The submission number and the due are
    /// unchanged: classify the same member again and submit new work.
    #[error("expiry step did not commit: {0}")]
    NotCommitted(#[source] StoreError),
    /// The outcome is unknown to this owner, or the writer takes no more work.
    /// Nothing more is submitted; a restart reads the committed job.
    #[error("expiry writer stopped")]
    Stopped,
}

/// The single expiry owner of one project.
pub struct ExpiryWriter {
    storage: SqliteStorage,
    caller: Caller,
    /// The next step's number in the current lineage.
    submission: u64,
    /// The committed due, the original due of the pass in progress.
    due: Option<i64>,
    /// Set across every submission and cleared only by a known outcome, so a
    /// dropped wait or a resumed callback panic also stops this owner.
    stopped: bool,
}

impl ExpiryWriter {
    /// Take up the job from one committed snapshot, after storage and finish
    /// recovery. An absent row, or one of another lineage, gives no due and
    /// submission 1.
    pub async fn open(storage: SqliteStorage, caller: Caller) -> store::Result<Self> {
        let (lineage, job) = storage.expiry_head(caller.clone()).await?;
        let job = job.filter(|job| job.lineage == lineage);
        Ok(Self {
            submission: job.as_ref().map_or(1, |job| job.submission + 1),
            due: job.and_then(|job| job.due_at),
            storage,
            caller,
            stopped: false,
        })
    }

    /// When the pass is due, in UTC milliseconds. `None` is due at once.
    pub fn due_at(&self) -> Option<i64> {
        self.due
    }

    /// Submit one roster member. `work` runs once, inside the serialized writer,
    /// with the UTC milliseconds sampled there: it reads the member again, makes
    /// only the authorized effects and names the row step. `Ok(None)` is a
    /// deferral or a no-op: the unit is rolled back, so it writes nothing and
    /// uses no submission number. Answers whether a step committed.
    pub async fn row<F>(&mut self, work: F) -> Result<bool, ExpirySubmitError>
    where
        F: FnOnce(&mut dyn UnitOfWork, i64) -> store::Result<Option<ExpiryStepKind>>
            + Send
            + 'static,
    {
        self.submit(move |unit, at| Ok(work(unit, at)?.map(|step| (step, None))))
            .await
    }

    /// Complete a pass whose whole roster is resolved, an empty roster included.
    /// The next due is `max(due, at) + 10 s`, or `at + 10 s` for a first pass.
    /// An overflow leaves the completion unrecorded and the due unchanged.
    pub async fn complete(&mut self) -> Result<(), ExpirySubmitError> {
        self.complete_checked(|_| Ok(())).await
    }

    /// Complete with the caller's generation check in the same writer unit.
    pub async fn complete_checked<F>(&mut self, check: F) -> Result<(), ExpirySubmitError>
    where
        F: FnOnce(&mut dyn UnitOfWork) -> store::Result<()> + Send + 'static,
    {
        let due = self.due;
        self.submit(move |unit, at| {
            check(unit)?;
            let next = due
                .map_or(at, |due| due.max(at))
                .checked_add(PERIOD_MS)
                .ok_or(StoreError::CounterExhausted)?;
            Ok(Some((ExpiryStepKind::Complete, Some(next))))
        })
        .await
        .map(|_| ())
    }

    async fn submit<F>(&mut self, decide: F) -> Result<bool, ExpirySubmitError>
    where
        F: FnOnce(&mut dyn UnitOfWork, i64) -> store::Result<Option<(ExpiryStepKind, Option<i64>)>>
            + Send
            + 'static,
    {
        if self.stopped {
            return Err(ExpirySubmitError::Stopped);
        }
        let evidence = Arc::new(ExpiryEvidence::default());
        let staged = evidence.clone();
        let (submission, due) = (self.submission, self.due);
        let clock = self.storage.clock();
        let work: WriteWork = Box::new(move |unit| {
            let predecessor = unit.get_expiry_job()?;
            let at = clock.now_ms();
            let Some((step, next_due)) = decide(&mut *unit, at)? else {
                *staged.staged() = Staged::Declined;
                // Any error rolls the unit back; this one never leaves `submit`.
                return Err(StoreError::Unrepresentable);
            };
            unit.record_expiry_step(submission, due, &step, next_due, at)?;
            let job = unit.get_expiry_job()?.ok_or(StoreError::StaleExpiryStep)?;
            *staged.staged() = Staged::Step(Box::new(Step { predecessor, job }));
            Ok(())
        });

        self.stopped = true;
        let result = self
            .storage
            .write_daemon_owned(
                self.caller.clone(),
                store::Lane::Claims,
                work,
                evidence.clone(),
            )
            .await;
        match (result, &*evidence.staged()) {
            (Ok(()), Staged::Step(step)) => {
                self.submission += 1;
                self.due = step.job.due_at;
                self.stopped = false;
                Ok(true)
            }
            // A commit without a staged step cannot happen; stay stopped.
            (Ok(()), _) => Err(ExpirySubmitError::Stopped),
            (Err(error), staged) => {
                // A live writer answers an error only for a known noncommit.
                self.stopped = !self.storage.admits_writes();
                if self.stopped {
                    Err(ExpirySubmitError::Stopped)
                } else if matches!(staged, Staged::Declined) {
                    Ok(false)
                } else {
                    Err(ExpirySubmitError::NotCommitted(error))
                }
            }
        }
    }
}

/// What one unit saw and staged inside its own transaction.
#[derive(Default)]
enum Staged {
    #[default]
    Nothing,
    Declined,
    Step(Box<Step>),
}

struct Step {
    /// The physical row the unit replaced.
    predecessor: Option<ExpiryJob>,
    /// The row the unit wrote: lineage, number, dues, identity and time.
    job: ExpiryJob,
}

/// Exact read-back evidence for one expiry unit.
#[derive(Default)]
struct ExpiryEvidence(Mutex<Staged>);

impl ExpiryEvidence {
    fn staged(&self) -> MutexGuard<'_, Staged> {
        self.0.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

#[async_trait]
impl CommitEvidence for ExpiryEvidence {
    /// The staged row proves the commit and the exact predecessor proves the
    /// noncommit. Anything else leaves the outcome undecided.
    async fn committed(&self, snapshot: &dyn ReadSnapshot) -> store::Result<bool> {
        let found = snapshot.read_expiry_job().await?;
        match &*self.staged() {
            Staged::Step(step) if found.as_ref() == Some(&step.job) => Ok(true),
            Staged::Step(step) if found == step.predecessor => Ok(false),
            _ => Err(StoreError::Backend(orch_core::Error::other(
                "expiry evidence conflicts with the submitted step",
            ))),
        }
    }
}

#[cfg(test)]
mod tests;
