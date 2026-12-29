//! The walk over the pending `blob.delete` intents (R28). A walk samples
//! the highest pending intent ID and goes from the lowest ID up to it, a page
//! at a time. A decoded row that stays pending does not hold up later rows.
//! An unreadable row ends the pass. The cursor is in memory only, so the next
//! walk starts at the lowest ID again. It has no timer of its own.

use std::sync::Mutex;

use async_trait::async_trait;
use orch_core::clock::Clock;
use orch_core::store::{self, Caller};
use tokio_util::sync::CancellationToken;

use super::{
    driver::{CheckpointTrigger, JobError, Jobs, Ran, WalSample},
    handlers::SWEEP_RETRY_MS,
    timer::{Job, next_due_at},
};

/// What one page did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PendingPage {
    pub checking: bool,
    pub incomplete: bool,
    pub scanned: usize,
    pub settled: usize,
    /// Postponed by a deletion hold. The row stays pending.
    pub deferred: usize,
    /// Not performed. The row stays pending.
    pub refused: usize,
    /// No confirmed outcome. A later walk asks again.
    pub unconfirmed: usize,
    /// The cursor of the next page. `None`: nothing through the sample is left.
    pub next: Option<u64>,
}

/// The storage side of the walk.
#[async_trait]
pub trait PendingBlobPages: Send + Sync {
    /// The highest ID of the project's pending intents, of every kind.
    async fn highest_pending(&self, caller: Caller) -> store::Result<Option<u64>>;

    /// Perform the pending blob deletions among one bounded page of intents
    /// with IDs above `after` and not above `through`, on the maintenance lane.
    /// It waits for no deletion hold. Row decoding failure aborts the page
    /// with `InvalidIntent("unreadable_pending_intent")`, optionally followed
    /// by a space and the positive decimal row ID.
    async fn replay_page(
        &self,
        caller: Caller,
        after: u64,
        through: u64,
        now_ms: i64,
    ) -> store::Result<PendingPage>;
}

/// What one walk did.
#[derive(Debug, Default, Clone, Copy, PartialEq, Eq)]
pub struct PendingWalk {
    pub pages: usize,
    pub scanned: usize,
    pub settled: usize,
    pub deferred: usize,
    pub refused: usize,
    pub unconfirmed: usize,
    /// The walk was cut off before it reached the sample, by a stop or a failed
    /// read.
    pub incomplete: bool,
}

impl PendingWalk {
    fn needs_retry(&self) -> bool {
        self.incomplete || self.deferred != 0 || self.unconfirmed != 0
    }
}

#[cfg(test)]
#[derive(Debug, Clone, Copy)]
pub(crate) struct StartupWalk {
    pub report: PendingWalk,
    pub retry_at: Option<i64>,
}

/// Pending deletions share the sweep's ordinary slot and timer. A retry
/// never starts a second sweep or consumes the saved daily deadline.
pub(crate) struct WithPendingBlobs<'a> {
    jobs: &'a dyn Jobs,
    pages: &'a dyn PendingBlobPages,
    clock: &'a dyn Clock,
    caller: Caller,
    stop: &'a CancellationToken,
    stage: Mutex<Stage>,
    #[cfg(test)]
    startup: Option<&'a Mutex<Option<StartupWalk>>>,
}

#[derive(Clone, Copy)]
enum Stage {
    Startup { sweep_due: i64 },
    Sweep,
    AfterSweep { next_due_at: i64 },
    Save { next_due_at: i64 },
}

impl<'a> WithPendingBlobs<'a> {
    pub(crate) fn new(
        jobs: &'a dyn Jobs,
        pages: &'a dyn PendingBlobPages,
        clock: &'a dyn Clock,
        caller: Caller,
        stop: &'a CancellationToken,
        sweep_due: i64,
    ) -> Self {
        Self {
            jobs,
            pages,
            clock,
            caller,
            stop,
            stage: Mutex::new(Stage::Startup { sweep_due }),
            #[cfg(test)]
            startup: None,
        }
    }

    #[cfg(test)]
    pub(crate) fn observing_startup(mut self, startup: &'a Mutex<Option<StartupWalk>>) -> Self {
        self.startup = Some(startup);
        self
    }

    fn set_stage(&self, stage: Stage) {
        *self.stage.lock().expect("replace the pending blob stage") = stage;
    }

    async fn run_sweep(&self) -> Result<Ran, JobError> {
        let stage = *self.stage.lock().expect("read the pending blob stage");
        let next_due_at = match stage {
            Stage::Startup { sweep_due } => {
                let report =
                    at_startup(self.pages, self.clock, self.caller.clone(), self.stop).await;
                let ran = if report.needs_retry() {
                    self.retry()
                } else {
                    self.set_stage(Stage::Sweep);
                    Ok(Ran::Retry {
                        next_due_at: sweep_due,
                    })
                };
                #[cfg(test)]
                if let Some(startup) = self.startup {
                    let retry_at = match ran.as_ref() {
                        Ok(Ran::Retry { next_due_at }) if report.needs_retry() => {
                            Some(*next_due_at)
                        }
                        _ => None,
                    };
                    *startup.lock().expect("record the startup blob walk") =
                        Some(StartupWalk { report, retry_at });
                }
                return ran;
            }
            // A failed due save retries the save alone. If the deadline was
            // already in storage, the driver may have skipped writing it.
            Stage::Save { next_due_at } if self.clock.now_ms() < next_due_at => {
                return Ok(Ran::Completed { next_due_at });
            }
            Stage::Sweep | Stage::Save { .. } => {
                let ran = self.jobs.run(Job::SweepBlobs).await?;
                let Ran::Completed { next_due_at } = ran else {
                    return Ok(ran);
                };
                self.set_stage(Stage::AfterSweep { next_due_at });
                next_due_at
            }
            Stage::AfterSweep { next_due_at } => next_due_at,
        };
        let report = after_sweep(self.pages, self.clock, self.caller.clone(), self.stop).await;
        if report.needs_retry() {
            return self.retry();
        }
        self.set_stage(Stage::Save { next_due_at });
        Ok(Ran::Completed { next_due_at })
    }

    fn retry(&self) -> Result<Ran, JobError> {
        let next_due_at = next_due_at(self.clock.now_ms(), SWEEP_RETRY_MS)
            .ok_or("the next pending blob walk is past the largest timestamp")?;
        Ok(Ran::Retry { next_due_at })
    }
}

#[async_trait]
impl Jobs for WithPendingBlobs<'_> {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        if job == Job::SweepBlobs {
            self.run_sweep().await
        } else {
            self.jobs.run(job).await
        }
    }

    async fn look(&self) -> Result<WalSample, JobError> {
        self.jobs.look().await
    }

    async fn checkpoint(&self, trigger: CheckpointTrigger) -> Result<i64, JobError> {
        self.jobs.checkpoint(trigger).await
    }

    async fn save_due(&self, job: Job, due_at: i64) -> store::Result<()> {
        self.jobs.save_due(job, due_at).await?;
        if job == Job::SweepBlobs {
            self.set_stage(Stage::Sweep);
        }
        Ok(())
    }
}

/// The walk of a daemon's start. The start must not wait for it: the caller
/// runs it beside its other work.
pub async fn at_startup(
    pages: &dyn PendingBlobPages,
    clock: &dyn Clock,
    caller: Caller,
    stop: &CancellationToken,
) -> PendingWalk {
    walk("startup", pages, clock, caller, stop).await
}

/// The walk after a completed blob sweep, for the rows that the sweep added and
/// those left pending before. It is due when the sweep is.
pub async fn after_sweep(
    pages: &dyn PendingBlobPages,
    clock: &dyn Clock,
    caller: Caller,
    stop: &CancellationToken,
) -> PendingWalk {
    walk("after_sweep", pages, clock, caller, stop).await
}

async fn walk(
    entry: &'static str,
    pages: &dyn PendingBlobPages,
    clock: &dyn Clock,
    caller: Caller,
    stop: &CancellationToken,
) -> PendingWalk {
    let project = caller.project.clone();
    let mut done = PendingWalk::default();
    let failure = through_the_sample(&mut done, pages, clock, caller, stop)
        .await
        .err();
    done.incomplete |= failure.is_some();
    if done.incomplete || done.deferred + done.refused + done.unconfirmed != 0 {
        // Interpret only the row locator. Never log the port's diagnostic text.
        let (reason, intent_id) = match failure {
            Some(store::StoreError::InvalidIntent(reason)) => {
                let (code, id) = reason.split_once(' ').unwrap_or((&reason, ""));
                if code == "unreadable_pending_intent" {
                    let id = id.parse::<u64>().ok().filter(|&id| id > 0);
                    (Some("pending intent row could not be read"), id)
                } else {
                    (Some("pending intent storage read failed"), None)
                }
            }
            Some(_) => (Some("pending intent storage read failed"), None),
            None => (None, None),
        };
        tracing::warn!(
            %project,
            entry,
            error = reason.map(tracing::field::display),
            intent_id,
            pages = done.pages,
            scanned = done.scanned,
            settled = done.settled,
            deferred = done.deferred,
            refused = done.refused,
            unconfirmed = done.unconfirmed,
            incomplete = done.incomplete,
            "the walk left pending blob deletions unresolved or unexamined"
        );
    }
    done
}

/// Adds every page to `done`. A stop is asked before the sample and before each
/// page; the storage binding can stop a page before its next submission.
async fn through_the_sample(
    done: &mut PendingWalk,
    pages: &dyn PendingBlobPages,
    clock: &dyn Clock,
    caller: Caller,
    stop: &CancellationToken,
) -> store::Result<()> {
    if stop.is_cancelled() {
        done.incomplete = true;
        return Ok(());
    }
    let Some(through) = pages.highest_pending(caller.clone()).await? else {
        return Ok(());
    };
    let mut next = Some(0);
    while let Some(after) = next {
        if stop.is_cancelled() {
            done.incomplete = true;
            break;
        }
        let page = pages
            .replay_page(caller.clone(), after, through, clock.now_ms())
            .await?;
        if page.checking {
            tokio::select! {
                _ = stop.cancelled() => {}
                _ = tokio::time::sleep(std::time::Duration::from_secs(1)) => {}
            }
            continue;
        }
        if !page.incomplete || page.scanned != 0 {
            done.pages += 1;
        }
        done.scanned += page.scanned;
        done.settled += page.settled;
        done.deferred += page.deferred;
        done.refused += page.refused;
        done.unconfirmed += page.unconfirmed;
        if page.incomplete {
            done.incomplete = true;
            break;
        }
        next = page.next;
    }
    Ok(())
}
