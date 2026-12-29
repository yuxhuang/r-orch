//! The `blobs.sweep` job (R60) over its two storage steps: the removal of
//! temporaries and the retirement of registrations, a page at a time.

use std::num::NonZeroU64;
use std::sync::{Mutex, MutexGuard, PoisonError};

use async_trait::async_trait;
use orch_core::clock::Clock;
use orch_core::store::{self, Caller};

use crate::maintenance::driver::{CheckpointTrigger, JobError, Jobs, Ran, WalSample};
use crate::maintenance::timer::{Job, next_due_at};

/// From a completed sweep to the next (spec, "Maintenance jobs").
const PERIOD_MS: NonZeroU64 = NonZeroU64::new(24 * 60 * 60 * 1_000).unwrap();
/// How soon a deferred step is asked for again when nothing else is left to do.
/// The spec names no number.
pub(crate) const DEFERRED_MS: NonZeroU64 = NonZeroU64::new(5 * 60 * 1_000).unwrap();

/// What one retirement page did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum Retirement {
    /// A naming walk is in progress.
    Checking,
    /// A deletion hold or incomplete observation left the cursor in place.
    Deferred,
    /// Restart the round on its ordinary retry interval.
    Restart,
    /// The page committed.
    Page {
        /// Registrations removed, each with its pending `blob.delete` intent.
        retired: usize,
        /// Where the next page starts. `None` ends the listing.
        next: Option<String>,
    },
}

/// What one removal of temporaries did.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Temporaries {
    /// A write is in progress or deletion is held: nothing was looked at.
    Deferred,
    /// This many expired temporaries are gone.
    Cleared(usize),
}

/// The storage side of the job. An implementation takes the daemon's deletion
/// exclusion in both calls, so that a running backup defers them.
#[async_trait]
pub trait BlobSweeper: Send + Sync {
    /// In one writer transaction, age a bounded page of the caller's
    /// registrations after the cursor `after`, and retire those unnamed for
    /// seven days at `now_ms`, each with its `blob.delete` intent. Nothing is
    /// unlinked here: the intents stay pending. A page is returned only when it
    /// is known to have committed.
    async fn retire_page(
        &self,
        caller: Caller,
        after: Option<String>,
        now_ms: i64,
    ) -> store::Result<Retirement>;

    /// Remove the temporaries that are more than 24 hours old at `now_ms`.
    async fn clear_temporaries(&self, now_ms: i64) -> store::Result<Temporaries>;
}

/// What the sweep in progress has done. It is not stored: after a restart the
/// sweep starts again at the head, over the age marks that its pages committed.
#[derive(Debug, Default, Clone)]
struct Progress {
    cleared: bool,
    listed: bool,
    after: Option<String>,
}

/// `jobs` with the `blobs.sweep` step. A pass asks for at most one removal of
/// temporaries and one page, and a sweep with pages left is due again at once.
/// The temporaries are those of the whole data directory; the pages are of the
/// caller's project.
pub struct WithSweep<'a> {
    jobs: &'a dyn Jobs,
    sweeper: &'a dyn BlobSweeper,
    clock: &'a dyn Clock,
    /// The daemon's owner of the project, which the pages are made as.
    caller: Caller,
    progress: Mutex<Progress>,
}

impl<'a> WithSweep<'a> {
    pub fn new(
        jobs: &'a dyn Jobs,
        sweeper: &'a dyn BlobSweeper,
        clock: &'a dyn Clock,
        caller: Caller,
    ) -> Self {
        Self {
            jobs,
            sweeper,
            clock,
            caller,
            progress: Mutex::default(),
        }
    }

    // Each replacement is whole, so it is valid whatever unwound.
    fn progress(&self) -> MutexGuard<'_, Progress> {
        self.progress.lock().unwrap_or_else(PoisonError::into_inner)
    }

    async fn sweep(&self) -> Result<Ran, JobError> {
        let mut progress = self.progress().clone();
        let now = self.clock.now_ms();
        let mut more = false;
        // Neither step waits for the other: a failure is returned at the end.
        let mut failed = None;
        if !progress.cleared {
            match self.sweeper.clear_temporaries(now).await {
                Ok(Temporaries::Cleared(cleared)) => {
                    tracing::debug!(cleared, "blobs.sweep");
                    progress.cleared = true;
                }
                Ok(Temporaries::Deferred) => {}
                Err(error) => failed = Some(error),
            }
        }
        if !progress.listed {
            let after = progress.after.clone();
            match self
                .sweeper
                .retire_page(self.caller.clone(), after, now)
                .await
            {
                Ok(Retirement::Page { retired, next }) => {
                    tracing::debug!(retired, "blobs.sweep");
                    more = next.is_some();
                    progress.listed = !more;
                    progress.after = next;
                }
                Ok(Retirement::Checking) => more = true,
                Ok(Retirement::Restart) => progress.after = None,
                Ok(Retirement::Deferred) => {}
                Err(error) => {
                    failed.get_or_insert(error);
                }
            }
        }
        let done = progress.cleared && progress.listed;
        *self.progress() = if done { Progress::default() } else { progress };
        if let Some(error) = failed {
            return Err(error.into());
        }

        let now = self.clock.now_ms();
        let wait = if done { PERIOD_MS } else { DEFERRED_MS };
        let next_due_at = if more {
            now
        } else {
            next_due_at(now, wait).ok_or("the next blob sweep is past the largest timestamp")?
        };
        Ok(if done {
            Ran::Completed { next_due_at }
        } else {
            Ran::Retry { next_due_at }
        })
    }
}

#[async_trait]
impl Jobs for WithSweep<'_> {
    async fn run(&self, job: Job) -> Result<Ran, JobError> {
        if job != Job::SweepBlobs {
            return self.jobs.run(job).await;
        }
        self.sweep().await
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

#[cfg(test)]
#[path = "tests/sweep.rs"]
mod tests;

#[cfg(test)]
mod naming_tests {
    use super::*;
    use orch_core::store::Principal;

    const NOW: i64 = 1_800_000_000_000;

    #[derive(Default)]
    struct Rig {
        cursors: Mutex<Vec<Option<String>>>,
        other_jobs: Mutex<Vec<Job>>,
    }

    impl Clock for Rig {
        fn now_ms(&self) -> i64 {
            NOW
        }

        fn now_iso(&self) -> String {
            orch_core::clock::iso_from_epoch_ms(NOW)
        }
    }

    #[async_trait]
    impl BlobSweeper for Rig {
        async fn retire_page(
            &self,
            _: Caller,
            after: Option<String>,
            _: i64,
        ) -> store::Result<Retirement> {
            let mut cursors = self.cursors.lock().expect("record the asked cursor");
            cursors.push(after);
            Ok(match cursors.len() {
                1 => Retirement::Page {
                    retired: 0,
                    next: Some("7.2".into()),
                },
                2 => Retirement::Checking,
                _ => Retirement::Page {
                    retired: 1,
                    next: None,
                },
            })
        }

        async fn clear_temporaries(&self, _: i64) -> store::Result<Temporaries> {
            Ok(Temporaries::Cleared(0))
        }
    }

    #[async_trait]
    impl Jobs for Rig {
        async fn run(&self, job: Job) -> Result<Ran, JobError> {
            self.other_jobs
                .lock()
                .expect("record another job")
                .push(job);
            Ok(Ran::NotWired)
        }

        async fn look(&self) -> Result<WalSample, JobError> {
            Ok(WalSample::NotWired)
        }

        async fn checkpoint(&self, _: CheckpointTrigger) -> Result<i64, JobError> {
            Ok(NOW)
        }

        async fn save_due(&self, _: Job, _: i64) -> store::Result<()> {
            Ok(())
        }
    }

    #[tokio::test]
    async fn a_running_check_is_asked_again_and_blocks_no_other_job() {
        let _project = tempfile::tempdir().expect("create an invented project folder");
        let rig = Rig::default();
        let caller = Caller {
            project: "synthetic-project".into(),
            principal: Principal::Owner {
                identity: "synthetic".into(),
            },
        };
        let sweep = WithSweep::new(&rig, &rig, &rig, caller);
        for _ in 0..2 {
            assert_eq!(
                sweep.run(Job::SweepBlobs).await.expect("ask for one step"),
                Ran::Retry { next_due_at: NOW }
            );
        }
        assert_eq!(
            sweep
                .run(Job::OptimizeDb)
                .await
                .expect("ask for the independent job"),
            Ran::NotWired
        );
        assert_eq!(
            sweep
                .run(Job::SweepBlobs)
                .await
                .expect("finish the same round"),
            Ran::Completed {
                next_due_at: NOW + PERIOD_MS.get() as i64
            }
        );
        let cursors = rig.cursors.lock().expect("read the asked cursors");
        assert_eq!(&*cursors, &[None, Some("7.2".into()), Some("7.2".into())]);
        assert_eq!(
            &*rig.other_jobs.lock().expect("read the other job calls"),
            &[Job::OptimizeDb]
        );
    }
}
