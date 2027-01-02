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

#[cfg(test)]
mod tests {
    use std::collections::BTreeMap;
    use std::io;
    use std::path::Path;
    use std::time::Duration;

    use orch_core::store::{Caller, Principal, fake::FakeStorage};
    use orch_core::test_support::clock::FixedClock;
    use tokio::sync::{Notify, mpsc};
    use tokio::time::{advance, pause, resume, timeout};
    use tokio_util::sync::CancellationToken;

    use super::*;
    use crate::attention::inputs::DiskProbe;
    use crate::disk_floor::FilesystemSpace;
    use crate::maintenance::dispatch::SavedDispatch;
    use crate::maintenance::driver::Driver;
    use crate::scheduler::metrics::MonotonicClock;

    const START: i64 = 1_800_000_000_000;
    const JOB: Job = Job::EvaluateAttention;
    const GRACE: Duration = Duration::from_secs(5);
    const DATA: &str = "synthetic-data";
    const WORKSPACES: &str = "synthetic-workspaces";

    struct DriverClock<'a> {
        utc: &'a FixedClock,
        read: Notify,
    }

    impl Clock for DriverClock<'_> {
        fn now_ms(&self) -> i64 {
            self.read.notify_one();
            self.utc.now_ms()
        }

        fn now_iso(&self) -> String {
            self.utc.now_iso()
        }
    }

    struct FixtureMonotonic(Arc<FixedClock>);

    impl MonotonicClock for FixtureMonotonic {
        fn now(&self) -> Duration {
            Duration::from_millis(self.0.now_ms().abs_diff(START))
        }
    }

    struct CountedProbe {
        clock: Arc<FixedClock>,
        samples: mpsc::UnboundedSender<(&'static str, i64)>,
    }

    #[async_trait]
    impl DiskProbe for CountedProbe {
        async fn space(&self, path: &Path) -> io::Result<FilesystemSpace> {
            let subject = if path == Path::new(DATA) {
                DATA
            } else {
                assert_eq!(path, Path::new(WORKSPACES));
                WORKSPACES
            };
            self.samples
                .send((subject, self.clock.now_ms()))
                .expect("the test is reading samples");
            Ok(FilesystemSpace {
                available_bytes: 20 << 30,
                total_bytes: 40 << 30,
            })
        }
    }

    #[derive(Default)]
    struct Deadlines {
        saved: Notify,
        times: std::sync::Mutex<Vec<i64>>,
    }

    #[async_trait]
    impl Jobs for Deadlines {
        async fn run(&self, job: Job) -> Result<Ran, JobError> {
            panic!("unexpected delegated job {job:?}");
        }

        async fn look(&self) -> Result<WalSample, JobError> {
            Ok(WalSample::NotWired)
        }

        async fn checkpoint(&self, _: CheckpointTrigger) -> Result<i64, JobError> {
            panic!("checkpoint is not scheduled");
        }

        async fn save_due(&self, job: Job, due_at: i64) -> store::Result<()> {
            assert_eq!(job, JOB);
            self.times.lock().expect("deadline log").push(due_at);
            self.saved.notify_one();
            Ok(())
        }
    }

    struct DispatchOff;

    #[async_trait]
    impl SavedDispatch for DispatchOff {
        async fn load(&self) -> store::Result<Option<bool>> {
            Ok(Some(false))
        }

        async fn save(&self, _: bool) -> store::Result<()> {
            panic!("evaluation only reads dispatch");
        }
    }

    #[tokio::test(start_paused = true)]
    async fn maintenance_samples_both_filesystems_at_each_thirty_second_boundary() {
        let clock = Arc::new(FixedClock::at(START));
        let storage = Arc::new(FakeStorage::default());
        let caller = Caller {
            project: "synthetic-project".into(),
            principal: Principal::Owner {
                identity: "synthetic-owner".into(),
            },
        };
        let (samples, mut observed) = mpsc::unbounded_channel();
        let probe = Arc::new(CountedProbe {
            clock: clock.clone(),
            samples,
        });
        let evaluation = AttentionEvaluation::new(AttentionSubjects {
            evaluator: Arc::new(Evaluator::new(storage.clone(), caller.principal.clone())),
            project: caller.project.clone(),
            clock: clock.clone(),
            data: DiskInput::new(probe.clone(), DATA),
            workspaces: DiskInput::new(probe, WORKSPACES),
            waiting: Mutex::new(WaitingInput::new(
                storage,
                Arc::new(DispatchOff),
                caller,
                None,
                clock.clone(),
                Arc::new(FixtureMonotonic(clock.clone())),
            )),
        });
        let deadlines = Deadlines::default();
        let jobs = WithAttentionEvaluation {
            jobs: &deadlines,
            evaluation: &evaluation,
        };
        let stop = CancellationToken::new();
        let driver = Driver::new(BTreeMap::from([(JOB, START)]));
        let driver_clock = DriverClock {
            utc: &clock,
            read: Notify::new(),
        };
        let mut running = std::pin::pin!(driver.run(&jobs, &driver_clock, stop.clone(), GRACE));

        let mut elapsed = 0;
        for (offset, due) in [
            (0, true),
            (29_999, false),
            (30_000, true),
            (31_001, false),
            (59_999, false),
            (60_000, true),
            (61_001, false),
        ] {
            let now = START + offset;
            clock.set_ms(now);
            advance(Duration::from_millis(
                u64::try_from(offset - elapsed).expect("offsets increase"),
            ))
            .await;
            elapsed = offset;

            if due {
                // Give the blocking evaluation a real timeout budget while UTC
                // stays pinned for its samples and next deadline.
                resume();
                let saved = timeout(GRACE, deadlines.saved.notified());
                tokio::select! {
                    _ = &mut running => panic!("driver stopped at {offset} ms"),
                    result = saved => result.unwrap_or_else(|_| panic!("no due save at {offset} ms")),
                }
                pause();
            } else {
                // Clear the previous cut's read. A pending driver alone does
                // not show it woke and checked the new UTC.
                let _ = futures::poll!(std::pin::pin!(driver_clock.read.notified()));
                let read = timeout(GRACE, driver_clock.read.notified());
                tokio::select! {
                    biased;
                    _ = &mut running => panic!("driver stopped at {offset} ms"),
                    result = read => assert!(result.is_ok(), "driver did not wake at {offset} ms"),
                }
                // A premature pass could still be waiting for its blocking task.
                assert!(
                    evaluation.flight.try_lock().is_ok(),
                    "evaluation started early at {offset} ms"
                );
            }

            let mut actual = Vec::new();
            while let Ok(sample) = observed.try_recv() {
                actual.push(sample);
            }
            actual.sort();
            let expected = if due {
                &[(DATA, now), (WORKSPACES, now)][..]
            } else {
                &[]
            };
            assert_eq!(actual, expected, "filesystem samples at {offset} ms");
        }

        stop.cancel();
        let stopped = running.await;
        assert!(stopped.interrupted.is_empty());
        assert_eq!(stopped.due[&JOB], START + 90_000);
        assert_eq!(
            *deadlines.times.lock().expect("deadline log"),
            [START + 30_000, START + 60_000, START + 90_000]
        );
        evaluation.retire().await;
    }
}
