//! Custody of a joined interactive write until its SQLite receipt settles.

use std::{
    future::poll_fn,
    sync::{
        Arc, Mutex,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use orch_core::store::Lane;
use tokio::{sync::oneshot, task::JoinSet};

use super::{
    Caller, Error, Inactive, NativeReadError, RetainedWrite, SqliteStorage, StoreError,
    WriteAttempt, WriteWork,
};

pub(super) type Receipt<T> = oneshot::Receiver<Result<T, NativeReadError>>;
type Expired = (usize, Option<NativeReadError>);

#[derive(Default)]
pub(super) struct Writes(Mutex<JoinSet<()>>, #[cfg(test)] probe::Slot);

impl Writes {
    pub(super) fn start<T: Send + 'static>(
        &self,
        job: impl Future<Output = Result<T, NativeReadError>> + Send + 'static,
    ) -> Receipt<T> {
        let (reply, receipt) = oneshot::channel();
        let mut jobs = self.0.lock().expect("native write jobs");
        while jobs.try_join_next().is_some() {}
        jobs.spawn(async move {
            let _ = reply.send(job.await);
        });
        receipt
    }

    /// Test only: end every running job the way a runtime that goes away
    /// does, dropping each answer it still owed.
    #[cfg(test)]
    pub(super) fn abort_all(&self) {
        self.0.lock().expect("native write jobs").abort_all();
    }

    pub(super) async fn drain(&self) {
        // Leave the set in the owner if the shutdown waiter goes away.
        #[cfg(test)]
        let outstanding = self.0.lock().expect("native write jobs").len();
        let wait = async {
            while poll_fn(|cx| self.0.lock().expect("native write jobs").poll_join_next(cx))
                .await
                .is_some()
            {}
        };
        #[cfg(test)]
        let wait = self.1.report_wait(wait, outstanding);
        wait.await;
    }

    pub(super) fn write_job<F>(
        &self,
        storage: Arc<SqliteStorage>,
        caller: Caller,
        run: impl FnOnce(RetainedWrite) -> F + Send + 'static,
    ) -> Receipt<WriteAttempt>
    where
        F: Future<Output = orch_core::store::Result<WriteAttempt>> + Send + 'static,
    {
        let deadline = Instant::now() + Duration::from_millis(200);
        self.start(async move {
            let write = storage.retained_write(caller, Lane::Entities, Some(deadline));
            Ok(run(write).await?)
        })
    }
}

pub(super) async fn settle<T>(
    receipt: Result<Receipt<T>, NativeReadError>,
    lost: &'static str,
) -> Result<T, NativeReadError> {
    receipt?
        .await
        .map_err(|_| StoreError::Backend(Error::other(lost)))?
}

impl Inactive {
    pub(super) fn begin_stop_agent(
        &self,
        caller: Caller,
        agent: String,
        work: WriteWork,
    ) -> Receipt<WriteAttempt> {
        let storage = self.storage.clone();
        let lifecycle = self.lifecycle.clone();
        self.transitions
            .start(async move { lifecycle.stop_agent(storage, caller, agent, work).await })
    }

    pub(super) fn begin_expiry(
        &self,
        caller: Caller,
        now: String,
    ) -> (Receipt<Expired>, Arc<AtomicBool>) {
        let submitted = Arc::new(AtomicBool::new(false));
        let seen = submitted.clone();
        let storage = self.storage.clone();
        #[cfg(test)]
        let storage = self.writes.1.hold(storage);
        let work = self.work.clone();
        let receipt = self.writes.start(async move {
            let result = crate::maintenance::context_expiry::sweep(
                storage.as_ref(),
                caller,
                &now,
                || work.is_sealed(),
                &seen,
            )
            .await;
            #[cfg(test)]
            storage.report_settled(&result);
            result
        });
        (receipt, submitted)
    }
}

pub(super) async fn settle_expiry(
    receipt: Result<(Receipt<Expired>, Arc<AtomicBool>), NativeReadError>,
) -> Result<Expired, NativeReadError> {
    let (receipt, submitted) = receipt?;
    match receipt.await {
        Ok(result) => result,
        Err(_) => {
            let error = StoreError::Backend(Error::other("context expiry receipt lost")).into();
            if submitted.load(Ordering::Relaxed) {
                Ok((0, Some(error)))
            } else {
                Err(error)
            }
        }
    }
}

/// Test only: one owner's rendezvous with one expiry sweep and the stop that
/// follows it. Each owner holds its own, and it does nothing until a test sets
/// it.
#[cfg(test)]
pub(super) mod probe {
    use std::{
        future::{Future, poll_fn},
        pin::pin,
        sync::{Arc, Mutex, OnceLock},
        time::Duration,
    };

    use async_trait::async_trait;
    use orch_core::store::{CommitEvidence, Lane, ReadSnapshot, Result, Storage};
    use tokio::sync::{mpsc, oneshot};

    use super::super::SqliteStorage;
    use super::{Caller, NativeReadError, WriteWork, Writes};

    /// How long a held write waits for a test that never releases it.
    const HELD: Duration = Duration::from_secs(60);

    /// What the held sweep and the stop did, in the order they did it.
    #[derive(Debug, PartialEq, Eq)]
    pub(crate) enum SweepStep {
        /// The sweep passed its last seal check; storage has not seen its write.
        Held,
        /// A write drain found this many jobs and one is unfinished.
        Draining(usize),
        /// The sweep ended with this result.
        Settled(String),
        /// The stop is about to close storage.
        Closing,
    }

    struct Probe {
        steps: mpsc::UnboundedSender<SweepStep>,
        release: Mutex<Option<oneshot::Receiver<()>>>,
    }

    impl Probe {
        fn report(&self, step: SweepStep) {
            // A test that has ended no longer listens.
            let _ = self.steps.send(step);
        }
    }

    #[derive(Default)]
    pub(super) struct Slot(OnceLock<Arc<Probe>>);

    impl Slot {
        /// The sweep's storage, which holds its first write if a test asked.
        pub(super) fn hold(&self, storage: Arc<SqliteStorage>) -> Arc<HeldStorage> {
            Arc::new(HeldStorage {
                storage,
                probe: self.0.get().cloned(),
            })
        }

        /// Run a drain's own wait and report the first time it has to wait.
        pub(super) async fn report_wait(&self, wait: impl Future<Output = ()>, jobs: usize) {
            let mut wait = pin!(wait);
            let mut reported = false;
            poll_fn(|context| {
                let polled = wait.as_mut().poll(context);
                if polled.is_pending() && !reported {
                    reported = true;
                    if let Some(probe) = self.0.get() {
                        probe.report(SweepStep::Draining(jobs));
                    }
                }
                polled
            })
            .await;
        }
    }

    impl Writes {
        /// Hold this owner's next expiry write until the returned sender is
        /// used or dropped.
        pub(crate) fn hold_expiry_write(
            &self,
        ) -> (mpsc::UnboundedReceiver<SweepStep>, oneshot::Sender<()>) {
            let (steps, seen) = mpsc::unbounded_channel();
            let (release, released) = oneshot::channel();
            let probe = Arc::new(Probe {
                steps,
                release: Mutex::new(Some(released)),
            });
            assert!(self.1.0.set(probe).is_ok(), "one rendezvous for each owner");
            (seen, release)
        }

        pub(crate) fn report_closing(&self) {
            if let Some(probe) = self.1.0.get() {
                probe.report(SweepStep::Closing);
            }
        }
    }

    pub(super) struct HeldStorage {
        storage: Arc<SqliteStorage>,
        probe: Option<Arc<Probe>>,
    }

    impl HeldStorage {
        pub(super) fn report_settled(
            &self,
            result: &std::result::Result<(usize, Option<NativeReadError>), NativeReadError>,
        ) {
            if let Some(probe) = &self.probe {
                probe.report(SweepStep::Settled(format!("{result:?}")));
            }
        }
    }

    #[async_trait]
    impl Storage for HeldStorage {
        async fn read(&self, caller: Caller) -> Result<Box<dyn ReadSnapshot>> {
            self.storage.read(caller).await
        }

        async fn write(&self, caller: Caller, lane: Lane, work: WriteWork) -> Result<()> {
            if let Some(probe) = &self.probe {
                let release = probe.release.lock().expect("sweep release").take();
                if let Some(release) = release {
                    probe.report(SweepStep::Held);
                    // A dropped sender releases too, so a failed test parks nothing.
                    let _ = tokio::time::timeout(HELD, release).await;
                }
            }
            self.storage.write(caller, lane, work).await
        }

        async fn write_daemon_owned(
            &self,
            caller: Caller,
            lane: Lane,
            work: WriteWork,
            evidence: Arc<dyn CommitEvidence>,
        ) -> Result<()> {
            self.storage
                .write_daemon_owned(caller, lane, work, evidence)
                .await
        }
    }
}

/// A job that goes away owing an answer is a lost job, not a store response.
/// Every write caller and agent stop ends in `settle`; only expiry has its own.
#[cfg(test)]
mod lost_tests {
    use std::{
        sync::{
            Arc,
            atomic::{AtomicBool, Ordering},
        },
        time::Duration,
    };

    use tokio::{sync::oneshot, time::timeout};

    use super::{Receipt, settle, settle_expiry};
    use crate::container::assembly::NativeReadError;

    /// The receipt of a job whose sender was dropped before it answered.
    fn lost<T>() -> Receipt<T> {
        let (reply, receipt) = oneshot::channel();
        drop(reply);
        receipt
    }

    fn lost_store(error: &NativeReadError, text: &str) -> bool {
        matches!(error, NativeReadError::Store(_)) && error.to_string().contains(text)
    }

    const BOUND: Duration = Duration::from_secs(5);

    #[tokio::test]
    async fn a_settle_whose_job_is_lost_reports_the_given_text() {
        let lost = timeout(BOUND, settle::<u8>(Ok(lost()), "agent stop receipt lost"))
            .await
            .expect("settle answers once its sender is dropped");
        assert!(
            lost_store(
                lost.as_ref().expect_err("no answer survives the job"),
                "agent stop receipt lost"
            ),
            "{lost:?}"
        );
    }

    #[tokio::test]
    async fn a_lost_expiry_that_submitted_reports_its_lost_receipt() {
        let submitted = Arc::new(AtomicBool::new(true));
        let settled = timeout(BOUND, settle_expiry(Ok((lost(), Arc::clone(&submitted)))))
            .await
            .expect("settle_expiry answers once its sender is dropped");
        let (count, error) = settled.expect("a submitted sweep is not a refusal");
        assert_eq!(count, 0);
        assert!(
            lost_store(
                error.as_ref().expect("the lost receipt is reported"),
                "context expiry receipt lost"
            ),
            "{error:?}"
        );
        assert!(submitted.load(Ordering::Relaxed));
    }

    #[tokio::test]
    async fn a_lost_expiry_that_submitted_nothing_is_refused() {
        let settled = timeout(
            BOUND,
            settle_expiry(Ok((lost(), Arc::new(AtomicBool::new(false))))),
        )
        .await
        .expect("settle_expiry answers once its sender is dropped");
        let error = settled.expect_err("nothing was submitted");
        assert!(
            lost_store(&error, "context expiry receipt lost"),
            "{error:?}"
        );
    }
}
