//! Custody of a joined interactive write until its SQLite receipt settles.

use std::{
    sync::{
        Arc,
        atomic::{AtomicBool, Ordering},
    },
    time::{Duration, Instant},
};

use orch_core::store::Lane;

use tokio::sync::{Mutex, oneshot};
use tokio::task::JoinSet;

use super::{
    AttachedWork, Caller, Error, Inactive, NativeReadError, PublishedAttachments, RetainedWrite,
    StoreError, WriteAttempt, WriteWork,
};

#[derive(Default)]
pub(super) struct Writes(Mutex<JoinSet<()>>, #[cfg(test)] probe::Slot);

impl Writes {
    pub(super) async fn drain(&self) {
        // Leave the set in the owner if the shutdown waiter goes away.
        let mut jobs = self.0.lock().await;
        #[cfg(test)]
        let outstanding = jobs.len();
        let wait = async { while jobs.join_next().await.is_some() {} };
        #[cfg(test)]
        let wait = self.1.report_wait(wait, outstanding);
        wait.await;
    }
}

impl Inactive {
    pub(super) async fn write(
        &self,
        caller: Caller,
        work: WriteWork,
    ) -> Result<WriteAttempt, NativeReadError> {
        self.write_job(caller, |mut write| async move { write.attempt(work).await })
            .await
    }

    pub(super) async fn write_attached(
        &self,
        caller: Caller,
        files: PublishedAttachments,
        work: AttachedWork,
    ) -> Result<WriteAttempt, NativeReadError> {
        self.write_job(caller, |mut write| async move {
            write.attempt_attached(files, work).await
        })
        .await
    }

    pub(super) async fn write_job<F>(
        &self,
        caller: Caller,
        run: impl FnOnce(RetainedWrite) -> F + Send + 'static,
    ) -> Result<WriteAttempt, NativeReadError>
    where
        F: Future<Output = orch_core::store::Result<WriteAttempt>> + Send + 'static,
    {
        if caller.project != self.caller.project {
            return Err(NativeReadError::NotPermitted);
        }
        // Refuse without waiting for a drain already holding the job set.
        if self.work.is_sealed() {
            return Err(NativeReadError::Stopping);
        }
        let (reply, receipt) = oneshot::channel();
        {
            let mut jobs = self.writes.0.lock().await;
            // Stop seals before taking this lock. If admission wins the seal
            // check, the drain cannot take the set until the job is registered.
            if self.work.is_sealed() {
                return Err(NativeReadError::Stopping);
            }
            while jobs.try_join_next().is_some() {}
            let storage = self.storage.clone();
            let deadline = Instant::now() + Duration::from_millis(200);
            jobs.spawn(async move {
                let write = storage.retained_write(caller, Lane::Entities, Some(deadline));
                let result = run(write).await;
                let _ = reply.send(result);
            });
        }
        Ok(receipt
            .await
            .map_err(|_| StoreError::Backend(Error::other("native write receipt lost")))??)
    }

    pub(super) async fn stop_agent(
        &self,
        caller: Caller,
        agent: String,
        work: WriteWork,
    ) -> Result<WriteAttempt, NativeReadError> {
        if caller.project != self.caller.project
            || !matches!(caller.principal, orch_core::store::Principal::Owner { .. })
            || agent.contains('@')
        {
            return Err(NativeReadError::NotPermitted);
        }
        if self.work.is_sealed() {
            return Err(NativeReadError::Stopping);
        }
        let (reply, receipt) = oneshot::channel();
        {
            let mut jobs = self.writes.0.lock().await;
            if self.work.is_sealed() {
                return Err(NativeReadError::Stopping);
            }
            while jobs.try_join_next().is_some() {}
            let storage = self.storage.clone();
            let lifecycle = self.lifecycle.clone();
            jobs.spawn(async move {
                let result = lifecycle.stop_agent(storage, caller, agent, work).await;
                let _ = reply.send(result);
            });
        }
        receipt
            .await
            .map_err(|_| StoreError::Backend(Error::other("agent stop receipt lost")))?
    }

    pub(super) async fn expire_context(
        &self,
        caller: Caller,
        now: String,
    ) -> Result<(usize, Option<NativeReadError>), NativeReadError> {
        if caller.project != self.caller.project {
            return Err(NativeReadError::NotPermitted);
        }
        if self.work.is_sealed() {
            return Err(NativeReadError::Stopping);
        }
        let (reply, receipt) = oneshot::channel();
        let submitted = Arc::new(AtomicBool::new(false));
        {
            let mut jobs = self.writes.0.lock().await;
            if self.work.is_sealed() {
                return Err(NativeReadError::Stopping);
            }
            while jobs.try_join_next().is_some() {}
            let storage = self.storage.clone();
            #[cfg(test)]
            let storage = self.writes.1.hold(storage);
            let work = self.work.clone();
            let submitted = submitted.clone();
            jobs.spawn(async move {
                let result = crate::maintenance::context_expiry::sweep(
                    storage.as_ref(),
                    caller,
                    &now,
                    || work.is_sealed(),
                    &submitted,
                )
                .await;
                #[cfg(test)]
                storage.report_settled(&result);
                let _ = reply.send(result);
            });
        }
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
