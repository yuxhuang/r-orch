use super::*;
use orch_core::store::{CommitEvidence, ReadSnapshot, WriteWork};
use std::sync::atomic::{AtomicUsize, Ordering};

/// Parks one daemon-owned write inside its unit of work, on the writer's own
/// thread: after the request's closure staged its rows, before the writer's
/// COMMIT, which is the last act the closure can delay. Reads are never parked,
/// as on both real stores, where only writers are serialized.
pub(crate) struct ParkWrite {
    inner: Arc<dyn Storage>,
    /// Failed tasks the parked unit itself saw, staged and uncommitted.
    staged: Arc<AtomicUsize>,
    park: std::sync::Mutex<
        Option<(
            tokio::sync::oneshot::Sender<()>,
            std::sync::mpsc::Receiver<()>,
        )>,
    >,
}

impl ParkWrite {
    pub(crate) fn new(inner: Arc<dyn Storage>) -> Arc<Self> {
        Arc::new(Self {
            inner,
            staged: Arc::new(AtomicUsize::new(0)),
            park: std::sync::Mutex::new(None),
        })
    }

    pub(crate) fn staged(&self) -> usize {
        self.staged.load(Ordering::SeqCst)
    }

    /// Parks the next daemon-owned write. The returned receiver fires when that
    /// write is on the writer with its rows staged; sending on, or dropping, the
    /// returned sender lets it go on to COMMIT.
    pub(crate) fn arm(
        &self,
    ) -> (
        tokio::sync::oneshot::Receiver<()>,
        std::sync::mpsc::Sender<()>,
    ) {
        let (entered, entry) = tokio::sync::oneshot::channel();
        let (release, held) = std::sync::mpsc::channel();
        let previous = self.park.lock().unwrap().replace((entered, held));
        assert!(previous.is_none(), "a write is already armed");
        (entry, release)
    }
}

#[async_trait::async_trait]
impl Storage for ParkWrite {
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
        let parked = self.park.lock().unwrap().take();
        let work: WriteWork = match parked {
            None => work,
            Some((entered, held)) => {
                let staged = self.staged.clone();
                Box::new(move |unit| {
                    work(unit)?;
                    let failed = orch_core::store::Filter::Tasks {
                        status: Some(TaskStatus::Failed),
                        goal: None,
                    };
                    let failed = unit.list(&failed, &Default::default())?.items.len();
                    staged.store(failed, Ordering::SeqCst);
                    let _ = entered.send(());
                    // A dropped sender (the test failed) releases the writer too.
                    let _ = held.recv();
                    Ok(())
                })
            }
        };
        self.inner
            .write_daemon_owned(caller, lane, work, evidence)
            .await
    }
}
