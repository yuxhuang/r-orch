//! The inactive request handle of the joined runtime (S-1.1): everything a
//! daemon session may ask of the runtime, reached through a non-owning
//! reference, so that no session, observer or lazy future keeps the owner (and
//! with it storage and the data directory) alive.
//!
//! Each operation upgrades the weak owner under the request gate's handoff
//! permit, lets the runtime's own admission start the work, and drops every
//! strong share before it returns the reply future. Admitted work then belongs
//! to the runtime's drain ledger through settlement, whatever becomes of the
//! reply. A sealed, stopping or dropped owner answers
//! [`NativeReadError::Stopping`] before anything is handed out.

use std::future::Future;
use std::ops::ControlFlow;

use super::{
    ActiveClaim, Arc, AttachmentRead, Caller, CancelTask, NativeReadError, NativeRuntime,
    OwnedSemaphorePermit, Page, PageRequest, ReadSnapshot, Record, RequestOwner, SnapshotWork,
    TaskCancelled, WriteAttempt, WriteWork, write,
};

/// A non-owning handle onto one joined runtime. It holds the request gate and
/// a weak reference to the owner, never the owner.
pub struct JoinedRequestHandle {
    owner: RequestOwner,
}

/// What a reply future needs of a refused or started operation: nothing but
/// its own answer. Taking the started work here, not in the caller, keeps any
/// borrow of the runtime out of the returned future.
async fn detached<T, F>(started: Result<F, NativeReadError>) -> Result<T, NativeReadError>
where
    F: Future<Output = Result<T, NativeReadError>> + Send + 'static,
    T: Send + 'static,
{
    started?.await
}

impl JoinedRequestHandle {
    pub(super) fn new(owner: RequestOwner) -> Self {
        Self { owner }
    }

    /// Run `begin` on a runtime view that shares the upgraded owner, under the
    /// gate's handoff permit. The view and the owner are dropped before this
    /// returns, so `begin` may only start work and return what it owns.
    fn lend<T>(&self, begin: impl FnOnce(&NativeRuntime) -> T) -> Result<T, NativeReadError> {
        self.owner.admit_owner(|owner| {
            let view = NativeRuntime {
                inner: Arc::clone(owner),
                retained_drain: Default::default(),
            };
            begin(&view)
        })
    }

    pub fn read<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static,
    {
        detached(self.lend(|runtime| runtime.read(caller, work)))
    }

    /// [`Self::read`] for the bootstrap snapshot, answered only after its own
    /// reader has retired it. See [`NativeRuntime::read_retired`].
    pub fn read_retired<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static,
    {
        detached(self.lend(|runtime| runtime.read_retired(caller, work)))
    }

    pub fn read_active<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot, Vec<ActiveClaim>) -> SnapshotWork<'s, T>
            + Send
            + 'static,
    {
        detached(self.lend(|runtime| runtime.read_active(caller, work)))
    }

    pub fn read_team_page<T, P>(
        &self,
        caller: Caller,
        page: PageRequest,
        prepare: P,
    ) -> impl Future<Output = Result<(T, OwnedSemaphorePermit), NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        P: FnMut(&Page<Record>) -> ControlFlow<T, usize> + Send + 'static,
    {
        detached(self.lend(|runtime| runtime.read_team_page(caller, page, prepare)))
    }

    pub fn read_event_array(
        &self,
        caller: Caller,
        run: String,
        last: Option<u32>,
        max_bytes: usize,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, NativeReadError>> + Send + 'static {
        detached(self.lend(|runtime| runtime.read_event_array(caller, run, last, max_bytes)))
    }

    pub fn read_attachment(
        &self,
        caller: Caller,
        task: String,
        name: String,
    ) -> impl Future<
        Output = Result<(AttachmentRead, Option<OwnedSemaphorePermit>), NativeReadError>,
    > + Send
    + 'static {
        detached(self.lend(|runtime| runtime.read_attachment(caller, task, name)))
    }

    pub fn saved_dispatch(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<Option<bool>, NativeReadError>> + Send + 'static {
        detached(self.lend(|runtime| runtime.saved_dispatch(&caller)))
    }

    pub fn admit_health_read(&self, caller: &Caller) -> Result<(), NativeReadError> {
        self.lend(|runtime| runtime.admit_health_read(caller))?
    }

    pub fn health(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<serde_json::Value, NativeReadError>> + Send + 'static {
        let sample = self.lend(|runtime| runtime.health(&caller));
        async move { Ok(sample?.await?.report()) }
    }

    /// One write, owned by the runtime's write ledger from admission to its
    /// receipt. A receipt lost after admission is a store error, never a
    /// refusal: the caller cannot know whether the unit ran.
    pub fn write(
        &self,
        caller: Caller,
        work: WriteWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        let receipt = self
            .lend(|runtime| runtime.begin_write(caller, work))
            .and_then(|r| r);
        write::settle(receipt, "native write receipt lost")
    }

    pub fn stop_agent(
        &self,
        caller: Caller,
        agent: String,
        work: WriteWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        let receipt = self
            .lend(|runtime| runtime.begin_stop_agent(caller, agent, work))
            .and_then(|r| r);
        write::settle(receipt, "agent stop receipt lost")
    }

    pub fn cancel_task(
        &self,
        caller: Caller,
        request: CancelTask,
    ) -> impl Future<Output = Result<TaskCancelled, NativeReadError>> + Send + 'static {
        let written = Arc::default();
        let receipt = self
            .lend(|runtime| runtime.begin_cancel_task(caller, request, Arc::clone(&written)))
            .and_then(|r| r);
        async move {
            let settled = write::settle(receipt, "task cancel receipt lost").await;
            let recorded = written.lock().unwrap_or_else(|e| e.into_inner()).take();
            // The job that ran this cancellation is gone with its answer. Its
            // writer kept the unit, so what it recorded stands in for the
            // answer: a receipt, or its own refusal, or nothing submitted.
            match (settled, recorded) {
                (Err(NativeReadError::Store(error)), Some(recorded)) => match recorded {
                    Ok(outcome) => Ok(TaskCancelled::Failed { error, outcome }),
                    Err(refused) => Err(refused),
                },
                (settled, _) => settled,
            }
        }
    }

    /// Sweep expired context. An outer error precedes submission; an inner one
    /// means some changes may have committed.
    pub fn expire_context(
        &self,
        caller: Caller,
        now: String,
    ) -> impl Future<Output = Result<(usize, Option<NativeReadError>), NativeReadError>> + Send + 'static
    {
        let receipt = self
            .lend(|runtime| {
                runtime.admit_request(caller, |owner, caller| owner.begin_expiry(caller, now))
            })
            .and_then(|r| r);
        write::settle_expiry(receipt)
    }
}
