//! The local [`Runtime`] of the inactive joined router: each operation goes to
//! the engine's non-owning request handle. The adapter owns nothing but that
//! handle, so a session, a lazy future or an observer that holds it never keeps
//! the runtime, its storage or the data directory alive. A runtime that is
//! sealed, stopping or gone answers before anything is handed out.

use std::future::Future;
use std::ops::ControlFlow;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::AtomicU64;
use std::time::Instant;

use orch_core::clock::Clock;
use orch_core::store::wal::WalBacklog;
use orch_core::store::{Caller, Page, PageRequest, ReadSnapshot, Record, StoreError, WriteWork};
use orch_engine::container::{
    JoinedRequestHandle, LaunchError, LaunchKind, LaunchTicket, NativeEvents, OperationBoundary,
    Round, RoundResult,
};
use orch_engine::joined_controls::{Answer, Sample, SetRefusal, Setting};
use orch_engine::{CancelTask, NativeReadError, SnapshotWork, TaskCancelled};
use orch_infra::data_dir::staging::Staging;
use orch_infra::sqlite::{
    ActiveClaim, AttachedWork, AttachmentRead, DatabaseRecords, DeletionExclusion, EventPrunePass,
    PublishedAttachments, SqliteStorage, VerifiedStatus, VerifyOptions, VerifyStop, WriteAttempt,
};
use orch_proto::error::ErrorBody;
use serde_json::Value;
use tokio::sync::OwnedSemaphorePermit;

use super::super::db_query::reply::{Encoding, query_error};
use super::super::joined_reads::native_error;
use super::Runtime;
use super::host::{DispatchRequests, Front, HostFacts, JoinedHost};
use crate::hub::Hub;
use crate::session::JoinedSessions;

/// One operation's view of the engine, supplied by composition.
pub(in crate::ops::authorization) struct HandleRuntime {
    handle: Arc<JoinedRequestHandle>,
}

impl HandleRuntime {
    pub(in crate::ops::authorization) fn new(handle: Arc<JoinedRequestHandle>) -> Self {
        Self { handle }
    }
}

#[async_trait::async_trait]
impl DispatchRequests for JoinedRequestHandle {
    async fn set_dispatch(
        &self,
        caller: &Caller,
        setting: Setting,
    ) -> Result<Result<(Answer, Option<StoreError>), SetRefusal>, NativeReadError> {
        JoinedRequestHandle::set_dispatch(self, caller, setting).await
    }

    fn saved_dispatch(
        &self,
        caller: Caller,
    ) -> Pin<Box<dyn Future<Output = Result<Option<bool>, NativeReadError>> + Send>> {
        Box::pin(JoinedRequestHandle::saved_dispatch(self, caller))
    }
}

/// What composition supplies for the joined session front of one daemon.
pub(crate) struct Composed {
    /// The project the handle's runtime serves, never one a request names.
    pub(crate) project: String,
    pub(crate) instance: String,
    /// The hub and the publication boundary that the daemon's writes use.
    pub(crate) hub: Arc<Hub>,
    pub(crate) boundary: Arc<OperationBoundary>,
    pub(crate) clock: Arc<dyn Clock>,
    pub(crate) host: HostFacts,
}

/// The joined session front over a runtime's non-owning handle. A session, and
/// so this front, never keeps the runtime or its storage alive.
pub(crate) fn joined_front(
    handle: JoinedRequestHandle,
    mut composed: Composed,
) -> Arc<dyn JoinedSessions> {
    let handle = Arc::new(handle);
    composed.host.requests = Some(handle.clone());
    Arc::new(Front {
        project: composed.project,
        runtime: Arc::new(HandleRuntime::new(handle)),
        host: Arc::new(JoinedHost::new(composed.host, Arc::clone(&composed.clock))),
        hub: composed.hub,
        observations: Arc::default(),
        next_subscription: Arc::new(AtomicU64::new(1)),
        instance: composed.instance,
        boundary: composed.boundary,
        clock: composed.clock,
    })
}

impl Runtime for HandleRuntime {
    type LogStream = NativeEvents;

    fn follow_events(&self, caller: &Caller) -> Result<Self::LogStream, NativeReadError> {
        self.handle.follow_events(caller)
    }

    fn database_records(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<(WalBacklog, DatabaseRecords), NativeReadError>> + Send + 'static
    {
        self.handle.database_records(caller)
    }

    fn verify_database(
        &self,
        caller: Caller,
        options: VerifyOptions,
    ) -> impl Future<Output = Result<VerifiedStatus, NativeReadError>> + Send + 'static {
        let work = self.handle.verify_database(caller, options);
        async move {
            let verified = work.await?;
            if verified.verification.stop() == Some(VerifyStop::Cancelled) {
                return Err(NativeReadError::Stopping);
            }
            Ok(verified)
        }
    }

    fn query_database(
        &self,
        caller: Caller,
        statement: String,
        limit: Option<u32>,
        deadline: Instant,
        sink: Encoding,
    ) -> impl Future<Output = Result<Encoding, ErrorBody>> + Send + 'static {
        let work = self
            .handle
            .query_database(caller, statement, limit, deadline, sink);
        async move { work.await.map_err(native_error)?.map_err(query_error) }
    }

    fn begin_event_prune(&self, caller: Caller) -> Result<EventPrunePass, NativeReadError> {
        self.handle.begin_event_prune(caller)
    }

    fn read<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static,
    {
        self.handle.read(caller, work)
    }

    fn read_retired<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static,
    {
        self.handle.read_retired(caller, work)
    }

    fn read_active<T, W>(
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
        self.handle.read_active(caller, work)
    }

    fn team_page<T, P>(
        &self,
        caller: Caller,
        page: PageRequest,
        prepare: P,
    ) -> impl Future<Output = Result<(T, OwnedSemaphorePermit), NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        P: FnMut(&Page<Record>) -> ControlFlow<T, usize> + Send + 'static,
    {
        self.handle.read_team_page(caller, page, prepare)
    }

    fn events(
        &self,
        caller: Caller,
        run: String,
        last: Option<u32>,
        max_bytes: usize,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, NativeReadError>> + Send + 'static {
        self.handle.read_event_array(caller, run, last, max_bytes)
    }

    fn attachment(
        &self,
        caller: Caller,
        task: String,
        name: String,
    ) -> impl Future<
        Output = Result<(AttachmentRead, Option<OwnedSemaphorePermit>), NativeReadError>,
    > + Send
    + 'static {
        self.handle.read_attachment(caller, task, name)
    }

    fn saved_dispatch(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<Option<bool>, NativeReadError>> + Send + 'static {
        DispatchRequests::saved_dispatch(&*self.handle, caller)
    }

    fn dispatch_sample(&self) -> Sample {
        self.handle.dispatch_sample()
    }

    fn admit_health_read(&self, caller: &Caller) -> Result<(), NativeReadError> {
        self.handle.admit_health_read(caller)
    }

    fn health(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<Value, NativeReadError>> + Send + 'static {
        self.handle.health(caller)
    }

    fn write(
        &self,
        caller: Caller,
        work: WriteWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        self.handle.write(caller, work)
    }

    fn pause_goal(
        &self,
        caller: Caller,
        goal: String,
        expected: Option<orch_core::store::Revision>,
        key: Option<(String, String)>,
    ) -> impl Future<Output = super::goal_transitions::PauseReply> + Send + 'static {
        self.handle.pause_goal(caller, goal, expected, key)
    }

    fn cancel_task(
        &self,
        caller: Caller,
        request: CancelTask,
    ) -> impl Future<Output = Result<TaskCancelled, NativeReadError>> + Send + 'static {
        self.handle.cancel_task(caller, request)
    }

    fn stop_agent(
        &self,
        caller: Caller,
        agent: String,
        work: WriteWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        self.handle.stop_agent(caller, agent, work)
    }

    fn open_staging(&self, caller: &Caller) -> Result<Staging, NativeReadError> {
        self.handle.open_staging(caller)
    }

    fn check_attachment_names(
        &self,
        caller: Caller,
        names: Vec<String>,
        work: AttachedWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        self.handle.check_attachment_names(caller, names, work)
    }

    fn publish_attachments(
        &self,
        caller: Caller,
        files: Vec<(String, Vec<u8>)>,
    ) -> impl Future<Output = Result<PublishedAttachments, NativeReadError>> + Send + 'static {
        self.handle.publish_attachments(caller, files)
    }

    fn publish_sources<T, P>(
        &self,
        caller: Caller,
        publish: P,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        P: FnOnce(&SqliteStorage, Caller, &DeletionExclusion) -> T + Send + 'static,
    {
        self.handle.publish_sources(caller, publish)
    }

    fn write_attached(
        &self,
        caller: Caller,
        files: PublishedAttachments,
        work: AttachedWork,
        custody: Box<dyn orch_engine::container::AttachmentCustody>,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        self.handle.write_attached(caller, files, work, custody)
    }

    fn expire_context(
        &self,
        caller: Caller,
        now: String,
    ) -> impl Future<Output = Result<(usize, Option<NativeReadError>), NativeReadError>> + Send + 'static
    {
        self.handle.expire_context(caller, now)
    }

    fn open_launch(
        &self,
        caller: Caller,
        kind: LaunchKind,
    ) -> impl Future<Output = Result<LaunchTicket, LaunchError>> + Send + 'static {
        self.handle.open_launch(caller, kind)
    }

    fn launch_round(
        &self,
        ticket: &LaunchTicket,
        round: Round,
    ) -> impl Future<Output = Result<RoundResult, LaunchError>> + Send + 'static {
        self.handle.launch_round(ticket, round)
    }
}
