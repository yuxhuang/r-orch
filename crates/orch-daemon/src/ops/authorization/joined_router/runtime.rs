//! The local [`Runtime`] of the inactive joined router: each operation goes to
//! the engine's non-owning request handle. The adapter owns nothing but that
//! handle, so a session, a lazy future or an observer that holds it never keeps
//! the runtime, its storage or the data directory alive. A runtime that is
//! sealed, stopping or gone answers before anything is handed out.

use std::future::Future;
use std::ops::ControlFlow;
use std::path::PathBuf;
use std::pin::Pin;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::time::Instant;

use orch_core::clock::Clock;
#[cfg(not(target_os = "linux"))]
use orch_core::store::wal::WalBacklog;
use orch_core::store::{Caller, Page, PageRequest, ReadSnapshot, Record, StoreError, WriteWork};
use orch_engine::container::{
    JoinedRequestHandle, LaunchError, LaunchKind, LaunchTicket, NativeEvents, OperationBoundary,
    Round, RoundResult,
};
use orch_engine::joined_controls::{Answer, Sample, SetRefusal, Setting};
use orch_engine::peer_facade::PeerListenerSnapshot;
use orch_engine::{CancelTask, NativeReadError, SnapshotWork, TaskCancelled};
use orch_infra::data_dir::staging::Staging;
#[cfg(not(target_os = "linux"))]
use orch_infra::sqlite::DatabaseRecords;
use orch_infra::sqlite::{
    ActiveClaim, AttachedWork, AttachmentRead, BackupRefused, DeletionExclusion, EventPrunePass,
    ExportRefused, ExportReport, PublishedAttachments, SqliteStorage, VerifiedStatus, VerifyOptions,
    VerifyStop, WriteAttempt,
};
use orch_proto::error::ErrorBody;
use serde_json::Value;
use tokio::sync::{OwnedSemaphorePermit, oneshot};

use super::super::db_query::reply::{Encoding, query_error};
#[cfg(target_os = "linux")]
use super::super::db_status::reply::report::{HostSpace, STATUS_READ_LIMIT, StatusRead};
use super::super::joined_reads::{RetiredRead, native_error};
use super::Runtime;
use super::host::{DispatchRequests, Front, HostFacts, JoinedHost};
use super::requests::MetricsSources;
use crate::hub::Hub;
use crate::session::JoinedSessions;

/// The running read signals when its transaction has pinned the project view.
pub(super) struct SnapshotPin {
    pinned: oneshot::Sender<()>,
    released: oneshot::Receiver<()>,
    cancelled: Arc<AtomicBool>,
}

/// Signal the actual pin, then check retirement before touching project rows.
/// A later retirement cannot change the pinned answer.
pub(super) async fn hand_off_pin(pin: Option<SnapshotPin>) -> Result<(), StoreError> {
    check_at_pin(pin).await
}

fn check_at_pin(
    pin: Option<SnapshotPin>,
) -> impl Future<Output = Result<(), StoreError>> + Send + 'static {
    let release = pin.map(|pin| {
        let _ = pin.pinned.send(());
        (pin.released, pin.cancelled)
    });
    async move {
        if let Some((released, cancelled)) = release {
            released.await.map_err(|_| {
                StoreError::Backend(orch_core::Error::other(
                    "snapshot boundary handoff abandoned",
                ))
            })?;
            if cancelled.load(Ordering::SeqCst) {
                return Err(StoreError::Backend(orch_core::Error::Io {
                    context: RetiredRead.to_string(),
                    path: None,
                    source: std::io::Error::other(RetiredRead),
                }));
            }
        }
        Ok(())
    }
}

pub(super) fn when_pinned<T>(
    pin: Option<SnapshotPin>,
    work: impl for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, Result<T, ErrorBody>>
    + Send
    + 'static,
) -> impl for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, Result<T, ErrorBody>> {
    move |snapshot| {
        let checked = check_at_pin(pin);
        Box::pin(async move {
            checked
                .await
                .map_err(|error| native_error(NativeReadError::Store(error)))?;
            work(snapshot).await
        })
    }
}

/// Capture the ordinal while SQLite pins the view, under the same boundary
/// that covers the write from SQLite commit to ordinal assignment. Once
/// pinned, WAL keeps the view stable as later writes proceed. Suppliers that
/// only return an owned result hold the boundary until that result settles.
pub(super) async fn with_snapshot_sequence<T, F>(
    boundary: &OperationBoundary,
    cancelled: Arc<AtomicBool>,
    read: impl FnOnce(u64, Option<SnapshotPin>) -> F,
) -> T
where
    F: Future<Output = T>,
{
    let (pinned, pin_answer) = oneshot::channel();
    let (release, released) = oneshot::channel();
    let pin = SnapshotPin {
        pinned,
        released,
        cancelled,
    };
    let mut work = None;
    let result = boundary
        .run(false, async {
            let work = work.insert(Box::pin(read(boundary.current_commit_seq(), Some(pin))));
            tokio::select! {
                biased;
                result = work => Some(result),
                Ok(()) = pin_answer => None,
            }
        })
        .await;
    let _ = release.send(());
    match result.value {
        Some(result) => result,
        None => work.expect("the read was polled under the boundary").await,
    }
}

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

impl Composed {
    /// Install one sink for this front's boundary without retaining the hub.
    fn connect_publication(&self) {
        let hub = Arc::downgrade(&self.hub);
        self.boundary
            .set_publisher(Some(Arc::new(move |publication| {
                if let Some(hub) = hub.upgrade() {
                    hub.publish(publication);
                }
            })));
    }
}

/// The joined session front over a runtime's non-owning handle. A session, and
/// so this front, never keeps the runtime or its storage alive.
pub(crate) fn joined_front(
    handle: JoinedRequestHandle,
    mut composed: Composed,
) -> Arc<dyn JoinedSessions> {
    composed.connect_publication();
    let handle = Arc::new(handle);
    composed.host.requests = Some(handle.clone());
    let tick_handle = handle.clone();
    Arc::new(Front {
        project: composed.project,
        runtime: Arc::new(HandleRuntime::new(handle.clone())),
        metrics: Some(MetricsSources {
            last_tick: Arc::new(move |caller| tick_handle.last_tick(caller)),
            wal_figures: Arc::new(move |caller| handle.wal_figures(caller)),
        }),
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

    fn peer_link(&self, alias: &str) -> (bool, Option<&'static str>) {
        self.handle.peer_link(alias)
    }

    fn peer_listener(&self) -> Option<PeerListenerSnapshot> {
        self.handle.peer_listener()
    }

    #[cfg(not(target_os = "linux"))]
    fn database_records(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<(WalBacklog, DatabaseRecords), NativeReadError>> + Send + 'static
    {
        self.handle.database_records(caller)
    }

    #[cfg(target_os = "linux")]
    fn database_status(
        &self,
        caller: Caller,
        host: HostSpace,
    ) -> impl Future<Output = Result<StatusRead, NativeReadError>> + Send + 'static {
        self.handle.status_with_host(
            caller,
            orch_engine::db_status::Origin::Local,
            STATUS_READ_LIMIT,
            Instant::now,
            host,
        )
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

    fn back_up(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<Result<String, BackupRefused>, NativeReadError>> + Send + 'static
    {
        self.handle.back_up(caller)
    }

    fn export_archive(
        &self,
        caller: Caller,
        to: PathBuf,
    ) -> impl Future<Output = Result<Result<ExportReport, ExportRefused>, NativeReadError>>
    + Send
    + 'static {
        // The client writes the notice before sending the request.
        self.handle.export_archive(caller, to, |_| Ok(()))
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

    fn read_active_at_pin<T, W>(
        &self,
        caller: Caller,
        after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
        work: W,
    ) -> impl Future<Output = Result<Result<T, ErrorBody>, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(
                &'s dyn ReadSnapshot,
                Vec<ActiveClaim>,
            ) -> SnapshotWork<'s, Result<T, ErrorBody>>
            + Send
            + 'static,
    {
        self.handle.read_active_at_pin(caller, after_pin, work)
    }

    fn team_page_at_pin<T, P>(
        &self,
        caller: Caller,
        page: PageRequest,
        after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
        prepare: P,
    ) -> impl Future<Output = Result<(T, OwnedSemaphorePermit), NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        P: FnMut(&Page<Record>) -> ControlFlow<T, usize> + Send + 'static,
    {
        self.handle
            .read_team_page_at_pin(caller, page, after_pin, prepare)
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

    fn events_at_pin(
        &self,
        caller: Caller,
        run: String,
        last: Option<u32>,
        max_bytes: usize,
        after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, NativeReadError>> + Send + 'static {
        self.handle
            .read_event_array_at_pin(caller, run, last, max_bytes, after_pin)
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

    fn attachment_at_pin(
        &self,
        caller: Caller,
        task: String,
        name: String,
        after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
    ) -> impl Future<
        Output = Result<(AttachmentRead, Option<OwnedSemaphorePermit>), NativeReadError>,
    > + Send
    + 'static {
        self.handle
            .read_attachment_at_pin(caller, task, name, after_pin)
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

#[cfg(test)]
mod tests {
    use super::*;
    use crate::composition::StopControl;
    use crate::hub::EventOutput;
    use crate::ops::authorization::fixture_facts;
    use crate::ops::authorization::joined_changes::{
        context::change_context, controls::with_write_hints,
    };
    use crate::ops::authorization::session::Served;
    use crate::ops::authorization::tests::session;
    use crate::ops::protocol3::Executed;
    use orch_core::store::{EntityKind, Lane, Storage};
    use orch_engine::container::commit::CommitStore;
    use orch_infra::clock::SystemClock;
    use orch_infra::data_dir::{DataDir, Holder, LockKind};
    use orch_proto::bounded::Id;
    use orch_proto::error::{ErrorCode, Execution};
    use orch_proto::frame::{ChangeKind, EventBody, EventFrame, Store, limits};
    use orch_proto::handshake::{CallerKind, SessionMode};
    use tokio::sync::Semaphore;

    fn publication_front(root: &std::path::Path, boundary: Arc<OperationBoundary>) -> Composed {
        Composed {
            project: "publication-fixture".into(),
            instance: "daemon_fixture".into(),
            hub: Arc::default(),
            boundary,
            clock: Arc::new(SystemClock),
            host: fixture_facts(
                root,
                Box::new(|| Box::pin(async { panic!("no probes in a publication proof") })),
                Arc::new(StopControl::new()),
            ),
        }
    }

    fn subscribe_to_context(front: &Composed, id: u64) -> Arc<EventOutput> {
        let output = EventOutput::new(Arc::new(Semaphore::new(
            limits::MAX_QUEUED_OUTPUT_BYTES_PER_SESSION,
        )));
        assert!(front.hub.register(
            id,
            Some(output.clone()),
            id,
            Id::new(front.instance.as_str()).expect("fixture instance"),
            front.boundary.current_commit_seq(),
            serde_json::from_str(r#"{"stores":["context"]}"#).expect("context subscription"),
        ));
        output.activate(id);
        output
    }

    async fn publish_context_change(boundary: &OperationBoundary) -> u64 {
        boundary
            .run(false, async {
                boundary.note_store(CommitStore::Context);
            })
            .await
            .commit_seq
    }

    fn assert_one_context_notice(output: &EventOutput, subscription: u64, commit: u64) {
        let frame = output.pop().expect("one context change notice");
        let event = serde_json::from_slice::<EventFrame>(&frame.bytes)
            .expect("decode context change notice")
            .ev;
        assert_eq!(event.subscription, subscription);
        assert_eq!(event.seq, 1);
        assert!(matches!(
            event.body,
            EventBody::Change {
                store: Store::Context,
                id: None,
                kind: ChangeKind::Updated,
                commit_seq,
            } if commit_seq == commit
        ));
        assert!(output.pop().is_none(), "no duplicate context change notice");
    }

    #[tokio::test]
    async fn a_dropped_hub_is_released_and_receives_nothing() {
        let root = tempfile::tempdir().expect("invented project");
        let boundary = Arc::new(OperationBoundary::new());
        let front = publication_front(root.path(), boundary.clone());
        let hub = Arc::downgrade(&front.hub);
        let output = subscribe_to_context(&front, 1);
        front.connect_publication();

        assert_eq!(publish_context_change(&boundary).await, 1);
        assert_one_context_notice(&output, 1, 1);

        drop(front);

        // Keep the subscriber queue and the boundary alive across a second publication.
        assert_eq!(publish_context_change(&boundary).await, 2);
        assert!(
            output.pop().is_none(),
            "dropped hub delivered a stale notice"
        );
        assert!(hub.upgrade().is_none(), "boundary retained the dropped hub");
    }

    #[tokio::test]
    async fn a_second_front_replaces_the_publisher() {
        let root = tempfile::tempdir().expect("invented project");
        let boundary = Arc::new(OperationBoundary::new());
        let first = publication_front(root.path(), boundary.clone());
        let previous_output = subscribe_to_context(&first, 1);
        first.connect_publication();

        assert_eq!(publish_context_change(&boundary).await, 1);
        assert_one_context_notice(&previous_output, 1, 1);

        let second = publication_front(root.path(), boundary.clone());
        let replacement_output = subscribe_to_context(&second, 2);
        second.connect_publication();

        assert_eq!(publish_context_change(&boundary).await, 2);
        assert!(
            previous_output.pop().is_none(),
            "first hub is still receiving notices"
        );
        assert_one_context_notice(&replacement_output, 2, 2);
    }

    #[tokio::test]
    async fn joined_publication_reaches_each_subscriber_only_after_sqlite_commit() {
        let root = tempfile::tempdir().expect("invented project");
        let holder = Holder {
            pid: std::process::id(),
            kind: LockKind::Daemon,
            started_at: "2026-01-01T00:00:00Z".into(),
            binary_version: "test".into(),
            executable: "/invented/orch".into(),
        };
        let data =
            Arc::new(DataDir::acquire(&root.path().join("data"), &holder).expect("fixture lock"));
        let storage = SqliteStorage::open(data, Default::default()).expect("fixture SQLite writer");
        let composed = Composed {
            project: "publication-fixture".into(),
            instance: "daemon_fixture".into(),
            hub: Arc::default(),
            boundary: Arc::default(),
            clock: Arc::new(SystemClock),
            host: fixture_facts(
                root.path(),
                Box::new(|| Box::pin(async { panic!("no probes in a write proof") })),
                Arc::new(StopControl::new()),
            ),
        };
        composed.connect_publication();
        let boundary = &composed.boundary;
        let subscribers = [1, 2].map(|id| {
            let output = EventOutput::new(Arc::new(Semaphore::new(
                limits::MAX_QUEUED_OUTPUT_BYTES_PER_SESSION,
            )));
            assert!(composed.hub.register(
                id,
                Some(output.clone()),
                id,
                Id::new(composed.instance.as_str()).expect("fixture instance"),
                boundary.current_commit_seq(),
                serde_json::from_str(r#"{"stores":["context"]}"#).expect("fixture subscription"),
            ));
            output.activate(id);
            output
        });
        let facts = Served {
            project: &composed.project,
            lease: None,
            now_ms: 0,
        };
        let connection = session(CallerKind::Cli, SessionMode::Normal);
        let readonly = session(CallerKind::Cli, SessionMode::ReadOnly);
        let record = super::super::tests::owner(&connection, facts.project);
        let readonly_record = super::super::tests::owner(&readonly, facts.project);
        let request = super::super::tests::frame(
            "context.set",
            r#"{"key":"sample","value":"invented private value"}"#,
        );

        let refused = with_write_hints(
            boundary,
            change_context(
                &facts,
                &readonly,
                Some(&readonly_record),
                &request,
                |_, _| async { panic!("a refused request must never reach SQLite") },
            ),
        )
        .await;
        let error = refused.value.expect_err("read-only session is refused");
        assert_eq!(error.code, ErrorCode::NotPermitted);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert_eq!(refused.commit_seq, 0);

        for rollback in [true, false] {
            let before_commit = subscribers.clone();
            let writer_storage = &storage;
            let settled = with_write_hints(
                boundary,
                change_context(
                    &facts,
                    &connection,
                    Some(&record),
                    &request,
                    |caller, work| async move {
                        let mut writer =
                            writer_storage.retained_write(caller, Lane::Entities, None);
                        writer
                            .attempt(Box::new(move |unit| {
                                work(unit)?;
                                assert!(unit.get(EntityKind::Context, "sample")?.is_some());
                                assert!(before_commit.iter().all(|output| output.pop().is_none()));
                                if rollback {
                                    return Err(StoreError::Backend(orch_core::Error::other(
                                        "invented rollback",
                                    )));
                                }
                                Ok(())
                            }))
                            .await
                            .map_err(NativeReadError::Store)
                    },
                ),
            )
            .await;
            let stored = storage
                .read(record.caller.clone())
                .await
                .expect("open a settled snapshot")
                .get(EntityKind::Context, "sample")
                .await
                .expect("read the settled SQLite transaction");
            if rollback {
                let error = settled.value.expect_err("the write rolled back");
                assert_eq!(error.execution, Execution::NotExecuted);
                assert_eq!(settled.commit_seq, 0);
                assert!(stored.is_none());
                assert!(subscribers.iter().all(|output| output.pop().is_none()));
            } else {
                assert!(matches!(settled.value, Ok(Executed::Applied(_))));
                assert_eq!(settled.commit_seq, 1);
                assert!(stored.is_some());
                for (id, output) in (1..=2).zip(&subscribers) {
                    let frame = output.pop().expect("one post-commit notice");
                    let event = serde_json::from_slice::<EventFrame>(&frame.bytes)
                        .expect("decode notice")
                        .ev;
                    assert_eq!(event.subscription, id);
                    assert_eq!(event.seq, 1);
                    assert!(matches!(
                        event.body,
                        EventBody::Change {
                            store: Store::Context,
                            id: None,
                            kind: ChangeKind::Updated,
                            commit_seq: 1,
                        }
                    ));
                    assert!(output.pop().is_none(), "no duplicate notice");
                }
            }
        }
        storage.close().await.expect("close fixture SQLite writer");
    }
}
