use std::pin::Pin;
use std::time::Duration;

use super::*;
use crate::ops::authorization::db_query::reply::query_error;
use crate::ops::authorization::joined_reads::native_error;
use crate::ops::authorization::tests::session;
use crate::session::JoinedSessions;
use crate::session::joined::joined_db::DbFrame;
use orch_core::store::wal::WalStore;
use orch_core::store::{ConfigEntry, Entity, Lane, Principal, Storage, StorageExt};
use orch_engine::container::commit::{CommitRecord, Publication};
use orch_engine::events::EventSubscription;
use orch_engine::peer_facade::{RegistryEdit, RemoveAnswer};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{EventPrunePass, SqliteStorage, StorageOptions};
use orch_infra::storage::paths::Paths;
use orch_infra::storage::remote::FileRemoteStore;
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};

use crate::session::Peer;
use crate::session::joined::{self, Answer};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::ndjson::FrameReader;
use orch_proto::ops::results::OwnershipStatus;
use orch_proto::ops::{CATALOGUE, OpClass};
use orch_proto::path::WirePath;

pub(super) fn frame(operation: &str, args: &str) -> RequestFrame3 {
    RequestFrame3::decode(
        format!(r#"{{"id":1,"req":{{"op":"{operation}","args":{args}}}}}"#).as_bytes(),
    )
    .expect("literal fixture request decodes")
}

pub(super) fn decoded(line: &str) -> RequestFrame3 {
    RequestFrame3::decode(line.as_bytes()).expect("literal fixture request decodes")
}

pub(super) fn owner(connection: &OpContext, project: &str) -> Authenticated {
    Authenticated {
        session_id: connection.session_id,
        caller: Caller {
            project: project.into(),
            principal: Principal::Owner {
                identity: "owner".into(),
            },
        },
        lease: None,
    }
}

#[test]
fn joined_router_requires_the_authenticated_connection_and_project() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let other = session(CallerKind::Cli, SessionMode::Normal);
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };
    let request = frame("task.list", "{}");

    for record in [
        None,
        Some(owner(&other, project)),
        Some(owner(&connection, "another")),
    ] {
        let error = admit_route(&facts, &connection, record.as_ref(), &request)
            .expect_err("the request has no authenticated record for this connection and project");
        assert_eq!(error.code, ErrorCode::NotPermitted);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
    assert_eq!(
        admit_route(
            &facts,
            &connection,
            Some(&owner(&connection, project)),
            &request
        )
        .expect("the owner can list tasks"),
        Route::Read,
    );
}

#[test]
fn joined_router_routes_each_7_7_launch_control_for_owner_and_refuses_read_only() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let record = owner(&connection, project);
    let read_only = session(CallerKind::Cli, SessionMode::ReadOnly);
    let readonly_owner = owner(&read_only, project);

    for (name, args) in [
        ("dispatch.tick", "{}"),
        ("dispatch.run_task", r#"{"task_id":"tsk_fake"}"#),
        ("dispatch.run_all", "{}"),
        ("dispatch.until_terminal", "{}"),
    ] {
        let request = frame(name, args);
        assert_eq!(
            admit_route(&facts, &connection, Some(&record), &request)
                .expect("authenticated owner reaches the joined launch route"),
            Route::Dispatch,
            "{name}"
        );

        let error = admit_route(&facts, &read_only, Some(&readonly_owner), &request)
            .expect_err("authorization still refuses read-only sessions");
        assert_eq!(error.code, ErrorCode::NotPermitted);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
    assert_eq!(
        admit_route(
            &facts,
            &connection,
            Some(&record),
            &frame("dispatch.set", r#"{"dispatch":"off"}"#)
        )
        .expect("the switch has a composed host route"),
        Route::DispatchSet,
    );
}

#[tokio::test]
async fn joined_router_default_runtime_fails_closed_for_launch_operations() {
    for (name, args) in [
        ("dispatch.tick", "{}"),
        ("dispatch.run_task", r#"{"task_id":"tsk_fake"}"#),
        ("dispatch.run_all", "{}"),
        ("dispatch.until_terminal", "{}"),
    ] {
        let refusing = Refusing::default();
        let error = run_refused(&refusing, name, args)
            .await
            .expect_err("fixture default fails closed");
        assert_eq!(error.code, ErrorCode::General, "{name}");
        assert_eq!(error.execution, Execution::NotExecuted, "{name}");
        assert!(refusing.calls().is_empty(), "{name}");
    }
}

#[test]
fn joined_router_cannot_elevate_a_task_by_declaring_cli() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    let lease = orch_core::store::leases::Lease {
        task: "tsk_one".into(),
        agent: "agt_one".into(),
        run: "run_one".into(),
        lineage: "invented".into(),
        epoch: 1,
        expires_at: 100,
    };
    let record = Authenticated {
        caller: Caller {
            project: project.into(),
            principal: Principal::Task {
                identity: "task".into(),
                task: lease.task.clone(),
                run: lease.run.clone(),
                lineage: lease.lineage.clone(),
                epoch: lease.epoch,
            },
        },
        session_id: connection.session_id,
        lease: Some(lease.clone()),
    };
    let facts = Served {
        project,
        lease: Some(&lease),
        now_ms: 100,
    };
    let error = admit_route(
        &facts,
        &connection,
        Some(&record),
        &frame("daemon.stop", "{}"),
    )
    .expect_err("CLI attribution cannot grant owner authority");
    assert_eq!(error.code, ErrorCode::NotPermitted);

    let request = frame("task.list", "{}");
    assert_eq!(
        admit_route(&facts, &connection, Some(&record), &request)
            .expect("the task can read at the lease deadline"),
        Route::Read,
    );
    let expired = Served {
        now_ms: 101,
        ..facts
    };
    let error = admit_route(&expired, &connection, Some(&record), &request)
        .expect_err("the same task cannot read after its lease expires");
    assert_eq!(error.code, ErrorCode::NotPermitted);
}

#[test]
fn joined_router_prepares_the_flag_used_by_request_cancel() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };
    let mut base = session(CallerKind::Cli, SessionMode::Normal);
    base.event_output = Some(crate::hub::EventOutput::new(Arc::new(
        tokio::sync::Semaphore::new(1),
    )));
    let hub = Hub::default();
    let observations = Mutex::new(Observations::new());
    let next = AtomicU64::new(1);
    let connection = Connection::bind(
        &base,
        owner(&base, project),
        &hub,
        &observations,
        &next,
        "invented",
    )
    .expect("the owner is bound to the fixture session");
    let boundary = Arc::new(OperationBoundary::new());
    let request = frame("context.set", r#"{"key":"invented","value":"example"}"#);
    let id = request.id;
    let call = connection.call(facts, &boundary, request, None);
    assert_eq!(call.context().request_id, Some(id));
    assert_eq!(call.context().class, orch_proto::ops::OpClass::Mutate);
    assert!(!call.context().is_cancelled());
    observations
        .lock()
        .expect("the fixture registry is uncontended")
        .insert((base.session_id, id), Arc::clone(&call.context().cancelled));

    let cancel = frame("request.cancel", r#"{"id":1}"#);
    connection
        .controls
        .call(&facts, cancel.req, connection.instance, 0)
        .expect("the session can cancel one of its own requests");
    assert!(call.context().is_cancelled());
    assert!(!base.is_cancelled());
}

type CopyAnswer<T, E> = Pin<Box<dyn Future<Output = Result<Result<T, E>, NativeReadError>> + Send>>;
type BackupCopy = dyn Fn(Caller) -> CopyAnswer<String, BackupRefused> + Send + Sync;
type ArchiveCopy = dyn Fn(Caller, PathBuf) -> CopyAnswer<ExportReport, ExportRefused> + Send + Sync;

/// A runtime and host that serve nothing: a refusal for every read, with each
/// call named, so that a test sees which seam the router reached and in what
/// order.
#[derive(Default)]
pub(super) struct Refusing {
    /// The one alias this runtime has a live link to.
    pub(super) linked: Option<&'static str>,
    /// The one alias whose connected link is not ready, and why.
    pub(super) faulted: Option<(&'static str, &'static str)>,
    pub(super) listener: Option<PeerListenerSnapshot>,
    calls: Mutex<Vec<&'static str>>,
    /// The failure a read answers with, when it is not a refusal to start: an
    /// answer lost after the runtime admitted the work.
    failure: Option<fn() -> NativeReadError>,
    /// An invented database for successful snapshot reads and the saved switch.
    pub(super) storage: Option<Arc<SqliteStorage>>,
    before_snapshot: Mutex<Option<tokio::sync::oneshot::Receiver<()>>>,
    after_snapshot: Option<Arc<TestBarrier>>,
    before_hydration: Option<Arc<TestBarrier>>,
    remote_status_projection: Option<(Paths, Arc<TestBarrier>)>,
    bootstrap_sample: Option<orch_engine::joined_controls::Sample>,
    /// The host measures one free byte, under R85's floor, on either filesystem.
    disk_below_floor: bool,
    pub(super) export_report: Mutex<Option<ExportReport>>,
    backup: Option<Box<BackupCopy>>,
    export: Option<Box<ArchiveCopy>>,
    staging: Arc<StagingChanges>,
    /// Scratch in an invented data directory. With one, the runtime hands the
    /// handle out and the host samples room and mints ids.
    pub(super) scratch: Option<(Staging, Arc<DataDir>)>,
    /// The invented project whose registry files the host may open.
    remotes: Option<std::path::PathBuf>,
    /// What the host answers about unfinished peer work. Without one it fails.
    associated: Option<bool>,
    /// A P8 test can stop between observation and the writer callback.
    pub(super) peer_write_gate: Option<Arc<(tokio::sync::Notify, tokio::sync::Notify)>>,
    pub(super) peer_attachment_exclusion: Option<DeletionExclusion>,
    /// The answer of the next goal pause, when one is scripted; without one the
    /// pause is refused as every other seam is.
    pause: Mutex<Option<super::goal_transitions::PauseReply>>,
    /// Concrete host global-config file for P3 host-write tests.
    pub(super) global_config_file: Option<FileGlobalConfigStore>,
    /// Optional spawn-work Stop seal for P3 under-lock Stop tests.
    pub(super) discovery_work: Option<Arc<SpawnWork>>,
    /// Simulates runtime seal arriving after an operation has entered a lock wait.
    pub(super) sealed_staging: std::sync::atomic::AtomicBool,
    /// Optional signal fired only after a real `TryLockError::WouldBlock`.
    pub(super) lock_would_block: Mutex<Option<Arc<TestSignal>>>,
    /// Optional barrier holding under-lock preparation before completion.
    pub(super) prepare_barrier: Mutex<Option<Arc<TestBarrier>>>,
    /// Optional barrier holding under lock after staging before handoff.
    pub(super) pre_handoff_barrier: Mutex<Option<Arc<TestBarrier>>>,
}

impl Refusing {
    pub(super) fn failing(failure: fn() -> NativeReadError) -> Self {
        Self {
            failure: Some(failure),
            ..Self::default()
        }
    }

    /// A runtime whose next goal pause answers `reply`.
    pub(super) fn pausing(reply: super::goal_transitions::PauseReply) -> Self {
        Self {
            pause: Mutex::new(Some(reply)),
            ..Self::default()
        }
    }

    fn pause_before_hydration(
        &self,
        after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
    ) -> impl Future<Output = Result<(), StoreError>> + Send + 'static {
        let barrier = self.before_hydration.clone();
        async move {
            after_pin.await?;
            if let Some(barrier) = barrier {
                barrier.arrive_and_wait().await;
            }
            Ok(())
        }
    }

    fn note(&self, call: &'static str) {
        self.calls
            .lock()
            .expect("the fixture log is uncontended")
            .push(call);
    }

    /// Serving the registry under `root`, answering `associated` about
    /// unfinished peer work, over `storage` when given.
    pub(super) fn serving(
        root: &std::path::Path,
        associated: Option<bool>,
        storage: Option<Arc<SqliteStorage>>,
    ) -> Self {
        Self {
            remotes: Some(root.into()),
            associated,
            storage,
            ..Self::default()
        }
    }

    pub(super) fn calls(&self) -> Vec<&'static str> {
        self.calls
            .lock()
            .expect("the fixture log is uncontended")
            .clone()
    }

    pub(super) fn below_disk_floor(root: &std::path::Path) -> Self {
        Self {
            disk_below_floor: true,
            ..with_database(root)
        }
    }

    fn refuse<T: Send + 'static>(
        &self,
        call: &'static str,
    ) -> std::future::Ready<Result<T, NativeReadError>> {
        self.note(call);
        let error = self
            .failure
            .map_or(NativeReadError::Stopping, |failure| failure());
        std::future::ready(Err(error))
    }
    fn snapshot<T, W>(
        &self,
        seam: &'static str,
        caller: Caller,
        work: W,
    ) -> Pin<Box<dyn Future<Output = Result<T, NativeReadError>> + Send>>
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static,
    {
        match self.storage.clone() {
            Some(storage) => {
                self.note(seam);
                let before = self.before_snapshot.lock().expect("fixture barrier").take();
                let after = self.after_snapshot.clone();
                Box::pin(async move {
                    if let Some(before) = before {
                        before.await.expect("the intervening write has settled");
                    }
                    let snapshot = storage.read(caller).await?;
                    let reply = work(snapshot.as_ref());
                    if let Some(after) = after {
                        after.arrive_and_wait().await;
                    }
                    Ok(reply.await)
                })
            }
            None => Box::pin(self.refuse(seam)),
        }
    }
}

fn never<T>(what: &str) -> T {
    unreachable!("{what} is not reached by a refused read")
}

impl LogSource for EventSubscription {
    fn next(&mut self) -> impl Future<Output = Option<Arc<OrchestratorEvent>>> + Send {
        EventSubscription::recv(self)
    }
}

impl Runtime for Refusing {
    fn back_up(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<Result<String, BackupRefused>, NativeReadError>> + Send + 'static
    {
        let work: CopyAnswer<_, _> = match &self.backup {
            Some(backup) => backup(caller),
            None => Box::pin(self.refuse("back_up")),
        };
        work
    }

    fn export_archive(
        &self,
        caller: Caller,
        to: PathBuf,
    ) -> impl Future<Output = Result<Result<ExportReport, ExportRefused>, NativeReadError>>
    + Send
    + 'static {
        if let Some(export) = &self.export {
            return export(caller, to);
        }
        let report = self.export_report.lock().expect("the fixture reply").take();
        let work: CopyAnswer<_, _> = match report {
            Some(report) => {
                self.note("export_archive");
                Box::pin(std::future::ready(Ok(Ok(report))))
            }
            None => Box::pin(self.refuse("export_archive")),
        };
        work
    }

    fn begin_event_prune(&self, _caller: Caller) -> Result<EventPrunePass, NativeReadError> {
        self.note("begin_event_prune");
        Err(NativeReadError::Stopping)
    }

    type LogStream = EventSubscription;

    fn peer_link(&self, alias: &str) -> (bool, Option<&'static str>) {
        let fault = self
            .faulted
            .and_then(|(faulted, reason)| (faulted == alias).then_some(reason));
        (self.linked == Some(alias), fault)
    }

    fn peer_listener(&self) -> Option<PeerListenerSnapshot> {
        if self.listener.is_some() {
            self.note("peer_listener");
        }
        self.listener.clone()
    }

    fn follow_events(&self, _caller: &Caller) -> Result<Self::LogStream, NativeReadError> {
        self.note("follow_events");
        Err(self
            .failure
            .map_or(NativeReadError::Stopping, |failure| failure()))
    }

    // The three database reads answer from the invented database when there is
    // one, and are otherwise refused as the trait's defaults refuse them.
    #[cfg(not(target_os = "linux"))]
    fn database_records(
        &self,
        caller: Caller,
    ) -> impl Future<Output = Result<(WalBacklog, DatabaseRecords), NativeReadError>> + Send + 'static
    {
        let storage = self.storage.clone();
        async move {
            let storage = storage.ok_or(NativeReadError::Stopping)?;
            let wal = storage
                .wal_backlog(caller.clone())
                .map_err(NativeReadError::Store)?;
            let records = storage
                .database_records(caller)
                .await
                .map_err(NativeReadError::Store)?;
            Ok((wal, records))
        }
    }

    #[cfg(target_os = "linux")]
    fn database_status(
        &self,
        caller: Caller,
        host: crate::ops::authorization::db_status::reply::report::HostSpace,
    ) -> impl Future<
        Output = Result<
            crate::ops::authorization::db_status::reply::report::StatusRead,
            NativeReadError,
        >,
    > + Send
    + 'static {
        use orch_engine::container::StatusSuppliers;
        use orch_infra::import::preflight::LegacyStatusError;
        use orch_infra::sqlite::{StatusFileUnavailable, StatusSizes};

        let storage = self.storage.clone();
        async move {
            let storage = storage.ok_or(NativeReadError::Stopping)?;
            let wal = storage.wal_backlog(caller.clone())?;
            let records = storage.database_records(caller).await?;
            let legacy = if records.import.is_none() {
                LegacyStatusError::NoImport
            } else {
                LegacyStatusError::ReadFailed
            };
            let suppliers = StatusSuppliers {
                records,
                database_path: "/synthetic/orch.db".into(),
                sizes: StatusSizes {
                    database_bytes: Err(StatusFileUnavailable::ReadFailed),
                    blob_bytes: Err(StatusFileUnavailable::ReadFailed),
                    wal_file_bytes: Err(StatusFileUnavailable::ReadFailed),
                },
                completed_jobs: Default::default(),
                legacy: Err(legacy),
            };
            let space = host(Instant::now() + Duration::from_secs(5)).await;
            Ok((wal, suppliers, space))
        }
    }

    fn verify_database(
        &self,
        caller: Caller,
        options: VerifyOptions,
    ) -> impl Future<Output = Result<VerifiedStatus, NativeReadError>> + Send + 'static {
        let storage = self.storage.clone();
        async move {
            let storage = storage.ok_or(NativeReadError::Stopping)?;
            let project = caller.project.clone();
            storage
                .verified_status(caller, &project, options)
                .await
                .map_err(NativeReadError::Store)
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
        let storage = self.storage.clone();
        async move {
            let storage = storage.ok_or_else(|| native_error(NativeReadError::Stopping))?;
            let project = caller.project.clone();
            storage
                .query(caller, &project, statement, limit, deadline, sink)
                .await
                .map_err(query_error)
        }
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
        self.snapshot("read", caller, work)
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
        self.snapshot("read_retired", caller, work)
    }

    fn read_active<T, W>(
        &self,
        _caller: Caller,
        _work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot, Vec<ActiveClaim>) -> SnapshotWork<'s, T>
            + Send
            + 'static,
    {
        self.refuse("read_active")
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
        let storage = self
            .storage
            .clone()
            .filter(|_| self.before_hydration.is_some());
        let pause = self.pause_before_hydration(after_pin);
        let refused = storage.is_none().then(|| self.refuse("read_active"));
        async move {
            let Some(storage) = storage else {
                return refused.expect("missing fixture supplier").await;
            };
            let (snapshot, claims) = storage.read_with_activity_at_pin(caller, pause).await?;
            Ok(work(snapshot.as_ref(), claims).await)
        }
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
        let storage = self.storage.clone();
        let pause = self.pause_before_hydration(after_pin);
        let refused = storage.is_none().then(|| self.refuse("team_page"));
        async move {
            match storage {
                Some(storage) => storage
                    .read_team_page_at_pin(caller, page, pause, prepare)
                    .await
                    .map_err(NativeReadError::Store),
                None => {
                    refused
                        .expect("the runtime records a missing supplier")
                        .await
                }
            }
        }
    }

    fn team_page<T, P>(
        &self,
        _caller: Caller,
        _page: PageRequest,
        _prepare: P,
    ) -> impl Future<Output = Result<(T, OwnedSemaphorePermit), NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        P: FnMut(&Page<Record>) -> ControlFlow<T, usize> + Send + 'static,
    {
        self.refuse("team_page")
    }

    fn events_at_pin(
        &self,
        caller: Caller,
        run: String,
        last: Option<u32>,
        max_bytes: usize,
        after_pin: impl Future<Output = Result<(), StoreError>> + Send + 'static,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, NativeReadError>> + Send + 'static {
        let storage = self.storage.clone();
        let pause = self.pause_before_hydration(after_pin);
        let refused = storage.is_none().then(|| self.refuse("events"));
        async move {
            match storage {
                Some(storage) => storage
                    .read_event_array_at_pin(caller, &run, last, max_bytes, pause)
                    .await
                    .map_err(NativeReadError::Store),
                None => {
                    refused
                        .expect("the runtime records a missing supplier")
                        .await
                }
            }
        }
    }

    fn events(
        &self,
        _caller: Caller,
        _run: String,
        _last: Option<u32>,
        _max_bytes: usize,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, NativeReadError>> + Send + 'static {
        self.refuse("events")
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
        let storage = self.storage.clone();
        let pause = self.pause_before_hydration(after_pin);
        let refused = storage.is_none().then(|| self.refuse("attachment"));
        async move {
            match storage {
                Some(storage) => storage
                    .read_attachment_at_pin(caller, &task, &name, pause)
                    .await
                    .map_err(NativeReadError::Store),
                None => {
                    refused
                        .expect("the runtime records a missing supplier")
                        .await
                }
            }
        }
    }

    fn attachment(
        &self,
        _caller: Caller,
        _task: String,
        _name: String,
    ) -> impl Future<
        Output = Result<(AttachmentRead, Option<OwnedSemaphorePermit>), NativeReadError>,
    > + Send
    + 'static {
        self.refuse("attachment")
    }

    fn saved_dispatch(
        &self,
        _caller: Caller,
    ) -> impl Future<Output = Result<Option<bool>, NativeReadError>> + Send + 'static {
        if self.storage.is_some() {
            self.note("saved_dispatch");
            return std::future::ready(Ok(Some(true)));
        }
        self.refuse("saved_dispatch")
    }

    fn dispatch_sample(&self) -> orch_engine::joined_controls::Sample {
        self.note("dispatch_sample");
        self.bootstrap_sample
            .unwrap_or_else(|| never("dispatch_sample"))
    }

    /// A failing fake admits the doctor, so that its failure comes later, from
    /// the health sample.
    fn admit_health_read(&self, _caller: &Caller) -> Result<(), NativeReadError> {
        self.note("admit_health_read");
        match self.failure {
            Some(_) => Ok(()),
            None => Err(NativeReadError::Stopping),
        }
    }

    fn health(
        &self,
        _caller: Caller,
    ) -> impl Future<Output = Result<Value, NativeReadError>> + Send + 'static {
        self.refuse("health")
    }

    fn write(
        &self,
        caller: Caller,
        work: WriteWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        let storage = self.storage.clone();
        let refused = self.refuse("write");
        let gate = self.peer_write_gate.clone();
        async move {
            if let Some(gate) = gate {
                gate.0.notify_one();
                gate.1.notified().await;
            }
            match storage {
                Some(storage) => storage
                    .retained_write(caller, Lane::Entities, None)
                    .attempt(work)
                    .await
                    .map_err(NativeReadError::Store),
                None => refused.await,
            }
        }
    }

    fn pause_goal(
        &self,
        _caller: Caller,
        _goal: String,
        _expected: Option<orch_core::store::Revision>,
        _key: Option<(String, String)>,
    ) -> impl Future<Output = super::goal_transitions::PauseReply> + Send + 'static {
        self.note("pause_goal");
        let scripted = self
            .pause
            .lock()
            .expect("the fixture log is uncontended")
            .take();
        let refusal = self
            .failure
            .map_or(NativeReadError::Stopping, |failure| failure());
        std::future::ready(scripted.unwrap_or(Err(refusal)))
    }

    fn cancel_task(
        &self,
        _caller: Caller,
        _request: CancelTask,
    ) -> impl Future<Output = Result<TaskCancelled, NativeReadError>> + Send + 'static {
        self.refuse("cancel_task")
    }

    fn stop_agent(
        &self,
        _caller: Caller,
        _agent: String,
        _work: WriteWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        self.refuse("stop_agent")
    }

    fn open_staging(&self, _caller: &Caller) -> Result<Staging, NativeReadError> {
        self.note("open_staging");
        if self
            .sealed_staging
            .load(std::sync::atomic::Ordering::SeqCst)
        {
            return Err(NativeReadError::Stopping);
        }
        if let Some((scratch, _data)) = &self.scratch {
            return Ok(scratch.clone());
        }
        Err(self
            .failure
            .map_or(NativeReadError::Stopping, |failure| failure()))
    }

    fn check_attachment_names(
        &self,
        caller: Caller,
        names: Vec<String>,
        work: AttachedWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        let storage = self.storage.clone();
        let refusal = self.refuse("check_attachment_names");
        async move {
            match storage {
                Some(storage) => Ok(storage
                    .retained_write(caller, Lane::Entities, None)
                    .check_attachment_names(names, work)
                    .await?),
                None => refusal.await,
            }
        }
    }

    fn publish_attachments(
        &self,
        _caller: Caller,
        _files: Vec<(String, Vec<u8>)>,
    ) -> impl Future<Output = Result<PublishedAttachments, NativeReadError>> + Send + 'static {
        self.refuse("publish_attachments")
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
        let storage = self.storage.clone();
        let exclusion = self.peer_attachment_exclusion.clone();
        let refusal = self.refuse("publish_sources");
        async move {
            match (storage, exclusion) {
                (Some(storage), Some(exclusion)) => Ok(publish(&storage, caller, &exclusion)),
                _ => refusal.await,
            }
        }
    }

    fn write_attached(
        &self,
        caller: Caller,
        files: PublishedAttachments,
        work: AttachedWork,
        custody: Box<dyn orch_engine::container::AttachmentCustody>,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        let storage = self.storage.clone();
        let enabled = self.peer_attachment_exclusion.is_some();
        let refusal = self.refuse("write_attached");
        async move {
            let Some(storage) = storage.filter(|_| enabled) else {
                return refusal.await;
            };
            let attempt = storage
                .retained_write(caller, Lane::Entities, None)
                .attempt_attached(files, work)
                .await?;
            assert!(attempt.result.is_ok(), "the test attachment must settle");
            custody.settled(true);
            Ok(attempt)
        }
    }

    fn expire_context(
        &self,
        _caller: Caller,
        _now: String,
    ) -> impl Future<Output = Result<(usize, Option<NativeReadError>), NativeReadError>> + Send + 'static
    {
        self.refuse("expire_context")
    }
}

impl Host for Refusing {
    fn remote_files(&self) -> orch_infra::storage::remote::FileRemoteStore {
        never("remote_files")
    }

    async fn remote_status_files(&self) -> FileRemoteStore {
        let (paths, projection) = self
            .remote_status_projection
            .as_ref()
            .expect("remote status reached the host projection");
        projection.arrive_and_wait().await;
        FileRemoteStore::new(paths.clone())
    }

    fn process(&self) -> DaemonProcess {
        DaemonProcess {
            pid: 4242,
            started_at: "2026-01-01T00:00:00.000Z".into(),
        }
    }

    fn status(&self) -> DaemonStatus {
        let path = |text: &str| WirePath::new(text).expect("an invented path");
        DaemonStatus {
            pid: 4242,
            project_root: path("/invented"),
            socket: path("/invented/orch.sock"),
            protocol: 3,
            binary: "test".into(),
            instance: "daemon_1".into(),
            executable: path("/invented/orch"),
            started_at: "2026-01-01T00:00:00.000Z".into(),
            dispatch: DispatchState {
                dispatch_on: false,
                batch_active: false,
            },
            running_tasks: Vec::new(),
            sessions: 1,
            session_cap: 64,
            busy_rejections: 0,
            ownership: OwnershipStatus::Held,
            removed_env: Vec::new(),
        }
    }

    fn global_config(
        &self,
    ) -> impl Future<Output = orch_core::Result<orch_domain::GlobalConfig>> + Send {
        self.note("global_config");
        let file = self.global_config_file.clone();
        let sample = self.bootstrap_sample;
        async move {
            if let Some(store) = file {
                return orch_core::storage::GlobalConfigStore::read(&store).await;
            }
            match sample {
                Some(_) => Ok(orch_domain::default_global_config()),
                None => Err(orch_core::Error::other("no host preferences")),
            }
        }
    }

    fn global_config_store(&self) -> Result<FileGlobalConfigStore, ErrorBody> {
        self.note("global_config_store");
        if self
            .discovery_work
            .as_ref()
            .is_some_and(|work| work.is_sealed())
        {
            return Err(ErrorBody::new(
                ErrorCode::ShuttingDown,
                "daemon is shutting down",
                Execution::NotExecuted,
            ));
        }
        self.global_config_file.clone().ok_or_else(|| {
            ErrorBody::new(
                ErrorCode::General,
                "no host preferences",
                Execution::NotExecuted,
            )
        })
    }

    fn discovery_work(&self) -> Option<Arc<SpawnWork>> {
        self.discovery_work.clone()
    }

    fn on_lock_would_block(&self, lock_path: &Path) {
        if let Some(signal) = self
            .lock_would_block
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
        {
            signal.signal(lock_path);
        }
    }

    fn prepare_barrier(&self) -> Option<Arc<TestBarrier>> {
        self.prepare_barrier
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn pre_handoff_barrier(&self) -> Option<Arc<TestBarrier>> {
        self.pre_handoff_barrier
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone()
    }

    fn discovery(&self) -> Result<Arc<dyn DiscoveryRuntime>, ErrorBody> {
        self.note("discovery");
        Err(ErrorBody::new(
            ErrorCode::General,
            "no host discovery runtime",
            Execution::NotExecuted,
        ))
    }

    async fn doctor(&self) -> Result<DoctorReport, ErrorBody> {
        self.note("doctor");
        Ok(DoctorReport {
            checks: Vec::new(),
            adapters_ready: 1,
            adapters_total: 1,
        })
    }

    fn disk_sampler(&self) -> impl FnMut(DiskSubject) -> DiskSample + Send + 'static {
        self.note("disk_sampler");
        let available = if self.disk_below_floor {
            Some(1)
        } else {
            self.scratch.as_ref().map(|_| 1 << 40)
        };
        move |_| -> DiskSample {
            let available_bytes = available.unwrap_or_else(|| never("disk_sampler"));
            Box::pin(std::future::ready(Ok(FilesystemSpace {
                available_bytes,
                total_bytes: 1 << 41,
            })))
        }
    }

    fn task_ids(&self) -> Arc<dyn IdGenerator> {
        if self.scratch.is_none() {
            never::<()>("task_ids");
        }
        Arc::new(orch_infra::ids::NanoIdGenerator)
    }

    fn staging(&self) -> Arc<StagingChanges> {
        Arc::clone(&self.staging)
    }

    async fn set_dispatch(
        &self,
        _caller: &Caller,
        _setting: &DispatchSetArgs,
    ) -> Result<DispatchState, ErrorBody> {
        self.note("set_dispatch");
        Err(ErrorBody::new(
            ErrorCode::General,
            "no invented switch",
            Execution::NotExecuted,
        ))
    }

    fn peer_paths(&self) -> Paths {
        Paths::new(
            self.remotes
                .as_ref()
                .expect("peer work needs an invented project"),
        )
    }

    fn remote_registry(&self) -> FileRemoteStore {
        let root = self
            .remotes
            .as_deref()
            .expect("a registry operation needs an invented project root");
        FileRemoteStore::new(Paths::new(root))
    }

    fn registration_note(&self) -> orch_engine::peer_facade::RegistrationNote {
        Box::new(|_| {})
    }

    async fn remove_remote(
        &self,
        _caller: Caller,
        _alias: String,
        assume_stopped: bool,
        edit: RegistryEdit,
    ) -> Result<RemoveAnswer, NativeReadError> {
        match self.associated {
            Some(associated) => {
                self.note(if assume_stopped {
                    "remove_remote_assumed_stopped"
                } else {
                    "remove_remote"
                });
                if associated {
                    return Ok(RemoveAnswer::Unconfirmed(vec!["run_held".into()]));
                }
                Ok(match edit(Box::new(|_| true)).await {
                    Ok(()) => RemoveAnswer::Removed,
                    Err(error) => RemoveAnswer::Edit(error),
                })
            }
            None => self.refuse("remove_remote").await,
        }
    }

    async fn stop(&self) -> Result<StopOutcome, ErrorBody> {
        self.note("stop");
        Err(ErrorBody::new(
            ErrorCode::General,
            "no invented stop",
            Execution::NotExecuted,
        ))
    }

    fn log_authority(&self, authenticated: &Authenticated, served: &Served<'_>) -> LogAuthority {
        let local_owner = matches!(authenticated.caller.principal, Principal::Owner { .. })
            && authenticated.lease.is_none()
            && served.lease.is_none();
        LogAuthority {
            lease: None,
            authenticated: local_owner,
            now_ms: served.now_ms,
        }
    }
}

/// Run one request of the invented owner through the router over `refusing`.
async fn run_refused(refusing: &Refusing, operation: &str, args: &str) -> Result<Reply, ErrorBody> {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    run_in(project, refusing, operation, args).await
}

/// [`run_refused`] in a project the caller made.
async fn run_in(
    project: &str,
    refusing: &Refusing,
    operation: &str,
    args: &str,
) -> Result<Reply, ErrorBody> {
    run_frame(project, refusing, frame(operation, args)).await
}

pub(super) async fn run_frame(
    project: &str,
    refusing: &Refusing,
    request: RequestFrame3,
) -> Result<Reply, ErrorBody> {
    run_frame_with_cancellation(project, refusing, request, false).await
}

pub(super) async fn run_frame_with_cancellation(
    project: &str,
    refusing: &Refusing,
    request: RequestFrame3,
    cancelled: bool,
) -> Result<Reply, ErrorBody> {
    run_frame_on(
        project,
        refusing,
        request,
        cancelled,
        Arc::new(OperationBoundary::new()),
    )
    .await
}

/// [`run_frame`] over a boundary that keeps every commit publication, returned
/// with the reply: what the change told the subscribers, and whether it did.
pub(super) async fn run_frame_observed(
    project: &str,
    refusing: &Refusing,
    request: RequestFrame3,
) -> (Result<Reply, ErrorBody>, Vec<CommitRecord>) {
    let records = Arc::new(Mutex::new(Vec::new()));
    let captured = Arc::clone(&records);
    let boundary = Arc::new(OperationBoundary::new());
    boundary.set_publisher(Some(Arc::new(move |publication| {
        if let Publication::Commit(record) = publication {
            captured
                .lock()
                .expect("the fixture record is uncontended")
                .push(record.clone());
        }
    })));
    let reply = run_frame_on(project, refusing, request, false, boundary).await;
    let records = records
        .lock()
        .expect("the fixture record is uncontended")
        .clone();
    (reply, records)
}

async fn run_frame_on(
    project: &str,
    refusing: &Refusing,
    request: RequestFrame3,
    cancelled: bool,
    boundary: Arc<OperationBoundary>,
) -> Result<Reply, ErrorBody> {
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };
    let mut base = session(CallerKind::Cli, SessionMode::Normal);
    base.event_output = Some(crate::hub::EventOutput::new(Arc::new(
        tokio::sync::Semaphore::new(1),
    )));
    let hub = Hub::default();
    let observations = Mutex::new(Observations::new());
    let next = AtomicU64::new(1);
    let connection = Connection::bind(
        &base,
        owner(&base, project),
        &hub,
        &observations,
        &next,
        "invented",
    )
    .expect("the owner is bound to the fixture session");
    let call = connection.call(facts, &boundary, request, None);
    if cancelled {
        call.context()
            .cancelled
            .store(true, std::sync::atomic::Ordering::Relaxed);
    }
    call.run(refusing, refusing).await
}

#[tokio::test]
async fn task_read_returns_the_sequence_of_its_priority_snapshot() {
    use orch_core::store::EntityKind;
    use orch_domain::Task;
    use serde_json::json;
    use tokio::sync::oneshot;

    async fn update_priority(storage: &SqliteStorage, caller: Caller, priority: i64) {
        storage
            .transaction(caller, Lane::Entities, move |unit| {
                let row = unit.get(EntityKind::Task, "tsk_1")?.expect("seed task");
                let Entity::Task(mut task) = row.entity else {
                    panic!("expected a task");
                };
                task.priority = priority;
                unit.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .expect("commit the priority change");
    }

    fn assert_read(reply: Result<Reply, ErrorBody>, priority: i64, sequence: u64) {
        let Reply::Read(reply) = reply.expect("task.get succeeds") else {
            panic!("expected a read reply");
        };
        let wire = terminal(Answer::Read(Ok(reply)));
        assert_eq!(wire["ok"]["priority"], priority, "{wire}");
        assert_eq!(wire["commit_seq"], sequence, "{wire}");
    }

    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let mut runtime = with_database(root.path());
    let storage = runtime.storage.clone().expect("an invented database");
    let task: Task = serde_json::from_value(json!({
        "id": "tsk_1", "title": "Invented task", "description": "", "status": "todo",
        "priority": 3, "created_at": "2026-01-01T00:00:00.000Z",
        "updated_at": "2026-01-01T00:00:00.000Z", "attempts": 0, "max_attempts": 3
    }))
    .expect("an invented task");
    storage
        .transaction(owner_of(project), Lane::Entities, move |unit| {
            unit.create(Entity::Task(Box::new(task)))?;
            Ok(())
        })
        .await
        .expect("seed task");

    let boundary = Arc::new(OperationBoundary::new());
    let first_sequence = {
        let (settled, wait_for_commit) = oneshot::channel();
        *runtime.before_snapshot.lock().expect("fixture barrier") = Some(wait_for_commit);
        let read = run_frame_on(
            project,
            &runtime,
            frame("task.get", r#"{"id":"tsk_1"}"#),
            false,
            boundary.clone(),
        );
        tokio::pin!(read);
        let (entered, holding_boundary) = oneshot::channel();
        let (commit, allowed_to_commit) = oneshot::channel();
        let writer = tokio::spawn({
            let boundary = boundary.clone();
            let storage = storage.clone();
            let caller = owner_of(project);
            async move {
                boundary
                    .run(true, async {
                        entered.send(()).expect("reader is waiting");
                        allowed_to_commit.await.expect("allow the priority change");
                        update_priority(&storage, caller, 1).await;
                    })
                    .await
            }
        });
        holding_boundary
            .await
            .expect("the writer holds the boundary");
        // Poll while the writer owns the boundary. The old router sampled 0
        // here and reached the blocked snapshot opener.
        tokio::select! {
            biased;
            _ = &mut read => panic!("the read cannot finish before the commit"),
            () = std::future::ready(()) => {}
        }
        commit.send(()).expect("allow the priority change");
        let updated = writer.await.expect("the priority writer settled");
        assert_eq!(updated.commit_seq, 1);
        settled.send(()).expect("the read will open its snapshot");

        assert_read(read.await, 1, updated.commit_seq);
        updated.commit_seq
    };

    // WAL also allows a later commit while the reader holds its first
    // snapshot. The reply must retain the ordinal of that pinned view.
    let pinned = TestBarrier::new();
    runtime.after_snapshot = Some(pinned.clone());
    let read = run_frame_on(
        project,
        &runtime,
        frame("task.get", r#"{"id":"tsk_1"}"#),
        false,
        boundary.clone(),
    );
    let later_write = async {
        pinned.wait_arrived().await;
        let written = boundary
            .run(true, update_priority(&storage, owner_of(project), 4))
            .await;
        pinned.release();
        written.commit_seq
    };
    let (earlier, later) = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::join!(read, later_write)
    })
    .await
    .expect("a pinned snapshot does not hold the writer boundary");
    assert_eq!(later, 2);
    assert_read(earlier, 1, first_sequence);
    storage.close().await.expect("close invented database");
}

#[tokio::test]
async fn owner_reads_retired_in_the_sqlite_queue_refuse_before_project_rows() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("fixture path is UTF-8");
    let mut runtime = with_database(root.path());
    let storage = runtime.storage.clone().expect("invented SQLite database");
    let before_rows = TestBarrier::new();
    runtime.before_hydration = Some(before_rows.clone());
    let runtime = Arc::new(runtime);
    let daemon = daemon_over(project, owner_of(project), &runtime);
    let operations = [
        ("task.get", r#"{"id":"tsk_queued"}"#),
        ("agent.get", r#"{"id":"agt_queued@invented"}"#),
        ("remote.status", "{}"),
        ("ui.bootstrap", "{}"),
        ("state.get", "{}"),
        ("status.get", "{}"),
        ("daemon.status", "{}"),
        ("team.list", r#"{"with_count":true}"#),
        ("run.events", r#"{"run_id":"run_queued"}"#),
        ("run.events_tail", r#"{"run_id":"run_queued","count":1}"#),
        (
            "task.attachment.read",
            r#"{"task_id":"tsk_queued","filename":"queued.txt"}"#,
        ),
    ];

    for (name, args) in operations {
        let mut occupied = Vec::new();
        for _ in 0..StorageOptions::default().read_connections {
            occupied.push(
                storage
                    .read(owner_of(project))
                    .await
                    .expect("occupy a reader"),
            );
        }
        let (base, _channel) = joined_session();
        let mut connection = requests::bind(&base, &daemon).expect("bind the owner");
        let mut read = joined::Requests::accept(&mut connection, frame(name, args));
        tokio::select! {
            biased;
            _ = &mut read => panic!("{name} answered while every reader was occupied"),
            () = std::future::ready(()) => {}
        }
        let boundary_probe = daemon.boundary.run(false, std::future::ready(()));
        tokio::select! {
            biased;
            _ = boundary_probe => panic!("{name} did not reach the snapshot queue"),
            () = std::future::ready(()) => {}
        }
        joined::Requests::retire(&mut connection);
        drop(occupied);
        let answer = tokio::time::timeout(Duration::from_secs(10), async {
            tokio::select! {
                answer = read => answer,
                () = before_rows.wait_arrived() => panic!("{name} reached project rows"),
            }
        })
        .await
        .expect("the retired queued read settles");
        assert!(
            matches!(
                answer,
                Answer::Read(Err(error))
                    if error.code == ErrorCode::Conflict
                        && error.execution == Execution::NotExecuted
                        && error.message.as_str() == "request cancelled before execution"
            ),
            "{name}"
        );
    }
    let retired = Arc::new(std::sync::atomic::AtomicBool::new(true));
    let skipped = super::runtime::with_snapshot_sequence(&daemon.boundary, retired, |_, pin| {
        runtime.read(
            owner_of(project),
            super::runtime::when_pinned::<()>(pin, |_| {
                panic!("a retired lent snapshot must never enter its project row callback")
            }),
        )
    })
    .await
    .expect("SQLite supplied a pinned view")
    .expect_err("the pin check fenced the row callback");
    assert_eq!(skipped.code, ErrorCode::Conflict);
    assert_eq!(skipped.execution, Execution::NotExecuted);
    storage.close().await.expect("close invented database");
}

#[tokio::test]
async fn remote_status_keeps_its_pinned_sequence_while_host_projection_waits() {
    use orch_core::store::EntityKind;

    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let mut runtime = with_database(root.path());
    let storage = runtime.storage.clone().expect("an invented database");
    let projection = TestBarrier::new();
    runtime.remote_status_projection = Some((Paths::new(root.path()), projection.clone()));
    let boundary = Arc::new(OperationBoundary::new());

    let earlier = boundary
        .run(true, async {
            storage
                .transaction(owner_of(project), Lane::Entities, |unit| {
                    unit.create(Entity::Config(ConfigEntry {
                        key: "peer.listen".into(),
                        value: r#""127.0.0.1:7690""#.into(),
                    }))?;
                    let mut task = orch_core::test_support::make_task();
                    task.id = "tsk_status_witness".into();
                    unit.create(Entity::Task(Box::new(task)))?;
                    Ok(())
                })
                .await
                .expect("seed the project's listen setting");
        })
        .await;
    assert_eq!(earlier.commit_seq, 1);

    let status = run_frame_on(
        project,
        &runtime,
        frame("remote.status", "{}"),
        false,
        boundary.clone(),
    );
    tokio::pin!(status);
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            _ = &mut status => panic!("status returned before entering host projection"),
            () = projection.wait_arrived() => {}
        }
    })
    .await
    .expect("status reaches host projection after settling its snapshot");

    let change = boundary.run(true, async {
        storage
            .transaction(owner_of(project), Lane::Entities, |unit| {
                let row = unit
                    .get(EntityKind::Task, "tsk_status_witness")?
                    .expect("seeded task");
                let Entity::Task(mut task) = row.entity else {
                    panic!("expected a task");
                };
                task.priority = 1;
                unit.update(Entity::Task(task), row.revision)?;
                Ok(())
            })
            .await
            .expect("commit the independent task change");
    });
    let written = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            _ = &mut status => panic!("status returned before the write settled"),
            written = change => written,
        }
    })
    .await
    .expect("the write settles while host projection is pending");
    assert_eq!(written.commit_seq, 2);

    projection.release();
    let Reply::Read(reply) = status.await.expect("remote.status succeeds") else {
        panic!("expected a read reply");
    };
    let wire = terminal(Answer::Read(Ok(reply)));
    assert_eq!(wire["ok"]["listen_configured"], "127.0.0.1:7690", "{wire}");
    assert_eq!(wire["commit_seq"], earlier.commit_seq, "{wire}");
    storage.close().await.expect("close invented database");
}

const HYDRATION_TASK: &str = "tsk_hydration";
const HYDRATION_RUN: &str = "run_hydration";
const EVENT_BLOB_BYTES: usize = orch_infra::blob::INLINE_TEXT_MAX_BYTES + 1;

#[tokio::test]
async fn joined_events_release_the_write_boundary_before_hydration() {
    let wire =
        read_while_an_edit_commits(frame("run.events", r#"{"run_id":"run_hydration"}"#)).await;
    let payload = wire["ok"][0]["data"]
        .as_str()
        .expect("the event contains its text");
    assert_eq!(payload.len(), EVENT_BLOB_BYTES);
    assert!(payload.bytes().all(|byte| byte == b'e'));
    assert_eq!(wire["ok"].as_array().expect("events array").len(), 1);
}

#[tokio::test]
async fn joined_attachment_releases_the_write_boundary_before_hydration() {
    let wire = read_while_an_edit_commits(frame(
        "task.attachment.read",
        r#"{"task_id":"tsk_hydration","filename":"pin.txt"}"#,
    ))
    .await;
    assert_eq!(wire["ok"]["filename"], "pin.txt", "{wire}");
    assert_eq!(wire["ok"]["data_base64"], "cGlubmVk", "{wire}");
}

#[tokio::test]
async fn joined_team_page_releases_the_write_boundary_before_its_first_scan() {
    let wire = read_while_an_edit_commits(frame("team.list", r#"{"with_count":true}"#)).await;
    assert_eq!(wire["ok"]["items"], serde_json::json!([]), "{wire}");
    assert_eq!(wire["ok"]["total"], 0, "{wire}");
}

async fn read_while_an_edit_commits(request: RequestFrame3) -> Value {
    use orch_core::store::EntityKind;
    use orch_domain::{Team, TeamStatus};

    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let mut runtime = with_database(root.path());
    let storage = runtime.storage.clone().expect("invented SQLite database");
    let pause = TestBarrier::new();
    runtime.before_hydration = Some(pause.clone());
    let runtime = Arc::new(runtime);
    let daemon = daemon_over(project, owner_of(project), &runtime);
    let boundary = &daemon.boundary;
    let seed = boundary
        .run(true, async {
            storage
                .transaction(owner_of(project), Lane::Entities, |unit| {
                    let mut task = orch_core::test_support::make_task();
                    task.id = HYDRATION_TASK.into();
                    task.priority = 3;
                    unit.create(Entity::Task(Box::new(task)))?;
                    Ok(())
                })
                .await
                .expect("seed the task");
            seed_read_payloads(&runtime, &storage, project).await;
        })
        .await;
    assert_eq!(seed.commit_seq, 1);

    let (base, _channel) = joined_session();
    let mut connection = requests::bind(&base, &daemon).expect("bind the owner");
    let mut read = joined::Requests::accept(&mut connection, request);
    tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            _ = &mut read => panic!("the read returned before the post-pin pause"),
            () = pause.wait_arrived() => {}
        }
    })
    .await
    .expect("SQLite acknowledges the pin before hydration");
    joined::Requests::retire(&mut connection);

    let edit = boundary.run(true, async {
        storage
            .transaction(owner_of(project), Lane::Entities, |unit| {
                let row = unit
                    .get(EntityKind::Task, HYDRATION_TASK)?
                    .expect("seed task");
                let Entity::Task(mut task) = row.entity else {
                    panic!("expected a task");
                };
                task.priority = 1;
                unit.update(Entity::Task(task), row.revision)?;
                unit.create(Entity::Team(Box::new(Team {
                    id: "team_later".into(),
                    name: "Later team".into(),
                    description: None,
                    status: TeamStatus::Active,
                    members: Vec::new(),
                    task_pool: Vec::new(),
                    lead_agent_id: "agt_invented".into(),
                    created_at: "2026-01-01T00:00:00Z".into(),
                    updated_at: "2026-01-01T00:00:00Z".into(),
                    config: Default::default(),
                })))?;
                Ok(())
            })
            .await
            .expect("commit the task edit and Team row");
    });
    let written = tokio::time::timeout(Duration::from_secs(10), async {
        tokio::select! {
            _ = &mut read => panic!("the read returned before the edit committed"),
            written = edit => written,
        }
    })
    .await
    .expect("the independent edit settles while hydration is paused");
    assert_eq!(written.commit_seq, 2);

    pause.release();
    let Answer::Read(Ok(reply)) = read.await else {
        panic!("retirement after the pin check must preserve the read");
    };
    let wire = terminal(Answer::Read(Ok(reply)));
    assert_eq!(wire["commit_seq"], seed.commit_seq, "{wire}");
    storage.close().await.expect("close invented database");
    wire
}

async fn seed_read_payloads(runtime: &Refusing, storage: &SqliteStorage, project: &str) {
    use orch_core::store::events::SequencedEvent;
    use orch_domain::{RunEvent, RunEventType};
    use orch_infra::blob::{BlobReferences, DiskBlobStore};
    use orch_infra::sqlite::{ConnectionRole, Synchronous, open_connection};

    // Install a synthetic fence and attachment in this fixture only.
    let lineage = {
        let (_, directory) = runtime.scratch.as_ref().expect("invented data directory");
        let disk = DiskBlobStore::open(directory.root()).expect("invented blob store");
        let mut writer = open_connection(directory, ConnectionRole::Writer, Synchronous::Normal)
            .expect("fixture writer");
        let mut unit = writer.transaction().expect("fixture seed transaction");
        BlobReferences::new(&disk, project)
            .store_attachment(&mut unit, HYDRATION_TASK, "pin.txt", b"pinned", 0)
            .expect("seed the attachment");
        let lineage: String = unit
            .query_row(
                "SELECT value FROM daemon_config WHERE key = 'lineage'",
                [],
                |row| row.get(0),
            )
            .expect("fixture lineage");
        let now = 1_767_225_600_000_i64;
        assert_eq!(
            unit.execute(
                "INSERT INTO leases (project_id, task_id, run_id, agent_id, worker_id,
                                     epoch, lineage, state, granted_at, renewed_at, expires_at)
                 VALUES (?1, ?2, ?3, 'agt_invented', 'local_worker',
                         1, ?4, 'active', ?5, ?5, ?6)",
                (
                    project,
                    HYDRATION_TASK,
                    HYDRATION_RUN,
                    &lineage,
                    now,
                    now + 1_000
                ),
            )
            .expect("seed the invented fence"),
            1,
        );
        unit.commit().expect("commit the fixture seed");
        lineage
    };
    storage
        .transaction(owner_of(project), Lane::Events, move |unit| {
            unit.append_events(
                HYDRATION_RUN,
                &lineage,
                1,
                &[SequencedEvent {
                    seq: 1,
                    event: RunEvent {
                        timestamp: "2026-01-01T00:00:00Z".into(),
                        event_type: RunEventType::AgentOutput,
                        data: serde_json::json!("e".repeat(EVENT_BLOB_BYTES)),
                    },
                }],
            )?;
            unit.release_lease(HYDRATION_TASK, &lineage, 1)?;
            Ok(())
        })
        .await
        .expect("seed the event and release the fixture fence");
}

#[tokio::test]
async fn joined_router_reads_bootstrap_through_the_retirement_answer_and_stops_at_its_failure() {
    let refusing = Refusing::default();
    let error = run_refused(&refusing, "ui.bootstrap", "{}")
        .await
        .expect_err("a runtime that is stopping gives no bootstrap read");
    assert_eq!(error.execution, Execution::NotExecuted);
    // The project read waits for its retirement. Nothing after it, neither the
    // saved switch nor the host preferences, is read once it failed.
    assert_eq!(refusing.calls(), ["read_retired"]);
}

const READ_FAILURE_CASES: &[(&str, &str, &str)] = &[
    ("task.list", "{}", "read"),
    ("remote.status", "{}", "read"),
    ("team.list", "{}", "team_page"),
    ("run.events", r#"{"run_id":"run_hydration"}"#, "events"),
    (
        "run.events_tail",
        r#"{"run_id":"run_hydration","count":2}"#,
        "events",
    ),
    (
        "task.attachment.read",
        r#"{"task_id":"tsk_hydration","filename":"pin.txt"}"#,
        "attachment",
    ),
    ("ui.bootstrap", "{}", "read_retired"),
];

#[tokio::test]
async fn joined_router_answers_not_executed_for_each_read_a_stopping_runtime_refuses() {
    for &(operation, args, seam) in READ_FAILURE_CASES {
        let refusing = Refusing::default();
        let error = run_refused(&refusing, operation, args)
            .await
            .expect_err("a stopping runtime gives no read");
        assert_eq!(error.execution, Execution::NotExecuted, "{operation}");
        assert_eq!(refusing.calls(), [seam], "{operation}");
    }
}

/// What the engine answers when the retirement receipt of an admitted read is
/// lost: an uncategorised store failure, which no joined read handler maps to
/// `NotExecuted` by itself.
pub(super) fn lost_receipt() -> NativeReadError {
    NativeReadError::Store(StoreError::Backend(orch_core::Error::other(
        "snapshot retirement unanswered",
    )))
}

type Failure = fn() -> NativeReadError;

/// A categorised store failure, which carries a hint.
fn unavailable_store() -> NativeReadError {
    NativeReadError::Store(StoreError::Backend(orch_core::Error::other(
        "storage_unavailable: the invented pool is closed",
    )))
}

#[tokio::test]
async fn joined_router_answers_not_executed_for_a_read_that_failed_after_admission() {
    let cases: [(Failure, ErrorCode, Option<&str>); 2] = [
        (lost_receipt, ErrorCode::General, None),
        (
            unavailable_store,
            ErrorCode::StorageUnavailable,
            Some("restart the daemon"),
        ),
    ];
    for (failure, code, hint) in cases {
        for &(operation, args, seam) in READ_FAILURE_CASES {
            let refusing = Refusing::failing(failure);
            let error = run_refused(&refusing, operation, args)
                .await
                .expect_err("a read that failed after admission gives no reply");
            assert_eq!(error.execution, Execution::NotExecuted, "{operation}");
            // The code, the text and the hint are those of the shared classifier.
            assert_eq!(error.code, code, "{operation}");
            assert_eq!(
                error.hint.as_ref().map(|hint| hint.as_str()),
                hint,
                "{operation}"
            );
            // Nothing after the failed read ran: neither the saved switch nor
            // the host preferences were read.
            assert_eq!(refusing.calls(), [seam], "{operation}");
        }
    }
}

#[test]
fn a_failed_host_read_of_a_read_route_keeps_its_text_and_is_not_executed() {
    let failed = crate::ops::service_error(orch_core::Error::other("no host preferences"));
    assert_eq!(failed.execution, Execution::Unknown);
    let expected = ErrorBody {
        execution: Execution::NotExecuted,
        ..failed.clone()
    };
    for route in [
        Route::Bootstrap,
        Route::DaemonStatus,
        Route::Read,
        Route::Status,
    ] {
        let error =
            read_not_executed(route, Err(failed.clone())).expect_err("a failed read stays failed");
        assert_eq!(error, expected, "{route:?}");
    }
    // A control or a change keeps the certainty it was given.
    for route in [
        Route::DispatchSet,
        Route::Dispatch,
        Route::Stop,
        Route::Change(Change::Context),
    ] {
        let error = read_not_executed(route, Err(failed.clone()))
            .expect_err("a failed control stays failed");
        assert_eq!(error, failed, "{route:?}");
    }
}

/// Every read operation of the catalogue, with arguments that decode and the
/// route that answers it.
const READS: &[(&str, &str, Route)] = &[
    ("status.get", "{}", Route::Status),
    ("state.get", "{}", Route::Status),
    ("ui.bootstrap", "{}", Route::Bootstrap),
    ("task.list", "{}", Route::Read),
    ("task.get", r#"{"id":"tsk_1"}"#, Route::Read),
    ("task.definition.get", r#"{"id":"tsk_1"}"#, Route::Read),
    (
        "task.attachment.read",
        r#"{"task_id":"tsk_1","filename":"invented.png"}"#,
        Route::Attachment,
    ),
    ("agent.list", "{}", Route::Read),
    ("agent.get", r#"{"id":"agt_1"}"#, Route::Read),
    ("agent.definition.get", r#"{"id":"agt_1"}"#, Route::Read),
    ("goal.list", "{}", Route::Read),
    ("goal.get", r#"{"id":"goal_1"}"#, Route::Read),
    ("goal.tasks", r#"{"id":"goal_1"}"#, Route::Read),
    ("goal.progress", r#"{"id":"goal_1"}"#, Route::Read),
    ("message.inbox", r#"{"agent_id":"agt_1"}"#, Route::Read),
    ("message.list", "{}", Route::Read),
    ("context.get", r#"{"key":"invented"}"#, Route::Read),
    ("context.list", "{}", Route::Read),
    ("team.list", "{}", Route::TeamPage),
    ("team.get", r#"{"id":"team_1"}"#, Route::Read),
    ("team.for_agent", r#"{"agent_id":"agt_1"}"#, Route::Read),
    ("config.get", r#"{"key":"project.name"}"#, Route::Read),
    ("config.definition.get", "{}", Route::Read),
    (
        "config.global.get",
        r#"{"key":"invented"}"#,
        Route::GlobalRead,
    ),
    ("config.global.show", "{}", Route::GlobalRead),
    ("config.prompt_mode.get", "{}", Route::Read),
    ("run.list", "{}", Route::Read),
    ("run.get", r#"{"id":"run_1"}"#, Route::Read),
    ("run.events", r#"{"run_id":"run_1"}"#, Route::Events),
    (
        "run.events_tail",
        r#"{"run_id":"run_1","count":1}"#,
        Route::Events,
    ),
    ("run.history", "{}", Route::Read),
    ("run.timings", "{}", Route::Read),
    ("logs.follow", "{}", Route::LogsFollow),
    ("daemon.status", "{}", Route::DaemonStatus),
    ("remote.list", "{}", Route::RegistryRead),
    ("remote.status", "{}", Route::RemoteStatus),
    ("doctor.run", "{}", Route::Doctor),
    ("models.catalog", "{}", Route::CatalogueRead),
    ("catalog.agents", "{}", Route::EmbeddedCatalogue),
    ("catalog.templates", "{}", Route::EmbeddedCatalogue),
    ("org.list", "{}", Route::EmbeddedCatalogue),
    ("org.template.list", "{}", Route::CatalogueRead),
    (
        "org.template.show",
        r#"{"selector":{}}"#,
        Route::CatalogueRead,
    ),
    (
        "org.template.definition.get",
        r#"{"selector":{}}"#,
        Route::CatalogueRead,
    ),
    (
        "org.template.agent.list",
        r#"{"selector":{}}"#,
        Route::CatalogueRead,
    ),
    (
        "org.template.agent.definition.get",
        r#"{"selector":{},"agent":"invented"}"#,
        Route::CatalogueRead,
    ),
    ("update.check", "{}", Route::EmbeddedCatalogue),
];

/// What a failing runtime and host are asked for, in order, by a read route.
/// Exhaustive, so that a new route must say how it fails.
fn seams(route: Route) -> &'static [&'static str] {
    match route {
        Route::Read | Route::PeerAgentRead | Route::RemoteStatus => &["read"],
        Route::TeamPage => &["team_page"],
        Route::Events => &["events"],
        Route::Attachment => &["attachment"],
        Route::Status => &["read_active"],
        Route::Bootstrap => &["read_retired"],
        // A failed running view is marked unreadable, so the saved switch is
        // not read and the health sample is what fails.
        Route::DaemonStatus => &["read_active", "health"],
        Route::Doctor => &["admit_health_read", "doctor", "health"],
        Route::LogsFollow => &["follow_events"],
        Route::GlobalRead => &["global_config"],
        Route::CatalogueRead => &["discovery"],
        // The build's own catalogues ask nothing of either.
        Route::EmbeddedCatalogue | Route::RegistryRead => &[],
        Route::Change(_)
        | Route::Staging
        | Route::SessionControl
        | Route::DispatchSet
        | Route::Dispatch
        | Route::Stop
        | Route::RegistryWrite
        | Route::HostWrite
        | Route::TemplateWrite
        | Route::OrgDeploy => {
            unreachable!("{route:?} is not a read route")
        }
    }
}

#[test]
fn joined_router_read_table_names_every_read_of_the_catalogue() {
    let mut listed: Vec<&str> = READS.iter().map(|(operation, ..)| *operation).collect();
    let mut catalogued: Vec<&str> = CATALOGUE
        .iter()
        .filter(|(_, class)| *class == OpClass::Read)
        .map(|(operation, _)| *operation)
        .collect();
    listed.sort();
    catalogued.sort();
    assert_eq!(listed, catalogued);

    for (operation, args, expected) in READS {
        let routed = route(&frame(operation, args).req).expect("the read has a route");
        assert_eq!(routed, *expected, "{operation}");
        assert!(routed.is_read(), "{operation}");
    }
}

#[tokio::test]
async fn joined_router_answers_not_executed_for_every_read_that_fails() {
    for failure in [lost_receipt as Failure, unavailable_store] {
        // What the shared classifier answers, with only the execution changed.
        let expected = ErrorBody {
            execution: Execution::NotExecuted,
            ..native_error(failure())
        };
        for &(operation, args, routed) in READS {
            let root = tempfile::tempdir().expect("a new invented project");
            let project = root.path().to_str().expect("the fixture path is UTF-8");
            let refusing = Refusing {
                remotes: Some(root.path().into()),
                ..Refusing::failing(failure)
            };
            let reply = run_in(project, &refusing, operation, args).await;
            if !routed.checks_cancellation() {
                let error = reply.expect_err("the route is dormant");
                assert_eq!(error.code, ErrorCode::General, "{operation}");
                assert_eq!(error.execution, Execution::NotExecuted, "{operation}");
                assert!(refusing.calls().is_empty(), "{operation}");
                continue;
            }
            if matches!(routed, Route::EmbeddedCatalogue | Route::RegistryRead) {
                // No seam can fail this route, so its failure is put to the
                // boundary which the route's reply passes.
                reply.expect("neither a catalogue nor the registry needs the runtime");
                let error = read_not_executed(routed, Err(native_error(failure())))
                    .expect_err("a failed read stays failed");
                assert_eq!(error, expected, "{operation}");
            } else if routed == Route::GlobalRead {
                let error = reply.expect_err("a failed global config read gives no reply");
                let host_failed =
                    crate::ops::service_error(orch_core::Error::other("no host preferences"));
                assert_eq!(
                    error,
                    ErrorBody {
                        execution: Execution::NotExecuted,
                        ..host_failed
                    },
                    "{operation}"
                );
            } else if routed == Route::CatalogueRead {
                let error = reply.expect_err("a failed catalogue read gives no reply");
                assert_eq!(
                    error,
                    ErrorBody::new(
                        ErrorCode::General,
                        "no host discovery runtime",
                        Execution::NotExecuted,
                    ),
                    "{operation}"
                );
            } else {
                let error = reply.expect_err("a failed read gives no reply");
                assert_eq!(error, expected, "{operation}");
            }
            assert_eq!(refusing.calls(), seams(routed), "{operation}");
        }
    }
}

#[tokio::test]
async fn joined_router_samples_bootstrap_only_after_host_preferences_are_read() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let data = DataDir::acquire(&root.path().join("data"), &holder).expect("a new data directory");
    let storage = Arc::new(
        SqliteStorage::open(Arc::new(data), StorageOptions::default()).expect("a new database"),
    );
    let seeding = Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    };
    storage
        .transaction(seeding, Lane::Entities, |unit| {
            for (key, value) in [
                ("project.name", r#""invented""#),
                ("defaults.agent.adapter", r#""claude""#),
                ("defaults.agent.prompt_mode", r#""normal""#),
            ] {
                unit.create(Entity::Config(ConfigEntry {
                    key: key.into(),
                    value: value.into(),
                }))?;
            }
            Ok(())
        })
        .await
        .expect("the settings a bootstrap reads are stored");

    let refusing = Refusing {
        storage: Some(Arc::clone(&storage)),
        ..Refusing::default()
    };
    let error = run_in(project, &refusing, "ui.bootstrap", "{}")
        .await
        .expect_err("the host preferences cannot be read");
    let failed = crate::ops::service_error(orch_core::Error::other("no host preferences"));
    assert_eq!(
        error,
        ErrorBody {
            execution: Execution::NotExecuted,
            ..failed
        }
    );
    assert_eq!(
        refusing.calls(),
        ["read_retired", "saved_dispatch", "global_config"]
    );
    let readable = Refusing {
        storage: Some(Arc::clone(&storage)),
        bootstrap_sample: Some(orch_engine::joined_controls::Sample {
            dispatch_on: false,
            batch_active: false,
        }),
        ..Refusing::default()
    };
    let Reply::Read(reply) = run_in(project, &readable, "ui.bootstrap", "{}")
        .await
        .expect("readable bootstrap")
    else {
        panic!("bootstrap returns a read reply");
    };
    let line = reply.lines().next().expect("one bootstrap frame");
    let frame: serde_json::Value = serde_json::from_slice(&line).expect("decode the frame");
    assert_eq!(frame["ok"]["dispatch_on"], false);
    assert_eq!(
        readable.calls(),
        [
            "read_retired",
            "saved_dispatch",
            "global_config",
            "dispatch_sample"
        ]
    );
    storage.close().await.expect("the fixture database closes");
}

/// A session front with the real router, supplied with copy work by the fixture.
pub(in crate::ops::authorization) fn copy_front(
    root: &Path,
    project: &str,
    workspaces_below_floor: bool,
    backup: impl Fn(Caller) -> CopyAnswer<String, BackupRefused> + Send + Sync + 'static,
    export: impl Fn(Caller, PathBuf) -> CopyAnswer<ExportReport, ExportRefused> + Send + Sync + 'static,
) -> Arc<dyn JoinedSessions> {
    let mut facts = fixture_facts(
        root,
        Box::new(|| Box::pin(async { panic!("a copy does not run probes") })),
        Arc::new(crate::composition::StopControl::new()),
    );
    if workspaces_below_floor {
        facts.disk = Arc::new(|subject| {
            let available_bytes = match subject {
                DiskSubject::DataDirectory => 1 << 40,
                DiskSubject::ProjectWorkspaces { .. } => 1,
            };
            Box::pin(std::future::ready(Ok(FilesystemSpace {
                available_bytes,
                total_bytes: 1 << 41,
            })))
        });
    }
    let clock: Arc<dyn orch_core::clock::Clock> = Arc::new(orch_infra::clock::SystemClock);
    Arc::new(host::Front {
        project: project.into(),
        runtime: Arc::new(Refusing {
            backup: Some(Box::new(backup)),
            export: Some(Box::new(export)),
            ..Refusing::default()
        }),
        metrics: None,
        host: Arc::new(host::JoinedHost::new(facts, clock.clone())),
        hub: Arc::default(),
        observations: Arc::default(),
        next_subscription: Arc::new(AtomicU64::new(1)),
        instance: "invented".into(),
        boundary: Arc::new(OperationBoundary::new()),
        clock,
    })
}

/// The daemon's side of a connection over `refusing`, serving `project` for a
/// caller the daemon authenticated as `caller`.
pub(super) fn daemon_over(
    project: &str,
    caller: Caller,
    refusing: &Arc<Refusing>,
) -> requests::Daemon<Refusing, Refusing> {
    requests::Daemon {
        project: project.into(),
        caller,
        runtime: Arc::clone(refusing),
        metrics: None,
        host: Arc::clone(refusing),
        hub: Arc::default(),
        observations: Arc::default(),
        next_subscription: Arc::new(AtomicU64::new(1)),
        instance: "invented".into(),
        boundary: Arc::new(OperationBoundary::new()),
        clock: Arc::new(orch_infra::clock::SystemClock),
    }
}

pub(super) fn owner_of(project: &str) -> Caller {
    Caller {
        project: project.into(),
        principal: Principal::Owner {
            identity: "owner".into(),
        },
    }
}

pub(super) fn joined_session() -> (OpContext, joined::Channel) {
    let connection = session(CallerKind::Cli, SessionMode::Normal);
    joined::open(
        connection.session,
        Peer {
            uid: None,
            pid: None,
        },
    )
}

/// The terminal line of an answer.
pub(super) fn terminal(answer: Answer) -> Value {
    let line = match answer {
        Answer::Change(line) => line,
        Answer::Read(Ok(reply)) => reply.lines().last().expect("a reply has a line"),
        Answer::Read(Err(error)) => {
            return serde_json::json!({ "err": error });
        }
    };
    serde_json::from_slice(&line).expect("a reply line is JSON")
}

fn sendable<T: Send>(_: &T) {}

/// Compile check only: composition's runtime, the adapter over the weak request
/// handle, fits a connection.
#[expect(dead_code, reason = "composition has no entry until T24")]
fn the_weak_handle_runtime_binds(
    base: &OpContext,
    daemon: &requests::Daemon<super::runtime::HandleRuntime, Refusing>,
) {
    let _ = requests::bind(base, daemon);
}

/// Everything a served connection writes for `frames`, sent before it starts.
async fn served(
    daemon: &requests::Daemon<Refusing, Refusing>,
    frames: &[&str],
    stopping: bool,
) -> Vec<Value> {
    let (client, stream) = tokio::io::duplex(64 * 1024);
    let (read, write) = tokio::io::split(stream);
    let (mut from_daemon, mut to_daemon) = tokio::io::split(client);
    for frame in frames {
        to_daemon
            .write_all(format!("{frame}\n").as_bytes())
            .await
            .expect("the frame fits the pipe");
    }
    let (drain, draining) = tokio::sync::watch::channel(stopping);
    let session = session(CallerKind::Cli, SessionMode::Normal).session;
    let serving = requests::serve(
        FrameReader::new(BufReader::new(read)),
        write,
        session,
        Peer {
            uid: None,
            pid: None,
        },
        draining,
        daemon,
    );
    // Composition spawns each connection.
    sendable(&serving);
    let receiving = async {
        let mut lines = BufReader::new(&mut from_daemon).lines();
        let mut received = Vec::new();
        // One answer for each frame, then the peer is gone.
        while !stopping && received.len() < frames.len() {
            let line = lines
                .next_line()
                .await
                .expect("the reply is readable")
                .expect("each frame is answered");
            received.push(serde_json::from_str(&line).expect("a reply line is JSON"));
        }
        if !stopping {
            to_daemon.shutdown().await.expect("the peer closes");
        }
        while let Some(line) = lines.next_line().await.expect("the stream is readable") {
            received.push(serde_json::from_str(&line).expect("a reply line is JSON"));
        }
        received
    };
    let (served, received) = tokio::time::timeout(Duration::from_secs(30), async {
        tokio::join!(serving, receiving)
    })
    .await
    .expect("the connection ends");
    served.expect("the connection is bound");
    drop(drain);
    received
}

const LIST: &str = r#"{"id":1,"req":{"op":"task.list","args":{}}}"#;
pub(super) const SET: &str =
    r#"{"id":2,"req":{"op":"context.set","args":{"key":"invented","value":"example"}}}"#;

#[tokio::test]
async fn a_joined_connection_is_the_caller_the_daemon_authenticated() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");

    let refusing = Arc::new(Refusing::default());
    let daemon = daemon_over(project, owner_of(project), &refusing);
    let replies = served(&daemon, &[LIST], false).await;
    assert_eq!(replies.len(), 1, "{replies:?}");
    assert_eq!(replies[0]["id"], 1);
    assert_eq!(replies[0]["err"]["execution"], "not_executed");
    assert_eq!(refusing.calls(), ["read"]);

    // The same request and the same declared CLI session, for a record of
    // another project.
    let refusing = Arc::new(Refusing::default());
    let daemon = daemon_over(project, owner_of("another"), &refusing);
    let replies = served(&daemon, &[LIST], false).await;
    assert_eq!(replies.len(), 1, "{replies:?}");
    assert_eq!(replies[0]["err"]["code"], "not_permitted");
    assert_eq!(replies[0]["err"]["execution"], "not_executed");
    assert!(refusing.calls().is_empty());
}

#[tokio::test]
async fn a_joined_connection_of_a_stopping_daemon_takes_no_request() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let refusing = Arc::new(Refusing::default());
    let daemon = daemon_over(project, owner_of(project), &refusing);
    // Admission has closed (R139): each request is refused under its own id.
    let replies = served(&daemon, &[LIST, SET], true).await;
    assert_eq!(replies.len(), 2, "{replies:?}");
    for (reply, id) in replies.iter().zip([1, 2]) {
        assert_eq!(reply["id"], id, "{reply}");
        assert_eq!(reply["err"]["code"], "shutting_down", "{reply}");
        assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    }
    assert!(refusing.calls().is_empty());
}

#[tokio::test]
async fn a_joined_cancel_reaches_a_change_that_has_not_started() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    for cancel in [false, true] {
        let refusing = Arc::new(Refusing::default());
        let daemon = daemon_over(project, owner_of(project), &refusing);
        let (base, _channel) = joined_session();
        let mut requests =
            requests::bind(&base, &daemon).expect("the owner is bound to the session");

        // Nothing has polled the change when the cancel is accepted.
        let change = joined::Requests::accept(&mut requests, decoded(SET));
        assert_eq!(
            daemon
                .observations
                .lock()
                .expect("the fixture registry is uncontended")
                .keys()
                .copied()
                .collect::<Vec<_>>(),
            [(base.session_id, decoded(SET).id)],
        );
        if cancel {
            let answer = joined::Requests::accept(
                &mut requests,
                decoded(r#"{"id":3,"req":{"op":"request.cancel","args":{"id":2}}}"#),
            )
            .await;
            assert_eq!(terminal(answer)["id"], 3);
        }
        let reply = terminal(change.await);
        assert_eq!(reply["id"], 2);
        assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
        if cancel {
            assert_eq!(reply["err"]["code"], "conflict", "{reply}");
            assert!(refusing.calls().is_empty());
        } else {
            assert_eq!(refusing.calls(), ["write"]);
        }
        assert!(
            daemon
                .observations
                .lock()
                .expect("the fixture registry is uncontended")
                .is_empty()
        );
    }
}

#[tokio::test]
async fn a_lost_joined_connection_cancels_what_it_had_not_started() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let refusing = Arc::new(Refusing::default());
    let daemon = daemon_over(project, owner_of(project), &refusing);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("the owner is bound to the session");

    let change = joined::Requests::accept(&mut requests, decoded(SET));
    joined::Requests::retire(&mut requests);
    assert!(
        daemon
            .observations
            .lock()
            .expect("the fixture registry is uncontended")
            .is_empty()
    );
    let reply = terminal(change.await);
    assert_eq!(reply["err"]["code"], "conflict", "{reply}");
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    assert!(refusing.calls().is_empty());

    // Its controls went with it.
    let answer = joined::Requests::accept(
        &mut requests,
        decoded(r#"{"id":3,"req":{"op":"request.cancel","args":{"id":2}}}"#),
    )
    .await;
    assert_eq!(terminal(answer)["err"]["code"], "not_permitted");
}

#[tokio::test]
async fn a_cancelled_or_retired_read_or_switch_hands_nothing_out() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let composed = READS
        .iter()
        .copied()
        .filter(|(_, _, routed)| routed.checks_cancellation())
        .chain([("dispatch.set", r#"{"dispatch":"off"}"#, Route::DispatchSet)]);
    for (operation, args, routed) in composed {
        // The control, then the two ways a request is called off before its
        // first poll.
        for called_off in [None, Some("cancel"), Some("retire")] {
            let refusing = Arc::new(Refusing {
                remotes: Some(root.path().into()),
                ..Refusing::failing(lost_receipt)
            });
            let daemon = daemon_over(project, owner_of(project), &refusing);
            let (base, _channel) = joined_session();
            let mut requests =
                requests::bind(&base, &daemon).expect("the owner is bound to the session");
            let work = joined::Requests::accept(&mut requests, frame(operation, args));
            match called_off {
                Some("cancel") => {
                    let answer = joined::Requests::accept(
                        &mut requests,
                        decoded(r#"{"id":3,"req":{"op":"request.cancel","args":{"id":1}}}"#),
                    )
                    .await;
                    assert_eq!(terminal(answer)["id"], 3);
                }
                Some(_) => joined::Requests::retire(&mut requests),
                None => {}
            }
            let reply = terminal(work.await);
            if called_off.is_some() {
                assert_eq!(reply["err"]["code"], "conflict", "{operation} {reply}");
                assert_eq!(
                    reply["err"]["execution"], "not_executed",
                    "{operation} {reply}"
                );
                assert!(refusing.calls().is_empty(), "{operation} {called_off:?}");
            } else {
                let expected = match routed {
                    Route::DispatchSet => &["set_dispatch"][..],
                    _ => seams(routed),
                };
                assert_eq!(refusing.calls(), expected, "{operation}");
                assert_ne!(reply["err"]["code"], "conflict", "{operation} {reply}");
            }
        }
    }
}

#[tokio::test]
async fn a_retired_connection_does_not_call_off_a_stop() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let refusing = Arc::new(Refusing::default());
    let daemon = daemon_over(project, owner_of(project), &refusing);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("the owner is bound to the session");
    let stop = joined::Requests::accept(&mut requests, frame("daemon.stop", "{}"));
    joined::Requests::retire(&mut requests);
    assert_eq!(terminal(stop.await)["err"]["code"], "general");
    assert_eq!(refusing.calls(), ["stop"]);
}

/// A refusing runtime with real scratch under the invented project `root`.
pub(super) fn with_scratch(root: &std::path::Path) -> Refusing {
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let data = Arc::new(
        DataDir::acquire(&root.join("data"), &holder).expect("hold invented data directory"),
    );
    let scratch = Staging::recover(&data).expect("prepare invented scratch");
    Refusing {
        scratch: Some((scratch, data)),
        remotes: Some(root.into()),
        ..Refusing::default()
    }
}

pub(super) fn with_database(root: &std::path::Path) -> Refusing {
    let mut host = with_scratch(root);
    let (_, directory) = host.scratch.as_ref().expect("invented scratch");
    host.storage = Some(Arc::new(
        SqliteStorage::open(Arc::clone(directory), StorageOptions::default())
            .expect("invented database"),
    ));
    host
}

enum PolicyWriteTarget<'a> {
    Row(orch_core::store::EntityKind, &'static str),
    Global(&'static str),
    TemplateText(&'a std::path::Path, &'static str),
}

impl PolicyWriteTarget<'_> {
    async fn read(
        &self,
        snapshot: &dyn orch_core::store::ReadSnapshot,
        global: &FileGlobalConfigStore,
    ) -> Value {
        use orch_core::storage::GlobalConfigStore;
        use serde_json::json;

        match *self {
            Self::Row(kind, key) => {
                let row = snapshot.get(kind, key).await.expect("read the target row");
                match row.map(|row| row.entity) {
                    Some(Entity::Config(entry)) => {
                        serde_json::from_str(&entry.value).expect("stored setting is JSON")
                    }
                    Some(Entity::Task(task)) => json!(task.title),
                    Some(Entity::Agent(agent)) => json!(agent.name),
                    Some(Entity::Context(entry)) => json!(entry.value),
                    None => Value::Null,
                    Some(other) => panic!("unexpected target row: {other:?}"),
                }
            }
            Self::Global(pointer) => {
                let config = global.read().await.expect("read private global settings");
                serde_json::to_value(config)
                    .expect("encode global settings")
                    .pointer(pointer)
                    .expect("global setting exists")
                    .clone()
            }
            Self::TemplateText(path, text) => match tokio::fs::read_to_string(path).await {
                Ok(document) => json!(document.contains(text)),
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => json!(false),
                Err(error) => panic!("read invented template: {error}"),
            },
        }
    }
}

#[tokio::test]
async fn unrelated_settings_and_definitions_preserve_preapproval() {
    use PolicyWriteTarget::{Global, Row, TemplateText};
    use orch_core::store::EntityKind::{Agent, Config, Context, Task};
    use orch_core::test_support::{make_agent, make_task};
    use serde_json::json;

    const TASK: &str = "tsk_policy_fixture";
    const AGENT: &str = "agt_policy_fixture";
    const MODE: &str = "defaults.agent.prompt_mode";
    let definition = |kind: &str, document: Value| json!({"kind": kind, "input": inline(document)});

    for on in [false, true] {
        let root = tempfile::tempdir().expect("an invented project");
        let project = root.path().to_str().expect("the fixture path is UTF-8");
        let global = FileGlobalConfigStore::at(root.path().join("host/global.yml"));
        let mut fixture = with_database(root.path());
        fixture.global_config_file = Some(global.clone());
        let host = Arc::new(fixture);
        let storage = host.storage.as_ref().expect("the fixture has a database");
        let caller = owner_of(project);
        let before = storage
            .transaction(caller.clone(), Lane::Entities, move |unit| {
                let mut task = make_task();
                task.id = TASK.into();
                unit.create(Entity::Task(Box::new(task)))?;
                let mut agent = make_agent();
                agent.id = AGENT.into();
                agent.config.command = Some("unused-fixture-command".into());
                unit.create(Entity::Agent(Box::new(agent)))?;
                unit.create(Entity::Config(ConfigEntry {
                    key: "preapproval".into(),
                    value: on.to_string(),
                }))
            })
            .await
            .expect("seed definitions and policy independently of the router");

        let daemon = daemon_over(project, caller.clone(), &host);
        let (base, _channel) = joined_session();
        let mut requests = requests::bind(&base, &daemon).expect("bind the invented owner");

        for (name, args, message) in [
            (
                "config.set",
                json!({"key": "preapproval", "value": (!on).to_string()}),
                "preapproval",
            ),
            (
                "config.definition.apply",
                json!({"definition": definition("patch", json!({"preapproval": !on}))}),
                "preapproval",
            ),
            (
                "config.definition.apply",
                json!({"definition": definition("update", json!({"preapproval": !on}))}),
                "preapproval",
            ),
            (
                "config.global.set",
                json!({"key": "preapproval", "value": (!on).to_string()}),
                "unknown global config key",
            ),
        ] {
            let reply = upload_call(&mut requests, name, args).await;
            let snapshot = storage.read(caller.clone()).await.expect("fresh snapshot");
            let after = snapshot
                .get(Config, "preapproval")
                .await
                .expect("policy row");
            assert_eq!(after.as_ref(), Some(&before), "{name}, preapproval={on}");
            assert_eq!(reply["err"]["code"], "invalid_arguments", "{name}: {reply}");
            assert_eq!(reply["err"]["execution"], "not_executed", "{name}: {reply}");
            assert!(
                reply["err"]["message"]
                    .as_str()
                    .is_some_and(|text| text.contains(message)),
                "{name}: {reply}"
            );
        }

        let template = invented_template();
        let selector = json!({"template_dir": WirePath::new(template.path()).expect("a path")});
        let org_file = template.path().join("org.yml");
        let lead_file = template.path().join("agents/lead.yml");
        let helper_file = template.path().join("agents/helper.yml");

        for (name, mut args, upload, targets) in [
            (
                "config.set",
                json!({"key": "project.name", "value": "preapproval"}),
                None,
                vec![(Row(Config, "project.name"), json!("preapproval"))],
            ),
            (
                "config.definition.apply",
                json!({"definition": definition("patch", json!({
                    "project": {"name": "preapproval in a patch"}
                }))}),
                None,
                vec![(Row(Config, "project.name"), json!("preapproval in a patch"))],
            ),
            (
                "config.definition.apply",
                json!({"definition": definition("update", json!({
                    "project": {"name": "preapproval in an update"},
                    "scheduling": {"max_concurrent_agents": 7}
                }))}),
                None,
                vec![
                    (
                        Row(Config, "project.name"),
                        json!("preapproval in an update"),
                    ),
                    (Row(Config, "run_cap"), json!(7)),
                ],
            ),
            (
                "config.prompt_mode.set",
                json!({"mode": "eco"}),
                None,
                vec![(Row(Config, MODE), json!("eco"))],
            ),
            (
                "config.prompt_mode.toggle",
                json!({}),
                None,
                vec![(Row(Config, MODE), json!("normal"))],
            ),
            (
                "config.global.set",
                json!({"key": "palette", "value": "ocean"}),
                None,
                vec![(Global("/tui/palette"), json!("ocean"))],
            ),
            (
                "ui.preferences.patch",
                json!({"activity_filter": "errors"}),
                None,
                vec![(Global("/tui/activity_filter"), json!("errors"))],
            ),
            (
                "state.complete_onboarding",
                json!({}),
                None,
                vec![(Row(Config, "onboarding_completed"), json!(true))],
            ),
            (
                "remote.listen",
                json!({"enabled": true}),
                None,
                vec![(Row(Config, "peer.listen"), json!("127.0.0.1:7690"))],
            ),
            (
                "task.definition.apply",
                json!({"id": TASK, "definition": definition("patch", json!({
                    "title": "Task mentions preapproval"
                }))}),
                None,
                vec![(Row(Task, TASK), json!("Task mentions preapproval"))],
            ),
            (
                "agent.definition.apply",
                json!({"id": AGENT, "definition": definition("patch", json!({
                    "name": "Agent mentions preapproval"
                }))}),
                None,
                vec![(Row(Agent, AGENT), json!("Agent mentions preapproval"))],
            ),
            (
                "config.definition.apply",
                config_transfer(&Value::Null),
                Some(json!({"project": {"name": "preapproval in an upload"}})),
                vec![(
                    Row(Config, "project.name"),
                    json!("preapproval in an upload"),
                )],
            ),
            (
                "task.definition.apply",
                json!({"id": TASK, "definition": config_transfer(&Value::Null)["definition"]}),
                Some(json!({"title": "Task upload mentions preapproval"})),
                vec![(Row(Task, TASK), json!("Task upload mentions preapproval"))],
            ),
            (
                "agent.definition.apply",
                json!({"id": AGENT, "definition": config_transfer(&Value::Null)["definition"]}),
                Some(json!({"name": "Agent upload mentions preapproval"})),
                vec![(
                    Row(Agent, AGENT),
                    json!("Agent upload mentions preapproval"),
                )],
            ),
            (
                "org.template.definition.apply",
                json!({"selector": selector, "definition": definition("patch", json!({
                    "description": "Template mentions preapproval"
                }))}),
                None,
                vec![(
                    TemplateText(&org_file, "Template mentions preapproval"),
                    json!(true),
                )],
            ),
            (
                "org.template.agent.definition.apply",
                json!({"selector": selector, "agent": "lead", "definition": definition("patch", json!({
                    "role": "Template agent mentions preapproval"
                }))}),
                None,
                vec![(
                    TemplateText(&lead_file, "Template agent mentions preapproval"),
                    json!(true),
                )],
            ),
            (
                "org.template.agent.add",
                json!({"selector": selector, "input": inline(json!({
                    "name": "helper", "role": "New member mentions preapproval"
                }))}),
                None,
                vec![(
                    TemplateText(&helper_file, "New member mentions preapproval"),
                    json!(true),
                )],
            ),
            (
                "context.set",
                json!({"key": "preapproval", "value": (!on).to_string()}),
                None,
                vec![(Row(Context, "preapproval"), json!((!on).to_string()))],
            ),
            (
                "context.delete",
                json!({"key": "preapproval"}),
                None,
                vec![(Row(Context, "preapproval"), Value::Null)],
            ),
        ] {
            if let Some(document) = upload {
                args["definition"]["input"]["input_transfer"] =
                    upload_bytes(&mut requests, document.to_string().as_bytes()).await;
            }
            // Check that a successful no-op would fail this row even on the second policy pass.
            let snapshot = storage.read(caller.clone()).await.expect("fresh snapshot");
            for (target, expected) in &targets {
                assert_ne!(
                    &target.read(snapshot.as_ref(), &global).await,
                    expected,
                    "{name}: {args}"
                );
            }
            drop(snapshot);

            let reply = upload_call(&mut requests, name, args.clone()).await;
            let snapshot = storage.read(caller.clone()).await.expect("fresh snapshot");
            let after = snapshot
                .get(Config, "preapproval")
                .await
                .expect("policy row");
            assert_eq!(
                after.as_ref(),
                Some(&before),
                "{name}, preapproval={on}: {args}"
            );
            assert!(reply.get("ok").is_some(), "{name}: {reply}");
            for (target, expected) in targets {
                assert_eq!(
                    target.read(snapshot.as_ref(), &global).await,
                    expected,
                    "{name}: {args}"
                );
            }
        }
        drop(requests);
        storage.close().await.expect("close the invented store");
    }
}

#[test]
fn document_and_clipboard_staging_are_routed() {
    for (operation, args) in [
        (
            "transfer.begin",
            r#"{"purpose":"clipboard_image","total_bytes":8}"#,
        ),
        (
            "transfer.begin",
            r#"{"purpose":"document","total_bytes":8}"#,
        ),
        (
            "attachment.stage_image",
            r#"{"input_transfer":"tok_invented","format":"png"}"#,
        ),
    ] {
        assert_eq!(
            route(&frame(operation, args).req).expect("composed"),
            Route::Staging,
            "{operation}"
        );
    }
}

#[tokio::test]
async fn text_transfer_still_has_no_consumer() {
    assert_dormant(
        "transfer.begin",
        r#"{"purpose":"text","total_bytes":8}"#,
        "joined text transfers have no consumer",
    )
    .await;
}

pub(super) async fn assert_dormant(operation: &str, args: &str, reason: &str) {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };
    let session = session(CallerKind::Cli, SessionMode::Normal);
    let request = frame(operation, args);
    let denied = admit_route(&facts, &session, None, &request)
        .expect_err("authorization comes before the dormant reply");
    assert_eq!(denied.code, ErrorCode::NotPermitted, "{operation}");
    assert_eq!(denied.execution, Execution::NotExecuted, "{operation}");

    let refusing = Refusing::default();
    for cancelled in [false, true] {
        let error = run_frame_with_cancellation(project, &refusing, request.clone(), cancelled)
            .await
            .expect_err("a dormant route gives no reply");
        assert_eq!(
            error,
            ErrorBody::new(
                ErrorCode::General,
                &format!("{operation} is not available: {reason}"),
                Execution::NotExecuted,
            ),
            "{operation} cancelled={cancelled}"
        );
        assert!(refusing.calls().is_empty(), "{operation}");
    }
}

pub(super) fn change_error(reply: Reply) -> ErrorBody {
    let Reply::Change(line) = reply else {
        panic!("expected the change reply envelope");
    };
    serde_json::from_slice::<orch_proto::v3::response::ErrFrame3>(&line)
        .expect("the change refusal decodes")
        .err
}

#[tokio::test]
async fn ordinary_sources_require_an_authenticated_owner_using_cli_or_mcp() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let source = WirePath::new(root.path().join("invented.txt")).expect("an invented path");
    let args = serde_json::json!({"title": "invented", "attachments": [source]}).to_string();
    for (kind, reached) in [
        (CallerKind::Cli, true),
        (CallerKind::Mcp, true),
        (CallerKind::Web, false),
        (CallerKind::Tui, false),
        (CallerKind::Agent, true),
    ] {
        let data = tempfile::tempdir().expect("a new invented data directory");
        let mut refusing = with_scratch(data.path());
        let (_, directory) = refusing.scratch.as_ref().expect("the invented scratch");
        let storage = Arc::new(
            SqliteStorage::open(directory.clone(), StorageOptions::default())
                .expect("open invented storage for attachment preflight"),
        );
        refusing.storage = Some(storage.clone());
        let facts = Served {
            project,
            lease: None,
            now_ms: 0,
        };
        let mut base = session(kind, SessionMode::Normal);
        base.event_output = Some(crate::hub::EventOutput::new(Arc::new(
            tokio::sync::Semaphore::new(1),
        )));
        let hub = Hub::default();
        let observations = Mutex::new(Observations::new());
        let next = AtomicU64::new(1);
        let connection = Connection::bind(
            &base,
            owner(&base, project),
            &hub,
            &observations,
            &next,
            "invented",
        )
        .expect("bind the authenticated owner");
        let boundary = Arc::new(OperationBoundary::new());
        let call = connection.call(facts, &boundary, frame("task.create", &args), None);
        let reply = call.run(&refusing, &refusing).await;
        let calls = refusing.calls();
        assert_eq!(
            calls.contains(&"check_attachment_names"),
            reached,
            "{kind:?}: {calls:?}"
        );
        assert_eq!(
            calls.contains(&"publish_sources"),
            reached,
            "{kind:?}: {calls:?}"
        );
        assert!(
            !calls.contains(&"publish_attachments"),
            "{kind:?}: {calls:?}"
        );
        assert!(!calls.contains(&"write_attached"), "{kind:?}: {calls:?}");
        match reply {
            Ok(Reply::Change(line)) => {
                let reply: Value = serde_json::from_slice(&line).expect("a reply line is JSON");
                assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
            }
            Ok(Reply::Read(_)) => panic!("a task change is not a read"),
            Err(error) => assert_eq!(error.execution, Execution::NotExecuted, "{kind:?}"),
        }
        storage.close().await.expect("close invented storage");
    }
}

#[test]
fn a_task_with_agent_attribution_cannot_name_ordinary_sources() {
    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let connection = session(CallerKind::Agent, SessionMode::Normal);
    let lease = orch_core::store::leases::Lease {
        task: "tsk_one".into(),
        agent: "agt_one".into(),
        run: "run_one".into(),
        lineage: "invented".into(),
        epoch: 1,
        expires_at: 100,
    };
    let record = Authenticated {
        caller: Caller {
            project: project.into(),
            principal: Principal::Task {
                identity: "task".into(),
                task: lease.task.clone(),
                run: lease.run.clone(),
                lineage: lease.lineage.clone(),
                epoch: lease.epoch,
            },
        },
        session_id: connection.session_id,
        lease: Some(lease.clone()),
    };
    let facts = Served {
        project,
        lease: Some(&lease),
        now_ms: 0,
    };
    let request = frame(
        "task.create",
        r#"{"title":"invented","attachments":[{"utf8":"/invented/source"}]}"#,
    );
    let error = admit_route(&facts, &connection, Some(&record), &request)
        .expect_err("only the owner names sources");
    assert_eq!(error.code, ErrorCode::NotPermitted);
    assert_eq!(error.execution, Execution::NotExecuted);
}

#[tokio::test]
async fn a_retired_or_dropped_connection_leaves_no_staged_input() {
    for retire in [true, false] {
        let root = tempfile::tempdir().expect("a new invented project");
        let project = root.path().to_str().expect("the fixture path is UTF-8");
        let refusing = Arc::new(with_scratch(root.path()));
        let daemon = daemon_over(project, owner_of(project), &refusing);
        let (base, _channel) = joined_session();
        let mut requests = requests::bind(&base, &daemon).expect("the owner is bound");
        let begun = terminal(
            joined::Requests::accept(
                &mut requests,
                decoded(
                    r#"{"id":1,"req":{"op":"transfer.begin","args":{"purpose":"clipboard_image","total_bytes":8}}}"#,
                ),
            )
            .await,
        );
        let token = serde_json::from_value(begun["ok"]["token"].clone())
            .unwrap_or_else(|error| panic!("a transfer handle: {error}: {begun}"));
        let held = |staging: &StagingChanges| {
            staging
                .take_document(base.session_id, &token)
                .expect_err("an image is no document")
                .message
                .to_string()
        };
        let before = held(&refusing.staging);
        if retire {
            joined::Requests::retire(&mut requests);
        } else {
            drop(requests);
        }
        assert_ne!(held(&refusing.staging), before, "retire: {retire}");
    }
}

pub(super) async fn upload_call(
    requests: &mut impl joined::Requests,
    operation: &str,
    args: Value,
) -> Value {
    terminal(joined::Requests::accept(requests, frame(operation, &args.to_string())).await)
}

async fn begin_document(requests: &mut impl joined::Requests, total: usize) -> Value {
    upload_call(
        requests,
        "transfer.begin",
        serde_json::json!({"purpose": "document", "total_bytes": total}),
    )
    .await
}

pub(super) async fn upload_bytes(requests: &mut impl joined::Requests, bytes: &[u8]) -> Value {
    use base64::{Engine, engine::general_purpose::STANDARD};
    use orch_proto::frame::limits::MAX_CHUNK_BYTES;
    use serde_json::json;
    use sha2::{Digest, Sha256};

    let begun = begin_document(requests, bytes.len()).await;
    assert_eq!(begun["ok"]["sealed"], false, "{begun}");
    let token = &begun["ok"]["token"];
    assert!(token.is_string(), "{begun}");
    for (n, chunk) in bytes.chunks(MAX_CHUNK_BYTES).enumerate() {
        let reply = upload_call(
            requests,
            "transfer.chunk",
            json!({"token": token, "n": n, "data_base64": STANDARD.encode(chunk)}),
        )
        .await;
        assert!(reply.get("ok").is_some(), "{reply}");
    }
    let finished = upload_call(
        requests,
        "transfer.finish",
        json!({"token": token, "sha256": format!("{:x}", Sha256::digest(bytes))}),
    )
    .await;
    assert_eq!(finished["ok"]["sealed"], true, "{finished}");
    assert_eq!(&finished["ok"]["token"], token);
    token.clone()
}

fn config_transfer(token: &Value) -> Value {
    serde_json::json!({"definition": {"kind": "patch",
        "input": {"format": "json", "input_transfer": token}}})
}

pub(super) fn assert_upload_refusal(reply: &Value, message: &str) {
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    assert_eq!(reply["err"]["message"], message, "{reply}");
}

fn scratch_count(host: &Refusing) -> usize {
    let (scratch, _) = host.scratch.as_ref().expect("invented scratch");
    let (_, transfers) = scratch.namespaces().expect("open scratch paths");
    transfers.read_dir().expect("list transfers").count()
}

#[tokio::test]
async fn document_upload_is_bounded_and_retirement_removes_its_scratch() {
    use orch_proto::frame::limits::MAX_TRANSFER_BYTES;
    use serde_json::json;

    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let host = Arc::new(with_scratch(root.path()));
    let daemon = daemon_over(project, owner_of(project), &host);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("bind an invented owner");

    for total in [0, MAX_TRANSFER_BYTES + 1] {
        assert_upload_refusal(
            &begin_document(&mut requests, total).await,
            "transfer exceeds byte limit",
        );
    }
    let begun = begin_document(&mut requests, MAX_TRANSFER_BYTES).await;
    let token = &begun["ok"]["token"];
    assert!(token.is_string(), "{begun}");
    assert_eq!(scratch_count(&host), 1);
    assert_upload_refusal(
        &begin_document(&mut requests, 1).await,
        "transfer count limit reached",
    );
    let premature = upload_call(
        &mut requests,
        "config.definition.apply",
        config_transfer(token),
    )
    .await;
    assert_upload_refusal(&premature, "transfer is not sealed");
    let failed = upload_call(
        &mut requests,
        "transfer.chunk",
        json!({"token": token, "n": 1, "data_base64": "eA=="}),
    )
    .await;
    assert_upload_refusal(&failed, "invalid transfer chunk sequence or length");
    assert_eq!(scratch_count(&host), 0);

    let token = upload_bytes(&mut requests, b"{}").await;
    assert_eq!(scratch_count(&host), 1);
    let args = config_transfer(&token);
    let work = joined::Requests::accept(
        &mut requests,
        frame("config.definition.apply", &args.to_string()),
    );
    joined::Requests::retire(&mut requests);
    assert_eq!(scratch_count(&host), 0);
    assert_upload_refusal(&terminal(work.await), "request cancelled before execution");
    assert!(!host.calls().contains(&"write"));
}

#[tokio::test]
async fn config_upload_is_session_local_one_use_and_unkeyed() {
    use orch_core::store::EntityKind;
    use orch_proto::ops::args::MAX_DOCUMENT_BYTES;
    use serde_json::json;

    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let mut host = with_scratch(root.path());
    let (_, directory) = host.scratch.as_ref().expect("invented scratch");
    let storage = Arc::new(
        SqliteStorage::open(directory.clone(), StorageOptions::default())
            .expect("invented database"),
    );
    host.storage = Some(storage.clone());
    let host = Arc::new(host);
    let daemon = daemon_over(project, owner_of(project), &host);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("bind an invented owner");
    let (other, _channel) = joined_session();
    let mut second = requests::bind(&other, &daemon).expect("bind a second session");
    let readonly = session(CallerKind::Cli, SessionMode::ReadOnly);
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };

    let token = upload_bytes(&mut requests, br#"{"project":{"name":"fern"}}"#).await;
    let apply = config_transfer(&token);
    let denied = admit_route(
        &facts,
        &readonly,
        Some(&owner(&readonly, project)),
        &frame("config.definition.apply", &apply.to_string()),
    )
    .expect_err("read-only cannot apply configuration");
    assert_eq!(denied.code, ErrorCode::NotPermitted);
    assert_eq!(denied.execution, Execution::NotExecuted);
    let foreign = upload_call(&mut second, "config.definition.apply", apply.clone()).await;
    assert_upload_refusal(&foreign, "transfer does not exist or expired");
    let mut both = apply.clone();
    both["definition"]["input"]["document"] = json!("{}");
    let invalid = upload_call(&mut requests, "config.definition.apply", both).await;
    assert_upload_refusal(&invalid, "supply exactly one document or input_transfer");
    assert_eq!(scratch_count(&host), 1);
    assert!(!host.calls().contains(&"write"));

    let keyed = |op: &str, args: Value| {
        decoded(
            &json!({"id": 1, "key": "invented-change-key",
        "req": {"op": op, "args": args}})
            .to_string(),
        )
    };
    let context = json!({"key": "invented_setting", "value": "invented value"});
    let first = terminal(
        joined::Requests::accept(&mut requests, keyed("context.set", context.clone())).await,
    );
    assert!(first.get("ok").is_some(), "{first}");
    let replay =
        terminal(joined::Requests::accept(&mut requests, keyed("context.set", context)).await);
    assert_eq!(replay["replayed"], true, "{replay}");

    let request = keyed("config.definition.apply", apply.clone());
    assert!(request.effective_key().is_none());
    let reply = terminal(joined::Requests::accept(&mut requests, request).await);
    assert!(reply.get("ok").is_some(), "{reply}");
    assert_ne!(reply["replayed"], true, "{reply}");
    let snapshot = storage
        .read(owner_of(project))
        .await
        .expect("read persisted config");
    let row = snapshot
        .get(EntityKind::Config, "project.name")
        .await
        .expect("read the transferred row")
        .expect("the transferred row was stored");
    drop(snapshot);
    let Entity::Config(config) = row.entity else {
        panic!("expected a config row")
    };
    assert_eq!(config.value, r#""fern""#);
    assert_eq!(scratch_count(&host), 0);
    let repeat = upload_call(&mut requests, "config.definition.apply", apply).await;
    assert_upload_refusal(&repeat, "transfer does not exist or expired");

    let oversized = upload_bytes(&mut requests, &vec![b' '; MAX_DOCUMENT_BYTES + 1]).await;
    let reply = upload_call(
        &mut requests,
        "config.definition.apply",
        config_transfer(&oversized),
    )
    .await;
    assert_upload_refusal(&reply, "document exceeds 1 MiB");
    assert_eq!(scratch_count(&host), 0);

    // Lose the receipt after the real callback has entered and committed.
    let token = upload_bytes(&mut requests, br#"{"project":{"name":"willow"}}"#).await;
    let args = config_transfer(&token);
    let request = frame("config.definition.apply", &args.to_string());
    let change = AdmittedChange::admit(&facts, &base, Some(&owner(&base, project)), &request)
        .expect("the original session admits the change");
    let error = change
        .run_config_definition_transfer(&host.staging, |caller, work| async {
            storage
                .retained_write(caller, Lane::Entities, None)
                .attempt(work)
                .await
                .expect("the fixture has a receipt")
                .result
                .expect("the fixture committed the write");
            Err(lost_receipt())
        })
        .await
        .expect_err("the caller lost the receipt");
    assert_eq!(error.execution, Execution::Unknown);
    assert_eq!(scratch_count(&host), 0);
    let reply = upload_call(&mut requests, "config.definition.apply", args).await;
    assert_upload_refusal(&reply, "transfer does not exist or expired");
    storage.close().await.expect("close invented storage");
}

/// An invented template in its own temporary folder.
fn invented_template() -> tempfile::TempDir {
    let root = tempfile::tempdir().expect("a new invented template");
    std::fs::create_dir(root.path().join("agents")).expect("an agents folder");
    std::fs::write(
        root.path().join("org.yml"),
        r#"{"schema_version":1,"name":"invented","description":"before","lead":"lead"}"#,
    )
    .expect("an org file");
    std::fs::write(
        root.path().join("agents/lead.yml"),
        r#"{"name":"lead","role":"leads"}"#,
    )
    .expect("an agent file");
    root
}

fn inline(document: Value) -> Value {
    serde_json::json!({"format": "json", "document": document.to_string()})
}

fn uploaded(token: &Value) -> Value {
    serde_json::json!({"format": "json", "input_transfer": token})
}

#[test]
fn template_file_writes_are_routed_and_the_other_template_writes_are_not() {
    let selector = serde_json::json!({});
    let input = serde_json::json!({"format": "json", "document": "{}"});
    let definition = serde_json::json!({"kind": "patch", "input": input});
    for (operation, args) in [
        (
            "org.template.definition.apply",
            serde_json::json!({"selector": selector, "definition": definition}),
        ),
        (
            "org.template.agent.add",
            serde_json::json!({"selector": selector, "input": input}),
        ),
        (
            "org.template.agent.definition.apply",
            serde_json::json!({"selector": selector, "agent": "lead", "definition": definition}),
        ),
    ] {
        let request = frame(operation, &args.to_string());
        assert_eq!(
            route(&request.req).expect("composed"),
            Route::Change(Change::Template),
            "{operation}"
        );
    }
    for (operation, args) in [
        ("org.template.init", r#"{"name":"invented"}"#),
        (
            "org.template.agent.delete",
            r#"{"selector":{},"agent":"lead"}"#,
        ),
    ] {
        assert_eq!(
            route(&frame(operation, args).req).expect("routed to its refusal"),
            Route::TemplateWrite,
            "{operation}"
        );
    }
}

#[tokio::test]
async fn template_writes_take_inline_and_uploaded_documents_without_a_key_or_a_row() {
    use serde_json::json;

    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let template = invented_template();
    let selector = json!({"template_dir": WirePath::new(template.path()).expect("a path")});
    let file = |name: &str| std::fs::read_to_string(template.path().join(name));
    let host = Arc::new(with_scratch(root.path()));
    let daemon = daemon_over(project, owner_of(project), &host);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("bind an invented owner");
    let (other, _channel) = joined_session();
    let mut second = requests::bind(&other, &daemon).expect("bind a second session");

    // An agent from an upload, which only its own session can spend, once.
    let token = upload_bytes(&mut requests, br#"{"name":"helper","role":"helps"}"#).await;
    let add = json!({"selector": selector, "input": uploaded(&token)});
    let readonly = session(CallerKind::Cli, SessionMode::ReadOnly);
    let denied = admit_route(
        &Served {
            project,
            lease: None,
            now_ms: 0,
        },
        &readonly,
        Some(&owner(&readonly, project)),
        &frame("org.template.agent.add", &add.to_string()),
    )
    .expect_err("read-only cannot write a template");
    assert_eq!(denied.code, ErrorCode::NotPermitted);
    let foreign = upload_call(&mut second, "org.template.agent.add", add.clone()).await;
    assert_upload_refusal(&foreign, "transfer does not exist or expired");
    let added = upload_call(&mut requests, "org.template.agent.add", add.clone()).await;
    assert_eq!(added["ok"]["name"], "helper", "{added}");
    assert!(file("agents/helper.yml").is_ok());
    assert_eq!(scratch_count(&host), 0);
    let again = upload_call(&mut requests, "org.template.agent.add", add).await;
    assert_upload_refusal(&again, "transfer does not exist or expired");

    // A supplied key keeps nothing: the repeat runs and finds the member.
    let keyed = decoded(
        &json!({"id": 1, "key": "invented-change-key", "req": {
            "op": "org.template.agent.add", "args": {"selector": selector,
            "input": inline(json!({"name": "second", "role": "helps"}))}}})
        .to_string(),
    );
    assert!(keyed.effective_key().is_none());
    let first = terminal(joined::Requests::accept(&mut requests, keyed.clone()).await);
    assert!(first.get("ok").is_some(), "{first}");
    let repeat = terminal(joined::Requests::accept(&mut requests, keyed).await);
    assert_eq!(repeat["err"]["execution"], "not_executed", "{repeat}");
    assert_ne!(repeat["replayed"], true, "{repeat}");

    // A patch of the agent from an upload keeps its name.
    let token = upload_bytes(&mut requests, br#"{"role":"reviews"}"#).await;
    let patch = json!({"selector": selector, "agent": "helper",
        "definition": {"kind": "patch", "input": uploaded(&token)}});
    let patched = upload_call(&mut requests, "org.template.agent.definition.apply", patch).await;
    assert_eq!(patched["ok"]["role"], "reviews", "{patched}");
    assert!(
        file("agents/helper.yml")
            .expect("the member")
            .contains("reviews")
    );
    let renamed = json!({"selector": selector, "agent": "helper",
        "definition": {"kind": "patch", "input": inline(json!({"name": "renamed"}))}});
    let renamed = upload_call(
        &mut requests,
        "org.template.agent.definition.apply",
        renamed,
    )
    .await;
    assert_eq!(renamed["err"]["execution"], "not_executed", "{renamed}");

    // The org root: a stale digest writes nothing, a fresh patch does.
    let before = file("org.yml").expect("the org file");
    let mut org = json!({"selector": selector, "definition": {"kind": "patch",
        "input": inline(json!({"description": "after"})), "base_digest": "0".repeat(64)}});
    let stale = upload_call(&mut requests, "org.template.definition.apply", org.clone()).await;
    assert_eq!(stale["err"]["code"], "conflict", "{stale}");
    assert_eq!(stale["err"]["execution"], "not_executed", "{stale}");
    assert_eq!(file("org.yml").expect("the org file"), before);
    org["definition"]
        .as_object_mut()
        .expect("a definition")
        .remove("base_digest");
    let applied = upload_call(&mut requests, "org.template.definition.apply", org).await;
    assert_eq!(applied["ok"]["description"], "after", "{applied}");
    assert!(file("org.yml").expect("the org file").contains("after"));

    // A builtin is read only, and nothing asked the database for a write.
    let builtin = json!({"selector": {"name": "builtin:a-team"},
        "input": inline(json!({"name": "third", "role": "helps"}))});
    let refused = upload_call(&mut requests, "org.template.agent.add", builtin).await;
    assert_eq!(refused["err"]["execution"], "not_executed", "{refused}");
    assert!(!host.calls().contains(&"write"));
}

#[tokio::test]
async fn a_retired_connection_or_a_stopping_runtime_writes_no_template() {
    use serde_json::json;

    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let template = invented_template();
    let args = json!({"selector": {"template_dir": WirePath::new(template.path()).expect("a path")},
        "input": inline(json!({"name": "helper", "role": "helps"}))});
    let member = template.path().join("agents/helper.yml");
    let (base, _channel) = joined_session();

    let host = Arc::new(with_scratch(root.path()));
    let daemon = daemon_over(project, owner_of(project), &host);
    let mut requests = requests::bind(&base, &daemon).expect("bind an invented owner");
    let work = joined::Requests::accept(
        &mut requests,
        frame("org.template.agent.add", &args.to_string()),
    );
    joined::Requests::retire(&mut requests);
    assert_upload_refusal(&terminal(work.await), "request cancelled before execution");
    assert!(!member.exists());

    // Without scratch the fixture answers as a sealed runtime does.
    let stopping = Arc::new(Refusing::default());
    let daemon = daemon_over(project, owner_of(project), &stopping);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("bind an invented owner");
    let reply = upload_call(&mut requests, "org.template.agent.add", args).await;
    assert_eq!(reply["err"]["execution"], "not_executed", "{reply}");
    assert!(!member.exists());
}

#[tokio::test]
async fn a_held_template_lock_does_not_stall_the_project() {
    use serde_json::json;
    use std::task::Poll;

    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let template = invented_template();
    let org = || std::fs::read_to_string(template.path().join("org.yml")).expect("the org file");
    let before = org();
    // As another project's daemon would hold it.
    let held = std::fs::File::create(template.path().join(".template.lock")).expect("a lock file");
    held.lock().expect("hold the template lock");
    let host = Arc::new(with_scratch(root.path()));
    let daemon = daemon_over(project, owner_of(project), &host);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("bind an invented owner");
    let apply = json!({"selector": {"template_dir": WirePath::new(template.path()).expect("a path")},
        "definition": {"kind": "patch", "input": inline(json!({"description": "after"}))}});
    let mut waiting = Box::pin(joined::Requests::accept(
        &mut requests,
        frame("org.template.definition.apply", &apply.to_string()),
    ));

    // Past admission and the runtime's check, the first wait is for the lock.
    let pending =
        std::future::poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx).is_pending())).await;
    assert!(pending);
    assert_eq!(host.calls(), ["open_staging"]);

    let unrelated = tokio::time::timeout(
        Duration::from_secs(2),
        joined::Requests::accept(&mut requests, decoded(SET)),
    )
    .await
    .expect("another change of the project passes the gate");
    assert_eq!(terminal(unrelated)["id"], 2);
    assert_eq!(host.calls(), ["open_staging", "write"]);
    let pending =
        std::future::poll_fn(|cx| Poll::Ready(waiting.as_mut().poll(cx).is_pending())).await;
    assert!(pending);
    assert_eq!(org(), before);

    let seen = daemon.boundary.current_commit_seq();
    drop(held);
    let applied = terminal(
        tokio::time::timeout(Duration::from_secs(10), waiting)
            .await
            .expect("the released template is written"),
    );
    assert_eq!(applied["ok"]["description"], "after", "{applied}");
    assert!(org().contains("after"));
    assert!(daemon.boundary.current_commit_seq() > seen, "{applied}");
}

/// What a read reply says of the seeded rows.
fn seeded_facts(operation: &str, ok: &Value) -> Value {
    use serde_json::json;
    let ids = |rows: &Value| {
        rows.as_array()
            .map(|rows| rows.iter().map(|row| row["id"].clone()).collect::<Vec<_>>())
    };
    match operation {
        "task.list" | "goal.list" | "run.list" => json!(ids(&ok["items"])),
        "task.get" => json!([ok["id"], ok["title"]]),
        "goal.get" => json!([ok["goal"]["id"], ok["goal"]["title"]]),
        "run.events_tail" => json!(ok[0]["data"].as_str().map(str::len)),
        "db.status" => ok["tasks"].clone(),
        // The checks and what they found; `stop` only repeats them.
        "db.verify" => json!([
            ok["checks"]["integrity"],
            ok["checks"]["foreign_keys"],
            ok["findings"]
        ]),
        "db.query" => ok["rows"].clone(),
        other => unreachable!("{other} is not one of the nine reads"),
    }
}

/// R85.d: reading goes on under the disk floor. One host, database and
/// connection take the refused creation and every read. The runtime is this
/// file's double over SQLite, so this covers the joined router, not the composed
/// runtime.
#[tokio::test]
async fn reads_return_stored_data_on_the_host_whose_full_disk_refuses_a_new_task() {
    use serde_json::json;

    let root = tempfile::tempdir().expect("a new invented project");
    let project = root.path().to_str().expect("the fixture path is UTF-8");
    let mut host = with_database(root.path());
    host.disk_below_floor = true;
    let storage = host.storage.clone().expect("an invented database");
    storage
        .transaction(owner_of(project), Lane::Entities, |unit| {
            let mut task = orch_core::test_support::make_task();
            task.id = HYDRATION_TASK.into();
            unit.create(Entity::Task(Box::new(task)))?;
            let mut run = orch_core::test_support::make_run();
            run.id = HYDRATION_RUN.into();
            run.task_id = HYDRATION_TASK.into();
            unit.create(Entity::Run(Box::new(run)))?;
            let goal: orch_domain::goal::Goal = serde_json::from_value(serde_json::json!({
                "id": "goal_seeded", "title": "Invented goal", "description": "",
                "status": "active", "created_at": "2026-01-01T00:00:00.000Z"
            }))
            .expect("an invented goal");
            unit.create(Entity::Goal(Box::new(goal)))?;
            Ok(())
        })
        .await
        .expect("seed one task, run and goal");
    seed_read_payloads(&host, &storage, project).await;

    let host = Arc::new(host);
    let daemon = daemon_over(project, owner_of(project), &host);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("the owner is bound to the session");

    // The floor is in force on this host. The task reads below also show that
    // the refused creation stored nothing.
    let create = frame("task.create", r#"{"title":"invented work"}"#);
    let refused = terminal(joined::Requests::accept(&mut requests, create).await);
    assert_eq!(refused["err"]["code"], "quota_exceeded", "{refused}");
    assert_eq!(refused["err"]["execution"], "not_executed", "{refused}");

    let mut answered = Vec::new();
    for (operation, args) in [
        ("task.list", "{}"),
        ("task.get", r#"{"id":"tsk_hydration"}"#),
        ("run.list", "{}"),
        ("run.events_tail", r#"{"run_id":"run_hydration","count":2}"#),
        ("goal.list", "{}"),
        ("goal.get", r#"{"id":"goal_seeded"}"#),
    ] {
        let request = frame(operation, args);
        let reply = terminal(joined::Requests::accept(&mut requests, request).await);
        answered.push((operation, reply));
    }
    for (operation, args) in [
        ("db.status", "{}"),
        ("db.verify", r#"{"quick":true,"blobs":false}"#),
        ("db.query", r#"{"statement":"SELECT id FROM diag_tasks"}"#),
    ] {
        let line = format!(r#"{{"id":1,"req":{{"op":"{operation}","args":{args}}}}}"#);
        let request = DbFrame::decode(line.as_bytes())
            .expect("the fixture names a DB read")
            .expect("the fixture DB frame decodes");
        let reply = terminal(joined::Requests::accept_db(&mut requests, request).await);
        answered.push((operation, reply));
    }
    let answered: Vec<(&str, Value)> = answered
        .into_iter()
        .map(|(operation, reply)| match reply.get("ok") {
            Some(ok) => (operation, seeded_facts(operation, ok)),
            None => (operation, reply),
        })
        .collect();

    assert_eq!(
        answered,
        [
            ("task.list", json!(["tsk_hydration"])),
            ("task.get", json!(["tsk_hydration", "Test task"])),
            ("run.list", json!(["run_hydration"])),
            ("run.events_tail", json!(EVENT_BLOB_BYTES)),
            ("goal.list", json!(["goal_seeded"])),
            ("goal.get", json!(["goal_seeded", "Invented goal"])),
            ("db.status", json!(1)),
            ("db.verify", json!([true, true, []])),
            (
                "db.query",
                json!([[{"type": "text", "value": "tsk_hydration"}]])
            ),
        ]
    );
    drop(requests);
    storage.close().await.expect("close invented database");
}
