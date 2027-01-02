use std::future::Future;
use std::ops::ControlFlow;
use std::sync::atomic::{AtomicBool, AtomicI64, AtomicU64, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orch_core::clock::Clock;
use orch_core::ids::IdGenerator;
use orch_core::store::attention::DiskSubject;
use orch_core::store::leases::Lease;
use orch_core::store::{
    Caller, Entity, Lane, Page, PageRequest, ReadSnapshot, Record, Storage, StorageExt, StoreError,
    WriteWork,
};
use orch_domain::{OrchestratorEvent, Run, RunStatus};
use orch_engine::container::OperationBoundary;
use orch_engine::events::{EVENT_CHANNEL_CAPACITY, EventBus, EventSubscription, IncompleteOutput};
use orch_engine::{CancelTask, NativeReadError, SnapshotWork, TaskCancelled};
use orch_infra::data_dir::staging::Staging;
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::sqlite::{
    ActiveClaim, AttachedWork, AttachmentRead, ConnectionRole, DeletionExclusion,
    PublishedAttachments, SqliteStorage, StorageOptions, Synchronous, WriteAttempt,
    open_connection,
};
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::frame::{MAX_FRAME_BYTES, Part, PartKind, WRITE_TIMEOUT};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::ndjson::FrameReader;
use orch_proto::ops::args::DispatchSetArgs;
use orch_proto::ops::results::{
    DaemonStatus, DispatchState, DoctorReport, OwnershipStatus, StopOutcome,
};
use orch_proto::path::WirePath;
use orch_proto::v3::request::RequestFrame3;
use serde_json::{Value, json};
use tokio::io::{AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::{OwnedSemaphorePermit, mpsc, oneshot, watch};

use super::super::super::joined_changes::staging::StagingChanges;
use super::super::super::joined_reads::logs::{LogSource, admit, run_stream};
use super::super::super::session::{Authenticated, Served};
use super::super::super::tests::{session, task, worker};
use super::super::tests::{decoded, frame, joined_session, owner_of};
use super::super::{Connection, DiskSample, Host, LogAuthority, Reply, Runtime, requests};
use crate::hub::Hub;
use crate::ops::Observations;
use crate::session::Peer;
use crate::session::joined::{self, Answer, Requests as _, Work};

const OWNER_ONLY_REFUSAL: &str =
    "logs.follow is restricted to the local owner session until live authority is wired";
const BOUND: Duration = Duration::from_secs(15);
const LOCAL_RUN: &str = "run_local";
const FOREIGN_PROJECT: &str = "invented-foreign-logs";
const DECOY_BYTES: &[u8] = b"{\"data\":\"file-only decoy\"}\n";

struct StepClock(AtomicI64);

impl StepClock {
    fn new(now_ms: i64) -> Self {
        Self(AtomicI64::new(now_ms))
    }

    fn set(&self, now_ms: i64) {
        self.0.store(now_ms, Ordering::SeqCst);
    }
}

impl Clock for StepClock {
    fn now_ms(&self) -> i64 {
        self.0.load(Ordering::SeqCst)
    }

    fn now_iso(&self) -> String {
        "2026-01-01T00:00:00.000Z".into()
    }
}

type BackpressureProbe = Box<dyn FnMut(&mpsc::Sender<Part>, usize) + Send>;

struct LiveStream {
    events: EventSubscription,
    events_seen: usize,
    backpressure_pending: Option<oneshot::Sender<()>>,
    backpressure_probe: Option<BackpressureProbe>,
}

impl LogSource for LiveStream {
    async fn next(&mut self) -> Option<Arc<OrchestratorEvent>> {
        let event = self.events.recv().await;
        self.events_seen += usize::from(event.is_some());
        event
    }

    fn on_backpressure_pending(&mut self, parts: &mpsc::Sender<Part>) {
        if let Some(probe) = &mut self.backpressure_probe {
            probe(parts, self.events_seen);
        }
        if let Some(notify) = self.backpressure_pending.take() {
            let _ = notify.send(());
        }
    }
}

struct LogsHarness {
    bus: Mutex<Option<Arc<EventBus>>>,
    follow_error: Mutex<Option<NativeReadError>>,
    read_error: Mutex<Option<NativeReadError>>,
    storage: Option<Arc<SqliteStorage>>,
    follow_calls: AtomicUsize,
    read_calls: AtomicUsize,
    clock: Arc<StepClock>,
    authenticated: AtomicBool,
    lease: Mutex<Option<Lease>>,
    staging: Arc<StagingChanges>,
    subscribed: Mutex<Option<oneshot::Sender<()>>>,
    backpressure_pending: Mutex<Option<oneshot::Sender<()>>>,
    backpressure_probe: Mutex<Option<BackpressureProbe>>,
}

impl LogsHarness {
    fn new(bus: Arc<EventBus>) -> Self {
        Self {
            bus: Mutex::new(Some(bus)),
            follow_error: Mutex::new(None),
            read_error: Mutex::new(None),
            storage: None,
            follow_calls: AtomicUsize::new(0),
            read_calls: AtomicUsize::new(0),
            clock: Arc::new(StepClock::new(100)),
            authenticated: AtomicBool::new(true),
            lease: Mutex::new(None),
            staging: Arc::default(),
            subscribed: Mutex::new(None),
            backpressure_pending: Mutex::new(None),
            backpressure_probe: Mutex::new(None),
        }
    }

    fn with_storage(mut self, storage: Arc<SqliteStorage>) -> Self {
        self.storage = Some(storage);
        self
    }

    fn close_bus(&self) {
        self.bus
            .lock()
            .expect("the harness bus lock is uncontended")
            .take();
    }

    fn set_authenticated(&self, valid: bool) {
        self.authenticated.store(valid, Ordering::SeqCst);
    }

    fn set_lease(&self, lease: Option<Lease>) {
        *self
            .lease
            .lock()
            .expect("the harness lease lock is uncontended") = lease;
    }

    fn follow_calls(&self) -> usize {
        self.follow_calls.load(Ordering::SeqCst)
    }

    fn read_calls(&self) -> usize {
        self.read_calls.load(Ordering::SeqCst)
    }
}

fn unexpected<T>(what: &str) -> T {
    unreachable!("{what} is not reached by logs.follow")
}

impl Runtime for LogsHarness {
    type LogStream = LiveStream;

    fn follow_events(&self, _caller: &Caller) -> Result<Self::LogStream, NativeReadError> {
        self.follow_calls.fetch_add(1, Ordering::SeqCst);
        if let Some(error) = self
            .follow_error
            .lock()
            .expect("the follow error lock is uncontended")
            .take()
        {
            return Err(error);
        }
        let bus = self
            .bus
            .lock()
            .expect("the harness bus lock is uncontended")
            .clone()
            .ok_or(NativeReadError::Stopping)?;
        let events = bus.subscribe();
        if let Some(subscribed) = self
            .subscribed
            .lock()
            .expect("the subscribe hook lock is uncontended")
            .take()
        {
            let _ = subscribed.send(());
        }
        let backpressure_pending = self
            .backpressure_pending
            .lock()
            .expect("the backpressure hook lock is uncontended")
            .take();
        let backpressure_probe = self
            .backpressure_probe
            .lock()
            .expect("the backpressure probe lock is uncontended")
            .take();
        Ok(LiveStream {
            events,
            events_seen: 0,
            backpressure_pending,
            backpressure_probe,
        })
    }

    fn dispatch_sample(&self) -> orch_engine::joined_controls::Sample {
        unexpected("dispatch_sample")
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
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        let read_error = self
            .read_error
            .lock()
            .expect("the read error lock is uncontended")
            .take();
        let storage = self.storage.clone();
        async move {
            if let Some(error) = read_error {
                return Err(error);
            }
            let storage = storage.ok_or(NativeReadError::Stopping)?;
            let snapshot = storage.read(caller).await?;
            Ok(work(snapshot.as_ref()).await)
        }
    }

    fn read_retired<T, W>(
        &self,
        _caller: Caller,
        _work: W,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static,
    {
        std::future::ready(Err(NativeReadError::Stopping))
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
        std::future::ready(Err(NativeReadError::Stopping))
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
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn events(
        &self,
        _caller: Caller,
        _run: String,
        _last: Option<u32>,
        _max_bytes: usize,
    ) -> impl Future<Output = Result<Option<Vec<u8>>, NativeReadError>> + Send + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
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
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn saved_dispatch(
        &self,
        _caller: Caller,
    ) -> impl Future<Output = Result<Option<bool>, NativeReadError>> + Send + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn admit_health_read(&self, _caller: &Caller) -> Result<(), NativeReadError> {
        Err(NativeReadError::Stopping)
    }

    fn health(
        &self,
        _caller: Caller,
    ) -> impl Future<Output = Result<Value, NativeReadError>> + Send + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn write(
        &self,
        _caller: Caller,
        _work: WriteWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn cancel_task(
        &self,
        _caller: Caller,
        _request: CancelTask,
    ) -> impl Future<Output = Result<TaskCancelled, NativeReadError>> + Send + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn stop_agent(
        &self,
        _caller: Caller,
        _agent: String,
        _work: WriteWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn open_staging(&self, _caller: &Caller) -> Result<Staging, NativeReadError> {
        Err(NativeReadError::Stopping)
    }

    fn check_attachment_names(
        &self,
        _caller: Caller,
        _names: Vec<String>,
        _work: AttachedWork,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn publish_attachments(
        &self,
        _caller: Caller,
        _files: Vec<(String, Vec<u8>)>,
    ) -> impl Future<Output = Result<PublishedAttachments, NativeReadError>> + Send + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn publish_sources<T, P>(
        &self,
        _caller: Caller,
        _publish: P,
    ) -> impl Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        P: FnOnce(&SqliteStorage, Caller, &DeletionExclusion) -> T + Send + 'static,
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn write_attached(
        &self,
        _caller: Caller,
        _files: PublishedAttachments,
        _work: AttachedWork,
        _custody: Box<dyn orch_engine::container::AttachmentCustody>,
    ) -> impl Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn expire_context(
        &self,
        _caller: Caller,
        _now: String,
    ) -> impl Future<Output = Result<(usize, Option<NativeReadError>), NativeReadError>> + Send + 'static
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }
}

impl Host for LogsHarness {
    fn remote_files(&self) -> orch_infra::storage::remote::FileRemoteStore {
        unexpected("remote_files")
    }

    fn discovery(&self) -> Result<Arc<dyn orch_infra::models::DiscoveryRuntime>, ErrorBody> {
        unexpected("discovery")
    }

    fn remote_registry(&self) -> orch_infra::storage::remote::FileRemoteStore {
        unexpected("remote_registry")
    }

    fn registration_note(&self) -> orch_engine::peer_facade::RegistrationNote {
        Box::new(|_| {})
    }

    async fn remove_remote(
        &self,
        _caller: Caller,
        _alias: String,
        _assume_stopped: bool,
        _edit: orch_engine::peer_facade::RegistryEdit,
    ) -> Result<orch_engine::peer_facade::RemoveAnswer, NativeReadError> {
        unexpected("remove_remote")
    }

    fn process(&self) -> crate::ops::state_projection::DaemonProcess {
        unexpected("process")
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
        std::future::ready(Err(orch_core::Error::other("unused")))
    }

    async fn doctor(&self) -> Result<DoctorReport, ErrorBody> {
        unexpected("doctor")
    }

    fn disk_sampler(&self) -> impl FnMut(DiskSubject) -> DiskSample + Send + 'static {
        move |_| unexpected("disk_sampler")
    }

    fn task_ids(&self) -> Arc<dyn IdGenerator> {
        unexpected("task_ids")
    }

    fn staging(&self) -> Arc<StagingChanges> {
        Arc::clone(&self.staging)
    }

    async fn set_dispatch(
        &self,
        _caller: &Caller,
        _setting: &DispatchSetArgs,
    ) -> Result<DispatchState, ErrorBody> {
        unexpected("set_dispatch")
    }

    async fn stop(&self) -> Result<StopOutcome, ErrorBody> {
        unexpected("stop")
    }

    fn log_authority(&self, _authenticated: &Authenticated, _served: &Served<'_>) -> LogAuthority {
        LogAuthority {
            lease: self
                .lease
                .lock()
                .expect("the harness lease lock is uncontended")
                .clone(),
            authenticated: self.authenticated.load(Ordering::SeqCst),
            now_ms: self.clock.now_ms(),
        }
    }
}

fn daemon_for(
    project: &str,
    caller: Caller,
    harness: &Arc<LogsHarness>,
) -> requests::Daemon<LogsHarness, LogsHarness> {
    requests::Daemon {
        project: project.into(),
        caller,
        runtime: Arc::clone(harness),
        last_tick: None,
        host: Arc::clone(harness),
        hub: Arc::default(),
        observations: Arc::default(),
        next_subscription: Arc::new(AtomicU64::new(1)),
        instance: "invented".into(),
        boundary: Arc::new(OperationBoundary::new()),
        clock: Arc::clone(&harness.clock) as Arc<dyn Clock>,
    }
}

fn retry_event(run: &str, attempt: u32) -> OrchestratorEvent {
    OrchestratorEvent::RunRetry {
        run_id: run.into(),
        attempt,
        delay_ms: 0,
    }
}

fn started_event(run: &str, task: &str, agent: &str) -> OrchestratorEvent {
    OrchestratorEvent::AgentStarted {
        run_id: run.into(),
        task_id: task.into(),
        agent_id: agent.into(),
    }
}

fn incomplete(run: &str, task: &str, agent: &str) -> IncompleteOutput {
    IncompleteOutput {
        run_id: run.into(),
        task_id: task.into(),
        agent_id: agent.into(),
    }
}

fn finished_run(id: &str, task: &str, agent: &str) -> Run {
    Run {
        id: id.into(),
        task_id: task.into(),
        agent_id: agent.into(),
        attempt: 1,
        status: RunStatus::Succeeded,
        started_at: "2026-01-01T00:00:00.000Z".into(),
        finished_at: Some("2026-01-01T00:00:01.000Z".into()),
        workspace_path: String::new(),
        prompt: String::new(),
        pid: None,
        process_start: None,
        error: None,
        error_kind: None,
        tokens: None,
    }
}

async fn seeded_storage(
    root: &std::path::Path,
    project: &str,
) -> (Arc<SqliteStorage>, Arc<DataDir>) {
    std::fs::create_dir(root.join(".orchestry")).expect("create synthetic project marker");
    let decoy = root
        .join(".orchestry")
        .join("runs")
        .join("run_file_only.jsonl");
    std::fs::create_dir_all(decoy.parent().expect("decoy parent")).expect("create decoy dir");
    std::fs::write(&decoy, DECOY_BYTES).expect("write 1.0 event decoy");
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let data =
        Arc::new(DataDir::acquire(&root.join("data"), &holder).expect("acquire invented data dir"));
    let storage = Arc::new(
        SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
            .expect("open invented SQLite database"),
    );
    for (proj, task_id, agent_id) in [
        (project, "tsk_local", "agt_local"),
        (FOREIGN_PROJECT, "tsk_foreign", "agt_foreign"),
    ] {
        storage
            .transaction(owner_of(proj), Lane::Entities, move |unit| {
                unit.create(Entity::Run(Box::new(finished_run(
                    LOCAL_RUN, task_id, agent_id,
                ))))
            })
            .await
            .expect("seed a finished run");
    }
    (storage, data)
}

async fn next_json(
    lines: &mut tokio::io::Lines<BufReader<tokio::io::ReadHalf<tokio::io::DuplexStream>>>,
) -> Value {
    let line = tokio::time::timeout(BOUND, lines.next_line())
        .await
        .expect("a frame arrives in time")
        .expect("the stream is readable")
        .expect("the stream has another frame");
    serde_json::from_str(&line).expect("wire frame is JSON")
}

#[tokio::test]
async fn logs_follow_streams_live_filtered_events_and_closes_on_completion() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 project path");
    let (storage, _data) = seeded_storage(root.path(), project).await;

    for (args, expected, expected_lookups) in [
        (json!({}), vec![1, 2, 3], 0),
        (json!({"run_id": LOCAL_RUN}), vec![1], 0),
        (json!({"task_id": "tsk_local"}), vec![1], 3),
        (json!({"agent_id": "agt_local"}), vec![1], 3),
        (json!({"task_id": "tsk_foreign"}), vec![], 3),
    ] {
        let bus = Arc::new(EventBus::new());
        // Pre-subscription event must never be replayed.
        bus.emit(retry_event(LOCAL_RUN, 99));
        let harness =
            Arc::new(LogsHarness::new(Arc::clone(&bus)).with_storage(Arc::clone(&storage)));
        let (sub_tx, sub_rx) = oneshot::channel();
        *harness
            .subscribed
            .lock()
            .expect("subscribe hook is uncontended") = Some(sub_tx);
        let daemon = daemon_for(project, owner_of(project), &harness);
        let (client, stream) = tokio::io::duplex(64 * 1024);
        let (read, write) = tokio::io::split(stream);
        let (from_daemon, mut to_daemon) = tokio::io::split(client);
        let (_drain, draining) = watch::channel(false);
        let serving = requests::serve(
            FrameReader::new(BufReader::new(read)),
            write,
            session(CallerKind::Cli, SessionMode::Normal).session,
            Peer {
                uid: None,
                pid: None,
            },
            draining,
            &daemon,
        );
        let driving = async {
            let req = json!({"id": 7, "req": {"op": "logs.follow", "args": args}});
            to_daemon
                .write_all(format!("{req}\n").as_bytes())
                .await
                .expect("send logs.follow");
            tokio::time::timeout(BOUND, sub_rx)
                .await
                .expect("follow subscribed in time")
                .expect("follow subscribed");
            for (run, attempt) in [(LOCAL_RUN, 1), ("run_file_only", 2), ("run_unknown", 3)] {
                bus.emit(retry_event(run, attempt));
            }
            harness.close_bus();
            drop(bus);

            let mut lines = BufReader::new(from_daemon).lines();
            for (n, attempt) in expected.iter().enumerate() {
                let frame = next_json(&mut lines).await;
                assert_eq!(frame["id"], 7, "{frame}");
                assert_eq!(frame["part"]["n"], n as u64, "{frame}");
                assert_eq!(frame["part"]["kind"], "event", "{frame}");
                assert_eq!(frame["part"]["data"]["attempt"], *attempt, "{frame}");
            }
            let terminal = next_json(&mut lines).await;
            assert_eq!(terminal["id"], 7, "{terminal}");
            assert_eq!(terminal["ok"], Value::Null, "{terminal}");
            assert!(terminal["commit_seq"].is_u64(), "{terminal}");
            to_daemon.shutdown().await.expect("close client");
        };
        let (served, ()) = tokio::time::timeout(BOUND, async { tokio::join!(serving, driving) })
            .await
            .expect("the connection completes");
        served.expect("the connection is served");
        assert_eq!(harness.follow_calls(), 1);
        assert_eq!(harness.read_calls(), expected_lookups);
        assert!(
            daemon
                .observations
                .lock()
                .expect("observations uncontended")
                .is_empty()
        );
    }

    for mode in [SessionMode::Normal, SessionMode::ReadOnly] {
        let bus = Arc::new(EventBus::new());
        let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)));
        let (sub_tx, sub_rx) = oneshot::channel();
        *harness
            .subscribed
            .lock()
            .expect("subscribe hook is uncontended") = Some(sub_tx);
        let daemon = daemon_for(project, owner_of(project), &harness);
        let (client, stream) = tokio::io::duplex(64 * 1024);
        let (read, write) = tokio::io::split(stream);
        let (from_daemon, mut to_daemon) = tokio::io::split(client);
        let (_drain, draining) = watch::channel(false);
        let serving = requests::serve(
            FrameReader::new(BufReader::new(read)),
            write,
            session(CallerKind::Cli, mode).session,
            Peer {
                uid: None,
                pid: None,
            },
            draining,
            &daemon,
        );
        let driving = async {
            to_daemon
                .write_all(b"{\"id\":8,\"req\":{\"op\":\"logs.follow\",\"args\":{}}}\n")
                .await
                .expect("send logs.follow");
            sub_rx.await.expect("subscribed");
            bus.emit(retry_event(LOCAL_RUN, 1));
            harness.clock.set(250);
            bus.emit(retry_event(LOCAL_RUN, 2));
            harness.close_bus();
            drop(bus);
            let mut lines = BufReader::new(from_daemon).lines();
            let first = next_json(&mut lines).await;
            assert_eq!(first["part"]["n"], 0, "{mode:?} {first}");
            let second = next_json(&mut lines).await;
            assert_eq!(second["part"]["n"], 1, "{mode:?} {second}");
            let terminal = next_json(&mut lines).await;
            assert_eq!(terminal["id"], 8, "{mode:?} {terminal}");
            assert_eq!(terminal["ok"], Value::Null, "{mode:?} {terminal}");
            to_daemon.shutdown().await.expect("close client");
        };
        let (served, ()) = tokio::time::timeout(BOUND, async { tokio::join!(serving, driving) })
            .await
            .expect("local owner mode connection completes");
        served.expect("served");
        assert_eq!(harness.follow_calls(), 1, "{mode:?}");
    }

    assert_eq!(
        std::fs::read(
            root.path()
                .join(".orchestry")
                .join("runs")
                .join("run_file_only.jsonl")
        )
        .expect("decoy file intact"),
        DECOY_BYTES
    );
    storage.close().await.expect("close invented storage");
}

#[tokio::test]
async fn logs_follow_refuses_unauthorized_non_local_owner_pre_cancelled_and_sealed_callers_without_subscribing()
 {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 project path");
    let bus = Arc::new(EventBus::new());
    let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)));

    let held = Lease {
        task: "tsk_1".into(),
        agent: "agt_1".into(),
        run: "run_1".into(),
        lineage: "lineage".into(),
        epoch: 1,
        expires_at: 200,
    };
    let mut same_project_worker = worker();
    same_project_worker.project = project.into();
    let mut same_project_task = task();
    same_project_task.project = project.into();

    // 1. Matrix, project, worker, MCP and dormant local-owner-only refusals all
    //    reject before subscription, lookup or output with read NotExecuted.
    for (label, kind, caller, bound_lease, served_lease, expect_owner_only_text) in [
        (
            "worker",
            CallerKind::Cli,
            same_project_worker,
            None,
            None,
            false,
        ),
        (
            "mcp_owner",
            CallerKind::Mcp,
            owner_of(project),
            None,
            None,
            false,
        ),
        (
            "foreign_project_owner",
            CallerKind::Cli,
            owner_of(FOREIGN_PROJECT),
            None,
            None,
            false,
        ),
        (
            "task_with_plausible_lease_agent_session",
            CallerKind::Agent,
            same_project_task.clone(),
            Some(held.clone()),
            Some(held.clone()),
            true,
        ),
        (
            "task_with_plausible_lease_cli_session",
            CallerKind::Cli,
            same_project_task,
            Some(held.clone()),
            Some(held.clone()),
            true,
        ),
        (
            "owner_with_bound_and_served_lease",
            CallerKind::Cli,
            owner_of(project),
            Some(held.clone()),
            Some(held.clone()),
            true,
        ),
        (
            "owner_with_bound_lease_but_no_served_lease",
            CallerKind::Cli,
            owner_of(project),
            Some(held.clone()),
            None,
            false,
        ),
        (
            "owner_with_served_lease_only",
            CallerKind::Cli,
            owner_of(project),
            None,
            Some(held.clone()),
            true,
        ),
        (
            "owner_agent_session",
            CallerKind::Agent,
            owner_of(project),
            None,
            None,
            true,
        ),
        (
            "owner_web_session",
            CallerKind::Web,
            owner_of(project),
            None,
            None,
            true,
        ),
        (
            "owner_tui_session",
            CallerKind::Tui,
            owner_of(project),
            None,
            None,
            true,
        ),
    ] {
        let mut base = session(kind, SessionMode::Normal);
        base.event_output = Some(crate::hub::EventOutput::new(Arc::new(
            tokio::sync::Semaphore::new(1),
        )));
        let hub = Hub::default();
        let observations = Mutex::new(Observations::new());
        let next = AtomicU64::new(1);
        let auth = Authenticated {
            session_id: base.session_id,
            caller,
            lease: bound_lease,
        };
        let connection = Connection::bind(&base, auth, &hub, &observations, &next, "invented")
            .expect("bind connection");
        let boundary = Arc::new(OperationBoundary::new());
        let (parts_tx, mut parts_rx) = mpsc::channel(16);
        let call = connection.call(
            Served {
                project,
                lease: served_lease.as_ref(),
                now_ms: 100,
            },
            &boundary,
            frame("logs.follow", "{}"),
            Some(parts_tx),
        );
        let error = call
            .run(&*harness, &*harness)
            .await
            .expect_err("non-local-owner or unauthorized caller must be refused");
        assert_eq!(error.code, ErrorCode::NotPermitted, "{label}");
        assert_eq!(error.execution, Execution::NotExecuted, "{label}");
        if expect_owner_only_text {
            assert_eq!(error.message.as_str(), OWNER_ONLY_REFUSAL, "{label}");
        } else {
            assert_eq!(
                error.message.as_str(),
                "operation is not permitted for this session",
                "{label}"
            );
        }
        assert!(parts_rx.try_recv().is_err(), "{label}: no output emitted");
    }
    assert_eq!(harness.follow_calls(), 0);
    assert_eq!(harness.read_calls(), 0);
    assert_eq!(bus.subscriber_count(), 0);

    // 2. Pre-cancelled leased task still hits earlier cancellation check before handler.
    {
        let mut same_project_task = task();
        same_project_task.project = project.into();
        let mut base = session(CallerKind::Agent, SessionMode::Normal);
        base.event_output = Some(crate::hub::EventOutput::new(Arc::new(
            tokio::sync::Semaphore::new(1),
        )));
        let hub = Hub::default();
        let observations = Mutex::new(Observations::new());
        let next = AtomicU64::new(1);
        let auth = Authenticated {
            session_id: base.session_id,
            caller: same_project_task,
            lease: Some(held.clone()),
        };
        let connection = Connection::bind(&base, auth, &hub, &observations, &next, "invented")
            .expect("bind task connection");
        let boundary = Arc::new(OperationBoundary::new());
        let (parts_tx, _parts_rx) = mpsc::channel(16);
        let call = connection.call(
            Served {
                project,
                lease: Some(&held),
                now_ms: 100,
            },
            &boundary,
            frame("logs.follow", "{}"),
            Some(parts_tx),
        );
        call.context().cancel_observation();
        let error = call
            .run(&*harness, &*harness)
            .await
            .expect_err("pre-cancelled call fails before handler");
        assert_eq!(error.code, ErrorCode::Conflict);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
    assert_eq!(harness.follow_calls(), 0);
    assert_eq!(bus.subscriber_count(), 0);

    // 3. Pre-cancelled and pre-retired local owner requests stop before subscribing.
    for retire in [false, true] {
        let daemon = daemon_for(project, owner_of(project), &harness);
        let (base, _channel) = joined_session();
        let mut requests = requests::bind(&base, &daemon).expect("bind owner");
        let (parts_tx, _parts_rx) = mpsc::channel(16);
        let work = requests.accept_with_parts(frame("logs.follow", "{}"), parts_tx);
        if retire {
            requests.retire();
        } else {
            let _ = requests
                .accept(decoded(
                    r#"{"id":2,"req":{"op":"request.cancel","args":{"id":1}}}"#,
                ))
                .await;
        }
        let Answer::Read(Err(error)) = work.await else {
            panic!("cancelled logs.follow must fail before subscribing");
        };
        assert_eq!(error.code, ErrorCode::Conflict);
        assert_eq!(error.execution, Execution::NotExecuted);
    }
    assert_eq!(harness.follow_calls(), 0);
    assert_eq!(bus.subscriber_count(), 0);

    // 4. Sealed runtime refuses local owner with ShuttingDown and NotExecuted.
    *harness
        .follow_error
        .lock()
        .expect("follow error lock uncontended") = Some(NativeReadError::Stopping);
    let daemon = daemon_for(project, owner_of(project), &harness);
    let (base, _channel) = joined_session();
    let mut requests = requests::bind(&base, &daemon).expect("bind owner");
    let (parts_tx, _parts_rx) = mpsc::channel(16);
    let Answer::Read(Err(error)) = requests
        .accept_with_parts(frame("logs.follow", "{}"), parts_tx)
        .await
    else {
        panic!("sealed runtime must refuse follow_events");
    };
    assert_eq!(error.code, ErrorCode::ShuttingDown);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(harness.follow_calls(), 1);
    assert_eq!(bus.subscriber_count(), 0);
}

/// Synthetic helper-policy proof for `joined_reads::logs::run_stream`:
/// exercises task lease expiry, epoch rotation/removal while parked on a full
/// 16-slot channel, and owner revocation by injecting facts through closures.
/// Composed P5 itself is local-owner-only; live task lease and session
/// authority remain held for P6 host handoff.
#[tokio::test]
async fn synthetic_helper_logs_follow_rechecks_lease_expiry_rotation_and_revocation() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 project path");

    // 1. Synthetic task lease expires between part 0 and part 1.
    {
        let bus = Arc::new(EventBus::new());
        let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)));
        let held = Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
            expires_at: 100,
        };
        harness.set_lease(Some(held.clone()));
        let mut caller = task();
        caller.project = project.into();

        let (parts_tx, mut parts_rx) = mpsc::channel(16);
        let request = frame("logs.follow", "{}").req;
        let connection = session(CallerKind::Agent, SessionMode::Normal).for_request(
            frame("logs.follow", "{}").id,
            orch_proto::ops::OpClass::Read,
            Some(parts_tx),
        );
        let auth = Authenticated {
            session_id: connection.session_id,
            caller,
            lease: Some(held.clone()),
        };
        let served = Served {
            project,
            lease: Some(&held),
            now_ms: 100,
        };
        let admitted = admit(&served, &connection, Some(&auth), &request, |caller| {
            harness.follow_events(caller)
        })
        .expect("synthetic task admitted at helper layer");
        let running = run_stream(
            admitted,
            |caller, work| harness.read(caller, work),
            || {
                let live = harness.log_authority(&auth, &served);
                (live.lease, live.authenticated.then_some(&auth), live.now_ms)
            },
            std::future::pending(),
        );
        let driving = async {
            bus.emit(retry_event(LOCAL_RUN, 1));
            let first = tokio::time::timeout(BOUND, parts_rx.recv())
                .await
                .expect("part 0 arrives")
                .expect("part 0 present");
            assert_eq!(first.n, 0);
            assert_eq!(first.kind, PartKind::Event);
            // Advance clock past lease deadline before emitting event 2.
            harness.clock.set(101);
            bus.emit(retry_event(LOCAL_RUN, 2));
        };
        let (result, ()) = tokio::time::timeout(BOUND, async { tokio::join!(running, driving) })
            .await
            .expect("expired follow ends");
        let error = result.expect_err("expired lease refuses part 1");
        assert_eq!(error.code, ErrorCode::NotPermitted);
        assert_eq!(error.execution, Execution::NotExecuted);
        assert!(parts_rx.try_recv().is_err(), "part 1 must not be emitted");
        assert_eq!(bus.subscriber_count(), 0);
    }

    // 2. Synthetic task lease rotates (and vanishes) while parked on a full 16-part channel.
    for replacement in [
        Some(Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 2,
            expires_at: 100,
        }),
        None,
    ] {
        let bus = Arc::new(EventBus::new());
        let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)));
        let held = Lease {
            task: "tsk_1".into(),
            agent: "agt_1".into(),
            run: "run_1".into(),
            lineage: "lineage".into(),
            epoch: 1,
            expires_at: 100,
        };
        harness.set_lease(Some(held.clone()));
        let (pending_tx, pending_rx) = oneshot::channel();
        *harness
            .backpressure_pending
            .lock()
            .expect("backpressure hook lock") = Some(pending_tx);

        let mut caller = task();
        caller.project = project.into();
        let (parts_tx, mut parts_rx) = mpsc::channel(16);
        let filler_tx = parts_tx.clone();
        let request = frame("logs.follow", "{}").req;
        let connection = session(CallerKind::Agent, SessionMode::Normal).for_request(
            frame("logs.follow", "{}").id,
            orch_proto::ops::OpClass::Read,
            Some(parts_tx),
        );
        let auth = Authenticated {
            session_id: connection.session_id,
            caller,
            lease: Some(held.clone()),
        };
        let served = Served {
            project,
            lease: Some(&held),
            now_ms: 100,
        };
        let admitted = admit(&served, &connection, Some(&auth), &request, |caller| {
            harness.follow_events(caller)
        })
        .expect("synthetic task admitted at helper layer");
        let running = run_stream(
            admitted,
            |caller, work| harness.read(caller, work),
            || {
                let live = harness.log_authority(&auth, &served);
                (live.lease, live.authenticated.then_some(&auth), live.now_ms)
            },
            std::future::pending(),
        );
        let driving = async {
            bus.emit(retry_event(LOCAL_RUN, 1));
            let first = tokio::time::timeout(BOUND, parts_rx.recv())
                .await
                .expect("part 0 arrives")
                .expect("part 0 present");
            assert_eq!(first.n, 0);
            for _ in 0..16 {
                filler_tx
                    .try_send(first.clone())
                    .expect("fill the 16-slot part channel");
            }
            bus.emit(retry_event(LOCAL_RUN, 2));
            tokio::time::timeout(BOUND, pending_rx)
                .await
                .expect("event 2 parked behind full part channel in time")
                .expect("event 2 entered pending reserve");
            harness.set_lease(replacement.clone());
            // Free one slot so reserve() completes and immediately rechecks.
            assert_eq!(parts_rx.try_recv().expect("free one slot").n, 0);
            drop(filler_tx);
        };
        let (result, ()) = tokio::time::timeout(BOUND, async { tokio::join!(running, driving) })
            .await
            .expect("rotated lease ends follow");
        let error = result.expect_err("superseded or missing lease must refuse");
        assert_eq!(error.code, ErrorCode::NotPermitted);
        assert_eq!(error.execution, Execution::NotExecuted);
        for _ in 0..15 {
            assert_eq!(parts_rx.try_recv().expect("only filler parts remain").n, 0);
        }
        assert!(parts_rx.try_recv().is_err(), "event 2 was never sent");
        assert_eq!(bus.subscriber_count(), 0);
    }
}

/// Synthetic host-revocation policy proof over `requests::serve`: demonstrates
/// that if a host reports `authenticated: false` mid-stream, `logs::run` ends
/// with `NotPermitted`/`NotExecuted` before the next part. `JoinedHost` itself
/// has no live session withdrawal until P6 host handoff.
#[tokio::test]
async fn synthetic_host_revocation_ends_routed_owner_stream_without_next_part() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 project path");
    let bus = Arc::new(EventBus::new());
    let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)));
    let (sub_tx, sub_rx) = oneshot::channel();
    *harness.subscribed.lock().expect("subscribe lock") = Some(sub_tx);
    let daemon = daemon_for(project, owner_of(project), &harness);
    let (client, stream) = tokio::io::duplex(64 * 1024);
    let (read, write) = tokio::io::split(stream);
    let (from_daemon, mut to_daemon) = tokio::io::split(client);
    let (_drain, draining) = watch::channel(false);
    let serving = requests::serve(
        FrameReader::new(BufReader::new(read)),
        write,
        session(CallerKind::Cli, SessionMode::Normal).session,
        Peer {
            uid: None,
            pid: None,
        },
        draining,
        &daemon,
    );
    let driving = async {
        let mut lines = BufReader::new(from_daemon).lines();
        to_daemon
            .write_all(b"{\"id\":9,\"req\":{\"op\":\"logs.follow\",\"args\":{}}}\n")
            .await
            .expect("send logs.follow");
        sub_rx.await.expect("subscribed");
        bus.emit(retry_event(LOCAL_RUN, 1));
        let first = next_json(&mut lines).await;
        assert_eq!(first["part"]["n"], 0, "{first}");
        harness.set_authenticated(false);
        bus.emit(retry_event(LOCAL_RUN, 2));
        let terminal = next_json(&mut lines).await;
        assert_eq!(terminal["id"], 9, "{terminal}");
        assert_eq!(terminal["err"]["code"], "not_permitted", "{terminal}");
        assert_eq!(terminal["err"]["execution"], "not_executed", "{terminal}");
        to_daemon.shutdown().await.expect("close client");
    };
    let (served, ()) = tokio::time::timeout(BOUND, async { tokio::join!(serving, driving) })
        .await
        .expect("revoked owner connection finishes");
    served.expect("served");
    assert_eq!(bus.subscriber_count(), 0);
}

#[tokio::test]
async fn logs_follow_handles_bus_lag_and_oversized_parts_without_breaking_stream() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 project path");

    // 1. Lag: > EVENT_CHANNEL_CAPACITY events emitted before the follower catches up.
    {
        let bus = Arc::new(EventBus::new());
        let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)));
        let (sub_tx, sub_rx) = oneshot::channel();
        *harness.subscribed.lock().expect("subscribe lock") = Some(sub_tx);
        let daemon = daemon_for(project, owner_of(project), &harness);
        let (client, stream) = tokio::io::duplex(4 * 1024 * 1024);
        let (read, write) = tokio::io::split(stream);
        let (from_daemon, mut to_daemon) = tokio::io::split(client);
        let (_drain, draining) = watch::channel(false);
        let serving = requests::serve(
            FrameReader::new(BufReader::new(read)),
            write,
            session(CallerKind::Cli, SessionMode::Normal).session,
            Peer {
                uid: None,
                pid: None,
            },
            draining,
            &daemon,
        );
        let driving = async {
            let mut lines = BufReader::new(from_daemon).lines();
            // Filter to a specific run so only the retained tail emits parts,
            // while EVENT_CHANNEL_CAPACITY + 5 filler events cause real lag.
            to_daemon
                .write_all(
                    b"{\"id\":4,\"req\":{\"op\":\"logs.follow\",\"args\":{\"run_id\":\"run_tail\"}}}\n",
                )
                .await
                .expect("send logs.follow");
            sub_rx.await.expect("subscribed");
            // Emit one matching event that will be dropped by lag, then fill
            // beyond the 4,096 capacity, then emit two matching tail events.
            bus.emit(retry_event("run_tail", 1));
            for i in 0..(EVENT_CHANNEL_CAPACITY as u32 + 5) {
                bus.emit(retry_event("run_noise", i));
            }
            bus.emit(retry_event("run_tail", 2));
            bus.emit(retry_event("run_tail", 3));
            harness.close_bus();
            drop(bus);

            let first = next_json(&mut lines).await;
            assert_eq!(first["part"]["n"], 0, "{first}");
            assert_eq!(first["part"]["data"]["attempt"], 2, "{first}");
            let second = next_json(&mut lines).await;
            assert_eq!(second["part"]["n"], 1, "{second}");
            assert_eq!(second["part"]["data"]["attempt"], 3, "{second}");
            let terminal = next_json(&mut lines).await;
            assert_eq!(terminal["id"], 4, "{terminal}");
            assert_eq!(terminal["ok"], Value::Null, "{terminal}");
            to_daemon.shutdown().await.expect("close client");
        };
        let (served, ()) = tokio::time::timeout(BOUND, async { tokio::join!(serving, driving) })
            .await
            .expect("lagged follow completes");
        served.expect("served");
    }

    // 2. Oversized part (> 1 MiB) is skipped, its part number stays used, stream continues.
    {
        let bus = Arc::new(EventBus::new());
        let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)));
        let (sub_tx, sub_rx) = oneshot::channel();
        *harness.subscribed.lock().expect("subscribe lock") = Some(sub_tx);
        let daemon = daemon_for(project, owner_of(project), &harness);
        let (client, stream) = tokio::io::duplex(64 * 1024);
        let (read, write) = tokio::io::split(stream);
        let (from_daemon, mut to_daemon) = tokio::io::split(client);
        let (_drain, draining) = watch::channel(false);
        let serving = requests::serve(
            FrameReader::new(BufReader::new(read)),
            write,
            session(CallerKind::Cli, SessionMode::Normal).session,
            Peer {
                uid: None,
                pid: None,
            },
            draining,
            &daemon,
        );
        let driving = async {
            let mut lines = BufReader::new(from_daemon).lines();
            to_daemon
                .write_all(b"{\"id\":5,\"req\":{\"op\":\"logs.follow\",\"args\":{}}}\n")
                .await
                .expect("send logs.follow");
            sub_rx.await.expect("subscribed");
            bus.emit(OrchestratorEvent::AgentOutput {
                run_id: LOCAL_RUN.into(),
                agent_id: "agt_local".into(),
                data: "x".repeat(MAX_FRAME_BYTES),
            });
            bus.emit(retry_event(LOCAL_RUN, 2));
            harness.close_bus();
            drop(bus);

            let kept = next_json(&mut lines).await;
            assert_eq!(kept["id"], 5, "{kept}");
            assert_eq!(kept["part"]["n"], 1, "n=0 stayed used by oversized event");
            assert_eq!(kept["part"]["data"]["attempt"], 2, "{kept}");
            let terminal = next_json(&mut lines).await;
            assert_eq!(terminal["id"], 5, "{terminal}");
            assert_eq!(terminal["ok"], Value::Null, "{terminal}");
            to_daemon.shutdown().await.expect("close client");
        };
        let (served, ()) = tokio::time::timeout(BOUND, async { tokio::join!(serving, driving) })
            .await
            .expect("oversized-part stream completes");
        served.expect("served");
    }
}

#[tokio::test(start_paused = true)]
async fn logs_follow_cancels_observation_after_write_timeout_on_full_part_channel() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 project path");
    let bus = Arc::new(EventBus::new());
    let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)));
    let (sub_tx, sub_rx) = oneshot::channel();
    *harness.subscribed.lock().expect("subscribe lock") = Some(sub_tx);

    let mut base = session(CallerKind::Cli, SessionMode::Normal);
    base.event_output = Some(crate::hub::EventOutput::new(Arc::new(
        tokio::sync::Semaphore::new(1),
    )));
    let hub = Hub::default();
    let observations = Mutex::new(Observations::new());
    let next = AtomicU64::new(1);
    let auth = Authenticated {
        session_id: base.session_id,
        caller: owner_of(project),
        lease: None,
    };
    let connection =
        Connection::bind(&base, auth, &hub, &observations, &next, "invented").expect("bind owner");
    let boundary = Arc::new(OperationBoundary::new());
    let (parts_tx, parts_rx) = mpsc::channel(16);
    let call = connection.call(
        Served {
            project,
            lease: None,
            now_ms: 100,
        },
        &boundary,
        frame("logs.follow", "{}"),
        Some(parts_tx),
    );
    let started = tokio::time::Instant::now();
    let running = call.run(&*harness, &*harness);
    let driving = async {
        sub_rx.await.expect("subscribed");
        for attempt in 0..17 {
            bus.emit(retry_event(LOCAL_RUN, attempt));
        }
    };
    let (reply, ()) = tokio::join!(running, driving);
    let Reply::Read(reply) = reply.expect("timeout ends follow cleanly") else {
        panic!("expected ReadReply");
    };
    let line: Value = serde_json::from_slice(&reply.lines().last().expect("terminal line"))
        .expect("terminal JSON");
    assert_eq!(line["ok"], Value::Null);
    assert!(started.elapsed() >= WRITE_TIMEOUT);
    assert!(call.context().is_cancelled());
    assert_eq!(parts_rx.len(), 16);
    assert_eq!(bus.subscriber_count(), 0);
}

#[tokio::test]
async fn logs_follow_handles_incomplete_output_lookup_failures_and_lost_stream_task() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 project path");

    // 1. Matching incomplete output delivers prior parts then Conflict(NotExecuted).
    {
        let bus = Arc::new(EventBus::new());
        let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)));
        let (sub_tx, sub_rx) = oneshot::channel();
        *harness.subscribed.lock().expect("subscribe lock") = Some(sub_tx);
        let daemon = daemon_for(project, owner_of(project), &harness);
        let (client, stream) = tokio::io::duplex(64 * 1024);
        let (read, write) = tokio::io::split(stream);
        let (from_daemon, mut to_daemon) = tokio::io::split(client);
        let (_drain, draining) = watch::channel(false);
        let serving = requests::serve(
            FrameReader::new(BufReader::new(read)),
            write,
            session(CallerKind::Cli, SessionMode::Normal).session,
            Peer {
                uid: None,
                pid: None,
            },
            draining,
            &daemon,
        );
        let driving = async {
            let mut lines = BufReader::new(from_daemon).lines();
            to_daemon
                .write_all(
                    b"{\"id\":11,\"req\":{\"op\":\"logs.follow\",\"args\":{\"run_id\":\"run_1\"}}}\n",
                )
                .await
                .expect("send logs.follow");
            sub_rx.await.expect("subscribed");
            // Unrelated incomplete output is not disclosed.
            bus.report_incomplete_output(incomplete("run_other", "tsk_2", "agt_2"));
            bus.emit(started_event("run_1", "tsk_1", "agt_1"));
            bus.report_incomplete_output(incomplete("run_1", "tsk_1", "agt_1"));
            bus.emit(started_event("run_1", "tsk_1", "agt_1"));

            let first = next_json(&mut lines).await;
            assert_eq!(first["part"]["n"], 0, "{first}");
            assert_eq!(first["part"]["data"]["runId"], "run_1", "{first}");
            let terminal = next_json(&mut lines).await;
            assert_eq!(terminal["id"], 11, "{terminal}");
            assert_eq!(terminal["err"]["code"], "conflict", "{terminal}");
            assert_eq!(terminal["err"]["execution"], "not_executed", "{terminal}");
            assert!(
                terminal["err"]["message"]
                    .as_str()
                    .expect("error message")
                    .contains("orch logs run_1"),
                "{terminal}"
            );
            to_daemon.shutdown().await.expect("close client");
        };
        let (served, ()) = tokio::time::timeout(BOUND, async { tokio::join!(serving, driving) })
            .await
            .expect("incomplete output stream finishes");
        served.expect("served");
        assert_eq!(bus.subscriber_count(), 0);
    }

    // 1b. Incomplete output after authority revocation returns NotPermitted without
    //     disclosing the run id.
    {
        let bus = Arc::new(EventBus::new());
        let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)));
        let (sub_tx, sub_rx) = oneshot::channel();
        *harness.subscribed.lock().expect("subscribe lock") = Some(sub_tx);
        let daemon = daemon_for(project, owner_of(project), &harness);
        let (client, stream) = tokio::io::duplex(64 * 1024);
        let (read, write) = tokio::io::split(stream);
        let (from_daemon, mut to_daemon) = tokio::io::split(client);
        let (_drain, draining) = watch::channel(false);
        let serving = requests::serve(
            FrameReader::new(BufReader::new(read)),
            write,
            session(CallerKind::Cli, SessionMode::Normal).session,
            Peer {
                uid: None,
                pid: None,
            },
            draining,
            &daemon,
        );
        let driving = async {
            let mut lines = BufReader::new(from_daemon).lines();
            to_daemon
                .write_all(b"{\"id\":14,\"req\":{\"op\":\"logs.follow\",\"args\":{}}}\n")
                .await
                .expect("send logs.follow");
            sub_rx.await.expect("subscribed");
            harness.set_authenticated(false);
            bus.report_incomplete_output(incomplete("run_secret", "tsk_1", "agt_1"));

            let terminal = next_json(&mut lines).await;
            assert_eq!(terminal["id"], 14, "{terminal}");
            assert_eq!(terminal["err"]["code"], "not_permitted", "{terminal}");
            assert_eq!(terminal["err"]["execution"], "not_executed", "{terminal}");
            assert!(
                !terminal["err"]["message"]
                    .as_str()
                    .expect("error message")
                    .contains("run_secret"),
                "{terminal}"
            );
            to_daemon.shutdown().await.expect("close client");
        };
        let (served, ()) = tokio::time::timeout(BOUND, async { tokio::join!(serving, driving) })
            .await
            .expect("revoked incomplete output finishes");
        served.expect("served");
        assert_eq!(bus.subscriber_count(), 0);
    }

    // 2. Run lookup failure returns NotExecuted; Stopping during lookup ends ok: null.
    for (error, expect_err) in [
        (NativeReadError::Store(StoreError::Unrepresentable), true),
        (NativeReadError::Stopping, false),
    ] {
        let bus = Arc::new(EventBus::new());
        let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)));
        *harness.read_error.lock().expect("read error lock") = Some(error);
        let (sub_tx, sub_rx) = oneshot::channel();
        *harness.subscribed.lock().expect("subscribe lock") = Some(sub_tx);
        let daemon = daemon_for(project, owner_of(project), &harness);
        let (client, stream) = tokio::io::duplex(64 * 1024);
        let (read, write) = tokio::io::split(stream);
        let (from_daemon, mut to_daemon) = tokio::io::split(client);
        let (_drain, draining) = watch::channel(false);
        let serving = requests::serve(
            FrameReader::new(BufReader::new(read)),
            write,
            session(CallerKind::Cli, SessionMode::Normal).session,
            Peer {
                uid: None,
                pid: None,
            },
            draining,
            &daemon,
        );
        let driving = async {
            let mut lines = BufReader::new(from_daemon).lines();
            to_daemon
                .write_all(
                    b"{\"id\":12,\"req\":{\"op\":\"logs.follow\",\"args\":{\"task_id\":\"tsk_1\"}}}\n",
                )
                .await
                .expect("send logs.follow");
            sub_rx.await.expect("subscribed");
            bus.emit(retry_event(LOCAL_RUN, 1));
            let terminal = next_json(&mut lines).await;
            assert_eq!(terminal["id"], 12, "{terminal}");
            if expect_err {
                assert_eq!(terminal["err"]["execution"], "not_executed", "{terminal}");
            } else {
                assert_eq!(terminal["ok"], Value::Null, "{terminal}");
            }
            to_daemon.shutdown().await.expect("close client");
        };
        let (served, ()) = tokio::time::timeout(BOUND, async { tokio::join!(serving, driving) })
            .await
            .expect("lookup outcome finishes");
        served.expect("served");
        assert_eq!(bus.subscriber_count(), 0);
    }

    // 3. A streaming request task that panics ("lost producer") still answers
    //    with General / NotExecuted after delivering earlier parts.
    struct PanickingStream;
    impl joined::Requests for PanickingStream {
        fn accept(&mut self, _frame: RequestFrame3) -> Work {
            panic!("logs.follow uses accept_with_parts")
        }

        fn accept_with_parts(&mut self, _frame: RequestFrame3, parts: mpsc::Sender<Part>) -> Work {
            Box::pin(async move {
                let data = serde_json::value::to_raw_value(&retry_event(LOCAL_RUN, 1))
                    .expect("event encodes");
                parts
                    .send(Part {
                        n: 0,
                        kind: PartKind::Event,
                        data,
                    })
                    .await
                    .expect("send part 0 before panic");
                panic!("invented lost log stream producer");
            })
        }

        fn retire(&mut self) {}
    }

    let (_base, channel) = joined_session();
    let (client, stream) = tokio::io::duplex(64 * 1024);
    let (read, write) = tokio::io::split(stream);
    let (from_daemon, mut to_daemon) = tokio::io::split(client);
    let (_drain, draining) = watch::channel(false);
    let mut panicking = PanickingStream;
    let serving = channel.serve(
        FrameReader::new(BufReader::new(read)),
        write,
        draining,
        &mut panicking,
    );
    let driving = async {
        let mut lines = BufReader::new(from_daemon).lines();
        to_daemon
            .write_all(b"{\"id\":13,\"req\":{\"op\":\"logs.follow\",\"args\":{}}}\n")
            .await
            .expect("send logs.follow");
        let first = next_json(&mut lines).await;
        assert_eq!(first["id"], 13, "{first}");
        assert_eq!(first["part"]["n"], 0, "{first}");
        let terminal = next_json(&mut lines).await;
        assert_eq!(terminal["id"], 13, "{terminal}");
        assert_eq!(terminal["err"]["code"], "general", "{terminal}");
        assert_eq!(terminal["err"]["execution"], "not_executed", "{terminal}");
        to_daemon.shutdown().await.expect("close client");
    };
    tokio::time::timeout(BOUND, async { tokio::join!(serving, driving) })
        .await
        .expect("lost stream producer is answered");
}

#[tokio::test]
async fn logs_follow_cleans_up_on_request_cancel_and_peer_disconnect() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 project path");

    // 1. request.cancel ends live follow with ok: null and drops subscriber & observation.
    {
        let bus = Arc::new(EventBus::new());
        let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)));
        let (sub_tx, sub_rx) = oneshot::channel();
        *harness.subscribed.lock().expect("subscribe lock") = Some(sub_tx);
        let daemon = daemon_for(project, owner_of(project), &harness);
        let (client, stream) = tokio::io::duplex(64 * 1024);
        let (read, write) = tokio::io::split(stream);
        let (from_daemon, mut to_daemon) = tokio::io::split(client);
        let (_drain, draining) = watch::channel(false);
        let serving = requests::serve(
            FrameReader::new(BufReader::new(read)),
            write,
            session(CallerKind::Cli, SessionMode::Normal).session,
            Peer {
                uid: None,
                pid: None,
            },
            draining,
            &daemon,
        );
        let driving = async {
            let mut lines = BufReader::new(from_daemon).lines();
            to_daemon
                .write_all(b"{\"id\":21,\"req\":{\"op\":\"logs.follow\",\"args\":{}}}\n")
                .await
                .expect("send logs.follow");
            sub_rx.await.expect("subscribed");
            assert_eq!(bus.subscriber_count(), 1);
            bus.emit(retry_event(LOCAL_RUN, 1));
            let first = next_json(&mut lines).await;
            assert_eq!(first["part"]["n"], 0, "{first}");

            to_daemon
                .write_all(
                    b"{\"id\":22,\"req\":{\"op\":\"request.cancel\",\"args\":{\"id\":21}}}\n",
                )
                .await
                .expect("send request.cancel");
            let mut ids = Vec::new();
            for _ in 0..2 {
                let reply = next_json(&mut lines).await;
                assert_eq!(reply["ok"], Value::Null, "{reply}");
                ids.push(reply["id"].as_u64().expect("numeric request id"));
            }
            ids.sort();
            assert_eq!(ids, vec![21, 22]);
            to_daemon.shutdown().await.expect("close client");
        };
        let (served, ()) = tokio::time::timeout(BOUND, async { tokio::join!(serving, driving) })
            .await
            .expect("cancelled follow finishes");
        served.expect("served");
        assert_eq!(bus.subscriber_count(), 0);
        assert!(
            daemon
                .observations
                .lock()
                .expect("observations uncontended")
                .is_empty()
        );
    }

    // 2. Peer disconnect (idle) detaches the subscriber and clears observations cleanly.
    {
        let bus = Arc::new(EventBus::new());
        let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)));
        let (sub_tx, sub_rx) = oneshot::channel();
        *harness.subscribed.lock().expect("subscribe lock") = Some(sub_tx);
        let daemon = daemon_for(project, owner_of(project), &harness);
        let (mut to_daemon, read) = tokio::io::duplex(4096);
        let (write, unread) = tokio::io::duplex(4096);
        let (_drain, draining) = watch::channel(false);
        let serving = requests::serve(
            FrameReader::new(BufReader::new(read)),
            write,
            session(CallerKind::Cli, SessionMode::Normal).session,
            Peer {
                uid: None,
                pid: None,
            },
            draining,
            &daemon,
        );
        let driving = async {
            to_daemon
                .write_all(b"{\"id\":30,\"req\":{\"op\":\"logs.follow\",\"args\":{}}}\n")
                .await
                .expect("send logs.follow");
            sub_rx.await.expect("subscribed");
            assert_eq!(bus.subscriber_count(), 1);
            drop((to_daemon, unread));
        };
        let (served, ()) = tokio::time::timeout(BOUND, async { tokio::join!(serving, driving) })
            .await
            .expect("peer disconnect ends cleanly");
        served.expect("served");
        assert_eq!(bus.subscriber_count(), 0);
        assert!(
            daemon
                .observations
                .lock()
                .expect("observations uncontended")
                .is_empty()
        );
    }
}

/// Signal drain from the pending reservation poll once the unread peer has
/// backpressured both queues. Keep the peer open through the bounded cleanup,
/// session termination and data-directory reacquisition.
#[tokio::test(flavor = "current_thread")]
async fn logs_follow_routed_drain_releases_stalled_follower_and_reacquires_directory() {
    let root = tempfile::tempdir().expect("an invented project");
    let project = root.path().to_str().expect("UTF-8 project path");
    let (storage, data) = seeded_storage(root.path(), project).await;
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    assert!(
        DataDir::acquire(&root.path().join("data"), &holder).is_err(),
        "data directory lock is held before Stop"
    );

    let bus = Arc::new(EventBus::new());
    let harness = Arc::new(LogsHarness::new(Arc::clone(&bus)).with_storage(Arc::clone(&storage)));
    let (sub_tx, sub_rx) = oneshot::channel();
    *harness.subscribed.lock().expect("subscribe lock") = Some(sub_tx);
    let (drained_tx, drained_rx) = oneshot::channel();
    let daemon = daemon_for(project, owner_of(project), &harness);
    let (mut to_daemon, read) = tokio::io::duplex(4096);
    // Tiny write buffer whose peer never reads, forcing backpressure all the
    // way back through write_loop -> outbox (64) -> forward_stream -> parts (16).
    let (write, unread) = tokio::io::duplex(4);
    let (drain, draining) = watch::channel(false);
    let (base, channel) = joined::open(
        session(CallerKind::Cli, SessionMode::Normal).session,
        Peer {
            uid: None,
            pid: None,
        },
    );
    let output_capacity = channel.output_capacity_probe();
    let signal_drain = drain.clone();
    let mut drained_tx = Some(drained_tx);
    let observation = Arc::clone(&daemon.observations);
    let observed_bus = Arc::clone(&bus);
    *harness
        .backpressure_probe
        .lock()
        .expect("backpressure probe lock") = Some(Box::new(move |parts, events_seen| {
        let (output_slots, output_max) = output_capacity().expect("output queue is still live");
        // Each event in this fixture produces one part. With the writer and
        // forwarder each holding one, this poll is for the next part after
        // all queue slots and both in-flight positions have filled.
        if output_slots != 0
            || parts.capacity() != 0
            || events_seen <= output_max + parts.max_capacity() + 2
        {
            return;
        }
        let Some(drained_tx) = drained_tx.take() else {
            return;
        };
        assert_eq!(observed_bus.subscriber_count(), 1);
        assert_eq!(
            observation.lock().expect("observations uncontended").len(),
            1
        );
        // The hook is synchronous inside Poll::Pending. On this current-thread
        // runtime neither consumer can make progress between the checks and Stop.
        signal_drain
            .send(true)
            .expect("signal daemon drain at the pending reservation");
        drained_tx
            .send(tokio::time::Instant::now())
            .expect("report drain signal");
    }));
    let mut bound = requests::bind_for_drain_test(&base, &daemon, draining.clone())
        .expect("bind the routed requests with drain");
    let serving = channel.serve(
        FrameReader::new(BufReader::new(read)),
        write,
        draining,
        &mut bound,
    );
    let driving = async {
        to_daemon
            .write_all(b"{\"id\":31,\"req\":{\"op\":\"logs.follow\",\"args\":{}}}\n")
            .await
            .expect("send logs.follow");
        tokio::time::timeout(BOUND, sub_rx)
            .await
            .expect("follow subscribed in time")
            .expect("follow subscribed");
        assert_eq!(bus.subscriber_count(), 1);
        assert_eq!(
            daemon
                .observations
                .lock()
                .expect("observations uncontended")
                .len(),
            1
        );

        // Emit more events than write_loop (1) + outbox (64) + forwarder (1) +
        // parts channel (16) so logs::run blocks on parts.reserve().
        for attempt in 0..100 {
            bus.emit(retry_event(LOCAL_RUN, attempt));
        }
        let signalled_at = tokio::time::timeout(BOUND, drained_rx)
            .await
            .expect("both queues filled and drain was signalled in time")
            .expect("drain was signalled from the pending reservation");

        // Drain must end the stalled follower immediately, well before the 5 s
        // WRITE_TIMEOUT could fire.
        tokio::time::timeout_at(signalled_at + Duration::from_secs(2), async {
            loop {
                let subs = bus.subscriber_count();
                let obs = daemon
                    .observations
                    .lock()
                    .expect("observations uncontended")
                    .len();
                if subs == 0 && obs == 0 {
                    break;
                }
                tokio::time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .expect("drain ended stalled follower and cleared observation before WRITE_TIMEOUT");

        // Keep peer handles open across session teardown and directory reacquisition.
        (to_daemon, unread)
    };

    let ((), kept_peer) = tokio::time::timeout(BOUND, async { tokio::join!(serving, driving) })
        .await
        .expect("stalled routed session terminates within drain bound while peer stays open");
    drop(bound);
    assert_eq!(bus.subscriber_count(), 0);
    assert!(
        daemon
            .observations
            .lock()
            .expect("observations uncontended")
            .is_empty()
    );

    // Release daemon/harness/storage and reacquire the data directory while
    // the peer is still open and unread.
    drop(daemon);
    drop(harness);
    storage.close().await.expect("close invented storage");
    drop(data);

    let reopened = DataDir::acquire(&root.path().join("data"), &holder)
        .expect("reacquire data directory after routed drain while peer stays open");
    let db = open_connection(&reopened, ConnectionRole::Reader, Synchronous::Normal)
        .expect("open reopened SQLite database");
    let intents: i64 = db
        .query_row("SELECT count(*) FROM intents", [], |row| row.get(0))
        .expect("count intents after reopen");
    assert_eq!(intents, 0);
    let run_count: i64 = db
        .query_row(
            "SELECT count(*) FROM runs WHERE project_id = ?1 AND id = ?2",
            [project, LOCAL_RUN],
            |row| row.get(0),
        )
        .expect("verify seeded run survived reopen");
    assert_eq!(run_count, 1);
    assert_eq!(
        std::fs::read(
            root.path()
                .join(".orchestry")
                .join("runs")
                .join("run_file_only.jsonl")
        )
        .expect("decoy file intact"),
        DECOY_BYTES
    );

    drop(kept_peer);
}
