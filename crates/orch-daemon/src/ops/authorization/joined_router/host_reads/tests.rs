use std::ffi::OsString;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use orch_core::ids::IdGenerator;
use orch_core::storage::GlobalConfigStore;
use orch_core::store::{
    Caller, ConfigEntry, Entity, Lane, Page, PageRequest, Principal, ReadSnapshot, Record, Storage,
    StorageExt, WriteWork,
};
use orch_domain::GlobalConfig;
use orch_engine::container::OperationBoundary;
use orch_engine::disk_floor::FilesystemSpace;
use orch_engine::{CancelTask, NativeReadError, SnapshotWork, TaskCancelled};
use orch_infra::data_dir::{DataDir, Holder, LockKind};
use orch_infra::models::{CommandOutput, DiscoveryRuntime};
use orch_infra::process::gate::SpawnWork;
use orch_infra::sqlite::{
    ActiveClaim, AttachedWork, AttachmentRead, DeletionExclusion, PublishedAttachments,
    SqliteStorage, StorageOptions, WriteAttempt,
};
use orch_infra::storage::global_config::FileGlobalConfigStore;
use orch_infra::storage::paths::Paths;
use orch_infra::storage::remote::FileRemoteStore;
use orch_proto::error::{ErrorBody, ErrorCode, Execution};
use orch_proto::handshake::{CallerKind, SessionMode};
use orch_proto::ops::results::{DaemonStatus, DispatchState, OwnershipStatus};
use orch_proto::path::WirePath;
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use tokio::sync::{OwnedSemaphorePermit, oneshot};
use tokio::time::Instant;

use super::super::host::{HostFacts, HostGlobalConfig, JoinedHost};
use super::super::requests;
use super::super::tests::{
    Refusing, daemon_over, decoded, frame, joined_session, lost_receipt, owner_of,
};
use super::super::{Connection, Host, Reply, Runtime, admit_route};
use crate::composition::{StopControl, bind_startup_discovery};
use crate::hub::Hub;
use crate::ops::Observations;
use crate::ops::authorization::session::{Authenticated, Served};
use crate::ops::authorization::tests::session;
use crate::session::joined::{self, Answer};

const BOUND: Duration = Duration::from_secs(10);
const OBSERVED_SEQ: u64 = 7;

/// A runtime double that serves project snapshot reads from an optional
/// SQLite store (or returns a configured failure) while counting every call.
struct SnapshotRuntime {
    storage: Option<Arc<SqliteStorage>>,
    failure: Option<fn() -> NativeReadError>,
    read_calls: AtomicUsize,
}

impl SnapshotRuntime {
    fn refusing() -> Self {
        Self {
            storage: None,
            failure: None,
            read_calls: AtomicUsize::new(0),
        }
    }

    fn with_storage(storage: Arc<SqliteStorage>) -> Self {
        Self {
            storage: Some(storage),
            failure: None,
            read_calls: AtomicUsize::new(0),
        }
    }

    fn failing(failure: fn() -> NativeReadError) -> Self {
        Self {
            storage: None,
            failure: Some(failure),
            read_calls: AtomicUsize::new(0),
        }
    }

    fn reads(&self) -> usize {
        self.read_calls.load(Ordering::SeqCst)
    }
}

impl Runtime for SnapshotRuntime {
    type LogStream = orch_engine::events::EventSubscription;

    fn follow_events(&self, _caller: &Caller) -> Result<Self::LogStream, NativeReadError> {
        panic!("host reads must not follow logs");
    }

    fn read<T, W>(
        &self,
        caller: Caller,
        work: W,
    ) -> impl std::future::Future<Output = Result<T, NativeReadError>> + Send + 'static
    where
        T: Send + 'static,
        W: for<'s> FnOnce(&'s dyn ReadSnapshot) -> SnapshotWork<'s, T> + Send + 'static,
    {
        self.read_calls.fetch_add(1, Ordering::SeqCst);
        let storage = self.storage.clone();
        let failure = self.failure;
        async move {
            match storage {
                Some(storage) => {
                    let snapshot = storage.read(caller).await?;
                    Ok(work(snapshot.as_ref()).await)
                }
                None => Err(failure.map_or(NativeReadError::Stopping, |f| f())),
            }
        }
    }

    fn read_retired<T, W>(
        &self,
        _caller: Caller,
        _work: W,
    ) -> impl std::future::Future<Output = Result<T, NativeReadError>> + Send + 'static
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
    ) -> impl std::future::Future<Output = Result<T, NativeReadError>> + Send + 'static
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
    ) -> impl std::future::Future<Output = Result<(T, OwnedSemaphorePermit), NativeReadError>>
    + Send
    + 'static
    where
        T: Send + 'static,
        P: FnMut(&Page<Record>) -> std::ops::ControlFlow<T, usize> + Send + 'static,
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn events(
        &self,
        _caller: Caller,
        _run: String,
        _last: Option<u32>,
        _max_bytes: usize,
    ) -> impl std::future::Future<Output = Result<Option<Vec<u8>>, NativeReadError>> + Send + 'static
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn attachment(
        &self,
        _caller: Caller,
        _task: String,
        _name: String,
    ) -> impl std::future::Future<
        Output = Result<(AttachmentRead, Option<OwnedSemaphorePermit>), NativeReadError>,
    > + Send
    + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn dispatch_sample(&self) -> orch_engine::joined_controls::Sample {
        panic!("host reads must not sample dispatch");
    }

    fn saved_dispatch(
        &self,
        _caller: Caller,
    ) -> impl std::future::Future<Output = Result<Option<bool>, NativeReadError>> + Send + 'static
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn admit_health_read(&self, _caller: &Caller) -> Result<(), NativeReadError> {
        Err(NativeReadError::Stopping)
    }

    fn health(
        &self,
        _caller: Caller,
    ) -> impl std::future::Future<Output = Result<Value, NativeReadError>> + Send + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn write(
        &self,
        _caller: Caller,
        _work: WriteWork,
    ) -> impl std::future::Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn cancel_task(
        &self,
        _caller: Caller,
        _request: CancelTask,
    ) -> impl std::future::Future<Output = Result<TaskCancelled, NativeReadError>> + Send + 'static
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn stop_agent(
        &self,
        _caller: Caller,
        _agent: String,
        _work: WriteWork,
    ) -> impl std::future::Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn open_staging(
        &self,
        _caller: &Caller,
    ) -> Result<orch_infra::data_dir::staging::Staging, NativeReadError> {
        Err(NativeReadError::Stopping)
    }

    fn check_attachment_names(
        &self,
        _caller: Caller,
        _names: Vec<String>,
        _work: AttachedWork,
    ) -> impl std::future::Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn publish_attachments(
        &self,
        _caller: Caller,
        _files: Vec<(String, Vec<u8>)>,
    ) -> impl std::future::Future<Output = Result<PublishedAttachments, NativeReadError>> + Send + 'static
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn publish_sources<T, P>(
        &self,
        _caller: Caller,
        _publish: P,
    ) -> impl std::future::Future<Output = Result<T, NativeReadError>> + Send + 'static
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
    ) -> impl std::future::Future<Output = Result<WriteAttempt, NativeReadError>> + Send + 'static
    {
        std::future::ready(Err(NativeReadError::Stopping))
    }

    fn expire_context(
        &self,
        _caller: Caller,
        _now: String,
    ) -> impl std::future::Future<Output = Result<(usize, Option<NativeReadError>), NativeReadError>>
    + Send
    + 'static {
        std::future::ready(Err(NativeReadError::Stopping))
    }
}

struct FailingGlobalConfig {
    reads: AtomicUsize,
}

#[async_trait::async_trait]
impl GlobalConfigStore for FailingGlobalConfig {
    async fn read(&self) -> orch_core::Result<GlobalConfig> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Err(orch_core::Error::other("synthetic global store failure"))
    }

    async fn write(&self, _config: &GlobalConfig) -> orch_core::Result<()> {
        panic!("P2 reads must never write global config");
    }
}

struct CountingDiscovery {
    commands: AtomicUsize,
    reads: AtomicUsize,
}

impl CountingDiscovery {
    fn new() -> Self {
        Self {
            commands: AtomicUsize::new(0),
            reads: AtomicUsize::new(0),
        }
    }

    fn total_calls(&self) -> usize {
        self.commands.load(Ordering::SeqCst) + self.reads.load(Ordering::SeqCst)
    }
}

#[async_trait::async_trait]
impl DiscoveryRuntime for CountingDiscovery {
    async fn run_command(&self, _: &str, _: &[&str]) -> orch_core::Result<CommandOutput> {
        self.commands.fetch_add(1, Ordering::SeqCst);
        Err(orch_core::Error::other("synthetic discovery error"))
    }

    async fn read_text_file(&self, _: &Path) -> orch_core::Result<String> {
        self.reads.fetch_add(1, Ordering::SeqCst);
        Err(orch_core::Error::other("synthetic cache read error"))
    }

    fn codex_home(&self) -> PathBuf {
        PathBuf::from("/synthetic/codex")
    }
}

struct StalledDiscovery {
    started: Mutex<Option<oneshot::Sender<()>>>,
    dropped: Arc<AtomicBool>,
}

struct DropWitness(Arc<AtomicBool>);

impl Drop for DropWitness {
    fn drop(&mut self) {
        self.0.store(true, Ordering::SeqCst);
    }
}

#[async_trait::async_trait]
impl DiscoveryRuntime for StalledDiscovery {
    async fn run_command(&self, _: &str, _: &[&str]) -> orch_core::Result<CommandOutput> {
        let _witness = DropWitness(Arc::clone(&self.dropped));
        if let Some(started) = self.started.lock().expect("stalled probe lock").take() {
            let _ = started.send(());
        }
        std::future::pending().await
    }

    async fn read_text_file(&self, _: &Path) -> orch_core::Result<String> {
        panic!("stalled probe test should not read cache files");
    }

    fn codex_home(&self) -> PathBuf {
        PathBuf::from("/synthetic/stalled-codex")
    }
}

fn host_facts(
    global_config: Arc<dyn GlobalConfigStore>,
    discovery: Arc<dyn DiscoveryRuntime>,
    discovery_work: Arc<SpawnWork>,
) -> HostFacts {
    let path = |text: &str| WirePath::new(text).expect("an invented path");
    HostFacts {
        remote_files: FileRemoteStore::new(Paths::new(Path::new("/invented"))),
        status: DaemonStatus {
            pid: 4242,
            project_root: path("/invented"),
            socket: path("/invented/orch.sock"),
            protocol: 3,
            binary: orch_proto::BINARY_VERSION.into(),
            instance: "daemon_p2".into(),
            executable: path("/invented/orch"),
            started_at: "2026-01-01T00:00:00.000Z".into(),
            dispatch: DispatchState {
                dispatch_on: false,
                batch_active: false,
            },
            running_tasks: Vec::new(),
            sessions: 0,
            session_cap: 64,
            busy_rejections: 0,
            ownership: OwnershipStatus::Held,
            removed_env: Vec::new(),
        },
        global_config: HostGlobalConfig::ReadOnlyDouble(global_config),
        discovery,
        discovery_work,
        probes: Box::new(|| Box::pin(std::future::pending())),
        disk: Arc::new(|_| {
            Box::pin(std::future::ready(Ok(FilesystemSpace {
                available_bytes: 1 << 40,
                total_bytes: 1 << 41,
            })))
        }),
        task_ids: Arc::new(orch_infra::ids::NanoIdGenerator) as Arc<dyn IdGenerator>,
        peer_removal: Arc::new(|_, _, _, _| panic!("host reads do not remove a peer")),
        peer_registration: Arc::new(|| panic!("host reads do not add a peer")),
        requests: None,
        stop: Arc::new(StopControl::new()),
    }
}

async fn boundary_at(seq: u64) -> Arc<OperationBoundary> {
    let boundary = Arc::new(OperationBoundary::new());
    for _ in 0..seq {
        let _ = boundary.run(true, async {}).await;
    }
    assert_eq!(boundary.current_commit_seq(), seq);
    boundary
}

fn read_json(reply: Reply) -> Value {
    let Reply::Read(read) = reply else {
        panic!("P2 operations must return Read replies");
    };
    let line = read.lines().last().expect("reply emits at least one line");
    serde_json::from_slice(&line).expect("reply line is valid JSON")
}

async fn run_call(
    project: &str,
    mode: SessionMode,
    runtime: &impl Runtime,
    host: &impl Host,
    op: &str,
    args: Value,
) -> Result<Reply, ErrorBody> {
    run_call_with_flag(project, mode, runtime, host, op, args, None).await
}

async fn run_call_with_flag(
    project: &str,
    mode: SessionMode,
    runtime: &impl Runtime,
    host: &impl Host,
    op: &str,
    args: Value,
    cancel_flag: Option<Arc<AtomicBool>>,
) -> Result<Reply, ErrorBody> {
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };
    let mut base = session(CallerKind::Cli, mode);
    base.event_output = Some(crate::hub::EventOutput::new(Arc::new(
        tokio::sync::Semaphore::new(1),
    )));
    let hub = Hub::default();
    let observations = Mutex::new(Observations::new());
    let next = std::sync::atomic::AtomicU64::new(1);
    let authenticated = Authenticated {
        session_id: base.session_id,
        caller: owner_of(project),
        lease: None,
    };
    let connection = Connection::bind(&base, authenticated, &hub, &observations, &next, "invented")
        .expect("owner binds to fixture session");
    let boundary = boundary_at(OBSERVED_SEQ).await;
    let request = frame(op, &args.to_string());
    let mut call = connection.call(facts, &boundary, request, None);
    if let Some(flag) = cancel_flag {
        call.context.cancelled = flag;
    }
    call.run(runtime, host).await
}

fn write_template(root: &Path, name: &str) -> PathBuf {
    let dir = root.join(name);
    std::fs::create_dir_all(dir.join("agents")).expect("create synthetic template directory");
    std::fs::write(
        dir.join("org.yml"),
        format!(
            "schema_version: 1\nname: {name}\ndescription: Synthetic P2 template\nlead: lead\n"
        ),
    )
    .expect("write synthetic org.yml");
    std::fs::write(
        dir.join("agents/lead.yml"),
        "name: lead\nrole: Coordinate synthetic work.\n",
    )
    .expect("write synthetic lead.yml");
    dir
}

async fn open_sqlite(root: &Path) -> (Arc<DataDir>, Arc<SqliteStorage>) {
    let holder = Holder {
        kind: LockKind::Daemon,
        pid: std::process::id(),
        started_at: "synthetic-p2".into(),
        binary_version: "test".into(),
        executable: "/synthetic/orch".into(),
    };
    let data = Arc::new(
        DataDir::acquire(&root.join("data"), &holder).expect("acquire synthetic data directory"),
    );
    let storage = Arc::new(
        SqliteStorage::open(Arc::clone(&data), StorageOptions::default())
            .expect("open synthetic SQLite storage"),
    );
    (data, storage)
}

#[tokio::test]
async fn global_config_reads_match_legacy_formats_fallbacks_and_write_nothing() {
    let root = tempfile::tempdir().expect("invented project root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let global_path = root.path().join("global.yml");
    let runtime = SnapshotRuntime::refusing();
    let control = StopControl::new();
    let snapshot =
        crate::env::capture([(OsString::from("HOME"), root.path().as_os_str().to_owned())]);
    let discovery = bind_startup_discovery(&control, &snapshot, root.path(), None);
    let host = JoinedHost::new(
        host_facts(
            Arc::new(FileGlobalConfigStore::at(&global_path)),
            discovery.clone(),
            Arc::clone(discovery.spawn_work()),
        ),
        Arc::new(orch_infra::clock::SystemClock),
    );

    // Missing file -> legacy defaults, file stays absent.
    let get_palette = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "config.global.get",
            json!({"key": "palette"}),
        )
        .await
        .expect("missing global.yml uses defaults"),
    );
    assert_eq!(get_palette["commit_seq"], OBSERVED_SEQ);
    assert_eq!(
        get_palette["ok"],
        json!({"key": "palette", "value": "amber"})
    );
    let get_unknown = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "config.global.get",
            json!({"key": "unknown_key"}),
        )
        .await
        .expect("unknown wire-valid key omits value"),
    );
    assert_eq!(get_unknown["ok"], json!({"key": "unknown_key"}));
    assert!(get_unknown["ok"].get("value").is_none());

    let show_default = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "config.global.show",
            json!({}),
        )
        .await
        .expect("missing global.yml show uses defaults"),
    );
    assert_eq!(
        show_default["ok"],
        json!({
            "tui": {
                "palette": "amber",
                "activity_filter": "all",
                "notifications": {"toast": true, "bell": false}
            }
        })
    );
    assert!(!global_path.exists());

    // Malformed YAML -> legacy defaults, file stays byte-identical.
    let malformed = "tui: [broken: yaml: :\n";
    std::fs::write(&global_path, malformed).expect("write malformed global.yml");
    let show_malformed = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "config.global.show",
            json!({}),
        )
        .await
        .expect("malformed global.yml falls back to defaults"),
    );
    assert_eq!(show_malformed["ok"], show_default["ok"]);
    assert_eq!(
        std::fs::read_to_string(&global_path).expect("read malformed global.yml"),
        malformed
    );

    // Configured file -> exact configured values, file stays byte-identical.
    let configured = "tui:\n  palette: ocean\n  activity_filter: errors\n  notifications:\n    toast: false\n    bell: true\n";
    std::fs::write(&global_path, configured).expect("write configured global.yml");
    let get_filter = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "config.global.get",
            json!({"key": "activity_filter"}),
        )
        .await
        .expect("configured activity_filter"),
    );
    assert_eq!(
        get_filter["ok"],
        json!({"key": "activity_filter", "value": "errors"})
    );
    let show_configured = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "config.global.show",
            json!({}),
        )
        .await
        .expect("configured global.yml show"),
    );
    assert_eq!(
        show_configured["ok"],
        json!({
            "tui": {
                "palette": "ocean",
                "activity_filter": "errors",
                "notifications": {"toast": false, "bell": true}
            }
        })
    );
    assert_eq!(
        std::fs::read_to_string(&global_path).expect("read configured global.yml"),
        configured
    );
    assert_eq!(runtime.reads(), 0);
}

#[tokio::test]
async fn models_catalog_uses_trusted_startup_snapshot_preserves_order_and_empty_list() {
    let root = tempfile::tempdir().expect("invented project root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let codex_home = root.path().join("trusted-codex-home");
    std::fs::create_dir_all(&codex_home).expect("create synthetic codex home");
    std::fs::write(
        codex_home.join("models_cache.json"),
        json!({
            "models": [
                {
                    "slug": "synthetic-codex-1",
                    "display_name": "Synthetic Codex 1",
                    "description": "from trusted startup snapshot",
                    "visibility": "list",
                    "priority": 1
                }
            ]
        })
        .to_string(),
    )
    .expect("write synthetic codex models cache");

    let control = StopControl::new();
    let socket = root.path().join("run/orch.sock");
    let snapshot = crate::env::capture([
        (OsString::from("HOME"), root.path().as_os_str().to_owned()),
        (
            OsString::from("CODEX_HOME"),
            codex_home.as_os_str().to_owned(),
        ),
        (
            OsString::from("ORCH_SOCKET"),
            OsString::from("/foreign/socket"),
        ),
    ]);
    let discovery = bind_startup_discovery(&control, &snapshot, root.path(), Some(&socket));
    let host = JoinedHost::new(
        host_facts(
            Arc::new(FileGlobalConfigStore::at(root.path().join("global.yml"))),
            discovery.clone(),
            Arc::clone(discovery.spawn_work()),
        ),
        Arc::new(orch_infra::clock::SystemClock),
    );
    let runtime = SnapshotRuntime::refusing();

    // Preserves explicit adapter order and reads from startup snapshot CODEX_HOME.
    let reply = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "models.catalog",
            json!({"adapters": ["shell", "codex"]}),
        )
        .await
        .expect("models.catalog succeeds from startup snapshot"),
    );
    assert_eq!(reply["commit_seq"], OBSERVED_SEQ);
    assert_eq!(
        reply["ok"],
        json!([
            {
                "adapter": "shell",
                "models": [{"value": "", "label": "Default", "hint": "model is not used by the shell adapter"}]
            },
            {
                "adapter": "codex",
                "models": [
                    {"value": "", "label": "Default", "hint": "use Codex configured default"},
                    {"value": "synthetic-codex-1", "label": "Synthetic Codex 1", "hint": "from trusted startup snapshot"}
                ]
            }
        ])
    );

    // Explicitly empty adapter list returns [] without probing.
    let empty = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "models.catalog",
            json!({"adapters": []}),
        )
        .await
        .expect("explicit empty adapter list"),
    );
    assert_eq!(empty["ok"], json!([]));

    // Missing cache falls back cleanly to legacy Codex default.
    std::fs::remove_file(codex_home.join("models_cache.json"))
        .expect("remove synthetic codex cache");
    let fallback = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "models.catalog",
            json!({"adapters": ["codex"]}),
        )
        .await
        .expect("missing codex cache falls back"),
    );
    assert_eq!(
        fallback["ok"],
        json!([{
            "adapter": "codex",
            "models": [{"value": "", "label": "Default", "hint": "use Codex configured default"}]
        }])
    );
    assert_eq!(runtime.reads(), 0);
}

#[tokio::test]
async fn template_reads_serve_all_five_operations_with_lazy_config_projection() {
    let root = tempfile::tempdir().expect("invented project root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let templates_root = root.path().join("templates");
    let alpha = write_template(&templates_root, "alpha");
    let sample = write_template(&templates_root, "sample");
    let sample_org_before =
        std::fs::read_to_string(sample.join("org.yml")).expect("read sample org.yml");
    let sample_lead_before =
        std::fs::read_to_string(sample.join("agents/lead.yml")).expect("read sample lead.yml");

    // 1.0 decoy config.yml must never be read or modified.
    let decoy_dir = root.path().join(".orchestry");
    std::fs::create_dir_all(&decoy_dir).expect("create decoy .orchestry");
    let decoy_path = decoy_dir.join("config.yml");
    let decoy_text = "project:\n  name: decoy\ndefaults:\n  agent:\n    adapter: pi\n";
    std::fs::write(&decoy_path, decoy_text).expect("write decoy config.yml");

    let (_data, storage) = open_sqlite(root.path()).await;
    storage
        .transaction(owner_of(project), Lane::Entities, |unit| {
            for (key, value) in [
                ("project.name", r#""p2-project""#),
                ("defaults.agent.adapter", r#""codex""#),
                ("defaults.agent.approval_policy", r#""manual""#),
                ("defaults.agent.max_turns", "12"),
                ("defaults.agent.timeout_ms", "90000"),
                ("defaults.agent.stall_timeout_ms", "15000"),
                // 1.1-only settings and uncapped null run_cap that OrchestratorConfig lacks.
                ("run_cap", "null"),
                ("retention.events.success_days", r#""never""#),
                ("retention.events.failed_days", "365"),
                ("legacy.config", r#"{"extra":true}"#),
                ("onboarding_completed", "true"),
            ] {
                unit.create(Entity::Config(ConfigEntry {
                    key: key.into(),
                    value: value.into(),
                }))?;
            }
            Ok(())
        })
        .await
        .expect("seed synthetic SQLite settings");

    let discovery = Arc::new(CountingDiscovery::new());
    let host = JoinedHost::new(
        host_facts(
            Arc::new(FileGlobalConfigStore::at(root.path().join("global.yml"))),
            discovery.clone(),
            Arc::new(SpawnWork::default()),
        ),
        Arc::new(orch_infra::clock::SystemClock),
    );
    let runtime = SnapshotRuntime::with_storage(Arc::clone(&storage));
    let selector = json!({"template_dir": {"utf8": sample}});

    // 1. org.template.list (present root and explicit missing root).
    let list = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "org.template.list",
            json!({"template_dir": {"utf8": templates_root}}),
        )
        .await
        .expect("org.template.list succeeds"),
    );
    assert_eq!(list["commit_seq"], OBSERVED_SEQ);
    assert_eq!(
        list["ok"],
        json!([
            {"name": "alpha", "source": {"kind": "user", "path": {"utf8": alpha}}, "shadowed": false},
            {"name": "sample", "source": {"kind": "user", "path": {"utf8": sample}}, "shadowed": false},
        ])
    );
    let empty_list = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "org.template.list",
            json!({"template_dir": {"utf8": root.path().join("absent-templates")}}),
        )
        .await
        .expect("explicit missing template root returns empty list"),
    );
    assert_eq!(empty_list["ok"], json!([]));

    // 2. org.template.show unresolved (no storage read).
    let unresolved = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "org.template.show",
            json!({"selector": selector, "resolved": false}),
        )
        .await
        .expect("unresolved org.template.show succeeds"),
    );
    assert_eq!(unresolved["ok"]["bundle"]["org"]["name"], "sample");
    assert!(unresolved["ok"].get("resolved_agents").is_none());

    // 3. org.template.definition.get (canonical JSON + SHA-256 digest).
    let org_def = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "org.template.definition.get",
            json!({"selector": selector}),
        )
        .await
        .expect("org.template.definition.get succeeds"),
    );
    let org_doc = org_def["ok"]["document"]
        .as_str()
        .expect("org definition document string");
    let org_parsed: Value = serde_json::from_str(org_doc).expect("canonical JSON");
    assert_eq!(org_parsed["name"], "sample");
    assert_eq!(
        org_def["ok"]["digest"],
        format!("{:x}", Sha256::digest(org_doc))
    );

    // 4. org.template.agent.list (legacy order).
    let agents = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "org.template.agent.list",
            json!({"selector": selector}),
        )
        .await
        .expect("org.template.agent.list succeeds"),
    );
    assert_eq!(agents["ok"].as_array().expect("agent array").len(), 1);
    assert_eq!(agents["ok"][0]["name"], "lead");
    assert_eq!(agents["ok"][0]["role"], "Coordinate synthetic work.");

    // 5. org.template.agent.definition.get (canonical JSON + SHA-256 digest).
    let agent_def = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "org.template.agent.definition.get",
            json!({"selector": selector, "agent": "lead"}),
        )
        .await
        .expect("org.template.agent.definition.get succeeds"),
    );
    let agent_doc = agent_def["ok"]["document"]
        .as_str()
        .expect("agent definition document string");
    let agent_parsed: Value = serde_json::from_str(agent_doc).expect("canonical agent JSON");
    assert_eq!(agent_parsed["name"], "lead");
    assert_eq!(
        agent_def["ok"]["digest"],
        format!("{:x}", Sha256::digest(agent_doc))
    );

    // None of the five non-resolved operations touched storage or discovery.
    assert_eq!(runtime.reads(), 0);
    assert_eq!(discovery.total_calls(), 0);
    assert!(!alpha.join(".template.lock").exists());

    // 6. org.template.show resolved: true -> lazily reads SQLite settings once.
    let resolved = read_json(
        run_call(
            project,
            SessionMode::ReadOnly,
            &runtime,
            &host,
            "org.template.show",
            json!({"selector": selector, "resolved": true}),
        )
        .await
        .expect("resolved org.template.show succeeds with 1.1 settings"),
    );
    assert_eq!(runtime.reads(), 1);
    assert_eq!(resolved["commit_seq"], OBSERVED_SEQ);
    let resolved_agent = &resolved["ok"]["resolved_agents"][0];
    assert_eq!(resolved_agent["name"], "lead");
    assert_eq!(resolved_agent["adapter"], "codex");
    assert_eq!(resolved_agent["approval_policy"], "manual");
    assert_eq!(resolved_agent["max_turns"], 12);
    assert_eq!(resolved_agent["timeout_ms"], 90_000);
    assert_eq!(resolved_agent["stall_timeout_ms"], 15_000);

    // A resolved template uses the same pin check even though the snapshot
    // opens lazily after loading the template. Occupy every SQLite reader so
    // cancellation happens after admission and before SQLite can pin it.
    let mut occupied = Vec::new();
    for _ in 0..StorageOptions::default().read_connections {
        occupied.push(
            storage
                .read(owner_of(project))
                .await
                .expect("occupy a reader"),
        );
    }
    let cancelled = Arc::new(AtomicBool::new(false));
    let waiting = run_call_with_flag(
        project,
        SessionMode::ReadOnly,
        &runtime,
        &host,
        "org.template.show",
        json!({"selector": selector, "resolved": true}),
        Some(cancelled.clone()),
    );
    tokio::pin!(waiting);
    tokio::time::timeout(Duration::from_secs(10), async {
        while runtime.reads() == 1 {
            tokio::select! {
                biased;
                _ = &mut waiting => panic!("a resolved template cannot finish with every reader occupied"),
                () = tokio::task::yield_now() => {}
            }
        }
    }).await.expect("the resolved template reaches SQLite");
    cancelled.store(true, Ordering::SeqCst);
    drop(occupied);
    let error = waiting
        .await
        .expect_err("the queued template read is cancelled");
    assert_eq!(error.code, ErrorCode::Conflict);
    assert_eq!(error.execution, Execution::NotExecuted);
    assert_eq!(error.message.as_str(), "request cancelled before execution");

    // No writes to templates, decoy 1.0 config, or SQLite entity tables.
    assert_eq!(
        std::fs::read_to_string(sample.join("org.yml")).expect("sample org unchanged"),
        sample_org_before
    );
    assert_eq!(
        std::fs::read_to_string(sample.join("agents/lead.yml")).expect("sample lead unchanged"),
        sample_lead_before
    );
    assert_eq!(
        std::fs::read_to_string(&decoy_path).expect("decoy config unchanged"),
        decoy_text
    );
    assert!(!root.path().join("absent-templates").exists());
    let snap = storage
        .read(owner_of(project))
        .await
        .expect("verify zero writes in SQLite");
    assert!(
        snap.list(
            &orch_core::store::Filter::Tasks {
                status: None,
                goal: None,
            },
            &PageRequest::default()
        )
        .await
        .expect("list tasks")
        .items
        .is_empty()
    );
    assert!(
        snap.list(
            &orch_core::store::Filter::Runs {
                task: None,
                agent: None,
                finished_since: None,
            },
            &PageRequest::default()
        )
        .await
        .expect("list runs")
        .items
        .is_empty()
    );
    drop(snap);
    storage.close().await.expect("close synthetic storage");
}

#[tokio::test]
async fn each_p2_read_answers_not_executed_on_failure_and_validates_before_storage() {
    let root = tempfile::tempdir().expect("invented project root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let sample = write_template(root.path(), "sample");
    let missing = root.path().join("missing-template");
    let selector_present = json!({"template_dir": {"utf8": sample}});
    let selector_missing = json!({"template_dir": {"utf8": missing}});

    // Global reads fail with NotExecuted when host global store fails.
    let failing_global = Arc::new(FailingGlobalConfig {
        reads: AtomicUsize::new(0),
    });
    let host_failing_global = JoinedHost::new(
        host_facts(
            failing_global.clone(),
            Arc::new(CountingDiscovery::new()),
            Arc::new(SpawnWork::default()),
        ),
        Arc::new(orch_infra::clock::SystemClock),
    );
    let runtime_refusing = SnapshotRuntime::refusing();
    for (op, args) in [
        ("config.global.get", json!({"key": "palette"})),
        ("config.global.show", json!({})),
    ] {
        let err = run_call(
            project,
            SessionMode::ReadOnly,
            &runtime_refusing,
            &host_failing_global,
            op,
            args,
        )
        .await
        .expect_err("failing global config store returns error");
        assert_eq!(err.code, ErrorCode::General, "{op}");
        assert_eq!(err.execution, Execution::NotExecuted, "{op}");
    }
    assert_eq!(failing_global.reads.load(Ordering::SeqCst), 2);

    // models.catalog fails with NotExecuted when host discovery seam fails.
    let refusing = Refusing::default();
    let err = run_call(
        project,
        SessionMode::ReadOnly,
        &refusing,
        &refusing,
        "models.catalog",
        json!({"adapters": ["shell"]}),
    )
    .await
    .expect_err("failing discovery seam fails models.catalog");
    assert_eq!(err.code, ErrorCode::General);
    assert_eq!(err.execution, Execution::NotExecuted);

    // Template reads fail with legacy codes and NotExecuted, validating before storage/locks.
    let host = JoinedHost::new(
        host_facts(
            Arc::new(FileGlobalConfigStore::at(root.path().join("global.yml"))),
            Arc::new(CountingDiscovery::new()),
            Arc::new(SpawnWork::default()),
        ),
        Arc::new(orch_infra::clock::SystemClock),
    );
    for (op, args, code) in [
        (
            "org.template.list",
            json!({"template_dir": {"utf8": "relative/path"}}),
            ErrorCode::InvalidArguments,
        ),
        (
            "org.template.show",
            json!({"selector": selector_missing, "resolved": true}),
            ErrorCode::General,
        ),
        (
            "org.template.definition.get",
            json!({"selector": selector_missing}),
            ErrorCode::General,
        ),
        (
            "org.template.agent.list",
            json!({"selector": selector_missing}),
            ErrorCode::General,
        ),
        (
            "org.template.agent.definition.get",
            json!({"selector": selector_present, "agent": "../lead"}),
            ErrorCode::InvalidArguments,
        ),
        (
            "org.template.agent.definition.get",
            json!({"selector": selector_present, "agent": "missing"}),
            ErrorCode::InvalidArguments,
        ),
    ] {
        let err = run_call(
            project,
            SessionMode::ReadOnly,
            &runtime_refusing,
            &host,
            op,
            args,
        )
        .await
        .expect_err("invalid or missing template fails");
        assert_eq!(err.code, code, "{op}");
        assert_eq!(err.execution, Execution::NotExecuted, "{op}");
    }
    // Missing template in resolved show must fail before calling Runtime::read.
    assert_eq!(runtime_refusing.reads(), 0);
    // Invalid slug failed before locking; missing agent opened lock on present template only.

    // Valid template + failing Runtime::read -> NotExecuted with mapped error.
    for (failure, expected_code) in [
        (
            (|| NativeReadError::Stopping) as fn() -> NativeReadError,
            ErrorCode::ShuttingDown,
        ),
        (lost_receipt, ErrorCode::General),
    ] {
        let failing_runtime = SnapshotRuntime::failing(failure);
        let err = run_call(
            project,
            SessionMode::ReadOnly,
            &failing_runtime,
            &host,
            "org.template.show",
            json!({"selector": selector_present, "resolved": true}),
        )
        .await
        .expect_err("snapshot failure fails resolved show");
        assert_eq!(err.code, expected_code);
        assert_eq!(err.execution, Execution::NotExecuted);
        assert_eq!(failing_runtime.reads(), 1);
    }

    // Valid template + damaged stored SQLite config row -> General + NotExecuted.
    for (damaged_key, damaged_value) in [
        ("defaults.agent.adapter", "123"),
        ("run_cap", r#""not-a-number""#),
    ] {
        let sub = tempfile::tempdir().expect("isolated damaged DB root");
        let (_data, storage) = open_sqlite(sub.path()).await;
        storage
            .transaction(owner_of(project), Lane::Entities, |unit| {
                unit.create(Entity::Config(ConfigEntry {
                    key: damaged_key.into(),
                    value: damaged_value.into(),
                }))
            })
            .await
            .expect("seed damaged setting");
        let damaged_runtime = SnapshotRuntime::with_storage(Arc::clone(&storage));
        let err = run_call(
            project,
            SessionMode::ReadOnly,
            &damaged_runtime,
            &host,
            "org.template.show",
            json!({"selector": selector_present, "resolved": true}),
        )
        .await
        .expect_err("damaged stored setting fails closed");
        assert_eq!(err.code, ErrorCode::General, "{damaged_key}");
        assert_eq!(err.execution, Execution::NotExecuted, "{damaged_key}");
        assert_eq!(damaged_runtime.reads(), 1);
        storage.close().await.expect("close damaged DB");
    }
}

#[tokio::test]
async fn all_eight_p2_reads_enforce_authorization_cancellation_and_retirement() {
    let root = tempfile::tempdir().expect("invented project root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let sample = write_template(root.path(), "sample");
    let selector = json!({"template_dir": {"utf8": sample}});

    let cases: [(&str, Value); 8] = [
        ("config.global.get", json!({"key": "palette"})),
        ("config.global.show", json!({})),
        ("models.catalog", json!({"adapters": ["shell"]})),
        (
            "org.template.list",
            json!({"template_dir": {"utf8": root.path()}}),
        ),
        (
            "org.template.show",
            json!({"selector": selector, "resolved": true}),
        ),
        ("org.template.definition.get", json!({"selector": selector})),
        ("org.template.agent.list", json!({"selector": selector})),
        (
            "org.template.agent.definition.get",
            json!({"selector": selector, "agent": "lead"}),
        ),
    ];

    // 1. Authorization refuses unauthenticated, wrong session, foreign project, and worker.
    let facts = Served {
        project,
        lease: None,
        now_ms: 0,
    };
    let conn = session(CallerKind::Cli, SessionMode::ReadOnly);
    let other_conn = session(CallerKind::Cli, SessionMode::ReadOnly);
    let worker = Authenticated {
        session_id: conn.session_id,
        caller: Caller {
            project: project.into(),
            principal: Principal::Worker {
                identity: "worker".into(),
            },
        },
        lease: None,
    };
    let foreign = Authenticated {
        session_id: conn.session_id,
        caller: owner_of("other-project"),
        lease: None,
    };
    let wrong_session = Authenticated {
        session_id: other_conn.session_id,
        caller: owner_of(project),
        lease: None,
    };
    for (op, args) in &cases {
        let req = frame(op, &args.to_string());
        for record in [None, Some(&worker), Some(&foreign), Some(&wrong_session)] {
            let err = admit_route(&facts, &conn, record, &req)
                .expect_err("unauthorized caller must be refused before host work");
            assert_eq!(err.code, ErrorCode::NotPermitted, "{op}");
            assert_eq!(err.execution, Execution::NotExecuted, "{op}");
        }
    }
    assert!(!sample.join(".template.lock").exists());

    // 2. Pre-execution request.cancel and connection retirement hand nothing to host or storage.
    for (op, args) in &cases {
        for how in ["cancel", "retire"] {
            let refusing = Arc::new(Refusing::default());
            let daemon = daemon_over(project, owner_of(project), &refusing);
            let (base, _channel) = joined_session();
            let mut reqs =
                requests::bind(&base, &daemon).expect("bind owner for cancellation check");
            let pending = joined::Requests::accept(&mut reqs, frame(op, &args.to_string()));
            if how == "cancel" {
                let cancelled = joined::Requests::accept(
                    &mut reqs,
                    decoded(r#"{"id":3,"req":{"op":"request.cancel","args":{"id":1}}}"#),
                )
                .await;
                let Answer::Read(Ok(_)) = cancelled else {
                    panic!("request.cancel succeeded");
                };
            } else {
                joined::Requests::retire(&mut reqs);
            }
            let Answer::Read(Err(err)) = pending.await else {
                panic!("{op} ({how}) must fail before execution");
            };
            assert_eq!(err.code, ErrorCode::Conflict, "{op} ({how})");
            assert_eq!(err.execution, Execution::NotExecuted, "{op} ({how})");
            assert!(refusing.calls().is_empty(), "{op} ({how})");
        }
    }
    assert!(!sample.join(".template.lock").exists());
}

#[tokio::test]
async fn stop_seals_all_eight_reads_and_aborts_in_flight_discovery_without_fallback() {
    let root = tempfile::tempdir().expect("invented project root");
    let project = root.path().to_str().expect("UTF-8 fixture path");
    let sample = write_template(root.path(), "sample");
    let selector = json!({"template_dir": {"utf8": sample}});

    // 1. Stop admitted through composition::StopControl seals all eight P2 reads.
    let control = StopControl::new();
    let snapshot =
        crate::env::capture([(OsString::from("HOME"), root.path().as_os_str().to_owned())]);
    let discovery = bind_startup_discovery(&control, &snapshot, root.path(), None);
    let global_store = Arc::new(FailingGlobalConfig {
        reads: AtomicUsize::new(0),
    });
    let host = JoinedHost::new(
        host_facts(
            global_store.clone(),
            discovery.clone(),
            Arc::clone(discovery.spawn_work()),
        ),
        Arc::new(orch_infra::clock::SystemClock),
    );
    let runtime = SnapshotRuntime::refusing();

    control.admit(Instant::now());
    assert!(discovery.spawn_work().is_sealed());

    for (op, args) in [
        ("config.global.get", json!({"key": "palette"})),
        ("config.global.show", json!({})),
        ("models.catalog", json!({"adapters": ["shell", "codex"]})),
        (
            "org.template.list",
            json!({"template_dir": {"utf8": root.path()}}),
        ),
        (
            "org.template.show",
            json!({"selector": selector, "resolved": true}),
        ),
        ("org.template.definition.get", json!({"selector": selector})),
        ("org.template.agent.list", json!({"selector": selector})),
        (
            "org.template.agent.definition.get",
            json!({"selector": selector, "agent": "lead"}),
        ),
    ] {
        let err = run_call(project, SessionMode::ReadOnly, &runtime, &host, op, args)
            .await
            .expect_err("sealed Stop custody must fail closed");
        assert_eq!(err.code, ErrorCode::ShuttingDown, "{op}");
        assert_eq!(err.execution, Execution::NotExecuted, "{op}");
    }
    assert_eq!(global_store.reads.load(Ordering::SeqCst), 0);
    assert_eq!(runtime.reads(), 0);
    assert!(!sample.join(".template.lock").exists());

    // 2. Stop arriving while models.catalog is probing drops the probe and never falls back.
    let control = StopControl::new();
    let spawn_work = Arc::new(SpawnWork::default());
    control.hold_discovery_work(Arc::clone(&spawn_work));
    let (started_tx, started_rx) = oneshot::channel();
    let dropped = Arc::new(AtomicBool::new(false));
    let stalled = Arc::new(StalledDiscovery {
        started: Mutex::new(Some(started_tx)),
        dropped: Arc::clone(&dropped),
    });
    let host = JoinedHost::new(
        host_facts(
            Arc::new(FileGlobalConfigStore::at(root.path().join("global.yml"))),
            stalled,
            Arc::clone(&spawn_work),
        ),
        Arc::new(orch_infra::clock::SystemClock),
    );
    let runtime = SnapshotRuntime::refusing();
    let (reply, ()) = tokio::time::timeout(BOUND, async {
        tokio::join!(
            run_call(
                project,
                SessionMode::ReadOnly,
                &runtime,
                &host,
                "models.catalog",
                json!({"adapters": ["claude"]}),
            ),
            async {
                started_rx.await.expect("probe signalled start");
                control.admit(Instant::now());
            }
        )
    })
    .await
    .expect("models.catalog ended promptly on Stop");
    let err = reply.expect_err("Stop must not return fallback models");
    assert_eq!(err.code, ErrorCode::ShuttingDown);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert!(
        dropped.load(Ordering::SeqCst),
        "in-flight discovery probe future was dropped on Stop"
    );

    // 3. Mid-probe cancellation drops the probe future and returns Conflict + NotExecuted.
    let (started_tx, started_rx) = oneshot::channel();
    let dropped = Arc::new(AtomicBool::new(false));
    let stalled = Arc::new(StalledDiscovery {
        started: Mutex::new(Some(started_tx)),
        dropped: Arc::clone(&dropped),
    });
    let host = JoinedHost::new(
        host_facts(
            Arc::new(FileGlobalConfigStore::at(root.path().join("global.yml"))),
            stalled,
            Arc::new(SpawnWork::default()),
        ),
        Arc::new(orch_infra::clock::SystemClock),
    );
    let cancel_flag = Arc::new(AtomicBool::new(false));
    let (reply, ()) = tokio::time::timeout(BOUND, async {
        tokio::join!(
            run_call_with_flag(
                project,
                SessionMode::ReadOnly,
                &runtime,
                &host,
                "models.catalog",
                json!({"adapters": ["claude"]}),
                Some(Arc::clone(&cancel_flag)),
            ),
            async {
                started_rx.await.expect("probe signalled start");
                cancel_flag.store(true, Ordering::SeqCst);
            }
        )
    })
    .await
    .expect("models.catalog ended promptly on cancel");
    let err = reply.expect_err("cancelled discovery must fail closed");
    assert_eq!(err.code, ErrorCode::Conflict);
    assert_eq!(err.execution, Execution::NotExecuted);
    assert!(
        dropped.load(Ordering::SeqCst),
        "in-flight discovery probe future was dropped on cancel"
    );
}
